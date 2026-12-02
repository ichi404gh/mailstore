defmodule Mailstore.Ingest.Pipeline do
  @moduledoc """
  Consumer of the inbound topics: Kafka -> `Ingest.Record` -> `Delivery.deliver_many/1`.

  * Forwards to external targets are sent out (`Delivery.forward/1`, for now as records
    of the relay sender's topic) before the batch is stored, and the batch is acked
    only after both: a crash anywhere replays it, and its sent forwards are recognized
    by their keys.

  * Processors parse records and do the CPU work in parallel (`Delivery.plan/1`):
    recipient lookup, delivery rules, MIME structure, envelope, zstd. A record that
    cannot be parsed, or whose message is over `max_message_bytes` (default 50 MiB),
    fails and goes to the dead-letter topic (`handle_failed/2`).
  * A batch (`batch_size` records, `batch_bytes` of records, default 64 MiB, or
    `batch_timeout` ms) is one group commit per shard (`Mailstore.Mailbox.deliver/1`).
  * Offsets are committed after the batch, periodically (BroadwayKafka). Writing is
    idempotent (delivery key, see `Ingest.Record`), so anything replayed after a crash
    or a rebalance is recognized and not stored twice; offsets can be committed late.
  * The database or the outbound transport being down is not a reason to skip mail:
    the step is retried with backoff until it goes through, and the pipeline stops
    pulling meanwhile. Forwards sent before a database outage are not sent again by
    the retry.
    Any other error is isolated to its message: the batch is retried one message at a
    time and only the messages that still fail go to the dead-letter topic. So is a
    batch the database keeps refusing as transient (too big for one transaction, a
    commit timing out): after 5 attempts it is stored one message at a time.
  * Retrying one at a time never sends a forward twice: forwards sent for the batch
    are stored with each message, and a message that cannot be stored still records
    them, so a replay from the dead-letter topic does not send them again. A forward
    the transport will never take (too large) is given up and logged; its message is
    stored all the same.

  Emits `[:mailstore, :ingest, :batch]` with counts of what happened to the batch
  (`external`: forwards to external targets, sent or, with outbound off, dropped), its
  duration and `lag_ms` (now minus the Kafka timestamp of its oldest record).
  """
  use Broadway
  require Logger

  alias Broadway.Message
  alias Mailstore.Delivery
  alias Mailstore.Ingest.{DeadLetter, Record}
  alias Mailstore.Mailbox.Unavailable
  alias Mailstore.Outbound

  # Tests put a module in front of Delivery.forward/1 and store/1 that can fail.
  @delivery Application.compile_env(:mailstore, [:ingest_delivery], Delivery)
  @max_message_bytes 50 * 1024 * 1024
  @batch_bytes 64 * 1024 * 1024
  # Transient failures of a whole batch before it is stored one message at a time.
  @batch_attempts 5

  @doc """
  Starts the Broadway pipeline. `config` is the ingest config (`Mailstore.Ingest`):
  Kafka `hosts`, `group_id`, `topics`, concurrency and batch sizes, `dead_letter_topic`;
  `producer` replaces the Kafka producer (tests).
  """
  @spec start_link(keyword) :: GenServer.on_start()
  def start_link(config) do
    Broadway.start_link(__MODULE__,
      name: Keyword.get(config, :name, __MODULE__),
      producer: [
        module:
          Keyword.get_lazy(config, :producer, fn -> {BroadwayKafka.Producer, kafka(config)} end),
        # Each producer is a consumer group member with its share of the partitions.
        concurrency: Keyword.get(config, :producer_concurrency, 4)
      ],
      processors: [
        default: [concurrency: Keyword.get(config, :processors, System.schedulers_online())]
      ],
      batchers: [
        default: [
          concurrency: Keyword.get(config, :batchers, 2),
          batch_size: batch_size(config),
          max_demand: Keyword.get(config, :batch_size, 200),
          batch_timeout: Keyword.get(config, :batch_timeout, 200)
        ]
      ],
      context: %{
        dead_letter: Keyword.get(config, :dead_letter_topic),
        max_message_bytes: Keyword.get(config, :max_message_bytes, @max_message_bytes)
      }
    )
  end

  # A batch ends at `batch_size` records or once its records reach `batch_bytes`: a
  # few large messages make a batch of their own instead of one transaction too big
  # for Postgres.
  defp batch_size(config) do
    count = Keyword.get(config, :batch_size, 200)
    bytes = Keyword.get(config, :batch_bytes, @batch_bytes)

    {{count, 0},
     fn message, {left, sum} ->
       sum = sum + byte_size(message.metadata[:raw_value] || "")
       if left <= 1 or sum >= bytes, do: {:emit, {count, 0}}, else: {:cont, {left - 1, sum}}
     end}
  end

  defp kafka(config) do
    [
      hosts: Keyword.fetch!(config, :hosts),
      group_id: Keyword.fetch!(config, :group_id),
      topics: Keyword.fetch!(config, :topics),
      offset_reset_policy: Keyword.get(config, :offset_reset_policy, :latest),
      # Late commits: offsets go to Kafka every few seconds, not after every batch.
      # After a crash up to that much is replayed, and recognized as duplicates.
      offset_commit_on_ack: Keyword.get(config, :offset_commit_on_ack, false),
      group_config: [
        offset_commit_interval_seconds: Keyword.get(config, :offset_commit_interval_seconds, 5)
      ],
      # A producer fetches its partitions one after another, and on an empty one the
      # broker holds the request up to max_wait_time; then the producer sleeps
      # receive_interval before the next round. With the defaults (1 s, 2 s) and 32
      # partitions a round takes over half a minute; these keep it under 0.5 s.
      receive_interval: Keyword.get(config, :receive_interval, 50),
      fetch_config: [
        max_wait_time: Keyword.get(config, :fetch_max_wait_ms, 10),
        # A record carries the whole message and the body twice more, decoded. Kafka
        # returns a record bigger than this anyway, alone.
        max_bytes: Keyword.get(config, :fetch_max_bytes, 2 * 1024 * 1024)
      ]
    ]
  end

  @impl true
  def handle_message(_processor, message, context) do
    case Record.parse(message.data) do
      {:ok, %{raw: raw}} when byte_size(raw) > context.max_message_bytes ->
        Message.failed(
          message,
          "message too large: #{byte_size(raw)} bytes, limit #{context.max_message_bytes}"
        )

      # The original stays referenced for the dead-letter topic (no copy: same binary).
      {:ok, r} ->
        plan =
          Delivery.plan(%{
            rcpt: r.rcpt,
            raw: r.raw,
            class: r.class,
            internal_date: r.received_at,
            key: r.key,
            sender: r.sender
          })

        # BroadwayKafka batches per topic partition, to keep its order. Records are
        # independent (UIDs come from the database), so batch across partitions: at
        # 1 000 records/s over 16 partitions that is ~15x bigger batches. Acks stay
        # correct: offsets acked out of order are committed once contiguous.
        %{message | metadata: Map.put(message.metadata, :raw_value, message.data)}
        |> Message.put_data(plan)
        |> Message.put_batch_key(:ingest)

      {:error, reason} ->
        Message.failed(message, reason)
    end
  end

  @impl true
  def handle_batch(_batcher, messages, _info, _context) do
    started = System.monotonic_time()

    results = messages |> Enum.map(& &1.data) |> deliver()

    messages =
      Enum.zip_with(messages, results, fn
        message, {:error, {:exception, reason}} -> Message.failed(message, reason)
        message, _result -> message
      end)

    # Lag: from the Kafka timestamp of the oldest record to its commit here (the worst
    # wait in the batch).
    oldest = messages |> Enum.map(&(&1.metadata[:ts] || 0)) |> Enum.min()

    measurements =
      results
      |> count()
      |> Map.put(:duration, System.monotonic_time() - started)
      |> Map.put(:lag_ms, if(oldest > 0, do: System.os_time(:millisecond) - oldest))

    :telemetry.execute([:mailstore, :ingest, :batch], measurements, %{})

    messages
  end

  @impl true
  def handle_failed(messages, %{dead_letter: topic}) do
    for message <- messages do
      reason = failure(message.status)
      meta = message.metadata

      Logger.warning(
        "ingest: dead letter #{meta[:topic]}/#{meta[:partition]}@#{meta[:offset]}: #{reason}"
      )

      if topic, do: DeadLetter.publish(topic, message, reason)
    end

    messages
  end

  # Forwards, then the group commit; each step waits out outages of what it needs
  # (nothing is acked meanwhile). Anything else is looked for one message at a time.
  defp deliver(plans) do
    case attempt(fn -> retrying(plans, &@delivery.forward/1) end) do
      {:ok, forwarded} ->
        store(forwarded)

      {:error, e} ->
        Logger.error("ingest: batch failed, retrying one by one: #{Exception.message(e)}")
        Enum.map(plans, &deliver_one/1)
    end
  end

  # The forwards went out: only storing is retried, one message at a time if the
  # batch fails, each with the forwards already marked sent.
  defp store([_, _ | _] = plans) do
    case attempt(fn -> retrying(plans, &@delivery.store/1, @batch_attempts) end) do
      {:ok, results} ->
        results

      {:error, e} ->
        Logger.error("ingest: batch failed, storing one by one: #{Exception.message(e)}")
        Enum.map(plans, &store_one/1)
    end
  end

  defp store(plans), do: Enum.map(plans, &store_one/1)

  defp deliver_one(plan) do
    case attempt(fn -> retrying([plan], &@delivery.forward/1) end) do
      {:ok, [plan]} -> store_one(plan)
      {:error, %Outbound.Error{transient: false}} -> forward_each(plan)
      {:error, e} -> {:error, {:exception, Exception.message(e)}}
    end
  end

  # One of the message's forwards will never go out: send the others, give that one
  # up, and store the message all the same.
  defp forward_each({:ok, plan}) do
    {sent, failed} =
      Enum.reduce(plan.external, {[], []}, fn f, {sent, failed} ->
        case forward_alone(plan, f) do
          {:sent, f} -> {[f | sent], failed}
          {:given_up, result} -> {sent, [result | failed]}
        end
      end)

    case store_one({:ok, %{plan | external: Enum.reverse(sent)}}) do
      {:ok, results} -> {:ok, results ++ Enum.reverse(failed)}
      error -> error
    end
  rescue
    e -> {:error, {:exception, Exception.message(e)}}
  end

  # Raises anything but a permanent outbound error.
  defp forward_alone(plan, f) do
    [{:ok, %{external: [f]}}] = retrying([{:ok, %{plan | external: [f]}}], &@delivery.forward/1)
    {:sent, f}
  rescue
    e in Outbound.Error ->
      if e.transient, do: reraise(e, __STACKTRACE__)
      Logger.error("ingest: forward to #{f.target} given up: #{Exception.message(e)}")
      {:given_up, {:failed, plan.account_id, {:forward, f.target, e.reason}}}
  end

  defp store_one(plan) do
    case attempt(fn -> retrying([plan], &@delivery.store/1) end) do
      {:ok, [result]} ->
        result

      {:error, e} ->
        keep_marks(plan)
        {:error, {:exception, Exception.message(e)}}
    end
  end

  # The message cannot be stored, but its forwards went out: record them, so that a
  # replay from the dead-letter topic does not send them again.
  defp keep_marks({:ok, %{external: external} = plan}) do
    if Enum.any?(external, &(&1[:sent] && &1.key)), do: store_marks(plan)
    :ok
  end

  defp keep_marks(_plan), do: :ok

  defp store_marks(plan) do
    marks_only = {:ok, %{plan | items: [], discarded: false}}

    case attempt(fn -> retrying([marks_only], &@delivery.store/1) end) do
      {:ok, _} -> :ok
      {:error, e} -> Logger.error("ingest: sent forwards not recorded: #{Exception.message(e)}")
    end
  end

  defp attempt(fun) do
    {:ok, fun.()}
  rescue
    e -> {:error, e}
  end

  # Waits out transient failures (with backoff), up to `attempts` tries.
  defp retrying(arg, fun, attempts \\ :infinity, backoff \\ 100) do
    fun.(arg)
  rescue
    e ->
      if transient?(e) and attempts != 1 do
        Logger.warning(
          "ingest: #{unavailable(e)}, retrying in #{backoff} ms: #{Exception.message(e)}"
        )

        Process.sleep(backoff)
        retrying(arg, fun, countdown(attempts), min(backoff * 2, 5_000))
      else
        reraise e, __STACKTRACE__
      end
  end

  defp countdown(:infinity), do: :infinity
  defp countdown(n), do: n - 1

  defp unavailable(%Outbound.Error{}), do: "outbound unavailable"
  defp unavailable(_), do: "database unavailable"

  defp transient?(%Outbound.Error{transient: transient}), do: transient
  defp transient?(%DBConnection.ConnectionError{}), do: true

  defp transient?(%Postgrex.Error{postgres: %{code: code}}),
    do: code in Unavailable.transient_codes()

  defp transient?(%Postgrex.Error{}), do: true
  defp transient?(_), do: false

  defp count(results) do
    zero = %{
      messages: 0,
      stored: 0,
      duplicate: 0,
      discarded: 0,
      external: 0,
      unknown: 0,
      failed: 0
    }

    Enum.reduce(results, zero, fn
      result, acc ->
        acc = Map.update!(acc, :messages, &(&1 + 1))

        case result do
          {:ok, targets} ->
            Enum.reduce(targets, acc, &count_target/2)

          {:error, :unknown_recipient} ->
            Map.update!(acc, :unknown, &(&1 + 1))

          {:error, _} ->
            Map.update!(acc, :failed, &(&1 + 1))
        end
    end)
  end

  defp count_target({:stored, _, _, _}, acc), do: Map.update!(acc, :stored, &(&1 + 1))
  defp count_target({:duplicate, _}, acc), do: Map.update!(acc, :duplicate, &(&1 + 1))
  defp count_target({:discarded, _}, acc), do: Map.update!(acc, :discarded, &(&1 + 1))
  defp count_target({:failed, _, _}, acc), do: Map.update!(acc, :failed, &(&1 + 1))
  defp count_target({:external, _}, acc), do: Map.update!(acc, :external, &(&1 + 1))

  defp failure({:failed, reason}) when is_binary(reason), do: reason
  defp failure(status), do: inspect(status)
end
