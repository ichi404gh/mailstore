defmodule Mailstore.Outbound.Kafka do
  @moduledoc """
  Outbound adapter: forwards as records of the relay sender's Kafka topic
  (`Kafka.Record`); the relay sender sends them through an SMTP relay. Options (in
  `config :mailstore, :outbound`): `hosts`, `topic`, `relay` (the relay sender's name
  for the SMTP relay, its `server_name`), `max_record_bytes` (the topic's
  max.message.bytes or less), `ack_timeout`.

  Every record of a call is sent at once with its own brod client, and the call waits
  for all acknowledgements (`acks=all`, the brod default): a batch costs about one round
  trip, not one per record. The relay sender's own dedup (message id, recipient,
  sender) can catch the rare duplicate `Outbound` lets through, since `message_id` is
  the message's Message-ID.

  Records are keyed by relay, as the topic's other producers key them, and partitions
  are chosen like the Java client and aiokafka choose them (murmur2 of the key), so one
  relay's records share a partition whoever wrote them; brod's own `:hash` partitioner
  would not.
  """
  @behaviour Mailstore.Outbound.Adapter

  import Bitwise

  @client :mailstore_outbound
  @m 0x5BD1E995
  @mask 0xFFFFFFFF

  alias Mailstore.Outbound.{Error, Kafka.Record}

  @impl true
  def children(config) do
    hosts = Keyword.fetch!(config, :hosts)
    [%{id: __MODULE__, start: {:brod, :start_link_client, [hosts, @client, client_config()]}}]
  end

  defp client_config, do: [auto_start_producers: true, default_producer_config: []]

  @impl true
  def deliver(config, forwards) do
    relay = Keyword.get(config, :relay) || raise ArgumentError, "outbound :relay is not set"
    max = Keyword.get(config, :max_record_bytes, 16 * 1024 * 1024)
    now = DateTime.utc_now()

    with {:ok, records} <- records(forwards, relay, now, max) do
      config |> publish(records) |> permanent_if_too_large()
    end
  end

  # All records or the first that cannot be one; nothing is sent then.
  defp records(forwards, relay, now, max) do
    forwards
    |> Enum.reduce_while({:ok, []}, fn f, {:ok, acc} ->
      case f |> Record.build(relay, now) |> Jason.encode() do
        {:ok, value} when byte_size(value) <= max ->
          {:cont, {:ok, [{relay, value} | acc]}}

        {:ok, value} ->
          {:halt,
           permanent(
             :message_too_large,
             "a forward is #{byte_size(value)} bytes as a record, over #{max}"
           )}

        {:error, e} ->
          {:halt, permanent(:encode, "a forward cannot be encoded: #{Exception.message(e)}")}
      end
    end)
    |> reversed()
  end

  defp reversed({:ok, records}), do: {:ok, Enum.reverse(records)}
  defp reversed(error), do: error

  defp permanent(reason, message),
    do: {:error, %Error{message: message, reason: reason, transient: false}}

  # The broker refusing the size will refuse it on every retry.
  defp permanent_if_too_large({:error, reason})
       when reason in [:message_too_large, :record_list_too_large] do
    permanent(reason, "rejected by the topic: #{reason}")
  end

  defp permanent_if_too_large(result), do: result

  @doc "Write `[{key, value}]` to the topic and wait for every acknowledgement."
  @spec publish(keyword, [{binary, binary}]) :: :ok | {:error, term}
  def publish(config, records) do
    topic = Keyword.fetch!(config, :topic)
    timeout = Keyword.get(config, :ack_timeout, 30_000)

    with {:ok, count} <- :brod.get_partitions_count(@client, topic),
         {:ok, refs} <- produce(topic, count, records) do
      await_acks(refs, timeout)
    end
  catch
    # The client is not running (yet) or a producer went down meanwhile.
    :exit, reason -> {:error, {:exit, reason}}
  end

  defp await_acks(refs, timeout) do
    Enum.reduce_while(refs, :ok, fn ref, :ok ->
      case :brod.sync_produce_request(ref, timeout) do
        :ok -> {:cont, :ok}
        {:error, _} = error -> {:halt, error}
      end
    end)
  end

  defp produce(topic, count, records) do
    Enum.reduce_while(records, {:ok, []}, fn {key, value}, {:ok, refs} ->
      case :brod.produce(@client, topic, partition(key, count), key, value) do
        {:ok, ref} -> {:cont, {:ok, [ref | refs]}}
        {:error, _} = error -> {:halt, error}
      end
    end)
  end

  @doc "The partition the Kafka Java client picks for `key`: murmur2, made positive."
  @spec partition(binary, pos_integer) :: non_neg_integer
  def partition(key, count), do: band(murmur2(key), 0x7FFFFFFF) |> rem(count)

  @doc "Kafka's murmur2 (`org.apache.kafka.common.utils.Utils.murmur2`), unsigned."
  @spec murmur2(binary) :: non_neg_integer
  def murmur2(data) do
    h = bxor(0x9747B28C, byte_size(data))
    {h, tail} = blocks(data, h)

    h =
      case tail do
        <<a, b, c>> -> h |> bxor(c <<< 16) |> bxor(b <<< 8) |> bxor(a) |> mul()
        <<a, b>> -> h |> bxor(b <<< 8) |> bxor(a) |> mul()
        <<a>> -> h |> bxor(a) |> mul()
        <<>> -> h
      end

    h = h |> bxor(h >>> 13) |> mul()
    bxor(h, h >>> 15)
  end

  defp blocks(<<k::little-32, rest::binary>>, h) do
    k = mul(k)
    k = k |> bxor(k >>> 24) |> mul()
    blocks(rest, h |> mul() |> bxor(k))
  end

  defp blocks(tail, h), do: {h, tail}

  defp mul(x), do: band(x * @m, @mask)
end
