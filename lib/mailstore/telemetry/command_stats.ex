defmodule Mailstore.Telemetry.CommandStats do
  @moduledoc """
  Aggregates IMAP command spans into an ETS table: count, total time and a coarse
  latency histogram per {command, status}. Lock-free counters, cheap enough to leave on.
  """
  use GenServer

  @table __MODULE__
  @event [:mailstore, :imap, :command, :stop]
  # count, total_us, <1ms, <10ms, <100ms, >=100ms
  @buckets_ms [1, 10, 100]

  @typedoc "A command name as the session reports it (`\"UID FETCH\"`) and its completion."
  @type key :: {command :: String.t(), status :: Mailstore.Imap.Command.status() | :idle}

  @typedoc "Command count, mean latency in microseconds and counts per latency bucket."
  @type stats :: %{
          count: non_neg_integer,
          avg_us: non_neg_integer,
          lt_1ms: non_neg_integer,
          lt_10ms: non_neg_integer,
          lt_100ms: non_neg_integer,
          ge_100ms: non_neg_integer
        }

  @typedoc "What `summary/0` returns."
  @type summary :: %{key => stats}

  @doc "Creates the table and attaches the `[:mailstore, :imap, :command, :stop]` handler."
  @spec start_link(term) :: GenServer.on_start()
  def start_link(_), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

  @impl true
  def init(nil) do
    @table =
      :ets.new(@table, [
        :named_table,
        :public,
        :set,
        write_concurrency: true,
        read_concurrency: true
      ])

    # {:error, :already_exists} after a crash restart (terminate/2 did not run): fine.
    _ = :telemetry.attach({__MODULE__, :stop}, @event, &__MODULE__.handle_event/4, nil)
    {:ok, nil}
  end

  @impl true
  def terminate(_reason, _state), do: :telemetry.detach({__MODULE__, :stop})

  @doc false
  # The `:telemetry` handler; runs in the connection process.
  @spec handle_event(:telemetry.event_name(), %{duration: integer}, map, term) :: [integer]
  def handle_event(@event, %{duration: duration}, meta, _config) do
    us = System.convert_time_unit(duration, :native, :microsecond)
    bucket = 4 + Enum.count(@buckets_ms, &(us >= &1 * 1000))
    key = {meta.command, Map.get(meta, :status, :ok)}
    :ets.update_counter(@table, key, [{2, 1}, {3, us}, {bucket, 1}], {key, 0, 0, 0, 0, 0, 0})
  end

  @doc "Stats per `{command, status}` since start or `reset/0`; `%{}` when not running."
  @spec summary() :: summary
  def summary do
    if :ets.whereis(@table) == :undefined do
      %{}
    else
      Map.new(:ets.tab2list(@table), fn {key, count, total, b1, b10, b100, slow} ->
        {key,
         %{
           count: count,
           avg_us: div(total, max(count, 1)),
           lt_1ms: b1,
           lt_10ms: b10,
           lt_100ms: b100,
           ge_100ms: slow
         }}
      end)
    end
  end

  @doc "Clears the stats (between load-test phases). Raises when not running."
  @spec reset() :: true
  def reset, do: :ets.delete_all_objects(@table)
end
