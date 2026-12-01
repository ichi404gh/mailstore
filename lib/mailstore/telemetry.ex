defmodule Mailstore.Telemetry do
  @moduledoc """
  Observability: `:telemetry` events, per-command stats and a VM snapshot.

  Events:

    * `[:mailstore, :imap, :connection, :open]` - measurements `%{count: 1}`
    * `[:mailstore, :imap, :connection, :close]` - measurements `%{duration: native}`
    * `[:mailstore, :imap, :command, :start | :stop | :exception]` - a `:telemetry.span/3`
      around every command; metadata `%{command: "UID FETCH"}`, plus `status`
      (`:ok | :no | :bad | :idle`) on `:stop`

  `snapshot/1` is what a load test reads (locally or over `:erpc` from the load
  generator node). `Telemetry.Reporter` logs a compact line periodically when
  `MAILSTORE_REPORT_MS` is set.
  """
  use Supervisor

  alias Mailstore.Telemetry.{CommandStats, Reporter}

  @typedoc """
  What `snapshot/1` returns. Memory figures are bytes (`:erlang.memory/0` keys);
  `wall_ms` is monotonic, meaningful only as a difference between two snapshots.
  `imap_connection_process_bytes` is there only with `connections: true`.
  """
  @type snapshot :: %{
          required(:at) => DateTime.t(),
          required(:cpu_ms) => non_neg_integer,
          required(:wall_ms) => integer,
          required(:schedulers) => pos_integer,
          required(:memory) => %{atom => non_neg_integer},
          required(:process_count) => non_neg_integer,
          required(:port_count) => non_neg_integer,
          required(:imap_connections) => non_neg_integer,
          required(:account_actors) => non_neg_integer,
          required(:commands) => CommandStats.summary(),
          optional(:imap_connection_process_bytes) => non_neg_integer
        }

  @doc "Starts the stats table and, with `:telemetry_report_interval` set, the reporter."
  @spec start_link(term) :: Supervisor.on_start()
  def start_link(arg), do: Supervisor.start_link(__MODULE__, arg, name: __MODULE__)

  @impl true
  def init(_arg) do
    reporter =
      case Application.get_env(:mailstore, :telemetry_report_interval) do
        nil -> []
        ms -> [{Reporter, ms}]
      end

    Supervisor.init([CommandStats | reporter], strategy: :one_for_one)
  end

  @doc """
  VM memory, CPU time, process and port counts, IMAP connections, account actors,
  command stats.

  Options:
    * `gc: true` - garbage-collect every process first, for a cleaner memory figure
    * `connections: true` - also sum the memory of IMAP connection processes
  """
  @spec snapshot(keyword) :: snapshot
  def snapshot(opts \\ []) do
    if opts[:gc], do: Enum.each(Process.list(), &:erlang.garbage_collect/1)
    mem = Map.new(:erlang.memory())

    {cpu_ms, _} = :erlang.statistics(:runtime)

    base = %{
      at: DateTime.utc_now(),
      # CPU time of all VM threads (can exceed wall time) and a wall clock to divide by
      cpu_ms: cpu_ms,
      wall_ms: System.monotonic_time(:millisecond),
      schedulers: :erlang.system_info(:schedulers_online),
      memory: Map.take(mem, [:total, :processes, :binary, :ets, :atom, :code, :system]),
      process_count: :erlang.system_info(:process_count),
      port_count: :erlang.system_info(:port_count),
      imap_connections: Mailstore.Imap.connection_count(),
      account_actors: Registry.count(Mailstore.Mailbox.Registry),
      commands: CommandStats.summary()
    }

    if opts[:connections] do
      bytes = process_memory(Mailstore.Imap.connection_pids())
      Map.put(base, :imap_connection_process_bytes, bytes)
    else
      base
    end
  end

  # Processes that exited meanwhile count as 0.
  defp process_memory(pids) do
    Enum.reduce(pids, 0, fn pid, acc ->
      case Process.info(pid, :memory) do
        {:memory, m} -> acc + m
        nil -> acc
      end
    end)
  end
end
