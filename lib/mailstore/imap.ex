defmodule Mailstore.Imap do
  @moduledoc """
  Context: the IMAP4rev1 front end. Talks to clients, and to the rest of the system
  only through `Mailstore.Directory` (LOGIN) and `Mailstore.Mailbox`.

  Listeners (plain TCP; TLS is terminated in front by HAProxy, see `deploy/haproxy`):
    * `port` - direct connections (tests, local clients). LOGIN goes over it in clear
      text, so production turns it off (`nil`);
    * `proxy_port` - for HAProxy: every connection starts with a PROXY protocol header
      carrying the real client address. The header is accepted only from
      `trusted_proxies`; a connection from anywhere else is closed before it is read,
      since whoever may send it chooses the client address that LOGIN limits count.

  Both listen on `ip` only, the loopback address unless configured: a node is reached
  from the network only on the address it is given.

  Config (`config :mailstore, :imap`): `ip` (address string or tuple), `port` and
  `proxy_port` (`nil` turns a listener off), `trusted_proxies` (addresses or CIDR
  ranges as strings, see `parse_cidr/1`), `num_acceptors`, `hibernate_after` (ms an
  idle connection waits before hibernating), `socket_opts`, `drain_spread` and
  `drain_timeout` (see `drain/1`).

  Start: the listeners open only after the directory has loaded into memory, so that a
  restarted node is not marked up by HAProxy while it is still cold.

  Shutdown: the application drains IMAP in `prep_stop`, so a SIGTERM (`init:stop`) closes
  the listeners and says BYE to every client before the supervision tree goes down.

  Internals: `Imap.Connection` (socket process), `Imap.Framing`, `Imap.Parser`,
  `Imap.Session` (state machine), `Imap.Fetch`, `Imap.Search`, `Imap.SequenceSet`,
  `Imap.Format`; the session's seq -> UID view is `Mailstore.Core.UidMap`.
  """
  use Supervisor
  require Logger

  alias Mailstore.Directory.Cache

  @plain __MODULE__.Listener
  @proxy __MODULE__.ProxyListener

  @doc "Starts the IMAP supervisor; the listeners follow once the directory has loaded."
  @spec start_link(term) :: Supervisor.on_start()
  def start_link(arg), do: Supervisor.start_link(__MODULE__, arg, name: __MODULE__)

  @impl true
  def init(_arg) do
    # Built here, so a bad address stops the node at start, not later in the gate task.
    specs = listeners(Application.fetch_env!(:mailstore, :imap))
    gate = Supervisor.child_spec({Task, fn -> open_when_ready(specs) end}, id: :gate)
    Supervisor.init([Mailstore.Imap.LoginGuard, gate], strategy: :one_for_one)
  end

  # The listeners open only once the directory is in memory (`Directory.Cache`, 5-9 s at
  # ~860k accounts). Until then every LOGIN would go to the database, and HAProxy, whose
  # health check is a TCP connect, would mark the node up and, with leastconn, send it
  # most new clients, since it has no connections. A node whose directory never loads
  # stays out of the pool.
  defp open_when_ready(specs) do
    started = System.monotonic_time(:millisecond)
    wait_for_directory()

    for spec <- specs, do: {:ok, _} = Supervisor.start_child(__MODULE__, spec)

    waited = System.monotonic_time(:millisecond) - started
    Logger.info("IMAP: listening, waited #{waited} ms for the directory")
  end

  defp wait_for_directory do
    unless Cache.loaded?() do
      Process.sleep(100)
      wait_for_directory()
    end
  end

  @doc false
  # The ranch child specs for a config (public for tests).
  @spec listeners(keyword) :: [Supervisor.child_spec()]
  def listeners(config) do
    ip = parse_ip(Keyword.get(config, :ip, "127.0.0.1"))

    trusted =
      config
      |> Keyword.get(:trusted_proxies, ["127.0.0.1", "::1"])
      |> Enum.map(&parse_cidr/1)

    specs =
      for {ref, key, extra, proxy?} <- [
            {@plain, :port, %{}, false},
            {@proxy, :proxy_port, %{trusted_proxies: trusted}, true}
          ],
          port = Keyword.get(config, key),
          port != nil,
          do: listener(ref, ip, port, extra, config, proxy?)

    if specs == [], do: raise(ArgumentError, "IMAP: neither port nor proxy_port is set")
    specs
  end

  defp listener(ref, ip, port, extra, config, proxy?) do
    :ranch.child_spec(
      ref,
      :ranch_tcp,
      Map.merge(extra, %{
        socket_opts: [ip: ip, port: port] ++ Keyword.get(config, :socket_opts, []),
        num_acceptors: Keyword.get(config, :num_acceptors, 16),
        max_connections: Keyword.get(config, :max_connections, 50_000)
      }),
      Mailstore.Imap.Connection,
      hibernate_after: Keyword.get(config, :hibernate_after, 15_000),
      login_timeout: Keyword.get(config, :login_timeout, :timer.seconds(60)),
      proxy_protocol: proxy?
    )
  end

  @doc """
  An address as `:inet` wants it, from a string (`"10.0.0.5"`, `"::1"`) or a tuple.
  Raises `ArgumentError` on anything else.
  """
  @spec parse_ip(String.t() | :inet.ip_address()) :: :inet.ip_address()
  def parse_ip(ip) when is_tuple(ip) do
    case :inet.ntoa(ip) do
      {:error, _} -> raise ArgumentError, "IMAP: not an IP address: #{inspect(ip)}"
      _ -> ip
    end
  end

  def parse_ip(ip) when is_binary(ip) do
    case :inet.parse_strict_address(String.to_charlist(ip)) do
      {:ok, addr} -> addr
      {:error, _} -> raise ArgumentError, "IMAP: not an IP address: #{inspect(ip)}"
    end
  end

  @doc """
  A trusted proxy entry for ranch: `"10.0.0.0/8"` is a range, a bare address
  (`"10.0.0.5"`, `"::1"`) is that address alone. Raises `ArgumentError` on anything
  else.

      iex> Mailstore.Imap.parse_cidr("10.0.0.0/8")
      {{10, 0, 0, 0}, 8}
      iex> Mailstore.Imap.parse_cidr("::1")
      {{0, 0, 0, 0, 0, 0, 0, 1}, 128}
  """
  @spec parse_cidr(String.t()) :: {:inet.ip_address(), 0..128}
  def parse_cidr(entry) when is_binary(entry) do
    {addr, len} =
      case String.split(String.trim(entry), "/") do
        [addr] -> {parse_ip(addr), nil}
        [addr, len] -> {parse_ip(addr), parse_len(entry, len)}
        _ -> raise ArgumentError, "IMAP: not an address or CIDR range: #{inspect(entry)}"
      end

    max = if tuple_size(addr) == 4, do: 32, else: 128

    cond do
      len == nil -> {addr, max}
      len <= max -> {addr, len}
      true -> raise ArgumentError, "IMAP: prefix longer than the address: #{inspect(entry)}"
    end
  end

  defp parse_len(entry, len) do
    case Integer.parse(len) do
      {n, ""} when n >= 0 -> n
      _ -> raise ArgumentError, "IMAP: not a CIDR prefix length: #{inspect(entry)}"
    end
  end

  @doc "True once a listener is open (the directory has loaded) and not drained."
  @spec listening?() :: boolean
  def listening? do
    Enum.any?(started_listeners(), &(:ranch.get_status(&1) == :running))
  end

  @doc "Waits until `listening?/0` (tests, scripts that start the app and connect)."
  @spec await_listening(timeout_ms :: integer) :: :ok | {:error, :timeout}
  def await_listening(timeout \\ 10_000) do
    cond do
      listening?() ->
        :ok

      timeout <= 0 ->
        {:error, :timeout}

      true ->
        Process.sleep(20)
        await_listening(timeout - 20)
    end
  end

  @doc """
  Port of the direct listener (useful when configured with port 0). Raises when the
  listener is not open yet or turned off.
  """
  @spec port() :: :inet.port_number() | :undefined
  def port, do: :ranch.get_port(@plain)

  @doc "Port of the PROXY-protocol listener for HAProxy, or nil when it is not open."
  @spec proxy_port() :: :inet.port_number() | :undefined | nil
  def proxy_port do
    if Map.has_key?(:ranch.info(), @proxy), do: :ranch.get_port(@proxy), else: nil
  end

  @doc "Whether the application starts IMAP on this node (`enabled` in the config)."
  @spec enabled?() :: boolean
  def enabled?, do: Application.get_env(:mailstore, :imap, []) |> Keyword.get(:enabled, false)

  @doc """
  Drains this node before it stops, so clients reconnect to other nodes instead of
  losing the connection mid-session:

    1. closes the listening sockets: HAProxy's health check fails, and connections it
       still sends here are refused and go to another server (`option redispatch`);
    2. asks every connection to send `* BYE` and close (`Imap.Connection` does it between
       commands, never inside a command or a literal), spreading the requests evenly over
       `:spread` ms so that the clients do not reconnect and log in all at once;
    3. waits until the connections are gone or `:timeout` ms (counted from the start)
       have passed.

  Returns the number of connections still open. The listeners stay closed; use
  `resume/0` to reopen them (tests, an aborted shutdown).

  Options default to `drain_spread` (10 s) and `drain_timeout` (20 s) from the config.
  The process manager's stop timeout (systemd `TimeoutStopSec`, Docker `stop_grace_period`,
  Kubernetes `terminationGracePeriodSeconds`) must be longer than `drain_timeout`.
  """
  @spec drain(keyword) :: non_neg_integer
  def drain(opts \\ []) do
    config = Application.get_env(:mailstore, :imap, [])
    spread = Keyword.get(opts, :spread, Keyword.get(config, :drain_spread, 10_000))
    timeout = Keyword.get(opts, :timeout, Keyword.get(config, :drain_timeout, 20_000))
    started = System.monotonic_time(:millisecond)
    deadline = started + timeout

    # a node still loading its directory must not open the listeners after this
    _ = Supervisor.terminate_child(__MODULE__, :gate)
    for ref <- started_listeners(), do: :ok = :ranch.suspend_listener(ref)

    pids = connection_pids()
    refs = Map.new(pids, &{Process.monitor(&1), &1})
    Logger.info("IMAP drain: listeners closed, #{map_size(refs)} connections to close")

    ask_to_close(pids, spread, deadline)
    left = refs |> await_down(deadline) |> map_size()
    elapsed = System.monotonic_time(:millisecond) - started
    Logger.info("IMAP drain: done in #{elapsed} ms, #{left} connections left")
    left
  end

  @doc "Reopens the listeners closed by `drain/1`."
  @spec resume() :: :ok
  def resume do
    for ref <- started_listeners(), do: :ok = :ranch.resume_listener(ref)
    :ok
  end

  # Batches every @drain_tick ms, so `spread` is covered evenly whatever the count.
  @drain_tick 50

  defp ask_to_close(pids, spread, deadline) do
    batches = max(div(spread, @drain_tick), 1)
    size = max(ceil(length(pids) / batches), 1)

    pids
    |> Enum.chunk_every(size)
    |> Enum.with_index()
    |> Enum.each(fn {batch, i} ->
      if i > 0, do: Process.sleep(min(@drain_tick, remaining(deadline)))
      Enum.each(batch, &send(&1, :drain))
    end)
  end

  defp await_down(refs, _deadline) when map_size(refs) == 0, do: refs

  defp await_down(refs, deadline) do
    receive do
      {:DOWN, ref, :process, _, _} when is_map_key(refs, ref) ->
        await_down(Map.delete(refs, ref), deadline)
    after
      remaining(deadline) ->
        Enum.each(refs, fn {ref, _} -> Process.demonitor(ref, [:flush]) end)
        refs
    end
  end

  defp remaining(deadline), do: max(deadline - System.monotonic_time(:millisecond), 0)

  defp started_listeners, do: Enum.filter([@plain, @proxy], &Map.has_key?(:ranch.info(), &1))

  @doc "Open client connections on all listeners (0 when not running)."
  @spec connection_count() :: non_neg_integer
  def connection_count do
    info = :ranch.info()

    for ref <- [@plain, @proxy], reduce: 0 do
      acc ->
        case info do
          %{^ref => %{active_connections: n}} -> acc + n
          _ -> acc
        end
    end
  end

  @doc "Processes of the open client connections on all listeners (`[]` when not running)."
  @spec connection_pids() :: [pid]
  def connection_pids do
    info = :ranch.info()

    for ref <- [@plain, @proxy],
        Map.has_key?(info, ref),
        pid <- :ranch.procs(ref, :connections),
        do: pid
  end
end
