defmodule Mailstore.Imap.LoginGuard do
  @moduledoc """
  Limits failed LOGINs per user name, on this node.

  Failures are counted in fixed windows of `window_ms` (default 10 minutes). Once a
  name has `max_per_user` failures (default 20) in the current window, LOGIN for that
  name is refused without checking the password until the window ends. Config:
  `:login_guard`.

  Trade-offs:

    * there is no limit per client address: polling services log in to hundreds of
      thousands of mailboxes from a few addresses, and a few dozen of those mailboxes
      with a changed password would lock all the others out. Guessing across many names
      from one address is slowed only per connection (`Mailstore.Imap.Commands.Auth`)
      and by the hash gate;
    * counters are per node, so a cluster of N nodes allows up to N times as many
      guesses; that still turns unlimited guessing into a few thousand a day per name;
    * the limit also lets someone who knows an address keep its owner from logging in
      for a while (sessions already logged in are not affected, and polling clients stay
      logged in); it is set high enough that a mistyped password never reaches it.
  """
  use GenServer

  @table __MODULE__
  @max_name_bytes 256

  @doc false
  @spec start_link(term) :: GenServer.on_start()
  def start_link(_), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

  @doc "`:ok`, or `{:error, :blocked}` when the name is over its limit."
  @spec check(String.t()) :: :ok | {:error, :blocked}
  def check(user) do
    config = config()

    if count({:user, normalize(user), window(config)}) >= config.max_per_user,
      do: {:error, :blocked},
      else: :ok
  end

  @doc "Counts one failed LOGIN for the name."
  @spec failed(String.t()) :: :ok
  def failed(user) do
    if running?(), do: bump({:user, normalize(user), window(config())})
    :ok
  end

  @doc "Forgets all counters (tests)."
  @spec reset() :: :ok
  def reset do
    if running?(), do: :ets.delete_all_objects(@table)
    :ok
  end

  # Case does not make another name (address lookup ignores it), nor do outer blanks.
  defp normalize(user) do
    user = user |> String.trim() |> String.downcase()
    binary_part(user, 0, min(byte_size(user), @max_name_bytes))
  end

  defp count(key) do
    case running?() && :ets.lookup(@table, key) do
      [{_, n}] -> n
      _ -> 0
    end
  end

  defp bump(key) do
    _ = :ets.update_counter(@table, key, 1, {key, 0})
    :ok
  end

  defp running?, do: :ets.whereis(@table) != :undefined

  defp window(config), do: div(System.monotonic_time(:millisecond), config.window_ms)

  defp config do
    config = Application.get_env(:mailstore, :login_guard, [])

    %{
      window_ms: Keyword.get(config, :window_ms, :timer.minutes(10)),
      max_per_user: Keyword.get(config, :max_per_user, 20)
    }
  end

  @impl true
  def init(nil) do
    @table = :ets.new(@table, [:named_table, :public, :set, write_concurrency: true])
    {:ok, schedule_sweep(nil)}
  end

  # Counters of past windows are dropped once per window.
  @impl true
  def handle_info(:sweep, timer) do
    current = window(config())
    _ = :ets.select_delete(@table, [{{{:_, :_, :"$1"}, :_}, [{:<, :"$1", current}], [true]}])
    {:noreply, schedule_sweep(timer)}
  end

  defp schedule_sweep(_old), do: Process.send_after(self(), :sweep, config().window_ms)
end
