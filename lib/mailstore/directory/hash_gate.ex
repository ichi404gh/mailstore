defmodule Mailstore.Directory.HashGate do
  @moduledoc """
  Caps how many password hashes (PBKDF2, `Mailstore.Directory.Password`) a node
  computes at once.

  A hash takes milliseconds of a dirty CPU scheduler. Without a cap, a flood of LOGINs
  with wrong passwords (only successes are cached) would occupy every dirty scheduler
  and delay everything else that needs one, real logins included. Callers beyond the
  cap wait in a bounded queue, in order; when the queue is full too, `run/1` answers
  `{:error, :busy}` at once and the client is told to retry.

  Config `:hash_gate`: `concurrency` (default half the schedulers, at least 1) and
  `queue` (default 256 waiting callers). The process only hands out slots; the hash
  runs in the caller. A caller that dies while holding or waiting for a slot is noticed
  by its monitor.
  """
  use GenServer

  @doc """
  Starts the gate. Options: `:name` (default `#{inspect(__MODULE__)}`), and
  `:concurrency` / `:queue` over the `:hash_gate` config.
  """
  @spec start_link(keyword) :: GenServer.on_start()
  def start_link(opts \\ []),
    do: GenServer.start_link(__MODULE__, opts, name: Keyword.get(opts, :name, __MODULE__))

  @doc "Runs `fun` once a slot is free: `{:ok, result}`, or `{:error, :busy}`."
  @spec run((-> result), GenServer.server()) :: {:ok, result} | {:error, :busy} when result: var
  def run(fun, gate \\ __MODULE__) do
    case GenServer.call(gate, :acquire, :infinity) do
      :ok ->
        try do
          {:ok, fun.()}
        after
          GenServer.cast(gate, {:release, self()})
        end

      :busy ->
        {:error, :busy}
    end
  end

  @impl true
  def init(opts) do
    config = Keyword.merge(Application.get_env(:mailstore, :hash_gate, []), opts)

    {:ok,
     %{
       limit: Keyword.get(config, :concurrency, max(1, div(System.schedulers_online(), 2))),
       max_queue: Keyword.get(config, :queue, 256),
       # pid => monitor ref, for the callers holding a slot
       holders: %{},
       queue: :queue.new()
     }}
  end

  @impl true
  def handle_call(:acquire, {pid, _} = from, st) do
    cond do
      map_size(st.holders) < st.limit ->
        {:reply, :ok, grant(st, pid)}

      :queue.len(st.queue) < st.max_queue ->
        {:noreply, %{st | queue: :queue.in({from, Process.monitor(pid)}, st.queue)}}

      true ->
        {:reply, :busy, st}
    end
  end

  @impl true
  def handle_cast({:release, pid}, st), do: {:noreply, st |> release(pid) |> next()}

  @impl true
  def handle_info({:DOWN, ref, :process, pid, _reason}, st) do
    case st.holders do
      %{^pid => ^ref} ->
        {:noreply, st |> release(pid) |> next()}

      _ ->
        queue = :queue.filter(fn {_from, r} -> r != ref end, st.queue)
        {:noreply, %{st | queue: queue}}
    end
  end

  defp grant(st, pid), do: %{st | holders: Map.put(st.holders, pid, Process.monitor(pid))}

  defp release(st, pid) do
    case Map.pop(st.holders, pid) do
      {nil, _} ->
        st

      {ref, holders} ->
        Process.demonitor(ref, [:flush])
        %{st | holders: holders}
    end
  end

  # Hands freed slots to the waiters, oldest first.
  defp next(st) do
    with true <- map_size(st.holders) < st.limit,
         {{:value, {{pid, _} = from, ref}}, queue} <- :queue.out(st.queue) do
      Process.demonitor(ref, [:flush])
      GenServer.reply(from, :ok)
      next(grant(%{st | queue: queue}, pid))
    else
      _ -> st
    end
  end
end
