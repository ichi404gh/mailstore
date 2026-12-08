defmodule Mailstore.Mailbox.AccountServer do
  @moduledoc """
  One process per active account (all of its folders), never one per client.

  * Started lazily by the first caller (an IMAP session selecting a folder, a delivery,
    an APPEND). Concurrent starts are safe: the name is registered atomically, so the
    loser gets `{:error, {:already_started, pid}}` and uses the winner's pid.
  * Lives while it has subscribers, then for `:account_idle_timeout` after the last
    activity, then stops with `:normal`. Nothing to save: the database is the truth.
  * Never restarted by its supervisor (`restart: :temporary`): the next caller starts a
    new one (`ensure/1`), and sessions that had it monitored resubscribe. A restart
    would bring nothing back, and restarts of a million actors would count against one
    supervisor's limit: a few crashes in a row on a node would stop all of its actors.
  * A database error while it updates its state from a delivery or after a write
    (`FolderCache.advance/6` reads the UIDs it has not heard about) stops it with
    `{:shutdown, :unavailable}` after the reply: its sessions resubscribe and resync.
  * Serializes writes for the account and pushes deltas to the sessions that have the
    affected folder selected. Reads (FETCH, SEARCH) go straight to the shard
    (`Mailstore.Mailbox` read functions).
  * Keeps the state of the folders sessions open: all UIDs and unseen UIDs, as
    `Mailstore.Core.UidMap` runs (a 2 000-message folder without holes is ~200 bytes),
    and the keywords in use (for the FLAGS response).
    Loaded on the first subscribe, kept current by its own writes, dropped on COPY/MOVE
    into the folder and on `reload_all/0`. SELECT and SEARCH UNSEEN read it instead of
    the database.

  Placement: the actor of an account runs on its owner node (`Mailbox.Placement`,
  rendezvous hashing over the cluster members); calls and delivery notifications from
  any node are routed there with `:erpc`, and the actor pushes to sessions on any
  node. Correctness does not depend on there being exactly one actor (during a
  membership change there can briefly be two); see `Mailstore.Mailbox.Commands`.

  Delivery writes behind the actor's back (`Mailstore.Mailbox.deliver/1`, group commit
  across accounts) and then tells it what it stored (`delivered/2`). New UIDs of a
  folder therefore come from several writers, and notifications may arrive out of
  order; sessions must still see each UID once and in ascending order. The actor keeps
  per folder the first UID it has not announced yet (`next_uid`). UIDs of a folder are
  committed in ascending order (the folder row stays locked from UID allocation to
  commit), so when new UIDs start above `next_uid`, the ones in between are already
  committed by a writer whose notification is still on its way: the actor reads them
  from the database and announces them first, and skips them when that notification
  arrives.

  `subscribe/3` returns the folder view plus a snapshot taken atomically with the
  subscription: `:uids` (a `UidMap`), `:first_unseen` (UID or nil), `:keywords` and
  `:recent` (UIDs that are \\Recent for this session).

  \\Recent (RFC 3501 2.3.2): a message is recent in exactly one session, the first that
  selects the folder read-write after it arrived, or the read-write session that has the
  folder selected when it arrives (its push is `{:exists, uids, view, :recent}`). The
  actor tracks the first unclaimed UID per folder in memory, starting from
  `folders.recent_uid`, and writes it back when it stops (one UPDATE per actor
  lifetime, none on SELECT). After a crash some messages are \\Recent again, which is
  harmless: \\Recent is advisory and gone in IMAP4rev2. Every change
  after it arrives as a push, so the session needs no database query and has no window
  in which a change could be missed.

  Subscriber messages: `{:mailstore, folder_id, event}` where event is one of
  `{:exists, uids, view}`, `{:flags, changes, modseq}`, `{:expunge, uids, modseq}`,
  `{:reload, view}`, `{:renamed, view}` (the folder or one above it was renamed: the
  view has the new name), `:deleted` (the folder no longer exists); see `t:event/0`. A
  session should monitor the pid returned by `subscribe/3` and resubscribe (then resync
  by MODSEQ) if it goes down.
  """
  use GenServer, restart: :temporary
  require Logger

  alias Mailstore.Core.{Flags, FolderName, NewMessage, UidMap}
  alias Mailstore.Directory
  alias Mailstore.Mailbox.AccountServer.{FolderCache, State}
  alias Mailstore.Mailbox.{Commands, Placement, Unavailable}
  alias Mailstore.Shards

  @registry Mailstore.Mailbox.Registry
  @supervisor Mailstore.Mailbox.AccountSupervisor
  # How long a caller waits for the actor (config :actor_call_timeout).
  @call_timeout 15_000
  # Folder limits per account (config :folder_limits): CREATE and RENAME stop there.
  @max_folders 1_000
  @max_depth 16

  @typedoc """
  What `subscribe/3` returns: the folder plus a snapshot taken atomically with the
  subscription. `:keywords` sorted, `:recent` the UIDs that are \\Recent for this
  session.
  """
  @type view :: %{
          id: integer,
          name: String.t(),
          special_use: String.t() | nil,
          uidvalidity: pos_integer,
          uidnext: pos_integer,
          recent_uid: pos_integer,
          highest_modseq: non_neg_integer,
          retained_from_uid: pos_integer | nil,
          messages_count: non_neg_integer,
          unseen_count: non_neg_integer,
          bytes: non_neg_integer,
          uids: UidMap.t(),
          first_unseen: pos_integer | nil,
          keywords: [String.t()],
          recent: [pos_integer]
        }

  @typedoc "What `status/2` returns: the folder plus how many messages are \\Recent."
  @type status :: %{
          id: integer,
          name: String.t(),
          special_use: String.t() | nil,
          uidvalidity: pos_integer,
          uidnext: pos_integer,
          recent_uid: pos_integer,
          highest_modseq: non_neg_integer,
          retained_from_uid: pos_integer | nil,
          messages_count: non_neg_integer,
          unseen_count: non_neg_integer,
          bytes: non_neg_integer,
          recent: non_neg_integer
        }

  @typedoc "A flag change as `store_flags/5` returns it and sessions get it pushed."
  @type flag_update :: %{uid: pos_integer, flags: [String.t()], modseq: pos_integer}

  @typedoc "COPY / MOVE result: the destination's UIDVALIDITY and `{src_uid, dst_uid}`."
  @type copy_result :: %{uidvalidity: pos_integer, mapping: [{pos_integer, pos_integer}]}

  @typedoc """
  Pushed to subscribed sessions as `{:mailstore, folder_id, event}` (see the moduledoc).
  The folder in `:exists`, `:reload` and `:renamed` is the actor's current view of it.
  """
  @type event ::
          {:exists, [pos_integer, ...], State.folder()}
          | {:exists, [pos_integer, ...], State.folder(), :recent}
          | {:flags, [flag_update, ...], pos_integer}
          | {:expunge, [pos_integer], pos_integer | nil}
          | {:reload, State.folder()}
          | {:renamed, State.folder()}
          | :deleted

  @typedoc """
  Errors any call can return: `:unknown_account`; `:tenant_moved` (the tenant was
  still being moved to another shard after the retries); a database exception that is
  not transient (a bug: transient ones raise `Mailstore.Mailbox.Unavailable`); or why
  the actor failed to start.
  """
  @type call_error :: :unknown_account | :tenant_moved | Exception.t() | term

  # ---- placement ----------------------------------------------------------

  @doc """
  Find or start the actor for an account on this node. `{:error, :unknown_account}`
  when the directory does not know it.
  """
  @spec ensure(integer) :: {:ok, pid} | {:error, :unknown_account | term}
  def ensure(account_id) do
    case Registry.lookup(@registry, account_id) do
      [{pid, _}] ->
        {:ok, pid}

      [] ->
        case DynamicSupervisor.start_child(@supervisor, {__MODULE__, account_id}) do
          {:ok, pid} -> {:ok, pid}
          {:error, {:already_started, pid}} -> {:ok, pid}
          :ignore -> {:error, :unknown_account}
          {:error, reason} -> {:error, reason}
        end
    end
  end

  @doc "The actor of an account on this node, or nil."
  @spec whereis(integer) :: pid | nil
  def whereis(account_id) do
    case Registry.lookup(@registry, account_id) do
      [{pid, _}] -> pid
      [] -> nil
    end
  end

  @doc "Started by `ensure/1` under the account supervisor; `:ignore` for an unknown account."
  @spec start_link(integer) :: GenServer.on_start()
  def start_link(account_id),
    do:
      GenServer.start_link(__MODULE__, account_id,
        name: {:via, Registry, {@registry, account_id}}
      )

  # ---- API ----------------------------------------------------------------

  @doc """
  Select a folder: returns {:ok, actor_pid, view} and starts pushing deltas to the caller.
  `read_only: true` (EXAMINE) shows \\Recent messages without claiming them.
  """
  @spec subscribe(integer, String.t(), keyword) ::
          {:ok, pid, view} | {:error, :no_such_folder | call_error}
  def subscribe(account_id, folder, opts \\ []),
    do: call(account_id, {:subscribe, folder, self(), Keyword.get(opts, :read_only, false)})

  @doc "Stops the pushes to the caller (UNSELECT, CLOSE, logout)."
  @spec unsubscribe(integer) :: :ok | {:error, call_error}
  def unsubscribe(account_id), do: call(account_id, {:unsubscribe, self()})

  @doc "SELECT/STATUS data from memory: no database round trip."
  @spec status(integer, String.t()) :: {:ok, status} | {:error, :no_such_folder | call_error}
  def status(account_id, folder), do: call(account_id, {:status, folder})

  @doc "SEARCH UNSEEN from memory: {:ok, UidMap of unseen UIDs}."
  @spec unseen(integer, String.t()) :: {:ok, UidMap.t()} | {:error, :no_such_folder | call_error}
  def unseen(account_id, folder), do: call(account_id, {:unseen, folder})

  @doc """
  Append `Mailstore.Core.NewMessage`s (at least one). Returns {:ok, uids}. Options:
  `:stored_at` (default now); `:quota`, the account's quota in bytes (nil: none):
  `{:error, :over_quota}` if the messages would take the account over it.
  """
  @spec append(integer, String.t(), [NewMessage.t(), ...], keyword) ::
          {:ok, [pos_integer]} | {:error, :no_such_folder | :over_quota | call_error}
  def append(account_id, folder, msgs, opts \\ []),
    do: call(account_id, {:append, folder, msgs, opts})

  @doc """
  STORE: op is `:add`, `:remove` or `:replace`. Returns {:ok, changes}, only the
  messages whose flags changed; the other sessions on the folder get them pushed.
  """
  @spec store_flags(integer, String.t(), [pos_integer], :add | :remove | :replace, [String.t()]) ::
          {:ok, [flag_update]} | {:error, :no_such_folder | call_error}
  def store_flags(account_id, folder, uids, op, flags),
    do: call(account_id, {:store, folder, uids, op, flags})

  @doc """
  EXPUNGE (`:all`) / UID EXPUNGE (`uids`): removes the messages flagged \\Deleted.
  Returns {:ok, expunged_uids}.
  """
  @spec expunge(integer, String.t(), [pos_integer] | :all) ::
          {:ok, [pos_integer]} | {:error, :no_such_folder | call_error}
  def expunge(account_id, folder, uids \\ :all), do: call(account_id, {:expunge, folder, uids})

  @doc """
  CREATE, with any missing parents. Errors: `:invalid_name`, `:already_exists`,
  `:too_many_folders`, `:too_deep` (limits: `config :mailstore, :folder_limits`).
  """
  @spec create_folder(integer, String.t()) ::
          :ok
          | {:error, :invalid_name | :already_exists | :too_many_folders | :too_deep | call_error}
  def create_folder(account_id, name), do: call(account_id, {:create_folder, name})

  @doc """
  DELETE with all messages. Errors: `:no_such_folder`, `:inbox`, `:has_children`
  (delete the children first, as Dovecot requires). Sessions that have it selected get
  `:deleted`.
  """
  @spec delete_folder(integer, String.t()) ::
          :ok | {:error, :no_such_folder | :inbox | :has_children | call_error}
  def delete_folder(account_id, name), do: call(account_id, {:delete_folder, name})

  @doc """
  RENAME, children included; UIDs and UIDVALIDITY stay. Errors: `:no_such_folder`,
  `:already_exists`, `:inbox` (renaming INBOX is not supported), `:invalid_name`,
  `:into_itself`, and the limits of `create_folder/2`. Sessions on a renamed folder get
  `{:renamed, view}`.
  """
  @spec rename_folder(integer, String.t(), String.t()) ::
          :ok
          | {:error,
             :no_such_folder
             | :already_exists
             | :inbox
             | :invalid_name
             | :into_itself
             | :too_many_folders
             | :too_deep
             | call_error}
  def rename_folder(account_id, old, new), do: call(account_id, {:rename_folder, old, new})

  @doc "SUBSCRIBE / UNSUBSCRIBE an existing folder. Error: `:no_such_folder`."
  @spec set_subscribed(integer, String.t(), boolean) ::
          :ok | {:error, :no_such_folder | call_error}
  def set_subscribed(account_id, name, on?), do: call(account_id, {:set_subscribed, name, on?})

  @doc """
  COPY `uids` of folder `from` into folder `to`. Returns {:ok, %{uidvalidity, mapping:
  [{src_uid, dst_uid}]}} (for COPYUID); UIDs that do not exist are left out. Option
  `:quota` as for `append/4`.
  """
  @spec copy(integer, String.t(), [pos_integer], String.t(), keyword) ::
          {:ok, copy_result} | {:error, :no_such_folder | :over_quota | call_error}
  def copy(account_id, from, uids, to, opts \\ []),
    do: call(account_id, {:copy, from, uids, to, opts})

  @doc """
  MOVE: COPY, then expunge the originals, in one transaction. Same result as `copy/4`;
  sessions on `from` get EXPUNGE.
  """
  @spec move(integer, String.t(), [pos_integer], String.t()) ::
          {:ok, copy_result} | {:error, :no_such_folder | call_error}
  def move(account_id, from, uids, to), do: call(account_id, {:move, from, uids, to})

  @doc """
  Messages stored by a group commit (`Mailstore.Mailbox.deliver/1`). Only a running actor
  needs to hear about it: one that starts later reads the folders after the commit.
  `update`: `%{folder_id, uids, unseen, keywords, counters}`.
  """
  @spec delivered(integer, Commands.folder_update()) :: :ok
  def delivered(account_id, update) do
    owner = Placement.owner(account_id)
    if owner != node(), do: :erpc.cast(owner, __MODULE__, :delivered_local, [account_id, update])
    # Also a local actor, if any: the owner is here, or an old one is still handing over.
    delivered_local(account_id, update)
  end

  @doc false
  @spec delivered_local(integer, Commands.folder_update()) :: :ok
  def delivered_local(account_id, update) do
    case whereis(account_id) do
      nil -> :ok
      pid -> GenServer.cast(pid, {:delivered, update})
    end
  end

  @doc false
  # A tenant moved to another shard: its actors here hold the old shard's repo.
  @spec stop_local([integer]) :: :ok
  def stop_local(account_ids) do
    account_ids
    |> Enum.map(&whereis/1)
    |> Enum.reject(&is_nil/1)
    |> Enum.each(&DynamicSupervisor.terminate_child(@supervisor, &1))
  end

  @doc "Ask every actor in the cluster to reload folder state (after retention jobs)."
  @spec reload_all() :: :ok
  def reload_all do
    for n <- Placement.members(), n != node(), do: :erpc.cast(n, __MODULE__, :reload_local, [])
    reload_local()
  end

  @doc """
  Reload the actors of these accounts wherever they run, e.g. after retention changed
  their folders: their sessions resync and see EXPUNGE for what went.
  """
  @spec reload([integer]) :: :ok
  def reload(account_ids) do
    for n <- Placement.members(),
        n != node(),
        do: :erpc.cast(n, __MODULE__, :reload_local, [account_ids])

    reload_local(account_ids)
  end

  @doc false
  @spec reload_local([integer]) :: :ok
  def reload_local(account_ids) when is_list(account_ids) do
    for id <- account_ids, pid = whereis(id), do: GenServer.cast(pid, :reload)
    :ok
  end

  @doc false
  @spec reload_local() :: :ok
  def reload_local do
    for pid <- Registry.select(@registry, [{{:_, :"$1", :_}, [], [:"$1"]}]),
        do: GenServer.cast(pid, :reload)

    :ok
  end

  # To the owner node. If it has just gone away, wait for the members to update and
  # ask the new owner. (A write that reached a node which then died may be repeated:
  # a duplicate is the lesser evil than a lost APPEND.)
  defp call(account_id, msg, attempts \\ 5, moved \\ 30) do
    owner = Placement.owner(account_id)

    result =
      if owner == node() do
        local_call(account_id, msg)
      else
        try do
          :erpc.call(owner, __MODULE__, :local_call, [account_id, msg], call_timeout() + 1_000)
        catch
          :error, {:erpc, :noconnection} when attempts > 1 ->
            Process.sleep(200)
            {:retry, :noconnection}
        end
      end

    case result do
      {:retry, :noconnection} ->
        call(account_id, msg, attempts - 1, moved)

      # The tenant moved to another shard: until the directory switch is visible the
      # write keeps hitting the fenced old shard, so wait a little between tries.
      {:error, :tenant_moved} when moved > 1 ->
        Process.sleep(100)
        call(account_id, msg, attempts, moved - 1)

      {:error, :unavailable} ->
        raise Unavailable

      other ->
        other
    end
  end

  @doc false
  # Runs on the owner node. The actor may be stopping (idle timeout, or handed over
  # to another node) just as we call it: retry with a fresh one.
  @spec local_call(integer, term, pos_integer) :: term
  def local_call(account_id, msg, attempts \\ 3) do
    case ensure(account_id) do
      {:ok, pid} ->
        timeout = call_timeout()

        try do
          with {:error, :tenant_moved} = moved <- GenServer.call(pid, msg, timeout) do
            # Look the tenant's shard up again here, where the next actor will start.
            Directory.Cache.refresh()
            moved
          end
        catch
          :exit, {reason, _} when attempts > 1 ->
            if stopping?(reason),
              do: local_call(account_id, msg, attempts - 1),
              else: exit({reason, {GenServer, :call, [pid, msg, timeout]}})
        end

      {:error, _} = error ->
        error
    end
  end

  defp call_timeout, do: Application.get_env(:mailstore, :actor_call_timeout, @call_timeout)

  defp stopping?(reason),
    do: reason in [:noproc, :normal, :shutdown] or match?({:shutdown, _}, reason)

  # ---- server -------------------------------------------------------------

  @impl true
  def init(account_id) do
    case Directory.get_account(account_id) do
      nil ->
        :ignore

      account ->
        # So that terminate/2 runs on supervisor shutdown too and saves \\Recent.
        Process.flag(:trap_exit, true)
        idle_timeout = Application.get_env(:mailstore, :account_idle_timeout, :timer.minutes(10))
        repo = Shards.repo(account.tenant_id)
        st = State.new(account_id, account.tenant_id, repo, idle_timeout)
        {:ok, st, st.idle_timeout}
    end
  end

  @impl true
  def handle_call({:subscribe, name, pid, read_only}, _from, st) do
    with {:ok, f} <- State.folder(st, name),
         {:ok, cache, st} <- cached(st, f) do
      {recent, st} = State.subscribe(st, pid, f, cache, read_only)

      view =
        Map.merge(f, %{
          uids: cache.uids,
          first_unseen: UidMap.uid(cache.unseen, 1),
          keywords: cache.keywords |> MapSet.to_list() |> Enum.sort(),
          recent: recent
        })

      reply({:ok, self(), view}, st)
    else
      error -> reply(error, st)
    end
  end

  def handle_call({:unseen, name}, _from, st) do
    with {:ok, f} <- State.folder(st, name),
         {:ok, cache, st} <- cached(st, f) do
      reply({:ok, cache.unseen}, st)
    else
      error -> reply(error, st)
    end
  end

  def handle_call({:unsubscribe, pid}, _from, st), do: reply(:ok, State.unsubscribe(st, pid))

  def handle_call({:status, name}, _from, st) do
    case State.folder(st, name) do
      {:ok, f} -> reply({:ok, Map.put(f, :recent, State.recent_count(st, f))}, st)
      error -> reply(error, st)
    end
  end

  def handle_call({:append, name, msgs, opts}, _from, st) do
    {quota, opts} = Keyword.pop(opts, :quota)

    with {:ok, f} <- State.folder(st, name),
         :ok <- within_quota(st, quota, Enum.sum_by(msgs, & &1.size)),
         {:ok, {uids, counters}} <-
           tx(st, fn -> Commands.append(st.repo, f.id, st.tenant_id, msgs, opts) end) do
      unseen = for {m, uid} <- Enum.zip(msgs, uids), not Flags.seen?(m.flags_mask), do: uid
      keywords = Enum.flat_map(msgs, & &1.keywords)
      st = advance(st, State.norm(name), uids, unseen, keywords, counters)
      reply({:ok, uids}, st)
    else
      error -> reply(error, st)
    end
  end

  def handle_call({:store, name, uids, op, flags}, _from, st) do
    {mask, kws} = Flags.parse(flags)

    with {:ok, f} <- State.folder(st, name),
         {:ok, {changes, modseq, counters}} <-
           tx(st, fn -> Commands.store_flags(st.repo, f.id, uids, op, mask, kws) end) do
      st = st |> State.put_counters(name, counters) |> FolderCache.put_flags(f.id, changes)

      changes =
        Enum.map(
          changes,
          &%{uid: &1.uid, flags: Flags.to_list(&1.mask, &1.keywords), modseq: modseq}
        )

      if changes != [], do: State.notify(st, f.id, {:flags, changes, modseq})
      reply({:ok, changes}, st)
    else
      error -> reply(error, st)
    end
  end

  def handle_call({:expunge, name, uids}, _from, st) do
    with {:ok, f} <- State.folder(st, name),
         {:ok, {expunged, modseq, counters}} <-
           tx(st, fn -> Commands.expunge(st.repo, f.id, uids) end) do
      st = st |> State.put_counters(name, counters) |> FolderCache.forget(f.id, expunged)
      if expunged != [], do: State.notify(st, f.id, {:expunge, expunged, modseq})
      reply({:ok, expunged}, st)
    else
      error -> reply(error, st)
    end
  end

  def handle_call({:copy, from, uids, to, opts}, _from, st) do
    max_bytes = if quota = opts[:quota], do: max(quota - State.usage(st), 0)

    with {:ok, src} <- State.folder(st, from),
         {:ok, dst} <- State.folder(st, to),
         {:ok, {mapping, counters}} <-
           tx(st, fn -> Commands.copy(st.repo, src.id, uids, dst.id, max_bytes: max_bytes) end) do
      # Copies keep their source flags, which the actor may not have: reload on next use.
      st =
        st
        |> FolderCache.drop(dst.id)
        |> advance(State.norm(to), Enum.map(mapping, &elem(&1, 1)), [], [], counters)

      reply({:ok, %{uidvalidity: dst.uidvalidity, mapping: mapping}}, st)
    else
      error -> reply(error, st)
    end
  end

  def handle_call({:move, from, uids, to}, _from, st) do
    with {:ok, src} <- State.folder(st, from),
         {:ok, dst} <- State.folder(st, to),
         {:ok, result} <- tx(st, fn -> move_tx(st.repo, src.id, uids, dst.id) end) do
      {mapping, dst_counters, expunged, modseq, src_counters} = result

      st =
        st
        |> State.put_counters(from, src_counters)
        |> FolderCache.drop(dst.id)
        |> FolderCache.forget(src.id, expunged)

      if mapping != [], do: State.notify(st, src.id, {:expunge, expunged, modseq})
      dst_uids = Enum.map(mapping, &elem(&1, 1))
      st = advance(st, State.norm(to), dst_uids, [], [], dst_counters)

      reply({:ok, %{uidvalidity: dst.uidvalidity, mapping: mapping}}, st)
    else
      error -> reply(error, st)
    end
  end

  def handle_call({:create_folder, name}, _from, st) do
    with {:ok, name} <- FolderName.normalize(name),
         :ok <- absent(st, name),
         missing = State.missing_parents(st, name),
         :ok <- folder_limits(st, length(missing) + 1, FolderName.depth(name)),
         {:ok, :ok} <-
           tx(st, fn ->
             Commands.create_folders(st.repo, st.tenant_id, st.account_id, missing ++ [name])
           end) do
      reply(:ok, State.reload_folders(st))
    else
      error -> reply(error, st)
    end
  end

  def handle_call({:set_subscribed, name, on?}, _from, st) do
    with {:ok, f} <- State.folder(st, name),
         {:ok, :ok} <- tx(st, fn -> Commands.set_subscribed(st.repo, f.id, on?) end) do
      reply(:ok, st)
    else
      error -> reply(error, st)
    end
  end

  def handle_call({:delete_folder, name}, _from, st) do
    with {:ok, name} <- FolderName.normalize(name),
         {:ok, f} <- State.folder(st, name),
         :ok <- check(name != "INBOX", :inbox),
         :ok <- check(not State.has_children?(st, name), :has_children),
         {:ok, :ok} <- tx(st, fn -> Commands.delete_folder(st.repo, f.id) end) do
      State.notify(st, f.id, :deleted)
      reply(:ok, st |> State.reload_folders() |> FolderCache.drop(f.id))
    else
      {:error, :invalid_name} -> reply({:error, :no_such_folder}, st)
      error -> reply(error, st)
    end
  end

  def handle_call({:rename_folder, old, new}, _from, st) do
    with {:ok, old} <- FolderName.normalize(old),
         {:ok, _} <- State.folder(st, old),
         {:ok, new} <- FolderName.normalize(new),
         :ok <- check(old != "INBOX", :inbox),
         :ok <- absent(st, new),
         :ok <- check(not FolderName.within?(new, old), :into_itself),
         missing = State.missing_parents(st, new),
         :ok <- folder_limits(st, length(missing), renamed_depth(st, old, new)),
         {:ok, renamed} <- tx(st, fn -> rename_tx(st, old, new, missing) end) do
      st = State.reload_folders(st)
      for {id, name} <- renamed, do: State.notify(st, id, {:renamed, st.folders[name]})
      reply(:ok, st)
    else
      error -> reply(error, st)
    end
  end

  @impl true
  def handle_cast({:delivered, update}, st) do
    case State.folder_by_id(st, update.folder_id) do
      nil ->
        noreply(st)

      {name, _f} ->
        %{uids: uids, unseen: unseen, keywords: keywords, counters: counters} = update
        noreply(advance(st, name, uids, unseen, keywords, counters))
    end
  end

  # Sessions resync from the database after {:reload, view}: start counting from there.
  def handle_cast(:reload, st) do
    st = State.reset(st)
    State.notify_reload(st)
    noreply(st)
  end

  @impl true
  def handle_info({:DOWN, ref, :process, pid, _reason}, st),
    do: noreply(State.subscriber_down(st, pid, ref))

  def handle_info(:timeout, st) do
    if map_size(st.subs) == 0, do: {:stop, :normal, st}, else: noreply(st)
  end

  def handle_info({:EXIT, _pid, _reason}, st), do: noreply(st)
  def handle_info(:unavailable, st), do: {:stop, {:shutdown, :unavailable}, st}
  def handle_info(:tenant_moved, st), do: {:stop, {:shutdown, :tenant_moved}, st}

  # Writes \Recent positions back: one UPDATE per actor lifetime.
  @impl true
  def terminate(_reason, st) do
    case State.recent_to_save(st) do
      [] ->
        :ok

      changed ->
        {ids, froms} = Enum.unzip(changed)

        st.repo.query!(
          """
          UPDATE folders f SET recent_uid = v.r
          FROM unnest($1::bigint[], $2::bigint[]) AS v(id, r)
          WHERE f.id = v.id AND f.recent_uid < v.r
          """,
          [ids, froms]
        )

        :ok
    end
  rescue
    e in [Postgrex.Error, DBConnection.ConnectionError] ->
      Logger.warning("account #{st.account_id}: \\Recent not saved: #{Exception.message(e)}")
      :ok
  end

  # ---- helpers ------------------------------------------------------------

  # MOVE = COPY + \Deleted + UID EXPUNGE, in one transaction.
  defp within_quota(_st, nil, _bytes), do: :ok

  defp within_quota(st, quota, bytes),
    do: if(State.usage(st) + bytes <= quota, do: :ok, else: {:error, :over_quota})

  # `added` new folders, the deepest of them `depth` levels deep.
  defp folder_limits(st, added, depth) do
    limits = Application.get_env(:mailstore, :folder_limits, [])

    cond do
      depth > Keyword.get(limits, :max_depth, @max_depth) ->
        {:error, :too_deep}

      map_size(st.folders) + added > Keyword.get(limits, :max_folders, @max_folders) ->
        {:error, :too_many_folders}

      true ->
        :ok
    end
  end

  # Depth of the deepest folder a RENAME of `old` (children included) to `new` makes.
  defp renamed_depth(st, old, new) do
    below =
      for name <- Map.keys(st.folders),
          FolderName.within?(name, old),
          reduce: 0,
          do: (deepest -> max(deepest, FolderName.depth(name) - FolderName.depth(old)))

    FolderName.depth(new) + below
  end

  defp move_tx(repo, src_id, uids, dst_id) do
    {mapping, dst_counters} = Commands.copy(repo, src_id, uids, dst_id)
    moved = Enum.map(mapping, &elem(&1, 0))

    {expunged, modseq, src_counters} =
      if moved == [] do
        {[], nil, nil}
      else
        _ = Commands.store_flags(repo, src_id, moved, :add, Flags.deleted(), [])
        Commands.expunge(repo, src_id, moved)
      end

    {mapping, dst_counters, expunged, modseq, src_counters}
  end

  defp rename_tx(st, old, new, missing_parents) do
    if missing_parents != [],
      do: :ok = Commands.create_folders(st.repo, st.tenant_id, st.account_id, missing_parents)

    Commands.rename_folder(st.repo, st.account_id, old, new)
  end

  defp check(true, _error), do: :ok
  defp check(false, error), do: {:error, error}

  defp absent(st, name), do: check(not Map.has_key?(st.folders, name), :already_exists)

  defp tx(st, fun) do
    st.repo.transaction(fun)
  rescue
    Shards.TenantMoved ->
      # This actor's repo is the old shard: stop after replying; the caller retries
      # and the next actor starts on the tenant's new shard.
      send(self(), :tenant_moved)
      {:error, :tenant_moved}

    # The cold tier failed (COPY and MOVE read bodies from it): nothing was written.
    e in Unavailable ->
      Logger.warning("account #{st.account_id}: #{Exception.message(e)}")
      {:error, :unavailable}

    e in [Postgrex.Error, DBConnection.ConnectionError] ->
      db_error(st, e)
  end

  # FolderCache.advance/6 reads committed UIDs it has not heard about. If the shard
  # fails there, the cache cannot be brought up to date: stop once the caller has its
  # reply, and let the sessions resubscribe and resync from the database.
  defp advance(st, name, uids, unseen, keywords, counters) do
    FolderCache.advance(st, name, uids, unseen, keywords, counters)
  rescue
    e in [Postgrex.Error, DBConnection.ConnectionError] ->
      Logger.warning(
        "account #{st.account_id}: folder state not updated, stopping: " <>
          Exception.message(e)
      )

      send(self(), :unavailable)
      st
  end

  defp cached(st, f) do
    {cache, st} = FolderCache.fetch(st, f)
    {:ok, cache, st}
  rescue
    e in [Postgrex.Error, DBConnection.ConnectionError] -> db_error(st, e)
  end

  # A failover or a lost connection: the caller gets `Mailstore.Mailbox.Unavailable`
  # and may retry. Anything else is a bug and is passed on as is.
  defp db_error(st, e) do
    if Unavailable.transient?(e) do
      Logger.warning("account #{st.account_id}: shard unavailable: #{Exception.message(e)}")
      {:error, :unavailable}
    else
      Logger.error("account #{st.account_id}: #{Exception.message(e)}")
      {:error, e}
    end
  end

  defp reply(result, st), do: {:reply, result, st, State.timeout(st)}
  defp noreply(st), do: {:noreply, st, State.timeout(st)}
end
