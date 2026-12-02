defmodule Mailstore.Mailbox.AccountServer.State do
  @moduledoc """
  State of an account actor (`Mailstore.Mailbox.AccountServer`) and the operations on
  it that do not write to the database: the folder table and its counters, \\Recent
  tracking, subscribed sessions and the pushes to them.

  The per-folder message state (UIDs, unseen, keywords) is in `cache`, see
  `Mailstore.Mailbox.AccountServer.FolderCache`.
  """
  alias Mailstore.Core.{FolderName, UidMap}
  alias Mailstore.Mailbox.AccountServer.FolderCache
  alias Mailstore.Mailbox.Queries

  @typedoc "A folder row as the actor keeps it; also the `view` sent to sessions."
  @type folder :: %{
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
          bytes: non_neg_integer
        }

  @typedoc "Folder counters returned by `Mailstore.Mailbox.Commands` writes."
  @type counters :: %{
          uidnext: pos_integer,
          highest_modseq: non_neg_integer,
          messages_count: non_neg_integer,
          unseen_count: non_neg_integer,
          bytes: non_neg_integer
        }

  @typedoc "A subscribed session: the folder it has selected, its monitor, read-write?"
  @type subscription :: {folder_id :: integer, reference, read_write :: boolean}

  @type t :: %__MODULE__{
          account_id: integer,
          tenant_id: integer,
          repo: module,
          idle_timeout: timeout,
          folders: %{String.t() => folder},
          recent_from: %{integer => pos_integer},
          next_uid: %{integer => pos_integer},
          cache: %{integer => FolderCache.t()},
          subs: %{pid => subscription}
        }

  @enforce_keys [:account_id, :tenant_id, :repo, :idle_timeout]
  defstruct [
    :account_id,
    :tenant_id,
    :repo,
    :idle_timeout,
    # Normalized name => folder.
    folders: %{},
    # Folder id => first UID not yet claimed as \Recent by a session.
    recent_from: %{},
    # Folder id => first UID not yet announced to sessions.
    next_uid: %{},
    # Folder id => FolderCache, for folders sessions have opened.
    cache: %{},
    subs: %{}
  ]

  @folder_fields [
    :id,
    :name,
    :special_use,
    :uidvalidity,
    :uidnext,
    :recent_uid,
    :highest_modseq,
    :retained_from_uid,
    :messages_count,
    :unseen_count,
    :bytes
  ]

  @doc "State of a freshly started actor, with the account's folders loaded."
  @spec new(integer, integer, module, timeout) :: t
  def new(account_id, tenant_id, repo, idle_timeout) do
    reload_folders(%__MODULE__{
      account_id: account_id,
      tenant_id: tenant_id,
      repo: repo,
      idle_timeout: idle_timeout
    })
  end

  ## Folders

  @doc """
  Reads the folder table again (after CREATE, DELETE, RENAME). \\Recent and announce
  positions of folders the actor already knows are kept.
  """
  @spec reload_folders(t) :: t
  def reload_folders(st), do: track_recent(%{st | folders: load_folders(st.repo, st.account_id)})

  @doc """
  Reads the folder table again and forgets all message state (after retention): the
  sessions resync from the database, so announcing starts over from there.
  """
  @spec reset(t) :: t
  def reset(st) do
    folders = load_folders(st.repo, st.account_id)
    next_uid = Map.new(Map.values(folders), &{&1.id, &1.uidnext})
    %{st | folders: folders, cache: %{}, next_uid: next_uid}
  end

  @doc "The folder named `name` (any case for INBOX)."
  @spec folder(t, String.t()) :: {:ok, folder} | {:error, :no_such_folder}
  def folder(st, name) do
    case Map.fetch(st.folders, norm(name)) do
      {:ok, f} -> {:ok, f}
      :error -> {:error, :no_such_folder}
    end
  end

  @doc "The folder with this id, or nil."
  @spec folder_by_id(t, integer) :: {String.t(), folder} | nil
  def folder_by_id(st, folder_id),
    do: Enum.find(st.folders, fn {_name, f} -> f.id == folder_id end)

  @doc """
  Bytes of all the account's messages (the quota usage), from the folder counters:
  every write the actor makes updates them, deliveries notify it, expiry reloads them.
  """
  @spec usage(t) :: non_neg_integer
  def usage(st), do: Enum.sum_by(Map.values(st.folders), & &1.bytes)

  @doc "Is there a folder inside `name`?"
  @spec has_children?(t, String.t()) :: boolean
  def has_children?(st, name),
    do: Enum.any?(Map.keys(st.folders), &(&1 != name and FolderName.within?(&1, name)))

  @doc "Parents of `name` that do not exist yet, outermost first."
  @spec missing_parents(t, String.t()) :: [String.t()]
  def missing_parents(st, name),
    do: Enum.reject(FolderName.parents(name), &Map.has_key?(st.folders, &1))

  @doc """
  The folder table key of a name: INBOX is case-insensitive in IMAP (also as a
  prefix), other names are case-sensitive. Invalid names are kept as they are.
  """
  @spec norm(String.t()) :: String.t()
  def norm(name) do
    case FolderName.normalize(name) do
      {:ok, name} -> name
      {:error, _} -> name
    end
  end

  @doc "Takes the counters a write returned (nil: the write did not change any)."
  @spec put_counters(t, String.t(), counters | nil) :: t
  def put_counters(st, _name, nil), do: st

  def put_counters(st, name, counters),
    do: update_in(st.folders[norm(name)], &Map.merge(&1, counters))

  @doc """
  Like `put_counters/3`, for counters from a delivery notification: they only move
  forward, and a notification can be older than what the actor has.
  """
  @spec merge_counters(t, String.t(), counters | nil) :: t
  def merge_counters(st, _name, nil), do: st

  def merge_counters(st, name, counters) do
    if counters.highest_modseq >= st.folders[name].highest_modseq,
      do: put_counters(st, name, counters),
      else: st
  end

  defp load_folders(repo, account_id) do
    repo.all(Queries.folders_of_account(account_id))
    |> Map.new(&{norm(&1.name), Map.take(&1, @folder_fields)})
  end

  ## \Recent and announced UIDs

  @doc "First UID of the folder not yet announced to sessions."
  @spec next_uid(t, folder) :: pos_integer
  def next_uid(st, f), do: Map.get(st.next_uid, f.id, f.uidnext)

  @doc "First UID of the folder not yet claimed as \\Recent."
  @spec recent_from(t, folder) :: pos_integer
  def recent_from(st, f), do: Map.get(st.recent_from, f.id, f.uidnext)

  @doc """
  STATUS RECENT: unclaimed messages. Without the folder state in memory, everything
  appended since the actor started (expunges need a selected session, which loads it).
  """
  @spec recent_count(t, folder) :: non_neg_integer
  def recent_count(st, f) do
    from = recent_from(st, f)

    case Map.get(st.cache, f.id) do
      nil -> max(f.uidnext - from, 0)
      cache -> length(UidMap.uids_between(cache.uids, from, UidMap.max_uid(cache.uids)))
    end
  end

  @doc "\\Recent positions to write back when the actor stops: `[{folder_id, recent_uid}]`."
  @spec recent_to_save(t) :: [{integer, pos_integer}]
  def recent_to_save(st) do
    for {_name, f} <- st.folders,
        from = Map.get(st.recent_from, f.id),
        from != nil and from > f.recent_uid,
        do: {f.id, from}
  end

  # Where each folder's \Recent and announced UIDs start when the actor first sees it.
  defp track_recent(st) do
    put_new = fn map, field ->
      Enum.reduce(Map.values(st.folders), map, &Map.put_new(&2, &1.id, Map.fetch!(&1, field)))
    end

    %{
      st
      | recent_from: put_new.(st.recent_from, :recent_uid),
        next_uid: put_new.(st.next_uid, :uidnext)
    }
  end

  ## Subscribers

  @doc """
  Subscribes session `pid` to folder `f` (replacing an earlier subscription) and
  returns the UIDs that are \\Recent for it. A read-write session claims them.
  """
  @spec subscribe(t, pid, folder, FolderCache.t(), read_only :: boolean) :: {[pos_integer], t}
  def subscribe(st, pid, f, cache, read_only) do
    st = unsubscribe(st, pid)
    st = put_in(st.subs[pid], {f.id, Process.monitor(pid), not read_only})
    recent = UidMap.uids_between(cache.uids, recent_from(st, f), UidMap.max_uid(cache.uids))
    st = if read_only, do: st, else: put_in(st.recent_from[f.id], f.uidnext)
    {recent, st}
  end

  @doc "Removes the subscription of `pid`, if any."
  @spec unsubscribe(t, pid) :: t
  def unsubscribe(st, pid) do
    case Map.pop(st.subs, pid) do
      {{_fid, ref, _rw}, subs} ->
        Process.demonitor(ref, [:flush])
        %{st | subs: subs}

      {nil, _} ->
        st
    end
  end

  @doc "A subscribed session went down: forget it."
  @spec subscriber_down(t, pid, reference) :: t
  def subscriber_down(st, pid, ref) do
    case st.subs do
      %{^pid => {_fid, ^ref, _rw}} -> %{st | subs: Map.delete(st.subs, pid)}
      _ -> st
    end
  end

  @doc "Sends `{:mailstore, folder_id, event}` to every session on the folder."
  @spec notify(t, integer, term) :: :ok
  def notify(st, folder_id, event) do
    for {pid, {^folder_id, _ref, _rw}} <- st.subs, do: send(pid, {:mailstore, folder_id, event})
    :ok
  end

  @doc "Sends `{:reload, view}` to every session, for the folder it has selected."
  @spec notify_reload(t) :: :ok
  def notify_reload(st) do
    for {pid, {fid, _ref, _rw}} <- st.subs,
        {_name, view} <- [folder_by_id(st, fid)],
        do: send(pid, {:mailstore, fid, {:reload, view}})

    :ok
  end

  @doc """
  New messages, up to the next unannounced UID. One read-write session with the folder
  selected gets them as \\Recent (`{:exists, uids, view, :recent}`); without one they
  stay unclaimed for the next SELECT.
  """
  @spec announce(t, folder, [pos_integer, ...]) :: t
  def announce(st, f, uids) do
    next = List.last(uids) + 1
    view = %{f | uidnext: max(f.uidnext, next)}
    st = put_in(st.next_uid[f.id], next)

    claimer =
      Enum.find_value(st.subs, fn {pid, {fid, _ref, rw}} -> (fid == f.id and rw) && pid end)

    for {pid, {fid, _ref, _rw}} <- st.subs, fid == f.id do
      event = if pid == claimer, do: {:exists, uids, view, :recent}, else: {:exists, uids, view}
      send(pid, {:mailstore, f.id, event})
    end

    if claimer, do: put_in(st.recent_from[f.id], next), else: st
  end

  @doc "GenServer timeout: idle actors stop after `idle_timeout`, subscribed ones never."
  @spec timeout(t) :: timeout
  def timeout(st), do: if(map_size(st.subs) == 0, do: st.idle_timeout, else: :infinity)
end
