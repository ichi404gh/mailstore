defmodule Mailstore.Mailbox.AccountServer.FolderCache do
  @moduledoc """
  In-memory message state of a folder that sessions have open: all UIDs, unseen UIDs
  (both `Mailstore.Core.UidMap`) and the keywords in use (for the FLAGS response).

  Loaded on first use, kept current by the actor's own writes and delivery
  notifications, dropped when it cannot be kept exact cheaply (COPY / MOVE into the
  folder, retention). SELECT and SEARCH UNSEEN read it instead of the database.

  The functions here take and return the actor's `State`, because keeping the cache
  current goes together with announcing new UIDs to the sessions (`advance/6`).
  """
  alias Mailstore.Core.{Flags, UidMap}
  alias Mailstore.Mailbox.AccountServer.State
  alias Mailstore.Mailbox.Queries

  @type t :: %__MODULE__{uids: UidMap.t(), unseen: UidMap.t(), keywords: MapSet.t(String.t())}

  defstruct uids: %UidMap{}, unseen: %UidMap{}, keywords: MapSet.new()

  @typedoc "A flag change as `Mailstore.Mailbox.Commands.store_flags/6` returns it."
  @type flag_change :: %{uid: pos_integer, mask: integer, keywords: [String.t()]}

  @doc """
  The cache of folder `f`, loaded from the database if the actor does not have it.

  The load may see messages whose notification is still on its way. Sessions already
  subscribed (the cache was dropped under them by a COPY) get them now; the
  notification is then skipped. Raises on database errors.
  """
  @spec fetch(State.t(), State.folder()) :: {t, State.t()}
  def fetch(%State{cache: cache} = st, %{id: fid} = f) do
    case cache do
      %{^fid => cached} ->
        {cached, st}

      _ ->
        cached = load(st.repo, fid)
        from = State.next_uid(st, f)
        missed = UidMap.uids_between(cached.uids, from, UidMap.max_uid(cached.uids))
        st = put_in(st.cache[fid], cached)
        st = if missed == [], do: st, else: State.announce(st, f, missed)
        {cached, st}
    end
  end

  defp load(repo, fid) do
    %__MODULE__{
      uids: UidMap.from_ranges(repo.all(Queries.uid_ranges(fid))),
      unseen: UidMap.from_ranges(repo.all(Queries.unseen_uid_ranges(fid))),
      keywords: MapSet.new(repo.all(Queries.folder_keywords(fid)))
    }
  end

  @doc """
  New UIDs in folder `name` from any writer (see `Mailstore.Mailbox.AccountServer`):
  skips those already announced, reads and announces first any committed ones below
  them, then these. `unseen` and `keywords` describe the new messages.
  """
  @spec advance(
          State.t(),
          String.t(),
          [pos_integer],
          [pos_integer],
          [String.t()],
          State.counters() | nil
        ) ::
          State.t()
  def advance(st, name, uids, unseen, keywords, counters) do
    st = State.merge_counters(st, name, counters)
    f = st.folders[name]
    from = State.next_uid(st, f)

    case Enum.filter(uids, &(&1 >= from)) do
      [] ->
        st

      [first | _] = fresh ->
        {gap, gap_unseen, gap_keywords} =
          if first > from, do: read_committed(st, f.id, from, first), else: {[], [], []}

        uids = gap ++ fresh
        unseen = gap_unseen ++ Enum.filter(unseen, &(&1 >= from))

        st
        |> update(f.id, fn c ->
          %{
            c
            | uids: UidMap.append(c.uids, uids),
              unseen: UidMap.append(c.unseen, unseen),
              keywords: MapSet.union(c.keywords, MapSet.new(gap_keywords ++ keywords))
          }
        end)
        |> State.announce(f, uids)
    end
  end

  # Committed messages of a folder with from <= uid < to: {uids, unseen uids, keywords}.
  defp read_committed(st, folder_id, from, to) do
    %{rows: rows} =
      st.repo.query!(
        """
        SELECT uid, flags, keywords FROM messages
        WHERE folder_id = $1 AND uid >= $2 AND uid < $3 ORDER BY uid
        """,
        [folder_id, from, to]
      )

    {Enum.map(rows, &hd/1), for([uid, flags, _] <- rows, not Flags.seen?(flags), do: uid),
     Enum.flat_map(rows, &List.last/1)}
  end

  @doc "Applies flag changes: moves UIDs between seen and unseen, adds new keywords."
  @spec put_flags(State.t(), integer, [flag_change]) :: State.t()
  def put_flags(st, folder_id, changes) do
    {seen, unseen} = Enum.split_with(changes, &Flags.seen?(&1.mask))

    update(st, folder_id, fn c ->
      {_, without_seen} = UidMap.remove(c.unseen, Enum.map(seen, & &1.uid))

      %{
        c
        | unseen: UidMap.put(without_seen, Enum.map(unseen, & &1.uid)),
          keywords: MapSet.union(c.keywords, MapSet.new(Enum.flat_map(changes, & &1.keywords)))
      }
    end)
  end

  @doc "Removes expunged UIDs."
  @spec forget(State.t(), integer, [pos_integer]) :: State.t()
  def forget(st, _folder_id, []), do: st

  def forget(st, folder_id, uids) do
    update(st, folder_id, fn c ->
      {_, all} = UidMap.remove(c.uids, uids)
      {_, unseen} = UidMap.remove(c.unseen, uids)
      %{c | uids: all, unseen: unseen}
    end)
  end

  @doc "Drops the cache of a folder; the next use loads it again."
  @spec drop(State.t(), integer) :: State.t()
  def drop(st, folder_id), do: %{st | cache: Map.delete(st.cache, folder_id)}

  # Only a loaded cache is kept current; a missing one is loaded fresh when needed.
  defp update(st, folder_id, fun) do
    case st.cache do
      %{^folder_id => cached} -> put_in(st.cache[folder_id], fun.(cached))
      _ -> st
    end
  end
end
