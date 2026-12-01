defmodule Mailstore.Imap.Session.Updates do
  @moduledoc """
  Live updates of the selected folder: the account actor's pushes turned into
  untagged responses, where and when IMAP allows them.

  The actor sends `{:mailstore, folder_id, event}` to the connection process (see
  `Mailstore.Mailbox.AccountServer` for the events). They are queued in the session
  (`pending`) and reported:

    * at the end of a command, before its tagged reply (`flush/2`), and immediately
      during IDLE;
    * never EXPUNGE during FETCH / STORE / SEARCH without UID (sequence numbers would
      shift under the client): with mode `:no_expunge` the queue stops at the first
      expunge and the rest waits for the next command.

  A rename or deletion of the selected folder takes effect at once
  (`take_folder_changes/1`): the next command must use the new name, and a deleted
  folder ends the session (BYE may be sent at any time).

  The actor also reports the session's own changes. They are harmless to apply twice
  (EXISTS / EXPUNGE are idempotent on the view); flag pushes for its own STORE are
  dropped by MODSEQ (`Mailstore.Imap.Session.View.record_own/2`).
  """
  alias Mailstore.Core.{Flags, UidMap}
  alias Mailstore.Imap.{Response, Session}
  alias Mailstore.Imap.Session.View
  alias Mailstore.Mailbox

  @typedoc "Which queued events `flush/2` may report."
  @type mode :: :all | :no_expunge

  @typedoc "An event pushed by the account actor; see `Mailstore.Mailbox.AccountServer`."
  @type event ::
          {:exists, [pos_integer], map | nil}
          | {:exists, [pos_integer], map, :recent}
          | {:flags, [View.flag_row()], pos_integer}
          | {:expunge, [pos_integer], pos_integer | nil}
          | {:reload, map}
          | {:renamed, map}
          | :deleted

  @doc "Queues a push. During IDLE it is reported at once; rename and delete always are."
  @spec push({:mailstore, integer, event}, Session.t()) :: {iodata, Session.t()}
  def push(
        {:mailstore, folder_id, event},
        %Session{state: :selected, folder: %{id: folder_id}} = s
      ) do
    cond do
      immediate?(event) -> apply_event(event, s)
      Session.idle?(s) -> flush(%{s | pending: s.pending ++ [event]}, :all)
      true -> {[], %{s | pending: s.pending ++ [event]}}
    end
  end

  # For a folder no longer selected: the session unsubscribed after it was sent.
  def push(_stale, s), do: {[], s}

  @doc """
  The account actor died (node failure, deploy). Subscribes to its replacement and
  resyncs from the database: whatever happened meanwhile is reported now.
  """
  @spec actor_down(Session.t()) :: {iodata, Session.t()}
  def actor_down(%Session{state: :selected} = s) do
    case Mailbox.subscribe(s.account.id, s.folder.name, read_only: s.folder.read_only) do
      {:ok, actor, view} -> resync(%{s | actor: actor}, view.uids)
      {:error, _} -> {Response.bye("Folder is unavailable"), %{s | state: :logout}}
    end
  end

  def actor_down(s), do: {[], s}

  @doc """
  Applies a rename or deletion of the selected folder that is already waiting in the
  process mailbox, before a command that would otherwise use the old name.
  `{:bye, out, session}` when the folder is gone.
  """
  @spec take_folder_changes(Session.t()) :: {:ok, Session.t()} | {:bye, iodata, Session.t()}
  def take_folder_changes(%Session{state: :selected} = s) do
    s = drain(s)
    {now, later} = Enum.split_with(s.pending, &immediate?/1)

    Enum.reduce_while(now, {:ok, %{s | pending: later}}, fn event, {:ok, s} ->
      case apply_event(event, s) do
        {[], s} -> {:cont, {:ok, s}}
        {out, s} -> {:halt, {:bye, out, s}}
      end
    end)
  end

  def take_folder_changes(s), do: {:ok, s}

  @doc """
  Reports queued events as untagged responses. Pushes already sitting in the process
  mailbox are taken in first, so a command sees the effects of its own writes.
  """
  @spec flush(Session.t(), mode) :: {iodata, Session.t()}
  def flush(%Session{state: :selected} = s, mode) do
    s = drain(s)
    {out, rest, s} = apply_events(s.pending, mode, s, [])
    {out, %{s | pending: rest}}
  end

  def flush(s, _mode), do: {[], s}

  defp immediate?(event), do: event == :deleted or match?({:renamed, _}, event)

  defp drain(%{folder: %{id: fid}} = s) do
    receive do
      {:mailstore, ^fid, event} -> drain(%{s | pending: s.pending ++ [event]})
    after
      0 -> s
    end
  end

  defp apply_events([], _mode, s, acc), do: {Enum.reverse(acc), [], s}

  defp apply_events([{:expunge, _, _} | _] = rest, :no_expunge, s, acc),
    do: {Enum.reverse(acc), rest, s}

  defp apply_events([event | rest], mode, s, acc) do
    {out, s} = apply_event(event, s)
    apply_events(rest, mode, s, [out | acc])
  end

  # New mail that is \Recent in this session: EXISTS, then the new RECENT count.
  defp apply_event({:exists, uids, _view, :recent}, s) do
    {exists, s} = View.append(s, uids)
    new = Enum.filter(uids, &UidMap.seq(s.map, &1))
    s = %{s | recent: MapSet.union(s.recent, MapSet.new(new))}
    {[exists, Response.recent(MapSet.size(s.recent))], s}
  end

  defp apply_event({:exists, uids, _view}, s), do: View.append(s, uids)

  defp apply_event({:flags, changes, modseq}, s) do
    if MapSet.member?(s.own_modseqs, modseq) do
      {[], %{s | own_modseqs: MapSet.delete(s.own_modseqs, modseq)}}
    else
      {announce, changes, s} = View.present_flags(s, changes)
      out = View.flag_updates(s, changes)
      {[announce, out], %{s | highest_modseq: max(s.highest_modseq, modseq)}}
    end
  end

  defp apply_event({:expunge, uids, modseq}, s) do
    {out, s} = View.expunge(s, uids)
    {out, %{s | highest_modseq: max(s.highest_modseq, modseq || 0)}}
  end

  defp apply_event({:reload, _view}, s), do: resync(s)
  defp apply_event({:renamed, view}, s), do: {[], put_in(s.folder.name, view.name)}

  defp apply_event(:deleted, s),
    do: {Response.bye("Selected folder was deleted"), %{View.unselect(s) | state: :logout}}

  # Brings the view up to date with the folder after a gap in the pushes.
  # `current`: the folder's UIDs now, from a fresh subscription; nil reads them from the
  # database (after retention, when the actor has dropped its state).
  defp resync(s, current \\ nil) do
    %{account: account, folder: folder} = s
    in_db = current || UidMap.from_ranges(Mailbox.uid_ranges(account.tenant_id, folder.id))
    known_max = UidMap.max_uid(s.map)
    # Rare path (actor restart, retention): walking the old map is acceptable here.
    gone = Enum.reject(UidMap.to_list(s.map), &UidMap.seq(in_db, &1))
    {expunges, s} = View.expunge(s, gone)
    {exists, s} = View.append(s, UidMap.uids_between(in_db, known_max + 1, UidMap.max_uid(in_db)))

    changed = Mailbox.changed_since(account.tenant_id, folder.id, s.highest_modseq)
    rows = Enum.map(changed, &%{uid: &1.uid, flags: Flags.to_list(&1.flags, &1.keywords)})
    {announce, rows, s} = View.present_flags(s, rows)
    flags = View.flag_updates(s, rows)

    highest = Enum.reduce(changed, s.highest_modseq, &max(&1.modseq, &2))
    {[expunges, exists, announce, flags], %{s | highest_modseq: highest, pending: []}}
  end
end
