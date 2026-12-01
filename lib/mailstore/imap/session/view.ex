defmodule Mailstore.Imap.Session.View do
  @moduledoc """
  The session's own view of the selected folder, shared by command handlers and live
  updates.

  Each session numbers messages itself (`Mailstore.Core.UidMap`): the numbers change
  only when the session reports EXISTS / EXPUNGE. It also remembers which keywords it
  has announced in FLAGS, which messages are \\Recent for it, and the MODSEQs of its
  own flag changes (so the actor's echo of them is not reported twice).
  """
  alias Mailstore.Core.{FolderName, UidMap}
  alias Mailstore.Imap.{Response, Session}
  alias Mailstore.Mailbox

  @typedoc "A message's flags, as rows from `Mailbox.fetch_meta/4` or a flag push."
  @type flag_row :: %{
          required(:uid) => pos_integer,
          required(:flags) => [String.t()],
          optional(atom) => term
        }

  @doc "Leaves the selected folder (if any): unsubscribes and resets the view."
  @spec unselect(Session.t()) :: Session.t()
  def unselect(%Session{state: :selected} = s) do
    # Best effort: an actor that is gone has no subscription left to drop.
    _ = Mailbox.unsubscribe(s.account.id)

    %{
      s
      | state: :authenticated,
        folder: nil,
        map: %UidMap{},
        actor: nil,
        pending: [],
        own_modseqs: MapSet.new(),
        keywords: MapSet.new(),
        recent: MapSet.new()
    }
  end

  def unselect(s), do: s

  @doc "Is `name` the selected folder?"
  @spec selected?(Session.t(), binary) :: boolean
  def selected?(%Session{state: :selected, folder: folder}, name),
    do: FolderName.normalize(name) == {:ok, folder.name}

  def selected?(_s, _name), do: false

  @doc "FLAGS and PERMANENTFLAGS: system flags plus the keywords the session knows."
  @spec flags_responses(Session.t()) :: iodata
  def flags_responses(s), do: Response.flags(s.keywords, s.folder.read_only)

  @doc """
  Flags as this session shows them. A keyword the client has not seen in FLAGS yet is
  announced first (RFC 3501 7.2.6), and the session's recent messages get \\Recent.

  Returns the announcement (FLAGS responses or nothing), the rows with their shown
  flags, and the session with the new keywords remembered.
  """
  @spec present_flags(Session.t(), [row]) :: {iodata, [row], Session.t()} when row: flag_row
  def present_flags(s, rows) do
    new =
      for %{flags: flags} <- rows,
          flag <- flags,
          not String.starts_with?(flag, "\\"),
          not MapSet.member?(s.keywords, flag),
          uniq: true,
          do: flag

    {announce, s} =
      if new == [] do
        {[], s}
      else
        s = %{s | keywords: MapSet.union(s.keywords, MapSet.new(new))}
        {flags_responses(s), s}
      end

    {announce, Enum.map(rows, &with_recent(s, &1)), s}
  end

  defp with_recent(s, row) do
    if MapSet.member?(s.recent, row.uid),
      do: %{row | flags: row.flags ++ ["\\Recent"]},
      else: row
  end

  @doc "`* n FETCH (UID u FLAGS (...))` for the rows the session's view has."
  @spec flag_updates(Session.t(), [flag_row]) :: iodata
  def flag_updates(s, rows) do
    for %{uid: uid, flags: flags} <- rows, seq = UidMap.seq(s.map, uid), seq != nil do
      Response.fetch_flags(seq, uid, flags)
    end
  end

  @doc "Removes UIDs from the view. Returns the EXPUNGE responses for those it had."
  @spec expunge(Session.t(), [pos_integer]) :: {iodata, Session.t()}
  def expunge(s, uids) do
    {seqs, map} = UidMap.remove(s.map, uids)
    recent = Enum.reduce(uids, s.recent, &MapSet.delete(&2, &1))
    {Response.expunge(seqs), %{s | map: map, recent: recent}}
  end

  @doc """
  Adds UIDs at the end of the view (UIDs only grow). Returns `* n EXISTS` if the view
  grew.
  """
  @spec append(Session.t(), [pos_integer]) :: {iodata, Session.t()}
  def append(s, uids) do
    before = UidMap.size(s.map)
    map = UidMap.append(s.map, uids)
    out = if UidMap.size(map) != before, do: Response.exists(UidMap.size(map)), else: []
    {out, %{s | map: map}}
  end

  @doc """
  Remembers the MODSEQs of the session's own flag changes, so the actor's push of the
  same change is dropped instead of being reported again.
  """
  @spec record_own(Session.t(), [%{required(:modseq) => pos_integer, optional(atom) => term}]) ::
          Session.t()
  def record_own(s, changes) do
    modseqs = MapSet.new(changes, & &1.modseq)

    %{
      s
      | own_modseqs: MapSet.union(s.own_modseqs, modseqs),
        highest_modseq: Enum.max([s.highest_modseq | MapSet.to_list(modseqs)])
    }
  end
end
