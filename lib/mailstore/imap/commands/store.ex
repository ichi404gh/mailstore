defmodule Mailstore.Imap.Commands.Store do
  @moduledoc """
  STORE and UID STORE: `+FLAGS`, `-FLAGS` or `FLAGS` (replace), each optionally
  `.SILENT`.

  Without `.SILENT` the new flags of every message are returned as FETCH responses.
  The actor echoes the change to all sessions on the folder, this one included; the
  session drops its own echo by MODSEQ.
  """
  @behaviour Mailstore.Imap.Command

  alias Mailstore.Core.UidMap
  alias Mailstore.Imap.{Args, Command, Fetch}
  alias Mailstore.Imap.Session.View
  alias Mailstore.Mailbox

  @impl true
  def handle(cmd, [set, {:atom, op} | flags], s) do
    uid? = cmd == "UID STORE"

    with {:ok, uids} <- Args.uids(set, s.map, uid?),
         {:ok, mode, silent?} <- parse_op(op),
         {:ok, flags} <- Args.flags(flags) do
      store(s, uids, mode, silent?, flags, uid?)
    else
      {:error, reason} -> Command.bad(s, reason)
      :error -> Command.bad(s, "Invalid sequence set")
    end
  end

  def handle(cmd, _args, s), do: Command.bad(s, "Invalid arguments for #{cmd}")

  @spec parse_op(binary) :: {:ok, :add | :remove | :replace, boolean} | {:error, binary}
  defp parse_op(op) do
    op = String.upcase(op)
    silent? = String.ends_with?(op, ".SILENT")

    case String.replace_suffix(op, ".SILENT", "") do
      "+FLAGS" -> {:ok, :add, silent?}
      "-FLAGS" -> {:ok, :remove, silent?}
      "FLAGS" -> {:ok, :replace, silent?}
      _ -> {:error, "Invalid STORE operation"}
    end
  end

  defp store(%{folder: %{read_only: true}} = s, _uids, _mode, _silent?, _flags, _uid?),
    do: Command.no(s, "Folder is read-only")

  defp store(s, uids, mode, silent?, flags, uid?) do
    {:ok, changes} = Mailbox.store_flags(s.account.id, s.folder.name, uids, mode, flags)
    s = View.record_own(s, changes)
    {out, s} = if silent?, do: announce_only(s, changes), else: report(s, uids, uid?)
    Command.ok(s, "STORE completed", out)
  end

  # Still announce new keywords: a later FETCH FLAGS must not show unknown ones.
  defp announce_only(s, changes) do
    {announce, _rows, s} =
      View.present_flags(s, Enum.map(changes, &%{uid: &1.uid, flags: &1.flags}))

    {announce, s}
  end

  defp report(s, uids, uid?) do
    rows = Mailbox.fetch_meta(s.account.tenant_id, s.folder.id, uids)
    {announce, rows, s} = View.present_flags(s, rows)
    items = if uid?, do: [:uid, :flags], else: [:flags]

    out =
      for m <- rows,
          seq = UidMap.seq(s.map, m.uid),
          seq != nil,
          do: Fetch.render(seq, items, m, nil)

    {[announce, out], s}
  end
end
