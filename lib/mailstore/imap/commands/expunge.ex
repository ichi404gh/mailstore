defmodule Mailstore.Imap.Commands.Expunge do
  @moduledoc """
  EXPUNGE (all `\\Deleted` messages) and UID EXPUNGE (only those in a UID set,
  RFC 4315). Each removed message is reported as `* n EXPUNGE`.
  """
  @behaviour Mailstore.Imap.Command

  alias Mailstore.Imap.{Args, Command}
  alias Mailstore.Imap.Session.View
  alias Mailstore.Mailbox

  @impl true
  def handle("EXPUNGE", _args, s), do: expunge(s, :all)

  def handle("UID EXPUNGE", [set], s) do
    case Args.uids(set, s.map, true) do
      {:ok, uids} -> expunge(s, uids)
      :error -> Command.bad(s, "Invalid sequence set")
    end
  end

  def handle(cmd, _args, s), do: Command.bad(s, "Invalid arguments for #{cmd}")

  defp expunge(%{folder: %{read_only: true}} = s, _uids), do: Command.no(s, "Folder is read-only")

  defp expunge(s, uids) do
    {:ok, expunged} = Mailbox.expunge(s.account.id, s.folder.name, uids)
    {out, s} = View.expunge(s, expunged)
    Command.ok(s, "EXPUNGE completed", out)
  end
end
