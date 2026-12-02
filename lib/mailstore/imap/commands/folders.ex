defmodule Mailstore.Imap.Commands.Folders do
  @moduledoc """
  Folder management: CREATE, DELETE, RENAME, SUBSCRIBE, UNSUBSCRIBE and STATUS.

  Failures carry the response codes of RFC 5530 (`[NONEXISTENT]`, `[ALREADYEXISTS]`,
  ...), so clients can tell them apart without parsing the text.
  """
  @behaviour Mailstore.Imap.Command

  alias Mailstore.Imap.{Args, Command, Format}
  alias Mailstore.Imap.Session.View
  alias Mailstore.Mailbox

  @impl true
  def handle("CREATE", [name], s) do
    with {:ok, name} <- Args.astring(name),
         :ok <- Mailbox.create_folder(s.account.id, name) do
      Command.ok(s, "CREATE completed")
    else
      error -> failure(error, s)
    end
  end

  def handle("DELETE", [name], s) do
    case Args.astring(name) do
      {:ok, name} ->
        # Deleting the selected folder unselects it first.
        s = if View.selected?(s, name), do: View.unselect(s), else: s

        case Mailbox.delete_folder(s.account.id, name) do
          :ok -> Command.ok(s, "DELETE completed")
          error -> failure(error, s)
        end

      :error ->
        failure(:error, s)
    end
  end

  def handle("RENAME", [old, new], s) do
    with {:ok, old} <- Args.astring(old),
         {:ok, new} <- Args.astring(new),
         :ok <- Mailbox.rename_folder(s.account.id, old, new) do
      Command.ok(s, "RENAME completed")
    else
      error -> failure(error, s)
    end
  end

  def handle(cmd, [name], s) when cmd in ["SUBSCRIBE", "UNSUBSCRIBE"] do
    with {:ok, name} <- Args.astring(name),
         :ok <- Mailbox.set_subscribed(s.account.id, name, cmd == "SUBSCRIBE") do
      Command.ok(s, "#{cmd} completed")
    else
      error -> failure(error, s)
    end
  end

  def handle("STATUS", [name, {:list, items}], s) do
    with {:ok, name} <- Args.astring(name),
         {:ok, view} <- Mailbox.status(s.account.id, name) do
      values =
        for {:atom, item} <- items, value = status_item(String.upcase(item), view), do: value

      out = ["* STATUS ", Format.string(view.name), " (", Enum.join(values, " "), ")\r\n"]
      Command.ok(s, "STATUS completed", out)
    else
      {:error, :no_such_folder} -> Command.no(s, "No such folder")
      _ -> Command.bad(s, "Invalid arguments")
    end
  end

  def handle(cmd, _args, s), do: Command.bad(s, "Invalid arguments for #{cmd}")

  defp status_item("MESSAGES", v), do: "MESSAGES #{v.messages_count}"
  defp status_item("UIDNEXT", v), do: "UIDNEXT #{v.uidnext}"
  defp status_item("UIDVALIDITY", v), do: "UIDVALIDITY #{v.uidvalidity}"
  defp status_item("UNSEEN", v), do: "UNSEEN #{v.unseen_count}"
  defp status_item("RECENT", v), do: "RECENT #{v.recent}"
  defp status_item(_, _v), do: nil

  defp failure({:error, :invalid_name}, s), do: Command.no(s, "Invalid folder name")
  defp failure({:error, :no_such_folder}, s), do: Command.no(s, "[NONEXISTENT] No such folder")

  defp failure({:error, :already_exists}, s),
    do: Command.no(s, "[ALREADYEXISTS] Folder already exists")

  defp failure({:error, :inbox}, s), do: Command.no(s, "[CANNOT] Not allowed for INBOX")

  defp failure({:error, :has_children}, s),
    do: Command.no(s, "[HASCHILDREN] Folder has children, delete them first")

  defp failure({:error, :into_itself}, s),
    do: Command.no(s, "[CANNOT] Cannot move a folder into itself")

  defp failure({:error, :too_many_folders}, s), do: Command.no(s, "[LIMIT] Too many folders")
  defp failure({:error, :too_deep}, s), do: Command.no(s, "[LIMIT] Folder nested too deep")

  defp failure(:error, s), do: Command.bad(s, "Invalid arguments")
  defp failure({:error, _}, s), do: Command.no(s, "[SERVERBUG] Folder operation failed")
end
