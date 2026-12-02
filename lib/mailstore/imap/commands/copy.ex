defmodule Mailstore.Imap.Commands.Copy do
  @moduledoc """
  COPY and MOVE (RFC 6851), with and without UID.

  Both reply with `[COPYUID uidvalidity source-uids dest-uids]` (RFC 4315), or
  `[TRYCREATE]` when the destination does not exist. MOVE also reports the moved
  messages as EXPUNGE, after an untagged `OK [COPYUID ...]`. COPY over the account's
  quota is refused with `[OVERQUOTA]`; MOVE does not change the account's usage.
  """
  @behaviour Mailstore.Imap.Command

  alias Mailstore.{Directory, Mailbox}
  alias Mailstore.Imap.{Args, Command, Response, SequenceSet}
  alias Mailstore.Imap.Session.View

  @impl true
  def handle(cmd, [set, dest], s) do
    uid? = String.starts_with?(cmd, "UID ")

    with {:ok, uids} <- Args.uids(set, s.map, uid?),
         {:ok, dest} <- Args.astring(dest) do
      if String.ends_with?(cmd, "MOVE"), do: move(s, uids, dest), else: copy(s, uids, dest)
    else
      :error -> Command.bad(s, "Invalid sequence set")
    end
  end

  def handle(cmd, _args, s), do: Command.bad(s, "Invalid arguments for #{cmd}")

  defp copy(s, uids, dest) do
    case Mailbox.copy(s.account.id, s.folder.name, uids, dest,
           quota: Directory.quota(s.account.id)
         ) do
      {:ok, %{mapping: []}} ->
        Command.ok(s, "COPY completed")

      {:ok, %{uidvalidity: v, mapping: m}} ->
        Command.ok(s, "[COPYUID #{v} #{copyuid(m)}] COPY completed")

      {:error, :no_such_folder} ->
        Command.no(s, "[TRYCREATE] No such folder")

      {:error, :over_quota} ->
        Command.over_quota(s, "COPY")
    end
  end

  defp move(%{folder: %{read_only: true}} = s, _uids, _dest),
    do: Command.no(s, "Folder is read-only")

  defp move(s, uids, dest) do
    case Mailbox.move(s.account.id, s.folder.name, uids, dest) do
      {:ok, %{mapping: []}} ->
        Command.ok(s, "MOVE completed")

      {:ok, %{uidvalidity: v, mapping: m}} ->
        {expunges, s} = View.expunge(s, Enum.map(m, &elem(&1, 0)))

        Command.ok(s, "MOVE completed", [
          Response.ok("[COPYUID #{v} #{copyuid(m)}] Moved"),
          expunges
        ])

      {:error, :no_such_folder} ->
        Command.no(s, "[TRYCREATE] No such folder")
    end
  end

  defp copyuid(mapping) do
    {src, dst} = Enum.unzip(mapping)
    "#{SequenceSet.format(src)} #{SequenceSet.format(dst)}"
  end
end
