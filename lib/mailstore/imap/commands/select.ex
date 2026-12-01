defmodule Mailstore.Imap.Commands.Select do
  @moduledoc """
  Entering and leaving the selected state: SELECT, EXAMINE (read-only SELECT), CLOSE
  and UNSELECT (RFC 3691).

  SELECT subscribes the session to the account actor, which returns the folder's UIDs,
  first unseen message, keywords and \\Recent messages from memory, atomically with
  the subscription: no database query, and every later change arrives as a push
  (`Mailstore.Imap.Session.Updates`).
  """
  @behaviour Mailstore.Imap.Command

  alias Mailstore.Core.UidMap
  alias Mailstore.Imap.{Args, Command, Response}
  alias Mailstore.Imap.Session.View
  alias Mailstore.Mailbox

  @impl true
  def handle(cmd, [name | _], s) when cmd in ["SELECT", "EXAMINE"] do
    case Args.astring(name) do
      {:ok, name} -> select(View.unselect(s), name, cmd == "EXAMINE", cmd)
      :error -> Command.bad(s, "Invalid folder name")
    end
  end

  # CLOSE also expunges \Deleted messages, silently (no EXPUNGE responses).
  def handle("CLOSE", _args, s) do
    :ok = expunge_silently(s)
    Command.ok(View.unselect(s), "CLOSE completed")
  end

  def handle("UNSELECT", _args, s), do: Command.ok(View.unselect(s), "UNSELECT completed")

  def handle(cmd, _args, s), do: Command.bad(s, "Invalid arguments for #{cmd}")

  # CLOSE has no way to report a failure: a folder deleted meanwhile is simply left.
  defp expunge_silently(%{folder: %{read_only: true}}), do: :ok

  defp expunge_silently(s) do
    _ = Mailbox.expunge(s.account.id, s.folder.name, :all)
    :ok
  end

  defp select(s, name, read_only, cmd) do
    case Mailbox.subscribe(s.account.id, name, read_only: read_only) do
      {:ok, actor, view} ->
        s = %{
          s
          | state: :selected,
            folder: %{
              id: view.id,
              name: view.name,
              uidvalidity: view.uidvalidity,
              read_only: read_only
            },
            map: view.uids,
            actor: actor,
            highest_modseq: view.highest_modseq,
            keywords: MapSet.new(view.keywords),
            recent: MapSet.new(view.recent)
        }

        access = if read_only, do: "READ-ONLY", else: "READ-WRITE"
        Command.ok(s, "[#{access}] #{cmd} completed", responses(s, view))

      {:error, :no_such_folder} ->
        Command.no(s, "No such folder")
    end
  end

  defp responses(s, view) do
    uidnext = max(view.uidnext, UidMap.max_uid(s.map) + 1)

    [
      View.flags_responses(s),
      Response.exists(UidMap.size(s.map)),
      Response.recent(MapSet.size(s.recent)),
      unseen(s.map, view.first_unseen),
      Response.ok(["[UIDVALIDITY ", Integer.to_string(view.uidvalidity), "] UIDs valid"]),
      Response.ok(["[UIDNEXT ", Integer.to_string(uidnext), "] Predicted next UID"])
    ]
  end

  defp unseen(map, first_unseen) do
    with uid when is_integer(uid) <- first_unseen,
         seq when is_integer(seq) <- UidMap.seq(map, uid) do
      Response.ok(["[UNSEEN ", Integer.to_string(seq), "] First unseen"])
    else
      _ -> []
    end
  end
end
