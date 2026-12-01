defmodule Mailstore.Imap.Commands.Basic do
  @moduledoc """
  Commands without folder or message data: CAPABILITY, NOOP, ID (RFC 2971), LOGOUT,
  NAMESPACE (RFC 2342), ENABLE (RFC 5161), IDLE (RFC 2177) and CHECK.

  NOOP and CHECK do nothing themselves: the session reports queued updates after
  every command, which is all a client polling with them needs.
  """
  @behaviour Mailstore.Imap.Command

  alias Mailstore.Imap.{Command, Response}
  alias Mailstore.Imap.Session.View

  @impl true
  def handle("CAPABILITY", _args, s),
    do: Command.ok(s, "CAPABILITY completed", Response.capability())

  def handle("NOOP", _args, s), do: Command.ok(s, "NOOP completed")
  def handle("CHECK", _args, s), do: Command.ok(s, "CHECK completed")

  def handle("ID", _args, s),
    do: Command.ok(s, "ID completed", ~s{* ID ("name" "mailstore")\r\n})

  def handle("LOGOUT", _args, s),
    do:
      Command.ok(
        %{View.unselect(s) | state: :logout},
        "LOGOUT completed",
        Response.bye("Logging out")
      )

  # One personal namespace, no prefix, "/" as the hierarchy separator.
  def handle("NAMESPACE", _args, s),
    do: Command.ok(s, "NAMESPACE completed", ~s{* NAMESPACE (("" "/")) NIL NIL\r\n})

  # No extension needs enabling: answer with an empty ENABLED list.
  def handle("ENABLE", _args, s), do: Command.ok(s, "ENABLE completed", "* ENABLED\r\n")

  def handle("IDLE", _args, s), do: {[], :idle, s}
end
