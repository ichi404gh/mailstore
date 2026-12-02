defmodule Mailstore.Imap.Command do
  @moduledoc """
  Behaviour of an IMAP command handler, and helpers that build its result.

  `Mailstore.Imap.Session` parses a command, checks that the current state allows it
  and calls `c:handle/3` on the module registered for it. The handler returns untagged
  output, the tagged completion and the new session; the session then appends any
  queued live updates and the tagged line:

      def handle("NOOP", _args, session), do: Command.ok(session, "NOOP completed")

  One handler module covers a group of related commands (all FETCH variants, all
  folder management commands, ...) and matches on the command name.
  """
  alias Mailstore.Imap.{Parser, Session}

  @typedoc "Status of the tagged reply."
  @type status :: :ok | :no | :bad

  @typedoc "Tagged completion: status and the text after it, or `:idle` to enter IDLE."
  @type completion :: {status, iodata} | :idle

  @typedoc "What a handler returns: untagged output, completion, new session."
  @type result :: {untagged :: iodata, completion, Session.t()}

  @doc """
  Runs one command. `name` is upper-cased, `UID` commands arrive as `"UID FETCH"` etc.
  `args` are the parsed tokens after the command name.
  """
  @callback handle(name :: String.t(), args :: [Parser.token()], Session.t()) :: result

  @doc "Tagged OK with `text`, after the untagged output `untagged`."
  @spec ok(Session.t(), iodata, iodata) :: result
  def ok(session, text, untagged \\ []), do: {untagged, {:ok, text}, session}

  @doc "Tagged NO: the command was valid but failed."
  @spec no(Session.t(), iodata) :: result
  def no(session, text), do: {[], {:no, text}, session}

  @doc "Tagged BAD: the command or its arguments are invalid."
  @spec bad(Session.t(), iodata) :: result
  def bad(session, text), do: {[], {:bad, text}, session}

  @doc """
  `NO [OVERQUOTA]` (RFC 5530) for an APPEND or COPY over the account's quota, counted
  as `[:mailstore, :imap, :over_quota]`.
  """
  @spec over_quota(Session.t(), String.t()) :: result
  def over_quota(session, command) do
    :telemetry.execute([:mailstore, :imap, :over_quota], %{count: 1}, %{
      account_id: session.account.id,
      command: command
    })

    no(session, "[OVERQUOTA] Quota exceeded")
  end
end
