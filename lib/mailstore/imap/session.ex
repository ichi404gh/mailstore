defmodule Mailstore.Imap.Session do
  @moduledoc """
  IMAP4rev1 session state machine, independent of sockets.

  `handle_command/2` takes one complete command (from `Mailstore.Imap.Framing`) and
  returns the bytes to send. The connection process (`Mailstore.Imap.Connection`) owns
  the socket and feeds commands and actor pushes in; tests drive the session directly.

  The session itself only routes: the command table below names, for every command,
  the handler module (`Mailstore.Imap.Commands.*`, see `Mailstore.Imap.Command`) and
  the state it requires (RFC 3501 3). Around the handler the session adds telemetry,
  turns storage failures into `NO` replies and reports queued live updates of the
  selected folder (`Mailstore.Imap.Session.Updates`).
  """
  require Logger

  alias Mailstore.Core.UidMap
  alias Mailstore.Imap.{Command, Commands, Parser, Response}
  alias Mailstore.Imap.Session.Updates
  alias Mailstore.Mailbox

  @typedoc "Connection state (RFC 3501 3); `:logout` tells the connection to close."
  @type state :: :not_authenticated | :authenticated | :selected | :logout

  @typedoc "The logged-in account."
  @type account :: %{id: integer, tenant_id: integer, address: String.t()}

  @typedoc "The selected folder."
  @type folder :: %{id: integer, name: String.t(), uidvalidity: pos_integer, read_only: boolean}

  @type t :: %__MODULE__{
          state: state,
          account: account | nil,
          folder: folder | nil,
          map: UidMap.t(),
          actor: pid | nil,
          highest_modseq: non_neg_integer,
          own_modseqs: MapSet.t(pos_integer),
          pending: [Updates.event()],
          idle_tag: binary | nil,
          keywords: MapSet.t(String.t()),
          recent: MapSet.t(pos_integer),
          client: :inet.ip_address() | nil,
          writer: (iodata -> term) | nil,
          failed_logins: non_neg_integer,
          preauth_commands: non_neg_integer
        }

  defstruct state: :not_authenticated,
            account: nil,
            # The selected folder and the session's view of it (Session.View).
            folder: nil,
            map: %UidMap{},
            # The account actor pushing updates for the folder; the connection monitors it.
            actor: nil,
            highest_modseq: 0,
            own_modseqs: MapSet.new(),
            # Actor pushes not reported yet (Session.Updates).
            pending: [],
            # Tag of the IDLE command while idling.
            idle_tag: nil,
            # Keywords announced in FLAGS, and UIDs that are \Recent in this session.
            keywords: MapSet.new(),
            recent: MapSet.new(),
            # The client's address (from the PROXY header behind HAProxy), for login limits.
            client: nil,
            # Sends output right away (the connection's socket); nil collects it instead.
            writer: nil,
            failed_logins: 0,
            preauth_commands: 0

  # Command => {handler, state it requires}. `:authenticated` also allows `:selected`.
  @commands %{
    "CAPABILITY" => {Commands.Basic, :any},
    "NOOP" => {Commands.Basic, :any},
    "ID" => {Commands.Basic, :any},
    "LOGOUT" => {Commands.Basic, :any},
    "LOGIN" => {Commands.Auth, :not_authenticated},
    "AUTHENTICATE" => {Commands.Auth, :not_authenticated},
    "STARTTLS" => {Commands.Auth, :not_authenticated},
    "NAMESPACE" => {Commands.Basic, :authenticated},
    "ENABLE" => {Commands.Basic, :authenticated},
    "IDLE" => {Commands.Basic, :authenticated},
    "SELECT" => {Commands.Select, :authenticated},
    "EXAMINE" => {Commands.Select, :authenticated},
    "CREATE" => {Commands.Folders, :authenticated},
    "DELETE" => {Commands.Folders, :authenticated},
    "RENAME" => {Commands.Folders, :authenticated},
    "SUBSCRIBE" => {Commands.Folders, :authenticated},
    "UNSUBSCRIBE" => {Commands.Folders, :authenticated},
    "STATUS" => {Commands.Folders, :authenticated},
    "LIST" => {Commands.List, :authenticated},
    "LSUB" => {Commands.List, :authenticated},
    "APPEND" => {Commands.Append, :authenticated},
    "CHECK" => {Commands.Basic, :selected},
    "CLOSE" => {Commands.Select, :selected},
    "UNSELECT" => {Commands.Select, :selected},
    "EXPUNGE" => {Commands.Expunge, :selected},
    "UID EXPUNGE" => {Commands.Expunge, :selected},
    "FETCH" => {Commands.Fetch, :selected},
    "UID FETCH" => {Commands.Fetch, :selected},
    "STORE" => {Commands.Store, :selected},
    "UID STORE" => {Commands.Store, :selected},
    "SEARCH" => {Commands.Search, :selected},
    "UID SEARCH" => {Commands.Search, :selected},
    "COPY" => {Commands.Copy, :selected},
    "UID COPY" => {Commands.Copy, :selected},
    "MOVE" => {Commands.Copy, :selected},
    "UID MOVE" => {Commands.Copy, :selected}
  }

  # Commands that address messages by sequence number: EXPUNGE stays queued after them.
  @no_expunge ~w(FETCH STORE SEARCH)

  # A client that has not logged in after this many commands is not going to.
  @max_preauth_commands 20

  @doc """
  A session before LOGIN. Options: `:client` (the client's IP address) and `:writer`
  (a function that sends output to the client at once, so long responses go out piece
  by piece; without one, `handle_command/2` returns all output).
  """
  @spec new(keyword) :: t
  def new(opts \\ []),
    do: %__MODULE__{client: Keyword.get(opts, :client), writer: Keyword.get(opts, :writer)}

  @doc "The server greeting, sent when the client connects."
  @spec greeting() :: String.t()
  def greeting,
    do:
      IO.iodata_to_binary(
        Response.ok(["[CAPABILITY ", Response.capabilities(), "] mailstore ready"])
      )

  @doc "Has the session ended (LOGOUT, deleted folder)? The connection then closes."
  @spec logout?(t) :: boolean
  def logout?(%__MODULE__{state: state}), do: state == :logout

  @doc "Is the session in IDLE, waiting for DONE?"
  @spec idle?(t) :: boolean
  def idle?(%__MODULE__{idle_tag: tag}), do: tag != nil

  @doc "Has the client logged in (any state after LOGIN, logout aside)?"
  @spec authenticated?(t) :: boolean
  def authenticated?(%__MODULE__{state: state}), do: state in [:authenticated, :selected]

  @doc """
  What crash reports show of a session: its state, account, folder and client, not the
  UID map, pending updates or anything the client sent.
  """
  @spec summary(t) :: map
  def summary(%__MODULE__{} = s) do
    %{
      state: s.state,
      account: s.account && s.account.address,
      folder: s.folder && s.folder.name,
      messages: UidMap.size(s.map),
      client: s.client
    }
  end

  @doc """
  Output produced while a command runs, e.g. one batch of FETCH responses: sent at once
  through the session's writer (and `acc` returned as is), or appended to `acc`.
  """
  @spec emit(t, iodata, iodata) :: iodata
  def emit(%__MODULE__{writer: nil}, acc, out), do: [acc, out]

  def emit(%__MODULE__{writer: writer}, acc, out) do
    writer.(out)
    acc
  end

  @doc "The account actor of the selected folder, which the connection should monitor."
  @spec actor(t) :: pid | nil
  def actor(%__MODULE__{actor: actor}), do: actor

  @doc """
  Runs one complete command line (literals included). Returns the bytes to send:
  untagged responses, queued updates and the tagged reply.
  """
  @spec handle_command(binary, t) :: {iodata, t}
  def handle_command(line, %__MODULE__{idle_tag: tag} = s) when tag != nil do
    if line |> String.trim() |> String.upcase() == "DONE" do
      {out, s} = Updates.flush(%{s | idle_tag: nil}, :all)
      {[out, tag, " OK IDLE terminated\r\n"], s}
    else
      {"* BAD Expected DONE\r\n", s}
    end
  end

  def handle_command(_line, %__MODULE__{state: :not_authenticated} = s)
      when s.preauth_commands >= @max_preauth_commands,
      do: {Response.bye("Too many commands without login"), %{s | state: :logout}}

  def handle_command(line, %__MODULE__{state: :not_authenticated} = s),
    do: run_line(line, %{s | preauth_commands: s.preauth_commands + 1})

  def handle_command(line, s) do
    case Updates.take_folder_changes(s) do
      {:bye, out, s} -> {out, s}
      {:ok, s} -> run_line(line, s)
    end
  end

  @doc """
  An actor push arrived at the connection. Returns output to send now: during IDLE,
  or a rename or deletion of the selected folder; otherwise it waits for the next
  command.
  """
  @spec handle_push({:mailstore, integer, Updates.event()}, t) :: {iodata, t}
  defdelegate handle_push(push, session), to: Updates, as: :push

  @doc """
  The account actor died (node failure, deploy). Subscribes to its replacement and
  resyncs from the database: whatever happened meanwhile is reported now.
  """
  @spec handle_actor_down(t) :: {iodata, t}
  defdelegate handle_actor_down(session), to: Updates, as: :actor_down

  defp run_line(line, s) do
    case Parser.parse(line) do
      {:ok, tag, cmd, args} ->
        {untagged, completion, s} = run_measured(cmd, args, s)
        reply(tag, cmd, untagged, completion, s)

      {:error, tag, reason} ->
        {[tag || "*", " BAD ", reason, "\r\n"], s}
    end
  end

  defp run_measured(cmd, args, s) do
    # The name is the client's: stats keyed on any name would grow without bound.
    name = if Map.has_key?(@commands, cmd), do: cmd, else: "UNKNOWN"

    :telemetry.span([:mailstore, :imap, :command], %{command: name}, fn ->
      {_untagged, completion, _s} = result = run(cmd, args, s)
      status = if completion == :idle, do: :idle, else: elem(completion, 0)
      {result, %{command: name, status: status}}
    end)
  end

  defp reply(tag, _cmd, untagged, :idle, s) do
    {out, s} = Updates.flush(s, :all)
    {[untagged, out, "+ idling\r\n"], %{s | idle_tag: tag}}
  end

  defp reply(tag, cmd, untagged, {status, text}, s) do
    {out, s} = Updates.flush(s, if(cmd in @no_expunge, do: :no_expunge, else: :all))
    {[untagged, out, tag, " ", status_word(status), " ", text, "\r\n"], s}
  end

  defp status_word(:ok), do: "OK"
  defp status_word(:no), do: "NO"
  defp status_word(:bad), do: "BAD"

  @spec run(String.t(), [Parser.token()], t) :: Command.result()
  defp run(cmd, args, s) do
    case Map.fetch(@commands, cmd) do
      {:ok, {handler, required}} ->
        if allowed?(required, s.state),
          do: handler.handle(cmd, args, s),
          else: Command.bad(s, refusal(required))

      :error ->
        Command.bad(s, "Unknown command")
    end
  rescue
    e -> failure(cmd, e, __STACKTRACE__, s)
  catch
    # A call to the account actor timed out, or the actor went down during it.
    :exit, reason -> exit_failure(cmd, reason, s)
  end

  defp allowed?(:any, _state), do: true
  defp allowed?(:not_authenticated, state), do: state == :not_authenticated
  defp allowed?(:authenticated, state), do: state in [:authenticated, :selected]
  defp allowed?(:selected, state), do: state == :selected

  defp refusal(:not_authenticated), do: "Already authenticated"
  defp refusal(_), do: "Command not allowed in this state"

  # A failover or lost connection is the client's to retry; anything else is a bug.
  defp failure(cmd, e, stacktrace, s) do
    if Mailbox.Unavailable.transient?(e) or erpc_unavailable?(e) do
      Logger.warning("IMAP #{cmd}: storage unavailable: #{Exception.message(e)}")
      Command.no(s, "[UNAVAILABLE] Mail storage temporarily unavailable, try again")
    else
      # Without the call arguments: they may hold a password or message data.
      Logger.error(
        "IMAP #{cmd} failed: " <>
          Exception.format_banner(:error, e) <>
          "\n" <> Exception.format_stacktrace(Enum.map(stacktrace, &arity_only/1))
      )

      Command.no(s, "[SERVERBUG] Internal error")
    end
  end

  # A call to the actor on another node timed out, or the node is gone.
  defp erpc_unavailable?(%ErlangError{original: {:erpc, r}}), do: r in [:timeout, :noconnection]
  defp erpc_unavailable?(_), do: false

  # The actor was busy past the call timeout (a long write of another session of the
  # account), was stopping, or its node went away: the client may retry, as after a
  # failover. A crash of the actor during the call is a bug. Only the reason is logged:
  # the call itself carries the command's data (an APPEND's message).
  defp exit_failure(cmd, reason, s) do
    case exit_reason(reason) do
      r
      when r in [:timeout, :noproc, :normal, :shutdown, :noconnection] or
             (is_tuple(r) and elem(r, 0) in [:shutdown, :nodedown]) ->
        Logger.warning("IMAP #{cmd}: account actor unavailable: #{inspect(r)}")
        Command.no(s, "[UNAVAILABLE] Mail storage temporarily unavailable, try again")

      {%{__exception__: true} = e, stacktrace} when is_list(stacktrace) ->
        Logger.error(
          "IMAP #{cmd}: account actor crashed: " <>
            Exception.format_banner(:error, e) <>
            "\n" <> Exception.format_stacktrace(Enum.map(stacktrace, &arity_only/1))
        )

        Command.no(s, "[SERVERBUG] Internal error")

      r ->
        Logger.error("IMAP #{cmd}: account actor exited: #{inspect(r, limit: 5)}")
        Command.no(s, "[SERVERBUG] Internal error")
    end
  end

  # GenServer.call exits with {reason, {GenServer, :call, args}}; through :erpc from
  # another node that comes wrapped in {:exception, _}.
  defp exit_reason({:exception, reason}), do: exit_reason(reason)
  defp exit_reason({reason, {GenServer, :call, _}}), do: reason
  defp exit_reason(reason), do: reason

  defp arity_only({m, f, args, loc}) when is_list(args), do: {m, f, length(args), loc}
  defp arity_only(entry), do: entry
end
