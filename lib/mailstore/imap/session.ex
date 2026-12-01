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
          recent: MapSet.t(pos_integer)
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
            recent: MapSet.new()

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

  @doc "A session before LOGIN."
  @spec new() :: t
  def new, do: %__MODULE__{}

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
    :telemetry.span([:mailstore, :imap, :command], %{command: cmd}, fn ->
      {_untagged, completion, _s} = result = run(cmd, args, s)
      status = if completion == :idle, do: :idle, else: elem(completion, 0)
      {result, %{command: cmd, status: status}}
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
  end

  defp allowed?(:any, _state), do: true
  defp allowed?(:not_authenticated, state), do: state == :not_authenticated
  defp allowed?(:authenticated, state), do: state in [:authenticated, :selected]
  defp allowed?(:selected, state), do: state == :selected

  defp refusal(:not_authenticated), do: "Already authenticated"
  defp refusal(_), do: "Command not allowed in this state"

  # A failover or lost connection is the client's to retry; anything else is a bug.
  defp failure(cmd, e, stacktrace, s) do
    if Mailbox.Unavailable.transient?(e) do
      Logger.warning("IMAP #{cmd}: storage unavailable: #{Exception.message(e)}")
      Command.no(s, "[UNAVAILABLE] Mail storage temporarily unavailable, try again")
    else
      Logger.error("IMAP #{cmd} failed: " <> Exception.format(:error, e, stacktrace))
      Command.no(s, "[SERVERBUG] Internal error")
    end
  end
end
