defmodule Mailstore.Imap.Framing do
  @moduledoc """
  Cuts complete commands out of the TCP byte stream. A command ends at CRLF unless
  the line ends with a literal marker `{n}` / `{n+}`; then n raw bytes follow and the
  command continues after them. For a synchronizing literal `{n}` the server must send
  a continuation (`+ ...`) before the client sends the bytes: `next/2` reports that.

  Everything a command needs is buffered before it runs, so the sizes are capped
  (`limits/1`): a line, one literal and the whole command. Before LOGIN a literal may
  be 8 KiB (LOGIN with literals) and a command 64 KiB (ID may carry up to 30 values of
  1 KiB, RFC 2971 3.3); after it, a literal may be as large as a message (APPEND)
  and the whole command only a little larger, so a command carries one big literal
  at most. A synchronizing literal over the cap is refused with a tagged NO before
  the client sends it (RFC 7888 4); a non-synchronizing one has already been sent, so
  the connection is closed.
  """
  @max_line 64 * 1024
  @preauth_literal 8 * 1024
  @preauth_command 64 * 1024
  @default_max_literal 64 * 1024 * 1024

  @typedoc "Size caps in bytes."
  @type limits :: %{max_line: pos_integer, max_literal: pos_integer, max_command: pos_integer}

  # pos: where the scan of the current (incomplete) command stopped;
  # continued_at: literal start we already sent "+" for.
  defstruct pos: 0, continued_at: nil, limits: nil

  @typedoc "Scan state between calls, so a long literal is not rescanned on every packet."
  @type t :: %__MODULE__{
          pos: non_neg_integer,
          continued_at: non_neg_integer | nil,
          limits: limits
        }

  @doc "State for the start of a command, with the caps for `state` (see `limits/1`)."
  @spec new(:not_authenticated | :authenticated) :: t
  def new(state \\ :not_authenticated), do: %__MODULE__{limits: limits(state)}

  @doc """
  The caps before and after LOGIN. After LOGIN a literal may be
  `config :mailstore, :imap, max_literal: bytes` (default 64 MiB, the largest message
  APPEND accepts), the whole command that plus 64 KiB.
  """
  @spec limits(:not_authenticated | :authenticated) :: limits
  def limits(:not_authenticated),
    do: %{
      max_line: @preauth_command,
      max_literal: @preauth_literal,
      max_command: @preauth_command
    }

  def limits(:authenticated) do
    max_literal =
      Keyword.get(Application.get_env(:mailstore, :imap, []), :max_literal, @default_max_literal)

    %{max_line: @max_line, max_literal: max_literal, max_command: max_literal + @max_line}
  end

  @doc "Switches the caps, e.g. after LOGIN; takes effect from the next command."
  @spec put_state(t, :not_authenticated | :authenticated) :: t
  def put_state(f, state), do: %{f | limits: limits(state)}

  @doc """
  Looks for the next complete command in `buffer` (everything received and not yet
  consumed):

    * `{:command, command, rest, state}` - a command with its literals and final CRLF;
      `rest` is what follows it;
    * `{:continue, state}` - a synchronizing literal is announced: send `+ ...` and wait;
    * `{:too_big, line, rest, state}` - a synchronizing literal over the cap: answer
      the command (`line`, up to the marker) with a tagged NO and go on with `rest`;
      the client does not send the literal;
    * `{:more, state}` - wait for more bytes;
    * `{:error, reason}` - a line, a non-synchronizing literal or the whole command over
      its cap: close the connection.

  Call it again with the grown buffer and the returned state.
  """
  @spec next(binary, t) ::
          {:command, binary, rest :: binary, t}
          | {:continue, t}
          | {:too_big, binary, rest :: binary, t}
          | {:more, t}
          | {:error, binary}
  def next(buffer, %__MODULE__{pos: pos, limits: limits} = f) do
    case :binary.match(buffer, "\r\n", scope: {pos, byte_size(buffer) - pos}) do
      :nomatch ->
        incomplete(buffer, f)

      {eol, 2} when eol - pos > limits.max_line ->
        {:error, "Line too long"}

      {eol, 2} ->
        line = binary_part(buffer, pos, eol - pos)

        case Regex.run(~r/\{(\d+)(\+?)\}$/, line) do
          [_, digits, plus] ->
            literal(buffer, f, String.to_integer(digits), plus == "+", eol + 2)

          nil when eol + 2 > limits.max_command ->
            {:error, "Command too long"}

          nil ->
            size = eol + 2
            {:command, binary_part(buffer, 0, size), rest(buffer, size), reset(f)}
        end
    end
  end

  # No line end yet: wait, unless what is there already breaks a cap.
  defp incomplete(buffer, %{pos: pos, limits: limits} = f) do
    cond do
      byte_size(buffer) - pos > limits.max_line -> {:error, "Line too long"}
      byte_size(buffer) > limits.max_command -> {:error, "Command too long"}
      true -> {:more, f}
    end
  end

  # The line ends with a literal of n bytes starting at `start`: skip over it once it is
  # all here, otherwise ask for it (once, unless LITERAL+) and wait.
  defp literal(buffer, f, n, plus?, start)
       when n > f.limits.max_literal or start + n > f.limits.max_command do
    if plus?,
      do: {:error, "Literal too large"},
      else: {:too_big, binary_part(buffer, 0, start), rest(buffer, start), reset(f)}
  end

  defp literal(buffer, f, n, _plus?, start) when byte_size(buffer) >= start + n,
    do: next(buffer, %{f | pos: start + n})

  defp literal(_buffer, f, _n, false, start) when f.continued_at != start,
    do: {:continue, %{f | continued_at: start}}

  defp literal(_buffer, f, _n, _plus?, _start), do: {:more, f}

  defp reset(f), do: %{f | pos: 0, continued_at: nil}
  defp rest(buffer, from), do: binary_part(buffer, from, byte_size(buffer) - from)
end
