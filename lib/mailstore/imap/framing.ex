defmodule Mailstore.Imap.Framing do
  @moduledoc """
  Cuts complete commands out of the TCP byte stream. A command ends at CRLF unless
  the line ends with a literal marker `{n}` / `{n+}`; then n raw bytes follow and the
  command continues after them. For a synchronizing literal `{n}` the server must send
  a continuation (`+ ...`) before the client sends the bytes: `next/2` reports that.
  """
  @max_line 64 * 1024
  @max_literal 64 * 1024 * 1024

  # pos: where the scan of the current (incomplete) command stopped;
  # continued_at: literal start we already sent "+" for.
  defstruct pos: 0, continued_at: nil

  @typedoc "Scan state between calls, so a long literal is not rescanned on every packet."
  @type t :: %__MODULE__{pos: non_neg_integer, continued_at: non_neg_integer | nil}

  @doc "State for the start of a command."
  @spec new() :: t
  def new, do: %__MODULE__{}

  @doc """
  Looks for the next complete command in `buffer` (everything received and not yet
  consumed):

    * `{:command, command, rest, state}` - a command with its literals and final CRLF;
      `rest` is what follows it;
    * `{:continue, state}` - a synchronizing literal is announced: send `+ ...` and wait;
    * `{:more, state}` - wait for more bytes;
    * `{:error, reason}` - a line over 64 KiB or a literal over 64 MiB; close the connection.

  Call it again with the grown buffer and the returned state.
  """
  @spec next(binary, t) ::
          {:command, binary, rest :: binary, t}
          | {:continue, t}
          | {:more, t}
          | {:error, binary}
  def next(buffer, %__MODULE__{pos: pos} = f) do
    case :binary.match(buffer, "\r\n", scope: {pos, byte_size(buffer) - pos}) do
      :nomatch ->
        if byte_size(buffer) - pos > @max_line, do: {:error, "Line too long"}, else: {:more, f}

      {eol, 2} ->
        line = binary_part(buffer, pos, eol - pos)

        case Regex.run(~r/\{(\d+)(\+?)\}$/, line) do
          [_, digits, plus] ->
            literal(buffer, f, String.to_integer(digits), plus == "+", eol + 2)

          nil ->
            size = eol + 2

            {:command, binary_part(buffer, 0, size),
             binary_part(buffer, size, byte_size(buffer) - size), new()}
        end
    end
  end

  # The line ends with a literal of n bytes starting at `start`: skip over it once it is
  # all here, otherwise ask for it (once, unless LITERAL+) and wait.
  defp literal(_buffer, _f, n, _plus?, _start) when n > @max_literal,
    do: {:error, "Literal too large"}

  defp literal(buffer, f, n, _plus?, start) when byte_size(buffer) >= start + n,
    do: next(buffer, %{f | pos: start + n})

  defp literal(_buffer, f, _n, false, start) when f.continued_at != start,
    do: {:continue, %{f | continued_at: start}}

  defp literal(_buffer, f, _n, _plus?, _start), do: {:more, f}
end
