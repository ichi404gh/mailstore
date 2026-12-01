defmodule Mailstore.Core.Headers do
  @moduledoc """
  Minimal RFC 5322 header parsing: enough for envelope, threading and indexes; the
  MIME structure is `Mailstore.Core.Mime`. Values are made valid UTF-8 here, because
  Postgres text and jsonb reject anything else and raw 8-bit headers do occur.
  """

  @typedoc """
  Header fields in message order: `{lowercase_name, value}`, folded lines joined,
  values trimmed and valid UTF-8 (8-bit bytes read as Latin-1, NULs dropped).
  """
  @type t :: [{String.t(), String.t()}]

  @typedoc """
  What IMAP ENVELOPE is built from (`envelope/1`): `"date"`, `"subject"`, `"from"`,
  `"sender"`, `"reply_to"`, `"to"`, `"cc"`, `"bcc"`, `"in_reply_to"`, `"message_id"`,
  each the first such header's value or nil. Stored as jsonb.
  """
  @type envelope :: %{String.t() => String.t() | nil}

  @doc """
  Splits a raw message at the first empty line into `{header_block, body}`; neither
  part includes the empty line. Without one, it is all header.
  """
  @spec split(binary) :: {binary, binary}
  def split(raw) do
    case :binary.match(raw, ["\r\n\r\n", "\n\n"]) do
      {pos, len} ->
        {binary_part(raw, 0, pos), binary_part(raw, pos + len, byte_size(raw) - pos - len)}

      :nomatch ->
        {raw, ""}
    end
  end

  @doc ~S"""
  Parses the header block of a raw message (the body is ignored) into `t:t/0`.
  Lines without a colon are skipped.

      iex> Mailstore.Core.Headers.parse("Subject: Hi\r\n  there\r\nX-Tag: 1\r\n\r\nbody")
      [{"subject", "Hi there"}, {"x-tag", "1"}]
  """
  @spec parse(binary) :: t
  def parse(raw) do
    {block, _body} = split(raw)

    block
    |> :binary.split(["\r\n", "\n"], [:global])
    |> unfold([])
    |> Enum.flat_map(fn line ->
      case :binary.split(line, ":") do
        [name, value] -> [{name |> String.trim() |> String.downcase(), clean(String.trim(value))}]
        _ -> []
      end
    end)
  end

  defp unfold([], acc), do: Enum.reverse(acc)

  defp unfold([<<c, _::binary>> = line | rest], [prev | acc]) when c in [?\s, ?\t],
    do: unfold(rest, [prev <> " " <> String.trim_leading(line) | acc])

  defp unfold(["" | rest], acc), do: unfold(rest, acc)
  defp unfold([line | rest], acc), do: unfold(rest, [line | acc])

  @doc "Value of the first header `name` (lowercase), or nil."
  @spec get(t, String.t()) :: String.t() | nil
  def get(headers, name) do
    case List.keyfind(headers, name, 0) do
      {_, value} -> value
      nil -> nil
    end
  end

  @doc """
  All `<msg-id>` tokens in a header value, brackets included, in order
  (References, In-Reply-To).

      iex> Mailstore.Core.Headers.msg_ids("<a@x> (comment) <b@y>")
      ["<a@x>", "<b@y>"]
  """
  @spec msg_ids(String.t() | nil) :: [String.t()]
  def msg_ids(nil), do: []
  def msg_ids(value), do: ~r/<[^<>\s]+>/ |> Regex.scan(value) |> List.flatten()

  @doc "The first `<msg-id>` in a header value, or nil."
  @spec first_msg_id(String.t() | nil) :: String.t() | nil
  def first_msg_id(value), do: value |> msg_ids() |> List.first()

  @doc """
  Bare lowercase addr-spec from a From/To-like header: the first one in angle
  brackets, else the first `local@domain` word, else nil. For indexes; IMAP
  ENVELOPE uses `Mailstore.Core.Address`.

      iex> Mailstore.Core.Headers.address(~s("Bob B" <Bob@Example.ORG>))
      "bob@example.org"
  """
  @spec address(String.t() | nil) :: String.t() | nil
  def address(nil), do: nil

  def address(value) do
    case Regex.run(~r/<([^<>\s]+@[^<>\s]+)>/, value) do
      [_, addr] ->
        String.downcase(addr)

      nil ->
        case Regex.run(~r/[^\s<>,;"]+@[^\s<>,;"]+/, value) do
          [addr] -> String.downcase(addr)
          nil -> nil
        end
    end
  end

  @doc """
  Adds a header field on top of the message (as Sieve `addheader`), with the line
  ending the message already uses.
  """
  @spec prepend(binary, String.t(), String.t()) :: binary
  def prepend(raw, name, value) do
    eol = if :binary.match(raw, "\r\n") != :nomatch, do: "\r\n", else: "\n"
    name <> ": " <> value <> eol <> raw
  end

  @doc "Removes every occurrence of a header field, folded continuation lines included."
  @spec delete(binary, String.t()) :: binary
  def delete(raw, name) do
    {block, body, sep} =
      case :binary.match(raw, ["\r\n\r\n", "\n\n"]) do
        {pos, len} ->
          {binary_part(raw, 0, pos), binary_part(raw, pos + len, byte_size(raw) - pos - len),
           binary_part(raw, pos, len)}

        :nomatch ->
          {raw, "", ""}
      end

    lname = String.downcase(name) <> ":"

    eol =
      if String.contains?(sep, "\r\n") or String.contains?(block, "\r\n"), do: "\r\n", else: "\n"

    {lines, _dropping} =
      block
      |> String.split(~r/\r?\n/)
      |> Enum.reduce({[], false}, fn line, {acc, dropping} ->
        cond do
          dropping and String.starts_with?(line, [" ", "\t"]) -> {acc, true}
          String.starts_with?(String.downcase(line), lname) -> {acc, true}
          true -> {[line | acc], false}
        end
      end)

    Enum.join(Enum.reverse(lines), eol) <> sep <> body
  end

  @envelope_fields ~w(date subject from sender reply-to to cc bcc in-reply-to message-id)

  @doc "Header values IMAP ENVELOPE is built from (formatting happens in the IMAP layer)."
  @spec envelope(t) :: envelope
  def envelope(headers) do
    Map.new(@envelope_fields, fn f -> {String.replace(f, "-", "_"), get(headers, f)} end)
  end

  defp clean(value) do
    value =
      if String.valid?(value), do: value, else: :unicode.characters_to_binary(value, :latin1)

    String.replace(value, <<0>>, "")
  end
end
