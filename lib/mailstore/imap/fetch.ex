defmodule Mailstore.Imap.Fetch do
  @moduledoc """
  FETCH data items: parsing the request and rendering responses.

  Supported: UID, FLAGS, INTERNALDATE, RFC822.SIZE, ENVELOPE, BODY, BODYSTRUCTURE,
  RFC822, RFC822.HEADER, RFC822.TEXT, macros ALL, FAST and FULL, and
  BODY[]/BODY.PEEK[] with any section: "", HEADER, TEXT, HEADER.FIELDS (...),
  HEADER.FIELDS.NOT (...), part paths (1.2), their MIME/HEADER/TEXT, and partial
  <start.len>.

  BODY and BODYSTRUCTURE come from the MIME tree stored at delivery
  (`Mailstore.Core.Mime`), without reading the body. Part sections slice the raw
  message by the offsets in that tree.
  """
  alias Mailstore.Core.Mime
  alias Mailstore.Imap.{Format, Parser}

  @typedoc """
  What a section selects: the whole entity, its header, its text, its MIME header
  (part paths only), or header lines by field name (lowercase).
  """
  @type kind ::
          :full | :header | :text | :mime | {:fields, [binary]} | {:fields_not, [binary]}

  @typedoc "A body section: part path (`[]` for the whole message) and what to take."
  @type section :: {path :: [pos_integer], kind}

  @typedoc "Byte range `<start.len>` of a partial fetch, or nil for all of it."
  @type partial :: nil | {start :: non_neg_integer, len :: non_neg_integer}

  @typedoc """
  A parsed data item. RFC822 / RFC822.HEADER / RFC822.TEXT are body items too
  (RFC822.HEADER never sets `\\Seen`); `name` is the item as the response labels it.
  `:body_structure` is BODY (non-extensible), `:bodystructure` is BODYSTRUCTURE.
  """
  @type item ::
          :uid
          | :flags
          | :internaldate
          | :size
          | :envelope
          | :body_structure
          | :bodystructure
          | {:body, peek :: boolean, section, partial, name :: binary}

  @typedoc """
  A `Mailstore.Mailbox.fetch_meta/4` row: `:uid`, `:flags` and whatever the items
  read (`:internal_date`, `:size`, `:envelope`, `:bodystructure`).
  """
  @type message :: %{required(:uid) => pos_integer, optional(atom) => term}

  @doc """
  Data items of a FETCH: one item or a parenthesized list, macros expanded in place.
  Errors carry the text for a BAD reply.
  """
  @spec parse([Parser.token()]) :: {:ok, [item]} | {:error, binary}
  def parse([{:list, tokens}]), do: parse_items(tokens)
  def parse(tokens), do: parse_items(tokens)

  # Each body section is rendered from the message for every item that asks for it, so
  # repeating one (or asking for many) multiplies the response: identical items are
  # merged, and the number of items and of body sections is capped.
  @max_items 32
  @max_sections 8

  defp parse_items([]), do: {:error, "No fetch items"}

  defp parse_items(tokens) do
    tokens
    |> Enum.reduce_while({:ok, []}, fn
      {:atom, a}, {:ok, acc} ->
        case item(a) do
          {:ok, items} -> {:cont, {:ok, Enum.reverse(items, acc)}}
          {:error, _} = e -> {:halt, e}
        end

      _, _ ->
        {:halt, {:error, "Invalid fetch item"}}
    end)
    |> case do
      {:ok, items} -> limit(items |> Enum.reverse() |> Enum.uniq())
      error -> error
    end
  end

  defp limit(items) do
    cond do
      length(items) > @max_items ->
        {:error, "Too many fetch items"}

      Enum.count(items, &match?({:body, _, _, _, _}, &1)) > @max_sections ->
        {:error, "Too many body sections"}

      true ->
        {:ok, items}
    end
  end

  # A flat keyword table: its branches are not logic to split up.
  # credo:disable-for-next-line Credo.Check.Refactor.CyclomaticComplexity
  defp item(a) do
    case String.upcase(a) do
      "UID" -> {:ok, [:uid]}
      "FLAGS" -> {:ok, [:flags]}
      "INTERNALDATE" -> {:ok, [:internaldate]}
      "RFC822.SIZE" -> {:ok, [:size]}
      "ENVELOPE" -> {:ok, [:envelope]}
      "BODY" -> {:ok, [:body_structure]}
      "BODYSTRUCTURE" -> {:ok, [:bodystructure]}
      "FAST" -> {:ok, [:flags, :internaldate, :size]}
      "ALL" -> {:ok, [:flags, :internaldate, :size, :envelope]}
      "FULL" -> {:ok, [:flags, :internaldate, :size, :envelope, :body_structure]}
      "RFC822" -> {:ok, [{:body, false, {[], :full}, nil, "RFC822"}]}
      "RFC822.HEADER" -> {:ok, [{:body, true, {[], :header}, nil, "RFC822.HEADER"}]}
      "RFC822.TEXT" -> {:ok, [{:body, false, {[], :text}, nil, "RFC822.TEXT"}]}
      _ -> body_item(a)
    end
  end

  defp body_item(a) do
    re = ~r/^(BODY|BODY\.PEEK)\[([^\]]*)\](?:<(\d+)\.(\d+)>)?$/i

    case Regex.run(re, a) do
      [_, kind | rest] ->
        [spec | partial] = rest

        with {:ok, section, label} <- section(spec) do
          partial = partial(partial)
          name = "BODY[#{label}]" <> origin(partial)
          {:ok, [{:body, String.upcase(kind) == "BODY.PEEK", section, partial, name}]}
        end

      nil ->
        {:error, "Unknown fetch item #{a}"}
    end
  end

  defp partial([start, len]), do: {String.to_integer(start), String.to_integer(len)}
  defp partial(_), do: nil

  # The response names a partial fetch by its start only: BODY[]<0> (RFC 3501 7.4.2).
  defp origin(nil), do: ""
  defp origin({start, _len}), do: "<#{start}>"

  # "1.2.HEADER.FIELDS (FROM)" -> {[1, 2], {:fields, ["from"]}}
  defp section(spec) do
    up = String.upcase(String.trim(spec))

    {nums, rest} =
      case Regex.run(~r/^(\d+(?:\.\d+)*)(?:\.(.+))?$/s, up) do
        [_, nums] -> {nums, ""}
        [_, nums, rest] -> {nums, rest}
        nil -> {nil, up}
      end

    path = if nums, do: nums |> String.split(".") |> Enum.map(&String.to_integer/1), else: []

    with true <- 0 not in path || {:error, "Invalid section #{spec}"},
         {:ok, kind, kind_label} <- kind(rest, path) do
      label =
        [Enum.join(path, "."), kind_label]
        |> Enum.reject(&(&1 == ""))
        |> Enum.join(".")

      {:ok, {path, kind}, label}
    else
      {:error, _} = e -> e
      :error -> {:error, "Invalid section #{spec}"}
    end
  end

  defp kind(rest, path) do
    case Regex.run(~r/^HEADER\.FIELDS(\.NOT)?\s*\((.*)\)$/s, rest) do
      [_, not_, names] ->
        names = names |> String.split() |> Enum.map(&String.trim(&1, ~s(")))
        kind = if not_ == "", do: :fields, else: :fields_not

        {:ok, {kind, Enum.map(names, &String.downcase/1)},
         "HEADER.FIELDS#{not_} (#{Enum.join(names, " ")})"}

      nil ->
        case rest do
          "" -> {:ok, :full, ""}
          "HEADER" -> {:ok, :header, "HEADER"}
          "TEXT" -> {:ok, :text, "TEXT"}
          "MIME" when path != [] -> {:ok, :mime, "MIME"}
          _ -> :error
        end
    end
  end

  @doc "Any body section: the raw bytes must be read."
  @spec needs_body?([item]) :: boolean
  def needs_body?(items), do: Enum.any?(items, &match?({:body, _, _, _, _}, &1))

  @doc "Any non-PEEK body section: fetching sets `\\Seen` (RFC 3501 6.4.5)."
  @spec sets_seen?([item]) :: boolean
  def sets_seen?(items), do: Enum.any?(items, &match?({:body, false, _, _, _}, &1))

  @doc "BODY/BODYSTRUCTURE or a part section: the rows must carry the MIME tree."
  @spec needs_structure?([item]) :: boolean
  def needs_structure?(items) do
    Enum.any?(items, fn
      i when i in [:body_structure, :bodystructure] -> true
      {:body, _, {[_ | _], _}, _, _} -> true
      _ -> false
    end)
  end

  @doc """
  One `* n FETCH (...)` line. `msg` is a `Mailbox.fetch_meta/4` row, `raw` the bytes or
  nil. A row without a stored MIME tree gets one parsed from `raw`.
  """
  @spec render(pos_integer, [item], message, binary | nil) :: iodata
  def render(seq, items, msg, raw) do
    tree = Map.get(msg, :bodystructure) || (raw && needs_structure?(items) && Mime.parse(raw))

    parts =
      items
      |> Enum.map(fn
        :uid ->
          ["UID ", Integer.to_string(msg.uid)]

        :flags ->
          ["FLAGS ", Format.flags(msg.flags)]

        :internaldate ->
          ["INTERNALDATE ", Format.datetime(msg.internal_date)]

        :size ->
          ["RFC822.SIZE ", Integer.to_string(msg.size)]

        :envelope ->
          ["ENVELOPE ", Format.envelope(msg.envelope)]

        :body_structure ->
          ["BODY ", Format.body_structure(tree, false)]

        :bodystructure ->
          ["BODYSTRUCTURE ", Format.body_structure(tree, true)]

        {:body, _peek, section, partial, name} ->
          case extract(raw || "", tree, section) do
            nil -> [name, " NIL"]
            data -> [name, " ", Format.literal(slice(data, partial))]
          end
      end)
      |> Enum.intersperse(" ")

    ["* ", Integer.to_string(seq), " FETCH (", parts, ")\r\n"]
  end

  @doc """
  Bytes of a section, or nil when the part does not exist. Top-level sections work
  on the raw bytes alone; part paths need the MIME tree (a `Mailstore.Core.Mime` node).
  """
  @spec extract(binary, map | nil, section) :: binary | nil
  def extract(raw, _tree, {[], kind}), do: extract(raw, kind)

  def extract(raw, tree, {path, kind}) do
    case Mime.part(tree, path) do
      nil ->
        nil

      node ->
        case kind do
          :full -> Mime.slice(raw, node["b"])
          :mime -> Mime.slice(raw, node["h"])
          # HEADER and TEXT exist only for an encapsulated message.
          _ when not is_map_key(node, "m") -> ""
          _ -> message_section(raw, node["m"], kind)
        end
    end
  end

  defp message_section(raw, msg, :header), do: Mime.slice(raw, msg["h"])
  defp message_section(raw, msg, :text), do: Mime.slice(raw, msg["b"])

  defp message_section(raw, msg, {_, _} = fields),
    do: extract(Mime.slice(raw, msg["h"]), fields)

  @doc false
  # A top-level section of a message (or of an encapsulated message's bytes).
  @spec extract(binary, kind) :: binary
  def extract(raw, :full), do: raw
  def extract(raw, :header), do: raw |> split() |> elem(0)
  def extract(raw, :text), do: raw |> split() |> elem(1)
  def extract(raw, {:fields, names}), do: header_fields(raw, &(&1 in names))
  def extract(raw, {:fields_not, names}), do: header_fields(raw, &(&1 not in names))

  # Header block including the empty line that ends it, and the text after it.
  defp split(raw) do
    case :binary.match(raw, ["\r\n\r\n", "\n\n"]) do
      {pos, len} ->
        {binary_part(raw, 0, pos + len), binary_part(raw, pos + len, byte_size(raw) - pos - len)}

      :nomatch ->
        {raw, ""}
    end
  end

  defp header_fields(raw, keep?) do
    {header, _} = split(raw)

    header
    |> String.split(~r/\r?\n/)
    |> Enum.reject(&(&1 == ""))
    |> Enum.chunk_while(
      [],
      fn
        <<c, _::binary>> = line, acc when c in [?\s, ?\t] and acc != [] -> {:cont, [line | acc]}
        line, [] -> {:cont, [line]}
        line, acc -> {:cont, Enum.reverse(acc), [line]}
      end,
      fn
        [] -> {:cont, []}
        acc -> {:cont, Enum.reverse(acc), []}
      end
    )
    |> Enum.filter(fn [first | _] ->
      case :binary.split(first, ":") do
        [name, _] -> keep?.(name |> String.trim() |> String.downcase())
        _ -> false
      end
    end)
    |> Enum.map_join(fn lines -> Enum.map_join(lines, &(&1 <> "\r\n")) end)
    |> Kernel.<>("\r\n")
  end

  defp slice(data, nil), do: data
  defp slice(data, {start, _len}) when start >= byte_size(data), do: ""
  defp slice(data, {start, len}), do: binary_part(data, start, min(len, byte_size(data) - start))
end
