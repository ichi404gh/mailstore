defmodule Mailstore.Core.Mime do
  @moduledoc """
  MIME structure of a message (RFC 2045/2046), parsed once at delivery.

  The result is a tree of parts with byte offsets into the raw message, stored as jsonb
  in `messages.bodystructure`. IMAP renders BODY/BODYSTRUCTURE from it without reading
  the body, and FETCH `BODY[1.2]`, `BODY[2.HEADER]`, `BODY[1.MIME]` slice the raw bytes
  by these offsets instead of parsing again (later: range reads from cold storage).

  A node describes one entity, i.e. a header block followed by a body. The root is the
  message itself; a `message/rfc822` part keeps its encapsulated message under `"m"`,
  with the same shape. Keys are short because the tree is stored in every row:

      "t", "s"   type and subtype, lowercase       "p"   params [[name, value], ...]
      "id"       Content-ID                        "ds"  Content-Description
      "e"        Content-Transfer-Encoding         "md5" Content-MD5
      "dp"       disposition [type, params]        "l"   Content-Language [tag, ...]
      "lo"       Content-Location
      "h"        [offset, length] of the header block, including the empty line
      "b"        [offset, length] of the body (transfer-encoded bytes)
      "n"        lines in the body: LFs, as Dovecot counts (text/* and message/rfc822)
      "c"        child nodes (multipart)
      "m", "env" encapsulated message node and its ENVELOPE fields (message/rfc822)

  Absent keys mean NIL. Header values are made valid UTF-8 (jsonb rejects anything
  else); parameters keep their names' case and values as written, except that RFC 2231
  continuations are joined and charset-encoded values decoded to UTF-8, like Dovecot.
  The parser never fails: malformed input degrades to text/plain or to fewer parts.
  """
  alias Mailstore.Core.Headers
  alias Mailstore.Core.Mime.Params

  @max_depth 32
  @max_parts 1000
  # Line counts are summed per block of this many bytes (see line_index/1).
  @block 65_536

  @typedoc "`[offset, length]` of a byte region of the raw message."
  @type region :: [non_neg_integer]

  @typedoc """
  A node of the MIME tree: one entity, keyed as in the table above. String keys and
  JSON values, so the map read back from jsonb is the same. Always present: `"t"`,
  `"s"`, `"p"` (`[Mailstore.Core.Mime.Params.param()]`), `"e"`, `"h"` and `"b"`
  (`t:region/0`); `"c"` holds child entities, `"m"` an entity, `"env"` a
  `t:Mailstore.Core.Headers.envelope/0`.
  """
  @type entity :: %{optional(String.t()) => term}

  @doc ~S"""
  MIME tree of a raw message: the root entity. Never fails. The work is capped at 32
  levels and 1000 parts in the whole tree: a multipart nested deeper is shown as
  text/plain, parts past the limit stay inside the last one. Work and memory grow
  linearly with the size of the message, however its parts are nested.

      iex> raw = "Subject: x\r\n\r\nhello"
      iex> tree = Mailstore.Core.Mime.parse(raw)
      iex> {tree["t"], tree["s"], tree["h"], tree["b"]}
      {"text", "plain", [0, 14], [14, 5]}
      iex> Mailstore.Core.Mime.slice(raw, tree["b"])
      "hello"
  """
  @spec parse(binary) :: entity
  def parse(raw) when is_binary(raw) do
    {node, _count} = entity(raw, line_index(raw), 0, byte_size(raw), {"text", "plain"}, 0, 0)
    node
  end

  ## Entities

  # Parses the entity at raw[start, len). `count` is the number of parts seen so far,
  # threaded through to cap the work a hostile message can cause; `ix` is the
  # message's line_index/1.
  # One `cond` choosing how to treat the body reads better than predicates spread out.
  # credo:disable-for-next-line Credo.Check.Refactor.CyclomaticComplexity
  defp entity(raw, ix, start, len, default_type, depth, count) do
    hlen = header_length(raw, start, len)
    headers = Headers.parse(binary_part(raw, start, hlen))
    {type, subtype, params} = content_type(Headers.get(headers, "content-type"), default_type)

    node =
      %{
        "t" => type,
        "s" => subtype,
        "p" => params,
        "e" => enc = encoding(Headers.get(headers, "content-transfer-encoding")),
        "h" => [start, hlen],
        "b" => [start + hlen, len - hlen]
      }
      |> put("id", Headers.get(headers, "content-id"))
      |> put("ds", Headers.get(headers, "content-description"))
      |> put("md5", Headers.get(headers, "content-md5"))
      |> put("dp", disposition(Headers.get(headers, "content-disposition")))
      |> put("l", language(Headers.get(headers, "content-language")))
      |> put("lo", Headers.get(headers, "content-location"))

    body_start = start + hlen
    body_len = len - hlen
    count = count + 1
    deep? = depth >= @max_depth or count >= @max_parts

    cond do
      type == "multipart" and not deep? ->
        multipart(raw, ix, node, body_start, body_len, depth, count)

      # BODYSTRUCTURE has no multipart without children.
      type == "multipart" ->
        {opaque(raw, ix, node, body_start, body_len), count}

      # An encoded message/rfc822 is not a message we can look into; still a leaf.
      type == "message" and subtype == "rfc822" and enc in ["7bit", "8bit", "binary"] and
          not deep? ->
        {inner, count} =
          entity(raw, ix, body_start, body_len, {"text", "plain"}, depth + 1, count)

        [_, inner_hlen] = inner["h"]
        inner_headers = Headers.parse(binary_part(raw, body_start, inner_hlen))

        node =
          node
          |> Map.put("m", inner)
          |> Map.put("env", Headers.envelope(inner_headers))
          |> Map.put("n", lines(raw, ix, body_start, body_len))

        {node, count}

      type == "text" or (type == "message" and subtype == "rfc822") ->
        {Map.put(node, "n", lines(raw, ix, body_start, body_len)), count}

      true ->
        {node, count}
    end
  end

  defp multipart(raw, ix, node, body_start, body_len, depth, count) do
    child_type = if node["s"] == "digest", do: {"message", "rfc822"}, else: {"text", "plain"}

    ranges =
      case param(node["p"], "boundary") do
        b when is_binary(b) and b != "" -> split_parts(raw, body_start, body_len, b)
        _ -> []
      end

    case ranges do
      [] ->
        {opaque(raw, ix, node, body_start, body_len), count}

      ranges ->
        ranges = cap(ranges, max(@max_parts - count, 1))
        {children, count} = children(raw, ix, ranges, child_type, depth + 1, count, [])
        {Map.put(node, "c", children), count}
    end
  end

  # Children in order. Once the part limit is reached (by the children of an earlier
  # sibling, say), the remaining siblings become one last part, so the whole tree stays
  # within the limit and not only each level.
  defp children(_raw, _ix, [], _type, _depth, count, acc), do: {Enum.reverse(acc), count}

  defp children(raw, ix, [{s, l} | rest], type, depth, count, acc) do
    if count >= @max_parts and rest != [] do
      {last_s, last_l} = List.last(rest)
      {node, count} = entity(raw, ix, s, last_s + last_l - s, type, depth, count)
      {Enum.reverse([node | acc]), count}
    else
      {node, count} = entity(raw, ix, s, l, type, depth, count)
      children(raw, ix, rest, type, depth, count, [node | acc])
    end
  end

  # A multipart we cannot split (no boundary, or too deep) is shown as plain text.
  defp opaque(raw, ix, node, body_start, body_len) do
    node = %{node | "t" => "text", "s" => "plain", "p" => [["charset", "us-ascii"]]}
    Map.put(node, "n", lines(raw, ix, body_start, body_len))
  end

  # Past the part limit, the remaining parts stay inside the last one, as in Dovecot:
  # the bytes are all still reachable, the tree stays small.
  defp cap(ranges, max) do
    case Enum.split(ranges, max - 1) do
      {_, [_]} ->
        ranges

      {_, []} ->
        ranges

      {kept, [{s, _} | _] = rest} ->
        {last_s, last_l} = List.last(rest)
        kept ++ [{s, last_s + last_l - s}]
    end
  end

  # Byte ranges of the body parts between boundary delimiters. The line break before a
  # delimiter belongs to the delimiter (RFC 2046 5.1.1); preamble and epilogue are
  # dropped. Without a close delimiter the last part runs to the end of the body.
  defp split_parts(raw, body_start, body_len, boundary) do
    body = binary_part(raw, body_start, body_len)
    dash = "--" <> boundary

    delimiters =
      body
      |> :binary.matches(dash)
      |> Stream.flat_map(fn {pos, dlen} ->
        line_start? = pos == 0 or :binary.at(body, pos - 1) == ?\n
        if line_start?, do: delimiter(body, pos, pos + dlen), else: []
      end)
      # Beyond the part limit the rest is one part anyway (see cap/2).
      |> Enum.take(@max_parts + 1)

    delimiters
    |> Enum.chunk_every(2, 1, [:eof])
    |> Enum.flat_map(fn
      [{_pos, :close, _}, _] ->
        []

      [{_pos, :open, content_start}, next] ->
        content_end =
          case next do
            {npos, _, _} -> before_line_break(body, npos)
            :eof -> body_len
          end

        [{body_start + content_start, max(content_end - content_start, 0)}]
    end)
    |> take_until_close(delimiters)
  end

  # Parts after a close delimiter are epilogue, even if more delimiters follow.
  defp take_until_close(parts, delimiters) do
    case Enum.find_index(delimiters, &match?({_, :close, _}, &1)) do
      nil -> parts
      i -> Enum.take(parts, i)
    end
  end

  # A delimiter line is "--boundary" followed by "--" (close) or by optional
  # whitespace and the line break. Anything else is a longer boundary or content.
  defp delimiter(body, pos, after_dash) do
    rest = binary_part(body, after_dash, byte_size(body) - after_dash)

    case rest do
      <<"--", _::binary>> ->
        [{pos, :close, nil}]

      _ ->
        {line_len, next} =
          case :binary.match(rest, "\n") do
            {i, 1} -> {i, after_dash + i + 1}
            :nomatch -> {byte_size(rest), byte_size(body)}
          end

        if blank?(binary_part(rest, 0, line_len)), do: [{pos, :open, next}], else: []
    end
  end

  defp blank?(s), do: s =~ ~r/^[ \t\r]*$/

  defp before_line_break(body, pos) when pos >= 2 do
    case binary_part(body, pos - 2, 2) do
      "\r\n" -> pos - 2
      <<_, ?\n>> -> pos - 1
      _ -> pos
    end
  end

  defp before_line_break(body, 1), do: if(:binary.at(body, 0) == ?\n, do: 0, else: 1)
  defp before_line_break(_body, 0), do: 0

  # Length of the header block at raw[start, len), including the empty line ending it.
  # An entity that starts with an empty line has no headers.
  defp header_length(raw, start, len) do
    region = binary_part(raw, start, len)

    case region do
      <<"\r\n", _::binary>> ->
        2

      <<"\n", _::binary>> ->
        1

      _ ->
        case :binary.match(region, ["\r\n\r\n", "\n\n", "\n\r\n"]) do
          {pos, mlen} -> pos + mlen
          :nomatch -> len
        end
    end
  end

  # Line count as Dovecot reports it: the number of LFs (a last line without one does
  # not count). Whole blocks come from the index, only the two ends are counted, so
  # parts nested in each other do not count the same bytes again at every level.
  defp lines(raw, ix, start, len) do
    stop = start + len
    first = div(start + @block - 1, @block)
    last = div(stop, @block)

    if last <= first do
      count_lf(raw, start, len)
    else
      count_lf(raw, start, first * @block - start) + elem(ix, last) - elem(ix, first) +
        count_lf(raw, last * @block, stop - last * @block)
    end
  end

  # LFs before each block boundary: element i counts raw[0, i * @block).
  defp line_index(raw) do
    blocks = div(byte_size(raw), @block)

    {sums, _} =
      Enum.map_reduce(0..(blocks - 1)//1, 0, fn i, sum ->
        sum = sum + count_lf(raw, i * @block, @block)
        {sum, sum}
      end)

    List.to_tuple([0 | sums])
  end

  # LFs in raw[start, len), a block at a time (the list of matches stays small).
  defp count_lf(_raw, _start, len) when len <= 0, do: 0

  defp count_lf(raw, start, len) when len > @block,
    do: count_lf(raw, start, @block) + count_lf(raw, start + @block, len - @block)

  defp count_lf(raw, start, len), do: length(:binary.matches(raw, "\n", scope: {start, len}))

  ## Header values

  defp content_type(nil, {t, s}), do: {t, s, default_params(t)}

  defp content_type(value, {dt, ds} = default) do
    {main, params} = Params.split(value)

    case String.split(main, "/", parts: 2) do
      [t, s] when t != "" and s != "" ->
        t = t |> String.trim() |> String.downcase()
        s = s |> String.trim() |> String.downcase()

        params =
          if t == "text" and Params.get(params, "charset") == nil,
            do: params ++ [["charset", "us-ascii"]],
            else: params

        {t, s, params}

      # Invalid Content-Type: RFC 2045 5.2 says treat as text/plain; keep the
      # multipart/digest default for its children.
      _ ->
        if default == {"message", "rfc822"},
          do: {dt, ds, []},
          else: {"text", "plain", default_params("text")}
    end
  end

  defp default_params("text"), do: [["charset", "us-ascii"]]
  defp default_params(_), do: []

  defp encoding(nil), do: "7bit"

  defp encoding(value) do
    case value |> String.trim() |> String.downcase() do
      "" -> "7bit"
      enc -> enc
    end
  end

  defp disposition(nil), do: nil

  defp disposition(value) do
    {main, params} = Params.split(value)

    case main |> String.trim() |> String.downcase() do
      "" -> nil
      type -> [type, params]
    end
  end

  defp language(nil), do: nil

  defp language(value) do
    case value |> String.split(",") |> Enum.map(&String.trim/1) |> Enum.reject(&(&1 == "")) do
      [] -> nil
      tags -> tags
    end
  end

  @doc """
  Value of the parameter `name` (lowercase) in a node's `"p"` list, or nil.
  Parameter names keep the case they were written in, so the lookup ignores case.
  """
  @spec param([Params.param()], String.t()) :: String.t() | nil
  defdelegate param(params, name), to: Params, as: :get

  defp put(map, _key, nil), do: map
  defp put(map, key, value), do: Map.put(map, key, value)

  ## Sections

  @doc """
  Resolves a section part path (`[1, 2]` for `BODY[1.2]`) to a node, or nil.

  Every message has a part 1: for a non-multipart entity it is the entity itself.
  Below a message/rfc822 part, numbering continues inside the encapsulated message.
  """
  @spec part(entity, [pos_integer]) :: entity | nil
  def part(node, []), do: node

  def part(node, [n | rest]) do
    sub =
      case node do
        %{"c" => children} -> if n <= length(children), do: Enum.at(children, n - 1)
        _ -> if n == 1, do: node
      end

    cond do
      sub == nil -> nil
      rest == [] -> sub
      Map.has_key?(sub, "m") -> part(sub["m"], rest)
      true -> part(sub, rest)
    end
  end

  @doc "Bytes of an `[offset, length]` region, cut at the end of `raw` (empty past it)."
  @spec slice(binary, region) :: binary
  def slice(raw, [offset, len]) do
    if offset >= byte_size(raw),
      do: "",
      else: binary_part(raw, offset, min(len, byte_size(raw) - offset))
  end

  @doc """
  The tree of the same message with `delta` bytes of header lines put in front (what
  delivery rules do when they add a header): offsets move, the root header grows.
  `tree` must be a root (header at offset 0), as `parse/1` returns it.
  """
  @spec shift(entity, non_neg_integer) :: entity
  def shift(tree, 0), do: tree

  def shift(%{"h" => [0, hlen]} = root, delta),
    do: shift_node(%{root | "h" => [-delta, hlen + delta]}, delta)

  defp shift_node(node, delta) do
    node
    |> Map.update!("h", fn [o, l] -> [o + delta, l] end)
    |> Map.update!("b", fn [o, l] -> [o + delta, l] end)
    |> update_present("c", fn children -> Enum.map(children, &shift_node(&1, delta)) end)
    |> update_present("m", &shift_node(&1, delta))
  end

  defp update_present(node, key, fun),
    do: if(node[key], do: Map.update!(node, key, fun), else: node)
end
