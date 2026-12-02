defmodule Mailstore.Core.Mime.Params do
  @moduledoc """
  Parameters of MIME header fields (RFC 2045 5.1): `type/sub; name=value; ...`, as in
  Content-Type and Content-Disposition.

  Values may be quoted (`name="a;b"`, with backslash escapes). RFC 2231 extended
  parameters are decoded as Dovecot does: continuations (`name*0`, `name*1*`) are
  joined, and charset-encoded values (`name*=utf-8''%D1%84...`) become plain UTF-8
  under `name`. A charset that cannot be converted keeps the encoded form under
  `name*`.
  """

  @typedoc "`[name, value]`: a list, not a tuple, because the tree is stored as JSON."
  @type param :: [String.t()]

  @doc """
  Value of parameter `name` (lowercase), or nil. Names keep the case they were
  written in (as Dovecot shows them), so the lookup ignores case.
  """
  @spec get([param], String.t()) :: String.t() | nil
  def get(params, name) do
    Enum.find_value(params, fn [k, v] -> if String.downcase(k) == name, do: v end)
  end

  @doc ~S"""
  Splits a header value into its main part and parameters, unquoting values and
  joining / decoding RFC 2231 parameters:

      iex> Mailstore.Core.Mime.Params.split(~s(text/plain; charset="utf-8"; name="a;b"))
      {"text/plain", [["charset", "utf-8"], ["name", "a;b"]]}
  """
  @spec split(String.t()) :: {String.t(), [param]}
  def split(value) do
    [main | rest] = split_unquoted(value, ?;)

    params = rest |> Enum.flat_map(&name_value/1) |> rfc2231()
    {String.trim(main), params}
  end

  # One `name=value` piece; without a name or "=" it is dropped.
  defp name_value(piece) do
    case :binary.split(piece, "=") do
      [k, v] ->
        k = String.trim(k)
        if k == "", do: [], else: [[k, unquote_value(String.trim(v))]]

      _ ->
        []
    end
  end

  defp split_unquoted(s, sep), do: split_unquoted(s, sep, false, [], [])

  defp split_unquoted(<<>>, _sep, _q, cur, acc),
    do: Enum.reverse([cur |> Enum.reverse() |> IO.iodata_to_binary() | acc])

  defp split_unquoted(<<?\\, c, rest::binary>>, sep, true, cur, acc),
    do: split_unquoted(rest, sep, true, [c, ?\\ | cur], acc)

  defp split_unquoted(<<?", rest::binary>>, sep, q, cur, acc),
    do: split_unquoted(rest, sep, not q, [?" | cur], acc)

  defp split_unquoted(<<c, rest::binary>>, sep, false, cur, acc) when c == sep,
    do:
      split_unquoted(rest, sep, false, [], [cur |> Enum.reverse() |> IO.iodata_to_binary() | acc])

  defp split_unquoted(<<c, rest::binary>>, sep, q, cur, acc),
    do: split_unquoted(rest, sep, q, [c | cur], acc)

  defp unquote_value(<<?", rest::binary>>) do
    rest
    |> String.replace_suffix(~s("), "")
    |> String.replace(~r/\\(.)/s, "\\1")
  end

  defp unquote_value(v), do: v

  # RFC 2231, decoded as Dovecot does: continuations (`name*0`, `name*1*`) are joined,
  # charset-encoded values (`name*=utf-8''%D1%84...`) become plain UTF-8 under `name`.
  # A charset we cannot convert keeps the encoded form under `name*`.
  defp rfc2231(params) do
    {order, groups} = Enum.reduce(params, {[], %{}}, &collect/2)

    order
    |> Enum.reverse()
    |> Enum.map(fn
      {:plain, k, v} -> [k, v]
      {:group, key} -> decode_segments(Enum.sort_by(groups[key], &elem(&1, 0)))
    end)
  end

  # Plain parameters keep their place; RFC 2231 segments are grouped by lowercase name,
  # the group placed where its first segment was.
  defp collect([k, v], {order, groups}) do
    case Regex.run(~r/^(.+?)\*(\d+)?(\*)?$/, k) do
      nil ->
        {[{:plain, k, v} | order], groups}

      [_, name | rest] ->
        {n, ext?} = segment(rest)
        key = String.downcase(name)
        order = if Map.has_key?(groups, key), do: order, else: [{:group, key} | order]
        {order, Map.update(groups, key, [{n, ext?, v, name}], &[{n, ext?, v, name} | &1])}
    end
  end

  # `{number, charset-encoded?}` of a segment from the name's suffix: `*` (single
  # encoded value), `*N` or `*N*`.
  defp segment([]), do: {0, true}
  defp segment(["", "*"]), do: {0, true}
  defp segment([n]), do: {String.to_integer(n), false}
  defp segment([n, star]), do: {String.to_integer(n), star == "*"}

  defp decode_segments([{_, first_ext?, _, name} | _] = segs) do
    {charset, parts} =
      segs
      |> Enum.with_index()
      |> Enum.map_reduce(nil, fn
        {{_, true, v, _}, 0}, _ ->
          case String.split(v, "'", parts: 3) do
            [charset, _lang, text] -> {percent_decode(text), String.downcase(charset)}
            _ -> {percent_decode(v), nil}
          end

        {{_, true, v, _}, _}, cs ->
          {percent_decode(v), cs}

        {{_, false, v, _}, _}, cs ->
          {v, cs}
      end)
      |> then(fn {parts, cs} -> {cs, parts} end)

    raw = Enum.join(parts)

    case to_utf8(charset, raw, first_ext?) do
      # %00 decodes to NUL, which Postgres refuses in text and jsonb.
      {:ok, text} -> [name, String.replace(text, <<0>>, "")]
      :error -> [name <> "*", Enum.map_join(segs, &elem(&1, 2))]
    end
  end

  defp to_utf8(_charset, raw, false), do: if(String.valid?(raw), do: {:ok, raw}, else: :error)

  defp to_utf8(charset, raw, true) when charset in [nil, "", "utf-8", "utf8", "us-ascii"],
    do: if(String.valid?(raw), do: {:ok, raw}, else: :error)

  defp to_utf8(charset, raw, true) when charset in ["iso-8859-1", "latin1"],
    do: {:ok, :unicode.characters_to_binary(raw, :latin1)}

  defp to_utf8(_charset, _raw, true), do: :error

  defp percent_decode(text) do
    URI.decode(text)
  rescue
    ArgumentError -> text
  end
end
