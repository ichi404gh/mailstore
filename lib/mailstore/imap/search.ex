defmodule Mailstore.Imap.Search do
  @moduledoc """
  SEARCH: parse keys into a tree and evaluate it over the selected folder.

  Evaluated over the cheapest data that answers the query (see `needs/1`): UID and
  sequence sets from the session's UID map without the database, pure UNSEEN from the
  partial index, flags/size/dates from narrow rows, headers from the envelope, and
  bodies only for TEXT, BODY and HEADER on non-envelope fields.

  SENTBEFORE/SENTON/SENTSINCE compare the calendar date of the Date header in its own
  time zone (RFC 3501 6.4.4), falling back to the internal date when Date is missing or
  unparsable. FROM/TO/CC/BCC match the raw header or any parsed address, so comments
  and groups do not hide an address.
  """
  alias Mailstore.Core.{Address, Headers, UidMap}
  alias Mailstore.Imap.{Format, Parser, SequenceSet}

  @typedoc """
  A search key. Flag names keep their case (system flags match case-insensitively,
  keywords exactly); header field names are lowercase; strings match as
  case-insensitive substrings. `:date` compares the internal date, `:sent` the Date
  header. A parsed query is always `{:and, keys}`.
  """
  @type key ::
          :all
          | :none
          | :recent
          | {:not, key}
          | {:and, [key]}
          | {:or, key, key}
          | {:flag, name :: binary, set? :: boolean}
          | {:header, field :: binary, substring :: binary}
          | {:body, binary}
          | {:text, binary}
          | {:larger, integer}
          | {:smaller, integer}
          | {:date | :sent, :before | :on | :since, Date.t()}
          | {:seqset | :uidset, [SequenceSet.range()]}

  @typedoc "The cheapest data that answers a query; see `needs/1`."
  @type need :: :ids | :flags | :full

  @typedoc """
  A message to match: `:seq` and `:uid` always, plus what `needs/1` asked for
  (`:flags`, `:size`, `:internal_date`, `:envelope`, `:raw`).
  """
  @type message :: %{
          required(:seq) => pos_integer,
          required(:uid) => pos_integer,
          optional(atom) => term
        }

  @typedoc "The session's view: largest sequence number and UID, \\Recent UIDs."
  @type context :: %{
          required(:max_seq) => non_neg_integer,
          required(:max_uid) => non_neg_integer,
          optional(:recent) => MapSet.t(pos_integer)
        }

  @flag_keys %{
    "ANSWERED" => {"\\Answered", true},
    "UNANSWERED" => {"\\Answered", false},
    "DELETED" => {"\\Deleted", true},
    "UNDELETED" => {"\\Deleted", false},
    "DRAFT" => {"\\Draft", true},
    "UNDRAFT" => {"\\Draft", false},
    "FLAGGED" => {"\\Flagged", true},
    "UNFLAGGED" => {"\\Flagged", false},
    "SEEN" => {"\\Seen", true},
    "UNSEEN" => {"\\Seen", false}
  }
  @header_keys %{
    "FROM" => "from",
    "TO" => "to",
    "CC" => "cc",
    "BCC" => "bcc",
    "SUBJECT" => "subject"
  }
  @date_keys %{
    "BEFORE" => {:date, :before},
    "ON" => {:date, :on},
    "SINCE" => {:date, :since},
    "SENTBEFORE" => {:sent, :before},
    "SENTON" => {:sent, :on},
    "SENTSINCE" => {:sent, :since}
  }
  @address_fields ~w(from to cc bcc)
  @months ~w(jan feb mar apr may jun jul aug sep oct nov dec)
  # Header fields kept in the envelope column (key in the stored map).
  @envelope_fields %{
    "date" => "date",
    "subject" => "subject",
    "from" => "from",
    "sender" => "sender",
    "reply-to" => "reply_to",
    "to" => "to",
    "cc" => "cc",
    "bcc" => "bcc",
    "in-reply-to" => "in_reply_to",
    "message-id" => "message_id"
  }

  @doc """
  Parses SEARCH arguments, with an optional leading `CHARSET` (only UTF-8 and
  US-ASCII), into `{:and, keys}`. `{:error, :badcharset}` is for a NO [BADCHARSET];
  other errors carry the text for a BAD reply.
  """
  @spec parse([Parser.token()]) :: {:ok, key} | {:error, :badcharset | binary}
  def parse([{:atom, a}, charset | rest]) do
    if String.upcase(a) == "CHARSET" do
      if String.upcase(value(charset)) in ["UTF-8", "US-ASCII"],
        do: parse_keys(rest),
        else: {:error, :badcharset}
    else
      parse_keys([{:atom, a}, charset | rest])
    end
  end

  def parse(tokens), do: parse_keys(tokens)

  defp parse_keys([]), do: {:error, "Missing search keys"}

  defp parse_keys(tokens) do
    with {:ok, keys} <- keys(tokens, []), do: {:ok, {:and, keys}}
  end

  defp keys([], acc), do: {:ok, Enum.reverse(acc)}

  defp keys(tokens, acc) do
    with {:ok, key, rest} <- key(tokens), do: keys(rest, [key | acc])
  end

  defp key([{:list, list} | rest]) do
    with {:ok, keys} <- keys(list, []), do: {:ok, {:and, keys}, rest}
  end

  # A flat keyword table: its branches are not logic to split up.
  # credo:disable-for-next-line Credo.Check.Refactor.CyclomaticComplexity
  defp key([{:atom, a} | rest]) do
    up = String.upcase(a)

    cond do
      up == "ALL" ->
        {:ok, :all, rest}

      # \\Recent is per session: the session passes its recent UIDs in the context.
      up == "RECENT" ->
        {:ok, :recent, rest}

      up == "OLD" ->
        {:ok, {:not, :recent}, rest}

      up == "NEW" ->
        {:ok, {:and, [:recent, {:flag, "\\Seen", false}]}, rest}

      Map.has_key?(@flag_keys, up) ->
        flag_key(@flag_keys[up], rest)

      up in ["KEYWORD", "UNKEYWORD"] ->
        arg(rest, &{:flag, &1, up == "KEYWORD"})

      Map.has_key?(@header_keys, up) ->
        arg(rest, &{:header, @header_keys[up], &1})

      up == "HEADER" ->
        header(rest)

      up == "BODY" ->
        arg(rest, &{:body, &1})

      up == "TEXT" ->
        arg(rest, &{:text, &1})

      up in ["LARGER", "SMALLER"] ->
        number(rest, up)

      Map.has_key?(@date_keys, up) ->
        date(rest, @date_keys[up])

      up == "UID" ->
        set(rest, :uidset)

      up == "NOT" ->
        with {:ok, k, rest} <- key(rest), do: {:ok, {:not, k}, rest}

      up == "OR" ->
        with {:ok, a, rest} <- key(rest),
             {:ok, b, rest} <- key(rest),
             do: {:ok, {:or, a, b}, rest}

      true ->
        set([{:atom, a} | rest], :seqset)
    end
  end

  defp key(_), do: {:error, "Invalid search key"}

  defp flag_key({name, want}, rest), do: {:ok, {:flag, name, want}, rest}

  defp arg([v | rest], build) when elem(v, 0) in [:atom, :string],
    do: {:ok, build.(value(v)), rest}

  defp arg(_, _), do: {:error, "Missing search argument"}

  defp header([f, v | rest]), do: {:ok, {:header, String.downcase(value(f)), value(v)}, rest}
  defp header(_), do: {:error, "HEADER needs a field and a value"}

  defp number([v | rest], kind) do
    case Integer.parse(value(v)) do
      {n, ""} -> {:ok, {if(kind == "LARGER", do: :larger, else: :smaller), n}, rest}
      _ -> {:error, "Invalid number"}
    end
  end

  defp number(_, _), do: {:error, "Missing number"}

  defp date([v | rest], {kind, op}) do
    case Format.parse_date(value(v)) do
      {:ok, d} -> {:ok, {kind, op, d}, rest}
      :error -> {:error, "Invalid date"}
    end
  end

  defp date(_, _), do: {:error, "Missing date"}

  defp set([{:atom, s} | rest], kind) do
    case SequenceSet.parse(s) do
      {:ok, ranges} -> {:ok, {kind, ranges}, rest}
      :error -> {:error, "Unknown search key #{s}"}
    end
  end

  defp set(_, _), do: {:error, "Invalid sequence set"}

  defp value({:atom, a}), do: a
  defp value({:string, s}), do: s

  @doc """
  The cheapest data that answers the query:
    * `:ids` - only UID / sequence sets (and ALL, NOT/OR of those): the session's UID
      map is enough, no database
    * `:flags` - also flags, size, dates: narrow rows, no envelope or body
    * `:full` - headers or text: envelope, and bodies if `needs_body?/1`
  """
  @spec needs(key) :: need
  def needs(:all), do: :ids
  def needs(:none), do: :ids
  def needs({:seqset, _}), do: :ids
  def needs(:recent), do: :ids
  def needs({:uidset, _}), do: :ids
  def needs({:flag, _, _}), do: :flags
  def needs({:larger, _}), do: :flags
  def needs({:smaller, _}), do: :flags
  def needs({:date, _, _}), do: :flags
  def needs({:sent, _, _}), do: :full
  def needs({:not, a}), do: needs(a)
  def needs({:or, a, b}), do: max_need(needs(a), needs(b))
  def needs({:and, keys}), do: Enum.reduce(keys, :ids, &max_need(needs(&1), &2))
  def needs(_header_or_text), do: :full

  defp max_need(a, b) do
    rank = %{ids: 0, flags: 1, full: 2}
    if rank[a] >= rank[b], do: a, else: b
  end

  @doc "Is this exactly `UNSEEN`? (Served from a partial index.)"
  @spec only_unseen?(key) :: boolean
  def only_unseen?({:and, [{:flag, "\\Seen", false}]}), do: true
  def only_unseen?(_), do: false

  @doc """
  UIDs that can possibly match, from a top-level UID or sequence set ANDed with the rest
  (e.g. `UID 4380:* UNSEEN`), or `:all`. Narrows what is loaded from the database.
  """
  @spec candidates(key, UidMap.t()) :: [pos_integer] | :all
  def candidates({:and, keys}, map) do
    Enum.find_value(keys, :all, fn
      {:uidset, r} -> SequenceSet.uids(r, map)
      {:seqset, r} -> r |> SequenceSet.seqs(UidMap.size(map)) |> Enum.map(&UidMap.uid(map, &1))
      _ -> nil
    end)
  end

  def candidates(_tree, _map), do: :all

  @doc "Does evaluation need message bodies?"
  @spec needs_body?(key) :: boolean
  def needs_body?({:and, keys}), do: Enum.any?(keys, &needs_body?/1)
  def needs_body?({:or, a, b}), do: needs_body?(a) or needs_body?(b)
  def needs_body?({:not, a}), do: needs_body?(a)
  def needs_body?({:body, _}), do: true
  def needs_body?({:text, _}), do: true
  def needs_body?({:header, f, _}), do: not Map.has_key?(@envelope_fields, f)
  def needs_body?(_), do: false

  @doc """
  The messages that match, in the order given (sequence order from the callers).
  `msgs` carry the fields `needs/1` asked for; `:raw` may be nil.
  """
  @spec run(key, [msg], context) :: [msg] when msg: message
  def run(tree, msgs, %{max_seq: _, max_uid: _} = ctx) do
    tree = resolve_sets(tree, ctx)
    Enum.filter(msgs, &match(tree, &1, ctx))
  end

  # Message sets become sorted intervals once, so matching costs a binary search per
  # message instead of a walk over every range the client wrote.
  defp resolve_sets({:seqset, r}, ctx), do: {:seq_in, set_tuple(r, ctx.max_seq)}
  defp resolve_sets({:uidset, r}, ctx), do: {:uid_in, set_tuple(r, ctx.max_uid)}
  defp resolve_sets({:and, keys}, ctx), do: {:and, Enum.map(keys, &resolve_sets(&1, ctx))}
  defp resolve_sets({:or, a, b}, ctx), do: {:or, resolve_sets(a, ctx), resolve_sets(b, ctx)}
  defp resolve_sets({:not, a}, ctx), do: {:not, resolve_sets(a, ctx)}
  defp resolve_sets(key, _ctx), do: key

  defp set_tuple(ranges, max), do: ranges |> SequenceSet.intervals(max) |> List.to_tuple()

  defp match(:all, _m, _), do: true
  defp match(:none, _m, _), do: false
  defp match(:recent, m, ctx), do: MapSet.member?(Map.get(ctx, :recent, MapSet.new()), m.uid)
  defp match({:and, keys}, m, ctx), do: Enum.all?(keys, &match(&1, m, ctx))
  defp match({:or, a, b}, m, ctx), do: match(a, m, ctx) or match(b, m, ctx)
  defp match({:not, a}, m, ctx), do: not match(a, m, ctx)
  defp match({:flag, name, want}, m, _), do: has_flag?(m.flags, name) == want
  defp match({:larger, n}, m, _), do: m.size > n
  defp match({:smaller, n}, m, _), do: m.size < n
  defp match({:seq_in, t}, m, _), do: SequenceSet.member_of_tuple?(t, m.seq)
  defp match({:uid_in, t}, m, _), do: SequenceSet.member_of_tuple?(t, m.uid)
  defp match({:body, s}, m, _), do: contains?(body_text(m.raw), s)
  defp match({:text, s}, m, _), do: contains?(m.raw, s)

  defp match({:date, op, d}, m, _), do: compare_date(DateTime.to_date(m.internal_date), op, d)

  defp match({:sent, op, d}, m, _) do
    sent = sent_date((m.envelope || %{})["date"]) || DateTime.to_date(m.internal_date)
    compare_date(sent, op, d)
  end

  defp match({:header, field, s}, m, _) when field in @address_fields do
    case header_value(m, field) do
      nil ->
        false

      value ->
        s == "" or contains?(value, s) or
          Enum.any?(Address.mailboxes(value), fn a ->
            contains?("#{a.mailbox}@#{a.host}", s) or contains?(a.name, s)
          end)
    end
  end

  defp match({:header, field, s}, m, _) do
    case header_value(m, field) do
      nil -> false
      value -> s == "" or contains?(value, s)
    end
  end

  defp compare_date(date, op, d) do
    cmp = Date.compare(date, d)

    case op do
      :before -> cmp == :lt
      :on -> cmp == :eq
      :since -> cmp != :lt
    end
  end

  defp header_value(m, field) do
    case Map.fetch(@envelope_fields, field) do
      {:ok, key} ->
        (m.envelope || %{})[key]

      :error ->
        values = for {^field, v} <- Headers.parse(m.raw || ""), do: v
        if values == [], do: nil, else: Enum.join(values, " ")
    end
  end

  # Calendar date of an RFC 5322 date in its own zone: "Sun, 25 Mar 2007 01:00:00 +0200".
  defp sent_date(nil), do: nil

  defp sent_date(value) do
    with [_, d, mon, y] <- Regex.run(~r/(\d{1,2})\s+([A-Za-z]{3})\s+(\d{2,4})/, value),
         i when i != nil <- Enum.find_index(@months, &(&1 == String.downcase(mon))),
         {:ok, date} <- Date.new(full_year(String.to_integer(y)), i + 1, String.to_integer(d)) do
      date
    else
      _ -> nil
    end
  end

  # RFC 5322 4.3: two-digit years 00-49 are 20xx, 50-99 are 19xx.
  defp full_year(y) when y < 50, do: 2000 + y
  defp full_year(y) when y < 100, do: 1900 + y
  defp full_year(y), do: y

  defp has_flag?(flags, "\\" <> _ = name),
    do: Enum.any?(flags, &(String.downcase(&1) == String.downcase(name)))

  defp has_flag?(flags, name), do: name in flags

  defp body_text(nil), do: ""
  defp body_text(raw), do: raw |> Headers.split() |> elem(1)

  defp contains?(nil, _), do: false
  defp contains?(hay, needle), do: String.contains?(String.downcase(hay), String.downcase(needle))
end
