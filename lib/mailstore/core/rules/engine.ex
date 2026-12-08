defmodule Mailstore.Core.Rules.Engine do
  @moduledoc """
  Runs compiled delivery rules on one message (`Mailstore.Core.Rules.evaluate/3`).

  The evaluation state is a struct: the message as the actions have changed it so far
  (bytes and parsed headers kept in step), lazily decoded header values and body
  parts, regex captures, and the outcome being built (keep, copies, class, ...).
  """
  alias Mailstore.Core.{Headers, MimeText, Rules}
  alias Mailstore.Core.Rules.Compiler

  # A pathological pattern counts as no match instead of hanging delivery.
  @run_opts [match_limit: 1_000_000, match_limit_recursion: 50_000]

  @typep t :: %__MODULE__{}

  defstruct [
    # The message after header edits, and the original (body tests read that one).
    :raw,
    :orig,
    # Mime tree of the original, if the caller had it.
    :tree,
    :headers,
    :class,
    :vars,
    # Scope of the rule whose actions are running (`Rules.t()` `scope`).
    :scope,
    forwardings: [],
    # Text parts of the body and their case-folded copies, computed on first use.
    parts: nil,
    folded_parts: nil,
    # Decoded values per header name; header edits reset it.
    decoded: %{},
    # Groups of the last capturing regex in the current rule.
    captures: [],
    keep: nil,
    implicit_keep: true,
    discarded: false,
    forwarded: false,
    copies: [],
    matched: [],
    notifications: [],
    stopped: false
  ]

  @doc "See `Mailstore.Core.Rules.evaluate/3`."
  @spec evaluate([Rules.t()], binary, keyword) :: Rules.outcome()
  def evaluate(rules, raw, opts \\ []) do
    headers = Headers.parse(raw)

    st = %__MODULE__{
      raw: raw,
      orig: raw,
      tree: Keyword.get(opts, :tree),
      headers: headers,
      class: Keyword.get(opts, :class, :other),
      vars: vars(headers, Keyword.get(opts, :to_address)),
      forwardings: Keyword.get(opts, :forwardings, [])
    }

    {detect, forward} =
      rules |> Enum.sort_by(&{&1.position, &1.id || 0}) |> Enum.split_with(&(&1.stage == :detect))

    st = st |> run_stage(detect) |> run_forward_stage(forward)

    %{
      keep: st.keep || if(st.implicit_keep, do: st.raw),
      message: st.raw,
      discarded: st.discarded,
      copies: Enum.reverse(st.copies),
      class: st.class,
      matched: Enum.reverse(st.matched),
      notifications: Enum.reverse(st.notifications)
    }
  end

  # Only with forwarding targets. Unless a rule stopped or forwarded already, the
  # message is forwarded at the end, like the final `else` of the Sieve script.
  defp run_forward_stage(%{stopped: true} = st, _rules), do: st
  defp run_forward_stage(%{forwardings: []} = st, _rules), do: st

  defp run_forward_stage(st, rules) do
    st = run_stage(st, rules)
    if st.stopped or st.forwarded, do: st, else: forward(st, [])
  end

  defp run_stage(st, []), do: st
  defp run_stage(%{stopped: true} = st, _rules), do: st

  defp run_stage(st, [rule | rest]) do
    {hit, st} = test(rule.test, %{st | captures: []})

    st =
      if hit,
        do:
          run_actions(%{st | matched: [rule.name | st.matched], scope: rule.scope}, rule.actions),
        else: st

    run_stage(st, rest)
  end

  ## Actions

  defp run_actions(st, []), do: st
  defp run_actions(st, [:stop | _]), do: %{st | stopped: true}
  defp run_actions(st, [action | rest]), do: run_actions(act(action, st), rest)

  @spec act(Rules.action(), t) :: t
  defp act(:keep, st), do: %{st | keep: st.raw, implicit_keep: false}
  defp act(:discard, st), do: %{st | implicit_keep: false, discarded: true}
  defp act({:forward, headers}, st), do: forward(st, headers)

  # The address is a literal (the compiler refuses variables in it); the rule's scope
  # goes along, for Delivery to decide which of our mailboxes it may reach.
  defp act({:redirect, address}, st),
    do: %{
      st
      | copies: [{{:address, address, st.scope}, st.raw} | st.copies],
        implicit_keep: false
    }

  defp act({:set_class, class}, st), do: %{st | class: class}
  defp act({:notify, name}, st), do: %{st | notifications: [{name, st.vars} | st.notifications]}
  defp act({:add_header, {name, value}}, st), do: put_header(st, name, expand(value, st))
  defp act({:delete_header, name}, st), do: remove_header(st, name)

  defp act({:set_header, {name, value}}, st),
    do: st |> remove_header(name) |> put_header(name, expand(value, st))

  # Once per message; a redirect-mode forwarding cancels the implicit keep.
  defp forward(%{forwarded: true} = st, _headers), do: st

  defp forward(st, headers) do
    copy =
      Enum.reduce(headers, st.raw, fn {n, v}, raw -> Headers.prepend(raw, n, expand(v, st)) end)

    copies = Enum.reduce(st.forwardings, st.copies, &[{&1.target, copy} | &2])
    redirect? = Enum.any?(st.forwardings, &(&1.mode == "redirect"))

    %{st | copies: copies, forwarded: true, implicit_keep: st.implicit_keep and not redirect?}
  end

  # The parsed header list is kept in step with the bytes instead of being parsed again.
  defp put_header(st, name, value) do
    %{
      st
      | raw: Headers.prepend(st.raw, name, value),
        headers: [{String.downcase(name), value} | st.headers],
        decoded: %{}
    }
  end

  defp remove_header(st, name) do
    lname = String.downcase(name)

    %{
      st
      | raw: Headers.delete(st.raw, name),
        headers: Enum.reject(st.headers, &(elem(&1, 0) == lname)),
        decoded: %{}
    }
  end

  ## Tests

  @spec test(Rules.test(), t) :: {boolean, t}
  defp test(true, st), do: {true, st}
  defp test({:not, t}, st), do: with({hit, st} <- test(t, st), do: {not hit, st})
  defp test({:class, classes}, st), do: {st.class in classes, st}

  defp test({:any, tests}, st) do
    Enum.reduce_while(tests, {false, st}, fn t, {false, st} ->
      case test(t, st) do
        {true, st} -> {:halt, {true, st}}
        {false, st} -> {:cont, {false, st}}
      end
    end)
  end

  defp test({:all, tests}, st) do
    Enum.reduce_while(tests, {true, st}, fn t, {true, st} ->
      case test(t, st) do
        {true, st} -> {:cont, {true, st}}
        {false, st} -> {:halt, {false, st}}
      end
    end)
  end

  # Every occurrence of the header, RFC 2047 decoded once per message.
  defp test({:header, name, match}, st) do
    case st.decoded do
      %{^name => values} ->
        match_any(values, match, st)

      _ ->
        values = for {^name, v} <- st.headers, do: MimeText.decode_header(v)
        match_any(values, match, %{st | decoded: Map.put(st.decoded, name, values)})
    end
  end

  # Header edits never touch the body: parts come from the original once, and their
  # case-folded copies once, for the case-insensitive tests.
  defp test({:body, match}, st) do
    st = if st.parts, do: st, else: %{st | parts: MimeText.parts(st.orig, st.tree)}

    case match do
      {op, _, false, _} when op in [:contains, :is] ->
        st =
          if st.folded_parts,
            do: st,
            else: %{st | folded_parts: Enum.map(st.parts, &Compiler.fold(&1, false))}

        match_any(st.folded_parts, put_elem(match, 2, true), st)

      _ ->
        match_any(st.parts, match, st)
    end
  end

  @spec match_any([binary], Rules.match(), t) :: {boolean, t}
  defp match_any([], {:exists, _, _, _}, st), do: {false, st}
  defp match_any([_ | _], {:exists, _, _, _}, st), do: {true, st}

  defp match_any(values, {:contains, needles, sensitive, _}, st) do
    hit =
      Enum.any?(values, fn v ->
        v = Compiler.fold(v, sensitive)
        Enum.any?(needles, &(:binary.match(v, &1) != :nomatch))
      end)

    {hit, st}
  end

  defp match_any(values, {:is, s, sensitive, _}, st),
    do: {Enum.any?(values, &(Compiler.fold(&1, sensitive) == s)), st}

  defp match_any(values, {:regex, patterns, sensitive, capture}, st) do
    patterns =
      patterns |> Enum.map(&resolve(&1, sensitive, st.captures)) |> Enum.reject(&is_nil/1)

    Enum.find_value(values, {false, st}, fn v ->
      Enum.find_value(patterns, &run_regex(v, &1, capture, st))
    end)
  end

  defp run_regex(value, mp, capture, st) do
    case :re.run(value, mp, [{:capture, :all_but_first, :binary} | @run_opts]) do
      {:match, groups} -> {true, if(capture, do: %{st | captures: groups}, else: st)}
      _nomatch_or_limit -> nil
    end
  end

  # ${n} in a pattern: the n-th capture of an earlier test, escaped. nil if the
  # expanded pattern does not compile.
  defp resolve({:dynamic, pattern}, sensitive, captures) do
    expanded =
      Regex.replace(~r/\$\{(\d+)\}/, pattern, fn _, n ->
        captures |> Enum.at(String.to_integer(n) - 1, "") |> Regex.escape()
      end)

    case Compiler.compile_regex(expanded, sensitive) do
      {:ok, mp} -> mp
      _ -> nil
    end
  end

  defp resolve(mp, _sensitive, _captures), do: mp

  ## Variables

  # What the Sieve script set as variables: From address, envelope recipient, Message-ID.
  # The sender controls them, and they go into header values: CR, LF and NUL are
  # dropped (a bare CR survives header parsing) and the length is capped.
  defp vars(headers, to_address) do
    from = Headers.get(headers, "from")

    # The address in the last <...> of the value. Brackets cannot nest, so the pattern
    # stays linear in the length of the header (`<(.+@.+)>$` backtracked cubically);
    # possessive quantifiers never give back what they took.
    from_address =
      case from && Regex.run(~r/<([^<>@]++@[^<>]++)>\s*+$/, from) do
        [_, addr] -> addr
        _ -> from || "no_address_found"
      end

    %{
      "from_address" => from_address,
      "to_address" => to_address || "",
      "message_id" => Headers.get(headers, "message-id") || "no_message_id_found"
    }
    |> Map.new(fn {k, v} -> {k, header_safe(v)} end)
  end

  @max_var_bytes 512

  defp header_safe(value) do
    value = String.replace(value, ["\r", "\n", <<0>>], "")

    if byte_size(value) > @max_var_bytes,
      do: value |> binary_part(0, @max_var_bytes) |> String.replace_invalid(""),
      else: value
  end

  defp expand(value, st) do
    Regex.replace(~r/\$\{(from_address|to_address|message_id)\}/, value, fn _, v -> st.vars[v] end)
  end
end
