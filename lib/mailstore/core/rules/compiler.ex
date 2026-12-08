defmodule Mailstore.Core.Rules.Compiler do
  @moduledoc """
  Validates rule maps (the JSON stored in `delivery_rules`) and compiles them into
  `Mailstore.Core.Rules` structs: tests and actions become tuples, regexes are
  compiled once, case-insensitive operands are folded in advance.

  The rule language is described in `Mailstore.Core.Rules`.
  """
  alias Mailstore.Core.Rules

  # Explicit tables rather than String.to_existing_atom/1: the atoms need not exist yet.
  @stages %{"detect" => :detect, "forward" => :forward}
  @classes Map.new(~w(other warmup reply bounce sent spam_test)a, &{Atom.to_string(&1), &1})
  @simple_actions %{"keep" => :keep, "discard" => :discard, "stop" => :stop}

  @doc "See `Mailstore.Core.Rules.compile/1`."
  @spec compile(map) :: {:ok, Rules.t()} | {:error, String.t()}
  def compile(%{} = rule) do
    with {:ok, name} <- fetch(rule, "name", &is_binary/1),
         {:ok, stage} <- fetch(rule, "stage", &Map.has_key?(@stages, &1)),
         {:ok, test} <- compile_test(Map.get(rule, "test", true)),
         {:ok, actions} <- compile_actions(Map.get(rule, "actions")) do
      {:ok,
       %Rules{
         id: rule["id"],
         name: name,
         stage: @stages[stage],
         position: rule["position"] || 0,
         scope: rule["scope"],
         test: test,
         actions: actions
       }}
    end
  end

  @doc """
  ASCII case folding (Sieve `i;ascii-casemap`): only A-Z change, so byte offsets and
  non-ASCII text stay as they are. With `case_sensitive? = true` the input is returned.
  """
  @spec fold(binary, case_sensitive? :: boolean) :: binary
  def fold(s, true), do: s
  def fold(s, false), do: for(<<c <- s>>, into: "", do: <<if(c in ?A..?Z, do: c + 32, else: c)>>)

  @doc "Compiles a regex the way rules use them: `$` only at the end, as in POSIX."
  @spec compile_regex(binary, case_sensitive? :: boolean) :: {:ok, :re.mp()} | {:error, term}
  def compile_regex(source, true), do: :re.compile(source, [:dollar_endonly])
  def compile_regex(source, false), do: :re.compile(source, [:dollar_endonly, :caseless])

  defp fetch(map, key, valid?) do
    value = Map.get(map, key)
    if valid?.(value), do: {:ok, value}, else: {:error, "#{key}: invalid #{inspect(value)}"}
  end

  ## Tests

  defp compile_test(true), do: {:ok, true}
  defp compile_test(nil), do: {:ok, true}

  defp compile_test(%{"any" => tests}) when is_list(tests),
    do: with({:ok, ts} <- compile_all(tests, &compile_test/1), do: {:ok, {:any, ts}})

  defp compile_test(%{"all" => tests}) when is_list(tests),
    do: with({:ok, ts} <- compile_all(tests, &compile_test/1), do: {:ok, {:all, ts}})

  defp compile_test(%{"not" => test}) do
    with {:ok, t} <- compile_test(test), do: {:ok, {:not, t}}
  end

  defp compile_test(%{"class" => classes}) do
    classes = List.wrap(classes)

    if Enum.all?(classes, &Map.has_key?(@classes, &1)),
      do: {:ok, {:class, Enum.map(classes, &@classes[&1])}},
      else: {:error, "class: unknown #{inspect(classes)}"}
  end

  defp compile_test(%{"header" => name} = t) when is_binary(name) do
    with {:ok, match} <- compile_match(Map.drop(t, ["header"])),
         do: {:ok, {:header, String.downcase(name), match}}
  end

  defp compile_test(%{"body" => %{} = t}) do
    with {:ok, match} <- compile_match(t), do: {:ok, {:body, match}}
  end

  defp compile_test(other), do: {:error, "unknown test #{inspect(other)}"}

  defp compile_match(t) do
    sensitive = Map.get(t, "case") == "sensitive"
    capture = Map.get(t, "capture") == true
    ops = Map.drop(t, ["case", "capture"])

    case Map.to_list(ops) do
      [{"exists", true}] ->
        {:ok, {:exists, nil, sensitive, false}}

      [{"contains", s}] when is_binary(s) ->
        {:ok, {:contains, [fold(s, sensitive)], sensitive, false}}

      [{"contains_any", l}] when is_list(l) ->
        {:ok, {:contains, Enum.map(l, &fold(&1, sensitive)), sensitive, false}}

      [{"is", s}] when is_binary(s) ->
        {:ok, {:is, fold(s, sensitive), sensitive, false}}

      [{"matches", glob}] when is_binary(glob) ->
        compile_regexes([glob_to_regex(glob)], sensitive, capture)

      [{"regex", re}] when is_binary(re) ->
        compile_regexes([re], sensitive, capture)

      [{"regex_any", res}] when is_list(res) ->
        compile_regexes(res, sensitive, capture)

      _ ->
        {:error,
         "expected one of contains, contains_any, is, matches, regex, regex_any, exists in #{inspect(t)}"}
    end
  end

  defp compile_regexes(patterns, sensitive, capture) do
    with {:ok, compiled} <- compile_all(patterns, &compile_pattern(&1, sensitive)),
         do: {:ok, {:regex, compiled, sensitive, capture}}
  end

  # A pattern with ${n} is compiled when evaluated, after the captures are known.
  defp compile_pattern(pattern, sensitive) do
    if Regex.match?(~r/\$\{\d+\}/, pattern) do
      {:ok, {:dynamic, pattern}}
    else
      case compile_regex(pattern, sensitive) do
        {:ok, mp} -> {:ok, mp}
        {:error, {msg, pos}} -> {:error, "regex #{inspect(pattern)} at #{pos}: #{msg}"}
      end
    end
  end

  defp glob_to_regex(glob) do
    body =
      glob
      |> String.graphemes()
      |> Enum.map_join(fn
        "*" -> ".*"
        "?" -> "."
        c -> Regex.escape(c)
      end)

    "\\A" <> body <> "\\z"
  end

  ## Actions

  defp compile_actions(actions) when is_list(actions) and actions != [],
    do: compile_all(actions, &compile_action/1)

  defp compile_actions(other),
    do: {:error, "actions: expected a non-empty list, got #{inspect(other)}"}

  defp compile_action(a) when is_map_key(@simple_actions, a), do: {:ok, @simple_actions[a]}

  defp compile_action("forward"), do: {:ok, {:forward, []}}

  defp compile_action(%{"forward" => %{} = opts}) do
    headers = Map.get(opts, "headers", [])

    if Enum.all?(headers, &header_pair?/1),
      do: {:ok, {:forward, Enum.map(headers, &List.to_tuple/1)}},
      else: {:error, "forward headers: expected [[name, value], ...]"}
  end

  # A literal address only: a variable would let the message pick where it goes.
  defp compile_action(%{"redirect" => address}) when is_binary(address) do
    if Regex.match?(~r/\A[^\s@<>()\[\]\\,;:"$]{1,64}@[a-zA-Z0-9.-]{1,253}\z/, address),
      do: {:ok, {:redirect, address}},
      else: {:error, "redirect: expected a literal address, got #{inspect(address)}"}
  end

  defp compile_action(%{"delete_header" => name}) when is_binary(name),
    do: {:ok, {:delete_header, name}}

  defp compile_action(%{"notify" => name}) when is_binary(name), do: {:ok, {:notify, name}}

  defp compile_action(%{"set_class" => class}) when is_map_key(@classes, class),
    do: {:ok, {:set_class, @classes[class]}}

  defp compile_action(%{"add_header" => pair}) do
    if header_pair?(pair),
      do: {:ok, {:add_header, List.to_tuple(pair)}},
      else: {:error, "add_header: expected [name, value]"}
  end

  defp compile_action(%{"set_header" => pair}) do
    if header_pair?(pair),
      do: {:ok, {:set_header, List.to_tuple(pair)}},
      else: {:error, "set_header: expected [name, value]"}
  end

  defp compile_action(other), do: {:error, "unknown action #{inspect(other)}"}

  # A header field name (RFC 5322 ftext) and a single-line value.
  defp header_pair?([name, value]) when is_binary(name) and is_binary(value),
    do: Regex.match?(~r/^[!-9;-~]+$/, name) and not String.contains?(value, ["\r", "\n"])

  defp header_pair?(_), do: false

  # Compiles every item in order; the first error wins.
  defp compile_all(items, fun) do
    items
    |> Enum.reduce_while({:ok, []}, fn item, {:ok, acc} ->
      case fun.(item) do
        {:ok, compiled} -> {:cont, {:ok, [compiled | acc]}}
        error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, acc} -> {:ok, Enum.reverse(acc)}
      error -> error
    end
  end
end
