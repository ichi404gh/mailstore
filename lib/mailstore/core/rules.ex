defmodule Mailstore.Core.Rules do
  @moduledoc """
  Delivery rules: what a Sieve script does at delivery, as data instead of a template.

  A rule is a JSON-compatible map, stored in the directory (`delivery_rules`) and
  compiled once when loaded:

      %{"name" => "VendorA", "stage" => "detect", "position" => 20,
        "test" => %{"header" => "Message-ID", "contains" => "<vendor-a-", "case" => "sensitive"},
        "actions" => [%{"add_header" => ["X-Warmup-Vendor", "VendorA"]},
                      %{"set_class" => "warmup"}, "stop"]}

  ## Evaluation

  Two stages, each an ordered list (global, tenant and account rules merged by
  `position`). `detect` runs for every message. `forward` runs only when the mailbox
  has forwarding targets (`Directory.forwardings_for/2`); if no rule in it stops, the
  message is forwarded at its end, like the final `else` of the Sieve script. `stop`
  ends all evaluation.

  As in Sieve: the message is kept in the recipient's mailbox (implicit keep) unless
  `discard`, `redirect` or a redirect-mode forwarding cancels it; `keep` stores it as it
  is at that moment; header edits are visible to later tests and to messages stored
  after them, not before.

  ## Tests

    * `%{"header" => name, op => value}`, op one of `"contains"`, `"is"`, `"matches"`
      (glob `*` `?`), `"regex"`, `"contains_any"` (list), `"exists" => true`; every
      occurrence of the header is tried, RFC 2047 decoded;
    * `%{"body" => %{op => value}}`: any text part, decoded (`Core.MimeText`), with
      `"contains"`, `"contains_any"`, `"regex"` or `"regex_any"`;
    * `"case" => "sensitive"` (Sieve `i;octet`); the default is ASCII case-insensitive
      (Sieve's `i;ascii-casemap`);
    * `%{"any" => [...]}`, `%{"all" => [...]}`, `%{"not" => test}`, `%{"class" => [..]}`,
      `true`;
    * a header `regex` with `"capture" => true` binds its groups as `${1}`, `${2}`, ...
      for the tests after it in the same `all`; there they are inserted regex-escaped.

  Regexes are PCRE with `$` matching only at the end (POSIX, as in Pigeonhole), run
  with a match limit: a pathological pattern counts as no match instead of hanging.

  ## Actions

  `"keep"`, `"discard"`, `"stop"`, `"forward"` or `%{"forward" => %{"headers" =>
  [[name, value]]}}` (the headers go on the forwarded copies only),
  `%{"redirect" => address}`, `%{"add_header" => [name, value]}` (on top, as Sieve
  `addheader`), `%{"set_header" => [name, value]}`, `%{"delete_header" => name}`,
  `%{"set_class" => class}`, `%{"notify" => name}` (reported to the caller, e.g. CRM
  hooks). Header values may use `${from_address}`, `${to_address}`, `${message_id}`;
  the sender controls them, so CR, LF and NUL are dropped and they are cut at 512
  bytes. A redirect address is a literal: a variable would let the message choose
  where it goes. `Mailstore.Delivery` lets a redirect reach a mailbox of another
  tenant only from a global rule.
  """
  alias Mailstore.Core.Rules.{Compiler, Engine}

  @enforce_keys [:name, :stage, :position, :test, :actions]
  defstruct [:id, :name, :stage, :position, :test, :actions, :scope]

  @typedoc "Message class, set upstream or by `set_class`."
  @type class :: Mailstore.Core.MessageClass.t()

  @typedoc """
  A compiled match: `{op, operand, case_sensitive?, capture?}`. Case-insensitive
  operands are stored ASCII-folded; a regex with `${n}` stays `{:dynamic, source}`
  until the captures are known.
  """
  @type match ::
          {:exists, nil, boolean, false}
          | {:contains, [binary], boolean, false}
          | {:is, binary, boolean, false}
          | {:regex, [:re.mp() | {:dynamic, binary}], boolean, boolean}

  @typedoc "A compiled test."
  @type test ::
          true
          | {:not, test}
          | {:any, [test]}
          | {:all, [test]}
          | {:class, [class]}
          | {:header, lowercase_name :: binary, match}
          | {:body, match}

  @typedoc "A compiled action."
  @type action ::
          :keep
          | :discard
          | :stop
          | {:forward, [{binary, binary}]}
          | {:redirect, binary}
          | {:add_header, {binary, binary}}
          | {:set_header, {binary, binary}}
          | {:delete_header, binary}
          | {:set_class, class}
          | {:notify, binary}

  @type t :: %__MODULE__{
          id: integer | nil,
          name: String.t(),
          stage: :detect | :forward,
          position: integer,
          test: test,
          actions: [action, ...],
          scope: term
        }

  @typedoc "Result of `evaluate/3`."
  @type outcome :: %{
          keep: binary | nil,
          message: binary,
          discarded: boolean,
          copies: [{target :: term, binary}],
          class: class,
          matched: [String.t()],
          notifications: [{String.t(), map}]
        }

  @doc "Validates and compiles a rule map. `{:ok, %Rules{}}` or `{:error, reason}`."
  @spec compile(map) :: {:ok, t} | {:error, String.t()}
  defdelegate compile(rule), to: Compiler

  @doc """
  Runs `rules` (compiled, any order: they are sorted by stage and position) on a raw
  message. `opts`: `:class` (from upstream, default `:other`), `:to_address` (envelope
  recipient), `:forwardings` (`[%{target: term, mode: "copy" | "redirect"}]`, already
  filtered by class), `:tree` (the message's `Mime.parse/1` result, if already known).

  Returns the outcome: `keep` (the bytes to store in the recipient's mailbox, or nil),
  `message` (the message after every header edit, kept or not), `discarded` (a
  `discard` action ran), `copies` (`{target, bytes}` for forwardings,
  `{{:address, addr, scope}, bytes}` for redirects, `scope` that of the rule), the
  final `class`, the names of the rules that matched, notifications.
  """
  @spec evaluate([t], binary, keyword) :: outcome
  defdelegate evaluate(rules, raw, opts \\ []), to: Engine
end
