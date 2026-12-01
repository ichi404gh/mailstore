defmodule Mailstore.Core.Flags do
  @moduledoc """
  IMAP system flags packed into a smallint; everything else is a keyword.
  Keywords are kept sorted and unique so the database can compare them cheaply.
  """
  import Bitwise

  @system [
    {"\\Seen", 1},
    {"\\Answered", 2},
    {"\\Flagged", 4},
    {"\\Deleted", 8},
    {"\\Draft", 16}
  ]
  @by_name Map.new(@system, fn {name, bit} -> {String.downcase(name), bit} end)

  @typedoc """
  System flags as a bit mask (`messages.flags`): `\\Seen` 1, `\\Answered` 2,
  `\\Flagged` 4, `\\Deleted` 8, `\\Draft` 16.
  """
  @type mask :: non_neg_integer

  @typedoc "Keywords (flags without a backslash, e.g. `$Forwarded`), sorted and unique."
  @type keywords :: [String.t()]

  @doc "Bit of `\\Seen`."
  @spec seen() :: mask
  def seen, do: 1

  @doc "Bit of `\\Deleted`, e.g. for SQL that selects messages to expunge."
  @spec deleted() :: mask
  def deleted, do: 8

  @doc ~S"""
  Flag list -> `{mask, keywords}`. System flags match case-insensitively; unknown
  backslash flags (`\Recent` etc.) are ignored.

      iex> Mailstore.Core.Flags.parse(["\\seen", "work", "\\Recent", "$Label", "work"])
      {1, ["$Label", "work"]}
  """
  @spec parse([String.t()]) :: {mask, keywords}
  def parse(flags) when is_list(flags) do
    {mask, kws} = Enum.reduce(flags, {0, []}, &add_flag/2)
    {mask, kws |> Enum.uniq() |> Enum.sort()}
  end

  defp add_flag(flag, {mask, kws}) do
    case Map.fetch(@by_name, String.downcase(flag)) do
      {:ok, bit} -> {mask ||| bit, kws}
      :error -> if String.starts_with?(flag, "\\"), do: {mask, kws}, else: {mask, [flag | kws]}
    end
  end

  @doc ~S"""
  Flag names of a mask, followed by the keywords, as IMAP FLAGS shows them.

      iex> Mailstore.Core.Flags.to_list(9, ["work"])
      ["\\Seen", "\\Deleted", "work"]
  """
  @spec to_list(mask, keywords) :: [String.t()]
  def to_list(mask, keywords \\ []) do
    for({name, bit} <- @system, (mask &&& bit) != 0, do: name) ++ keywords
  end

  @doc "Is `\\Seen` set in the mask?"
  @spec seen?(mask) :: boolean
  def seen?(mask), do: (mask &&& 1) != 0
end
