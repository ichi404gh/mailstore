defmodule Mailstore.Core.MessageClass do
  @moduledoc """
  What kind of mail this is. Set by the upstream classifier before delivery; decides
  routing (warmup never goes to the master inbox), retention and full-text indexing.
  """
  @classes [other: 0, warmup: 1, reply: 2, bounce: 3, sent: 4, spam_test: 5]
  @by_int Map.new(@classes, fn {k, v} -> {v, k} end)

  @type t :: :other | :warmup | :reply | :bounce | :sent | :spam_test

  @typedoc "A class as stored in the database (`messages.class`, smallint)."
  @type code :: non_neg_integer

  @doc "Every class, in code order."
  @spec all() :: [t, ...]
  def all, do: Keyword.keys(@classes)

  @doc "Database code of a class. Raises `KeyError` for an unknown one."
  @spec to_int(t) :: code
  def to_int(class), do: Keyword.fetch!(@classes, class)

  @doc "Class of a database code. Raises `KeyError` for an unknown one."
  @spec from_int(code) :: t
  def from_int(int), do: Map.fetch!(@by_int, int)
end
