defmodule Mailstore.Imap.SequenceSet do
  @moduledoc """
  IMAP sequence sets (`1:3,5,7:*`), for both message sequence numbers and UIDs.
  `*` is the largest number in use. `n:*` with n beyond the largest still matches the
  largest message (RFC 3501), which pollers that ask for `UIDNEXT:*` rely on.
  """
  alias Mailstore.Core.UidMap

  @typedoc "`a:b` as written (either end may be the larger); `n` alone is `{n, n}`."
  @type range :: {pos_integer | :star, pos_integer | :star}

  @doc "Ranges of a sequence set, in the order written."
  @spec parse(binary) :: {:ok, [range]} | :error
  def parse(bin) do
    bin
    |> String.split(",")
    |> Enum.reduce_while({:ok, []}, fn part, {:ok, acc} ->
      case range(part) do
        {:ok, r} -> {:cont, {:ok, [r | acc]}}
        :error -> {:halt, :error}
      end
    end)
    |> case do
      {:ok, ranges} -> {:ok, Enum.reverse(ranges)}
      :error -> :error
    end
  end

  defp range(part) do
    case String.split(part, ":") do
      [a] -> with {:ok, a} <- number(a), do: {:ok, {a, a}}
      [a, b] -> with {:ok, a} <- number(a), {:ok, b} <- number(b), do: {:ok, {a, b}}
      _ -> :error
    end
  end

  defp number("*"), do: {:ok, :star}

  defp number(s) do
    case Integer.parse(s) do
      {n, ""} when n > 0 -> {:ok, n}
      _ -> :error
    end
  end

  @typedoc "The set resolved against the largest number: sorted, disjoint, ascending."
  @type intervals :: [{non_neg_integer, non_neg_integer}]

  @doc """
  The set as sorted, disjoint `{lo, hi}` intervals, given the largest number in use.
  Overlapping and adjacent ranges are merged first, so `1:*,1:*,...` costs no more
  than `1:*` when the numbers are expanded.
  """
  @spec intervals([range], max :: non_neg_integer) :: intervals
  def intervals(ranges, max) do
    ranges
    |> Enum.map(fn {a, b} ->
      {a, b} = {resolve(a, max), resolve(b, max)}
      {min(a, b), max(a, b)}
    end)
    |> Enum.sort()
    |> Enum.reduce([], fn
      {lo, hi}, [{plo, phi} | rest] when lo <= phi + 1 -> [{plo, max(hi, phi)} | rest]
      interval, acc -> [interval | acc]
    end)
    |> Enum.reverse()
  end

  @doc "Is `n` in the set, given the largest number in use?"
  @spec member?([range], non_neg_integer, max :: non_neg_integer) :: boolean
  def member?(ranges, n, max),
    do: ranges |> intervals(max) |> List.to_tuple() |> member_of_tuple?(n)

  @doc """
  Is `n` in `intervals/2` turned into a tuple (`List.to_tuple/1`)? A binary search, for
  testing many numbers against one set at any number of ranges.
  """
  @spec member_of_tuple?(tuple, non_neg_integer) :: boolean
  def member_of_tuple?(intervals, n), do: search(intervals, n, 0, tuple_size(intervals) - 1)

  defp search(_t, _n, lo, hi) when lo > hi, do: false

  defp search(t, n, lo, hi) do
    mid = div(lo + hi, 2)

    case elem(t, mid) do
      {a, _} when n < a -> search(t, n, lo, mid - 1)
      {_, b} when n > b -> search(t, n, mid + 1, hi)
      _ -> true
    end
  end

  @doc "UIDs of the map that the UID set selects, ascending. Cost follows the result size."
  @spec uids([range], UidMap.t()) :: [pos_integer]
  def uids(ranges, map) do
    ranges
    |> intervals(UidMap.max_uid(map))
    |> Enum.flat_map(fn {lo, hi} -> UidMap.uids_between(map, lo, hi) end)
  end

  @doc "Sequence numbers (1..size) the set selects, ascending."
  @spec seqs([range], size :: non_neg_integer) :: [pos_integer]
  def seqs(_ranges, 0), do: []

  def seqs(ranges, size) do
    ranges
    |> intervals(size)
    |> Enum.flat_map(fn {lo, hi} ->
      {lo, hi} = {max(lo, 1), min(hi, size)}
      if lo <= hi, do: Enum.to_list(lo..hi), else: []
    end)
  end

  @doc "Compact form of a sorted list of numbers, e.g. [1,2,3,5] -> \"1:3,5\"."
  @spec format([pos_integer]) :: String.t()
  def format(numbers) do
    numbers
    |> Enum.chunk_while(
      nil,
      fn
        n, nil -> {:cont, {n, n}}
        n, {a, b} when n == b + 1 -> {:cont, {a, n}}
        n, acc -> {:cont, acc, {n, n}}
      end,
      fn
        nil -> {:cont, nil}
        acc -> {:cont, acc, nil}
      end
    )
    |> Enum.map_join(",", fn
      {a, a} -> Integer.to_string(a)
      {a, b} -> "#{a}:#{b}"
    end)
  end

  defp resolve(:star, max), do: max
  defp resolve(n, _max), do: n
end
