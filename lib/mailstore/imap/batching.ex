defmodule Mailstore.Imap.Batching do
  @moduledoc """
  How FETCH, SEARCH and COPY split work over many messages, so one command over a big
  folder holds a bounded amount in memory: metadata rows `#{200}` at a time, and of
  those, bodies in groups of at most 16 MiB (a single larger message is a group of
  its own).

  Without it `FETCH 1:* BODY.PEEK[]` or `SEARCH TEXT x` read every body of the folder
  into memory before answering, and an ordinary backup client could take a node down.
  """

  @meta_batch 200
  @body_budget 16 * 1024 * 1024

  @doc "UIDs in chunks for metadata reads."
  @spec chunks([pos_integer]) :: [[pos_integer]]
  def chunks(uids), do: Enum.chunk_every(uids, @meta_batch)

  @doc """
  Splits rows (in order) into groups whose bodies to read stay under the budget.
  `needs_body?` says which rows need theirs; their `:size` counts.
  """
  @spec body_groups([row], (row -> boolean)) :: [[row]]
        when row: %{required(:size) => non_neg_integer, optional(atom) => term}
  def body_groups(rows, needs_body?) do
    rows
    |> Enum.chunk_while(
      {[], 0},
      fn row, {group, bytes} ->
        size = if needs_body?.(row), do: row.size, else: 0

        if group != [] and bytes + size > @body_budget,
          do: {:cont, Enum.reverse(group), {[row], size}},
          else: {:cont, {[row | group], bytes + size}}
      end,
      fn
        {[], _} -> {:cont, {[], 0}}
        {group, _} -> {:cont, Enum.reverse(group), {[], 0}}
      end
    )
  end
end
