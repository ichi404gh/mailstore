defmodule Mailstore.Imap.Commands.Search do
  @moduledoc """
  SEARCH and UID SEARCH.

  Criteria are parsed and matched by `Mailstore.Imap.Search`; this module plans what
  to read, cheapest data first (`Mailstore.Imap.Search.needs/1`):

    * `:ids` - UID / sequence sets only: answered from the session's view, no database;
    * `:flags` - pure UNSEEN from the actor's memory; otherwise narrow flag rows;
    * `:full` - envelopes, plus bodies for TEXT, BODY and non-envelope HEADER.
  """
  @behaviour Mailstore.Imap.Command

  alias Mailstore.Core.UidMap
  alias Mailstore.Imap.{Batching, Command, Response}
  alias Mailstore.Imap.Search, as: Criteria
  alias Mailstore.Imap.Session.Updates
  alias Mailstore.Mailbox

  @impl true
  def handle(cmd, args, s) do
    uid? = cmd == "UID SEARCH"

    case Criteria.parse(args) do
      {:ok, tree} ->
        # Apply queued pushes first: mail that just arrived is in the result and its
        # EXISTS goes out before the SEARCH response (no EXPUNGE during plain SEARCH).
        {pre, s} = Updates.flush(s, if(uid?, do: :all, else: :no_expunge))
        hits = search(s, tree)

        Command.ok(s, "SEARCH completed", [
          pre,
          Response.search(Enum.map(hits, &if(uid?, do: &1.uid, else: &1.seq)))
        ])

      {:error, :badcharset} ->
        Command.no(s, "[BADCHARSET (UTF-8 US-ASCII)] Unsupported charset")

      {:error, reason} ->
        Command.bad(s, reason)
    end
  end

  defp search(s, tree) do
    ctx = %{max_seq: UidMap.size(s.map), max_uid: UidMap.max_uid(s.map), recent: s.recent}
    candidates = Criteria.candidates(tree, s.map)

    case Criteria.needs(tree) do
      :ids -> by_ids(s, tree, candidates, ctx)
      :flags -> by_flags(s, tree, candidates, ctx)
      :full -> by_content(s, tree, candidates, ctx)
    end
  end

  defp by_ids(s, tree, candidates, ctx) do
    msgs = for uid <- all_or(candidates, s.map), do: %{uid: uid, seq: UidMap.seq(s.map, uid)}
    Criteria.run(tree, msgs, ctx)
  end

  defp by_flags(s, tree, candidates, ctx) do
    if Criteria.only_unseen?(tree) do
      for uid <- unseen_uids(s),
          seq = UidMap.seq(s.map, uid),
          seq != nil,
          do: %{uid: uid, seq: seq}
    else
      # Flag rows are narrow: bigger batches than for envelopes and bodies.
      candidates
      |> all_or(s.map)
      |> Enum.chunk_every(5_000)
      |> Enum.flat_map(fn uids ->
        rows = Mailbox.fetch_flag_rows(s.account.tenant_id, s.folder.id, uids)
        tree |> Criteria.run(with_seq(rows, s.map, %{}), ctx) |> Enum.map(&hit/1)
      end)
    end
  end

  # Batch by batch (Mailstore.Imap.Batching); only the numbers of matches are kept.
  defp by_content(s, tree, candidates, ctx) do
    %{account: %{tenant_id: tenant_id}, folder: %{id: folder_id}} = s
    body? = Criteria.needs_body?(tree)

    candidates
    |> all_or(s.map)
    |> Batching.chunks()
    |> Enum.flat_map(fn uids ->
      tenant_id
      |> Mailbox.fetch_meta(folder_id, uids)
      |> Batching.body_groups(fn _row -> body? end)
      |> Enum.flat_map(&match_group(s, tree, ctx, &1, body?))
    end)
  end

  defp match_group(s, tree, ctx, rows, body?) do
    raws =
      if body?,
        do: Mailbox.fetch_raw_many(s.account.tenant_id, s.folder.id, Enum.map(rows, & &1.uid)),
        else: %{}

    tree |> Criteria.run(with_seq(rows, s.map, raws), ctx) |> Enum.map(&hit/1)
  end

  defp hit(m), do: %{uid: m.uid, seq: m.seq}

  defp all_or(:all, map), do: UidMap.to_list(map)
  defp all_or(uids, _map), do: uids

  # From the actor's memory; the database only if the actor is unavailable.
  defp unseen_uids(%{account: account, folder: folder}) do
    case Mailbox.unseen(account.id, folder.name) do
      {:ok, unseen} -> UidMap.to_list(unseen)
      {:error, _} -> Mailbox.unseen_uids(account.tenant_id, folder.id)
    end
  end

  # Keep only messages this session knows about, with their sequence numbers.
  defp with_seq(rows, map, raws) do
    for m <- rows, seq = UidMap.seq(map, m.uid), seq != nil do
      Map.merge(m, %{seq: seq, raw: raws[m.uid]})
    end
  end
end
