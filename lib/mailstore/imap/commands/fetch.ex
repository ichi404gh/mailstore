defmodule Mailstore.Imap.Commands.Fetch do
  @moduledoc """
  FETCH and UID FETCH: message data for a message set.

  Data items are parsed and rendered by `Mailstore.Imap.Fetch`. This module decides
  what to read: metadata rows always, the MIME tree only for BODY/BODYSTRUCTURE and
  part sections, raw bodies only for body sections (or for old rows stored without a
  MIME tree). A non-PEEK body section sets `\\Seen`, and the new flags are reported in
  the same response.

  Messages are read and answered in batches (`Mailstore.Imap.Batching`): with a
  connection behind the session, each batch is sent before the next is read.
  """
  @behaviour Mailstore.Imap.Command

  alias Mailstore.Core.UidMap
  alias Mailstore.Imap.{Args, Batching, Command, Session}
  alias Mailstore.Imap.Fetch, as: Items
  alias Mailstore.Imap.Session.View
  alias Mailstore.Mailbox

  @impl true
  def handle(cmd, [set | items], s) do
    uid? = cmd == "UID FETCH"

    with {:ok, uids} <- Args.uids(set, s.map, uid?),
         {:ok, items} <- Items.parse(items) do
      # UID FETCH always returns the UID (RFC 3501 6.4.8).
      items = if uid? and :uid not in items, do: [:uid | items], else: items
      {out, s} = fetch(s, uids, items)
      Command.ok(s, "FETCH completed", out)
    else
      {:error, reason} -> Command.bad(s, reason)
      :error -> Command.bad(s, "Invalid sequence set")
    end
  end

  def handle(cmd, _args, s), do: Command.bad(s, "Invalid arguments for #{cmd}")

  # Batch by batch (Mailstore.Imap.Batching); each batch's responses go out before the
  # next is read.
  defp fetch(s, uids, items) do
    uids
    |> Batching.chunks()
    |> Enum.reduce({[], s}, fn chunk, {acc, s} -> fetch_batch(s, chunk, items, acc) end)
  end

  defp fetch_batch(s, uids, items, acc) do
    %{account: account, folder: folder} = s
    structure? = Items.needs_structure?(items)
    msgs = Mailbox.fetch_meta(account.tenant_id, folder.id, uids, structure?)
    {msgs, seen_now, s} = mark_seen(s, msgs, items)
    {announce, msgs, s} = View.present_flags(s, msgs)
    acc = Session.emit(s, acc, announce)
    needs_raw? = raw_needed?(items, structure?)

    acc =
      msgs
      |> Batching.body_groups(needs_raw?)
      |> Enum.reduce(acc, fn group, acc ->
        raw_uids = for m <- group, needs_raw?.(m), do: m.uid
        raws = Mailbox.fetch_raw_many(account.tenant_id, folder.id, raw_uids)
        Session.emit(s, acc, render(s, group, items, seen_now, raws))
      end)

    {acc, s}
  end

  defp render(s, msgs, items, seen_now, raws) do
    for m <- msgs, seq = UidMap.seq(s.map, m.uid), seq != nil do
      items =
        if MapSet.member?(seen_now, m.uid) and :flags not in items,
          do: items ++ [:flags],
          else: items

      Items.render(seq, items, m, raws[m.uid])
    end
  end

  # A non-PEEK body fetch in a read-write folder sets \Seen. Returns the rows with
  # their new flags and the UIDs that changed (their FLAGS go into the response).
  @spec mark_seen(Session.t(), [map], [Items.item()]) ::
          {[map], MapSet.t(pos_integer), Session.t()}
  defp mark_seen(s, msgs, items) do
    to_mark =
      if Items.sets_seen?(items) and not s.folder.read_only,
        do: for(m <- msgs, "\\Seen" not in m.flags, do: m.uid),
        else: []

    if to_mark == [] do
      {msgs, MapSet.new(), s}
    else
      {:ok, changes} = Mailbox.store_flags(s.account.id, s.folder.name, to_mark, :add, ["\\Seen"])
      new_flags = Map.new(changes, &{&1.uid, &1.flags})
      msgs = Enum.map(msgs, fn m -> %{m | flags: Map.get(new_flags, m.uid, m.flags)} end)
      {msgs, MapSet.new(Map.keys(new_flags)), View.record_own(s, changes)}
    end
  end

  # Bodies for sections; rows stored before MIME parsing get their tree from the body.
  defp raw_needed?(items, structure?) do
    cond do
      Items.needs_body?(items) -> fn _m -> true end
      structure? -> fn m -> m.bodystructure == nil end
      true -> fn _m -> false end
    end
  end
end
