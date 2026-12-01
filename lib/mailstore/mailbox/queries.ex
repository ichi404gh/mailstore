defmodule Mailstore.Mailbox.Queries do
  @moduledoc """
  Composable read queries over mailbox schemas. They only build `Ecto.Query` values;
  `Mailstore.Mailbox` runs them against the tenant's shard. Writes are plain SQL in
  `Mailstore.Mailbox.Commands`.
  """
  import Ecto.Query
  alias Mailstore.Mailbox.Schemas.{Folder, Message, MessageBody, Vanished}

  @doc "The folders of an account, by id."
  @spec folders_of_account(integer) :: Ecto.Query.t()
  def folders_of_account(account_id) do
    from f in Folder, where: f.account_id == ^account_id, order_by: f.id
  end

  @doc "The messages of a folder: the base of the message queries."
  @spec messages_in(integer) :: Ecto.Query.t()
  def messages_in(folder_id), do: from(m in Message, where: m.folder_id == ^folder_id)

  @doc "UIDs of a folder, ascending."
  @spec uids(integer) :: Ecto.Query.t()
  def uids(folder_id) do
    from m in messages_in(folder_id), order_by: m.uid, select: m.uid
  end

  @doc "UIDs without \\Seen, ascending."
  @spec unseen_uids(integer) :: Ecto.Query.t()
  def unseen_uids(folder_id) do
    from m in uids(folder_id), where: fragment("(? & 1) = 0", m.flags)
  end

  @doc "The lowest UID without \\Seen (one row or none)."
  @spec first_unseen_uid(integer) :: Ecto.Query.t()
  def first_unseen_uid(folder_id), do: from(m in unseen_uids(folder_id), limit: 1)

  @doc """
  Runs of consecutive UIDs as `{first, last}` (gaps-and-islands): `uid - row_number()`
  is constant within a run. A session's UID map is built from this, so SELECT moves one
  row per run instead of one row per message.
  """
  @spec uid_ranges(integer) :: Ecto.Query.t()
  def uid_ranges(folder_id), do: ranges_of(messages_in(folder_id))

  @doc "Keywords used in a folder (for the FLAGS response)."
  @spec folder_keywords(integer) :: Ecto.Query.t()
  def folder_keywords(folder_id) do
    from m in messages_in(folder_id), distinct: true, select: fragment("unnest(?)", m.keywords)
  end

  @doc "Runs of unseen UIDs, from the partial index `messages_folder_unseen`."
  @spec unseen_uid_ranges(integer) :: Ecto.Query.t()
  def unseen_uid_ranges(folder_id) do
    ranges_of(from(m in messages_in(folder_id), where: fragment("(? & 1) = 0", m.flags)))
  end

  defp ranges_of(messages) do
    islands =
      from m in messages,
        select: %{uid: m.uid, run: fragment("? - row_number() OVER (ORDER BY ?)", m.uid, m.uid)}

    from i in subquery(islands),
      group_by: i.run,
      order_by: min(i.uid),
      select: {min(i.uid), max(i.uid)}
  end

  @doc "What flag/size/date searches need: no envelope, no body. `:all` or a UID list."
  @spec flag_rows(integer, [pos_integer] | :all) :: Ecto.Query.t()
  def flag_rows(folder_id, uids) do
    query =
      from m in messages_in(folder_id),
        order_by: m.uid,
        select: %{
          uid: m.uid,
          flags: m.flags,
          keywords: m.keywords,
          size: m.size,
          internal_date: m.internal_date
        }

    if uids == :all, do: query, else: from(m in query, where: m.uid in ^uids)
  end

  @doc "FETCH metadata; the MIME tree only when asked, it is the widest column."
  @spec meta(integer, [pos_integer], boolean) :: Ecto.Query.t()
  def meta(folder_id, uids, structure? \\ false)

  def meta(folder_id, uids, true),
    do: from(m in meta(folder_id, uids, false), select_merge: %{bodystructure: m.bodystructure})

  def meta(folder_id, uids, false) do
    from m in messages_in(folder_id),
      where: m.uid in ^uids,
      order_by: m.uid,
      select: %{
        uid: m.uid,
        modseq: m.modseq,
        flags: m.flags,
        keywords: m.keywords,
        size: m.size,
        internal_date: m.internal_date,
        envelope: m.envelope
      }
  end

  @doc "Bodies in Postgres of `uids`: `{uid, codec, data}`."
  @spec bodies(integer, [pos_integer]) :: Ecto.Query.t()
  def bodies(folder_id, uids) do
    from b in MessageBody,
      where: b.folder_id == ^folder_id and b.uid in ^uids,
      select: {b.uid, b.codec, b.data}
  end

  @doc "The body in Postgres of one message: `{codec, data}`."
  @spec body(integer, pos_integer) :: Ecto.Query.t()
  def body(folder_id, uid) do
    from b in MessageBody,
      where: b.folder_id == ^folder_id and b.uid == ^uid,
      select: {b.codec, b.data}
  end

  @doc "Messages whose MODSEQ is above `modseq` (CONDSTORE), with the raw flag mask."
  @spec changed_since(integer, non_neg_integer) :: Ecto.Query.t()
  def changed_since(folder_id, modseq) do
    from m in messages_in(folder_id),
      where: m.modseq > ^modseq,
      order_by: m.uid,
      select: %{uid: m.uid, modseq: m.modseq, flags: m.flags, keywords: m.keywords}
  end

  @doc "UIDs expunged at a MODSEQ above `modseq` (QRESYNC), ascending."
  @spec vanished_since(integer, non_neg_integer) :: Ecto.Query.t()
  def vanished_since(folder_id, modseq) do
    from v in Vanished,
      where: v.folder_id == ^folder_id and v.modseq > ^modseq,
      order_by: v.uid,
      select: v.uid
  end

  @doc """
  `{folder_id, uid}` of a tenant's messages with this Message-ID: the hash finds them
  by index, the text rules out collisions.
  """
  @spec by_message_id(integer, integer, String.t()) :: Ecto.Query.t()
  def by_message_id(tenant_id, message_id_h, message_id) do
    from m in Message,
      where:
        m.tenant_id == ^tenant_id and m.message_id_h == ^message_id_h and
          m.message_id == ^message_id,
      select: {m.folder_id, m.uid}
  end
end
