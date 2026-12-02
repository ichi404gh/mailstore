defmodule Mailstore.Imap.QuotaTest do
  @moduledoc """
  Quotas (`accounts.quota_bytes`, bytes only): APPEND and COPY stop at the quota,
  delivery never does. Folder limits per account. `folders.bytes` follows every write.
  """
  use Mailstore.DataCase, async: false
  alias Mailstore.{Delivery, Mailbox}
  alias Mailstore.Directory.Cache
  alias Mailstore.Imap.Session

  setup do
    %{account: account_fixture("bob@acme.test", password: "secret")}
  end

  defp cmd(s, line) do
    {out, s} = Session.handle_command(line, s)
    {IO.iodata_to_binary(out), s}
  end

  defp login do
    {"a0 OK" <> _, s} = cmd(Session.new(), "a0 LOGIN bob@acme.test secret\r\n")
    s
  end

  defp append(s, tag, folder, body) do
    raw = "Subject: q\r\n\r\n" <> body
    cmd(s, "#{tag} APPEND #{folder} {#{byte_size(raw)}+}\r\n#{raw}\r\n")
  end

  defp set_quota(account, bytes) do
    Mailstore.Repo.query!(
      "UPDATE accounts SET quota_bytes = $1, updated_at = now() WHERE id = $2",
      [bytes, account.id]
    )

    :ok = Cache.refresh()
  end

  # Folder bytes as stored, and as the messages add up.
  defp bytes(account) do
    %{rows: rows} =
      shard_repo(account).query!(
        """
        SELECT f.name, f.bytes, COALESCE((SELECT sum(size) FROM messages m WHERE m.folder_id = f.id), 0)
        FROM folders f WHERE f.account_id = $1 ORDER BY f.name
        """,
        [account.id]
      )

    for [name, stored, counted] <- rows, do: {name, stored, counted}
  end

  defp usage(account), do: Enum.sum_by(bytes(account), &elem(&1, 1))

  # Runs a command that must succeed (untagged lines may come first).
  defp ok!(s, tag, line) do
    {out, s} = cmd(s, "#{tag} #{line}\r\n")
    assert out =~ "#{tag} OK"
    s
  end

  test "folders.bytes follows APPEND, delivery, COPY, MOVE and EXPUNGE", %{account: a} do
    s = login()
    {"b OK" <> _, s} = append(s, "b", "INBOX", String.duplicate("x", 1000))
    {:ok, _} = Delivery.deliver(raw_message(subject: "d"), "bob@acme.test")

    s
    |> ok!("c", "SELECT INBOX")
    |> ok!("d", "COPY 1:2 Junk")
    |> ok!("e", "MOVE 1 Trash")
    |> ok!("f", "SELECT Junk")
    |> ok!("g", "STORE 2 +FLAGS (\\Deleted)")
    |> ok!("h", "EXPUNGE")

    rows = bytes(a)
    for {name, stored, counted} <- rows, do: assert({name, stored} == {name, counted})
    assert Enum.count(rows, fn {_, stored, _} -> stored > 0 end) == 3
  end

  test "APPEND and COPY stop at the quota; MOVE and delivery do not", %{account: a} do
    s = login()
    {"b OK" <> _, s} = append(s, "b", "INBOX", String.duplicate("x", 1000))
    used = usage(a)
    set_quota(a, used + 1500)

    # Fits: usage + ~1 000 < quota. Then the next one does not.
    {"c OK" <> _, s} = append(s, "c", "INBOX", String.duplicate("y", 1000))
    {out, s} = append(s, "d", "Drafts", String.duplicate("z", 1000))
    assert out == "d NO [OVERQUOTA] Quota exceeded\r\n"

    {_, s} = cmd(s, "e SELECT INBOX\r\n")
    {out, s} = cmd(s, "f COPY 1:2 Junk\r\n")
    assert out == "f NO [OVERQUOTA] Quota exceeded\r\n"
    assert {:ok, %{messages_count: 0}} = Mailbox.status(a.id, "Junk")

    {out, _} = cmd(s, "g MOVE 1 Junk\r\n")
    assert out =~ "g OK MOVE completed"

    # Delivery stores over the quota.
    {:ok, [{:stored, _, _, _}]} = Delivery.deliver(raw_message(subject: "late"), "bob@acme.test")
    assert usage(a) > used + 1500

    # Without a quota (NULL) there is no limit.
    set_quota(a, nil)
    {"h OK" <> _, _} = append(login(), "h", "Drafts", String.duplicate("z", 1000))
  end

  test "folder count and depth are limited", %{account: a} do
    Application.put_env(:mailstore, :folder_limits,
      max_folders: map_size(folders(a)) + 3,
      max_depth: 3
    )

    on_exit(fn -> Application.delete_env(:mailstore, :folder_limits) end)
    s = login()

    {"a OK" <> _, s} = cmd(s, "a CREATE x/y/z\r\n")
    {out, s} = cmd(s, "b CREATE p/q/r/s\r\n")
    assert out == "b NO [LIMIT] Folder nested too deep\r\n"
    # x/y/z created x and x/y too: one more is over the count.
    {out, s} = cmd(s, "c CREATE w\r\n")
    assert out == "c NO [LIMIT] Too many folders\r\n"
    # Renaming x/y under another level makes x/y/z four deep.
    {out, _} = cmd(s, "d RENAME x/y x/n/y\r\n")
    assert out =~ ~r/^d NO \[LIMIT\]/
  end

  defp folders(a), do: Map.new(Mailbox.list_folders(a.tenant_id, a.id), &{&1.name, &1})
end
