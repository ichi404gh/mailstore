defmodule Mailstore.SecretsTest do
  @moduledoc "Passwords stay out of logs and crash reports."
  use Mailstore.DataCase, async: false

  import ExUnit.CaptureLog
  alias Mailstore.Imap.{Connection, Session}
  alias Mailstore.Shards

  test "a connection's crash report shows neither its buffer nor the last data" do
    login = "a1 LOGIN bob@acme.test s3cret-pass\r\n"

    status = %{
      state: %{buffer: login, session: Session.new(client: {10, 0, 0, 1}), framing: :x},
      message: {:tcp, :socket, login},
      reason: :boom,
      log: []
    }

    shown = inspect(Connection.format_status(status))
    refute shown =~ "s3cret"
    assert shown =~ "{:bytes, #{byte_size(login)}}"
    assert shown =~ "not_authenticated"
  end

  test "a shard repo that cannot start is logged with the password masked" do
    url = "ecto://app:s3cret@/mail"

    Mailstore.Repo.query!(
      "INSERT INTO shards (id, name, url, pool_size, inserted_at, updated_at)
       VALUES (999, 'broken', $1, 1, now(), now())",
      [url]
    )

    on_exit(fn ->
      Mailstore.Repo.query!("DELETE FROM shards WHERE id = 999")
      :ok = Shards.Registry.reload()
    end)

    log = capture_log(fn -> assert :ok = Shards.Registry.reload() end)
    assert log =~ "repo of shard 999 not started (Ecto.InvalidURLError)"
    refute log =~ "s3cret"
    assert Shards.Registry.repo(999) == nil
    # The registry is still up, the other shards too.
    assert Shards.all() != []

    status = :sys.get_status(Shards.Registry)
    refute inspect(status) =~ "s3cret"
  end
end
