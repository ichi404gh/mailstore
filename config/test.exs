import Config

config :mailstore, Mailstore.Repo,
  url:
    System.get_env("TEST_DATABASE_URL", "ecto://postgres:postgres@localhost:55432/mailstore_test"),
  pool_size: 20

# Directory: mailstore_test; mail: mailstore_test_shard1 (created by `mix test`).
config :mailstore, :bootstrap_shards, [
  %{
    name: "shard1",
    url:
      System.get_env(
        "TEST_SHARD1_URL",
        "ecto://postgres:postgres@localhost:55432/mailstore_test_shard1"
      ),
    create: true,
    pool_size: 20
  }
]

config :logger, level: :warning

# Random free port; tests read it with Mailstore.Imap.port/0.
config :mailstore, :imap,
  enabled: true,
  port: 0,
  proxy_port: 0,
  num_acceptors: 4,
  drain_spread: 0,
  drain_timeout: 1_000,
  login_failure_delay: 0

config :mailstore, :pbkdf2_iterations, 1_000

# Tests run retention themselves (Mailbox.apply_retention/1) with their own dates.
config :mailstore, :retention, schedule: false

# Cold tier in a local directory; tests run Mailbox.Cold.run/1 themselves. Small packs,
# so a test week is split into several.
config :mailstore, :cold_store,
  adapter: Mailstore.ColdStore.Local,
  root: Path.join(System.tmp_dir!(), "mailstore-cold-test"),
  pack_bytes: 64 * 1024

# Forwards go to the test process (test/support/outbound_test_adapter.ex).
config :mailstore, :outbound,
  enabled: true,
  adapter: Mailstore.Outbound.TestAdapter,
  relay: "test-relay",
  topic: "mailstore.outbound"

# Ingest stores through a wrapper that tests can make fail (Mailstore.Ingest.TestDelivery).
config :mailstore, :ingest_delivery, Mailstore.Ingest.TestDelivery
