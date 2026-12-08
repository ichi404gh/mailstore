import Config

config :mailstore, ecto_repos: [Mailstore.Repo]

config :mailstore, Mailstore.Repo,
  migration_timestamps: [type: :utc_datetime_usec],
  # Postgrex sets its socket `buffer` (user-space read buffer) to max(recbuf, sndbuf):
  # ~400 KB with OS defaults, allocated for every reply however small. Our replies are
  # a few KB. Capped also because the inet driver caches freed read buffers per
  # scheduler and hands any big-enough one to the next socket that asks.
  socket_options: [buffer: 65_536],
  # A failover: the old primary is a replica now (see Mailstore.Shards.repo_config/1).
  disconnect_on_error_codes: [:read_only_sql_transaction]

# How long an account actor lives without subscribers. Longer than the sequencers' poll
# interval, so polling does not restart the actor every time.
config :mailstore, :account_idle_timeout, :timer.minutes(10)

# IMAP listener. TLS is terminated in front (HAProxy), so this is plain TCP.
config :mailstore, :imap,
  enabled: true,
  # Both listeners bind this address only (MAILSTORE_IMAP_IP): a node is reachable from
  # the network only on the address it is given.
  ip: "127.0.0.1",
  # direct connections, LOGIN in clear text (nil turns it off, as in prod)
  port: 1143,
  # HAProxy (TLS on 993) connects here with a PROXY protocol header
  proxy_port: 1144,
  # Who may send that header (MAILSTORE_IMAP_TRUSTED_PROXIES): addresses or CIDR ranges.
  # Anyone else could pick the client address that LOGIN limits count.
  trusted_proxies: ["127.0.0.1", "::1"],
  num_acceptors: 16,
  hibernate_after: 15_000,
  # Connections per listener; past it ranch stops accepting until some close. The VM's
  # port limit (+Q, 65 536 by default) must leave room for Postgres and Kafka sockets.
  max_connections: 50_000,
  # A client has this long from connecting to LOGIN, however much it sends.
  login_timeout: 60_000,
  # The largest literal after LOGIN, i.e. the largest message APPEND accepts.
  max_literal: 64 * 1024 * 1024,
  # A failed LOGIN waits this long times the failures so far on the connection.
  login_failure_delay: 1_000,
  # On shutdown (SIGTERM): BYE to all connections spread over drain_spread ms, then wait
  # for them up to drain_timeout ms from the start. The stop timeout of the process
  # manager (systemd, Docker, Kubernetes) must be longer. See Mailstore.Imap.drain/1.
  drain_spread: 10_000,
  drain_timeout: 20_000

# Directory in ETS: poll for changed rows, periodic full reload (drops hard deletes),
# how long a successful LOGIN is remembered.
config :mailstore, :directory_cache,
  poll_ms: 1_000,
  full_reload_ms: :timer.minutes(10),
  auth_ttl_ms: :timer.hours(1)

# Retention (Mailstore.Mailbox.Retention): how long mail is kept per policy, and when
# its bodies may go to the cold tier; message classes map to policies. A week is dropped
# once it ended more than keep_days ago. Never reuse a policy id for another policy.
# MAILSTORE_RETENTION (JSON, see config/runtime.exs) overrides this at runtime.
config :mailstore, :retention,
  policies: [
    standard: [id: 0, keep_days: 365, cold_after_days: 30],
    # Incoming warmup is not read after a couple of days.
    short: [id: 1, keep_days: 30]
  ],
  classes: [warmup: :short],
  default: :standard,
  # Run expiry and the cold tier from Mailbox.PartitionMaintainer (every 12 h).
  schedule: true

# Cold tier store (Mailstore.ColdStore). Not set: bodies stay in Postgres until they
# expire. S3 API (MinIO, AWS S3, SeaweedFS...) or a local directory; pack_bytes splits
# a tenant's week into objects of at most that size. Environment variables in
# config/runtime.exs.
#
#   config :mailstore, :cold_store,
#     adapter: Mailstore.ColdStore.S3,
#     endpoint: "http://localhost:8333", bucket: "mailstore-cold", region: "us-east-1",
#     access_key_id: "...", secret_access_key: "...", prefix: "cold",
#     pack_bytes: 64 * 1024 * 1024
#
#   config :mailstore, :cold_store, adapter: Mailstore.ColdStore.Local, root: "/var/lib/mailstore/cold"

# Inbound queue: Kafka topics filled by the SMTP layer (see Mailstore.Ingest). Off by
# default; MAILSTORE_KAFKA_HOSTS turns it on (config/runtime.exs).
config :mailstore, :ingest,
  enabled: false,
  hosts: [localhost: 9092],
  # E.g. a normal and a priority lane: both are consumed by one pipeline.
  topics: ["mailstore.inbound", "mailstore.inbound.priority"],
  group_id: "mailstore-ingest",
  # Where a new consumer group starts. Replays are harmless (idempotent writes).
  offset_reset_policy: :latest,
  offset_commit_interval_seconds: 5,
  # Records that cannot be stored go there; required in prod (config/runtime.exs).
  dead_letter_topic: nil,
  # Bigger messages go to the dead-letter topic instead of being parsed.
  max_message_bytes: 50 * 1024 * 1024,
  # One batch = one transaction per shard. At 1 000 records/s a 200 ms window gives
  # batches of ~100 and a lag of ~0.3 s (bench/README.md, "Очередь входящих").
  # A batch also ends once its records reach batch_bytes.
  batch_size: 200,
  batch_bytes: 64 * 1024 * 1024,
  batch_timeout: 200,
  batchers: 2

# Outbound: forwards to external targets (see Mailstore.Outbound). Off by default.
# Adapter Mailstore.Outbound.Kafka writes them to the relay sender's topic; the
# MAILSTORE_OUTBOUND_KAFKA_* variables turn it on (config/runtime.exs). `relay` is the
# relay sender's name for the SMTP relay to send through (its `server_name`); the
# topic's max.message.bytes must allow `max_record_bytes`. `srs: [domain:, secret:]`
# rewrites the envelope sender of forwards (Mailstore.Outbound.SRS; in prod
# MAILSTORE_OUTBOUND_SRS_DOMAIN and MAILSTORE_OUTBOUND_SRS_SECRET).
config :mailstore, :outbound,
  enabled: false,
  adapter: Mailstore.Outbound.Kafka,
  hosts: [localhost: 9092],
  topic: "mailstore.outbound",
  relay: nil,
  max_record_bytes: 16 * 1024 * 1024,
  ack_timeout: 30_000

# How long delivered keys are remembered (dedup of replays). Must exceed the retention
# of anything ingest can replay from: the source topics and the dead-letter topic.
config :mailstore, :delivery_dedup_days, 8

# PBKDF2 cost for new password hashes.
config :mailstore, :pbkdf2_iterations, 100_000

# Failed LOGINs per user name in a window, per node (Mailstore.Imap.LoginGuard): over the
# limit, LOGIN for that name is refused until the window ends. No limit per client
# address: polling services log in to many mailboxes from a few addresses.
config :mailstore, :login_guard, window_ms: :timer.minutes(10), max_per_user: 20

# Password hashes computed at once per node, and callers that may wait for a slot
# (Mailstore.Directory.HashGate). Default concurrency: half the schedulers.
config :mailstore, :hash_gate, queue: 256

import_config "#{config_env()}.exs"
