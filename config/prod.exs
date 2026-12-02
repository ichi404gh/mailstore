import Config

# Logs carry no SQL and no parameters: Ecto logs queries at :debug, with parameters
# (a shard's url and password on registration, password hashes on account changes).
config :logger, level: :info
config :mailstore, Mailstore.Repo, log: false

# No crash dumps: a dump holds every process heap and persistent_term (passwords in
# connection buffers, the login cache secret). Mailstore.Application sets
# ERL_CRASH_DUMP_SECONDS=0 unless it is set already. Core dumps are the service
# manager's (systemd LimitCORE=0).
config :mailstore, :crash_dump, false
