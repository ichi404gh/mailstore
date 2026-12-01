defmodule Mailstore.Repo do
  @moduledoc """
  The directory database: tenants, domains, accounts, routing and delivery rules, the
  list of shards. Mail itself is in the shards, each with a repo of its own
  (`Mailstore.Shards`).
  """
  use Ecto.Repo, otp_app: :mailstore, adapter: Ecto.Adapters.Postgres
end
