defmodule Mailstore.Directory.Schemas.Account do
  @moduledoc """
  A mailbox (`accounts`): its address, password hash, tenant and domain. `kind` is
  `"mailbox"` or `"master_inbox"`; only `status: "active"` accounts receive mail and
  log in. The mail itself lives on the tenant's shard (`Mailstore.Shards`).
  """
  use Mailstore.Schema

  alias Mailstore.Directory.Schemas.{Domain, Tenant}

  @kinds ~w(mailbox master_inbox)

  @type t :: %__MODULE__{
          __meta__: Ecto.Schema.Metadata.t(),
          id: integer | nil,
          tenant_id: integer | nil,
          tenant: Tenant.t() | Ecto.Association.NotLoaded.t() | nil,
          domain_id: integer | nil,
          domain: Domain.t() | Ecto.Association.NotLoaded.t() | nil,
          local_part: String.t() | nil,
          address: String.t() | nil,
          password_hash: String.t() | nil,
          kind: String.t(),
          retention_class: String.t(),
          status: String.t(),
          quota_bytes: non_neg_integer | nil,
          inserted_at: DateTime.t() | nil,
          updated_at: DateTime.t() | nil
        }

  schema "accounts" do
    belongs_to :tenant, Mailstore.Directory.Schemas.Tenant
    belongs_to :domain, Mailstore.Directory.Schemas.Domain
    field :local_part, :string
    field :address, :string
    field :password_hash, :string, redact: true
    field :kind, :string, default: "mailbox"
    field :retention_class, :string, default: "standard"
    field :status, :string, default: "active"
    field :quota_bytes, :integer
    timestamps()
  end

  @doc "The address is stored lowercase and unique; `kind` must be a known one."
  @spec changeset(t, map) :: Ecto.Changeset.t()
  def changeset(account, attrs) do
    account
    |> cast(attrs, [
      :tenant_id,
      :domain_id,
      :local_part,
      :address,
      :password_hash,
      :kind,
      :retention_class,
      :status,
      :quota_bytes
    ])
    |> validate_required([:tenant_id, :domain_id, :local_part, :address])
    |> validate_inclusion(:kind, @kinds)
    |> update_change(:address, &String.downcase/1)
    |> unique_constraint(:address)
  end
end
