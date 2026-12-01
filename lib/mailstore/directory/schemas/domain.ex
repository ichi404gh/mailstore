defmodule Mailstore.Directory.Schemas.Domain do
  @moduledoc "A mail domain: owned by a tenant, or shared (`tenant_id` nil) by many."
  use Mailstore.Schema

  alias Mailstore.Directory.Schemas.Tenant

  @type t :: %__MODULE__{
          __meta__: Ecto.Schema.Metadata.t(),
          id: integer | nil,
          tenant_id: integer | nil,
          tenant: Tenant.t() | Ecto.Association.NotLoaded.t() | nil,
          name: String.t() | nil,
          status: String.t(),
          inserted_at: DateTime.t() | nil,
          updated_at: DateTime.t() | nil
        }

  schema "domains" do
    belongs_to :tenant, Mailstore.Directory.Schemas.Tenant
    field :name, :string
    field :status, :string, default: "active"
    timestamps()
  end

  @doc "The name is stored lowercase and unique; no `tenant_id` makes a shared domain."
  @spec changeset(t, map) :: Ecto.Changeset.t()
  def changeset(domain, attrs) do
    domain
    |> cast(attrs, [:tenant_id, :name, :status])
    |> validate_required([:name])
    |> update_change(:name, &String.downcase/1)
    |> unique_constraint(:name)
  end
end
