defmodule Mailstore.Directory.Schemas.Tenant do
  @moduledoc """
  A tenant (`tenants`): the owner of domains and accounts, and the unit of placement:
  all its mail lives on one shard (`shard`, see `Mailstore.Shards`).
  """
  use Mailstore.Schema

  alias Mailstore.Directory.Schemas.Domain

  @type t :: %__MODULE__{
          __meta__: Ecto.Schema.Metadata.t(),
          id: integer | nil,
          name: String.t() | nil,
          shard: pos_integer,
          domains: [Domain.t()] | Ecto.Association.NotLoaded.t(),
          inserted_at: DateTime.t() | nil,
          updated_at: DateTime.t() | nil
        }

  schema "tenants" do
    field :name, :string
    field :shard, :integer, default: 1
    has_many :domains, Mailstore.Directory.Schemas.Domain
    timestamps()
  end

  @doc "Casts `name`, `shard` and an explicit `id` (seeding, imports with known ids)."
  @spec changeset(t, map) :: Ecto.Changeset.t()
  def changeset(tenant, attrs) do
    tenant
    |> cast(attrs, [:id, :name, :shard])
    |> validate_required([:name])
  end
end
