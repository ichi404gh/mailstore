defmodule Mailstore.Directory.Schemas.DeliveryRule do
  @moduledoc ~S"""
  A delivery rule row (`delivery_rules`); `spec` is `%{"test" => ..., "actions" => [...]}`
  (see `Mailstore.Core.Rules`). `scope` says whom it applies to: `"global"`, `"tenant"`
  (with `tenant_id`) or `"account"` (with `account_id`).
  """
  use Mailstore.Schema
  alias Mailstore.Core.Rules
  alias Mailstore.Directory.Schemas.{Account, Tenant}

  @typedoc "Where a rule applies: the compiled rule's `scope`, part of its cache key."
  @type scope_key :: :global | {:tenant, integer} | {:account, integer}

  @type t :: %__MODULE__{
          __meta__: Ecto.Schema.Metadata.t(),
          id: integer | nil,
          scope: String.t() | nil,
          tenant_id: integer | nil,
          tenant: Tenant.t() | Ecto.Association.NotLoaded.t() | nil,
          account_id: integer | nil,
          account: Account.t() | Ecto.Association.NotLoaded.t() | nil,
          stage: String.t() | nil,
          position: integer | nil,
          name: String.t() | nil,
          spec: map | nil,
          enabled: boolean,
          inserted_at: DateTime.t() | nil,
          updated_at: DateTime.t() | nil
        }

  schema "delivery_rules" do
    field :scope, :string
    belongs_to :tenant, Mailstore.Directory.Schemas.Tenant
    belongs_to :account, Mailstore.Directory.Schemas.Account
    field :stage, :string
    field :position, :integer
    field :name, :string
    field :spec, :map
    field :enabled, :boolean, default: true
    timestamps()
  end

  @doc "Validates scope and stage, and compiles the rule: an invalid `spec` is an error on it."
  @spec changeset(t, map) :: Ecto.Changeset.t()
  def changeset(rule, attrs) do
    rule
    |> cast(attrs, [:scope, :tenant_id, :account_id, :stage, :position, :name, :spec, :enabled])
    |> validate_required([:scope, :stage, :position, :name, :spec])
    |> validate_inclusion(:scope, ~w(global tenant account))
    |> validate_inclusion(:stage, ~w(detect forward))
    |> validate_spec()
    |> check_constraint(:scope, name: :scope_target)
  end

  # The same compiler the cache uses: an invalid rule never reaches the table.
  defp validate_spec(changeset) do
    case Rules.compile(to_map(apply_changes(changeset))) do
      {:ok, _} -> changeset
      {:error, reason} -> add_error(changeset, :spec, reason)
    end
  end

  @doc "The map `Mailstore.Core.Rules.compile/1` takes."
  @spec to_map(t) :: map
  def to_map(rule) do
    Map.merge(rule.spec || %{}, %{
      "id" => rule.id,
      "name" => rule.name,
      "stage" => rule.stage,
      "position" => rule.position,
      "scope" => scope_key(rule)
    })
  end

  @doc "The rule's scope as a term: the compiled rule's `scope` and the cache's key."
  @spec scope_key(t) :: scope_key
  def scope_key(%{scope: "global"}), do: :global
  def scope_key(%{scope: "tenant", tenant_id: id}), do: {:tenant, id}
  def scope_key(%{scope: "account", account_id: id}), do: {:account, id}
end
