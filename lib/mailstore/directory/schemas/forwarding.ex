defmodule Mailstore.Directory.Schemas.Forwarding do
  @moduledoc """
  A forwarding rule (`forwardings`): mail of `source_account` also goes to another
  account (`target_account_id`) or an external address (`target_address`), exactly one
  of them. `mode` `"copy"` keeps the message in the source too, `"redirect"` does not;
  `only_classes` (nil or empty: all) limits it to some message classes.
  """
  use Mailstore.Schema

  alias Mailstore.Core.Rules
  alias Mailstore.Directory.Cache
  alias Mailstore.Directory.Schemas.{Account, Tenant}

  @type t :: %__MODULE__{
          __meta__: Ecto.Schema.Metadata.t(),
          id: integer | nil,
          tenant_id: integer | nil,
          tenant: Tenant.t() | Ecto.Association.NotLoaded.t() | nil,
          source_account_id: integer | nil,
          source_account: Account.t() | Ecto.Association.NotLoaded.t() | nil,
          target_account_id: integer | nil,
          target_account: Account.t() | Ecto.Association.NotLoaded.t() | nil,
          target_address: String.t() | nil,
          mode: String.t(),
          only_classes: [String.t()] | nil,
          enabled: boolean,
          inserted_at: DateTime.t() | nil,
          updated_at: DateTime.t() | nil
        }

  schema "forwardings" do
    belongs_to :tenant, Mailstore.Directory.Schemas.Tenant
    belongs_to :source_account, Mailstore.Directory.Schemas.Account
    belongs_to :target_account, Mailstore.Directory.Schemas.Account
    field :target_address, :string
    field :mode, :string, default: "copy"
    field :only_classes, {:array, :string}
    field :enabled, :boolean, default: true
    timestamps()
  end

  @doc "Validates `mode`; the database checks there is exactly one target."
  @spec changeset(t, map) :: Ecto.Changeset.t()
  def changeset(fwd, attrs) do
    fwd
    |> cast(attrs, [
      :tenant_id,
      :source_account_id,
      :target_account_id,
      :target_address,
      :mode,
      :only_classes,
      :enabled
    ])
    |> validate_required([:tenant_id, :source_account_id])
    |> validate_inclusion(:mode, ~w(copy redirect))
    |> check_constraint(:target_account_id, name: :exactly_one_target)
  end

  @doc "Whether this rule (struct or cached map) fires for a message of the given class."
  @spec applies?(t | Cache.forwarding(), Rules.class()) :: boolean
  def applies?(%{enabled: false}, _class), do: false
  def applies?(%{only_classes: nil}, _class), do: true
  def applies?(%{only_classes: []}, _class), do: true
  def applies?(%{only_classes: classes}, class), do: Atom.to_string(class) in classes
end
