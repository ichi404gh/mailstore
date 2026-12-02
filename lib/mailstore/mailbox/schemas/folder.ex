defmodule Mailstore.Mailbox.Schemas.Folder do
  @moduledoc """
  A folder of an account (`folders`): its name, UID and MODSEQ counters, message
  counts and bytes, \\Recent position, subscription, and the `fenced` mark of a tenant moved
  away (`Mailstore.Mailbox.Commands`).
  """
  use Mailstore.Schema

  @type t :: %__MODULE__{
          __meta__: Ecto.Schema.Metadata.t(),
          id: integer | nil,
          tenant_id: integer | nil,
          account_id: integer | nil,
          name: String.t() | nil,
          special_use: String.t() | nil,
          uidvalidity: pos_integer | nil,
          uidnext: pos_integer,
          recent_uid: pos_integer,
          highest_modseq: non_neg_integer,
          retained_from_uid: pos_integer,
          messages_count: non_neg_integer,
          unseen_count: non_neg_integer,
          bytes: non_neg_integer,
          subscribed: boolean,
          fenced: boolean,
          inserted_at: DateTime.t() | nil,
          updated_at: DateTime.t() | nil
        }

  schema "folders" do
    field :tenant_id, :integer
    field :account_id, :integer
    field :name, :string
    field :special_use, :string
    field :uidvalidity, :integer
    field :uidnext, :integer, default: 1
    field :recent_uid, :integer, default: 1
    field :highest_modseq, :integer, default: 1
    field :retained_from_uid, :integer, default: 1
    field :messages_count, :integer, default: 0
    field :unseen_count, :integer, default: 0
    field :bytes, :integer, default: 0
    field :subscribed, :boolean, default: true
    field :fenced, :boolean, default: false
    timestamps()
  end
end
