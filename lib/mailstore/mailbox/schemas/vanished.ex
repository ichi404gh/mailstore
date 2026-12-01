defmodule Mailstore.Mailbox.Schemas.Vanished do
  @moduledoc """
  Expunge log (`vanished`): the UIDs EXPUNGE removed, with the MODSEQ of the removal,
  for QRESYNC VANISHED. Retention does not log here (`Mailstore.Mailbox.Partitions`).
  """
  use Mailstore.Schema

  @type t :: %__MODULE__{
          __meta__: Ecto.Schema.Metadata.t(),
          folder_id: integer | nil,
          uid: pos_integer | nil,
          modseq: pos_integer | nil
        }

  @primary_key false
  schema "vanished" do
    field :folder_id, :integer, primary_key: true
    field :uid, :integer, primary_key: true
    field :modseq, :integer
  end
end
