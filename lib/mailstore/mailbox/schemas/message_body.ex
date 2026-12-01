defmodule Mailstore.Mailbox.Schemas.MessageBody do
  @moduledoc """
  The raw bytes of a message (`message_bodies`), encoded by `Mailstore.Core.BodyCodec`
  (`codec`, `data`). Same key and partitions as `messages`; old weeks move to the cold
  tier (`Mailstore.Mailbox.Cold`).
  """
  use Mailstore.Schema

  @type t :: %__MODULE__{
          __meta__: Ecto.Schema.Metadata.t(),
          folder_id: integer | nil,
          uid: pos_integer | nil,
          stored_at: DateTime.t() | nil,
          retention: non_neg_integer | nil,
          codec: non_neg_integer | nil,
          data: binary | nil
        }

  @primary_key false
  schema "message_bodies" do
    field :folder_id, :integer, primary_key: true
    field :uid, :integer, primary_key: true
    field :stored_at, :utc_datetime_usec, primary_key: true
    field :retention, :integer, primary_key: true
    field :codec, :integer
    field :data, :binary
  end
end
