defmodule Mailstore.Mailbox.Schemas.Message do
  @moduledoc """
  Message metadata (`messages`): flags, MODSEQ, size, dates, threading hashes, the
  parsed envelope and MIME tree. The body lives in `message_bodies` under the same key.
  Partitioned by retention policy, then by week of `stored_at`.
  """
  use Mailstore.Schema

  @type t :: %__MODULE__{
          __meta__: Ecto.Schema.Metadata.t(),
          folder_id: integer | nil,
          uid: pos_integer | nil,
          stored_at: DateTime.t() | nil,
          retention: non_neg_integer | nil,
          tenant_id: integer | nil,
          modseq: pos_integer | nil,
          internal_date: DateTime.t() | nil,
          size: non_neg_integer | nil,
          flags: non_neg_integer,
          keywords: [String.t()],
          class: non_neg_integer,
          message_id: String.t() | nil,
          message_id_h: integer | nil,
          in_reply_to_h: integer | nil,
          thread_id: integer | nil,
          from_addr: String.t() | nil,
          subject: String.t() | nil,
          envelope: map | nil,
          bodystructure: map | nil
        }

  @primary_key false
  schema "messages" do
    field :folder_id, :integer, primary_key: true
    field :uid, :integer, primary_key: true
    field :stored_at, :utc_datetime_usec, primary_key: true
    # Retention policy (Mailstore.Mailbox.Retention), part of the partition key.
    field :retention, :integer, primary_key: true
    field :tenant_id, :integer
    field :modseq, :integer
    field :internal_date, :utc_datetime_usec
    field :size, :integer
    field :flags, :integer, default: 0
    field :keywords, {:array, :string}, default: []
    field :class, :integer, default: 0
    field :message_id, :string
    field :message_id_h, :integer
    field :in_reply_to_h, :integer
    field :thread_id, :integer
    field :from_addr, :string
    field :subject, :string
    field :envelope, :map
    field :bodystructure, :map
  end
end
