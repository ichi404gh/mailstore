defmodule Mailstore.Shard.Migrations.AddFolderBytes do
  @moduledoc """
  Bytes of the messages in a folder (sum of `messages.size`), kept with
  `messages_count` by every write, so an account's usage for its quota is the sum over
  its folders, in the account actor's memory.
  """
  use Ecto.Migration

  def up do
    alter table(:folders), do: add(:bytes, :bigint, null: false, default: 0)

    execute """
    UPDATE folders f SET bytes = s.bytes
    FROM (SELECT folder_id, sum(size) AS bytes FROM messages GROUP BY folder_id) s
    WHERE f.id = s.folder_id
    """
  end

  def down, do: alter(table(:folders), do: remove(:bytes))
end
