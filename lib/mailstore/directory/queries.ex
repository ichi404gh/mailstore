defmodule Mailstore.Directory.Queries do
  @moduledoc """
  Composable read queries over directory schemas. They only build `Ecto.Query`
  values; `Mailstore.Directory` runs them.
  """
  import Ecto.Query
  alias Mailstore.Directory.Schemas.{Account, Forwarding}

  @doc "The active account with this address (any case)."
  @spec active_account_by_address(String.t()) :: Ecto.Query.t()
  def active_account_by_address(address) do
    from a in Account, where: a.address == ^String.downcase(address) and a.status == "active"
  end

  @doc "Enabled forwarding rules of an account, by id."
  @spec enabled_forwardings_of(integer) :: Ecto.Query.t()
  def enabled_forwardings_of(account_id) do
    from f in Forwarding,
      where: f.source_account_id == ^account_id and f.enabled,
      order_by: f.id
  end
end
