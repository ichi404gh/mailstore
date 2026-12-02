defmodule Mailstore.Ingest.TestDelivery do
  @moduledoc """
  What `Mailstore.Ingest.Pipeline` calls instead of `Mailstore.Delivery.forward/1` and
  `store/1` in tests: the same, except that `fail_store/1` makes storing messages for
  the given accounts raise (recording only the keys of sent forwards still works).
  """
  alias Mailstore.Delivery

  @doc "Make storing items of these accounts raise, until `fail_store([])`."
  def fail_store(account_ids),
    do: Application.put_env(:mailstore, :ingest_fail_store, account_ids)

  def forward(plans), do: Delivery.forward(plans)

  def store(plans) do
    failing = Application.get_env(:mailstore, :ingest_fail_store, [])

    if Enum.any?(plans, &failing?(&1, failing)),
      do: raise("cannot store (test)"),
      else: Delivery.store(plans)
  end

  defp failing?({:ok, %{items: [_ | _], account_id: id}}, failing), do: id in failing
  defp failing?(_plan, _failing), do: false
end
