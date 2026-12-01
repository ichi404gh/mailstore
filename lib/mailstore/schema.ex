defmodule Mailstore.Schema do
  @moduledoc """
  `use Mailstore.Schema` in every Ecto schema: `Ecto.Schema`, `Ecto.Changeset`
  imported, and timestamps as `:utc_datetime_usec`.
  """

  @doc false
  @spec __using__(term) :: Macro.t()
  defmacro __using__(_) do
    quote do
      use Ecto.Schema
      import Ecto.Changeset
      @timestamps_opts [type: :utc_datetime_usec]
    end
  end
end
