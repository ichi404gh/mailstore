defmodule Mailstore.Ingest do
  @moduledoc """
  Context: the inbound queue. Kafka topics filled by the SMTP layer are consumed by
  `Ingest.Pipeline` (Broadway) and stored by `Mailstore.Delivery`. Off unless
  `config :mailstore, :ingest, enabled: true`.
  """
  use Supervisor

  @typedoc "Kafka bootstrap brokers, as in the config: `[localhost: 9092]`."
  @type hosts :: [{atom | String.t() | charlist, :inet.port_number()}]

  @doc "Whether ingest is configured on (`enabled: true`)."
  @spec enabled?() :: boolean
  def enabled?, do: Keyword.get(config(), :enabled, false)

  @doc "`config :mailstore, :ingest` (`config/config.exs` lists the options)."
  @spec config() :: keyword
  def config, do: Application.get_env(:mailstore, :ingest, [])

  @doc """
  Starts the pipeline, and the dead-letter producer when `dead_letter_topic` is set.
  `opts` override the config.
  """
  @spec start_link(keyword) :: Supervisor.on_start()
  def start_link(opts \\ []), do: Supervisor.start_link(__MODULE__, opts, name: __MODULE__)

  @impl true
  def init(opts) do
    config = Keyword.merge(config(), opts)

    children =
      if(config[:dead_letter_topic],
        do: [{Mailstore.Ingest.DeadLetter, Keyword.fetch!(config, :hosts)}],
        else: []
      ) ++ [{Mailstore.Ingest.Pipeline, config}]

    Supervisor.init(children, strategy: :rest_for_one)
  end
end
