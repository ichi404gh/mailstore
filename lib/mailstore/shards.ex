defmodule Mailstore.Shards do
  @moduledoc """
  The one seam between the directory and mail storage: tenant -> shard -> repo.

  A shard is a Postgres database holding the mail of some tenants (folders, messages,
  bodies, expunge log, delivery keys), with its own schema (`priv/shard/migrations`).
  The directory (`Mailstore.Repo`, a database of its own) lists the shards (`shards`)
  and where each tenant lives (`tenants.shard`); every node caches both
  (`Directory.Cache`, and the repos started here).

  Each shard gets an Ecto repo module of its own, created at runtime
  (`Mailstore.ShardRepo.S<id>`), so the code that takes a `repo` module (commands,
  queries, partitions) works on any shard unchanged. Their telemetry events are the
  directory repo's (`[:mailstore, :repo, :query]`), so query counting sees all of them.

  Folder ids never collide across shards: shard `n` allocates them from `n <<< 40`,
  so a tenant moved to another shard keeps its folder ids and its messages keep
  pointing at them.

  The first shard of an installation comes from `config :mailstore, :bootstrap_shards`
  (registered by `mix mailstore.migrate`); more are added with `register/3`.

  Moving a tenant without downtime: `move_tenant/2` (see there).
  """
  import Bitwise
  require Logger

  alias Ecto.Adapters.Postgres
  alias Mailstore.{Directory, Repo}
  alias Mailstore.Mailbox.{Partitions, Placement}
  alias Mailstore.Shards.{Move, Registry}

  @typedoc "A shard's id in the directory (`shards.id`, from 1)."
  @type shard_id :: pos_integer

  defmodule TenantMoved do
    @moduledoc "A write hit a folder fenced off by a tenant move: look the shard up again and retry."
    defexception [:message]

    @type t :: %__MODULE__{__exception__: true, message: String.t() | nil}
  end

  @doc "Repo of the shard a tenant lives on."
  @spec repo(integer) :: module
  def repo(tenant_id), do: repo_for(Directory.shard_of(tenant_id))

  @doc "Repo of a shard; raises if the directory does not list it."
  @spec repo_for(shard_id) :: module
  def repo_for(shard_id) do
    # A shard registered on another node in the last seconds: look once more.
    Registry.repo(shard_id) || reloaded_repo(shard_id) || raise "unknown shard #{shard_id}"
  end

  defp reloaded_repo(shard_id) do
    :ok = Registry.reload()
    Registry.repo(shard_id)
  end

  @doc "Repos of all shards (partition upkeep, retention, migrations)."
  @spec all() :: [module]
  def all, do: Registry.repos()

  @doc "Pick up shards and tenant placements changed in the directory, on every node."
  @spec refresh() :: :ok
  def refresh do
    for n <- Placement.members(),
        n != node(),
        do: :erpc.cast(n, __MODULE__, :refresh_local, [])

    refresh_local()
  end

  # Called on every node by `refresh/0` (erpc).
  @doc false
  @spec refresh_local() :: :ok
  def refresh_local do
    :ok = Registry.reload()
    # Not running under `mix mailstore.migrate`, which starts the repos only.
    if Process.whereis(Directory.Cache), do: :ok = Directory.Cache.refresh()
    :ok
  end

  @doc """
  Add a shard to a running cluster: no restart, every node opens a pool to it.

  The database must exist and be on the current schema (deploys run
  `mix mailstore.migrate`, which migrates every registered shard); a shard with
  pending migrations is refused with `{:error, {:pending_migrations, versions}}`.
  For development and tests, `create: true` creates the database (on a running
  Postgres server, like `mix ecto.create`) and `migrate: true` migrates it.

  The shard gets its folder id range (`n <<< 40`). Returns `{:ok, shard_id}`.
  Registering a known name again updates its url. Options also: `pool_size` (10).
  """
  @spec register(String.t(), String.t(), keyword) ::
          {:ok, shard_id} | {:error, {:pending_migrations, [integer]}}
  def register(name, url, opts \\ []) do
    if Keyword.get(opts, :create, false) do
      case Postgres.storage_up(Ecto.Repo.Supervisor.parse_url(url)) do
        :ok -> :ok
        {:error, :already_up} -> :ok
        {:error, reason} -> raise "cannot create #{name}: #{inspect(reason)}"
      end
    end

    %{rows: [[id]]} =
      Repo.query!(
        """
        INSERT INTO shards (id, name, url, pool_size, inserted_at, updated_at)
        VALUES ((SELECT COALESCE(max(id), 0) + 1 FROM shards), $1, $2, $3, now(), now())
        ON CONFLICT (name) DO UPDATE SET url = EXCLUDED.url, updated_at = now()
        RETURNING id
        """,
        [name, url, Keyword.get(opts, :pool_size, 10)]
      )

    :ok = Registry.reload()
    repo = repo_for(id)
    _applied = if Keyword.get(opts, :migrate, false), do: migrate(repo)

    case pending_migrations(repo) do
      [] ->
        :ok = id_ranges(repo, id)

        Partitions.ensure(repo)
        refresh()
        {:ok, id}

      pending ->
        _ = Repo.query!("DELETE FROM shards WHERE id = $1", [id])
        :ok = Registry.reload()
        {:error, {:pending_migrations, pending}}
    end
  end

  @doc """
  Register the shards of `config :mailstore, :bootstrap_shards` that the directory does
  not list yet (`[%{name, url}]`, plus `create: true` to create the database: for
  development and tests). Migrates them. Returns the ids registered.
  """
  @spec bootstrap() :: [shard_id]
  def bootstrap do
    known = MapSet.new(List.flatten(Repo.query!("SELECT name FROM shards").rows))

    for shard <- Application.get_env(:mailstore, :bootstrap_shards, []),
        not MapSet.member?(known, shard.name) do
      opts = [
        create: Map.get(shard, :create, false),
        migrate: true,
        pool_size: Map.get(shard, :pool_size, 10)
      ]

      {:ok, id} = register(shard.name, shard.url, opts)
      id
    end
  end

  @doc """
  Bring every registered shard to the current shard schema (what
  `mix mailstore.migrate` runs at deploy). Returns `[{repo, versions_applied}]`.
  """
  @spec migrate_all() :: [{module, [integer]}]
  def migrate_all do
    for {id, repo} <- Registry.entries() do
      applied = migrate(repo)
      :ok = id_ranges(repo, id)
      {repo, applied}
    end
  end

  # Ids that travel with a moving tenant come from the shard's own range (`id <<< 40`):
  # folders (so UIDs and MODSEQs move unchanged) and cold packs.
  defp id_ranges(repo, id) do
    Enum.each(~w(folders_id_seq cold_packs_id_seq), fn seq ->
      repo.query!(
        "SELECT setval('#{seq}', GREATEST((SELECT last_value FROM #{seq}), $1))",
        [id <<< 40]
      )
    end)
  end

  @doc "Migration versions not yet applied on a shard's database."
  @spec pending_migrations(module) :: [integer]
  def pending_migrations(repo) do
    for {:down, version, _name} <- Ecto.Migrator.migrations(repo, migrations_path()), do: version
  end

  defp migrate(repo), do: Ecto.Migrator.run(repo, migrations_path(), :up, all: true, log: false)

  defp migrations_path, do: Application.app_dir(:mailstore, "priv/shard/migrations")

  @doc """
  Move a tenant to another shard without downtime (`Mailstore.Shards.Move.run/2`):
  `{:ok, stats}`, or `{:error, :already_there}`.
  """
  @spec move_tenant(integer, shard_id) :: {:ok, Move.stats()} | {:error, :already_there}
  defdelegate move_tenant(tenant_id, target_shard_id), to: Move, as: :run

  @doc """
  Remove a moved tenant's rows from the shard it left (`Mailstore.Shards.Move.cleanup/2`):
  `{:ok, %{folders: n}}`, or `{:error, :tenant_still_there}`.
  """
  @spec cleanup_moved(integer, shard_id) ::
          {:ok, %{folders: non_neg_integer}} | {:error, :tenant_still_there}
  defdelegate cleanup_moved(tenant_id, shard_id), to: Move, as: :cleanup

  # Used by `Mailstore.Shards.Registry` to start a shard's repo.
  @doc false
  @spec repo_config(%{:url => String.t(), :pool_size => pos_integer, optional(atom) => term}) ::
          keyword
  def repo_config(%{url: url, pool_size: pool_size}),
    do: [
      url: url,
      pool_size: pool_size,
      socket_options: [buffer: 65_536],
      # After a switchover the old primary comes back as a replica, and the proxy may
      # still route a reconnect there until its health check notices: drop such a
      # connection instead of failing every write on it.
      disconnect_on_error_codes: [:read_only_sql_transaction],
      log: false,
      telemetry_prefix: [:mailstore, :repo]
    ]
end

defmodule Mailstore.Shards.Registry do
  @moduledoc """
  Starts a repo per shard listed in the directory and maps shard id -> repo module (in
  ETS, read by any process). Internal to `Mailstore.Shards`.

  Shard urls carry passwords, so the state keeps only a digest of each (to see which
  changed), and a repo that fails to start is logged by the kind of error only (Ecto's
  messages quote the url, parsed or not) and retried on the next reload, instead of
  crashing the registry with the url in its report.
  """
  use GenServer
  require Logger

  import Ecto.Query
  alias Mailstore.{Repo, Shards}

  @table :mailstore_shards
  @supervisor Mailstore.Shards.RepoSupervisor
  # Registration tells the cluster at once; this catches a node that missed it.
  @reload_every 30_000

  @doc "Starts the registry; it has started every shard's repo when this returns."
  @spec start_link(term) :: GenServer.on_start()
  def start_link(_), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

  @doc "Repo module of a shard, or nil if not (yet) known on this node."
  @spec repo(Shards.shard_id()) :: module | nil
  def repo(shard_id) do
    case :ets.lookup(@table, shard_id) do
      [{_, repo}] -> repo
      [] -> nil
    end
  end

  @doc "Repo modules of all known shards."
  @spec repos() :: [module]
  def repos, do: :ets.select(@table, [{{:_, :"$1"}, [], [:"$1"]}])

  @doc "`{shard_id, repo}` of all known shards, by id."
  @spec entries() :: [{Shards.shard_id(), module}]
  def entries, do: :ets.tab2list(@table) |> Enum.sort()

  @doc "Read the shard list from the directory now and start or stop repos to match."
  @spec reload() :: :ok
  def reload, do: GenServer.call(__MODULE__, :reload, 60_000)

  # Loaded before init returns: the application is up only once every shard has a repo.
  @impl true
  def init(nil) do
    @table = :ets.new(@table, [:named_table, :public, read_concurrency: true])
    Process.send_after(self(), :reload, @reload_every)
    {:ok, load(%{})}
  end

  @impl true
  def handle_info(:reload, st) do
    Process.send_after(self(), :reload, @reload_every)
    {:noreply, load(st)}
  end

  @impl true
  def handle_call(:reload, _from, st), do: {:reply, :ok, load(st)}

  # Every shard with a url gets a repo module and a pool; shard 1 without one is Repo.
  defp load(st) do
    case read() do
      {:ok, rows} -> apply_rows(st, rows)
      # Keep what is known: a failed read must not close the pools of live shards.
      :error -> st
    end
  end

  defp read do
    {:ok, Repo.all(from(s in "shards", select: %{id: s.id, url: s.url, pool_size: s.pool_size}))}
  rescue
    e ->
      Logger.warning("shards: registry not read: #{Exception.message(e)}")
      :error
  end

  defp apply_rows(st, rows) do
    # Shards no longer listed: close their pools.
    listed = MapSet.new(rows, & &1.id)

    st =
      Enum.reduce(st, st, fn {id, _digest}, st ->
        if MapSet.member?(listed, id) do
          st
        else
          :ok = stop_repo(module(id))
          :ets.delete(@table, id)
          Map.delete(st, id)
        end
      end)

    Enum.reduce(rows, st, fn %{id: id, url: url} = row, st ->
      digest = :crypto.hash(:sha256, url)
      if st[id] == digest, do: st, else: start_repo(st, id, digest, row)
    end)
  end

  defp start_repo(st, id, digest, row) do
    repo = module(id)
    :ok = stop_repo(repo)

    case start_child(repo, row) do
      :ok ->
        :ets.insert(@table, {id, repo})
        Map.put(st, id, digest)

      {:error, reason} ->
        Logger.error("shards: repo of shard #{id} not started (#{reason}), check its url")
        :ets.delete(@table, id)
        Map.delete(st, id)
    end
  end

  defp start_child(repo, row) do
    case DynamicSupervisor.start_child(@supervisor, {repo, Shards.repo_config(row)}) do
      {:ok, _} -> :ok
      {:error, reason} -> {:error, kind(reason)}
    end
  rescue
    e -> {:error, kind(e)}
  end

  defp kind({reason, _stacktrace}), do: kind(reason)
  defp kind(%{__exception__: true, __struct__: module}), do: inspect(module)
  defp kind(reason) when is_atom(reason), do: inspect(reason)
  defp kind(_reason), do: "error"

  defp stop_repo(repo) do
    case Process.whereis(repo) do
      nil ->
        :ok

      # {:error, :not_found} if it stopped meanwhile: stopped either way.
      pid ->
        _ = DynamicSupervisor.terminate_child(@supervisor, pid)
        :ok
    end
  end

  defp module(id) do
    repo = Module.concat(Mailstore.ShardRepo, "S#{id}")

    unless Code.ensure_loaded?(repo) do
      {:module, ^repo, _beam, _} =
        Module.create(
          repo,
          quote(do: use(Ecto.Repo, otp_app: :mailstore, adapter: Ecto.Adapters.Postgres)),
          Macro.Env.location(__ENV__)
        )

      :ok
    end

    repo
  end
end
