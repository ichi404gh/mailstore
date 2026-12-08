defmodule Mailstore.Imap.Commands.Auth do
  @moduledoc """
  Not-authenticated state: LOGIN. AUTHENTICATE (SASL) is not offered, and STARTTLS is
  refused because TLS ends at the load balancer in front of the server.

  Password guessing is slowed down at three levels:

    * per connection: each failure waits `config :mailstore, :imap,
      login_failure_delay: ms` times the number of failures so far (default 1 s), and
      the third failure ends the connection;
    * per user name across connections: `Mailstore.Imap.LoginGuard` (not per client
      address: polling services share a few);
    * per node: password hashes go through `Mailstore.Directory.HashGate`, so a flood
      cannot take all CPU.

  Failures are logged (user name and client address, never the password) and counted
  as telemetry `[:mailstore, :imap, :login, :failure]` with the reason.
  """
  @behaviour Mailstore.Imap.Command

  require Logger

  alias Mailstore.Directory
  alias Mailstore.Imap.{Args, Command, LoginGuard, Response, Session}

  @max_failures 3

  @impl true
  def handle("LOGIN", [user, pass], s) do
    with {:ok, user} <- Args.astring(user),
         {:ok, pass} <- Args.astring(pass) do
      login(s, user, pass)
    else
      :error -> Command.bad(s, "Invalid arguments")
    end
  end

  def handle("LOGIN", _args, s), do: Command.bad(s, "LOGIN needs a user name and a password")
  def handle("AUTHENTICATE", _args, s), do: Command.no(s, "Use LOGIN")
  def handle("STARTTLS", _args, s), do: Command.no(s, "TLS is terminated by the load balancer")

  defp login(s, user, pass) do
    with :ok <- LoginGuard.check(user),
         {:ok, account} <- Directory.authenticate(user, pass) do
      account = %{id: account.id, tenant_id: account.tenant_id, address: account.address}

      Command.ok(
        %{s | state: :authenticated, account: account},
        ["[CAPABILITY ", Response.capabilities(), "] LOGIN completed"]
      )
    else
      {:error, :invalid_credentials} ->
        :ok = LoginGuard.failed(user)
        failure(s, user, :invalid_credentials, "[AUTHENTICATIONFAILED] Invalid credentials")

      {:error, :blocked} ->
        failure(s, user, :rate_limited, "[UNAVAILABLE] Too many failed logins, try again later")

      # Not the client's fault: no delay, not counted.
      {:error, :busy} ->
        Command.no(s, "[UNAVAILABLE] Server busy, try again")
    end
  end

  @spec failure(Session.t(), String.t(), atom, String.t()) :: Command.result()
  defp failure(s, user, reason, text) do
    failures = s.failed_logins + 1
    s = %{s | failed_logins: failures}

    Logger.warning(
      "IMAP LOGIN failed (#{reason}) for #{inspect(user, printable_limit: 128)} from #{client(s)}"
    )

    :telemetry.execute([:mailstore, :imap, :login, :failure], %{count: 1}, %{reason: reason})
    Process.sleep(delay() * failures)

    if failures >= @max_failures,
      do: {Response.bye("Too many failed logins"), {:no, text}, %{s | state: :logout}},
      else: Command.no(s, text)
  end

  defp delay,
    do: Keyword.get(Application.get_env(:mailstore, :imap, []), :login_failure_delay, 1_000)

  defp client(%{client: nil}), do: "unknown"
  defp client(%{client: ip}), do: ip |> :inet.ntoa() |> to_string()
end
