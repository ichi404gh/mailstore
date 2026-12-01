defmodule Mailstore.Imap.Commands.Auth do
  @moduledoc """
  Not-authenticated state: LOGIN. AUTHENTICATE (SASL) is not offered, and STARTTLS is
  refused because TLS ends at the load balancer in front of the server.
  """
  @behaviour Mailstore.Imap.Command

  alias Mailstore.Directory
  alias Mailstore.Imap.{Args, Command, Response}

  @impl true
  def handle("LOGIN", [user, pass], s) do
    with {:ok, user} <- Args.astring(user),
         {:ok, pass} <- Args.astring(pass),
         {:ok, account} <- Directory.authenticate(user, pass) do
      account = %{id: account.id, tenant_id: account.tenant_id, address: account.address}

      Command.ok(
        %{s | state: :authenticated, account: account},
        ["[CAPABILITY ", Response.capabilities(), "] LOGIN completed"]
      )
    else
      {:error, :invalid_credentials} ->
        Command.no(s, "[AUTHENTICATIONFAILED] Invalid credentials")

      _ ->
        Command.bad(s, "Invalid arguments")
    end
  end

  def handle("LOGIN", _args, s), do: Command.bad(s, "LOGIN needs a user name and a password")
  def handle("AUTHENTICATE", _args, s), do: Command.no(s, "Use LOGIN")
  def handle("STARTTLS", _args, s), do: Command.no(s, "TLS is terminated by the load balancer")
end
