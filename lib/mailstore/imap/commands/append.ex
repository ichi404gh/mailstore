defmodule Mailstore.Imap.Commands.Append do
  @moduledoc """
  APPEND: stores a message the client uploads, e.g. into Sent or Drafts.

  `APPEND folder [(flags)] [date-time] literal`. Replies with `[APPENDUID uidvalidity
  uid]` (RFC 4315), `[TRYCREATE]` when the folder does not exist, `[OVERQUOTA]` when
  the message would take the account over its quota (`accounts.quota_bytes`).
  """
  @behaviour Mailstore.Imap.Command

  alias Mailstore.Core.NewMessage
  alias Mailstore.{Directory, Mailbox}
  alias Mailstore.Imap.{Args, Command, Format, Parser}

  @impl true
  def handle("APPEND", [name | rest], s) do
    with {:ok, name} <- Args.astring(name),
         {:ok, flags, date, raw} <- parse_args(rest),
         msg = NewMessage.from_raw(raw, flags: flags, internal_date: date),
         quota = Directory.quota(s.account.id),
         {:ok, [uid]} <- Mailbox.append(s.account.id, name, [msg], quota: quota),
         {:ok, view} <- Mailbox.status(s.account.id, name) do
      Command.ok(s, "[APPENDUID #{view.uidvalidity} #{uid}] APPEND completed")
    else
      {:error, :no_such_folder} -> Command.no(s, "[TRYCREATE] No such folder")
      {:error, :over_quota} -> Command.over_quota(s, "APPEND")
      {:error, reason} when is_binary(reason) -> Command.bad(s, reason)
      _ -> Command.bad(s, "Invalid arguments")
    end
  end

  def handle(cmd, _args, s), do: Command.bad(s, "Invalid arguments for #{cmd}")

  # Optional flag list and date-time, then the message literal.
  @spec parse_args([Parser.token()]) ::
          {:ok, [binary], DateTime.t() | nil, binary} | {:error, binary}
  defp parse_args(tokens) do
    case Enum.reverse(tokens) do
      [{:string, raw} | opts] ->
        Enum.reduce_while(Enum.reverse(opts), {:ok, [], nil, raw}, &parse_option/2)

      _ ->
        {:error, "APPEND needs a message literal"}
    end
  end

  defp parse_option({:list, _} = flags, {:ok, _, date, raw}) do
    case Args.flags([flags]) do
      {:ok, flags} -> {:cont, {:ok, flags, date, raw}}
      {:error, _} = error -> {:halt, error}
    end
  end

  defp parse_option({:string, date}, {:ok, flags, _, raw}) do
    case Format.parse_datetime(date) do
      {:ok, dt} -> {:cont, {:ok, flags, dt, raw}}
      :error -> {:halt, {:error, "Invalid date-time"}}
    end
  end

  defp parse_option(_token, _acc), do: {:halt, {:error, "Invalid APPEND arguments"}}
end
