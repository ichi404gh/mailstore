defmodule Mailstore.Imap.Args do
  @moduledoc """
  Decoding command arguments shared by several commands: astrings, message sets
  and flag lists. Input is the token list from `Mailstore.Imap.Parser`.
  """
  alias Mailstore.Core.UidMap
  alias Mailstore.Imap.{Parser, SequenceSet}

  @doc "An astring (atom or string token) as a binary."
  @spec astring(Parser.token()) :: {:ok, binary} | :error
  def astring({:atom, a}), do: {:ok, a}
  def astring({:string, s}), do: {:ok, s}
  def astring(_), do: :error

  @doc """
  The UIDs a message set names: a UID set (`uid?`) or sequence numbers, resolved
  against the session's view of the folder. Numbers the view does not have are left out.
  """
  @spec uids(Parser.token(), UidMap.t(), uid? :: boolean) :: {:ok, [pos_integer]} | :error
  def uids({:atom, raw}, map, uid?) do
    with {:ok, set} <- SequenceSet.parse(raw) do
      uids =
        if uid?,
          do: SequenceSet.uids(set, map),
          else: set |> SequenceSet.seqs(UidMap.size(map)) |> Enum.map(&UidMap.uid(map, &1))

      {:ok, uids}
    end
  end

  def uids(_token, _map, _uid?), do: :error

  @doc "A flag list, parenthesized or not: `(\\Seen $Work)` or `\\Seen $Work`."
  @spec flags([Parser.token()]) :: {:ok, [binary]} | {:error, binary}
  def flags([{:list, flags}]), do: flags(flags)

  def flags(flags) do
    if Enum.all?(flags, &match?({:atom, _}, &1)),
      do: {:ok, for({:atom, f} <- flags, do: f)},
      else: {:error, "Invalid flags"}
  end
end
