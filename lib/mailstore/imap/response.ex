defmodule Mailstore.Imap.Response do
  @moduledoc """
  Untagged server responses (RFC 3501 7) as iodata, each ending in CRLF.

  Data items inside them (strings, flag lists, dates, ENVELOPE) are rendered by
  `Mailstore.Imap.Format`; FETCH responses with message data by `Mailstore.Imap.Fetch`.
  """
  alias Mailstore.Imap.Format

  @capabilities "IMAP4rev1 LITERAL+ IDLE UIDPLUS MOVE NAMESPACE ID ENABLE UNSELECT SPECIAL-USE CHILDREN"
  @system_flags ~w(\\Answered \\Flagged \\Deleted \\Seen \\Draft)

  @doc "The CAPABILITY list advertised in the greeting, after LOGIN and on request."
  @spec capabilities() :: String.t()
  def capabilities, do: @capabilities

  @doc "Flags every folder supports, before its keywords."
  @spec system_flags() :: [String.t()]
  def system_flags, do: @system_flags

  @doc "`* CAPABILITY ...`"
  @spec capability() :: iodata
  def capability, do: ["* CAPABILITY ", @capabilities, "\r\n"]

  @doc "`* OK <text>`, typically with a response code such as `[UIDNEXT 5]`."
  @spec ok(iodata) :: iodata
  def ok(text), do: ["* OK ", text, "\r\n"]

  @doc "`* BYE <text>`: the server is closing the connection."
  @spec bye(iodata) :: iodata
  def bye(text), do: ["* BYE ", text, "\r\n"]

  @doc "`* <n> EXISTS`: the folder now has `n` messages."
  @spec exists(non_neg_integer) :: iodata
  def exists(count), do: ["* ", Integer.to_string(count), " EXISTS\r\n"]

  @doc "`* <n> RECENT`"
  @spec recent(non_neg_integer) :: iodata
  def recent(count), do: ["* ", Integer.to_string(count), " RECENT\r\n"]

  @doc "`* <seq> EXPUNGE`, one line per sequence number, in the given order."
  @spec expunge([pos_integer]) :: iodata
  def expunge(seqs), do: for(seq <- seqs, do: ["* ", Integer.to_string(seq), " EXPUNGE\r\n"])

  @doc "`* FLAGS (...)` and `* OK [PERMANENTFLAGS (...)]` for these keywords."
  @spec flags([String.t()], read_only :: boolean) :: iodata
  def flags(keywords, read_only) do
    flags = @system_flags ++ Enum.sort(keywords)
    permanent = if read_only, do: [], else: flags ++ ["\\*"]

    [
      ["* FLAGS ", Format.flags(flags), "\r\n"],
      ok(["[PERMANENTFLAGS ", Format.flags(permanent), "] Flags permitted"])
    ]
  end

  @doc "`* <seq> FETCH (UID <uid> FLAGS (...))`: an unsolicited flag change."
  @spec fetch_flags(pos_integer, pos_integer, [String.t()]) :: iodata
  def fetch_flags(seq, uid, flags) do
    [
      "* ",
      Integer.to_string(seq),
      " FETCH (UID ",
      Integer.to_string(uid),
      " FLAGS ",
      Format.flags(flags),
      ")\r\n"
    ]
  end

  @doc "`* SEARCH <n> ...`"
  @spec search([pos_integer]) :: iodata
  def search(numbers), do: ["* SEARCH", Enum.map(numbers, &[" ", Integer.to_string(&1)]), "\r\n"]
end
