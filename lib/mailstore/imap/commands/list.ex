defmodule Mailstore.Imap.Commands.List do
  @moduledoc """
  LIST and LSUB: folder names matching a pattern (RFC 3501 6.3.8, 6.3.9).

  In a pattern `*` matches anything and `%` anything but the hierarchy separator "/".
  LIST shows `\\HasChildren` / `\\HasNoChildren` (RFC 3348) and the special-use
  attribute (RFC 6154).
  """
  @behaviour Mailstore.Imap.Command

  alias Mailstore.Core.FolderName
  alias Mailstore.Imap.{Args, Command, Format}
  alias Mailstore.Mailbox

  @impl true
  def handle(cmd, [ref, pattern], s) do
    with {:ok, ref} <- Args.astring(ref), {:ok, pattern} <- Args.astring(pattern) do
      out =
        cond do
          # An empty pattern asks only for the hierarchy separator.
          pattern == "" -> [~s{* }, cmd, ~s{ (\\Noselect) "/" ""\r\n}]
          cmd == "LSUB" -> lsub(s, ref <> pattern)
          true -> list(s, ref <> pattern)
        end

      Command.ok(s, "#{cmd} completed", out)
    else
      _ -> Command.bad(s, "Invalid arguments")
    end
  end

  def handle(cmd, _args, s), do: Command.bad(s, "Invalid arguments for #{cmd}")

  defp list(s, pattern) do
    regex = pattern_regex(pattern)
    folders = Mailbox.list_folders(s.account.tenant_id, s.account.id)
    # Every name that has a folder below it: one pass, not one per folder.
    parents =
      MapSet.new(folders, & &1.name) |> Enum.flat_map(&FolderName.parents/1) |> MapSet.new()

    for f <- folders,
        Regex.match?(regex, f.name) or (f.name == "INBOX" and Regex.match?(regex, "inbox")) do
      children = if f.name in parents, do: "\\HasChildren", else: "\\HasNoChildren"
      attrs = Enum.reject([children, f.special_use], &is_nil/1)
      ["* LIST (", Enum.join(attrs, " "), ~s{) "/" }, Format.string(f.name), "\r\n"]
    end
  end

  # Subscribed folders. With "%", a folder that is not subscribed but has a subscribed
  # folder below it is listed as \Noselect (RFC 3501 6.3.9).
  defp lsub(s, pattern) do
    regex = pattern_regex(pattern)
    folders = Mailbox.list_folders(s.account.tenant_id, s.account.id)
    subscribed = MapSet.new(for f <- folders, f.subscribed, do: f.name)

    candidates =
      if String.contains?(pattern, "*"),
        do: subscribed,
        else: subscribed |> Enum.flat_map(&(FolderName.parents(&1) ++ [&1])) |> Enum.uniq()

    for name <- Enum.sort(candidates), Regex.match?(regex, name) do
      attrs = if name in subscribed, do: "", else: "\\Noselect"
      ["* LSUB (", attrs, ~s{) "/" }, Format.string(name), "\r\n"]
    end
  end

  # INBOX is case-insensitive.
  defp pattern_regex(pattern) do
    body =
      pattern
      |> Regex.escape()
      |> String.replace("\\*", ".*")
      |> String.replace("%", "[^/]*")

    Regex.compile!("^" <> body <> "$", if(String.upcase(pattern) == "INBOX", do: "i", else: ""))
  end
end
