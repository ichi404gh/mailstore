defmodule Mailstore.Imap.LimitsTest do
  @moduledoc """
  Size and rate limits against hostile clients: command and literal caps before and
  after LOGIN, tokenizer restrictions, telemetry names, LOGIN throttling, keyword
  validation, FETCH item caps, message sets and batched FETCH/SEARCH.
  """
  use Mailstore.DataCase, async: false
  import ExUnit.CaptureLog

  alias Mailstore.Core.NewMessage
  alias Mailstore.Directory.{HashGate, Password}
  alias Mailstore.Imap
  alias Mailstore.Imap.{Args, Batching, Fetch, Format, Framing, LoginGuard, Parser, SequenceSet}
  alias Mailstore.Imap.Session
  alias Mailstore.Mailbox
  alias Mailstore.Telemetry.CommandStats

  setup do
    %{account: account_fixture("bob@acme.test", password: "secret")}
  end

  defp cmd(s, line) do
    {out, s} = Session.handle_command(line <> "\r\n", s)
    {IO.iodata_to_binary(out), s}
  end

  defp login(opts \\ []) do
    {"a0 OK" <> _, s} = cmd(Session.new(opts), "a0 LOGIN bob@acme.test secret")
    s
  end

  describe "framing" do
    test "before LOGIN: small literals and commands only" do
      f = Framing.new()

      assert {:too_big, "a1 LOGIN {9000}\r\n", "b NOOP\r\n", f} =
               Framing.next("a1 LOGIN {9000}\r\nb NOOP\r\n", f)

      assert {:command, "b NOOP\r\n", "", _} = Framing.next("b NOOP\r\n", f)
      assert {:error, "Literal too large"} = Framing.next("a1 LOGIN {9000+}\r\n", f)
      assert {:error, "Line too long"} = Framing.next(String.duplicate("a", 70_000), f)

      # Literals that fit one by one, but not together.
      chained = "a NOOP" <> String.duplicate(" {8000+}\r\n" <> String.duplicate("x", 8000), 9)
      assert {:error, "Literal too large"} = Framing.next(chained, f)
    end

    test "after LOGIN: a message-sized literal, but one per command" do
      f = Framing.new(:authenticated)
      mib = 1024 * 1024
      literal = "a APPEND INBOX {#{mib}+}\r\n" <> :binary.copy("x", mib)
      assert {:command, _, "", _} = Framing.next(literal <> "\r\n", f)

      imap = Application.get_env(:mailstore, :imap)
      Application.put_env(:mailstore, :imap, Keyword.put(imap, :max_literal, 1000))
      on_exit(fn -> Application.put_env(:mailstore, :imap, imap) end)

      # 1000 bytes each, but the command may only be 1000 + 64 KiB in all.
      chained = "a NOOP" <> String.duplicate(" {1000+}\r\n" <> :binary.copy("x", 1000), 70)
      assert {:error, "Literal too large"} = Framing.next(chained, Framing.new(:authenticated))
    end

    test "a refused literal does not end the connection" do
      {:ok, sock} = :gen_tcp.connect(~c"127.0.0.1", Imap.port(), [:binary, active: false])
      assert {:ok, "* OK" <> _} = :gen_tcp.recv(sock, 0, 2_000)
      :ok = :gen_tcp.send(sock, "a1 LOGIN {100000}\r\n")
      assert {:ok, "a1 NO [TOOBIG] Literal too large\r\n"} = :gen_tcp.recv(sock, 0, 2_000)
      :ok = :gen_tcp.send(sock, "a2 NOOP\r\n")
      assert {:ok, "a2 OK NOOP completed\r\n"} = :gen_tcp.recv(sock, 0, 2_000)
      :ok = :gen_tcp.send(sock, "a3 LOGIN {100000+}\r\n")
      assert {:ok, "* BAD Literal too large\r\n"} = :gen_tcp.recv(sock, 0, 2_000)
      assert {:error, :closed} = :gen_tcp.recv(sock, 0, 2_000)
    end
  end

  describe "tokenizer" do
    test "quoted strings: escapes, no CR or LF" do
      assert {:ok, [{:string, ~s(a "b" \\c)}]} = Parser.tokenize(~S("a \"b\" \\c"))
      assert {:error, "CR or LF in a quoted string"} = Parser.tokenize("\"a\r\nb\"")
      assert {:error, "Unterminated quoted string"} = Parser.tokenize("\"abc")
      long = String.duplicate("x", 100_000)
      assert {:ok, [{:string, ^long}]} = Parser.tokenize(~s("#{long}"))
    end

    test "brackets group only after BODY / BODY.PEEK, and never across CR/LF" do
      assert {:ok, [{:atom, "BODY.PEEK[HEADER.FIELDS (A B)]<0.10>"}]} =
               Parser.tokenize("BODY.PEEK[HEADER.FIELDS (A B)]<0.10>")

      assert {:ok, [{:atom, "x[a"}, {:atom, "b]"}]} = Parser.tokenize("x[a b]")
      assert {:error, _} = Parser.tokenize("BODY[{3+}\r\nabc]")
    end
  end

  describe "session" do
    test "unknown command names are counted as UNKNOWN" do
      name = "X" <> Base.encode16(:crypto.strong_rand_bytes(8))
      {_, _} = cmd(Session.new(), "a1 #{name}")
      stats = CommandStats.summary()
      assert Map.has_key?(stats, {"UNKNOWN", :bad})
      refute Enum.any?(Map.keys(stats), fn {command, _} -> command == name end)
    end

    test "a client gets 20 commands to log in" do
      s = Enum.reduce(1..20, Session.new(), fn i, s -> elem(cmd(s, "a#{i} NOOP"), 1) end)
      {out, s} = cmd(s, "b LOGIN bob@acme.test secret")
      assert out == "* BYE Too many commands without login\r\n"
      assert Session.logout?(s)
    end
  end

  describe "LOGIN throttling" do
    test "the third failure on a connection ends it; the password is not logged" do
      log =
        capture_log(fn ->
          {out, s} = cmd(Session.new(client: {192, 0, 2, 7}), "a1 LOGIN bob@acme.test hunter2")
          assert out =~ "a1 NO [AUTHENTICATIONFAILED]"
          {_, s} = cmd(s, "a2 LOGIN bob@acme.test hunter2")
          {out, s} = cmd(s, "a3 LOGIN bob@acme.test hunter2")
          assert out =~ "* BYE Too many failed logins" and out =~ "a3 NO"
          assert Session.logout?(s)
        end)

      assert log =~ ~s{IMAP LOGIN failed (invalid_credentials) for "bob@acme.test" from 192.0.2.7}
      refute log =~ "hunter2"
    end

    test "too many failures for a name block LOGIN for it, not for its address" do
      config = Application.get_env(:mailstore, :login_guard, [])
      Application.put_env(:mailstore, :login_guard, max_per_user: 2)
      on_exit(fn -> Application.put_env(:mailstore, :login_guard, config) end)
      account_fixture("carol@acme.test", password: "secret")
      ip = {198, 51, 100, 9}

      capture_log(fn ->
        for _ <- 1..2, do: cmd(Session.new(client: ip), "a LOGIN carol@acme.test wrong")
        # Even the right password is refused now.
        {out, _} = cmd(Session.new(), "a LOGIN Carol@acme.test secret")
        assert out =~ "a NO [UNAVAILABLE] Too many failed logins"

        # Many failing names from one address (a poller with stale passwords) do not
        # lock out the others it logs in to.
        for i <- 1..50, do: cmd(Session.new(client: ip), "a LOGIN nobody#{i}@acme.test x")
        {out, _} = cmd(Session.new(client: ip), "a LOGIN bob@acme.test secret")
        assert out =~ "a OK"
      end)

      assert :ok = LoginGuard.check("dave@acme.test")
    end

    test "a corrupt stored hash is a mismatch, not a crash" do
      assert Password.verify("{PBKDF2-SHA256}0$c2FsdHNhbHQ=$a2V5a2V5a2V5a2V5a2V5a2V5", "pw") ==
               false

      assert Password.verify("{PBKDF2-SHA256}100000$c2FsdA==$c2hvcnQ=", "pw") == false
    end

    test "the hash gate queues callers beyond its limit and turns away more" do
      {:ok, gate} = HashGate.start_link(name: nil, concurrency: 1, queue: 1)
      parent = self()

      hold = fn ->
        HashGate.run(
          fn ->
            send(parent, {:holding, self()})
            receive do: (:go -> :done)
          end,
          gate
        )
      end

      first = Task.async(hold)
      assert_receive {:holding, holder}
      second = Task.async(hold)
      Process.sleep(50)
      assert {:error, :busy} = HashGate.run(fn -> :never end, gate)
      send(holder, :go)
      assert {:ok, :done} = Task.await(first)
      assert_receive {:holding, next}
      send(next, :go)
      assert {:ok, :done} = Task.await(second)
    end
  end

  describe "keywords and quoting" do
    test "only atoms are stored as keywords" do
      assert {:ok, ["\\Seen", "$Work"]} =
               Args.flags([{:list, [{:atom, "\\Seen"}, {:atom, "$Work"}]}])

      for bad <- ["x[{3+}\r\n\r\n* ]", "foo]", "a%", "a\"b", String.duplicate("k", 129), "ключ"] do
        assert {:error, _} = Args.flags([{:atom, bad}]), bad
      end

      assert {:error, "Too many flags"} = Args.flags(for i <- 1..65, do: {:atom, "k#{i}"})

      s = login()
      {_, s} = cmd(s, "s SELECT INBOX")
      {out, _} = cmd(s, "a STORE 1 +FLAGS (foo])")
      assert out =~ "a BAD"
    end

    test "a string ending in LF goes out as a literal" do
      assert IO.iodata_to_binary(Format.string("abc\n")) == "{4}\r\nabc\n"
      assert IO.iodata_to_binary(Format.string("abc")) == ~s("abc")
    end
  end

  describe "FETCH items" do
    test "repeated items are merged, too many are refused" do
      {:ok, items} =
        Fetch.parse([{:atom, "FLAGS"}, {:atom, "FLAGS"}, {:atom, "UID"}])

      assert items == [:flags, :uid]

      sections = for _ <- 1..50, do: {:atom, "BODY.PEEK[HEADER.FIELDS.NOT (A)]"}
      assert {:ok, [{:body, true, _, _, _}]} = Fetch.parse(sections)

      distinct = for i <- 1..9, do: {:atom, "BODY.PEEK[HEADER.FIELDS (X#{i})]"}
      assert {:error, "Too many body sections"} = Fetch.parse(distinct)
    end

    test "HEADER.FIELDS(.NOT) gives the same bytes as the line-list version" do
      pieces = [
        "From: a@x\r\n",
        "Subject: hi\n",
        " continued\r\n",
        "\tcontinued\n",
        "NoColon\r\n",
        " lead: x\r\n",
        "X-A: 1\r\n",
        "x-a : 2\n",
        "X-B: 3\r\r\n",
        "X-C:\r\n"
      ]

      :rand.seed(:exsss, {1, 2, 3})

      for _ <- 1..500 do
        header = for _ <- 1..:rand.uniform(12), into: "", do: Enum.random(pieces)
        raw = header <> Enum.random(["\r\nbody", "\nbody", ""])

        for kind <- [{:fields, ["x-a", "subject"]}, {:fields_not, ["x-a"]}, {:fields, []}] do
          assert Fetch.extract(raw, kind) == reference_fields(raw, kind), inspect({raw, kind})
        end
      end
    end

    test "body sections go out one by one, small items together", %{account: account} do
      # A 2 MiB header: each HEADER.FIELDS.NOT section is a fresh copy of it.
      pad = for i <- 1..32_768, into: "", do: "X-Pad-#{i}: #{String.duplicate("p", 48)}\r\n"
      raw = pad <> raw_message(subject: "big header")
      header = byte_size(pad)
      {:ok, _} = Mailbox.append(account.id, "INBOX", [NewMessage.from_raw(raw)])
      msgs = for i <- 1..300, do: new_message(subject: "small #{i}")
      {:ok, _} = Mailbox.append(account.id, "INBOX", msgs)

      parent = self()
      s = login(writer: fn out -> send(parent, {:out, IO.iodata_length(out)}) end)
      {_, s} = cmd(s, "s SELECT INBOX")

      sections = Enum.map_join(1..8, " ", &"BODY.PEEK[HEADER.FIELDS.NOT (X-Pad-#{&1})]")
      {out, s} = cmd(s, "f FETCH 1 (UID #{sections})")
      assert out =~ "f OK"
      sizes = chunk_sizes()
      # Every section is sent alone, none waits for the others.
      assert length(sizes) >= 8
      assert Enum.max(sizes) < header + 300 * 1024
      assert Enum.sum(sizes) > 8 * (header - 8 * 64)

      # 300 short lines: one write per batch of 200 rows, not one per message.
      {_, _} = cmd(s, "g FETCH 2:* (UID FLAGS BODY.PEEK[HEADER.FIELDS (SUBJECT)])")
      assert chunk_sizes() |> Enum.reject(&(&1 == 0)) |> length() == 2
    end
  end

  # The implementation before the single-pass one: a list of lines, grouped by field.
  defp reference_fields(raw, {kind, names}) do
    keep? = if kind == :fields, do: &(&1 in names), else: &(&1 not in names)

    header =
      case :binary.match(raw, ["\r\n\r\n", "\n\n"]) do
        {pos, len} -> binary_part(raw, 0, pos + len)
        :nomatch -> raw
      end

    header
    |> String.split(~r/\r?\n/)
    |> Enum.reject(&(&1 == ""))
    |> Enum.chunk_while(
      [],
      fn
        <<c, _::binary>> = line, acc when c in [?\s, ?\t] and acc != [] -> {:cont, [line | acc]}
        line, [] -> {:cont, [line]}
        line, acc -> {:cont, Enum.reverse(acc), [line]}
      end,
      fn
        [] -> {:cont, []}
        acc -> {:cont, Enum.reverse(acc), []}
      end
    )
    |> Enum.filter(fn [first | _] ->
      case :binary.split(first, ":") do
        [name, _] -> keep?.(name |> String.trim() |> String.downcase())
        _ -> false
      end
    end)
    |> Enum.map_join(fn lines -> Enum.map_join(lines, &(&1 <> "\r\n")) end)
    |> Kernel.<>("\r\n")
  end

  defp chunk_sizes(acc \\ []) do
    receive do
      {:out, n} -> chunk_sizes([n | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  describe "message sets" do
    test "overlapping ranges are merged before they are expanded" do
      assert SequenceSet.intervals([{1, 3}, {2, 5}, {7, 7}, {8, :star}, {12, 10}], 20) ==
               [{1, 5}, {7, 20}]

      {:ok, set} = SequenceSet.parse(Enum.map_join(1..5_000, ",", fn _ -> "1:*" end))
      {us, seqs} = :timer.tc(fn -> SequenceSet.seqs(set, 50_000) end)
      assert seqs == Enum.to_list(1..50_000)
      assert us < 1_000_000
      assert SequenceSet.member?([{5, :star}], 9, 9) and not SequenceSet.member?([{5, 7}], 8, 9)
    end
  end

  describe "batches" do
    test "body groups stay under the budget" do
      rows = for i <- 1..10, do: %{uid: i, size: 6 * 1024 * 1024}
      groups = Batching.body_groups(rows, fn _ -> true end)
      assert Enum.map(groups, &length/1) == [2, 2, 2, 2, 2]
      assert [_] = Batching.body_groups(rows, fn _ -> false end)
    end

    test "FETCH and SEARCH over more messages than a batch", %{account: account} do
      msgs = for i <- 1..450, do: new_message(subject: "msg #{i}", body: "word#{rem(i, 7)}")
      {:ok, _uids} = Mailbox.append(account.id, "INBOX", msgs)
      parent = self()
      s = login(writer: fn out -> send(parent, {:out, IO.iodata_to_binary(out)}) end)
      {_, s} = cmd(s, "s SELECT INBOX")

      {out, s} = cmd(s, "f FETCH 1:* (UID BODY.PEEK[HEADER.FIELDS (SUBJECT)])")
      assert out =~ "f OK FETCH completed"
      written = collect_output()
      lines = Regex.scan(~r/^\* (\d+) FETCH/m, written, capture: :all_but_first)
      assert Enum.map(lines, fn [n] -> String.to_integer(n) end) == Enum.to_list(1..450)
      assert written =~ "Subject: msg 450"

      {out, _} = cmd(s, "t SEARCH BODY word3")
      expected = for i <- 1..450, rem(i, 7) == 3, do: i
      assert out =~ "* SEARCH " <> Enum.join(expected, " ") <> "\r\n"
    end
  end

  defp collect_output(acc \\ "") do
    receive do
      {:out, out} -> collect_output(acc <> out)
    after
      0 -> acc
    end
  end
end
