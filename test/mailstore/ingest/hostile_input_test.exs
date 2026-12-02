defmodule Mailstore.Ingest.HostileInputTest do
  @moduledoc """
  Messages any sender can make, on the path every inbound message takes (MIME
  structure, delivery rules, forward records): work stays linear, nothing a sender
  writes makes the message unstorable or unforwardable.
  """
  use ExUnit.Case, async: true

  alias Mailstore.Core.{Mime, Rules}
  alias Mailstore.Outbound
  alias Mailstore.Outbound.Kafka.Record

  defp nodes(node),
    do: 1 + Enum.sum_by(node["c"] || [], &nodes/1) + if(node["m"], do: nodes(node["m"]), else: 0)

  # Every node with a line count, and the count done the slow way.
  defp line_counts(raw, node) do
    own =
      if node["n"],
        do: [{node["n"], length(:binary.matches(Mime.slice(raw, node["b"]), "\n"))}],
        else: []

    children = Enum.flat_map(node["c"] || [], &line_counts(raw, &1))
    inner = if node["m"], do: line_counts(raw, node["m"]), else: []
    own ++ children ++ inner
  end

  describe "MIME structure" do
    test "line counts of nested parts are right across block boundaries" do
      # Lines of varying length, so part boundaries fall anywhere in a 64 KiB block.
      text = for(i <- 1..40_000, into: "", do: String.duplicate("x", rem(i * 7, 23)) <> "\n")
      level = fn inner -> "Content-Type: message/rfc822\r\n\r\nSubject: s\r\n" <> inner end

      mixed =
        "Content-Type: multipart/mixed; boundary=b\r\n\r\n--b\r\n\r\n" <>
          text <> "\r\n--b\r\n" <> level.(level.("\r\n" <> text)) <> "\r\n--b--\r\n"

      raw = "Subject: top\r\n" <> level.(mixed)
      counts = line_counts(raw, Mime.parse(raw))

      assert length(counts) >= 5
      for {fast, slow} <- counts, do: assert(fast == slow)
    end

    test "deeply nested message/rfc822 parts cost one pass over the message" do
      body = String.duplicate("\n", 4_000_000)

      raw =
        Enum.reduce(1..30, body, fn _, inner -> "Content-Type: message/rfc822\n\n" <> inner end)

      {us, tree} = :timer.tc(fn -> Mime.parse(raw) end)
      # The body's LFs and those of the 29 inner headers.
      assert tree["n"] == 4_000_000 + 29 * 2
      # Counting each level again (as before) took over 10 s and gigabytes.
      assert us < 3_000_000
    end

    test "the part limit holds for the whole tree, not each level" do
      # Each level: the next level, then 998 one-line parts. Before, every level kept
      # its siblings once the limit was reached: ~30 000 nodes.
      raw =
        Enum.reduce(30..1//-1, "x", fn i, inner ->
          b = "b#{i}"
          tiny = String.duplicate("--#{b}\r\n\r\nx\r\n", 998)

          "Content-Type: multipart/mixed; boundary=#{b}\r\n\r\n--#{b}\r\n" <>
            inner <> "\r\n" <> tiny <> "--#{b}--\r\n"
        end)

      assert nodes(Mime.parse(raw)) <= 1000 + 32
    end

    test "a NUL from a %00 in a parameter is dropped (Postgres refuses it)" do
      raw = "Content-Type: application/octet-stream; name*=utf-8''a%00b\r\n\r\nx"
      assert [["name", "ab"]] = Mime.parse(raw)["p"]
    end
  end

  describe "delivery rules" do
    test "the From address is found in linear time" do
      from = String.duplicate("<@", 100_000) <> ">x"
      raw = "From: #{from}\r\nSubject: s\r\n\r\nbody\r\n"
      {us, out} = :timer.tc(fn -> Rules.evaluate([], raw) end)
      assert out.keep == raw
      # The old pattern took 93 s at 3 000 repetitions and raised beyond.
      assert us < 1_000_000
    end

    test "${from_address} is the address in the last angle brackets" do
      {:ok, rule} =
        Rules.compile(%{
          "name" => "fw",
          "stage" => "forward",
          "position" => 0,
          "actions" => [%{"forward" => %{"headers" => [["X-From", "${from_address}"]]}}]
        })

      fwd = [%{target: {:account, 7, 1}, mode: "copy"}]

      for {from, expected} <- [
            {~s("Ann <a>" <ann@example.org>), "ann@example.org"},
            {"Ann <ann@example.org>  ", "ann@example.org"},
            {"ann@example.org", "ann@example.org"}
          ] do
        out = Rules.evaluate([rule], "From: #{from}\r\n\r\nx", forwardings: fwd)
        assert [{_, "X-From: " <> rest}] = out.copies
        assert String.starts_with?(rest, expected <> "\r\n")
      end
    end
  end

  describe "forward records" do
    defp forward(raw) do
      Outbound.new(%{
        account_id: 1,
        tenant_id: 1,
        delivery_key: "k",
        rcpt: "bob@acme.test",
        target: "crm@partner.example",
        raw: raw,
        class: :other
      })
    end

    test "a subject in a charset we do not convert still makes valid JSON" do
      # "Привет" in windows-1251 and in koi8-r, as RFC 2047 words.
      for word <- ["=?windows-1251?B?z/Do4uXy?=", "=?koi8-r?B?8NLJ18XU?="] do
        raw = "From: a@example.org\r\nSubject: #{word}\r\n\r\nbody\r\n"
        record = Record.build(forward(raw), "relay", DateTime.utc_now())
        assert String.valid?(record.subject)
        assert {:ok, _} = Jason.encode(record)
      end
    end
  end
end
