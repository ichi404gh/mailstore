defmodule Mailstore.Outbound.SRSTest do
  @moduledoc "SRS addresses for the envelope sender of forwards (libsrs2 format)."
  use ExUnit.Case, async: true
  alias Mailstore.Outbound.SRS

  @config [domain: "fwd.example", secret: "0123456789abcdef"]
  @now ~U[2026-12-08 12:00:00Z]

  test "SRS0 encodes the original address, signed and timestamped" do
    srs = SRS.rewrite("bob@example.org", @config, @now)
    assert [_, hash, ts] = Regex.run(~r/\ASRS0=(.{4})=(..)=example\.org=bob@fwd\.example\z/, srs)

    # Day number modulo 1024 in base32.
    day = rem(div(DateTime.to_unix(@now), 86_400), 1024)
    alphabet = ~c"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567"
    assert ts == <<Enum.at(alphabet, div(day, 32)), Enum.at(alphabet, rem(day, 32))>>

    expected =
      :crypto.mac(:hmac, :sha, "0123456789abcdef", String.downcase(ts <> "example.org" <> "bob"))
      |> Base.encode64()
      |> binary_part(0, 4)

    assert hash == expected
    # Another secret, another hash; the same input, the same address.
    refute SRS.rewrite(
             "bob@example.org",
             Keyword.put(@config, :secret, "x" <> "0123456789abcdef"),
             @now
           ) ==
             srs

    assert SRS.rewrite("bob@example.org", @config, @now) == srs
  end

  test "an address forwarded before keeps its first forwarder: SRS0 becomes SRS1, SRS1 is re-signed" do
    assert "SRS1=" <> <<_::binary-4>> <> "=first.example==HHHH=TT=example.org=bob@fwd.example" =
             SRS.rewrite("SRS0=HHHH=TT=example.org=bob@first.example", @config, @now)

    assert "SRS1=" <> <<_::binary-4>> <> "=first.example==HHHH=TT=example.org=bob@fwd.example" =
             SRS.rewrite(
               "SRS1=XXXX=first.example==HHHH=TT=example.org=bob@second.example",
               @config,
               @now
             )
  end

  test "an empty sender (a bounce), no sender, and SRS off leave it as it is" do
    assert SRS.rewrite("", @config, @now) == ""
    assert SRS.rewrite(nil, @config, @now) == nil
    assert SRS.rewrite("bob@example.org", nil, @now) == "bob@example.org"
    assert SRS.rewrite("no-at-sign", @config, @now) == "no-at-sign"
  end
end
