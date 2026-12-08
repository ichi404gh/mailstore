defmodule Mailstore.Outbound.SRS do
  @moduledoc """
  Sender Rewriting Scheme for forwards (the format of libsrs2): the envelope sender of
  a forward becomes an address of our own domain that encodes the original one, so
  that the relay's bounces come back to us instead of to whoever the original sender
  claimed to be (backscatter), and SPF at the target checks our domain.

      bob@example.org       -> SRS0=HHHH=TT=example.org=bob@fwd.example
      SRS0=...@other.fwd    -> SRS1=HHHH=other.fwd==...@fwd.example

  `HHHH` is an HMAC-SHA1 of the rest under `secret` (the first 4 base64 characters),
  `TT` the day modulo 1024 in base32. An empty sender (a bounce) stays empty.

  Off unless `config :mailstore, :outbound, srs: [domain: ..., secret: ...]`. Turning
  it on needs SPF for `domain` allowing the relay, and an MX for it whose SMTP layer
  accepts mail to these addresses (bounces): nothing here reverses them.
  """

  @base32 ~c"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567"

  @doc """
  The envelope sender for a forward of mail from `sender`, with `config` (`domain`,
  `secret`) or as it is when SRS is off (`nil`). `now` sets the timestamp.
  """
  @spec rewrite(String.t() | nil, keyword | nil, DateTime.t()) :: String.t() | nil
  def rewrite(sender, config, now \\ DateTime.utc_now())

  def rewrite(sender, nil, _now), do: sender
  def rewrite(nil, _config, _now), do: nil
  def rewrite("", _config, _now), do: ""

  def rewrite(sender, config, now) do
    domain = Keyword.fetch!(config, :domain)
    secret = Keyword.fetch!(config, :secret)

    case String.split(sender, "@") do
      [local, host] when local != "" and host != "" ->
        local_part(local, host, secret, now) <> "@" <> domain

      _ ->
        sender
    end
  end

  defp local_part(local, host, secret, now) do
    case local do
      # Forwarded once already: keep the first forwarder and what it encoded.
      <<srs::binary-4, sep, rest::binary>> when sep in [?=, ?+, ?-] ->
        case String.upcase(srs) do
          "SRS0" -> srs1(host, "=" <> rest, secret)
          "SRS1" -> resign(local, rest, secret)
          _ -> srs0(local, host, secret, now)
        end

      _ ->
        srs0(local, host, secret, now)
    end
  end

  defp srs0(local, host, secret, now) do
    ts = timestamp(now)
    "SRS0=" <> hash(secret, [ts, host, local]) <> "=" <> ts <> "=" <> host <> "=" <> local
  end

  defp srs1(host, user, secret),
    do: "SRS1=" <> hash(secret, [host, user]) <> "=" <> host <> "=" <> user

  # SRS1=HASH=host==rest: sign the first forwarder's host and the rest with our secret.
  defp resign(local, rest, secret) do
    with [_hash, after_hash] <- String.split(rest, "=", parts: 2),
         [host, user] when host != "" <- String.split(after_hash, "=", parts: 2) do
      srs1(host, user, secret)
    else
      _ -> local
    end
  end

  defp timestamp(now) do
    day = rem(div(DateTime.to_unix(now), 86_400), 1024)
    <<Enum.at(@base32, div(day, 32)), Enum.at(@base32, rem(day, 32))>>
  end

  defp hash(secret, parts) do
    :crypto.mac(:hmac, :sha, secret, parts |> IO.iodata_to_binary() |> String.downcase())
    |> Base.encode64()
    |> binary_part(0, 4)
  end
end
