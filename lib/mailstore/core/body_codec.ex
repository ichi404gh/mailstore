defmodule Mailstore.Core.BodyCodec do
  @moduledoc """
  Body compression. zstd ships with OTP 28+. Next step: per-class trained
  dictionaries (warmup texts are near-identical, small messages gain 3-5x).
  """
  @raw 0
  @zstd 1
  @min_size 256

  @typedoc "Codec id, stored in `message_bodies.codec`: 0 raw, 1 zstd."
  @type codec :: 0 | 1

  @typedoc "A body as stored: `{codec, data}`."
  @type encoded :: {codec, binary}

  @doc """
  Compresses a raw message. Bodies under 256 bytes, and those zstd does not make
  smaller, are kept raw.

      iex> Mailstore.Core.BodyCodec.encode("tiny")
      {0, "tiny"}
  """
  @spec encode(binary) :: encoded
  def encode(raw) when byte_size(raw) < @min_size, do: {@raw, raw}

  def encode(raw) do
    compressed = raw |> :zstd.compress() |> IO.iodata_to_binary()
    if byte_size(compressed) < byte_size(raw), do: {@zstd, compressed}, else: {@raw, raw}
  end

  @doc "The raw bytes of a stored body, the inverse of `encode/1`."
  @spec decode(codec, binary) :: binary
  def decode(@raw, data), do: data
  def decode(@zstd, data), do: data |> :zstd.decompress() |> IO.iodata_to_binary()
end
