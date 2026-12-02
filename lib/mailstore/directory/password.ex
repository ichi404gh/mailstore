defmodule Mailstore.Directory.Password do
  @moduledoc """
  Password hashes in Dovecot-style `{SCHEME}` notation.

  Only PBKDF2-SHA256 for now. Importing accounts from an existing mail server needs its
  scheme (SHA512-CRYPT / BLF-CRYPT) added here.

  Polling clients log in often, so the IMAP layer caches successful verifications
  (`Mailstore.Directory.Cache`) instead of re-hashing each time.
  """
  @scheme "{PBKDF2-SHA256}"

  @doc """
  Hash `password` with a fresh salt: `{PBKDF2-SHA256}iterations$salt$key` (base64).
  `iterations` defaults to `config :mailstore, :pbkdf2_iterations` (100 000).
  """
  @spec hash(String.t(), pos_integer | nil) :: String.t()
  def hash(password, iterations \\ nil) when is_binary(password) do
    iterations = iterations || Application.get_env(:mailstore, :pbkdf2_iterations, 100_000)
    salt = :crypto.strong_rand_bytes(16)
    dk = :crypto.pbkdf2_hmac(:sha256, password, salt, iterations, 32)
    "#{@scheme}#{iterations}$#{Base.encode64(salt)}$#{Base.encode64(dk)}"
  end

  # A stored hash outside these bounds is corrupt (or planted): with 0 iterations
  # :crypto raises, and a huge count would burn a scheduler on every LOGIN.
  @min_iterations 1_000
  @max_iterations 10_000_000
  @min_key_bytes 16

  @doc """
  Whether `password` matches `hash`. A malformed hash, an unknown scheme or no hash
  (nil: an account without a password) is `false`, and so is a hash whose iteration
  count or key length is out of bounds.
  """
  @spec verify(String.t() | nil, String.t()) :: boolean
  def verify(@scheme <> rest, password) when is_binary(password) do
    with [iter, salt, dk] <- String.split(rest, "$"),
         {iterations, ""} when iterations in @min_iterations..@max_iterations <-
           Integer.parse(iter),
         {:ok, salt} <- Base.decode64(salt),
         {:ok, dk} when byte_size(dk) >= @min_key_bytes <- Base.decode64(dk) do
      :crypto.hash_equals(
        dk,
        :crypto.pbkdf2_hmac(:sha256, password, salt, iterations, byte_size(dk))
      )
    else
      _ -> false
    end
  end

  def verify(_hash, _password), do: false
end
