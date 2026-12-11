import Config

# Runtime configuration for this repository (note: Hex packages exclude config/,
# so downstream applications consuming MegasPinakas as a dependency must set
# :goth and :default_pool_size in their own config/runtime.exs).
#
# BIGTABLE_EMULATOR_HOST needs no entry here: MegasPinakas.Config reads it at
# runtime (see `MegasPinakas.Config.emulator_endpoint/0`) and it takes
# precedence over any `:emulator` or `GrpcConnectionPool` app config.

if config_env() == :prod do
  # Optional: Configure Goth for authentication. Goth is an optional dependency
  # of MegasPinakas — add {:goth, "~> 1.4"} to your own deps and start a Goth
  # process under this Elixir module name in your supervision tree.
  if goth_name = System.get_env("MEGAS_PINAKAS_GOTH_NAME") do
    trimmed = String.trim(goth_name)
    normalized = String.replace_prefix(trimmed, "Elixir.", "")

    unless Regex.match?(~r/\A[A-Z][A-Za-z0-9_]*(\.[A-Z][A-Za-z0-9_]*)*\z/, normalized) do
      raise ArgumentError,
            "MEGAS_PINAKAS_GOTH_NAME must be a valid Elixir module name (e.g. MyApp.Goth), " <>
              "got: #{inspect(goth_name)}"
    end

    config :megas_pinakas, :goth, Module.concat([normalized])
  end

  # Pool size from environment
  if pool_size = System.get_env("MEGAS_PINAKAS_POOL_SIZE") do
    case Integer.parse(String.trim(pool_size)) do
      {size, ""} when size > 0 ->
        config :megas_pinakas, :default_pool_size, size

      _ ->
        raise ArgumentError,
              "MEGAS_PINAKAS_POOL_SIZE must be a positive integer, got: #{inspect(pool_size)}"
    end
  end
end
