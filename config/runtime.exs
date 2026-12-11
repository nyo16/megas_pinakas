import Config

# Runtime configuration
# These settings can be overridden by environment variables at runtime.
#
# BIGTABLE_EMULATOR_HOST needs no entry here: MegasPinakas.Config reads it at
# runtime (see `MegasPinakas.Config.emulator_endpoint/0`) and it takes
# precedence over any `:emulator` app config.

if config_env() == :prod do
  # Optional: Configure Goth for authentication. Goth is an optional dependency
  # of MegasPinakas — add {:goth, "~> 1.4"} to your own deps and start a Goth
  # process under this name in your supervision tree.
  if goth_name = System.get_env("MEGAS_PINAKAS_GOTH_NAME") do
    goth_name = String.trim(goth_name)

    module_name =
      case goth_name do
        "" ->
          raise ArgumentError, "MEGAS_PINAKAS_GOTH_NAME must not be empty"

        "Elixir." <> "" ->
          raise ArgumentError, "MEGAS_PINAKAS_GOTH_NAME must not be empty"

        "Elixir." <> rest ->
          Module.concat([rest])

        name ->
          Module.concat([name])
      end

    config :megas_pinakas, :goth, module_name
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
