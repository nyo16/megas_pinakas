import Config

# Production configuration
# Uses real Google Cloud BigTable - no emulator config

# Authentication: configure Goth. Set this to the name of the Goth process in
# your own supervision tree — see the "Production with Goth Authentication"
# section of the README.
#
# Without it, MegasPinakas has no token source in production. The gcloud CLI
# fallback is deliberately DISABLED in production builds: it spawns a
# subprocess per token refresh (measured at 0.85-1.11 s) and requires an
# interactive gcloud login, neither of which belongs in a deployed release.
#
#     config :megas_pinakas, :goth, MyApp.Goth
#
# Prefer setting this in config/runtime.exs so it is read at boot rather than
# baked in at build time.

# Connection pool settings for production
config :megas_pinakas, :default_pool_size, 10

# Custom GrpcConnectionPool TLS configuration belongs in config/runtime.exs
# (not compile-time config/prod.exs), because TLS hostname-check match functions
# cannot be serialized into a Mix release sys.config and :public_key.cacerts_get/0
# should load the runtime host's CA store. Example for config/runtime.exs:
#
#   config :megas_pinakas, GrpcConnectionPool,
#     endpoint: [
#       type: :production,
#       host: "bigtable.googleapis.com",
#       port: 443,
#       ssl: GrpcConnectionPool.Config.default_production_ssl()
#     ],
#     pool: [size: 10],
#     connection: [
#       keepalive: 30_000,
#       ping_interval: 25_000
#     ]
#
# The Admin API pool (MegasPinakas.AdminConnectionPool, bigtableadmin.googleapis.com)
# inherits TLS, connection, interceptor, and pool settings from this key when set
# (overriding only endpoint.host and pool.name).

# Logger configuration
config :logger, level: :info
