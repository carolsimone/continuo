#!/usr/bin/env bash
# The warehouse engine of the local stack and the e2e suite. Source it: it
# exports
#   WAREHOUSE_ENGINE  postgres, trino or duckdb: the value the caller set, else
#                     the one .env holds, else postgres
#   WAREHOUSE_PORT    the host port the engine's server is published on, which
#                     a pod in kind reaches at the docker bridge's gateway
# scripts/setup.sh writes the engine into .env (warehouse_engine_env), so
# docker compose and every later script use the engine the stack was set up
# for. The three warehouses:
#   postgres  the database continuo_dbt of the compose Postgres
#   trino     Trino over Iceberg, the compose service seed-load-trino, its
#             tables in MinIO
#   duckdb    a DuckLake: its catalog is the database e2e_lake of the compose
#             Postgres, its tables are in MinIO

# The host port of seed-load-trino in an e2e stack. It is below Linux's
# ephemeral range, so no outgoing connection holds it when compose publishes it.
E2E_TRINO_HOST_PORT=28080

warehouse_engine_env_file="${WAREHOUSE_ENGINE_ENV_FILE:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)/.env}"
if [ -z "${WAREHOUSE_ENGINE:-}" ] && [ -r "$warehouse_engine_env_file" ]; then
  WAREHOUSE_ENGINE="$(sed -n 's/^WAREHOUSE_ENGINE=//p' "$warehouse_engine_env_file" | tail -1)"
fi
WAREHOUSE_ENGINE="${WAREHOUSE_ENGINE:-postgres}"
case "$WAREHOUSE_ENGINE" in
  postgres | duckdb) WAREHOUSE_PORT=5432 ;;
  trino) WAREHOUSE_PORT=$E2E_TRINO_HOST_PORT ;;
  *)
    echo "warehouse-engine.sh: WAREHOUSE_ENGINE is '$WAREHOUSE_ENGINE', not postgres, trino or duckdb" >&2
    # shellcheck disable=SC2317 # exit runs when the file is run, not sourced
    return 1 2>/dev/null || exit 1
    ;;
esac
export WAREHOUSE_ENGINE WAREHOUSE_PORT

# warehouse_engine_env writes the engine into the env file docker compose
# reads, and on Trino the address and the port seed-load-trino is published on,
# in place of the lines an earlier setup wrote. The address is DOCKER_BRIDGE_IP,
# the docker bridge's gateway: a pod in kind reaches Trino there, and another
# machine does not.
warehouse_engine_env(){
  local tmp
  if [ "$WAREHOUSE_ENGINE" = trino ] && [ -z "${DOCKER_BRIDGE_IP:-}" ]; then
    echo "warehouse-engine.sh: set DOCKER_BRIDGE_IP, the docker bridge's gateway Trino is published on" >&2
    return 1
  fi
  tmp="$(mktemp "${TMPDIR:-/tmp}/warehouse-engine.XXXXXX")" || return 1
  if [ -f "$warehouse_engine_env_file" ]; then
    grep -vE '^(WAREHOUSE_ENGINE|TRINO_HOST_ADDRESS|TRINO_HOST_PORT)=' "$warehouse_engine_env_file" > "$tmp" || true
  fi
  echo "WAREHOUSE_ENGINE=${WAREHOUSE_ENGINE}" >> "$tmp"
  if [ "$WAREHOUSE_ENGINE" = trino ]; then
    printf 'TRINO_HOST_ADDRESS=%s\nTRINO_HOST_PORT=%s\n' "$DOCKER_BRIDGE_IP" "$E2E_TRINO_HOST_PORT" >> "$tmp"
  fi
  cp "$tmp" "$warehouse_engine_env_file" && rm -f "$tmp"
}
