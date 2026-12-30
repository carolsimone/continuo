#!/usr/bin/env bash
# shellcheck disable=SC2016,SC2034 # assert evals each check, written in single quotes
# Tests scripts/lib/warehouse-engine.sh with an env file of its own.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/warehouse-engine-test.XXXXXX")"
trap 'rm -rf "$tmp"' EXIT
fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; fi; }

env_file="$tmp/env"
# engine_of [VAR=value]...: the engine and the port a script gets that sources
# the library with these variables.
engine_of(){
  env -u WAREHOUSE_ENGINE -u WAREHOUSE_PORT WAREHOUSE_ENGINE_ENV_FILE="$env_file" "$@" \
    bash -c 'source "$1" && echo "$WAREHOUSE_ENGINE $WAREHOUSE_PORT"' _ "$HERE/warehouse-engine.sh" 2>"$tmp/err"
}

assert "with no env file the engine is postgres" '[ "$(engine_of)" = "postgres 5432" ]'
printf 'A=1\nWAREHOUSE_ENGINE=duckdb\n' > "$env_file"
assert "the env file names the engine" '[ "$(engine_of)" = "duckdb 5432" ]'
assert "the caller's value stands before the env file's" '[ "$(engine_of WAREHOUSE_ENGINE=trino)" = "trino 28080" ]'
engine_of WAREHOUSE_ENGINE=oracle >/dev/null; rc=$?
assert "an engine continuo does not know fails, and the message names it" '[ "$rc" -ne 0 ] && grep -q "oracle" "$tmp/err"'

# write ENGINE: what setup writes for ENGINE.
write(){ DOCKER_BRIDGE_IP="${bridge-10.0.0.1}" WAREHOUSE_ENGINE_ENV_FILE="$env_file" WAREHOUSE_ENGINE="$1" bash -c 'source "$1" && warehouse_engine_env' _ "$HERE/warehouse-engine.sh"; }
write trino
assert "a Trino stack also names the address and the port Trino is published on" \
  '[ "$(cat "$env_file")" = "$(printf "A=1\nWAREHOUSE_ENGINE=trino\nTRINO_HOST_ADDRESS=10.0.0.1\nTRINO_HOST_PORT=28080")" ]'
bridge="" write trino 2>"$tmp/err"; rc=$?
assert "a Trino stack with no bridge address fails, and the message names it" '[ "$rc" -ne 0 ] && grep -q "DOCKER_BRIDGE_IP" "$tmp/err"'
write postgres
assert "another engine replaces these lines and keeps the others" '[ "$(cat "$env_file")" = "$(printf "A=1\nWAREHOUSE_ENGINE=postgres")" ]'
rm "$env_file"; write duckdb
assert "a missing env file is made" '[ "$(cat "$env_file")" = "WAREHOUSE_ENGINE=duckdb" ]'
exit "$fail"
