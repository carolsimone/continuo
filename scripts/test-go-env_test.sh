#!/usr/bin/env bash
# Test for the Makefile's test-deps-up, test-go and test-empty-table-identity
# targets. A stub compose and a
# stub go record what the targets run and the environment they run it in, so no
# container starts and no test runs.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; ROOT="$(cd "${HERE}/.." && pwd)"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/test-go-env_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }

mkdir -p "$tmp/bin"
# The probe exits 0 for a port that is in use: one named in $STUB_BUSY, a line
# each. compose port SERVICE PORT prints the host port the worktree's own stack
# publishes, one named by a line "SERVICE PORT HOSTPORT" of $STUB_OWN, and fails
# for a service that is not running.
cat > "$tmp/bin/probe" <<'STUB'
#!/usr/bin/env bash
grep -qxF "$1" "$STUB_BUSY"
STUB
cat > "$tmp/bin/compose" <<'STUB'
#!/usr/bin/env bash
printf 'compose %s\n' "$*" >> "$STUB_LOG"
if [ "$1" = port ]; then
  # A stack runs under one compose project: only a call that names it sees the stack.
  [ -z "${STUB_PROJECT:-}" ] || [ "${COMPOSE_PROJECT_NAME:-}" = "$STUB_PROJECT" ] || exit 1
  host="$(awk -v s="$2" -v p="$3" '$1 == s && $2 == p { print $3 }' "$STUB_OWN")"
  [ -n "$host" ] || exit 1
  echo "0.0.0.0:$host"
  exit 0
fi
printf 'ports %s %s %s %s %s %s\n' "$PG_HOST_PORT" "$REDIS_HOST_PORT" "$NEO4J_HOST_PORT" "$NEO4J_HTTP_HOST_PORT" "$MINIO_HOST_PORT" "$MINIO_CONSOLE_HOST_PORT" >> "$STUB_LOG"
if [ "$1" = up ] && [ -n "${STUB_FAILING_JOB:-}" ] && [ "${!#}" = "$STUB_FAILING_JOB" ]; then
  exit 3
fi
exit 0
STUB
cat > "$tmp/bin/go" <<'STUB'
#!/usr/bin/env bash
env | grep -E '^(POSTGRES_PORT|REDIS_ADDR|NEO4J_URI|MINIO_TEST_ENDPOINT|RELEASE_TEST_PG_DSN|CGO_ENABLED|TESTCONTAINERS_RYUK_DISABLED)=' >> "$STUB_LOG"
printf 'go %s\n' "$*" >> "$STUB_LOG"
STUB
# Docker's disk, which docker-disk-check.sh reads with a container that runs df:
# $STUB_FREE_KB free, or 50 GB.
cat > "$tmp/bin/docker" <<'STUB'
#!/usr/bin/env bash
printf 'docker %s\n' "$*" >> "$STUB_LOG"
[ "$1" != run ] || echo "overlay 102624184 50195384 ${STUB_FREE_KB:-52428800} 50% /"
STUB
chmod +x "$tmp/bin/compose" "$tmp/bin/go" "$tmp/bin/probe" "$tmp/bin/docker"

# run ARGS...: runs make with the stubs, from a clean environment for every
# variable under test; exit code in $rc, everything recorded in $tmp/log, the
# output of make and of the port choice in $tmp/out. No port is in use and no
# stack runs unless busy or own say so.
# The ports file lives in $tmp, so a test run never writes the worktree's own.
ports_file="$tmp/test-ports"
busy(){ printf '%s\n' "$@" > "$tmp/busy"; }
own(){ printf '%s\n' "$@" > "$tmp/own"; }
busy; own
run(){
  : > "$tmp/log"
  env -u PG_HOST_PORT -u REDIS_HOST_PORT -u NEO4J_HOST_PORT -u NEO4J_HTTP_HOST_PORT -u MINIO_HOST_PORT -u MINIO_CONSOLE_HOST_PORT -u CGO_ENABLED -u TESTCONTAINERS_RYUK_DISABLED -u ENGINE \
    PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" STUB_BUSY="$tmp/busy" STUB_OWN="$tmp/own" TEST_PORTS_PROBE="$tmp/bin/probe" \
    make -s -C "$ROOT" DOCKER_COMPOSE="$tmp/bin/compose" TEST_PORTS_FILE="$ports_file" "$@" >"$tmp/out" 2>&1
  rc=$?
}
logged(){ grep -qxF "$1" "$tmp/log"; }
# remembered: the six ports the ports file holds, in one line.
remembered(){ sed -n 's/^[A-Z0-9_]* ?= //p' "$ports_file" | paste -sd' ' -; }

run test-go COMPONENT=pkg
assert "test-go passes" "[ $rc -eq 0 ]"
assert "the default Postgres port reaches the tests" "logged POSTGRES_PORT=5432"
assert "the default Redis port reaches the tests" "logged REDIS_ADDR=localhost:6379"
assert "the default Neo4j port reaches the tests" "logged NEO4J_URI=bolt://localhost:7687"
assert "the default MinIO port reaches the tests" "logged MINIO_TEST_ENDPOINT=http://localhost:9000"
assert "compose gets the default host ports" "logged 'ports 5432 6379 7687 7474 9000 9001'"

ports=(PG_HOST_PORT=25432 REDIS_HOST_PORT=26379 NEO4J_HOST_PORT=27687 NEO4J_HTTP_HOST_PORT=27474 MINIO_HOST_PORT=29000 MINIO_CONSOLE_HOST_PORT=29001)
run test-go COMPONENT=pkg "${ports[@]}"
assert "test-go passes on other ports" "[ $rc -eq 0 ]"
assert "another Postgres port reaches the tests" "logged POSTGRES_PORT=25432"
assert "another Redis port reaches the tests" "logged REDIS_ADDR=localhost:26379"
assert "another Neo4j port reaches the tests" "logged NEO4J_URI=bolt://localhost:27687"
assert "another MinIO port reaches the tests" "logged MINIO_TEST_ENDPOINT=http://localhost:29000"
assert "compose gets every other host port" "logged 'ports 25432 26379 27687 27474 29000 29001'"
assert "no compose call keeps the default ports" "! logged 'ports 5432 6379 7687 7474 9000 9001'"

run test-go COMPONENT=release-controller "${ports[@]}"
assert "release-controller's own DSN follows the Postgres port" \
  "grep -q '^RELEASE_TEST_PG_DSN=postgres://[^@]*@localhost:25432/' \"$tmp/log\""
run test-go COMPONENT=run-controller "${ports[@]}"
assert "run-controller's Redis address follows the Redis port" "logged REDIS_ADDR=localhost:26379"
run test-go COMPONENT=dead-letter-controller "${ports[@]}"
assert "dead-letter-controller's Redis address follows the Redis port" "logged REDIS_ADDR=localhost:26379"

# On macOS the Go commands build without cgo, as every image does, so a host
# whose C toolchain cannot link still builds and tests; elsewhere cgo stays as
# the host has it (Linux needs it for -race), and a CGO_ENABLED the caller sets
# always wins.
run test-go COMPONENT=pkg SKIP_DEPS=1 HOST_OS=Darwin
assert "on macOS go test builds without cgo" "logged CGO_ENABLED=0"
run test-go COMPONENT=pkg SKIP_DEPS=1 HOST_OS=Linux
assert "on Linux go test keeps the host's cgo" "! grep -q '^CGO_ENABLED=' \"$tmp/log\""
: > "$tmp/log"
env -u PG_HOST_PORT -u REDIS_HOST_PORT -u NEO4J_HOST_PORT -u NEO4J_HTTP_HOST_PORT -u MINIO_HOST_PORT -u MINIO_CONSOLE_HOST_PORT CGO_ENABLED=1 \
  PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" \
  make -s -C "$ROOT" DOCKER_COMPOSE="$tmp/bin/compose" TEST_PORTS_FILE="$ports_file" test-go COMPONENT=pkg SKIP_DEPS=1 HOST_OS=Darwin >"$tmp/out" 2>&1
assert "a CGO_ENABLED the caller sets wins on macOS" "logged CGO_ENABLED=1"

# On macOS the testcontainers reaper (Ryuk) dies at start under colima, so
# make test-go turns it off itself; elsewhere it stays on, and a value the
# caller sets always wins.
run test-go COMPONENT=pkg SKIP_DEPS=1 HOST_OS=Darwin
assert "on macOS go test runs with the testcontainers reaper off" "logged TESTCONTAINERS_RYUK_DISABLED=true"
run test-go COMPONENT=pkg SKIP_DEPS=1 HOST_OS=Linux
assert "on Linux go test keeps the testcontainers reaper on" "! grep -q '^TESTCONTAINERS_RYUK_DISABLED=' \"$tmp/log\""
: > "$tmp/log"
env -u PG_HOST_PORT -u REDIS_HOST_PORT -u NEO4J_HOST_PORT -u NEO4J_HTTP_HOST_PORT -u MINIO_HOST_PORT -u MINIO_CONSOLE_HOST_PORT TESTCONTAINERS_RYUK_DISABLED=false \
  PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" \
  make -s -C "$ROOT" DOCKER_COMPOSE="$tmp/bin/compose" TEST_PORTS_FILE="$ports_file" test-go COMPONENT=pkg SKIP_DEPS=1 HOST_OS=Darwin >"$tmp/out" 2>&1
assert "a TESTCONTAINERS_RYUK_DISABLED the caller sets wins on macOS" "logged TESTCONTAINERS_RYUK_DISABLED=false"

# PKGS, RUN and SKIP_DEPS narrow a run: the packages and tests go test gets,
# and no compose call at all.
rm -f "$ports_file"
run test-go COMPONENT=execution-controller PKGS='./adapters/postgres ./adapters/metrics' RUN='WorkerConnections|Collector'
assert "test-go passes with PKGS and RUN" "[ $rc -eq 0 ]"
assert "go test gets the packages PKGS names and the tests RUN names" \
  "logged \"go test -tags integration -count=1 ./adapters/postgres ./adapters/metrics -run WorkerConnections|Collector -timeout 20m\""
run test-go COMPONENT=pkg SKIP_DEPS=1 RUN='^TestA$|^TestB$'
assert "RUN reaches go test as written, its \$ anchors kept" "logged \"go test -tags integration -count=1 ./... -run ^TestA\$|^TestB\$ -timeout 20m\""
run test-go COMPONENT=pkg
assert "with neither, go test gets every package and every test" "logged 'go test -tags integration -count=1 ./... -timeout 20m'"
run test-go COMPONENT=pkg SKIP_DEPS=1
assert "SKIP_DEPS=1 passes" "[ $rc -eq 0 ]"
assert "SKIP_DEPS=1 starts no data dependency" "! grep -q '^compose ' \"$tmp/log\""

# test-deps-up remembers the ports it started the dependencies on, and a later
# run in the same worktree reads them; a port named on the command line wins.
rm -f "$ports_file"
run test-deps-up "${ports[@]}"
assert "test-deps-up writes the ports file" "[ -f \"$ports_file\" ]"
run test-go COMPONENT=pkg SKIP_DEPS=1
assert "a later run without ports uses the remembered Postgres port" "logged POSTGRES_PORT=25432"
assert "a later run without ports uses the remembered Neo4j port" "logged NEO4J_URI=bolt://localhost:27687"
assert "a later run without ports uses the remembered Redis port" "logged REDIS_ADDR=localhost:26379"
run test-go COMPONENT=pkg SKIP_DEPS=1 PG_HOST_PORT=35432
assert "a port named on the command line wins over the remembered one" "logged POSTGRES_PORT=35432"
: > "$tmp/log"
env -u REDIS_HOST_PORT -u NEO4J_HOST_PORT -u NEO4J_HTTP_HOST_PORT -u MINIO_HOST_PORT -u MINIO_CONSOLE_HOST_PORT PG_HOST_PORT=45432 \
  PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" STUB_BUSY="$tmp/busy" STUB_OWN="$tmp/own" TEST_PORTS_PROBE="$tmp/bin/probe" \
  make -s -C "$ROOT" DOCKER_COMPOSE="$tmp/bin/compose" TEST_PORTS_FILE="$ports_file" test-go COMPONENT=pkg SKIP_DEPS=1 >"$tmp/out" 2>&1
assert "a port set in the environment wins over the remembered one" "logged POSTGRES_PORT=45432"
rm -f "$ports_file"

run test-deps-up
assert "test-deps-up passes" "[ $rc -eq 0 ]"
assert "the data dependencies start" "logged 'compose up -d postgres neo4j redis minio'"
for job in migrations streams-init minio-init; do
  assert "$job is removed first, so a job left running cannot block the run" "logged 'compose rm -fsv $job'"
  assert "$job is rebuilt before it runs" "logged 'compose up --build --exit-code-from $job --abort-on-container-exit $job'"
done

: > "$tmp/log"
STUB_FAILING_JOB=migrations
export STUB_FAILING_JOB
run test-deps-up
unset STUB_FAILING_JOB
assert "a job that fails fails the target" "[ $rc -ne 0 ]"
assert "a job that fails stops the jobs after it" "! grep -q 'streams-init' \"$tmp/log\""

# test-deps-up, and test-go which runs it, stop before they start anything when
# Docker's disk is nearly full (docker-disk-check.sh); a run that starts nothing
# does not read the disk.
export STUB_FREE_KB=851968
run test-deps-up
assert "test-deps-up fails on a nearly full Docker disk, naming its minimum" "[ $rc -ne 0 ] && grep -q '0.8 GB free, and this command needs 10 GB' \"$tmp/out\""
assert "it starts nothing on a nearly full disk" "! grep -qE '^compose (up|rm)' \"$tmp/log\""
run test-go COMPONENT=pkg
assert "test-go runs no test on a nearly full Docker disk" "[ $rc -ne 0 ] && ! grep -q '^go ' \"$tmp/log\""
run test-go COMPONENT=pkg SKIP_DEPS=1
assert "a run that starts nothing does not read the disk" "[ $rc -eq 0 ] && ! grep -q '^docker run' \"$tmp/log\""
unset STUB_FREE_KB

# With no port named, nothing remembered and the defaults in use (another
# worktree's stack holds them), test-deps-up picks free ports itself, starts the
# stack on them, remembers them and names them in one line.
rm -f "$ports_file"; busy 5432 6379 7687 7474 9000 9001
run test-deps-up
assert "test-deps-up passes with the defaults in use" "[ $rc -eq 0 ]"
chosen="$(remembered)"
assert "the ports it remembers are no default" "[ -n \"\$chosen\" ] && [ \"\$chosen\" != '5432 6379 7687 7474 9000 9001' ]"
assert "compose gets the ports it remembers" "logged \"ports \$chosen\""
assert "no compose call gets a port in use" "! logged 'ports 5432 6379 7687 7474 9000 9001'"
assert "one line names the ports it chose" "[ \$(grep -c '^test ports:' \"$tmp/out\") -eq 1 ]"
run test-go COMPONENT=pkg SKIP_DEPS=1
assert "a later run in the worktree uses the ports it chose" "logged POSTGRES_PORT=\${chosen%% *}"
assert "a later run that starts nothing chooses nothing" "! grep -q '^test ports:' \"$tmp/out\""
assert "a later run that starts nothing leaves the remembered ports alone" "[ \"\$(remembered)\" = \"\$chosen\" ]"

# test-go, which runs test-deps-up first, reaches the dependencies on the ports
# test-deps-up chose in that same run.
rm -f "$ports_file"
run test-go COMPONENT=pkg
chosen="$(remembered)"
assert "test-go passes with the defaults in use" "[ $rc -eq 0 ] && [ \"\$chosen\" != '5432 6379 7687 7474 9000 9001' ]"
assert "test-go gives the tests the Postgres port it chose" "logged POSTGRES_PORT=\${chosen%% *}"
assert "test-go gives the tests the Neo4j port it chose" "logged NEO4J_URI=bolt://localhost:\$(echo \$chosen | cut -d' ' -f3)"
assert "test-go starts the stack on the ports it chose" "logged \"ports \$chosen\""

# A port named on the command line wins, even one in use; the others are chosen.
rm -f "$ports_file"
run test-deps-up PG_HOST_PORT=5432
assert "a named port in use is kept" "[ $rc -eq 0 ] && [ \"\$(remembered | cut -d' ' -f1)\" = 5432 ]"
assert "the ports not named are chosen" "[ \"\$(remembered)\" != '5432 6379 7687 7474 9000 9001' ] && logged \"ports \$(remembered)\""

# A stack already running in the worktree is reused on its remembered ports,
# though those are in use too.
printf 'PG_HOST_PORT ?= 25432\nREDIS_HOST_PORT ?= 26379\nNEO4J_HOST_PORT ?= 27687\nNEO4J_HTTP_HOST_PORT ?= 27474\nMINIO_HOST_PORT ?= 29000\nMINIO_CONSOLE_HOST_PORT ?= 29001\n' > "$ports_file"
busy 5432 6379 7687 7474 9000 9001 25432 26379 27687 27474 29000 29001
own "postgres 5432 25432" "redis 6379 26379" "neo4j 7687 27687" "neo4j 7474 27474" "minio 9000 29000" "minio 9001 29001"
run test-deps-up
assert "a stack that runs in the worktree is reused" "[ $rc -eq 0 ] && logged 'ports 25432 26379 27687 27474 29000 29001'"
assert "its ports stay remembered" "[ \"\$(remembered)\" = '25432 26379 27687 27474 29000 29001' ]"

# A compose project named on the command line is the project whose stack is
# reused, as it is for the compose calls of the recipe.
printf 'PG_HOST_PORT ?= 25432\nREDIS_HOST_PORT ?= 26379\nNEO4J_HOST_PORT ?= 27687\nNEO4J_HTTP_HOST_PORT ?= 27474\nMINIO_HOST_PORT ?= 29000\nMINIO_CONSOLE_HOST_PORT ?= 29001\n' > "$ports_file"
busy 25432 26379 27687 27474 29000 29001
own "postgres 5432 25432" "redis 6379 26379" "neo4j 7687 27687" "neo4j 7474 27474" "minio 9000 29000" "minio 9001 29001"
STUB_PROJECT=custom run test-deps-up COMPOSE_PROJECT_NAME=custom
assert "the stack of the named compose project is reused" "[ $rc -eq 0 ] && logged 'ports 25432 26379 27687 27474 29000 29001'"
assert "the compose project named is not another stack's" "[ \"\$(remembered)\" = '25432 26379 27687 27474 29000 29001' ]"

# test-empty-table-identity picks free ports too, and runs the service of the
# engine ENGINE names.
rm -f "$ports_file"
busy 5432; own
run test-empty-table-identity ENGINE=trino
assert "test-empty-table-identity passes with a default port in use" "[ $rc -eq 0 ]"
assert "test-empty-table-identity gives compose the ports it chose, none in use" \
  "logged \"ports \$(remembered)\" && ! logged 'ports 5432 6379 7687 7474 9000 9001'"
assert "test-empty-table-identity runs the engine's service" "logged 'compose run --rm --build empty-table-identity-trino'"
run test-empty-table-identity
assert "test-empty-table-identity with no engine fails, naming the engines, and starts nothing" \
  "[ $rc -ne 0 ] && grep -q 'ENGINE must be postgres, trino or duckdb' \"$tmp/out\" && ! grep -q '^compose run' \"$tmp/log\""
busy; own

# With no free port at all, test-deps-up fails before it starts anything.
rm -f "$ports_file"; own
seq 1024 65535 > "$tmp/busy"
run test-deps-up
assert "test-deps-up fails when no ports are free" "[ $rc -ne 0 ]"
assert "it starts nothing" "! grep -q '^compose up' \"$tmp/log\""
assert "the error says how to name the ports" "grep -q 'PG_HOST_PORT' \"$tmp/out\""
run test-go COMPONENT=pkg SKIP_DEPS=1
assert "a run that starts nothing needs no free port" "[ $rc -eq 0 ] && logged POSTGRES_PORT=5432"
busy

compose="${ROOT}/docker-compose.yml"
for mapping in '${PG_HOST_PORT:-5432}:5432' '${REDIS_HOST_PORT:-6379}:6379' \
  '${NEO4J_HOST_PORT:-7687}:7687' '${NEO4J_HTTP_HOST_PORT:-7474}:7474' \
  '${MINIO_HOST_PORT:-9000}:9000' '${MINIO_CONSOLE_HOST_PORT:-9001}:9001'; do
  assert "docker-compose.yml publishes $mapping" "grep -qF '\"$mapping\"' \"$compose\""
done

if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
