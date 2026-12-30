#!/usr/bin/env bash
# Test for pick-test-ports.sh, which chooses the host ports of the test
# dependencies. A stub probe says which ports are in use and a stub compose says
# which ports the worktree's own stack publishes, so no container starts and no
# port opens; the one real probe is checked against a listener of its own.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PICK="${HERE}/pick-test-ports.sh"
py(){ uv run --quiet --project "${HERE}" python "$@"; }
tmp="$(mktemp -d "${TMPDIR:-/tmp}/pick-test-ports_test.XXXXXX")"
listener_pid=""
cleanup(){
  if [ -n "$listener_pid" ]; then kill "$listener_pid" 2>/dev/null; { wait "$listener_pid"; } 2>/dev/null; fi
  rm -rf "$tmp"
}
trap cleanup EXIT
fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out" "$tmp/file" 2>/dev/null; fi; }

mkdir -p "$tmp/bin"
# The probe exits 0 for a port named in $tmp/busy, one port a line.
cat > "$tmp/bin/probe" <<'STUB'
#!/usr/bin/env bash
grep -qxF "$1" "$STUB_BUSY" 2>/dev/null
STUB
# compose port SERVICE PORT prints the host port of the worktree's own stack,
# named by a line "SERVICE PORT HOSTPORT" of $tmp/own, and fails for a service
# that is not running.
cat > "$tmp/bin/compose" <<'STUB'
#!/usr/bin/env bash
printf 'compose %s\n' "$*" >> "$STUB_LOG"
[ "$1" = port ] || exit 0
host="$(awk -v s="$2" -v p="$3" '$1 == s && $2 == p { print $3 }' "$STUB_OWN" 2>/dev/null)"
[ -n "$host" ] || { echo "service \"$2\" is not running" >&2; exit 1; }
echo "0.0.0.0:$host"
STUB
chmod +x "$tmp/bin/probe" "$tmp/bin/compose"
export STUB_BUSY="$tmp/busy" STUB_OWN="$tmp/own" STUB_LOG="$tmp/log"

file="$tmp/file"
# pick NAME [VAR=value ...]: runs the script for a worktree called NAME with the
# stub probe and compose, the named ports in the environment; exit code in $rc,
# standard error in $tmp/out, the ports file in $file.
pick(){
  local name="$1"; shift
  : > "$tmp/log"
  env -u PG_HOST_PORT -u REDIS_HOST_PORT -u NEO4J_HOST_PORT -u NEO4J_HTTP_HOST_PORT -u MINIO_HOST_PORT -u MINIO_CONSOLE_HOST_PORT "$@" \
    TEST_PORTS_PROBE="$tmp/bin/probe" DOCKER_COMPOSE="$tmp/bin/compose" \
    bash "$PICK" "$file" "$name" >"$tmp/stdout" 2>"$tmp/out"
  rc=$?
}
# ports: the six ports the file holds, in one line.
ports(){ sed -n 's/^[A-Z0-9_]* ?= //p' "$file" | paste -sd' ' -; }
# nth N "A B C D": the Nth word of the list.
nth(){ printf '%s\n' "$2" | cut -d' ' -f"$1"; }
# moved N DEFAULT: how far the Nth port of $first is from its default.
moved(){ echo $(( $(nth "$1" "$first") - $2 )); }
busy(){ printf '%s\n' "$@" > "$tmp/busy"; }
own(){ printf '%s\n' "$@" > "$tmp/own"; }

busy; own
DEFAULTS="5432 6379 7687 7474 9000 9001"

# No port named, nothing remembered, nothing in use: the defaults.
rm -f "$file"
pick issue-1
assert "free defaults pass" "[ $rc -eq 0 ]"
assert "free defaults are the ports" "[ \"\$(ports)\" = '$DEFAULTS' ]"
assert "the file is written in the Makefile's own syntax" "grep -qxF 'PG_HOST_PORT ?= 5432' '$file' && grep -qxF 'NEO4J_HTTP_HOST_PORT ?= 7474' '$file'"
assert "one line names the ports it chose" "[ \$(wc -l < '$tmp/out') -eq 1 ] && grep -q 'PG_HOST_PORT=5432 REDIS_HOST_PORT=6379 NEO4J_HOST_PORT=7687 NEO4J_HTTP_HOST_PORT=7474 MINIO_HOST_PORT=9000 MINIO_CONSOLE_HOST_PORT=9001' '$tmp/out'"
assert "standard output stays empty" "[ ! -s '$tmp/stdout' ]"

# Another worktree's stack holds the defaults: every port moves by one offset.
rm -f "$file"; busy 5432 6379 7687 7474 9000 9001
pick issue-1
assert "busy defaults pass" "[ $rc -eq 0 ]"
first="$(ports)"
assert "busy defaults are not used" "[ \"\$first\" != '$DEFAULTS' ]"
assert "the six ports move by one offset" \
  "[ \$(moved 1 5432) -gt 0 ] && [ \$(moved 1 5432) -eq \$(moved 2 6379) ] && [ \$(moved 2 6379) -eq \$(moved 3 7687) ] && [ \$(moved 3 7687) -eq \$(moved 4 7474) ] && [ \$(moved 4 7474) -eq \$(moved 5 9000) ] && [ \$(moved 5 9000) -eq \$(moved 6 9001) ]"
assert "the offset ports are below the ephemeral range" \
  "[ \$(nth 1 \"\$first\") -lt 32768 ] && [ \$(nth 2 \"\$first\") -lt 32768 ] && [ \$(nth 3 \"\$first\") -lt 32768 ] && [ \$(nth 4 \"\$first\") -lt 32768 ] && [ \$(nth 5 \"\$first\") -lt 32768 ] && [ \$(nth 6 \"\$first\") -lt 32768 ]"
assert "the line names the chosen ports" "grep -q \"PG_HOST_PORT=\${first%% *} \" '$tmp/out'"

# The offset comes from the worktree's name: the same name gives the same ports,
# another name other ports.
rm -f "$file"; pick issue-1; again="$(ports)"
assert "the same worktree name gives the same ports" "[ \"\$again\" = \"\$first\" ]"
rm -f "$file"; pick issue-2; other="$(ports)"
assert "another worktree name gives other ports" "[ \"\$other\" != \"\$first\" ]"

# One default in use moves all six, so the six stay one set.
rm -f "$file"; busy 5432
pick issue-1
assert "one busy default moves every port" "[ \"\$(ports)\" = \"\$first\" ]"

# A set with a busy port is skipped for the next offset.
rm -f "$file"; busy 5432 6379 7687 7474 9000 9001 "$(nth 3 "$first")"
pick issue-1
assert "a busy offset port moves on to the next offset" "[ \$rc -eq 0 ] && [ \"\$(ports)\" != \"\$first\" ] && [ \"\$(ports)\" != '$DEFAULTS' ]"

# Every set in use: the script fails and says how to name the ports.
rm -f "$file"
seq 1024 65535 > "$tmp/busy"
pick issue-1
assert "ports that are all in use fail the script" "[ $rc -ne 0 ]"
assert "the failure says how to name the ports" "grep -q 'PG_HOST_PORT' '$tmp/out' && grep -qi 'no free' '$tmp/out'"
assert "a failure writes no ports file" "[ ! -e '$file' ]"
busy

# A port named by the caller wins, is not checked, and the others still move.
rm -f "$file"; busy 5432 6379 7687 7474 9000 9001 25432
pick issue-1 PG_HOST_PORT=25432
assert "a named port passes" "[ $rc -eq 0 ]"
assert "a named port is kept even when it is in use" "grep -qxF 'PG_HOST_PORT ?= 25432' '$file'"
assert "the other ports are still chosen" \
  "[ \$(nth 2 \"\$(ports)\") -ne 6379 ] && [ \$(nth 3 \"\$(ports)\") -ne 7687 ] && [ \$(nth 4 \"\$(ports)\") -ne 7474 ] && [ \$(nth 5 \"\$(ports)\") -ne 9000 ] && [ \$(nth 6 \"\$(ports)\") -ne 9001 ]"
rm -f "$file"; busy
pick issue-1 PG_HOST_PORT=25432 REDIS_HOST_PORT=26379 NEO4J_HOST_PORT=27687 NEO4J_HTTP_HOST_PORT=27474 MINIO_HOST_PORT=29000 MINIO_CONSOLE_HOST_PORT=29001
assert "six named ports are written as they are" "[ \"\$(ports)\" = '25432 26379 27687 27474 29000 29001' ]"
assert "the line says all six were named" "grep -q '(named by the caller)' '$tmp/out'"
rm -f "$file"
pick issue-1 PG_HOST_PORT=not-a-port
assert "a named port that is no port number fails" "[ $rc -ne 0 ] && grep -q 'PG_HOST_PORT' '$tmp/out'"

# A port the caller named is taken by no other port: the default Redis port is
# not chosen while Postgres is named 6379, and two ports named alike fail.
rm -f "$file"; busy
pick issue-1 PG_HOST_PORT=6379
assert "a named port passes with a default that equals it free" "[ $rc -eq 0 ]"
assert "the named port stays" "[ \"\$(nth 1 \"\$(ports)\")\" = 6379 ]"
assert "no other port takes the named one" "[ \"\$(ports | tr ' ' '\n' | sort | uniq | wc -l)\" -eq 6 ]"
assert "the ports not named move together past the clash" "[ \"\$(nth 2 \"\$(ports)\")\" != 6379 ]"
rm -f "$file"
pick issue-1 PG_HOST_PORT=7000 REDIS_HOST_PORT=7000
assert "two ports named alike fail" "[ $rc -ne 0 ] && grep -q 'PG_HOST_PORT' '$tmp/out' && grep -q 'REDIS_HOST_PORT' '$tmp/out'"
assert "two ports named alike write no ports file" "[ ! -e '$file' ]"
rm -f "$file"
pick issue-1 PG_HOST_PORT=06379
assert "a named port with a leading zero fails" "[ $rc -ne 0 ] && grep -q 'PG_HOST_PORT' '$tmp/out'"

# Ports remembered in the file are reused while they are free.
printf 'PG_HOST_PORT ?= 25432\nREDIS_HOST_PORT ?= 26379\nNEO4J_HOST_PORT ?= 27687\nNEO4J_HTTP_HOST_PORT ?= 27474\nMINIO_HOST_PORT ?= 29000\nMINIO_CONSOLE_HOST_PORT ?= 29001\n' > "$file"
busy
pick issue-1
assert "free remembered ports are reused, though the defaults are free too" "[ \"\$(ports)\" = '25432 26379 27687 27474 29000 29001' ]"

# Ports remembered that two services share are no set to reuse: such a file is
# what a named port that equalled another port's default used to leave behind.
printf 'PG_HOST_PORT ?= 6379\nREDIS_HOST_PORT ?= 6379\nNEO4J_HOST_PORT ?= 27687\nNEO4J_HTTP_HOST_PORT ?= 27474\nMINIO_HOST_PORT ?= 29000\nMINIO_CONSOLE_HOST_PORT ?= 29001\n' > "$file"
busy
pick issue-1
assert "remembered ports that two services share are chosen again" \
  "[ $rc -eq 0 ] && [ \"\$(ports | tr ' ' '\n' | sort | uniq | wc -l)\" -eq 6 ]"
printf 'PG_HOST_PORT ?= 25432\nREDIS_HOST_PORT ?= 26379\nNEO4J_HOST_PORT ?= 27687\nNEO4J_HTTP_HOST_PORT ?= 27474\nMINIO_HOST_PORT ?= 29000\nMINIO_CONSOLE_HOST_PORT ?= 29001\n' > "$file"

# Ports remembered and in use by the worktree's own stack are reused: the stack
# runs on them, so they are no clash.
busy 25432 26379 27687 27474 29000 29001
own "postgres 5432 25432" "redis 6379 26379" "neo4j 7687 27687" "neo4j 7474 27474" "minio 9000 29000" "minio 9001 29001"
pick issue-1
assert "ports the worktree's own stack publishes are reused" "[ \"\$(ports)\" = '25432 26379 27687 27474 29000 29001' ]"
assert "the check asked compose, not Docker" "grep -qx 'compose port postgres 5432' '$tmp/log'"

# Ports remembered and in use by another worktree's stack are chosen again.
own
pick issue-1
assert "remembered ports another stack holds are not reused" "[ $rc -eq 0 ] && [ \"\$(ports)\" != '25432 26379 27687 27474 29000 29001' ]"
assert "the new ports are free" "! grep -qxE \"\$(ports | tr ' ' '|')\" '$tmp/busy'"

# A remembered port that a stack of this worktree holds on one service only is
# not enough: all six must be usable or all six move.
printf 'PG_HOST_PORT ?= 25432\nREDIS_HOST_PORT ?= 26379\nNEO4J_HOST_PORT ?= 27687\nNEO4J_HTTP_HOST_PORT ?= 27474\nMINIO_HOST_PORT ?= 29000\nMINIO_CONSOLE_HOST_PORT ?= 29001\n' > "$file"
busy 25432 27474
own "postgres 5432 25432"
pick issue-1
assert "one remembered port taken by another stack moves all six" "[ \"\$(ports)\" != '25432 26379 27687 27474 29000 29001' ]"

# An unreadable remembered file is replaced.
rm -f "$file"; printf 'garbage\nPG_HOST_PORT ?= abc\n' > "$file"; busy; own
pick issue-1
assert "a ports file that holds no ports is replaced by the defaults" "[ $rc -eq 0 ] && [ \"\$(ports)\" = '$DEFAULTS' ]"

# uv downloads the Python of scripts/ on its first use on a machine, which can
# take longer than the wait for the listener below, so it runs once before it.
if ! py -I -c "" 2>"$tmp/uv"; then
  echo "NOT OK - uv could not run the Python of scripts/:"; sed "s/^/    /" "$tmp/uv"; echo "FAILURES"; exit 1
fi

# The real probe sees a port something listens on, and a port nothing does.
# The listener ends by itself after 20 seconds, whatever the test does.
py -I -c '
import socket, time
s = socket.socket()
s.bind(("127.0.0.1", 0))
s.listen()
print(s.getsockname()[1], flush=True)
time.sleep(20)
' > "$tmp/listener-port" 2>/dev/null &
listener_pid=$!
for _ in $(seq 1 100); do [ -s "$tmp/listener-port" ] && break; sleep 0.1; done
held="$(cat "$tmp/listener-port" 2>/dev/null)"
free="$(py -I -c '
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
' 2>/dev/null)"
# probe PORT: the script's own probe, as it runs without a stub.
probe(){ env -u TEST_PORTS_PROBE bash -c 'source "$1" && port_in_use "$2"' _ "$PICK" "$1"; }
if [ -n "$held" ] && [ -n "$free" ]; then
  assert "the real probe sees a port something listens on" "probe $held"
  assert "the real probe sees a port nothing listens on as free" "! probe $free"
else
  echo "NOT OK - the real probe test could not start a listener"; fail=1
fi
if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
