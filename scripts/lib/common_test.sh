#!/usr/bin/env bash
# Exercises scripts/lib/common.sh with a stub docker and curl on PATH, so the
# result does not depend on the caller's Docker context, network or proxy.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/common_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT
fail=0; assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; fi; }

# Each stub appends its arguments to $STUB_LOG and exits with $STUB_RC.
for cmd in docker curl; do
  printf '#!/usr/bin/env bash\necho "%s $*" >> "$STUB_LOG"\nexit "${STUB_RC:-1}"\n' "$cmd" > "$tmp/$cmd"
  chmod +x "$tmp/$cmd"
done
export PATH="$tmp:$PATH" STUB_LOG="$tmp/log"

source "${HERE}/common.sh"
for fn in log_info log_warn log_error wait_for_tcp_port wait_for_http_host \
          wait_for_container_running check_container_health start_go_component; do
  assert "$fn is a function" "declare -F $fn >/dev/null"
done

: > "$STUB_LOG"
STUB_RC=1 wait_for_tcp_port "no-such-xyz" 50051 2 0 2>/dev/null; rc=$?
assert "tcp wait fails when the port never opens" "[ $rc -ne 0 ]"
assert "tcp wait tries once per retry" "[ \"\$(grep -c '^docker exec no-such-xyz ' \"\$STUB_LOG\")\" -eq 2 ]"
assert "tcp wait probes the given port inside the container" "grep -q '/dev/tcp/localhost/50051' \"\$STUB_LOG\""

: > "$STUB_LOG"
STUB_RC=0 wait_for_tcp_port "ready-xyz" 50051 3 0 2>/dev/null; rc=$?
assert "tcp wait succeeds when the port is open" "[ $rc -eq 0 ]"
assert "tcp wait stops at the first success" "[ \"\$(wc -l < \"\$STUB_LOG\")\" -eq 1 ]"

: > "$STUB_LOG"
STUB_RC=7 wait_for_http_host "http://example.invalid/nope" 2 0 2>/dev/null; rc=$?
assert "http wait fails when the URL never answers" "[ $rc -ne 0 ]"
assert "http wait curls the given URL once per retry" "[ \"\$(grep -c '^curl -sf http://example.invalid/nope$' \"\$STUB_LOG\")\" -eq 2 ]"

: > "$STUB_LOG"
STUB_RC=0 wait_for_http_host "http://example.invalid/ok" 3 0 2>/dev/null; rc=$?
assert "http wait succeeds when the URL answers" "[ $rc -eq 0 ]"
assert "http wait stops at the first success" "[ \"\$(wc -l < \"\$STUB_LOG\")\" -eq 1 ]"

if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
