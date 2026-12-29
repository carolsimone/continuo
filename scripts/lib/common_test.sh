#!/usr/bin/env bash
# Exercises scripts/lib/common.sh with a stub docker and curl on PATH, so the
# result does not depend on the caller's Docker context, network or proxy.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/common_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT
fail=0; assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; fi; }

# Each stub appends its arguments to $STUB_LOG and exits with $STUB_RC. A call
# whose arguments hold $STUB_DOWN fails whatever STUB_RC says, and one that
# holds $STUB_LATE fails the first time only.
for cmd in docker curl; do
  cat > "$tmp/$cmd" <<STUB
#!/usr/bin/env bash
echo "$cmd \$*" >> "\$STUB_LOG"
[ -z "\${STUB_DOWN:-}" ] || [[ "\$*" != *"\$STUB_DOWN"* ]] || exit 1
if [ -n "\${STUB_LATE:-}" ] && [[ "\$*" == *"\$STUB_LATE"* ]]; then
  [ "\$(grep -cF -- "\$STUB_LATE" "\$STUB_LOG")" -gt 1 ] || exit 1
fi
exit "\${STUB_RC:-1}"
STUB
  chmod +x "$tmp/$cmd"
done
export PATH="$tmp:$PATH" STUB_LOG="$tmp/log"

source "${HERE}/common.sh"
for fn in log_info log_warn log_error wait_for_http_host \
          wait_for_container_running wait_for_endpoints clear_overrides; do
  assert "$fn is a function" "declare -F $fn >/dev/null"
done

health=http://api.example:8080/ready port=tcp://api.example:50051
: > "$STUB_LOG"
STUB_RC=0 wait_for_endpoints runner 5 "$health" "$port" 2>"$tmp/out"; rc=$?
assert "the endpoint wait succeeds when every endpoint answers" "[ $rc -eq 0 ]"
assert "it asks each endpoint once, from inside the container" "[ \"\$(wc -l < \"\$STUB_LOG\")\" -eq 2 ] && [ \"\$(grep -c '^docker exec runner ' \"\$STUB_LOG\")\" -eq 2 ]"
assert "it asks a URL with curl, which fails on an error status" "grep -qE '^docker exec runner curl -sf .*$health\$' \"\$STUB_LOG\""
assert "it opens a TCP connection to a tcp:// endpoint" "grep -q '/dev/tcp/api.example/50051' \"\$STUB_LOG\""

: > "$STUB_LOG"
STUB_RC=0 STUB_LATE="$health" wait_for_endpoints runner 10 "$health" "$port" 2>"$tmp/out"; rc=$?
assert "it asks again until an endpoint answers" "[ $rc -eq 0 ] && [ \"\$(grep -cF '$health' \"\$STUB_LOG\")\" -eq 2 ]"

: > "$STUB_LOG"
STUB_RC=0 STUB_DOWN=/dev/tcp/ wait_for_endpoints runner 1 "$health" "$port" 2>"$tmp/out"; rc=$?
assert "it fails when one endpoint never answers" "[ $rc -ne 0 ]"
assert "it names the endpoint that never answered and the time it had" "grep -q '$port did not answer within 1 s' '$tmp/out'"
assert "it does not blame the endpoint that answered" "! grep -q '$health did not' '$tmp/out'"

: > "$STUB_LOG"
STUB_RC=7 wait_for_http_host "http://example.invalid/nope" 2 0 2>/dev/null; rc=$?
assert "http wait fails when the URL never answers" "[ $rc -ne 0 ]"
assert "http wait curls the given URL once per retry" "[ \"\$(grep -c '^curl -sf http://example.invalid/nope$' \"\$STUB_LOG\")\" -eq 2 ]"

: > "$STUB_LOG"
STUB_RC=0 wait_for_http_host "http://example.invalid/ok" 3 0 2>/dev/null; rc=$?
assert "http wait succeeds when the URL answers" "[ $rc -eq 0 ]"
assert "http wait stops at the first success" "[ \"\$(wc -l < \"\$STUB_LOG\")\" -eq 1 ]"

# A docker that keeps each container as a folder of $BOXES: its override file,
# and one line in restarts for each restart.
mkdir -p "$tmp/fake" "$tmp/boxes"/{changed,cleared,untouched}
cat > "$tmp/fake/docker" <<'STUB'
#!/usr/bin/env bash
set -e
case "$1 $3" in
  "cp -") tar -C "$BOXES/${2%%:*}" -cf - "$(basename "${2#*:}")" 2>/dev/null ;;
  "cp "*) cp "$2" "$BOXES/${3%%:*}/$(basename "${3#*:}")" ;;
  "restart ") echo "with [$(cat "$BOXES/$2/override.env")]" >> "$BOXES/$2/restarts" ;;
  *) echo "unexpected: docker $*" >&2; exit 64 ;;
esac
STUB
chmod +x "$tmp/fake/docker"
echo "export A='1'" > "$tmp/boxes/changed/override.env"
: > "$tmp/boxes/cleared/override.env"
(PATH="$tmp/fake:$PATH" BOXES="$tmp/boxes"; export PATH BOXES; clear_overrides changed cleared untouched) >"$tmp/out" 2>&1; rc=$?
assert "clearing the overrides succeeds" "[ $rc -eq 0 ] || { cat '$tmp/out'; false; }"
assert "a container with a changed setting restarts without it" "[ \"\$(cat '$tmp/boxes/changed/restarts')\" = 'with []' ]"
assert "it names that container" "grep -q changed '$tmp/out'"
assert "a container whose override is empty, or that has none, is left as it is" "[ ! -e '$tmp/boxes/cleared/restarts' ] && [ ! -e '$tmp/boxes/untouched/restarts' ]"

if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
