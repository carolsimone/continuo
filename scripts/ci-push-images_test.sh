#!/usr/bin/env bash
# Runs scripts/ci-push-images.sh against a stub docker that answers each bake
# as the test says: a push that works runs once; one the registry refuses with
# "blob unknown to registry" is tried again until it works, and fails after
# PUSH_TRIES tries; any other failure is not tried again; every try gets the
# caller's arguments; and the script refuses to run with none.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; S="${HERE}/ci-push-images.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/ci-push-images_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }

mkdir -p "$tmp/bin"
# STUB_ANSWERS holds one word per bake: ok, lag (the registry does not know a
# layer yet), broken (a build step fails) or cachelag (the registry refuses a
# build cache, which ends no bake, and then a build step fails). The last word
# answers every later bake too.
cat > "$tmp/bin/docker" <<'STUB'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$STUB_LOG"
n="$(wc -l < "$STUB_LOG")"
read -ra answers <<<"$STUB_ANSWERS"
[ "$n" -le "${#answers[@]}" ] || n="${#answers[@]}"
case "${answers[n-1]}" in
  ok) echo "#1 pushing manifest done" ;;
  lag) printf 'ERROR: target api: failed to solve: failed to push r.example/api:t: errors:\nunknown: blob unknown to registry - sha256:abc\n' >&2; exit 1 ;;
  cachelag) printf '#9 ERROR: error writing manifest blob: errors:\nunknown: blob unknown to registry - sha256:abc\nERROR: target api: failed to solve: exit code: 1\n' >&2; exit 1 ;;
  broken) echo 'ERROR: target api: failed to solve: process "/bin/sh -c go build" did not complete successfully: exit code: 1' >&2; exit 1 ;;
esac
STUB
chmod +x "$tmp/bin/docker"

# run ANSWERS [arg]...: the script with the stub's answers; its exit code is in
# rc, its output in $tmp/out and the bakes it ran in $tmp/log.
run(){
  local answers="$1"; shift
  : > "$tmp/log"
  PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" STUB_ANSWERS="$answers" PUSH_TRIES=3 PUSH_WAIT_SECONDS=0 bash "$S" "$@" > "$tmp/out" 2>&1; rc=$?
}
bakes(){ wc -l < "$tmp/log" | tr -d ' '; }

run ok --push e2e
assert "a push that works runs once" '[ "$rc" -eq 0 ] && [ "$(bakes)" = 1 ]'
assert "the bake gets the caller's arguments and a plain log" 'grep -qx "buildx bake --progress plain --push e2e" "$tmp/log"'

run "lag lag ok" --push e2e
assert "a push the registry refuses for a layer it does not know yet is tried again" '[ "$rc" -eq 0 ] && [ "$(bakes)" = 3 ]'
assert "every try runs the same bake" '[ "$(sort -u "$tmp/log" | wc -l | tr -d " ")" = 1 ]'
assert "the log says which try follows" 'grep -q "try 2 of 3" "$tmp/out" && grep -q "try 3 of 3" "$tmp/out"'

run lag --push e2e
assert "a push that is refused every time fails after the last try" '[ "$rc" -ne 0 ] && [ "$(bakes)" = 3 ]'

run broken --push e2e
assert "a build that fails is not tried again" '[ "$rc" -ne 0 ] && [ "$(bakes)" = 1 ]'

run "lag broken" --push e2e
assert "a build that fails after a refused push is not tried again" '[ "$rc" -ne 0 ] && [ "$(bakes)" = 2 ]'

run cachelag --push e2e
assert "a refused build cache is no reason to try again" '[ "$rc" -ne 0 ] && [ "$(bakes)" = 1 ]'

run ok
assert "no arguments are refused" '[ "$rc" -ne 0 ] && [ "$(bakes)" = 0 ] && grep -q "usage" "$tmp/out"'
exit "$fail"
