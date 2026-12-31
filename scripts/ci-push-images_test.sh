#!/usr/bin/env bash
# Runs scripts/ci-push-images.sh against a stub docker that answers each bake
# or build as the test says: a push that works runs once; one the registry
# refuses with "blob unknown to registry", or that does not find its base image
# or a part of it, is tried again until it works, and fails after
# REGISTRY_TRIES tries; any other failure, another image that is not found
# included, is not tried again; every try gets the caller's arguments; and the
# script refuses to run with none, or with another buildx command.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; S="${HERE}/ci-push-images.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/ci-push-images_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }

mkdir -p "$tmp/bin"
# STUB_ANSWERS holds one word per run: ok, lag (the registry does not know a
# layer yet), nobase (it does not find the base image r.example/base:v1),
# nolayer (it does not find a layer of it), noimage (it does not find another
# image), broken (a build step fails) or cachelag (the registry refuses a build
# cache, which ends nothing, and then a build step fails). The last word
# answers every later run too.
cat > "$tmp/bin/docker" <<'STUB'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$STUB_LOG"
n="$(wc -l < "$STUB_LOG")"
read -ra answers <<<"$STUB_ANSWERS"
[ "$n" -le "${#answers[@]}" ] || n="${#answers[@]}"
solve='ERROR: failed to build: failed to solve:'
case "${answers[n-1]}" in
  ok) echo "#1 pushing manifest done" >&2 ;;
  lag) printf 'ERROR: target api: failed to solve: failed to push r.example/api:t: errors:\nunknown: blob unknown to registry - sha256:abc\n' >&2; exit 1 ;;
  nobase) echo "${solve} r.example/base:v1: failed to resolve source metadata for r.example/base:v1: r.example/base:v1: not found" >&2; exit 1 ;;
  nolayer) echo "${solve} failed to compute cache key: failed to copy: httpReadSeeker: failed open: could not fetch content descriptor sha256:6df (application/vnd.oci.image.layer.v1.tar+gzip) from remote: not found" >&2; exit 1 ;;
  noimage) echo "${solve} golang:9.99: failed to resolve source metadata for docker.io/library/golang:9.99: docker.io/library/golang:9.99: not found" >&2; exit 1 ;;
  cachelag) printf '#9 ERROR: error writing manifest blob: errors:\nunknown: blob unknown to registry - sha256:abc\nERROR: target api: failed to solve: exit code: 1\n' >&2; exit 1 ;;
  broken) echo 'ERROR: target api: failed to solve: process "/bin/sh -c go build" did not complete successfully: exit code: 1' >&2; exit 1 ;;
esac
STUB
chmod +x "$tmp/bin/docker"

# run ANSWERS [arg]...: the script with the stub's answers; its exit code is in
# rc, its output in $tmp/out and the docker commands it ran in $tmp/log.
run(){
  local answers="$1"; shift
  : > "$tmp/log"
  PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" STUB_ANSWERS="$answers" REGISTRY_TRIES=3 REGISTRY_WAIT_SECONDS=0 bash "$S" "$@" > "$tmp/out" 2>&1; rc=$?
}
runs(){ wc -l < "$tmp/log" | tr -d ' '; }

run ok bake --push e2e
assert "a bake gets the caller's arguments and a plain log" '[ "$rc" -eq 0 ] && grep -qx "buildx bake --progress plain --push e2e" "$tmp/log"'
run ok build --push --tag r.example/api:t .
assert "a build gets the caller's arguments and a plain log" '[ "$rc" -eq 0 ] && grep -qx "buildx build --progress plain --push --tag r.example/api:t ." "$tmp/log"'

for command in "bake --push e2e" "build --push --build-arg BASE_IMAGE=r.example/base:v1 ."; do
  read -ra args <<<"$command"; name="${args[0]}"
  run ok "${args[@]}"
  assert "${name}: a push that works runs once" '[ "$rc" -eq 0 ] && [ "$(runs)" = 1 ]'

  run "lag lag ok" "${args[@]}"
  assert "${name}: a push the registry refuses for a layer it does not know yet is tried again" '[ "$rc" -eq 0 ] && [ "$(runs)" = 3 ]'
  assert "${name}: every try runs the same command" '[ "$(sort -u "$tmp/log" | wc -l | tr -d " ")" = 1 ]'
  assert "${name}: the log says which try follows" 'grep -q "try 2 of 3" "$tmp/out" && grep -q "try 3 of 3" "$tmp/out"'

  run lag "${args[@]}"
  assert "${name}: a push that is refused every time fails after the last try" '[ "$rc" -ne 0 ] && [ "$(runs)" = 3 ]'

  run "nolayer ok" "${args[@]}"
  assert "${name}: a part of a base image that is not found yet is asked for again" '[ "$rc" -eq 0 ] && [ "$(runs)" = 2 ]'

  run broken "${args[@]}"
  assert "${name}: a build that fails is not tried again" '[ "$rc" -ne 0 ] && [ "$(runs)" = 1 ]'

  run "lag broken" "${args[@]}"
  assert "${name}: a build that fails after a refused push is not tried again" '[ "$rc" -ne 0 ] && [ "$(runs)" = 2 ]'

  run cachelag "${args[@]}"
  assert "${name}: a refused build cache is no reason to try again" '[ "$rc" -ne 0 ] && [ "$(runs)" = 1 ]'

  run noimage "${args[@]}"
  assert "${name}: an image no registry holds is not asked for again" '[ "$rc" -ne 0 ] && [ "$(runs)" = 1 ]'
done

run "nobase nobase ok" build --push --build-arg BASE_IMAGE=r.example/base:v1 .
assert "a build that does not find its BASE_IMAGE is tried again: the workflow can have just pushed it" '[ "$rc" -eq 0 ] && [ "$(runs)" = 3 ]'
run "nobase ok" build --push .
assert "a build that names no BASE_IMAGE asks for no image again" '[ "$rc" -ne 0 ] && [ "$(runs)" = 1 ]'

for args in "" bake build "push r.example/api:t" "--push e2e"; do
  # shellcheck disable=SC2086 # each case splits into its arguments
  run ok $args
  assert "'${args}' is a usage error" '[ "$rc" -eq 2 ] && [ "$(runs)" = 0 ] && grep -q "usage" "$tmp/out"'
done
exit "$fail"
