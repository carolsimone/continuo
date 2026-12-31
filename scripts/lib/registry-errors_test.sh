#!/usr/bin/env bash
# Runs scripts/lib/registry-errors.sh: registry_error_kind on the error texts
# docker and buildx printed in CI runs, and registry_retry on a command that
# answers each try as the test says.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${HERE}/registry-errors.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/registry-errors_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out" "$tmp/err" 2>/dev/null; fi; }

BASE=ghcr.io/acme/continuo-base:v1
UI=ghcr.io/acme/continuo-ui:0facf7ec93b66e37d9c87f295f4c45f59acffe68
SOLVE="ERROR: failed to build: failed to solve: ${BASE}: failed to resolve source metadata for ${BASE}:"

# kind WANT IMAGE ERROR CASE: the error, met while reading or building on IMAGE, is of the kind WANT.
kind(){
  local got; got="$(registry_error_kind "$2" "$3")"
  if [ "$got" = "$1" ]; then echo "ok - $1: $4"; else echo "NOT OK - $4: got $got, want $1"; fail=1; fi
}
kind lag "" "ERROR: failed to build: failed to solve: failed to push ${UI}: unknown: blob unknown to registry - sha256:97481499" "a push refused for a layer the registry just accepted"
kind lag "$BASE" "${SOLVE} failed to copy: httpReadSeeker: failed open: could not fetch content descriptor sha256:97c9b5b8 (application/vnd.oci.image.config.v1+json) from remote: not found" "a build that does not find its base image's configuration"
kind lag "$BASE" "${SOLVE} failed to copy: httpReadSeeker: failed open: content at https://ghcr.io/v2/acme/continuo-base/manifests/sha256:74f8bb49 not found: not found" "a build that does not find its base image's manifest"
kind lag "$BASE" "ERROR: failed to build: failed to solve: failed to compute cache key: failed to copy: httpReadSeeker: failed open: could not fetch content descriptor sha256:6df6f8fe (application/vnd.oci.image.layer.v1.tar+gzip) from remote: not found" "a build that does not find a layer of its base image"
kind lag "$UI" "ERROR: httpReadSeeker: failed open: content at https://ghcr.io/v2/acme/continuo-ui/manifests/sha256:74f8bb49 not found: not found" "an inspect that finds the name of an image and not its manifest"
kind lag "$UI" "Error response from daemon: unknown blob" "a pull that does not find a layer, in docker's own image store"
kind lag "$UI" "ERROR: ${UI} still names an earlier push" "a tag that names the push before it"
kind missing "$BASE" "${SOLVE} ${BASE}: not found" "a build that does not find its base image's name"
kind missing "$UI" "ERROR: ${UI}: not found" "an inspect that does not find the image"
kind missing "$UI" "Error response from daemon: manifest unknown" "a pull that does not find the image"
kind missing "$UI" "Error response from daemon: failed to resolve reference \"${UI}\": ${UI}: not found" "a pull through containerd that does not find the image"
kind transient "$UI" "failed to copy: httpReadSeeker: failed open: unexpected status code https://ghcr.io/v2/acme/continuo-ui/blobs/sha256:8e87: 503 Service Unavailable" "a 503"
kind lag "$UI" "failed to copy: httpReadSeeker: failed open: unexpected status code https://ghcr.io/v2/acme/continuo-ui/blobs/sha256:8e87: 404: not found" "an error that fits two kinds is of the first"
kind transient "$UI" 'Get "https://ghcr.io/v2/": net/http: TLS handshake timeout' "a timeout"
kind other "$BASE" "ERROR: failed to build: failed to solve: golang:9.99: failed to resolve source metadata for docker.io/library/golang:9.99: docker.io/library/golang:9.99: not found" "a build on an image no registry holds"
kind other "$BASE" "ERROR: failed to build: failed to solve: golang:9.99: failed to resolve source metadata for docker.io/library/golang:9.99: failed to resolve reference \"docker.io/library/golang:9.99\": docker.io/library/golang:9.99: not found" "a build on another image, not found through containerd"
kind other "$BASE" "ERROR: failed to build: failed to solve: ghcr.io/acme/tool:v2: failed to resolve source metadata for ghcr.io/acme/tool:v2: manifest unknown" "a build on another image whose manifest is unknown"
kind missing "$UI" "Error response from daemon: manifest for ${UI} not found: manifest unknown: manifest unknown" "a pull that names the image it does not find"
kind other "$BASE" 'ERROR: failed to build: failed to solve: process "/bin/sh -c go build" did not complete successfully: exit code: 1' "a build step that fails"
kind other "ghcr.io/acme/timeout-guard@sha256:a1b2" "Error response from daemon: denied: ghcr.io/acme/timeout-guard" "a denied pull by digest of an image whose name holds the word timeout"
kind missing "ghcr.io/acme/timeout-guard@sha256:a1b2" "ERROR: ghcr.io/acme/timeout-guard@sha256:a1b2: not found" "a digest that is not found"
kind missing "localhost:5000/guard" "ERROR: localhost:5000/guard: not found" "an image with a port and no tag that is not found"
kind other "" "ERROR: ${UI}: not found" "an image not found that nobody asked for"
kind other "$UI" "Error response from daemon: denied: denied" "a denied pull"

# use USE KIND...: a command of that USE is tried again on these kinds alone.
use(){
  local name="$1" got="" k; shift
  for k in lag transient missing other; do ! registry_worth_retry "$name" "$k" || got="${got:+$got }$k"; done
  if [ "$got" = "$*" ]; then echo "ok - ${name} is tried again on: $*"; else echo "NOT OK - ${name} is tried again on: ${got}, want $*"; fail=1; fi
}
use push lag
use push-on-base lag missing
use read-back lag transient missing
use pull lag transient
registry_worth_retry pul lag 2> "$tmp/err"; rc=$?
assert "a use that does not exist is refused, naming it" '[ "$rc" -eq 2 ] && grep -q "no use named pul" "$tmp/err"'

# answers WORD...: what each try of the command says; the last word answers
# every later try too. ok prints data; lag, missing and other fail with that
# kind of error; cachelag fails with other after an earlier line that is a lag.
answers(){ printf '%s\n' "$@" > "$tmp/answers"; : > "$tmp/tries"; }
# shellcheck disable=SC2329 # registry_retry calls it
command_under_test(){
  echo x >> "$tmp/tries"
  local n; n="$(wc -l < "$tmp/tries")"
  case "$(sed -n "$((n))p" "$tmp/answers" | grep . || tail -n 1 "$tmp/answers")" in
    ok) echo "data"; echo "progress" >&2 ;;
    lag) echo "ERROR: unknown: blob unknown to registry - sha256:abc" >&2; return 1 ;;
    missing) echo "Error response from daemon: manifest unknown" >&2; return 1 ;;
    other) echo "ERROR: denied" >&2; return 3 ;;
    cachelag) printf '#9 ERROR: blob unknown to registry - sha256:abc\nERROR: exit code: 3\n' >&2; return 3 ;;
  esac
}
# retry USE ANSWER...: registry_retry on the command; its exit code is in rc.
retry(){
  local use="$1"; shift; answers "$@"
  mkdir -p "$tmp/t"
  TMPDIR="$tmp/t" REGISTRY_TRIES=3 REGISTRY_WAIT_SECONDS=0 registry_retry "$use" "$UI" command_under_test > "$tmp/out" 2> "$tmp/err"; rc=$?
}
tries(){ wc -l < "$tmp/tries" | tr -d ' '; }

retry push ok
assert "a command that works runs once" '[ "$rc" -eq 0 ] && [ "$(tries)" = 1 ]'
assert "its output and its progress reach the caller apart" '[ "$(cat "$tmp/out")" = data ] && [ "$(cat "$tmp/err")" = progress ]'

retry push-on-base lag missing ok
assert "an error worth another try for the use is tried again until the command works" '[ "$rc" -eq 0 ] && [ "$(tries)" = 3 ]'
assert "the caller gets the output of the try that worked alone" '[ "$(cat "$tmp/out")" = data ]'
assert "the log says which try follows" 'grep -q "try 2 of 3" "$tmp/err" && grep -q "try 3 of 3" "$tmp/err"'

retry push lag
assert "it gives up after the last try, with the command's exit code" '[ "$rc" -eq 1 ] && [ "$(tries)" = 3 ] && grep -q "after 3 tries" "$tmp/err"'

retry push missing
assert "an error not worth another try for the use ends it at once" '[ "$rc" -eq 1 ] && [ "$(tries)" = 1 ]'

retry read-back other
assert "an error no use is tried again on ends it at once, with the command's exit code" '[ "$rc" -eq 3 ] && [ "$(tries)" = 1 ]'

retry push cachelag
assert "only the error that ended the command counts" '[ "$rc" -eq 3 ] && [ "$(tries)" = 1 ]'
assert "no temporary file is left" '[ -z "$(ls -A "$tmp/t")" ]'
exit "$fail"
