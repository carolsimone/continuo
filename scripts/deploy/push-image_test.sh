#!/usr/bin/env bash
# Runs scripts/deploy/push-image.sh against a stub docker that logs its
# arguments: the build gets the tags, both platforms, the build arguments, the
# image's own build cache and the provenance record, and pushes; blank lines of
# the two lists are left out; a push the registry refuses for a layer it does
# not know yet is tried again; and a missing setting stops it before docker.
#
# The stub stands in for docker and the registry, which cannot be made to
# refuse a layer it has just accepted.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; S="${HERE}/push-image.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/push-image_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out" "$tmp/args"; fi; }

mkdir -p "$tmp/bin"
# The stub refuses the first STUB_REFUSED pushes. It logs one argument per line,
# with the path of the metadata file as METADATA, and the cache settings buildx
# would read. A push it takes gets the digest sha256:<number of the try>, or
# none with STUB_DIGEST=no.
cat > "$tmp/bin/docker" <<'STUB'
#!/usr/bin/env bash
echo x >> "$STUB/runs"
metadata=""; previous=""
for arg in "$@"; do
  if [ "$previous" = --metadata-file ]; then metadata="$arg"; arg=METADATA; fi
  printf '%s\n' "$arg"; previous="$arg"
done > "$STUB/args"
env | grep -E '^ACTIONS_(CACHE|RESULTS|RUNTIME)_' | sort > "$STUB/cache-env"
if [ "$(wc -l < "$STUB/runs")" -le "${STUB_REFUSED:-0}" ]; then
  echo "ERROR: failed to build: failed to solve: failed to push r.example/api:t: unknown: blob unknown to registry - sha256:abc" >&2
  exit 1
fi
if [ "${STUB_DIGEST:-yes}" = no ]; then echo '{}'; else echo "{\"containerimage.digest\":\"sha256:$(wc -l < "$STUB/runs" | tr -d ' ')\"}"; fi > "${metadata:-/dev/null}"
STUB
chmod +x "$tmp/bin/docker"

# push [VAR=value]...: the script with the settings the workflow gives the
# image api, and VAR changed.
push(){
  : > "$tmp/runs"; : > "$tmp/args"; : > "$tmp/output"; mkdir -p "$tmp/t"
  env TMPDIR="$tmp/t" GITHUB_OUTPUT="$tmp/output" \
    PATH="$tmp/bin:$PATH" STUB="$tmp" REGISTRY_TRIES=3 REGISTRY_WAIT_SECONDS=0 \
    GITHUB_SERVER_URL=https://github.com GITHUB_REPOSITORY=acme/continuo GITHUB_RUN_ID=42 GITHUB_RUN_ATTEMPT=2 \
    ACTIONS_CACHE_SERVICE_V2=True ACTIONS_RESULTS_URL=https://results.example/ ACTIONS_RUNTIME_TOKEN=token ACTIONS_CACHE_URL= \
    BUILD_CONTEXT=. DOCKERFILE=api/Dockerfile.prod CACHE_SCOPE=api \
    TAGS=$'r.example/api:abc123\nr.example/api:latest\n' BUILD_ARGS=$'BASE_IMAGE=r.example/base:v1\n\n' \
    "$@" bash "$S" > "$tmp/out" 2>&1; rc=$?
}

# The arguments buildx gets for these settings, one per line.
cat > "$tmp/want" <<'WANT'
buildx
build
--progress
plain
--tag
r.example/api:abc123
--tag
r.example/api:latest
--build-arg
BASE_IMAGE=r.example/base:v1
--file
api/Dockerfile.prod
--platform
linux/amd64,linux/arm64
--cache-from
type=gha,scope=api
--cache-to
type=gha,scope=api,mode=max,ignore-error=true
--attest
type=provenance,mode=max,builder-id=https://github.com/acme/continuo/actions/runs/42/attempts/2
--metadata-file
METADATA
--push
.
WANT
push
assert "the build gets the tags, platforms, build arguments, cache and provenance, and pushes" '[ "$rc" -eq 0 ] && diff "$tmp/want" "$tmp/args"'
assert "buildx reads the address and the token of the cache, and no empty address" '[ "$(paste -sd " " "$tmp/cache-env")" = "ACTIONS_CACHE_SERVICE_V2=True ACTIONS_RESULTS_URL=https://results.example/ ACTIONS_RUNTIME_TOKEN=token" ]'

assert "the digest of the push is an output of the step" '[ "$(cat "$tmp/output")" = "digest=sha256:1" ]'
assert "no temporary file is left" '[ -z "$(ls -A "$tmp/t")" ]'

push STUB_DIGEST=no
assert "a push without a digest fails and gives no output" '[ "$rc" -ne 0 ] && grep -q "::error::.*digest" "$tmp/out" && [ ! -s "$tmp/output" ]'

push BUILD_ARGS=
assert "an image with no build argument gets none" '[ "$rc" -eq 0 ] && ! grep -q -e "--build-arg" "$tmp/args"'

push STUB_REFUSED=2
assert "a push the registry refuses for a layer it does not know yet is tried again" '[ "$rc" -eq 0 ] && [ "$(wc -l < "$tmp/runs" | tr -d " ")" = 3 ]'
assert "the digest is that of the try that worked" '[ "$(cat "$tmp/output")" = "digest=sha256:3" ]'

push STUB_REFUSED=3
assert "a push that never works gives no digest" '[ "$rc" -ne 0 ] && [ ! -s "$tmp/output" ]'

push ACTIONS_RUNTIME_TOKEN=
assert "with no cache token it builds without the cache, and says so" '[ "$rc" -eq 0 ] && grep -q "::warning::.*cache" "$tmp/out"'

for setting in BUILD_CONTEXT DOCKERFILE CACHE_SCOPE TAGS; do
  push "${setting}="
  assert "an empty ${setting} stops it before docker, naming it" '[ "$rc" -ne 0 ] && [ ! -s "$tmp/runs" ] && grep -q "$setting" "$tmp/out"'
done
exit "$fail"
