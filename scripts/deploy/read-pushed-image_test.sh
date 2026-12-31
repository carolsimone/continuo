#!/usr/bin/env bash
# Runs scripts/deploy/read-pushed-image.sh against a stub docker that answers
# each read as the test says: an image that is found at once, at the third try
# and never; an image that lacks a platform; a tag that still names an earlier
# push; a part of an image that cannot be pulled; and an error that is not worth
# another try.
#
# The stub stands in for the registry, which cannot be made to lose an image
# for a moment on purpose.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; S="${HERE}/read-pushed-image.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/read-pushed-image_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }

mkdir -p "$tmp/bin"
# The stub reads the answers of `<verb> <image>[ <platform>]` from the file of
# that name in $STUB, one word per call, the last one repeated: missing, lag
# (a part is not found, as buildx says it), noblob (a layer is not found, as
# docker's own image store says it), denied, ok (a pull that works), or for an inspect the
# name of an index file in $STUB. Like docker's own image store, it refuses to
# pull a second platform under one digest.
cat > "$tmp/bin/docker" <<'STUB'
#!/usr/bin/env bash
image="${*: -1}"; key=""
case "$*" in
  "buildx imagetools inspect --raw "*) key="inspect ${image}" ;;
  "pull --quiet --platform "*) key="pull ${image} $4" ;;
  *) echo "unexpected docker $*" >&2; exit 2 ;;
esac
echo "$key" >> "$STUB/log"
file="$STUB/${key//\//_}"
n="$(grep -cxF "$key" "$STUB/log")"
answer="$(sed -n "${n}p" "$file" | grep . || tail -n 1 "$file")"
case "$answer" in
  missing)
    if [ "$1" = pull ]; then echo "Error response from daemon: manifest unknown" >&2; else echo "ERROR: ${image}: not found" >&2; fi
    exit 1 ;;
  lag) echo "failed to copy: httpReadSeeker: failed open: could not fetch content descriptor sha256:6df from remote: not found" >&2; exit 1 ;;
  noblob) echo "Error response from daemon: unknown blob" >&2; exit 1 ;;
  denied) echo "Error response from daemon: denied: denied" >&2; exit 1 ;;
  ok)
    if grep -F "$image " "$STUB/held" 2>/dev/null | grep -qvxF "$image $4"; then echo "cannot overwrite digest ${image#*@}" >&2; exit 1; fi
    case "$image" in *@*) echo "$image $4" >> "$STUB/held" ;; esac
    echo "$image" ;;
  *) cat "$STUB/$answer" ;;
esac
STUB
chmod +x "$tmp/bin/docker"

# index NAME PLATFORM...: an index file that lists the platforms, each with the
# digest sha256:NAME-<architecture>, and, as buildx's provenance makes it, a
# manifest of the platform unknown/unknown.
index(){
  local name="$1" p list=""; shift
  for p in "$@" unknown/unknown; do list="${list:+$list,}{\"digest\":\"sha256:${name}-${p#*/}\",\"platform\":{\"os\":\"${p%/*}\",\"architecture\":\"${p#*/}\"}}"; done
  printf '{"schemaVersion":2,"manifests":[%s]}' "$list" > "$tmp/stub/$name"
}
# scenario: resets the stub; both is an index of both platforms, old an earlier
# one, half has one platform and single is a plain manifest.
scenario(){
  rm -rf "$tmp/stub"; mkdir -p "$tmp/stub"; : > "$tmp/stub/log"
  index both linux/amd64 linux/arm64; index old linux/amd64 linux/arm64; index half linux/amd64
  echo '{"schemaVersion":2,"config":{"digest":"sha256:c"},"layers":[]}' > "$tmp/stub/single"
}
# answers KEY ANSWER...: what the stub answers KEY, call by call.
answers(){ local key="$1"; shift; printf '%s\n' "$@" > "$tmp/stub/${key//\//_}"; }
# read_image ARGS...: the script; its exit code is in rc, its output in $tmp/out.
read_image(){
  PATH="$tmp/bin:$PATH" STUB="$tmp/stub" REGISTRY_TRIES=3 REGISTRY_WAIT_SECONDS=0 bash "$S" "$@" > "$tmp/out" 2>&1; rc=$?
}
calls(){ grep -cxF "$1" "$tmp/stub/log"; }

IMAGE=r.example/acme/continuo-ui:abc123

scenario; answers "inspect $IMAGE" both
read_image platforms "$IMAGE"
assert "platforms: an image of both platforms passes with one read" '[ "$rc" -eq 0 ] && [ "$(calls "inspect $IMAGE")" = 1 ]'
assert "platforms: it prints the platforms it found" 'grep -q "linux/amd64" "$tmp/out" && grep -q "linux/arm64" "$tmp/out"'

scenario; answers "inspect $IMAGE" missing missing both
read_image platforms "$IMAGE"
assert "platforms: an image that is found at the third try passes" '[ "$rc" -eq 0 ] && [ "$(calls "inspect $IMAGE")" = 3 ]'

scenario; answers "inspect $IMAGE" missing
read_image platforms "$IMAGE"
assert "platforms: an image that is never found fails after the last try" '[ "$rc" -ne 0 ] && [ "$(calls "inspect $IMAGE")" = 3 ]'

for lacking in half single; do
  scenario; answers "inspect $IMAGE" "$lacking"
  read_image platforms "$IMAGE"
  assert "platforms: an image that lacks a platform fails at once, naming it (${lacking})" '[ "$rc" -ne 0 ] && [ "$(calls "inspect $IMAGE")" = 1 ] && grep -q "$IMAGE is missing linux/arm64" "$tmp/out"'
done

scenario; answers "inspect $IMAGE" denied
read_image platforms "$IMAGE"
assert "platforms: a read the registry denies fails at once" '[ "$rc" -ne 0 ] && [ "$(calls "inspect $IMAGE")" = 1 ]'

AMD="pull $IMAGE linux/amd64"
scenario; answers "$AMD" ok
read_image pull "$IMAGE" linux/amd64
assert "pull: a platform that is found is pulled once" '[ "$rc" -eq 0 ] && [ "$(calls "$AMD")" = 1 ]'

scenario; answers "$AMD" missing noblob ok
read_image pull "$IMAGE" linux/amd64
assert "pull: a platform that is found at the third try passes" '[ "$rc" -eq 0 ] && [ "$(calls "$AMD")" = 3 ]'

scenario; answers "$AMD" missing
read_image pull "$IMAGE" linux/amd64
assert "pull: a platform that is never found fails after the last try" '[ "$rc" -ne 0 ] && [ "$(calls "$AMD")" = 3 ]'

scenario; answers "$AMD" denied
read_image pull "$IMAGE" linux/amd64
assert "pull: a pull the registry denies fails at once" '[ "$rc" -ne 0 ] && [ "$(calls "$AMD")" = 1 ]'

BASE=r.example/acme/continuo-base:v1
DIGEST="sha256:$(printf 'a%.0s' {1..64})"; PUSHED="r.example/acme/continuo-base@${DIGEST}"
AMD="pull r.example/acme/continuo-base@sha256:both-amd64 linux/amd64"; ARM="pull r.example/acme/continuo-base@sha256:both-arm64 linux/arm64"
# base V1 PUSHED: the answers for the tag and for the digest of the push, each a
# list of words, with both platforms of the push there to pull.
base(){
  scenario
  # shellcheck disable=SC2086 # each argument is a list of answers
  { answers "inspect $BASE" $1; answers "inspect $PUSHED" $2; }
  answers "$AMD" ok; answers "$ARM" ok
}

base both both
read_image whole "$BASE" "$DIGEST"
assert "whole: a tag that names the push, with both platforms, passes" '[ "$rc" -eq 0 ]'
assert "whole: it pulls each platform of the push by the digest of its own" '[ "$(calls "$AMD")" = 1 ] && [ "$(calls "$ARM")" = 1 ]'

base "missing old both" "missing both"
read_image whole "$BASE" "$DIGEST"
assert "whole: it waits while the tag is not found or still names an earlier push" '[ "$rc" -eq 0 ] && [ "$(calls "inspect $BASE")" = 3 ] && grep -q "earlier push" "$tmp/out"'

base old both
read_image whole "$BASE" "$DIGEST"
assert "whole: a tag that never names the push fails after the last try, and nothing is pulled" '[ "$rc" -ne 0 ] && [ "$(calls "inspect $BASE")" = 3 ] && ! grep -q "^pull" "$tmp/stub/log"'

base half half
read_image whole "$BASE" "$DIGEST"
assert "whole: an image that lacks a platform fails at once" '[ "$rc" -ne 0 ] && [ "$(calls "inspect $BASE")" = 1 ] && grep -q "is missing linux/arm64" "$tmp/out"'

base both both; answers "$ARM" lag noblob ok
read_image whole "$BASE" "$DIGEST"
assert "whole: a layer that is not found yet is asked for again" '[ "$rc" -eq 0 ] && [ "$(calls "$ARM")" = 3 ]'

base both both; answers "$ARM" lag
read_image whole "$BASE" "$DIGEST"
assert "whole: a layer that is never found fails" '[ "$rc" -ne 0 ] && [ "$(calls "$ARM")" = 3 ]'

scenario
for args in "" "platforms" "platforms $IMAGE extra" "pull $IMAGE" "whole $BASE" "whole $BASE sha256:" "whole $BASE $IMAGE" "other $IMAGE"; do
  # shellcheck disable=SC2086 # each case splits into its arguments
  read_image $args
  assert "'${args}' is a usage error" '[ "$rc" -eq 2 ] && grep -q "usage" "$tmp/out" && [ ! -s "$tmp/stub/log" ]'
done
exit "$fail"
