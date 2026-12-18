#!/usr/bin/env bash
# Test for pin-image-digests.sh, the step of release.yml that records the digest
# of every continuo image in the chart it publishes, and for the chart's image
# helpers that read that record. A stub docker answers `buildx imagetools
# inspect <ref> --format <template>` from $STUB_DIGESTS (lines of
# "<ref> <digest>"), so no registry is touched, the way docker buildx (v0.30.1
# checked) answers it: `{{json .Manifest.Digest}}` prints the digest as a JSON
# string, while a template that starts with `{{.Manifest`, such as
# `{{.Manifest.Digest}}`, prints the whole image index for people to read.
# helm renders a copy of the real chart.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; S="${HERE}/pin-image-digests.sh"; ROOT="$(cd "${HERE}/../.." && pwd)"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/pin-image-digests_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }

mkdir -p "$tmp/bin"
cat > "$tmp/bin/docker" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
[ "$1 $2 $3" = "buildx imagetools inspect" ] || { echo "unexpected docker call: $*" >&2; exit 2; }
[ "$5" = "--format" ] || { echo "unexpected docker call: $*" >&2; exit 2; }
digest="$(awk -v ref="$4" '$1 == ref { print $2 }' "$STUB_DIGESTS")"
[ -n "$digest" ] || { echo "ERROR: $4: not found" >&2; exit 1; }
case "$6" in
'{{json .Manifest.Digest}}') printf '"%s"' "$digest" ;;
'{{.Manifest'*) printf 'Name:      %s\nMediaType: application/vnd.oci.image.index.v1+json\nDigest:    %s\n' "$4" "$digest" ;;
*) echo "unexpected format: $6" >&2; exit 2 ;;
esac
STUB
chmod +x "$tmp/bin/docker"

# shellcheck source=lib/images.sh
source "${HERE}/lib/images.sh"
images=()
while read -r name; do images+=("$name"); done < <(continuo_images)
engines=()
while read -r eng; do engines+=("$eng"); done < <(supported_engines "${ROOT}/deploy/continuo")
runtime_tag="$(default_runtime_tag "${ROOT}/deploy/continuo")"

# digest_of N: a well-formed digest unique to N.
digest_of(){ printf 'sha256:%064x' "$1"; }
: > "$tmp/digests"
i=1
for name in "${images[@]}"; do
  echo "ghcr.io/acme/continuo-${name}:v9.9.9 $(digest_of $i)" >> "$tmp/digests"; i=$((i + 1))
done
for eng in "${engines[@]}"; do
  echo "ghcr.io/acme/continuo-python-runtime-${eng}:${runtime_tag} $(digest_of $i)" >> "$tmp/digests"; i=$((i + 1))
done

# fresh_chart: a copy of the real chart, its record of digests as the source tree has it.
fresh_chart(){ rm -rf "$tmp/chart"; cp -R "${ROOT}/deploy/continuo" "$tmp/chart"; }
pin(){ PATH="$tmp/bin:$PATH" STUB_DIGESTS="$1" bash "$S" "$tmp/chart" v9.9.9 acme >"$tmp/out" 2>&1; rc=$?; }
render(){ helm template continuo "$tmp/chart" "$@" > "$tmp/render" 2>>"$tmp/out"; }
record="$tmp/chart/files/image-digests.yaml"

fresh_chart
render
assert "the source tree records no digest, so the chart names every continuo image by tag" \
  "! grep -qE 'continuo-[a-z0-9-]+:[^@[:space:]\"]*@sha256:' \"$tmp/render\" && grep -qE 'continuo-run-controller:0\.0\.0-dev\"' \"$tmp/render\""

pin "$tmp/digests"
assert "it records the digest of every image the release publishes" "[ $rc -eq 0 ] && \
  grep -q 'run-controller:' \"$record\" && grep -q \"digest: $(digest_of 1)\" \"$record\" && \
  [ \"\$(grep -c 'tag: v9.9.9' \"$record\")\" -eq ${#images[@]} ]"
assert "it records the digest of each engine's runtime image at the chart's default tag" \
  "[ \"\$(grep -c \"tag: ${runtime_tag}\" \"$record\")\" -eq ${#engines[@]} ] && grep -q \"python-runtime-${engines[${#engines[@]}-1]}:\" \"$record\""

render --set global.imageTag=v9.9.9
assert "the chart names an image by the digest recorded for the tag it renders" \
  "grep -q \"continuo-run-controller:v9.9.9@$(digest_of 1)\" \"$tmp/render\" && \
   grep -q \"continuo-dbt:v9.9.9@\" \"$tmp/render\" && grep -q \"continuo-s3-sidecar:v9.9.9@\" \"$tmp/render\" && \
   grep -qE \"continuo-python-runtime-postgres:${runtime_tag}@sha256:[0-9a-f]{64}\" \"$tmp/render\""

# With the worker on, a Job image named by tag alone in a chart that records
# digests fails the render (the worker would refuse its Jobs), naming the value.
: > "$tmp/out"; render --set global.imageTag=v1.0.0; rc=$?
assert "an image a Job runs at another tag than the recorded one fails the render, naming global.imageTag" \
  "[ $rc -ne 0 ] && grep -q 'global.imageTag=\"v1.0.0\"' \"$tmp/out\" && grep -q 'continuo-dbt:v1.0.0 by tag alone' \"$tmp/out\""
: > "$tmp/out"; render --set global.imageTag=v9.9.9 --set validation.imageTag=v9.0.0; rc=$?
assert "a validation image at another tag than the recorded one fails the render, naming validation.imageTag" \
  "[ $rc -ne 0 ] && grep -q 'validation.imageTag=\"v9.0.0\"' \"$tmp/out\" && grep -q 'continuo-python-runtime-postgres:v9.0.0 by tag alone' \"$tmp/out\""

render --set global.imageTag=v9.9.9 --set global.imageRegistry=registry.acme.com
assert "a copy of the image in another registry keeps the digest" \
  "grep -q \"registry.acme.com/carolsimone/continuo-run-controller:v9.9.9@$(digest_of 1)\" \"$tmp/render\""

: > "$tmp/out"; render --set global.imageTag=v9.9.9 --set global.imageRegistry=; rc=$?
assert "images side-loaded onto the nodes (no registry) have no registry digest, so with the worker on the render fails, naming global.imageRegistry" \
  "[ $rc -ne 0 ] && grep -q 'global.imageRegistry is empty' \"$tmp/out\""

fresh_chart
grep -v 'continuo-worker:' "$tmp/digests" > "$tmp/digests-no-worker"
pin "$tmp/digests-no-worker"
assert "an image the registry does not have fails the step and records nothing" \
  "[ $rc -ne 0 ] && grep -q 'ghcr.io/acme/continuo-worker:v9.9.9' \"$tmp/out\" && cmp -s \"$record\" \"${ROOT}/deploy/continuo/files/image-digests.yaml\""

fresh_chart
sed 's/ sha256:.*/ sha256:short/' "$tmp/digests" > "$tmp/digests-bad"
pin "$tmp/digests-bad"
assert "a digest that is not one fails the step and records nothing" \
  "[ $rc -ne 0 ] && grep -q 'sha256:short' \"$tmp/out\" && cmp -s \"$record\" \"${ROOT}/deploy/continuo/files/image-digests.yaml\""

fresh_chart
sed -i.bak 's/\$supported := list "postgres" "trino" "duckdb"/$supported := (list "postgres" "trino" "duckdb")/' "$tmp/chart/charts/continuo-lib/templates/_common.tpl"
pin "$tmp/digests"
assert "a chart with no engine list it can read fails the step, saying so" \
  "[ $rc -ne 0 ] && grep -q 'no supported engine list' \"$tmp/out\""

# continuo-worker, the chart of the worker alone, is pinned the same way. Its
# library chart and policy file are links into deploy/continuo, so the copy
# follows them (cp -L), as helm package does.
rm -rf "$tmp/chart"; cp -RL "${ROOT}/deploy/continuo-worker" "$tmp/chart"
pin "$tmp/digests"
assert "it records the digest of every image in continuo-worker too" "[ $rc -eq 0 ] && \
  grep -q 'worker:' \"$record\" && [ \"\$(grep -c 'tag: v9.9.9' \"$record\")\" -eq ${#images[@]} ]"
render -f "$tmp/chart/values.example.yaml" --set global.imageTag=v9.9.9
assert "continuo-worker names the worker's image, continuo-dbt and the validation runtime by digest" \
  "grep -qE \"continuo-worker:v9.9.9@sha256:[0-9a-f]{64}\" \"$tmp/render\" && \
   grep -qE 'CONTINUO_DBT_IMAGE: \"ghcr.io/carolsimone/continuo-dbt:v9.9.9@sha256:[0-9a-f]{64}\"' \"$tmp/render\" && \
   grep -qE \"continuo-python-runtime-postgres:${runtime_tag}@sha256:[0-9a-f]{64}\" \"$tmp/render\""
: > "$tmp/out"; render -f "$tmp/chart/values.example.yaml" --set global.imageTag=v1.0.0; rc=$?
assert "continuo-worker fails the render on an image a Job runs by tag alone, naming global.imageTag" \
  "[ $rc -ne 0 ] && grep -q 'global.imageTag=\"v1.0.0\"' \"$tmp/out\""

matrix="$(grep -oE '\{image: "[a-z0-9-]+"' "${ROOT}/.github/workflows/deploy.yml" | cut -d'"' -f2 | sort)"
assert "continuo-images.txt lists exactly the images deploy.yml's build-publish matrix publishes" \
  "[ -n \"$matrix\" ] && [ \"$matrix\" = \"\$(continuo_images | sort)\" ]"

assert "release.yml pins the digests before it packages the chart" \
  "awk '/pin-image-digests.sh/ { pin = NR } /helm package/ { pkg = NR } END { exit !(pin && pkg && pin < pkg) }' \"${ROOT}/.github/workflows/release.yml\""

exit "$fail"
