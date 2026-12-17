#!/usr/bin/env bash
# Test for check-chart-digests.sh, the step of release.yml that refuses to
# publish a chart that names a continuo image without its digest. It packages
# copies of the real chart with helm: one whose record of digests is complete,
# one with an image missing from it, and one with the empty record of the source
# tree.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; S="${HERE}/check-chart-digests.sh"; ROOT="$(cd "${HERE}/../.." && pwd)"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/check-chart-digests_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }

# shellcheck source=lib/images.sh
source "${HERE}/lib/images.sh"
images=()
while read -r name; do images+=("$name"); done < <(continuo_images)
engines=()
while read -r eng; do engines+=("$eng"); done < <(supported_engines "${ROOT}/deploy/continuo")
runtime_tag="$(default_runtime_tag "${ROOT}/deploy/continuo")"

# package SKIP [CHART]: packages a copy of CHART (continuo when not given) at
# app version v9.9.9 whose record holds a digest for every image but SKIP, and
# prints the package's path. The copy follows links (cp -L), as continuo-worker
# carries its library chart and policy file as links into deploy/continuo.
package(){
  local skip="$1" chart="${2:-continuo}" i=1 name eng
  rm -rf "$tmp/pkg" "$tmp/${chart}"; mkdir -p "$tmp/pkg"; cp -RL "${ROOT}/deploy/${chart}" "$tmp/${chart}"
  if [ "$skip" != all ]; then
    {
      echo "images:"
      for name in "${images[@]}"; do
        [ "$name" = "$skip" ] || printf '  %s:\n    tag: v9.9.9\n    digest: sha256:%064x\n' "$name" "$i"; i=$((i + 1))
      done
      for eng in "${engines[@]}"; do
        [ "python-runtime-${eng}" = "$skip" ] || printf '  python-runtime-%s:\n    tag: %s\n    digest: sha256:%064x\n' "$eng" "$runtime_tag" "$i"; i=$((i + 1))
      done
    } > "$tmp/${chart}/files/image-digests.yaml"
  fi
  helm package "$tmp/${chart}" --version 9.9.9 --app-version v9.9.9 -d "$tmp/pkg" >/dev/null 2>&1
  echo "$tmp/pkg/${chart}-9.9.9.tgz"
}
check(){ bash "$S" "$1" carolsimone >"$tmp/out" 2>&1; rc=$?; }

check "$(package none)"
assert "a chart that names every continuo image by digest passes" "[ $rc -eq 0 ] && grep -q 'by digest' \"$tmp/out\""

check "$(package worker)"
assert "an image the record lacks fails the check, named" "[ $rc -ne 0 ] && grep -q 'continuo-worker' \"$tmp/out\""

last_engine="${engines[${#engines[@]}-1]}"
check "$(package "python-runtime-${last_engine}")"
assert "an engine's runtime image the record lacks fails the check, named" \
  "[ $rc -ne 0 ] && grep -q \"python-runtime-${last_engine}\" \"$tmp/out\""

bash "$S" "$(package none)" acme >"$tmp/out" 2>&1; rc=$?
assert "a chart whose images sit under another owner than the one given fails the check, saying so" \
  "[ $rc -ne 0 ] && grep -q 'renders no continuo image under acme/' \"$tmp/out\""

check "$(package all)"
assert "the source tree's empty record fails the check" "[ $rc -ne 0 ] && grep -q 'continuo-run-controller' \"$tmp/out\""

check "$(package none continuo-worker)"
assert "continuo-worker, which names every continuo image it runs by digest, passes" "[ $rc -eq 0 ] && grep -q 'by digest' \"$tmp/out\""

check "$(package worker continuo-worker)"
assert "continuo-worker whose record lacks the worker's image fails the check, named" "[ $rc -ne 0 ] && grep -q 'continuo-worker' \"$tmp/out\""

check "$(package all continuo-worker)"
assert "continuo-worker with the source tree's empty record fails the check" "[ $rc -ne 0 ] && grep -q 'continuo-worker:' \"$tmp/out\""

assert "release.yml packages, checks and pushes continuo-worker beside continuo" \
  "grep -q 'for chart in continuo continuo-worker' \"${ROOT}/.github/workflows/release.yml\""

assert "release.yml checks the packaged chart before it pushes it" \
  "awk '/check-chart-digests.sh/ { c = NR } /helm push/ { p = NR } END { exit !(c && p && c < p) }' \"${ROOT}/.github/workflows/release.yml\""

exit "$fail"
