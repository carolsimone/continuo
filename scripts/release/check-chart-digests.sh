#!/usr/bin/env bash
# Refuse a packaged chart that names a continuo image without its digest. The
# release workflow runs it on the chart it is about to push, after
# pin-image-digests.sh has recorded the digests, so no published chart names a
# continuo image by a tag alone.
#
# It renders the package with its default values, as `helm install --version`
# does, and with each engine the chart supports, and fails when a reference to
# an image of continuo-images.txt or to a continuo-python-runtime-<engine> image
# lacks @sha256:<64 hex>. It also fails when the package's record
# (files/image-digests.yaml) lacks an image of continuo-images.txt, so an image
# no default render names is covered too. The quickstart datastore images are
# not continuo's own: like every datastore image, the MinIO server and client
# that continuo mirrors into its namespace (continuo-minio, continuo-mc) are
# named by the tag their values set, and this check leaves them out.
#
# Usage: check-chart-digests.sh <chart.tgz> <image-repository-prefix>
#   <image-repository-prefix> is the chart's global.imageRepositoryPrefix
#   (the registry owner, such as carolsimone).
set -euo pipefail

usage="usage: check-chart-digests.sh <chart.tgz> <image-repository-prefix>"
PACKAGE="${1:?$usage}"
PREFIX="${2:?$usage}"
# shellcheck source=lib/images.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/images.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/check-chart-digests.XXXXXX")"
trap 'rm -rf "$tmp"' EXIT

tar -xzf "$PACKAGE" -C "$tmp"
chart="$tmp/continuo"
names="$(continuo_images)"
engines="$(supported_engines "$chart")"

problems=()
for name in $names; do
  grep -qE "^  ${name}:\$" "${chart}/files/image-digests.yaml" \
    || problems+=("files/image-digests.yaml records no digest for continuo-${name}")
done

helm template continuo "$chart" > "$tmp/render"
# An engine other than the bundled Postgres's needs a destination of the Job
# network policy (networkPolicy.jobs.destinations), or the render fails; the
# images it names do not depend on it.
for eng in $engines; do
  helm template continuo "$chart" --set "validation.engine=${eng}" \
    --set validation.createWarehouseSecret=false \
    --set-json 'networkPolicy.jobs.destinations=[{"cidr":"10.0.0.0/8","ports":[443]}]' >> "$tmp/render"
done
pattern="${PREFIX}/continuo-($(printf '%s\n' $names | paste -sd'|' -)|python-runtime-[a-z0-9-]+)[:@][^\"' ]*"
refs="$(grep -oE "$pattern" "$tmp/render" | sort -u || true)"
[ -n "$refs" ] || problems+=("the chart renders no continuo image under ${PREFIX}/ (check the chart's global.imageRepositoryPrefix)")
while read -r ref; do
  [ -n "$ref" ] || continue
  [[ "$ref" =~ @sha256:[0-9a-f]{64}$ ]] || problems+=("the chart names ${ref} without a digest")
done <<< "$refs"

if [ "${#problems[@]}" -gt 0 ]; then
  echo "ERROR: ${PACKAGE} does not name every continuo image by digest:" >&2
  printf '  %s\n' "${problems[@]}" >&2
  exit 1
fi
echo "${PACKAGE} names every continuo image by digest ($(wc -l <<< "$refs" | tr -d ' ') references)."
