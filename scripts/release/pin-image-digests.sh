#!/usr/bin/env bash
# Record, in the chart a release publishes, the digest of every continuo image
# the chart names, so the published chart names each image by digest
# (<image>:<tag>@sha256:…) and a tag moved to other content cannot change what
# an install runs. It writes <chart-dir>/files/image-digests.yaml, which the
# chart's continuo.pinnedImage helper reads.
#
# The images it records:
# - every image of continuo-images.txt, at the release tag
#   (ghcr.io/<owner>/continuo-<name>:<release-tag>), which retag-images.sh has
#   just published;
# - the validation runtime image of each engine the chart supports
#   (ghcr.io/<owner>/continuo-python-runtime-<engine>), at the chart's default
#   validation.imageTag. That image releases from its own repository; the
#   engines come from the chart's own list, and the tag from rendering the
#   chart, so neither is a second copy here.
#
# It looks up every digest before it writes anything, and fails, recording
# nothing, when an image is missing or its digest is not sha256:<64 hex>.
# Requires docker with buildx; the images are public, so no login is needed.
#
# Usage: pin-image-digests.sh <chart-dir> <release-tag> <registry-owner>
set -euo pipefail

usage="usage: pin-image-digests.sh <chart-dir> <release-tag> <registry-owner>"
CHART="${1:?$usage}"
TAG="${2:?$usage}"
OWNER="${3:?$usage}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

engines="$(grep -oE '\$supported := list( "[a-z0-9-]+")+' "${CHART}/templates/_helpers.tpl" | grep -oE '"[a-z0-9-]+"' | tr -d '"')"
[ -n "$engines" ] || { echo "ERROR: no supported engine list (\$supported := list ...) in ${CHART}/templates/_helpers.tpl" >&2; exit 1; }
runtime_tag="$(helm template continuo "$CHART" | grep -oE 'continuo-python-runtime-[a-z0-9-]+:[^"@ ]+' | head -1 | cut -d: -f2)"
[ -n "$runtime_tag" ] || { echo "ERROR: the chart's default render names no continuo-python-runtime image" >&2; exit 1; }

# Each line: <name> <tag>.
pins=""
while read -r name; do
  pins="${pins}${name} ${TAG}"$'\n'
done < <(grep -vE '^[[:space:]]*(#|$)' "${HERE}/continuo-images.txt")
for eng in $engines; do
  pins="${pins}python-runtime-${eng} ${runtime_tag}"$'\n'
done

record="images:"$'\n'
failed=()
while read -r name tag; do
  [ -n "$name" ] || continue
  ref="ghcr.io/${OWNER}/continuo-${name}:${tag}"
  if ! digest="$(docker buildx imagetools inspect "$ref" --format '{{.Manifest.Digest}}' 2>&1)"; then
    failed+=("${ref}: ${digest}")
    continue
  fi
  if ! [[ "$digest" =~ ^sha256:[0-9a-f]{64}$ ]]; then
    failed+=("${ref}: the registry reports ${digest}, not a sha256 digest")
    continue
  fi
  record="${record}  ${name}:"$'\n'"    tag: ${tag}"$'\n'"    digest: ${digest}"$'\n'
  echo "${ref}@${digest}"
done <<< "$pins"

if [ "${#failed[@]}" -gt 0 ]; then
  echo "ERROR: no digest for these images, so no chart is pinned:" >&2
  printf '  %s\n' "${failed[@]}" >&2
  exit 1
fi

{
  echo "# Written by scripts/release/pin-image-digests.sh for the release ${TAG}."
  printf '%s' "$record"
} > "${CHART}/files/image-digests.yaml"
echo "Recorded the digest of every continuo image in ${CHART}/files/image-digests.yaml."
