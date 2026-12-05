#!/usr/bin/env bash
# Pulls every image of docker-bake.hcl's e2e group that ci-sharded's images job
# pushed, <registry>:<target>-<tag>, and tags each one with its local name, the
# name scripts/setup.sh would have built it under. scripts/setup.sh run with
# SKIP_IMAGE_BUILD=1 then builds nothing. Up to four pulls run at once.
#
# A pull that fails fails the script and names the image. The images job's
# images expire (scripts/ci-expire-images.sh), so a job re-run after that
# finds none; re-running every job of the run builds them again.
#
# Usage: scripts/ci-pull-images.sh <registry> <tag>
# Environment: STACK_DBT_TAG, the local tag of the dbt project images
# (docker-bake.hcl's default when unset).
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${HERE}/lib/stack-images.sh"

registry="${1:?usage: ci-pull-images.sh <registry> <tag>}"
tag="${2:?usage: ci-pull-images.sh <registry> <tag>}"

pairs="$(stack_image_pairs "${HERE}/.." "$registry" "$tag")"
[ -n "$pairs" ] || { echo "ci-pull-images: docker-bake.hcl's e2e group names no image" >&2; exit 1; }

echo "Pulling $(wc -l <<<"$pairs" | tr -d ' ') images from ${registry} (tag suffix ${tag})..."
failed="$(cut -d' ' -f1 <<<"$pairs" | xargs -P 4 -I{} sh -c \
  'docker pull -q "$1" >/dev/null 2>&1 || echo "$1"' _ {})"
if [ -n "$failed" ]; then
  echo "ci-pull-images: could not pull these images (an image expires a few days after its run; re-run every job of the run to build them again):" >&2
  sed 's/^/  /' <<<"$failed" >&2
  exit 1
fi

while read -r remote local; do
  docker tag "$remote" "$local"
  echo "  ${local} <- ${remote}"
done <<<"$pairs"
echo "Pulled every image of the e2e group."
