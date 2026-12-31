#!/usr/bin/env bash
# Builds images with docker buildx bake and pushes them, and pushes again when
# the registry does not know a layer yet. ghcr.io can accept a layer and, for a
# short time after, refuse the image that names it with "blob unknown to
# registry". Another try pushes the images that are left: the builder keeps
# what it built, so no build step runs again. Any other failure ends the script
# at once.
#
# PUSH_TRIES (default 6) tries, PUSH_WAIT_SECONDS (default 20) apart.
#
# Usage: scripts/ci-push-images.sh <docker buildx bake argument>...
set -uo pipefail

[ "$#" -gt 0 ] || { echo "usage: ci-push-images.sh <docker buildx bake argument>..." >&2; exit 2; }
tries="${PUSH_TRIES:-6}"
wait_seconds="${PUSH_WAIT_SECONDS:-20}"
log="$(mktemp "${TMPDIR:-/tmp}/ci-push-images.XXXXXX")" || exit 1
trap 'rm -f "$log"' EXIT

for ((try = 1; ; try++)); do
  docker buildx bake --progress plain "$@" 2>&1 | tee "$log"
  rc="${PIPESTATUS[0]}"
  [ "$rc" -ne 0 ] || exit 0
  # The last lines hold the error that ended the bake; an earlier line can be a
  # build cache's, which ends nothing (cache_to in docker-bake.hcl).
  if ! sed -n '/^ERROR: /,$p' "$log" | grep -q 'blob unknown to registry'; then
    exit "$rc"
  fi
  if [ "$try" -ge "$tries" ]; then
    echo "ci-push-images: the registry still refuses a layer it accepted, after ${tries} tries" >&2
    exit "$rc"
  fi
  echo "::warning::The registry does not know a layer it just accepted; try $((try + 1)) of ${tries} follows in ${wait_seconds} s."
  sleep "$wait_seconds"
done
