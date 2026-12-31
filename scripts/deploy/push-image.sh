#!/usr/bin/env bash
# Builds one image for the platforms of image-platforms.sh and pushes it, through
# scripts/ci-push-images.sh, which does it again when the registry does not
# know yet what it has just accepted. The action .github/actions/push-image
# runs it.
#
# The build cache is GitHub's (type=gha), one scope per image. A cache that
# cannot be stored fails no build. buildx reads the address and the token of
# the cache from ACTIONS_CACHE_SERVICE_V2, ACTIONS_CACHE_URL,
# ACTIONS_RESULTS_URL and ACTIONS_RUNTIME_TOKEN. GitHub gives them to an
# action's own program and not to a script, so the action hands them on. With
# no token the image is built without the cache.
#
# The image carries a provenance record (mode=max) that names the workflow run
# that built it, so each run's push has a digest of its own. The script writes
# the digest to GITHUB_OUTPUT as digest=sha256:...
#
# Environment:
#   BUILD_CONTEXT  the folder the image is built from
#   DOCKERFILE     its Dockerfile, from the repository's root
#   TAGS           the full tags to push, one per line; blank lines are left out
#   BUILD_ARGS     build arguments, NAME=value, one per line, or empty
#   CACHE_SCOPE    the name of its build cache
#   GITHUB_SERVER_URL, GITHUB_REPOSITORY, GITHUB_RUN_ID, GITHUB_RUN_ATTEMPT
#                  the run, as GitHub sets them
#   GITHUB_OUTPUT  the file for the outputs of the step, as GitHub sets it
#
# Usage: scripts/deploy/push-image.sh   (from the repository's root)
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/image-platforms.sh"
: "${BUILD_CONTEXT:?BUILD_CONTEXT is empty}" "${DOCKERFILE:?DOCKERFILE is empty}"
: "${TAGS:?TAGS is empty}" "${CACHE_SCOPE:?CACHE_SCOPE is empty}"

# An address that is set and empty would hide the one buildx falls back on.
for name in ACTIONS_CACHE_SERVICE_V2 ACTIONS_CACHE_URL ACTIONS_RESULTS_URL ACTIONS_RUNTIME_TOKEN; do
  [ -n "${!name:-}" ] || unset "$name"
done
if [ -z "${ACTIONS_RUNTIME_TOKEN:-}" ]; then
  echo "::warning::GitHub gave no token for the build cache: ${CACHE_SCOPE} is built without it."
fi

args=()
while IFS= read -r tag; do
  [ -z "$tag" ] || args+=(--tag "$tag")
done <<<"$TAGS"
while IFS= read -r build_arg; do
  [ -z "$build_arg" ] || args+=(--build-arg "$build_arg")
done <<<"${BUILD_ARGS:-}"

metadata="$(mktemp "${TMPDIR:-/tmp}/push-image.XXXXXX")"
trap 'rm -f "$metadata"' EXIT
bash "$(dirname "${BASH_SOURCE[0]}")/../ci-push-images.sh" build "${args[@]}" \
  --file "$DOCKERFILE" \
  --platform "$(IFS=,; echo "${IMAGE_PLATFORMS[*]}")" \
  --cache-from "type=gha,scope=${CACHE_SCOPE}" \
  --cache-to "type=gha,scope=${CACHE_SCOPE},mode=max,ignore-error=true" \
  --attest "type=provenance,mode=max,builder-id=${GITHUB_SERVER_URL}/${GITHUB_REPOSITORY}/actions/runs/${GITHUB_RUN_ID}/attempts/${GITHUB_RUN_ATTEMPT}" \
  --metadata-file "$metadata" \
  --push "$BUILD_CONTEXT"
digest="$(jq -r '."containerimage.digest" // empty' "$metadata")"
if [ -z "$digest" ]; then
  echo "::error::docker gave no digest for the image it pushed"
  exit 1
fi
echo "digest=${digest}" >>"$GITHUB_OUTPUT"
