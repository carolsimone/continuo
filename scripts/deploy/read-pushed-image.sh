#!/usr/bin/env bash
# Reads an image the workflow has just pushed, and asks again while the
# registry does not find it. ghcr.io can accept an image and, for a short time
# after, not find its name or a part of it. An error a later try can get past
# (scripts/lib/registry-errors.sh, which also says how many tries there are) is
# the only one that is asked again: an image that lacks a platform, or a read
# the registry denies, fails at once.
#
# Usage:
#   read-pushed-image.sh platforms <image>
#     The image has a variant for each platform of image-platforms.sh.
#   read-pushed-image.sh pull <image> <platform>
#     Pulls that variant into the image store.
#   read-pushed-image.sh whole <image> <digest>
#     For a tag that moves from push to push, such as continuo-base:v1: the tag
#     names the push of that <digest> (sha256:...); the image has every platform;
#     and every layer of each can be pulled. A later job can then build on the
#     tag. Only the digest tells one push from another: when a run is started
#     again, each of its tags can still name the image of its first try.
#
# It needs docker with buildx, and jq. Exit code 2 is a usage error.
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../lib/registry-errors.sh"
source "$(dirname "${BASH_SOURCE[0]}")/image-platforms.sh"

usage() {
  echo "usage: read-pushed-image.sh platforms <image> | pull <image> <platform> | whole <image> <digest, sha256:...>" >&2
  exit 2
}

# index <image>: prints the image's index, as the registry holds it.
index() {
  docker buildx imagetools inspect --raw "$1"
}

# index_of_push <image> <index>: prints the image's index once it is <index>.
# A registry that still answers with an earlier push has not found this one.
index_of_push() {
  local got
  got="$(index "$1")" || return 1
  if [ "$got" != "$2" ]; then
    echo "ERROR: $1 still names an earlier push" >&2
    return 1
  fi
  printf '%s\n' "$got"
}

# require_platforms <image> <index>: fails unless the index lists every
# platform, naming each one it lacks.
require_platforms() {
  local have want missing=0
  have="$(jq -r '.manifests[]?.platform | "\(.os)/\(.architecture)"' <<<"$2")" || return 1
  echo "$1 has the platforms:"
  echo "$have"
  for want in "${IMAGE_PLATFORMS[@]}"; do
    if ! grep -qx "$want" <<<"$have"; then
      echo "::error::$1 is missing ${want}"
      missing=1
    fi
  done
  return "$missing"
}

# pull <image> <platform>
pull() {
  registry_retry read-back "$1" docker pull --quiet --platform "$2" "$1"
}

case "${1:-}:$#" in
  platforms:2)
    found="$(registry_retry read-back "$2" index "$2")" || exit 1
    require_platforms "$2" "$found" || exit 1 ;;
  pull:3)
    pull "$2" "$3" || exit 1 ;;
  whole:3)
    [[ "$3" =~ ^sha256:[0-9a-f]{64}$ ]] || usage
    push="${2%:*}@$3"
    pushed="$(registry_retry read-back "$push" index "$push")" || exit 1
    found="$(registry_retry read-back "$2" index_of_push "$2" "$pushed")" || exit 1
    require_platforms "$2" "$found" || exit 1
    # Each platform is pulled by the digest of its own manifest: docker's image
    # store refuses a second platform under the digest of the index.
    for platform in "${IMAGE_PLATFORMS[@]}"; do
      digest="$(jq -r --arg p "$platform" 'first(.manifests[] | select("\(.platform.os)/\(.platform.architecture)" == $p)).digest' <<<"$found")" || exit 1
      pull "${2%:*}@${digest}" "$platform" || exit 1
    done ;;
  *) usage ;;
esac
