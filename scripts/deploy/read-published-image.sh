#!/usr/bin/env bash
# Reads an image the workflow has just pushed, and asks again while the
# registry does not find it. ghcr.io can accept an image and, for a short time
# after, not find its name or a part of it. An error a later try can get past
# (scripts/lib/registry-errors.sh, which also says how many tries there are) is
# the only one that is asked again: an image that lacks a platform, or a read
# the registry denies, fails at once.
#
# Usage:
#   read-published-image.sh platforms <image>
#     The image has a variant for each of the platforms continuo is published
#     for, linux/amd64 and linux/arm64.
#   read-published-image.sh pull <image> <platform>
#     Pulls that variant into the image store.
#   read-published-image.sh whole <image> <other tag of the same push>
#     For a tag that moves from push to push, such as continuo-base:v1: the tag
#     names what <other tag>, which no earlier push had, names; the image has
#     both platforms; and every layer of both can be pulled. A later job can
#     then build on the tag without getting an earlier push.
#
# It needs docker with buildx, and jq. Exit code 2 is a usage error.
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../lib/registry-errors.sh"

PLATFORMS=(linux/amd64 linux/arm64)
# The image was pushed a moment ago, so one that is missing will be found too.
KINDS="lag transient missing"

usage() {
  echo "usage: read-published-image.sh platforms <image> | pull <image> <platform> | whole <image> <other tag of the same push>" >&2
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
    echo "$1 still names an earlier push." >&2
    echo "ERROR: $1: not found" >&2
    return 1
  fi
  printf '%s\n' "$got"
}

# require_platforms <image> <index>: fails unless the index lists PLATFORMS,
# naming each one it lacks.
require_platforms() {
  local have want missing=0
  have="$(jq -r '.manifests[]?.platform | "\(.os)/\(.architecture)"' <<<"$2")" || return 1
  echo "$1 has the platforms:"
  echo "$have"
  for want in "${PLATFORMS[@]}"; do
    if ! grep -qx "$want" <<<"$have"; then
      echo "::error::$1 is missing ${want}"
      missing=1
    fi
  done
  return "$missing"
}

# pull <image> <platform>
pull() {
  registry_retry "$KINDS" "$1" docker pull --quiet --platform "$2" "$1"
}

case "${1:-}:$#" in
  platforms:2)
    found="$(registry_retry "$KINDS" "$2" index "$2")" || exit 1
    require_platforms "$2" "$found" || exit 1 ;;
  pull:3)
    pull "$2" "$3" || exit 1 ;;
  whole:3)
    pushed="$(registry_retry "$KINDS" "$3" index "$3")" || exit 1
    found="$(registry_retry "$KINDS" "$2" index_of_push "$2" "$pushed")" || exit 1
    require_platforms "$2" "$found" || exit 1
    for platform in "${PLATFORMS[@]}"; do
      pull "$2" "$platform" || exit 1
    done ;;
  *) usage ;;
esac
