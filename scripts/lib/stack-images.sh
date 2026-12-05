#!/usr/bin/env bash
# The images of the local stack, as docker-bake.hcl defines them on top of the
# build services of docker-compose.yml. Sourced by scripts/setup.sh,
# scripts/ci-pull-images.sh and scripts/check-stack-images.sh.
#
# docker-bake.hcl has two groups:
#   - e2e: every image the running stack and its e2e suite use. ci-sharded's
#     images job pushes this group to the GitHub Container Registry, and each
#     e2e shard pulls it.
#   - stack: e2e plus the base images the others build on (continuo-base,
#     dbt-base), which scripts/setup.sh builds and loads.
#
# Each target has one tag. With STACK_REGISTRY empty it is the image's local
# name, the one compose, kind and the local registry look up. With
# STACK_REGISTRY and STACK_TAG set it is <STACK_REGISTRY>:<target>-<STACK_TAG>,
# and with STACK_CACHE set each target reads and writes a registry cache at
# <STACK_CACHE>:<target>.

# stack_bake <repo dir> <bake args...>: runs docker buildx bake in <repo dir> on
# docker-compose.yml and docker-bake.hcl. STACK_PROJECT is compose's project
# name for <repo dir>, so the local tag of a build service with no image is the
# name compose gives it (<project>-<service>).
stack_bake() {
  local dir="$1"; shift
  local project
  project="$(cd "$dir" && docker compose config --format json \
    | python3 -c 'import json, sys; print(json.load(sys.stdin).get("name") or "")')" || return 1
  [ -n "$project" ] || { echo "stack_bake: compose names no project in ${dir}" >&2; return 1; }
  (cd "$dir" && STACK_PROJECT="$project" docker buildx bake -f docker-compose.yml -f docker-bake.hcl "$@")
}

# stack_print <repo dir> <group>: the bake definition of <group> as JSON, with
# the current STACK_* environment. bake's progress lines are dropped; its
# error is printed when it fails.
stack_print() {
  local err out rc
  err="$(mktemp "${TMPDIR:-/tmp}/stack_print.XXXXXX")"
  out="$(stack_bake "$1" --print "$2" 2>"$err")"; rc=$?
  [ "$rc" -eq 0 ] || cat "$err" >&2
  rm -f "$err"
  [ "$rc" -eq 0 ] && printf '%s\n' "$out"
  return "$rc"
}

# stack_build_images <repo dir>: builds every image of the stack group and
# loads it into the image store. With SKIP_IMAGE_BUILD=1 it builds nothing:
# scripts/ci-pull-images.sh has put the images there, and it checks that every
# image of the e2e group is in the image store under its local name, failing
# with the list of those that are not.
stack_build_images() {
  local dir="$1"
  if [ "${SKIP_IMAGE_BUILD:-}" != 1 ]; then
    echo "Building the stack's images (docker-bake.hcl, group stack)..."
    stack_bake "$dir" --load stack
    return
  fi
  echo "SKIP_IMAGE_BUILD=1: building no image; checking the e2e group's images are in the image store..."
  local def missing
  def="$(STACK_REGISTRY='' STACK_TAG='' STACK_CACHE='' stack_print "$dir" e2e)" || return 1
  missing="$(jq -r '.group.e2e.targets[] as $t | .target[$t].tags[0]' <<<"$def" | while read -r image; do
    docker image inspect "$image" >/dev/null 2>&1 || echo "$image"
  done)"
  if [ -n "$missing" ]; then
    echo "stack_build_images: SKIP_IMAGE_BUILD=1, but these images are not in the image store:" >&2
    sed 's/^/  /' <<<"$missing" >&2
    return 1
  fi
}

# stack_image_pairs <repo dir> <registry> <tag>: one line per target of the e2e
# group, "<registry image> <local name>", in target order.
stack_image_pairs() {
  local dir="$1" registry="$2" tag="$3" remote local
  remote="$(STACK_REGISTRY="$registry" STACK_TAG="$tag" STACK_CACHE='' stack_print "$dir" e2e)" || return 1
  local="$(STACK_REGISTRY='' STACK_TAG='' STACK_CACHE='' stack_print "$dir" e2e)" || return 1
  jq -nr --argjson r "$remote" --argjson l "$local" '
    $r.group.e2e.targets[] as $t
    | "\($r.target[$t].tags[0]) \($l.target[$t].tags[0])"'
}
