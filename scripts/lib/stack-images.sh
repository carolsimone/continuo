#!/usr/bin/env bash
# The images of the local stack, as docker-bake.hcl defines them on top of the
# build services of docker-compose.yml. Sourced by scripts/setup.sh,
# tests/e2e/provision-k8s-test-env.sh and scripts/check-stack-images.sh.
#
# docker-bake.hcl has two groups:
#   - e2e: every image the running stack and its e2e suite use. ci-sharded's
#     images job pushes this group to the GitHub Container Registry, and each
#     e2e shard pulls it (stack_build_images in pull mode).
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

# stack_build_images <repo dir>: puts every image the stack runs into the
# image store, in one of three modes.
#   - Build (the default): builds the stack group and loads it.
#   - Pull (STACK_PULL_REGISTRY and STACK_PULL_TAG set): builds nothing. It
#     pulls each image of the e2e group from
#     <STACK_PULL_REGISTRY>:<target>-<STACK_PULL_TAG>, up to four at once, and
#     tags it with its local name. A pull that fails fails it, naming the
#     image and printing docker's error; ci-sharded's images expire
#     (scripts/ci-expire-images.sh), so a job re-run after that finds none.
#   - SKIP_IMAGE_BUILD=1: builds and pulls nothing.
# Unless it built them, it then checks that every image of the e2e group is in
# the image store under its local name, failing with the list of those that
# are not.
stack_build_images() {
  local dir="$1"
  if [ -n "${STACK_PULL_REGISTRY:-}" ]; then
    [ -n "${STACK_PULL_TAG:-}" ] || { echo "stack_build_images: STACK_PULL_REGISTRY is set but STACK_PULL_TAG is not" >&2; return 1; }
    stack_pull_images "$dir" "$STACK_PULL_REGISTRY" "$STACK_PULL_TAG" || return 1
  elif [ "${SKIP_IMAGE_BUILD:-}" = 1 ]; then
    echo "SKIP_IMAGE_BUILD=1: building no image."
  else
    echo "Building the stack's images (docker-bake.hcl, group stack)..."
    stack_bake "$dir" --load stack
    return
  fi
  local def missing
  def="$(STACK_REGISTRY='' STACK_TAG='' STACK_CACHE='' stack_print "$dir" e2e)" || return 1
  missing="$(jq -r '.group.e2e.targets[] as $t | .target[$t].tags[0]' <<<"$def" | while read -r image; do
    docker image inspect "$image" >/dev/null 2>&1 || echo "$image"
  done)"
  if [ -n "$missing" ]; then
    echo "stack_build_images: these images are not in the image store:" >&2
    sed 's/^/  /' <<<"$missing" >&2
    return 1
  fi
  echo "Every image of the e2e group is in the image store."
}

# stack_pull_images <repo dir> <registry> <tag>: pulls each image of the e2e
# group from <registry>:<target>-<tag>, up to four at once, and tags it with
# its local name. Fails before it tags any, naming each image it could not
# pull with docker's error.
stack_pull_images() {
  local dir="$1" registry="$2" tag="$3" registry_def local_def pairs failed image name
  registry_def="$(STACK_REGISTRY="$registry" STACK_TAG="$tag" STACK_CACHE='' stack_print "$dir" e2e)" || return 1
  local_def="$(STACK_REGISTRY='' STACK_TAG='' STACK_CACHE='' stack_print "$dir" e2e)" || return 1
  pairs="$(jq -nr --argjson r "$registry_def" --argjson l "$local_def" '
    $r.group.e2e.targets[] as $t
    | "\($r.target[$t].tags[0]) \($l.target[$t].tags[0])"')" || return 1
  [ -n "$pairs" ] || { echo "stack_pull_images: docker-bake.hcl's e2e group names no image" >&2; return 1; }
  echo "Pulling $(wc -l <<<"$pairs" | tr -d ' ') images from ${registry} (tag suffix ${tag})..."
  # Each failed pull prints one line: the image, then docker's error.
  failed="$(cut -d' ' -f1 <<<"$pairs" | xargs -P 4 -I{} sh -c \
    'err="$(docker pull -q "$1" 2>&1 >/dev/null)" || echo "$1: $(echo "$err" | tr "\n" " ")"' _ {})"
  if [ -n "$failed" ]; then
    echo "stack_pull_images: could not pull these images (one that has expired needs every job of its run re-run, to build it again):" >&2
    sed 's/^/  /' <<<"$failed" >&2
    return 1
  fi
  while read -r image name; do
    docker tag "$image" "$name" || return 1
    echo "  ${name} <- ${image}"
  done <<<"$pairs"
}
