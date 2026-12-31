#!/usr/bin/env bash
# The images of the local stack, as docker-bake.hcl defines them on top of the
# build services of docker-compose.yml. Sourced by scripts/setup.sh,
# tests/e2e/provision-k8s-test-env.sh, scripts/check-stack-images.sh,
# scripts/install-test/load-chart-images.sh and the Makefile's container tests.
# It needs jq.
#
# docker-bake.hcl has five groups:
#   - e2e: every image the running stack and its e2e suite use. ci-sharded's
#     images job pushes this group to the GitHub Container Registry, and each
#     e2e shard pulls it (stack_build_images in pull mode).
#   - chart: the images of the e2e group that the chart deploy/continuo names,
#     which are the ones a release publishes (stack_chart_target).
#   - stack: e2e plus the base images the others build on (continuo-base,
#     dbt-base), which scripts/setup.sh builds and loads.
#   - provision: the images tests/e2e/provision-k8s-test-env.sh builds, loads
#     into kind and pushes to the local registry.
#   - container-tests: the test images of the compose profile of that name,
#     which `make test-containers` runs (stack_group_images). ci-sharded's
#     images job pushes this group too.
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
  project="$(cd "$dir" && docker compose config --format json | jq -r '.name // ""')" || return 1
  [ -n "$project" ] || { echo "stack_bake: compose names no project in ${dir}" >&2; return 1; }
  (cd "$dir" && STACK_PROJECT="$project" docker buildx bake -f docker-compose.yml -f docker-bake.hcl "$@")
}

# stack_print <repo dir> <group>...: the bake definition of the groups as JSON,
# with the current STACK_* environment. bake's progress lines are dropped; its
# error is printed when it fails.
stack_print() {
  local dir="$1" err out rc; shift
  err="$(mktemp "${TMPDIR:-/tmp}/stack_print.XXXXXX")"
  out="$(stack_bake "$dir" --print "$@" 2>"$err")"; rc=$?
  [ "$rc" -eq 0 ] || cat "$err" >&2
  rm -f "$err"
  [ "$rc" -eq 0 ] && printf '%s\n' "$out"
  return "$rc"
}

# stack_chart_target <name>: the target of docker-bake.hcl that builds the
# image a release publishes as continuo-<name>.
stack_chart_target() {
  case "$1" in
    worker) echo worker-prod ;;
    dbt) echo continuo-dbt ;;
    *) echo "$1" ;;
  esac
}

# stack_build_images <repo dir>: puts every image the stack runs into the
# image store, in one of three modes.
#   - Build (the default): builds every target of the stack group and loads
#     it, BUILD_BATCH targets per bake run (default 2, the base images first),
#     so a small host is not asked to build every image at once. A service a
#     compose profile adds (COMPOSE_PROFILES) that docker-bake.hcl does not
#     build is then built with docker compose.
#   - Pull (STACK_PULL_REGISTRY and STACK_PULL_TAG set): builds nothing. It
#     pulls each image of the e2e group from
#     <STACK_PULL_REGISTRY>:<target>-<STACK_PULL_TAG>, up to four at once, and
#     tags it with its local name. A pull that fails with a transient error
#     gets up to three tries (stack_pull_one). A pull that still fails fails
#     it, naming the image, its tries and docker's last error. When the
#     registry does not hold an image it says so too: ci-sharded's images
#     expire (scripts/ci-expire-images.sh), so a job re-run after that finds
#     none.
#   - SKIP_IMAGE_BUILD=1: builds and pulls nothing.
# In pull and skip mode a service a compose profile adds that docker-bake.hcl
# does not build fails it before it pulls, since compose would build that
# image later, without the base images. Unless it built them, it then checks
# that every image of the e2e group is in the image store under its local
# name, failing with the list of those that are not.
stack_build_images() {
  local dir="$1" extra
  extra="$(stack_compose_only_services "$dir")" || return 1
  if ! stack_builds_images; then
    if [ -n "$extra" ]; then
      echo "stack_build_images: COMPOSE_PROFILES adds services docker-bake.hcl does not build, which compose would build without the base images: $(paste -sd ' ' - <<<"$extra"). Unset COMPOSE_PROFILES, or run without STACK_PULL_REGISTRY and SKIP_IMAGE_BUILD." >&2
      return 1
    fi
    stack_take_images "$dir" e2e
    return
  fi
  stack_build_batches "$dir" stack || return 1
  if [ -n "$extra" ]; then
    echo "Building the services COMPOSE_PROFILES adds: $(paste -sd ' ' - <<<"$extra")"
    # shellcheck disable=SC2086 # extra is a list of service names.
    (cd "$dir" && docker compose build $extra) || return 1
  fi
}

# stack_group_images <repo dir> <group>: puts the images of <group> into the
# image store, in the mode stack_build_images would use. By default it builds
# and loads them, BUILD_BATCH targets per bake run, with the base images they
# build on. With STACK_PULL_REGISTRY and STACK_PULL_TAG set it pulls them, and
# with SKIP_IMAGE_BUILD=1 it does neither; in both it then checks that each one
# is there.
stack_group_images() {
  if stack_builds_images; then
    stack_build_batches "$1" "$2"
  else
    stack_take_images "$1" "$2"
  fi
}

# stack_builds_images: succeeds when the images are to be built here, which is
# neither pull mode (STACK_PULL_REGISTRY) nor skip mode (SKIP_IMAGE_BUILD=1).
stack_builds_images() {
  [ -z "${STACK_PULL_REGISTRY:-}" ] && [ "${SKIP_IMAGE_BUILD:-}" != 1 ]
}

# stack_take_images <repo dir> <group>: puts the images of <group> into the
# image store without building one: pulls them in pull mode, does nothing in
# skip mode, and in both then checks that each one is there.
stack_take_images() {
  local dir="$1" group="$2"
  if [ -n "${STACK_PULL_REGISTRY:-}" ]; then
    [ -n "${STACK_PULL_TAG:-}" ] || { echo "stack_take_images: STACK_PULL_REGISTRY is set but STACK_PULL_TAG is not" >&2; return 1; }
    stack_pull_images "$dir" "$STACK_PULL_REGISTRY" "$STACK_PULL_TAG" "$group" || return 1
  else
    echo "SKIP_IMAGE_BUILD=1: building no image of the ${group} group."
  fi
  stack_require_images "$dir" "$group"
}

# stack_require_images <repo dir> <group>: fails unless every image of <group>
# is in the image store under its local name, listing those that are not.
stack_require_images() {
  local dir="$1" group="$2" def missing
  def="$(STACK_REGISTRY='' STACK_TAG='' STACK_CACHE='' stack_print "$dir" "$group")" || return 1
  missing="$(jq -r --arg g "$group" '.group[$g].targets[] as $t | .target[$t].tags[0]' <<<"$def" | while read -r image; do
    docker image inspect "$image" >/dev/null 2>&1 || echo "$image"
  done)"
  if [ -n "$missing" ]; then
    echo "stack_require_images: these images of the ${group} group are not in the image store:" >&2
    sed 's/^/  /' <<<"$missing" >&2
    return 1
  fi
  echo "Every image of the ${group} group is in the image store."
}

# stack_build_batches <repo dir> <group>: builds and loads every target of
# <group>, in its order, BUILD_BATCH targets per bake run (default 2). A target
# a later run builds on (a target: build context) comes from the build cache.
stack_build_batches() {
  local dir="$1" group="$2" size="${BUILD_BATCH:-2}" def targets=() t batch=()
  [[ "$size" =~ ^[1-9][0-9]*$ ]] || { echo "stack_build_batches: BUILD_BATCH must be a positive whole number, got ${size}" >&2; return 1; }
  def="$(STACK_REGISTRY='' STACK_TAG='' STACK_CACHE='' stack_print "$dir" "$group")" || return 1
  while IFS= read -r t; do targets+=("$t"); done < <(jq -r --arg g "$group" '
    def members($g): [.group[$g].targets[] as $m | if .group[$m] then members($m)[] else $m end];
    members($g)[]' <<<"$def")
  [ "${#targets[@]}" -gt 0 ] || { echo "stack_build_batches: docker-bake.hcl's ${group} group names no target" >&2; return 1; }
  echo "Building ${#targets[@]} images (docker-bake.hcl, group ${group}), ${size} at a time..."
  for t in "${targets[@]}"; do
    batch+=("$t")
    if [ "${#batch[@]}" -ge "$size" ]; then
      stack_bake "$dir" --load "${batch[@]}" || return 1
      batch=()
    fi
  done
  if [ "${#batch[@]}" -gt 0 ]; then
    stack_bake "$dir" --load "${batch[@]}" || return 1
  fi
}

# stack_compose_only_services <repo dir>: the services docker compose would
# build with the current environment (COMPOSE_PROFILES included) that are not
# targets of the e2e group, one per line.
stack_compose_only_services() {
  local dir="$1" compose def
  compose="$(cd "$dir" && docker compose config --format json)" || return 1
  def="$(STACK_REGISTRY='' STACK_TAG='' STACK_CACHE='' stack_print "$dir" e2e)" || return 1
  jq -nr --argjson c "$compose" --argjson d "$def" '
    $c.services | to_entries[] | select(.value.build) | .key as $s
    | select(any($d.group.e2e.targets[]; . == $s) | not) | $s'
}

# stack_pull_images <repo dir> <registry> <tag> <group>: pulls each image of
# <group> from <registry>:<target>-<tag>, up to four at once, each with
# stack_pull_one, and tags it with its local name. Fails before it tags any,
# naming each image it could not pull with its tries and docker's last error,
# and then each image the registry does not hold, which may have expired. It
# fails too when xargs could not run a pull, naming xargs' exit code.
stack_pull_images() {
  local dir="$1" registry="$2" tag="$3" group="$4" registry_def local_def pairs failed missing image name rc=0
  registry_def="$(STACK_REGISTRY="$registry" STACK_TAG="$tag" STACK_CACHE='' stack_print "$dir" "$group")" || return 1
  local_def="$(STACK_REGISTRY='' STACK_TAG='' STACK_CACHE='' stack_print "$dir" "$group")" || return 1
  pairs="$(jq -nr --arg g "$group" --argjson r "$registry_def" --argjson l "$local_def" '
    $r.group[$g].targets[] as $t
    | "\($r.target[$t].tags[0]) \($l.target[$t].tags[0])"')" || return 1
  [ -n "$pairs" ] || { echo "stack_pull_images: docker-bake.hcl's ${group} group names no image" >&2; return 1; }
  echo "Pulling $(wc -l <<<"$pairs" | tr -d ' ') images from ${registry} (tag suffix ${tag})..."
  # shellcheck disable=SC2016 # $1 expands in the bash xargs starts.
  failed="$(export -f stack_pull_one stack_pull_error_kind
    cut -d' ' -f1 <<<"$pairs" | xargs -P 4 -I{} bash -c 'stack_pull_one "$1"' _ {})" || rc=$?
  if [ -n "$failed" ]; then
    echo "stack_pull_images: could not pull these images:" >&2
    cut -d' ' -f2- <<<"$failed" | sed 's/^/  /' >&2
    missing="$(awk '$1 == "missing" { print $2 }' <<<"$failed" | paste -sd ' ' -)"
    if [ -n "$missing" ]; then
      echo "stack_pull_images: the registry does not hold ${missing}. ci-sharded's images expire (scripts/ci-expire-images.sh), and one that has expired needs every job of its run re-run, to build it again." >&2
    fi
  fi
  if [ "$rc" -ne 0 ]; then
    echo "stack_pull_images: the pulls did not run to their end (xargs exited ${rc}); the error printed while pulling says why" >&2
  fi
  [ -z "$failed" ] && [ "$rc" -eq 0 ] || return 1
  while read -r image name; do
    docker tag "$image" "$name" || return 1
    echo "  ${name} <- ${image}"
  done <<<"$pairs"
}

# stack_pull_one <image>: pulls <image>. A pull that fails with a transient
# error is tried again after 5, 15, 30 and 60 s; any other error ends it at
# once. When the pull fails it prints one line: the kind of docker's last
# error (stack_pull_error_kind), the image, how many tries it got and that
# error. It returns 0 whether the pull succeeded or not, so xargs exits
# non-zero only when a command it starts could not run.
stack_pull_one() {
  local image="$1" err kind waits=(5 15 30 60) tries=1
  until err="$(docker pull -q "$image" 2>&1 >/dev/null)"; do
    kind="$(stack_pull_error_kind "$image" "$err")"
    if [ "$kind" != transient ] || [ "$tries" -gt "${#waits[@]}" ]; then
      echo "${kind} ${image} ($([ "$tries" -eq 1 ] && echo "1 try" || echo "${tries} tries")): $(tr '\n' ' ' <<<"$err")"
      return 0
    fi
    sleep "${waits[tries - 1]}"
    tries=$((tries + 1))
  done
}

# stack_pull_error_kind <image> <docker's error>: prints the kind of a failed
# pull of <image>. It reads docker's error with <image>, its repository and
# its tag taken out, so a name such as ui-timeout-fix or ui-run-512 matches no
# kind.
#   - transient: an unexpected status code, a reset connection, a connection
#     the registry closed mid-request (an error that ends in ": EOF"), a
#     timeout or a 5xx status line (such as "503 Service Unavailable"), which
#     a later try can get past. An unexpected status code is transient even when its
#     answer says not found. So is a part of the image that is not found while
#     its name was ("failed to copy: ...: not found"): for a short time after a
#     push, ghcr.io can know an image's name and not yet find its manifest, its
#     configuration or a layer.
#   - missing: manifest unknown, or containerd's "failed to resolve reference
#     ...: not found": the registry does not hold the image.
#   - other: any other error, such as a denied pull or a credential helper
#     that is not installed, which fails at once.
stack_pull_error_kind() {
  local image="$1" msg="$2"
  msg="${msg//"$image"/}"
  msg="${msg//"${image%:*}"/}"
  msg="${msg//"${image##*:}"/}"
  if grep -qiE 'unexpected status code|connection reset|timeout|timed out|deadline exceeded|failed to copy: .*: not found|: (unexpected )?EOF$' <<<"$msg" ||
    grep -qE '(^|[^0-9])5[0-9]{2} [A-Z][a-z]' <<<"$msg"; then
    echo transient
  elif grep -qiE 'manifest unknown|failed to resolve reference.*: not found' <<<"$msg"; then
    echo missing
  else
    echo other
  fi
}
