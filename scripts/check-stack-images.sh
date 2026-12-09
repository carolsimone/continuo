#!/usr/bin/env bash
# Fails if docker-bake.hcl does not define the stack's images the way
# scripts/setup.sh, tests/e2e/provision-k8s-test-env.sh and ci-sharded's
# images job and e2e shards rely
# on (scripts/lib/stack-images.sh describes the file):
#   - every service docker-compose.yml builds and starts with no profile is a
#     target of the e2e group, so a shard that pulls the group holds every
#     image compose would otherwise build;
#   - every target of the stack group has exactly one local tag, no two share
#     one, and a target named after a compose build service (of any profile)
#     is tagged with the image compose gives that service;
#   - with a registry set, every target of the e2e group has exactly the tag
#     <registry>:<target>-<tag>, and reads and writes the registry cache
#     <cache>:<target> (mode=max), and is labelled org.continuo.ci-run=<tag>,
#     so each run pushes image versions of its own, which
#     scripts/ci-expire-images.sh expires by age;
#   - every image scripts/lib/registry.sh pushes to the local registry by name
#     (CONTINUO_JOB_IMAGES and the fixture images) is the local tag of a target
#     of the e2e group and of the provision group, which
#     tests/e2e/provision-k8s-test-env.sh builds;
#   - every image scripts/setup.sh loads into kind (`kind load docker-image`)
#     is the local tag of a target of the stack group, which it builds, and
#     every image tests/e2e/provision-k8s-test-env.sh loads is the local tag
#     of a target of the provision group, so an image is never built beside
#     the bake file, where ci-sharded's e2e shards, which pull the e2e group,
#     would not have it.
#
# Usage: scripts/check-stack-images.sh [repo dir]   (default: this repository)
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${HERE}/lib/stack-images.sh"
DIR="${1:-${HERE}/..}"
command -v jq >/dev/null || { echo "check-stack-images: jq is required" >&2; exit 1; }

compose="$(cd "$DIR" && docker compose config --format json)" || { echo "check-stack-images: docker compose config failed in ${DIR}" >&2; exit 1; }
compose_all="$(cd "$DIR" && docker compose --profile '*' config --format json)" || { echo "check-stack-images: docker compose --profile '*' config failed in ${DIR}" >&2; exit 1; }
local_def="$(STACK_REGISTRY='' STACK_TAG='' STACK_CACHE='' stack_print "$DIR" stack)" || { echo "check-stack-images: docker buildx bake --print stack failed in ${DIR}" >&2; exit 1; }
provision_def="$(STACK_REGISTRY='' STACK_TAG='' STACK_CACHE='' stack_print "$DIR" provision)" || { echo "check-stack-images: docker buildx bake --print provision failed in ${DIR}" >&2; exit 1; }
remote_def="$(STACK_REGISTRY=registry.example/ci STACK_TAG=t1 STACK_CACHE=registry.example/cache stack_print "$DIR" e2e)" || { echo "check-stack-images: docker buildx bake --print e2e failed in ${DIR}" >&2; exit 1; }

[ -f "$DIR/scripts/lib/registry.sh" ] || { echo "check-stack-images: ${DIR} has no scripts/lib/registry.sh" >&2; exit 1; }
# shellcheck disable=SC2086 # CONTINUO_JOB_IMAGES is a list of image names.
registry_images="$( (source "$DIR/scripts/lib/registry.sh" \
  && printf '%s\n' $CONTINUO_JOB_IMAGES "$PY_FIXTURE_IMAGE" "$PY_MISMATCH_IMAGE" "$NAMED_USER_IMAGE") \
  | jq -R . | jq -s .)" || { echo "check-stack-images: could not read the image names of scripts/lib/registry.sh" >&2; exit 1; }

violations="$(jq -nr --argjson c "$compose" --argjson ca "$compose_all" --argjson l "$local_def" --argjson r "$remote_def" --argjson reg "$registry_images" --argjson p "$provision_def" '
  # The targets of a group, its nested groups expanded.
  def members($def; $g): [$def.group[$g].targets[] | if $def.group[.] then members($def; .)[] else . end];
  members($r; "e2e") as $e2e
  | members($l; "stack") as $stack
  | ($c.services | to_entries | map(select(.value.build))) as $builds
  | (
      # Every compose build service is pulled with the e2e group.
      ($builds[] | .key as $s | select(any($e2e[]; . == $s) | not) | $s
        | "compose builds \(.) but the e2e group of docker-bake.hcl has no target \(.)"),
      # The stack group holds the e2e group.
      ($e2e[] as $t | select(any($stack[]; . == $t) | not) | $t
        | "target \(.) is in the e2e group but not in the stack group"),
      # One local tag per target.
      ($stack[] | . as $t | ($l.target[$t].tags // []) | select(length != 1)
        | "target \($t) has \(length) local tags, want one: \(.)"),
      # A target named after a compose build service, of any profile, is
      # the image of that service, under the name compose gives it.
      ($ca.services | to_entries[] | select(.value.build) | .key as $s
        | select(any($stack[]; . == $s))
        | (.value.image // "\($ca.name)-\($s)") as $want
        | ($l.target[$s].tags // [])[0] as $got
        | select(($got // "" | sub(":latest$"; "")) != ($want | sub(":latest$"; "")))
        | "target \($s) is tagged \($got) locally, but compose names its image \($want)"),
      # Every image scripts/lib/registry.sh pushes to the local registry is
      # one the e2e group builds.
      ([$e2e[] | ($l.target[.].tags // [])[0]] as $built
        | $reg[] | select(. != "") | . as $img | select(any($built[]; . == $img) | not)
        | "scripts/lib/registry.sh pushes \($img), but no target of the e2e group builds it"),
      # ... and one tests/e2e/provision-k8s-test-env.sh builds.
      ([members($p; "provision")[] | ($p.target[.].tags // [])[0]] as $built
        | $reg[] | select(. != "") | . as $img | select(any($built[]; . == $img) | not)
        | "scripts/lib/registry.sh pushes \($img), but no target of the provision group builds it"),
      # No two targets share a local tag.
      ([$stack[] | . as $t | {t: $t, tag: (($l.target[$t].tags // [])[0] // "" | sub(":latest$"; ""))}]
        | map(select(.tag != "")) | group_by(.tag)[] | select(length > 1)
        | "targets \(map(.t) | join(", ")) share the local tag \(.[0].tag)"),
      # The registry tag and cache follow the target name.
      ($e2e[] | . as $t | $r.target[$t] as $d
        | ( (select(($d.tags // []) != ["registry.example/ci:\($t)-t1"])
              | "target \($t) is tagged \($d.tags // []) in the registry, want [registry.example/ci:\($t)-t1]"),
            (select(([$d["cache-from"][]? | select(.type == "registry" and .ref == "registry.example/cache:\($t)")] | length) != 1)
              | "target \($t) does not read the registry cache registry.example/cache:\($t)"),
            (select(($d.labels // {})["org.continuo.ci-run"] != "t1")
              | "target \($t) is not labelled org.continuo.ci-run=<tag> in the registry, so two runs could push one image version"),
            (select(([$d["cache-to"][]? | select(.type == "registry" and .ref == "registry.example/cache:\($t)" and .mode == "max")] | length) != 1)
              | "target \($t) does not write the registry cache registry.example/cache:\($t) with mode=max") ))
    )')" || { echo "check-stack-images: could not read the bake definition" >&2; exit 1; }

# kind_load_violations <script> <group> <bake definition>: one violation per
# image <script> loads into kind that is no target of <group> tags locally.
kind_load_violations() {
  local script="$1" group="$2" def="$3" built img
  [ -f "$DIR/$script" ] || return 0
  built="$(jq -r --arg g "$group" '
    def members($def; $g): [$def.group[$g].targets[] | if $def.group[.] then members($def; .)[] else . end];
    members(.; $g)[] as $t | (.target[$t].tags // [])[0] // empty' <<<"$def")" || return 1
  grep -oE 'kind load docker-image [^[:space:]]+' "$DIR/$script" | awk '{ print $4 }' | tr -d "\"'" |
    while IFS= read -r img; do
      grep -qxF "$img" <<<"$built" ||
        echo "${script} loads ${img} into kind, but no target of the ${group} group of docker-bake.hcl builds it"
    done
}
kind_violations="$(kind_load_violations scripts/setup.sh stack "$local_def"; kind_load_violations tests/e2e/provision-k8s-test-env.sh provision "$provision_def")" ||
  { echo "check-stack-images: could not read the bake definition" >&2; exit 1; }
violations="$(printf '%s\n%s\n' "$violations" "$kind_violations" | grep .)"

if [ -n "$violations" ]; then
  while IFS= read -r v; do echo "STACK IMAGES VIOLATION: ${v}" >&2; done <<<"$violations"
  exit 1
fi
echo "Stack images OK: docker-bake.hcl builds every image docker-compose.yml builds"
