#!/usr/bin/env bash
# Loads every continuo image the chart deploy/continuo names into a kind
# cluster, built from this checkout, so an install of the chart runs this
# checkout's code and nothing else. ci-sharded's install job runs it before
# run.sh.
#
# The images are docker-bake.hcl's chart group, one for each image a release
# publishes (scripts/release/continuo-images.txt); scripts/check-stack-images.sh
# holds the group to deploy.yml. With STACK_PULL_REGISTRY and STACK_PULL_TAG set
# it pulls them from ci-sharded's images job; without them, as on a pull
# request from a fork or of Dependabot, it builds them
# (stack_group_images in scripts/lib/stack-images.sh).
#
# Each image is loaded under the name the chart resolves, with the tag TAG. Give
# it a tag that no registry holds: the chart's pull policy is IfNotPresent, so
# the cluster runs a loaded image as it is, and an image that is not loaded
# fails the install instead of being pulled from another build.
#
# It needs docker, kind, jq and an existing cluster.
#
# Env:
#   TAG       (required) the tag the chart is installed with (global.imageTag).
#   CLUSTER   the kind cluster to load into (default: install-test).
set -euo pipefail
cd "$(dirname "$0")/../.."
source scripts/lib/stack-images.sh
source scripts/release/lib/images.sh

: "${TAG:?TAG must be set (the image tag the chart is installed with)}"
CLUSTER="${CLUSTER:-install-test}"
VALUES=deploy/continuo/values.yaml

# The chart names an image <imageRegistry>/<imageRepositoryPrefix>/continuo-<name>,
# without the registry when it is empty. run.sh overrides only global.imageTag,
# so both come from the chart's defaults.
global_value(){ awk -v key="$1:" '/^global:/{f=1} f && $1 == key {gsub(/"/,"",$2); print $2; exit}' "$VALUES"; }
registry="$(global_value imageRegistry)"
prefix="$(global_value imageRepositoryPrefix)"
: "${prefix:?could not read global.imageRepositoryPrefix from $VALUES}"
image_base="${registry:+${registry}/}${prefix}/continuo"

names="$(continuo_images)"
stack_group_images "$PWD" chart

definition="$(STACK_REGISTRY='' STACK_TAG='' STACK_CACHE='' stack_print "$PWD" chart)"
images=()
while read -r name; do
  local_image="$(jq -er --arg t "$(stack_chart_target "$name")" '.target[$t].tags[0]' <<<"$definition")" \
    || { echo "load-chart-images: the chart group of docker-bake.hcl builds no image for continuo-${name}" >&2; exit 1; }
  docker tag "$local_image" "${image_base}-${name}:${TAG}"
  images+=("${image_base}-${name}:${TAG}")
done <<<"$names"

echo "Loading ${#images[@]} images into the kind cluster '${CLUSTER}':"
printf '  %s\n' "${images[@]}"
kind load docker-image "${images[@]}" --name "$CLUSTER"
