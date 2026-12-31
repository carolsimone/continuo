#!/usr/bin/env bash
# Builds images with docker buildx and pushes them, and does it again when the
# registry does not know yet what it has just accepted. ghcr.io can accept a
# layer and, for a short time after, refuse the image that names it with "blob
# unknown to registry", or not find a part of the base image that an earlier
# job of the workflow pushed. Another try pushes the images that are left: the
# builder keeps what it built, so no build step runs again. Any other failure
# ends the script at once, such as a build step that fails or an image no
# registry holds.
#
# A build that names its base image with the build argument BASE_IMAGE is tried
# again when the registry does not find that image by its name either, since
# deploy.yml can have pushed it a moment before.
#
# scripts/lib/registry-errors.sh says which errors are worth another try, how
# many tries there are and how long the script waits between two of them.
#
# Usage: scripts/ci-push-images.sh bake|build <docker buildx argument>...
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib/registry-errors.sh"

usage() { echo "usage: ci-push-images.sh bake|build <docker buildx argument>..." >&2; exit 2; }
command="${1:-}"
case "$command" in bake | build) ;; *) usage ;; esac
shift
[ "$#" -gt 0 ] || usage

kinds=lag
base=""
for arg in "$@"; do
  case "$arg" in
    BASE_IMAGE=* | --build-arg=BASE_IMAGE=*)
      base="${arg#*BASE_IMAGE=}"
      kinds="lag missing" ;;
  esac
done
registry_retry "$kinds" "$base" docker buildx "$command" --progress plain "$@"
