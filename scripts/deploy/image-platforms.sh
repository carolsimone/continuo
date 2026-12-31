#!/usr/bin/env bash
# The platforms of the images deploy.yml and publish-base.yml publish. Sourced
# by push-image.sh, which builds them, and by read-pushed-image.sh, which checks
# them.
# shellcheck disable=SC2034 # the scripts that source this file read it
IMAGE_PLATFORMS=(linux/amd64 linux/arm64)
