#!/usr/bin/env bash
# The platforms continuo publishes each image for. Sourced by push-image.sh,
# which builds them, and by read-pushed-image.sh, which checks them.
# shellcheck disable=SC2034 # the scripts that source this file read it
IMAGE_PLATFORMS=(linux/amd64 linux/arm64)
