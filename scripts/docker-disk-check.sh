#!/usr/bin/env bash
# Fails when Docker's disk has less than a minimum of free space, so a command
# that needs Docker stops before it does any work instead of failing part-way
# with "no space left on device", far from the cause. The message gives the
# free space, what Docker could free, and the commands that free it.
#
# It removes no image, volume or container, because every stack on the machine
# shares the disk. All it leaves there is the small alpine image it runs.
#
# On macOS Docker runs in a virtual machine (colima, Docker Desktop) whose disk
# is not the Mac's, so the script asks a container: the root file system of a
# container lies on the disk that holds Docker's images.
#
# Usage: scripts/docker-disk-check.sh <min GB>
#   <min GB> is a whole number above 0. 1 GB is 1024^3 bytes, as in `df -h`.
# Exit status: 0 enough room, 1 too little, 2 wrong usage or free space that
# cannot be read.
set -uo pipefail
# A decimal point in the message, whatever the language of the shell.
export LC_ALL=C

ALPINE_IMAGE="alpine:3.25@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e"

min_gb="${1:-}"
if ! [[ "$min_gb" =~ ^[1-9][0-9]*$ ]]; then
  echo "usage: scripts/docker-disk-check.sh <min GB>" >&2
  exit 2
fi

# df's line for / ends "<free KB> <use%> /". docker's own messages, such as the
# progress of the image pull, come in the same output and match nothing.
answer="$(docker run --rm --network none "$ALPINE_IMAGE" df -Pk / 2>&1)"
free_kb="$(awk '$NF == "/" && $(NF - 2) ~ /^[0-9]+$/ { print $(NF - 2) }' <<<"$answer")"
if [ -z "$free_kb" ]; then
  # A disk that is completely full has no room for the container or its image.
  if grep -qi 'no space left on device' <<<"$answer"; then
    free_kb=0
  else
    echo "ERROR: cannot read the free space of Docker's disk. Docker answered:" >&2
    printf '%s\n' "$answer" >&2
    exit 2
  fi
fi

# Rounded down, so a disk just under the minimum never reads as the minimum.
free_gb="$(awk -v kb="$free_kb" 'BEGIN { printf "%.1f", int(kb * 10 / 1048576) / 10 }')"
if [ "$free_kb" -ge $((min_gb * 1048576)) ]; then
  echo "Docker's disk has ${free_gb} GB free (${min_gb} GB needed)."
  exit 0
fi

{
  echo "ERROR: Docker's disk has ${free_gb} GB free, and this command needs ${min_gb} GB."
  echo
  echo "What Docker could free (docker system df):"
  docker system df
  echo
  echo "The owner of this machine can free space with these commands, then run this one again."
  echo "They reach what every stack on the machine left behind, not only this one:"
  echo "  docker builder prune     # removes build cache no build uses"
  echo "  docker image prune -a    # removes every image no container uses"
} >&2
exit 1
