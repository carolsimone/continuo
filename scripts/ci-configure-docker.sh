#!/usr/bin/env bash
# Configures a CI runner's Docker daemon for the e2e stack, then restarts it.
#
#   * It turns on the containerd image store (the `containerd-snapshotter`
#     feature), with which the default docker driver can also export build
#     cache.
#   * When the spare mount (/mnt on GitHub-hosted runners) is a disk of its own
#     with more free space than /, Docker keeps its data there
#     (`data-root` = <spare mount>/docker).
#
# Every other setting of daemon.json is kept. The script prints the file it
# wrote and the daemon's storage driver and data folder once it is back.
#
# Usage: scripts/ci-configure-docker.sh
# Environment: DOCKER_DAEMON_JSON (default /etc/docker/daemon.json) and
# DOCKER_SPARE_MOUNT (default /mnt).
set -euo pipefail

cfg="${DOCKER_DAEMON_JSON:-/etc/docker/daemon.json}"
spare="${DOCKER_SPARE_MOUNT:-/mnt}"

# avail_bytes PATH / device PATH: one value from df's last line for PATH, or
# nothing when PATH is not a mount df can read.
avail_bytes(){ { df --output=avail -B1 "$1" 2>/dev/null || true; } | tail -1 | tr -d ' '; }
device(){ { df --output=source "$1" 2>/dev/null || true; } | tail -1 | tr -d ' '; }

root_free="$(avail_bytes /)"
root_dev="$(device /)"
spare_free="$(avail_bytes "$spare")"
spare_dev="$(device "$spare")"

data_root=""
if [ -n "$spare_dev" ] && [ "$spare_dev" != "$root_dev" ] \
  && [ "${spare_free:-0}" -gt "${root_free:-0}" ]; then
  data_root="${spare}/docker"
  sudo mkdir -p "$data_root"
fi

current="{}"
if sudo test -s "$cfg"; then
  current="$(sudo cat "$cfg")"
fi
jq --arg dr "$data_root" \
  '.features = ((.features // {}) + {"containerd-snapshotter": true})
   | if $dr != "" then .["data-root"] = $dr else . end' <<<"$current" \
  | sudo tee "${cfg}.new" >/dev/null
sudo mv "${cfg}.new" "$cfg"
sudo cat "$cfg"

sudo systemctl restart docker
docker info --format 'driver={{.Driver}} root={{.DockerRootDir}} status={{json .DriverStatus}}'
