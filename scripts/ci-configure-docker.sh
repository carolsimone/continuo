#!/usr/bin/env bash
# Configures a CI runner's Docker daemon for the e2e stack, then restarts it:
# it turns on the containerd image store (the `containerd-snapshotter`
# feature), with which the default docker driver can also export build cache.
#
# Every other setting of daemon.json is kept. The script prints the file it
# wrote and the daemon's storage driver and data folder once it is back.
#
# Usage: scripts/ci-configure-docker.sh
# Environment: DOCKER_DAEMON_JSON (default /etc/docker/daemon.json).
set -euo pipefail

cfg="${DOCKER_DAEMON_JSON:-/etc/docker/daemon.json}"

current="{}"
if sudo test -s "$cfg"; then
  current="$(sudo cat "$cfg")"
fi
jq '.features = ((.features // {}) + {"containerd-snapshotter": true})' <<<"$current" \
  | sudo tee "${cfg}.new" >/dev/null
sudo mv "${cfg}.new" "$cfg"
sudo cat "$cfg"

sudo systemctl restart docker
docker info --format 'driver={{.Driver}} root={{.DockerRootDir}} status={{json .DriverStatus}}'
