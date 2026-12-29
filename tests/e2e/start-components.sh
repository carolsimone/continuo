#!/usr/bin/env bash
# Makes the running stack ready for the e2e suite. `docker compose up -d` has
# started every component already, each as its container's main process, so this
# starts no component: it
#   1. starts the container the suite runs in, e2e-runner,
#   2. creates the second execution-controller instance, stopped,
#   3. restarts, with its compose settings, each component that still holds a
#      setting an interrupted test gave it,
#   4. waits until every component answers its readiness check and listens on the
#      ports the suite dials, asking them all at the same time,
#   5. compiles the dbt manifests and uploads them.
#
# Usage: tests/e2e/start-components.sh
set -euo pipefail

cd "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../.."
source scripts/lib/common.sh

# How long the components have to answer, together.
READY_SECONDS=300

# The readiness check of each component and the ports the suite dials. A
# component can answer /health before it reaches its database, and a gRPC port
# can open after its readiness check answers, so both are awaited.
# execution-controller's 50057 is the port the worker connects to, and
# egress-proxy's 3128 the one the agents send their requests through.
ENDPOINTS=(
  http://run-controller:8082/ready
  http://catalog:8087/ready
  http://execution-controller:8084/ready
  http://release-controller:8088/healthz
  http://remediation:8090/healthz
  http://egress-proxy:8093/ready
  http://agent-remediation:8092/healthz
  http://dead-letter-controller:8096/ready
  http://agent-chat:8091/ready
  http://topology-controller:8086/ready
  tcp://run-controller:50051
  tcp://catalog:50052
  tcp://agent-chat:50053
  tcp://dead-letter-controller:50055
  tcp://release-controller:50056
  tcp://execution-controller:50057
  tcp://egress-proxy:3128
)

# Its image comes with the stack's (scripts/lib/stack-images.sh). --no-deps
# leaves the stack's containers as they are.
log_info "Starting the e2e runner..."
docker compose --profile e2e up -d --no-deps --no-build e2e-runner

# The test of a worker's lease moving starts and stops this instance. It is
# created anew each time, so one an interrupted test left running, or one on a
# network compose has since replaced, is not kept.
log_info "Creating the second execution-controller instance, stopped..."
docker compose --profile second-instance create --no-build --force-recreate execution-controller-2

# The components whose settings the tests change are those with the x-overridable
# entrypoint of docker-compose.yml.
overridable="$(docker compose config --format json |
  jq -r '.services[] | select((.entrypoint // []) | join(" ") | contains("/tmp/override.env")) | .container_name')"
# shellcheck disable=SC2086 # a list of container names
clear_overrides $overridable

log_info "Waiting for every component..."
if ! wait_for_endpoints e2e-runner "$READY_SECONDS" "${ENDPOINTS[@]}"; then
  docker compose ps -a >&2
  docker compose logs --tail 40 >&2
  exit 1
fi

log_info "Compiling and uploading dbt manifests..."
docker exec dbt-compile-and-load \
  uv run python -m dbt_upload load --projects-dir /app/projects --release-id e2e-baseline
log_info "dbt manifests uploaded, sealed, to canonical keys (tenants/default/projects/<project>/e2e-baseline/manifest.json)"
log_info "NOTE: the e2e writes release-controller's production pointers from the per-project image tags in tests/e2e/.image-tags, which setup.sh / provision-k8s-test-env.sh write"
