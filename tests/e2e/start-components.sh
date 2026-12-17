#!/usr/bin/env bash
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../scripts/lib/common.sh"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

check_health(){ check_container_health "$1" "$2" "${3:-/health}"; }
start_component(){ start_go_component "$1" "$3"; }

log_info "Starting all components..."

# Start the run-controller first (dependency for others)
start_component "run-controller" "run-controller" "run-controller"
check_health "run-controller" 8082 || exit 1

# Copy kubeconfig so catalog can run kubectl during e2e tests
docker exec catalog mkdir -p /root/.kube
docker cp kubeconfig/kubeconfig.yaml catalog:/root/.kube/config 2>/dev/null || log_warn "No kubeconfig found — catalog kubectl will not work"
docker network connect kind catalog 2>/dev/null || true

start_component "catalog" "catalog" "catalog"

# execution-controller runs every attempt on the worker, which connects out to
# its worker port (50057) through the forward proxy worker-proxy. Its /ready
# answers once its consumers run; the check allows two minutes for its build
# and boot, and the worker port is awaited as well.
start_component "execution-controller" "execution-controller" "execution-controller"

# Check health of all started components
check_health "catalog" 8087 || exit 1
check_container_health "execution-controller" 8084 "/ready" 60 || exit 1
wait_for_tcp_port execution-controller 50057 || exit 1

# The second execution-controller instance, which the test of a worker's lease
# moving starts and stops, is created stopped: its container exists for the
# test to start, and nothing else runs it. It is created anew each time, so one
# an interrupted test left running, or one on a network compose has since
# replaced, is not kept.
log_info "Creating the second execution-controller instance, stopped..."
(cd "${REPO_ROOT}" && docker compose --profile second-instance create --force-recreate execution-controller-2) || {
  log_error "Failed to create execution-controller-2"
  exit 1
}

# release-controller (release API + stream consumers) runs in
# docker-compose alongside the other stream components. The e2e release-promote
# test reaches its HTTP API at release-controller:8088 over the compose network,
# and its consumers drive the candidate-parse → validation → promotion loop. It
# also serves ReleaseQuery on 50056, which the e2e `continuo release notices`
# run dials; /healthz answers before the gRPC listener binds, so wait for the
# port as well.
start_component "release-controller" "release-controller" "release-controller"
check_health "release-controller" 8088 "/healthz" || exit 1
wait_for_tcp_port release-controller 50056 || exit 1

start_component "remediation" "remediation" "remediation"
check_health "remediation" 8090 "/healthz" || exit 1

# egress-proxy carries the outbound HTTP of agent-remediation and agent-chat
# (HTTP_PROXY in docker-compose.yml), so it listens before either starts. Its
# health port answers once the allowlist is loaded; the proxy port is awaited
# separately because that is the one the agents dial.
start_component "egress-proxy" "egress-proxy" "egress-proxy"
check_health "egress-proxy" 8093 "/ready" || exit 1
wait_for_tcp_port egress-proxy 3128 || exit 1

start_component "agent-remediation" "agent-remediation" "agent-remediation"
check_health "agent-remediation" 8092 "/healthz" || exit 1

# dead-letter-controller stores the dead letters every consumer and outbox
# relay publishes, and serves DeadLetterService on 50055: the dead-letter e2e
# lists and redrives through it. /health answers before the gRPC listener
# binds, so wait for the port as well.
start_component "dead-letter-controller" "dead-letter-controller" "dead-letter-controller"
check_health "dead-letter-controller" 8096 "/ready" || exit 1
wait_for_tcp_port dead-letter-controller 50055 || exit 1

log_info "Starting topology-controller..."
docker exec -d topology-controller bash -c "cd /app && PYTHONPATH=/app/proto uv run python main.py > /tmp/mc.log 2>&1"
sleep 3
log_info "topology-controller started"

log_info "Starting agent-chat..."
docker exec -d agent-chat bash -c "cd /app/agent-chat && go run . > /tmp/agent-chat.log 2>&1"
log_info "Waiting for agent-chat to compile and start (this may take 20-30 seconds)..."
sleep 20
check_health "agent-chat" 8091 || exit 1
# Also wait for the gRPC listener (50053): the chat e2e dials it through the
# ui relay, and /health (always 200) can come up before the port binds.
log_info "Waiting for agent-chat gRPC port 50053..."
wait_for_tcp_port agent-chat 50053

log_info "Compiling and uploading dbt manifests..."
docker exec dbt-compile-and-load \
  uv run python -m dbt_upload load --projects-dir /app/projects --release-id e2e-baseline
log_info "dbt manifests uploaded, sealed, to canonical keys (tenants/default/projects/<project>/e2e-baseline/manifest.json)"
log_info "NOTE: the e2e writes release-controller's production pointers from the per-project image tags in tests/e2e/.image-tags, which setup.sh / provision-k8s-test-env.sh write"

log_info "All components started successfully!"
