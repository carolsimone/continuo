#!/usr/bin/env bash
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../scripts/lib/common.sh"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../scripts/lib/registry.sh"

# Script directory
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K8S_DIR="${SCRIPT_DIR}/k8s"

log_info "Deploying execution-controller for E2E tests..."

# Step 1: Detect docker bridge IP
log_info "Detecting docker bridge IP..."
DOCKER_BRIDGE_IP=$(docker network inspect bridge --format='{{(index .IPAM.Config 0).Gateway}}' 2>/dev/null || echo "")

if [ -z "$DOCKER_BRIDGE_IP" ]; then
    log_error "Failed to detect docker bridge IP"
    exit 1
fi

log_info "Docker bridge IP: ${DOCKER_BRIDGE_IP}"

# Export for envsubst
export DOCKER_BRIDGE_IP

# scripts/setup.sh or provision-k8s-test-env.sh built every image, loaded
# execution-controller's into kind and pushed every Job image to the local
# registry (scripts/lib/registry.sh). Without the record they write there is
# nothing for the Jobs to pull, so the deploy stops. The registry is started
# again if it stopped, and the kind nodes are pointed at it again, which a
# recreated cluster needs. Every kind node then pulls each recorded image: a
# registry that registry_start had to run again holds none of them, so the
# deploy stops here instead of every Job failing on its pull, and a recreated
# node gets the images before a Job's start timeout runs.
registry_check_record "${SCRIPT_DIR}/.image-digests" || exit 1
registry_start || exit 1
registry_attach_cluster continuo || exit 1
registry_pull_on_cluster continuo "${SCRIPT_DIR}/.image-digests" || {
  log_error "the local registry does not hold every image ${SCRIPT_DIR}/.image-digests names: run tests/e2e/provision-k8s-test-env.sh, which pushes them again"
  exit 1
}

log_info "Applying k8s manifests..."

cd "${K8S_DIR}"

# The start-timeout and dormant-node e2e tests apply the e2e-no-pods
# ResourceQuota, which forbids every new pod in the namespace, and delete it
# when they end. Delete one a killed test run left behind, or no pod could
# start here, this Deployment's included.
log_info "Removing any e2e-no-pods ResourceQuota left behind..."
kubectl delete resourcequota e2e-no-pods -n default --ignore-not-found=true

# The Job pods read their S3 keys from this Secret (JOB_S3_SECRET_NAME); a Job
# pod referencing a missing Secret never starts.
log_info "Applying the Job S3 Secret..."
kubectl apply -f job-s3-secret.yaml || {
    log_error "Failed to apply Job S3 Secret"
    exit 1
}

# The worker PKI (execution-controller-worker-pki) and the worker's two
# Secrets; each one that exists is kept, as the chart keeps them.
log_info "Applying the worker PKI and the worker's Secrets..."
bash "${SCRIPT_DIR}/../../scripts/worker-pki.sh" apply "${SCRIPT_DIR}/../../compose/worker-pki" default || {
    log_error "Failed to apply the worker's Secrets"
    exit 1
}

# Every Job pod runs under this ServiceAccount (JOB_SERVICE_ACCOUNT), which
# holds no permission and mounts no token; a Job whose ServiceAccount is
# missing gets no pod.
log_info "Applying the Job ServiceAccount..."
kubectl apply -f job-service-account.yaml || {
    log_error "Failed to apply the Job ServiceAccount"
    exit 1
}

# Apply execution-controller
log_info "Deploying execution-controller..."
envsubst < execution-controller-deployment.yaml | registry_pin_refs "${SCRIPT_DIR}/.image-digests" | kubectl apply -f - || {
    log_error "Failed to apply execution-controller manifest"
    exit 1
}

# Apply the worker's forward proxy, then the worker, which connects to
# execution-controller's worker port through it.
log_info "Deploying the worker's proxy..."
kubectl apply -f worker-proxy.yaml || {
    log_error "Failed to apply the worker-proxy manifest"
    exit 1
}

# Apply the worker, which connects to execution-controller's worker port.
log_info "Deploying the worker..."
registry_pin_refs "${SCRIPT_DIR}/.image-digests" < worker-deployment.yaml | kubectl apply -f - || {
    log_error "Failed to apply the worker manifest"
    exit 1
}

# Step 4.5: Force rollout restart to use new images
log_info "Restarting deployment to use new image..."
kubectl rollout restart deployment/execution-controller deployment/worker-proxy deployment/worker -n default || {
    log_error "Failed to restart deployment"
    exit 1
}

# Step 5: Wait for rollout to fully complete (all old pods terminated, all new
# pods Ready). `rollout status` is stricter than `wait --for=condition=available`,
# which only requires minReplicas Ready and can return while old pods are still
# terminating — leaving a window where `kubectl port-forward deployment/...`
# from the e2e suite can attach to a dying pod, producing a "K8s component
# unhealthy after port-forward" failure on the first test that runs.
log_info "Waiting for rollout to complete (timeout: 120s)..."

kubectl rollout status deployment/execution-controller -n default --timeout=120s || {
    log_error "execution-controller rollout did not complete"
    log_info "Pod logs:"
    kubectl logs -l app=execution-controller -n default --tail=50 || true
    exit 1
}

kubectl rollout status deployment/worker-proxy -n default --timeout=120s || {
    log_error "worker-proxy rollout did not complete"
    kubectl logs -l app=worker-proxy -n default --tail=50 || true
    exit 1
}

kubectl rollout status deployment/worker -n default --timeout=120s || {
    log_error "worker rollout did not complete"
    kubectl logs -l app=worker -n default --tail=50 || true
    exit 1
}

log_info "Rollout complete (no terminating pods, all new pods Ready)"

# rollout status passing implies the readinessProbe (which hits /ready, so
# Postgres and Redis are reachable too) has succeeded for every new pod and
# no old pods remain.
log_info "execution-controller verified healthy via readinessProbe (kubectl rollout status passed)"
