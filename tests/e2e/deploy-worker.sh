#!/usr/bin/env bash
# Deploys the worker into the kind cluster for the e2e suite, from the images
# scripts/setup.sh or provision-k8s-test-env.sh put there (no rebuild): the
# Job images in the local registry, recorded in tests/e2e/.image-digests, and
# the worker's own image, loaded into the kind nodes. The worker connects out
# to the compose execution-controller's worker port through the forward proxy
# worker-proxy, a compose service published only on the docker bridge's
# gateway, where a pod reaches it (HTTPS_PROXY in k8s/worker-deployment.yaml).
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../scripts/lib/common.sh"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../scripts/lib/registry.sh"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
K8S_DIR="${SCRIPT_DIR}/k8s"

log_info "Deploying the worker for E2E tests..."

# The worker reaches worker-proxy, published on the docker bridge's gateway;
# envsubst writes that address into the worker's manifest, and compose binds
# the proxy's ports to the same address (DOCKER_BRIDGE_IP).
log_info "Detecting docker bridge IP..."
DOCKER_BRIDGE_IP=$(docker network inspect bridge --format='{{(index .IPAM.Config 0).Gateway}}' 2>/dev/null || echo "")

if [ -z "$DOCKER_BRIDGE_IP" ]; then
    log_error "Failed to detect docker bridge IP"
    exit 1
fi

log_info "Docker bridge IP: ${DOCKER_BRIDGE_IP}"
export DOCKER_BRIDGE_IP

# scripts/setup.sh or provision-k8s-test-env.sh built every image, loaded the
# worker's into kind and pushed every Job image to the local registry
# (scripts/lib/registry.sh). Without the record they write there is nothing
# for the Jobs to pull, so the deploy stops. The registry is started again if
# it stopped, and the kind nodes are pointed at it again, which a recreated
# cluster needs. Every kind node then pulls each recorded image: a registry
# that registry_start had to run again holds none of them, so the deploy stops
# here instead of every Job failing on its pull, and a recreated node gets the
# images before a Job's start timeout runs.
registry_check_record "${SCRIPT_DIR}/.image-digests" || exit 1
registry_start || exit 1
registry_attach_cluster continuo || exit 1
registry_pull_on_cluster continuo "${SCRIPT_DIR}/.image-digests" || {
  log_error "the local registry does not hold every image ${SCRIPT_DIR}/.image-digests names: run tests/e2e/provision-k8s-test-env.sh, which pushes them again"
  exit 1
}

log_info "Applying k8s manifests..."

cd "${K8S_DIR}"

# execution-controller and the worker's forward proxy run in docker-compose. A
# Deployment of either that the cluster still holds would run beside them, and
# an execution-controller there would consume the same streams, so each is
# deleted, with execution-controller's RBAC and dbt-commands ConfigMap.
log_info "Removing any execution-controller or worker-proxy the cluster holds..."
kubectl delete deployment,service execution-controller worker-proxy -n default --ignore-not-found=true
kubectl delete serviceaccount,role,rolebinding execution-controller -n default --ignore-not-found=true
kubectl delete configmap dbt-commands -n default --ignore-not-found=true

# The start-timeout and dormant-node e2e tests apply the e2e-no-pods
# ResourceQuota, which forbids every new pod in the namespace, and delete it
# when they end. Delete one a killed test run left behind, or no pod could
# start here, the worker's included.
log_info "Removing any e2e-no-pods ResourceQuota left behind..."
kubectl delete resourcequota e2e-no-pods -n default --ignore-not-found=true

# A python project's csv_source role maps the MinIO keys of this Secret; a Job
# pod referencing a missing Secret never starts.
log_info "Applying the Job S3 Secret..."
kubectl apply -f job-s3-secret.yaml || {
    log_error "Failed to apply Job S3 Secret"
    exit 1
}

# Each project's warehouse logins on the compose Postgres and their Secrets,
# and the worker's WORKER_SECRET_ROLES for them (warehouse-logins.sh).
log_info "Creating each project's warehouse logins and Secrets..."
WORKER_SECRET_ROLES="$(bash "${SCRIPT_DIR}/warehouse-logins.sh")" || {
    log_error "Failed to create the warehouse logins"
    exit 1
}
export WORKER_SECRET_ROLES

# The worker PKI (execution-controller-worker-pki) and the worker's two
# Secrets; each one that exists is kept, as the chart keeps them. The compose
# execution-controller reads compose/worker-pki, which worker-pki.sh writes
# from a kept Secret, and reads it when its process starts: a folder this step
# changes reaches it only once its process starts again.
log_info "Applying the worker PKI and the worker's Secrets..."
pki_dir="${REPO_ROOT}/compose/worker-pki"
pki_digest() { (cd "${pki_dir}" 2>/dev/null && cat ca.crt tls.crt token 2>/dev/null) | cksum || true; }
pki_before="$(pki_digest)"
bash "${REPO_ROOT}/scripts/worker-pki.sh" apply "${pki_dir}" default || {
    log_error "Failed to apply the worker's Secrets"
    exit 1
}
if [ "${pki_before}" != "$(pki_digest)" ]; then
    log_warn "compose/worker-pki now holds the worker PKI of the kind cluster's Secret, which execution-controller's running process has not read: run docker restart execution-controller, then docker exec -d execution-controller bash -c 'cd /app/execution-controller && go run .', or the worker cannot connect"
fi

# Every Job pod runs under this ServiceAccount (JOB_SERVICE_ACCOUNT), which
# holds no permission and mounts no token; a Job whose ServiceAccount is
# missing gets no pod.
log_info "Applying the Job ServiceAccount..."
kubectl apply -f job-service-account.yaml || {
    log_error "Failed to apply the Job ServiceAccount"
    exit 1
}

# The customer's policy file the worker reads (WORKER_POLICY_CONFIGMAP): the
# chart's starting file for e2e's registry, plus e2e's own dbt commands.
log_info "Applying the worker's policy file..."
kubectl apply -f worker-policy.yaml || {
    log_error "Failed to apply the worker's policy file"
    exit 1
}

# The worker, which connects to execution-controller's worker port through
# worker-proxy at the docker bridge's gateway.
log_info "Deploying the worker..."
# shellcheck disable=SC2016 # envsubst reads the variables' names, not their values.
envsubst '${DOCKER_BRIDGE_IP} ${WORKER_SECRET_ROLES}' < worker-deployment.yaml | registry_pin_refs "${SCRIPT_DIR}/.image-digests" | kubectl apply -f - || {
    log_error "Failed to apply the worker manifest"
    exit 1
}

# A rollout restart, so the worker runs the image setup.sh or
# provision-k8s-test-env.sh last loaded under its tag.
log_info "Restarting the worker to use the new image..."
kubectl rollout restart deployment/worker -n default || {
    log_error "Failed to restart the worker"
    exit 1
}

# `rollout status` returns once the new pod is Ready and the old one is gone,
# so no test reads a worker pod that is stopping. A worker pod is Ready once
# every start-up check has passed: its first run starts check Jobs (the images,
# and one per warehouse login of every project), so the wait allows for them.
log_info "Waiting for the worker's rollout to complete (timeout: 300s)..."
kubectl rollout status deployment/worker -n default --timeout=300s || {
    log_error "worker rollout did not complete"
    kubectl logs -l app=worker -n default --tail=50 || true
    exit 1
}

log_info "The worker is deployed: its new pod is Ready and no old pod remains"
