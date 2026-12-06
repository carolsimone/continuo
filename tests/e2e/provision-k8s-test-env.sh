#!/usr/bin/env bash
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../scripts/lib/common.sh"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../scripts/lib/registry.sh"

# Script directory
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
K8S_DIR="${SCRIPT_DIR}/k8s"

log_info "Starting execution-controller setup for E2E tests..."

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

log_info "Building controller image..."

cd "${REPO_ROOT}"

log_info "Building execution-controller image"
docker build -f execution-controller/Dockerfile.dev -t continuo-execution-controller:latest . || {
  log_error "failed to build execution-controller image"
  exit 1
}

log_info "Building worker image"
docker build -f worker/Dockerfile.prod --build-arg BASE_IMAGE=continuo-base:latest -t continuo-worker:latest . || {
  log_error "failed to build worker image"
  exit 1
}

# The forward proxy between the worker and execution-controller in kind.
log_info "Building the worker-proxy image"
docker build -t continuo-worker-proxy:latest tests/e2e/worker-proxy/ || {
  log_error "failed to build the worker-proxy image"
  exit 1
}

log_info "Building dbt base image..."
DOCKER_BUILDKIT=1 docker build -t dbt-base:latest dbt/base/ || { log_error "failed to build dbt-base"; exit 1; }
log_info "Building s3-sidecar image..."
DOCKER_BUILDKIT=1 docker build -t s3-sidecar:latest s3-sidecar/ || { log_error "failed to build s3-sidecar"; exit 1; }
log_info "Building continuo-dbt image..."
DOCKER_BUILDKIT=1 docker build -t continuo-dbt:latest -f execution-controller/Dockerfile.continuo-dbt \
  --build-arg BASE_IMAGE=continuo-base:latest . || { log_error "failed to build continuo-dbt"; exit 1; }
# The python e2e fixture images: the published runtime base plus the fixture's
# contracts and scripts, one build per Dockerfile target.
log_info "Building python e2e fixture images..."
DOCKER_BUILDKIT=1 docker build --target probe -t "${PY_FIXTURE_IMAGE}" tests/e2e/fixtures/py-probe/ \
  || { log_error "failed to build ${PY_FIXTURE_IMAGE}"; exit 1; }
DOCKER_BUILDKIT=1 docker build --target mismatch -t "${PY_MISMATCH_IMAGE}" tests/e2e/fixtures/py-probe/ \
  || { log_error "failed to build ${PY_MISMATCH_IMAGE}"; exit 1; }
# The image whose user is a name, which the named-user e2e test runs as a
# python node's image (built on continuo-dbt, so it builds after it).
log_info "Building the named-user e2e fixture image..."
DOCKER_BUILDKIT=1 docker build -t "${NAMED_USER_IMAGE}" tests/e2e/fixtures/named-user/ \
  || { log_error "failed to build ${NAMED_USER_IMAGE}"; exit 1; }

# execution-controller, the worker and its proxy run in kind as Deployments,
# not as Jobs, so their images are loaded into the node directly.
log_info "Loading the controller, worker and worker-proxy images into kind..."
kind load docker-image continuo-execution-controller:latest --name continuo || {
  log_error "Failed to load execution-controller image into kind"
  exit 1
}
kind load docker-image continuo-worker:latest --name continuo || { log_error "failed to load worker into kind"; exit 1; }
kind load docker-image continuo-worker-proxy:latest --name continuo || { log_error "failed to load worker-proxy into kind"; exit 1; }

# Build each dbt project image and tag it by its own content digest (never
# :latest). The controller composes the dbt job image as
# <DOCKERHUB_USERNAME>/service-<n>:<image_tag>, with DOCKERHUB_USERNAME the
# local registry, so the registry must hold exactly the tag the e2e seeds into
# the production pointers. The per-project tags are written to the
# bind-mounted tests/e2e/.image-tags file (immutable setup metadata); the e2e
# rebuilds the production pointers from it before each consumer.
log_info "Building dbt project images (content-hash tags)..."
DBT_PER_PROJECT=""
JOB_IMAGES=()
for project in service-1 service-2 service-3; do
  DOCKER_BUILDKIT=1 docker build -f "dbt/projects/${project}/Dockerfile.local" -t "${project}:build-tmp" "dbt/projects/${project}/" \
    || { log_error "failed to build ${project}"; exit 1; }
  img_id="$(docker image inspect --format '{{.Id}}' "${project}:build-tmp")"
  tag="${img_id#sha256:}"; tag="${tag:0:12}"
  docker tag "${project}:build-tmp" "${project}:${tag}"
  log_info "  ${project} -> ${project}:${tag}"
  JOB_IMAGES+=("${project}:${tag}")
  DBT_PER_PROJECT="${DBT_PER_PROJECT:+${DBT_PER_PROJECT},}${project}=${tag}"
done
printf '%s' "$DBT_PER_PROJECT" > "${REPO_ROOT}/tests/e2e/.image-tags"
log_info "Wrote per-project image tags to tests/e2e/.image-tags: ${DBT_PER_PROJECT}"

# Every image a Job runs comes from the local registry, so it has a registry
# digest (scripts/lib/registry.sh). The registry keeps the images an earlier
# run pushed; tests/e2e/.image-digests records each image of this run by tag
# and by digest, and every kind node pulls each recorded image now, so a Job's
# first pod does not spend its start timeout on the pull.
log_info "Pushing the Job images to the local registry..."
registry_start || exit 1
registry_attach_cluster continuo || exit 1
push_job_images "${REPO_ROOT}/tests/e2e/.image-digests" "${JOB_IMAGES[@]}" || exit 1
registry_pull_on_cluster continuo "${REPO_ROOT}/tests/e2e/.image-digests" || exit 1

log_info "Images built, loaded and pushed successfully"

# Regenerate kubeconfig with the current kind API server address so that
# component containers can reach the cluster (bind-mounted from host).
log_info "Regenerating kubeconfig for component containers..."
CLUSTER_NAME="continuo"
KUBE_IP=$(docker exec ${CLUSTER_NAME}-control-plane kubectl get endpoints kubernetes -n default -o jsonpath='{.subsets[0].addresses[0].ip}')
KUBE_PORT=$(docker exec ${CLUSTER_NAME}-control-plane kubectl get endpoints kubernetes -n default -o jsonpath='{.subsets[0].ports[0].port}')

if [ -z "$KUBE_IP" ]; then
    log_error "Could not determine Kubernetes API server IP"
    exit 1
fi

log_info "Kubernetes API server: ${KUBE_IP}:${KUBE_PORT}"

mkdir -p "${REPO_ROOT}/kubeconfig"
kubectl config view --raw \
    | sed "s|server: https://[^:]*:[0-9]*|server: https://${KUBE_IP}:${KUBE_PORT}|g" \
    > "${REPO_ROOT}/kubeconfig/kubeconfig.yaml"

for svc in execution-controller; do
    mkdir -p "${REPO_ROOT}/${svc}/kubeconfig"
    cp "${REPO_ROOT}/kubeconfig/kubeconfig.yaml" "${REPO_ROOT}/${svc}/kubeconfig/kubeconfig.yaml"
    log_info "Kubeconfig copied to ${svc}/"
done

# Step 4: Apply K8s manifests with environment variable substitution
log_info "Applying K8s manifests..."

cd "${K8S_DIR}"

# Apply the validation warehouse Secret before the controller so the validation
# pods it launches can resolve their warehouse credentials via envFrom.
log_info "Creating validation warehouse Secret..."
envsubst < validation-warehouse-secret.yaml | kubectl apply -f - || {
    log_error "Failed to apply validation warehouse Secret"
    exit 1
}

# The S3 keys of every Job pod come from a Secret, by reference: the Job
# objects hold no key as a value.
log_info "Creating Job S3 Secret..."
kubectl apply -f job-s3-secret.yaml || {
    log_error "Failed to apply Job S3 Secret"
    exit 1
}

# Every Job pod runs under this ServiceAccount (JOB_SERVICE_ACCOUNT), which
# holds no permission and mounts no token; a Job whose ServiceAccount is
# missing gets no pod.
log_info "Creating the Job ServiceAccount..."
kubectl apply -f job-service-account.yaml || {
    log_error "Failed to apply the Job ServiceAccount"
    exit 1
}

# The start-timeout and dormant-node e2e tests apply the e2e-no-pods
# ResourceQuota, which forbids every new pod in the namespace, and delete it
# when they end. Delete one a killed test run left behind, or no pod could
# start here, this Deployment's included.
log_info "Removing any e2e-no-pods ResourceQuota left behind..."
kubectl delete resourcequota e2e-no-pods -n default --ignore-not-found=true

# The worker PKI (execution-controller-worker-pki) and the worker's two
# Secrets; each one that exists is kept, as the chart keeps them.
log_info "Applying the worker PKI and the worker's Secrets..."
bash "${REPO_ROOT}/scripts/worker-pki.sh" apply "${REPO_ROOT}/compose/worker-pki" default || {
    log_error "Failed to apply the worker's Secrets"
    exit 1
}

# Apply execution-controller
log_info "Deploying execution-controller..."
envsubst < execution-controller-deployment.yaml | kubectl apply -f - || {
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
kubectl apply -f worker-deployment.yaml || {
    log_error "Failed to apply the worker manifest"
    exit 1
}

# Step 4.5: Force rollout restart to use the new images
log_info "Restarting deployments to use the new images..."
kubectl rollout restart deployment/execution-controller deployment/worker-proxy deployment/worker -n default || {
    log_error "Failed to restart deployment"
    exit 1
}

# Step 5: Wait for deployment to be ready
log_info "Waiting for deployment to be ready (timeout: 120s)..."

kubectl wait --for=condition=available --timeout=120s deployment/execution-controller -n default || {
    log_error "execution-controller deployment did not become ready"
    log_info "Pod logs:"
    kubectl logs -l app=execution-controller -n default --tail=50 || true
    exit 1
}

kubectl wait --for=condition=available --timeout=120s deployment/worker-proxy -n default || {
    log_error "worker-proxy deployment did not become ready"
    kubectl logs -l app=worker-proxy -n default --tail=50 || true
    exit 1
}

kubectl wait --for=condition=available --timeout=120s deployment/worker -n default || {
    log_error "worker deployment did not become ready"
    kubectl logs -l app=worker -n default --tail=50 || true
    exit 1
}

log_info "Deployment is ready"

log_info "Verifying controller health endpoint..."

# Function to check health for a k8s-deployed component via kubectl port-forward
check_k8s_health() {
  local deployment=$1
  local port=$2
  local component=$3

  log_info "Checking ${component} health..."

  kubectl port-forward deployment/${deployment} ${port}:${port} -n default >/dev/null 2>&1 &
  local PF_PID=$!

  # Wait for port-forward to be ready
  sleep 2

  # Check health endpoint
  local http_code=$(curl -s -o /dev/null -w "%{http_code}" http://localhost:${port}/health || echo "000")

  # kill port-forward after checking
  kill ${PF_PID} 2>/dev/null || true
  wait ${PF_PID} 2>/dev/null || true

  if [ "${http_code}" = "200" ]; then
    log_info "${component} health check: OK (${http_code})"
    return 0
  else
    log_error "${component} health check: FAILED (${http_code})"
  fi
}

check_k8s_health "execution-controller" "8084" "execution-controller" || {
    log_error "execution-controller health check failed"
    kubectl logs -l app=execution-controller -n default --tail=50
    exit 1
}

log_info "All health checks passed!"
