#!/usr/bin/env bash
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../scripts/lib/common.sh"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../scripts/lib/registry.sh"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../scripts/lib/stack-images.sh"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/tenants.sh"

# Script directory
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
K8S_DIR="${SCRIPT_DIR}/k8s"

log_info "Provisioning the kind cluster for E2E tests..."

# The worker reaches the forward proxy worker-proxy, a compose service
# published on the docker bridge's gateway, and the validation pods reach
# Postgres there too; envsubst writes that address into their manifests.
log_info "Detecting docker bridge IP..."
DOCKER_BRIDGE_IP=$(docker network inspect bridge --format='{{(index .IPAM.Config 0).Gateway}}' 2>/dev/null || echo "")

if [ -z "$DOCKER_BRIDGE_IP" ]; then
    log_error "Failed to detect docker bridge IP"
    exit 1
fi

log_info "Docker bridge IP: ${DOCKER_BRIDGE_IP}"

export DOCKER_BRIDGE_IP

cd "${REPO_ROOT}"

# The images this script loads into kind and pushes to the local registry:
# the provision group of docker-bake.hcl, the same definitions scripts/setup.sh
# builds, in one `docker buildx bake` run (scripts/lib/stack-images.sh). The dbt
# project images are built under a temporary tag and tagged by their content
# below.
log_info "Building the worker, Job and fixture images..."
STACK_DBT_TAG=build-tmp stack_bake "${REPO_ROOT}" --load provision || {
  log_error "failed to build the images"
  exit 1
}

# The worker runs in kind as a Deployment, not as a Job, so its image is
# loaded into the node directly. execution-controller and the worker's forward
# proxy run in docker-compose.
log_info "Loading the worker image into kind..."
kind load docker-image continuo-worker:latest --name continuo || { log_error "failed to load worker into kind"; exit 1; }

# Tag each dbt project image by its own content digest (never :latest). The
# controller composes the dbt job image as
# <DOCKERHUB_USERNAME>/service-<n>@<image_digest>, with DOCKERHUB_USERNAME the
# local registry and the digest the registry reports for the tag the e2e seeds
# into the production pointers, so the registry must hold exactly that tag. The per-project tags are written to the
# bind-mounted tests/e2e/.image-tags file (immutable setup metadata); the e2e
# rebuilds the production pointers from it before each consumer.
log_info "Tagging dbt project images by their content..."
DBT_PER_PROJECT=""
JOB_IMAGES=()
for project in service-1 service-2 service-3; do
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
# docker-compose.yml names continuo's own Job images by keys of .env, which
# follow the record this run wrote.
registry_compose_env "${REPO_ROOT}/tests/e2e/.image-digests" "${REPO_ROOT}/.env" || exit 1

log_info "Images built, loaded and pushed successfully"

# Regenerate kubeconfig with the current kind API server address so that the
# containers that mount kubeconfig/ (catalog, where the e2e suite runs) can
# reach the cluster.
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

log_info "Applying K8s manifests..."

cd "${K8S_DIR}"

# The MinIO keys a python project's csv_source role maps, which a Job pod
# reads by reference: the Job objects hold no key as a value. Each project's
# warehouse logins and their Secrets come with the worker (deploy-worker.sh,
# warehouse-logins.sh), once the compose Postgres runs.
log_info "Creating Job S3 Secret..."
kubectl apply -n default -f job-s3-secret.yaml || {
    log_error "Failed to apply Job S3 Secret"
    exit 1
}

# Every Job pod runs under this ServiceAccount (JOB_SERVICE_ACCOUNT), which
# holds no permission and mounts no token; a Job whose ServiceAccount is
# missing gets no pod.
log_info "Creating the Job ServiceAccount..."
kubectl apply -n default -f job-service-account.yaml || {
    log_error "Failed to apply the Job ServiceAccount"
    exit 1
}

# The start-timeout and dormant-node e2e tests apply the e2e-no-pods
# ResourceQuota, which forbids every new pod in the namespace, and delete it
# when they end. Delete one a killed test run left behind, or no pod could
# start here, the worker's included.
log_info "Removing any e2e-no-pods ResourceQuota left behind..."
kubectl delete resourcequota e2e-no-pods -n default --ignore-not-found=true

# execution-controller and the worker's forward proxy run in docker-compose. A
# Deployment of either that the cluster still holds would run beside them, and
# an execution-controller there would consume the same streams, so each is
# deleted, with execution-controller's RBAC and dbt-commands ConfigMap.
log_info "Removing any execution-controller or worker-proxy the cluster holds..."
kubectl delete deployment,service execution-controller worker-proxy -n default --ignore-not-found=true
kubectl delete serviceaccount,role,rolebinding execution-controller -n default --ignore-not-found=true
kubectl delete configmap dbt-commands -n default --ignore-not-found=true

# The worker PKI (execution-controller-worker-pki) and the worker's two
# Secrets; each one that exists is kept, as the chart keeps them. The compose
# execution-controller reads compose/worker-pki, which worker-pki.sh writes
# from a kept Secret, when its process starts.
log_info "Applying the worker PKI and the worker's Secrets..."
bash "${REPO_ROOT}/scripts/worker-pki.sh" apply "${REPO_ROOT}/compose/worker-pki" default "${E2E_SECOND_TENANT}" || {
    log_error "Failed to apply the worker's Secrets"
    exit 1
}

# The customer's policy file the worker reads (WORKER_POLICY_CONFIGMAP): the
# chart's starting file for e2e's registry, plus e2e's own dbt commands.
log_info "Applying the worker's policy file..."
kubectl apply -n default -f worker-policy.yaml || {
    log_error "Failed to apply the worker's policy file"
    exit 1
}

# The worker's settings ConfigMap (WORKER_SETTINGS_CONFIGMAP), whose key paused
# is the customer's pause switch, off.
log_info "Applying the worker's settings..."
kubectl apply -n default -f worker-settings.yaml || {
    log_error "Failed to apply the worker's settings"
    exit 1
}

# The Job network policy, which kind's kindnet enforces, so the worker's
# network policy check passes.
log_info "Applying the Job network policy..."
# shellcheck disable=SC2016 # envsubst reads the variables' names, not their values.
WORKER_NAMESPACE=default envsubst '${DOCKER_BRIDGE_IP} ${WORKER_NAMESPACE}' < job-network-policy.yaml | kubectl apply -f - || {
    log_error "Failed to apply the Job network policy"
    exit 1
}

# The worker, which connects to execution-controller's worker port through
# worker-proxy at the docker bridge's gateway.
log_info "Deploying the worker..."
# shellcheck disable=SC2016 # envsubst reads the variables' names, not their values.
WORKER_NAMESPACE=default envsubst '${DOCKER_BRIDGE_IP} ${WORKER_NAMESPACE}' < worker-deployment.yaml | registry_pin_refs "${REPO_ROOT}/tests/e2e/.image-digests" | kubectl apply -f - || {
    log_error "Failed to apply the worker manifest"
    exit 1
}

# A rollout restart, so the worker runs the image this script loaded.
log_info "Restarting the worker to use the new image..."
kubectl rollout restart deployment/worker -n default || {
    log_error "Failed to restart the worker"
    exit 1
}

# `rollout status` returns once the new pod is Ready and the old one is gone;
# the pod is Ready once its first run of start-up checks passed.
log_info "Waiting for the worker's rollout to complete (timeout: 300s)..."
kubectl rollout status deployment/worker -n default --timeout=300s || {
    log_error "worker rollout did not complete"
    kubectl logs -l app=worker -n default --tail=50 || true
    exit 1
}

log_info "The worker is deployed"
