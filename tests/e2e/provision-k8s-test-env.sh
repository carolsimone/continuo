#!/usr/bin/env bash
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../scripts/lib/common.sh"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../scripts/lib/registry.sh"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../scripts/lib/stack-images.sh"

# Script directory
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

log_info "Provisioning the kind cluster for E2E tests..."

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
# containers that read it can reach the cluster: e2e-runner, where the e2e suite
# runs, mounts the folder, and the worker of the worker-dev profile gets a copy
# at `docker compose --profile worker-dev up`.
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
# It holds the cluster's admin key. docker-compose hands the worker a copy.
chmod 600 "${REPO_ROOT}/kubeconfig/kubeconfig.yaml"

# The e2e workers, both tenants', with what they and their Jobs need, from
# the one script that deploys them (deploy-worker.sh), which make e2e and CI's
# ci-sharded run too. It needs the compose stack up, as make e2e-test does: it
# gives each project its warehouse logins and their Secrets
# (warehouse-logins.sh).
log_info "Deploying the workers..."
bash "${SCRIPT_DIR}/deploy-worker.sh" || {
    log_error "Failed to deploy the workers"
    exit 1
}
