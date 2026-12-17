#!/usr/bin/env bash
# Deploys the e2e suite's two workers into the kind cluster: the worker of the
# tenant default in the namespace default, and the worker of the suite's second
# tenant (tenants.sh) in a namespace of its own, named after it. Each runs from
# the images scripts/setup.sh or provision-k8s-test-env.sh put there (no
# rebuild): the
# Job images in the local registry, recorded in tests/e2e/.image-digests, and
# the worker's own image, loaded into the kind nodes. The worker connects out
# to the compose execution-controller's worker port through the forward proxy
# worker-proxy, a compose service published only on the docker bridge's
# gateway, where a pod reaches it (HTTPS_PROXY in k8s/worker-deployment.yaml).
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../scripts/lib/common.sh"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../scripts/lib/registry.sh"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../scripts/lib/versions.sh"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../scripts/lib/kindnet.sh"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/tenants.sh"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
K8S_DIR="${SCRIPT_DIR}/k8s"

log_info "Deploying the worker for E2E tests..."

# helm renders the worker's admission policy from the chart (below).
command -v helm >/dev/null || {
    log_error "helm is not installed: deploy-worker.sh renders the worker's admission policy from the chart with helm template"
    exit 1
}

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

# The worker PKI (execution-controller-worker-pki) and the Secrets of the
# tenant default's worker; each one that exists is kept, as the chart keeps
# them. The PKI also holds the second tenant's standing token. The compose
# execution-controller reads compose/worker-pki, which worker-pki.sh writes
# from a kept Secret, and reads it when its process starts: a folder this step
# changes reaches it only once its process starts again.
log_info "Applying the worker PKI and the worker's Secrets..."
pki_dir="${REPO_ROOT}/compose/worker-pki"
pki_digest() { (cd "${pki_dir}" 2>/dev/null && cat ca.crt tls.crt token token.* 2>/dev/null) | cksum || true; }
pki_before="$(pki_digest)"
bash "${REPO_ROOT}/scripts/worker-pki.sh" apply "${pki_dir}" default "${E2E_SECOND_TENANT}" || {
    log_error "Failed to apply the worker's Secrets"
    exit 1
}
if [ "${pki_before}" != "$(pki_digest)" ]; then
    log_warn "compose/worker-pki now holds the worker PKI of the kind cluster's Secret, which execution-controller's running process has not read: run docker restart execution-controller, then docker exec -d execution-controller bash -c 'cd /app/execution-controller && go run .', or the workers cannot connect"
fi

# apply_admission_policy applies the worker's admission policy for namespace
# ns, rendered from the chart (deploy/continuo/templates/worker/
# admission-policy.yaml) with the settings of the e2e worker: the images of
# the local registry (WORKER_ALLOWED_IMAGES=localhost:5001), the chart's Job
# ServiceAccount continuo-job, which the worker's manifest names too, the
# chart's longest deadline, which is the worker's default, and the secret
# roles roles, the worker's WORKER_SECRET_ROLES. The mode is on: the source
# tree's chart names continuo's images by tag, so auto would leave the policy
# out, while the e2e worker names every image by digest (registry_pin_refs).
# Kubernetes then checks every Job created in ns, whoever creates it, as an
# install of the chart does.
apply_admission_policy() {
    local ns=$1 roles=$2
    helm template continuo "${REPO_ROOT}/deploy/continuo" --namespace "${ns}" --kube-version "${KUBERNETES_VERSION#v}" \
        --show-only templates/worker/admission-policy.yaml --set worker.admissionPolicy.mode=on \
        --set global.imageRegistry=localhost:5001 --set global.teamImagePrefix=localhost:5001 \
        --set-json 'worker.recipes.allowedImages=["localhost:5001"]' --set-json "worker.secretRoles=${roles}" \
        | kubectl apply -f -
}

# deploy_worker deploys the worker of tenant into namespace ns, with what it
# and its Jobs need there, and restarts it: the namespace, the Secret the Job
# pods read their S3 keys from, each project's warehouse logins and their
# Secrets with the worker's WORKER_SECRET_ROLES for them (warehouse-logins.sh),
# the worker's admission policy for ns, the worker's registration and
# identity Secrets of any tenant but default (whose come with the worker PKI
# above), the Job ServiceAccount, the customer's policy file, the worker's
# settings, the Job network policy and the worker itself, which connects to
# execution-controller's worker port through worker-proxy at the docker
# bridge's gateway.
deploy_worker() {
    local tenant=$1 ns=$2
    log_info "Deploying the worker of tenant ${tenant} into namespace ${ns}..."
    # A namespace cleanup-worker.sh is still deleting takes no new object.
    if [ "$(kubectl get namespace "${ns}" -o jsonpath='{.status.phase}' 2>/dev/null)" = Terminating ]; then
        log_info "Waiting for namespace ${ns} to finish deleting..."
        kubectl wait --for=delete "namespace/${ns}" --timeout=180s || {
            log_error "namespace ${ns} is still being deleted"
            exit 1
        }
    fi
    kubectl create namespace "${ns}" --dry-run=client -o yaml | kubectl apply -f - >/dev/null || {
        log_error "Failed to create namespace ${ns}"
        exit 1
    }

    # The start-timeout and dormant-node e2e tests apply the e2e-no-pods
    # ResourceQuota, which forbids every new pod in the namespace, and delete
    # it when they end. Delete one a killed test run left behind, or no pod
    # could start here, the worker's included.
    kubectl delete resourcequota e2e-no-pods -n "${ns}" --ignore-not-found=true

    # A python project's csv_source role maps the MinIO keys of this Secret; a
    # Job pod referencing a missing Secret never starts.
    kubectl apply -n "${ns}" -f job-s3-secret.yaml || {
        log_error "Failed to apply the Job S3 Secret in ${ns}"
        exit 1
    }

    local roles
    roles="$(NAMESPACE="${ns}" bash "${SCRIPT_DIR}/warehouse-logins.sh")" || {
        log_error "Failed to create the warehouse logins of ${ns}"
        exit 1
    }

    # Before the worker starts, so every Job it creates, its start-up check
    # Jobs included, meets the policy.
    apply_admission_policy "${ns}" "${roles}" || {
        log_error "Failed to apply the worker's admission policy for ${ns}"
        exit 1
    }

    if [ "${tenant}" != default ]; then
        bash "${REPO_ROOT}/scripts/worker-pki.sh" register "${pki_dir}" "${tenant}" "${ns}" || {
            log_error "Failed to apply the Secrets of tenant ${tenant}'s worker"
            exit 1
        }
    fi

    # Every Job pod runs under this ServiceAccount (JOB_SERVICE_ACCOUNT), which
    # holds no permission and mounts no token; a Job whose ServiceAccount is
    # missing gets no pod.
    kubectl apply -n "${ns}" -f job-service-account.yaml || {
        log_error "Failed to apply the Job ServiceAccount in ${ns}"
        exit 1
    }

    # The customer's policy file the worker reads (WORKER_POLICY_CONFIGMAP): the
    # chart's starting file for e2e's registry, plus e2e's own dbt commands.
    kubectl apply -n "${ns}" -f worker-policy.yaml || {
        log_error "Failed to apply the worker's policy file in ${ns}"
        exit 1
    }

    # The worker's settings ConfigMap (WORKER_SETTINGS_CONFIGMAP), whose key
    # paused is the customer's pause switch, off.
    kubectl apply -n "${ns}" -f worker-settings.yaml || {
        log_error "Failed to apply the worker's settings in ${ns}"
        exit 1
    }

    # The Job network policy, which kind's kindnet enforces: Job pods reach
    # only DNS, the worker's file port and the compose Postgres and MinIO at
    # the docker bridge's gateway, so the worker's network policy check passes.
    # shellcheck disable=SC2016 # envsubst reads the variables' names, not their values.
    WORKER_NAMESPACE="${ns}" envsubst '${DOCKER_BRIDGE_IP} ${WORKER_NAMESPACE}' < job-network-policy.yaml | kubectl apply -f - || {
        log_error "Failed to apply the Job network policy in ${ns}"
        exit 1
    }

    # shellcheck disable=SC2016 # envsubst reads the variables' names, not their values.
    WORKER_SECRET_ROLES="${roles}" WORKER_NAMESPACE="${ns}" envsubst '${DOCKER_BRIDGE_IP} ${WORKER_SECRET_ROLES} ${WORKER_NAMESPACE}' < worker-deployment.yaml | registry_pin_refs "${SCRIPT_DIR}/.image-digests" | kubectl apply -f - || {
        log_error "Failed to apply the worker manifest in ${ns}"
        exit 1
    }

    # A rollout restart, so the worker runs the image setup.sh or
    # provision-k8s-test-env.sh last loaded under its tag.
    kubectl rollout restart deployment/worker -n "${ns}" || {
        log_error "Failed to restart the worker in ${ns}"
        exit 1
    }
}

deploy_worker default default
deploy_worker "${E2E_SECOND_TENANT}" "${E2E_SECOND_TENANT}"

# `rollout status` returns once the new pod is Ready and the old one is gone,
# so no test reads a worker pod that is stopping. A worker pod is Ready once
# every start-up check has passed: its first run starts check Jobs (the images,
# and one per warehouse login of every project), so the wait allows for them.
for ns in default "${E2E_SECOND_TENANT}"; do
    log_info "Waiting for the worker's rollout in ${ns} to complete (timeout: 300s)..."
    kubectl rollout status deployment/worker -n "${ns}" --timeout=300s || {
        log_error "the worker's rollout in ${ns} did not complete"
        kubectl logs -l app=worker -n "${ns}" --tail=50 || true
        kindnet_report "${ns}"
        exit 1
    }
done

log_info "The workers are deployed: each new pod is Ready and no old pod remains"
