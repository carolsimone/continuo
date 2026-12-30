#!/bin/bash
set -eo pipefail

CLUSTER_NAME="continuo"

# KIND_VERSION and KIND_NODE_IMAGE.
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/versions.sh"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/common.sh"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/registry.sh"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/stack-images.sh"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/kindnet.sh"

# A cold setup takes about 21 GB of Docker's disk with every image pulled, and
# more when it builds them.
bash "$(dirname "${BASH_SOURCE[0]}")/docker-disk-check.sh" 25

# Ensure 'docker compose' plugin is available (macOS/Colima ships only the
# standalone docker-compose binary; CI runners ship only the plugin).
if ! docker compose version &>/dev/null 2>&1; then
    STANDALONE=$(command -v docker-compose 2>/dev/null || true)
    if [ -n "$STANDALONE" ]; then
        mkdir -p ~/.docker/cli-plugins
        ln -sf "$STANDALONE" ~/.docker/cli-plugins/docker-compose
        echo "Linked $STANDALONE as docker compose plugin"
    else
        echo "Error: neither 'docker compose' nor 'docker-compose' found" >&2
        exit 1
    fi
fi

# The docker bridge's gateway, where a pod in kind reaches the ports compose
# publishes on this machine: the warehouse, MinIO, worker-proxy and stub-otlp.
# It is exported for warehouse_engine_env, tests/e2e/warehouse-logins.sh and
# every docker compose command below (execution-controller's S3_ENDPOINT_URL
# names MinIO at it).
export DOCKER_BRIDGE_IP=$(docker network inspect bridge --format='{{(index .IPAM.Config 0).Gateway}}' 2>/dev/null || echo "")

# Generate the developer-local .env before any compose command reads it, and
# write the warehouse engine into it (scripts/lib/warehouse-engine.sh, which
# registry.sh sources): WAREHOUSE_ENGINE=trino bash scripts/setup.sh sets the
# stack up for Trino.
bash "$(dirname "${BASH_SOURCE[0]}")/ensure-dev-env.sh"
warehouse_engine_env
echo "The stack's warehouse engine is ${WAREHOUSE_ENGINE}"

# kind_too_old: kind is missing, or older than KIND_VERSION, the kind that
# built KIND_NODE_IMAGE.
kind_too_old() {
    local have
    have="$(kind version 2>/dev/null | awk '{print $2}')"
    [ "$(printf '%s\n%s\n' "$KIND_VERSION" "$have" | sort -V | head -1)" != "$KIND_VERSION" ]
}

# Install kind if it is missing or older than KIND_VERSION
if kind_too_old; then
    if [[ "$(uname)" == "Darwin" ]]; then
        if command -v brew &> /dev/null && brew list kind &> /dev/null; then
            echo "Upgrading Homebrew's kind..."
            brew upgrade kind
        elif command -v brew &> /dev/null; then
            echo "Installing Homebrew's kind..."
            brew install kind
        else
            echo "Installing kind ${KIND_VERSION}..."
            sudo curl -Lo /usr/local/bin/kind https://kind.sigs.k8s.io/dl/${KIND_VERSION}/kind-darwin-arm64
            sudo chmod +x /usr/local/bin/kind
        fi
    else
        # Linux (CI runners, etc.)
        echo "Installing kind ${KIND_VERSION}..."
        case "$(uname -m)" in
            aarch64|arm64) kind_arch=arm64 ;;
            *) kind_arch=amd64 ;;
        esac
        sudo curl -Lo /usr/local/bin/kind "https://kind.sigs.k8s.io/dl/${KIND_VERSION}/kind-linux-${kind_arch}"
        sudo chmod +x /usr/local/bin/kind
    fi
    if kind_too_old; then
        echo "Error: $(command -v kind) is $(kind version 2>/dev/null), older than ${KIND_VERSION}, which built the node image ${KIND_NODE_IMAGE}: remove it, or put the kind just installed first on PATH" >&2
        exit 1
    fi
fi

# ── Parallelise kind creation and Docker image builds ────────────────────────
# kind cluster creation (~3-4 min) and the image builds are independent, so
# they run concurrently.

# Start kind cluster in the background if it doesn't already exist
KIND_PID=""
if ! kind get clusters 2>/dev/null | grep -q "^${CLUSTER_NAME}$"; then
    echo "Creating kind cluster '${CLUSTER_NAME}' in background..."
    kind create cluster --name ${CLUSTER_NAME} --image "${KIND_NODE_IMAGE}" -v 3 --wait 5m --retain &
    KIND_PID=$!
else
    echo "Kind cluster '${CLUSTER_NAME}' already exists."
    # A cluster an older kind created may run a kindnet that enforces no
    # NetworkPolicy: the e2e worker's network policy check would then keep it
    # from work for good. Judge it now, before the images build, through a
    # kubeconfig of its own.
    cluster_kubeconfig="$(mktemp "${TMPDIR:-/tmp}/kind-kubeconfig.XXXXXX")"
    kind get kubeconfig --name "${CLUSTER_NAME}" > "${cluster_kubeconfig}"
    if KUBECONFIG="${cluster_kubeconfig}" kindnet_enforces_no_network_policy; then
        rm -f "${cluster_kubeconfig}"
        echo "Error: kind cluster '${CLUSTER_NAME}' runs a kindnet that enforces no NetworkPolicy, since a kind older than ${KIND_MIN_FOR_NETWORK_POLICY} created it. Delete it and run setup again: kind delete cluster --name ${CLUSTER_NAME} && bash scripts/setup.sh" >&2
        exit 1
    fi
    rm -f "${cluster_kubeconfig}"
fi

# Build the stack's images while the kind cluster creates: every image of
# docker-bake.hcl's stack group, BUILD_BATCH (default 2) per `docker buildx
# bake` run (scripts/lib/stack-images.sh). With STACK_PULL_REGISTRY and STACK_PULL_TAG
# set it pulls them instead, as ci-sharded's e2e shards do; with
# SKIP_IMAGE_BUILD=1 it uses the images already in the image store. Either way
# it checks that every image the stack runs is there.
#
# The dbt project images are tagged STACK_DBT_TAG, which defaults to the commit
# and the time, so each setup's tag is new; push_job_images pushes them to the
# local registry under it.
export STACK_DBT_TAG="${STACK_DBT_TAG:-$(git rev-parse --short HEAD)-$(date +%s)}"
echo "Using STACK_DBT_TAG=${STACK_DBT_TAG} for dbt project images"
stack_build_images "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
echo "===== DIAG: the stack's images are in the image store ====="

DBT_PROJECTS=(service-1 service-2 service-3)

PER_PROJECT=""
for project in "${DBT_PROJECTS[@]}"; do
    [ -n "$PER_PROJECT" ] && PER_PROJECT="${PER_PROJECT},"
    PER_PROJECT="${PER_PROJECT}${project}=${STACK_DBT_TAG}"
done
export IMAGE_TAG_PER_PROJECT="$PER_PROJECT"
echo "Exported IMAGE_TAG_PER_PROJECT=${IMAGE_TAG_PER_PROJECT}"

# Write the per-project image tags to the bind-mounted tests/e2e/.image-tags file
# (immutable setup metadata). The e2e rebuilds release-controller's production pointers
# from this before each consumer, so a prior test's change to a production
# pointer cannot break a later read.
printf '%s' "$PER_PROJECT" > tests/e2e/.image-tags
echo "Wrote per-project image tags to tests/e2e/.image-tags"

# Wait for kind cluster to finish (if we started it above)
if [ -n "$KIND_PID" ]; then
    echo "Waiting for kind cluster creation to complete..."
    wait $KIND_PID
    echo "✓ Kind cluster ready"
fi

# Point kubectl at the cluster, whether this run created it or found it already
# there. `kind create cluster` writes the context itself, so the create path is
# already covered and re-exporting is a no-op; the reuse path has nothing else
# that would write it. A host can hold a running cluster whose context is absent
# from the kubeconfig — a CI runner whose home directory was recycled between
# jobs is the usual way — and without this every later kubectl call falls back to
# the localhost:8080 default and fails with "connection refused" long after the
# real cause.
echo "Exporting kubeconfig for kind cluster '${CLUSTER_NAME}'..."
kind export kubeconfig --name ${CLUSTER_NAME}
# The worker runs in kind as a Deployment, not as a Job, so its image is loaded
# into the node directly. execution-controller and the worker's forward proxy
# (tests/e2e/worker-proxy) run in docker-compose.
echo "Loading the worker into kind..."
kind load docker-image continuo-worker:latest --name "${CLUSTER_NAME}"
# Every image a Job runs comes from the local registry, so it has a registry
# digest (scripts/lib/registry.sh). This full setup starts the registry empty,
# so its storage holds only this run's images. tests/e2e/.image-digests records
# each image by tag and by digest, and every kind node pulls each recorded image
# now, so a Job's first pod does not spend its start timeout on the pull.
echo "Pushing the Job images to the local registry..."
registry_start fresh
registry_attach_cluster "${CLUSTER_NAME}"
JOB_IMAGES=()
for project in "${DBT_PROJECTS[@]}"; do
    JOB_IMAGES+=("${project}:${STACK_DBT_TAG}")
done
push_job_images tests/e2e/.image-digests "${JOB_IMAGES[@]}"
registry_pull_on_cluster "${CLUSTER_NAME}" tests/e2e/.image-digests
# docker-compose.yml names continuo's own Job images by keys of .env, so the
# worker it runs, which runs only images named by digest, accepts them.
registry_compose_env tests/e2e/.image-digests .env
echo "✓ Job images in the local registry, digests in tests/e2e/.image-digests and .env"
# ─────────────────────────────────────────────────────────────────────────────

# Compile dbt manifests and upload to MinIO S3 using the dbt-compile-and-load
# service. This mirrors the production flow: manifests live in S3, and the
# topology-controller reads them via source=s3 when update.graph:v1 fires.
echo "Starting postgres and minio for dbt manifest compilation..."
docker compose up -d postgres minio
echo "Waiting for postgres to be ready..."
for i in $(seq 1 30); do
    if docker compose exec -T postgres pg_isready -U continuo_svc > /dev/null 2>&1; then
        echo "✓ postgres ready"
        break
    fi
    if [ "$i" -eq 30 ]; then
        echo "✗ postgres not ready after 60s"
        exit 1
    fi
    sleep 2
done
echo "Provisioning minio bucket (minio-init)..."
if docker compose run --rm minio-init; then
    echo "✓ minio ready (bucket provisioned)"
else
    echo "✗ minio-init did not complete successfully"
    exit 1
fi
if [ "$WAREHOUSE_ENGINE" = trino ]; then
    echo "Starting Trino over Iceberg..."
    docker compose --profile trino-seed-load up -d --wait seed-load-trino
    echo "✓ Trino ready"
fi
echo "Starting dbt-compile-and-load..."
docker compose up -d dbt-compile-and-load
echo "Compiling and uploading dbt manifests to MinIO S3..."
docker exec dbt-compile-and-load uv run python -m dbt_upload load --projects-dir /app/projects --target minio --release-id e2e-baseline
echo "✓ dbt manifests compiled and uploaded, sealed, to MinIO S3 (key: tenants/default/projects/<project>/e2e-baseline/manifest.json)"

# The e2e writes release-controller's production pointers from the per-project
# image tags in tests/e2e/.image-tags (seedBaselineProductionPointers) and reads
# image_tag from the production pointers, the production source of truth, so no
# S3 image-tag sidecar is needed.

# Wait for control plane
echo "Waiting for control plane..."
kubectl wait --for=condition=Ready node/${CLUSTER_NAME}-control-plane --timeout=60s

kubectl create serviceaccount ${CLUSTER_NAME}-app-sa || echo "ServiceAccount already exists, continuing..."
kubectl create clusterrolebinding ${CLUSTER_NAME}-app-admin \
  --clusterrole=cluster-admin \
  --serviceaccount=default:${CLUSTER_NAME}-app-sa || echo "ClusterRoleBinding already exists, continuing..."

# Each local project's warehouse logins and their Secrets, and the worker's
# WORKER_SECRET_ROLES for them, which the compose worker reads from .env
# (tests/e2e/warehouse-logins.sh). They name the warehouse and MinIO at
# DOCKER_BRIDGE_IP, because a Job runs inside kind and does not know the
# compose service names.
echo "Creating each project's warehouse logins and Secrets..."
# The csv_source role of a python project maps the MinIO keys of this Secret.
kubectl apply -n default -f tests/e2e/k8s/job-s3-secret.yaml || {
  echo "Error: failed to create Job S3 Secret"; exit 1
}
worker_secret_roles="$(bash tests/e2e/warehouse-logins.sh)" || {
  echo "Error: failed to create the warehouse logins"; exit 1
}
touch .env
grep -v '^WORKER_SECRET_ROLES=' .env > .env.tmp || true
printf 'WORKER_SECRET_ROLES=%s\n' "$worker_secret_roles" >> .env.tmp
mv .env.tmp .env

# The dbt projects under dbt/projects and the tables their models read are
# Postgres's alone. On another engine only the projects marked every-engine in
# tests/e2e/k8s/warehouse-projects run, and their test loads what they read.
if [ "$WAREHOUSE_ENGINE" = postgres ]; then
    # Materialize dbt seeds into e2e_schema. The e2e topology is seeded directly
    # through release-controller's announce-topology (no release is parsed), and the standing "seed" schedule is
    # not run before the seed-dependent models (e.g. table_a = ref('seed_table_1')),
    # so their seed inputs must already exist in the shared dbt database. Only
    # service-1 ships seeds; dbt-compile-and-load shares continuo_dbt with the kind
    # run-jobs, so seeds land where those jobs read them. They load as service-1's
    # own login, after warehouse-logins.sh made it, so service-1 owns them and its
    # Jobs can load them again.
    echo "Materializing dbt seeds into e2e_schema..."
    docker exec -e POSTGRES_USER=continuo_wh_service_1 -e POSTGRES_PASSWORD=local-continuo_wh_service_1 \
      dbt-compile-and-load bash -c "cd /app/projects/service-1 && dbt seed --profiles-dir ."
    echo "✓ dbt seeds materialized"

    # Create the table that service-1's external_probe_reader model reads and no model
    # builds: the table an outside system loads. topology-controller turns that read
    # into an unknown-external node, and the unknown-external-node e2e test runs
    # the reader, whose Job selects from it. It is created as continuo_warehouse,
    # which owns the tables no project builds, and warehouse-logins.sh lets the
    # projects that read e2e_raw select from it. Both statements are idempotent.
    echo "Creating the outside table e2e_raw.external_probe..."
    docker compose exec -T -e PGPASSWORD=local-continuo_warehouse postgres \
      psql -v ON_ERROR_STOP=1 -U continuo_warehouse -d continuo_dbt <<'SQL'
CREATE SCHEMA IF NOT EXISTS e2e_raw;
CREATE TABLE IF NOT EXISTS e2e_raw.external_probe AS SELECT 1 AS id;
SQL
    echo "✓ outside table e2e_raw.external_probe created"
fi

# The worker PKI: the folder the compose execution-controller reads, and the
# Secrets the worker reads in kind (the compose worker with its kubeconfig, and
# the e2e worker in the cluster). The folder also holds the standing token of
# the e2e suite's second tenant (tests/e2e/tenants.sh), which
# execution-controller reads when its process starts, before
# tests/e2e/deploy-worker.sh deploys that tenant's worker.
echo "Creating the worker PKI and the worker's Secrets..."
source tests/e2e/tenants.sh
bash scripts/worker-pki.sh generate compose/worker-pki "${E2E_SECOND_TENANT}"
bash scripts/worker-pki.sh apply compose/worker-pki default "${E2E_SECOND_TENANT}" || {
  echo "Error: failed to create the worker's Secrets"; exit 1
}

# The ServiceAccount every Job pod runs under (JOB_SERVICE_ACCOUNT): no
# permission, no token for the Kubernetes API. A Job whose ServiceAccount is
# missing gets no pod, so its attempt ends at the machine timeout.
echo "Creating the Job ServiceAccount..."
kubectl apply -n default -f tests/e2e/k8s/job-service-account.yaml || {
  echo "Error: failed to create the Job ServiceAccount"; exit 1
}

# The customer's policy file the worker reads (WORKER_POLICY_CONFIGMAP), the
# compose worker with its kubeconfig and the e2e worker in the cluster alike.
echo "Creating the worker's policy file..."
kubectl apply -n default -f tests/e2e/k8s/worker-policy.yaml || {
  echo "Error: failed to create the worker's policy file"; exit 1
}

# The worker's settings ConfigMap (WORKER_SETTINGS_CONFIGMAP), whose key paused
# is the customer's pause switch, off.
echo "Creating the worker's settings..."
kubectl apply -n default -f tests/e2e/k8s/worker-settings.yaml || {
  echo "Error: failed to create the worker's settings"; exit 1
}

# Resolve the API server address reachable from inside docker containers
KUBE_IP=$(docker exec ${CLUSTER_NAME}-control-plane kubectl get endpoints kubernetes -n default -o jsonpath='{.subsets[0].addresses[0].ip}')
KUBE_PORT=$(docker exec ${CLUSTER_NAME}-control-plane kubectl get endpoints kubernetes -n default -o jsonpath='{.subsets[0].ports[0].port}')

if [ -z "$KUBE_IP" ]; then
    echo "Error: Could not determine Kubernetes API server IP."
    exit 1
fi

echo "Kubernetes API server: ${KUBE_IP}:${KUBE_PORT}"

# Write patched kubeconfig pointing at the real API server IP
mkdir -p kubeconfig
echo "Creating kubeconfig with correct server endpoint..."
kubectl config view --raw > kubeconfig.yaml.tmp
sed "s|server: https://[^:]*:[0-9]*|server: https://${KUBE_IP}:${KUBE_PORT}|g" \
    kubeconfig.yaml.tmp > kubeconfig/kubeconfig.yaml
# It holds the cluster's admin key. docker-compose hands the worker a copy.
chmod 600 kubeconfig/kubeconfig.yaml

rm kubeconfig.yaml.tmp
echo "Kubeconfig created at: kubeconfig/kubeconfig.yaml"

echo "Starting docker-compose in background..."
docker compose up -d

# migrations (Flyway, then each service login's grants and check) and
# streams-init (every Redis stream and consumer group) are one-shot containers
# the services need; a failure of either is reported here.
for job in migrations streams-init; do
    job_cid=$(docker compose ps -aq "$job")
    if [ -z "$job_cid" ] || [ "$(docker wait "$job_cid")" != 0 ]; then
        echo "Error: $job did not exit 0" >&2
        docker compose logs "$job" >&2 || true
        exit 1
    fi
done
