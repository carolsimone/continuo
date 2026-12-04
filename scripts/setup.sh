#!/bin/bash
set -eo pipefail

CLUSTER_NAME="continuo"

# Tag the python e2e fixture domain image is built and side-loaded under. The
# e2e posts this exact string as a release's image_tag; execution-controller runs a
# python-node node's image verbatim, so the two must agree.
PY_FIXTURE_IMAGE="continuo-e2e-py-probe:latest"
# The same fixture's mismatch target: it adds a node whose baked contract
# differs from the one its release carries, so the runtime harness refuses to
# start it. The image-contract e2e test posts this exact string as its image_tag.
PY_MISMATCH_IMAGE="continuo-e2e-py-probe:mismatch"
# An image whose user is a name, not a number: the named-user e2e test posts
# this exact string as a python node's image_tag and expects every attempt of it
# to fail image_user.
NAMED_USER_IMAGE="continuo-e2e-named-user:latest"
KIND_VERSION="v0.30.0"

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/common.sh"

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

# Generate the developer-local .env before any compose command reads it.
bash "$(dirname "${BASH_SOURCE[0]}")/ensure-dev-env.sh"

# Install kind if not present
if ! command -v kind &> /dev/null; then
    echo "Installing kind ${KIND_VERSION}..."
    if [[ "$(uname)" == "Darwin" ]]; then
        if command -v brew &> /dev/null; then
            brew install kind
        else
            sudo curl -Lo /usr/local/bin/kind https://kind.sigs.k8s.io/dl/${KIND_VERSION}/kind-darwin-arm64
            sudo chmod +x /usr/local/bin/kind
        fi
    else
        # Linux (CI runners, etc.)
        case "$(uname -m)" in
            aarch64|arm64) kind_arch=arm64 ;;
            *) kind_arch=amd64 ;;
        esac
        sudo curl -Lo /usr/local/bin/kind "https://kind.sigs.k8s.io/dl/${KIND_VERSION}/kind-linux-${kind_arch}"
        sudo chmod +x /usr/local/bin/kind
    fi
fi

# ── Parallelise kind creation and Docker image builds ────────────────────────
# kind cluster creation (~3-4 min) and Docker image builds (~3-5 min) are
# independent, so run them concurrently to halve total wall-clock time.

# Start kind cluster in the background if it doesn't already exist
KIND_PID=""
if ! kind get clusters 2>/dev/null | grep -q "^${CLUSTER_NAME}$"; then
    echo "Creating kind cluster '${CLUSTER_NAME}' in background..."
    kind create cluster --name ${CLUSTER_NAME} --image kindest/node:v1.34.0 -v 3 --wait 5m --retain &
    KIND_PID=$!
else
    echo "Kind cluster '${CLUSTER_NAME}' already exists."
fi

# Build Docker images while the kind cluster creates.
# In CI, continuo-base is pre-built with layer cache by docker/build-push-action
# before this script runs; skip building it again if it's already present.
if ! docker image inspect continuo-base:latest > /dev/null 2>&1; then
    echo "Building continuo-base image..."
    DOCKER_BUILDKIT=1 docker build -t continuo-base:latest -f Dockerfile.base .
fi
# dbt-base must exist before docker compose build because dbt-compile-and-load
# depends on it and is now in the default (non-profiled) service set.
echo "Building dbt base image..."
DOCKER_BUILDKIT=1 docker build -t dbt-base:latest dbt/base/
echo "Building s3-sidecar image..."
DOCKER_BUILDKIT=1 docker build -t s3-sidecar:latest s3-sidecar/
# continuo-dbt must exist before docker compose build too: dbt-compile-and-load
# copies the program from it, and a dbt Job's setup step copies it into the pod.
echo "Building continuo-dbt image..."
DOCKER_BUILDKIT=1 docker build -t continuo-dbt:latest -f execution-controller/Dockerfile.continuo-dbt \
    --build-arg BASE_IMAGE=continuo-base:latest .
# Built on continuo-dbt, so it builds after it.
echo "Building the named-user e2e fixture image..."
DOCKER_BUILDKIT=1 docker build -t "${NAMED_USER_IMAGE}" tests/e2e/fixtures/named-user/
# The worker the e2e suite runs in kind: its prod image (a static binary on
# alpine), as a customer's cluster runs it, so the cluster holds no Go
# toolchain image for it.
DOCKER_BUILDKIT=1 docker build -t continuo-worker:latest -f worker/Dockerfile.prod \
    --build-arg BASE_IMAGE=continuo-base:latest .
# The python e2e fixture: a domain image built the way a real domain repository
# builds one — the published runtime base plus that project's contracts and
# scripts. The e2e posts this exact tag as the release's image_tag, and the
# execution-controller runs it verbatim. The Dockerfile has two targets, and a
# build with no --target builds the last one, so each build names its own.
echo "Building python e2e fixture images..."
DOCKER_BUILDKIT=1 docker build --target probe -t "${PY_FIXTURE_IMAGE}" tests/e2e/fixtures/py-probe/
DOCKER_BUILDKIT=1 docker build --target mismatch -t "${PY_MISMATCH_IMAGE}" tests/e2e/fixtures/py-probe/
echo "Pulling continuo-python-runtime (postgres) image..."
docker pull ghcr.io/carolsimone/continuo-python-runtime-postgres:v0.17.0
echo "Building service images (batched)..."
# Build in small batches instead of all ~13 services at once. On a 2-CPU/7.75GB
# CI runner, building everything in parallel thrashes memory and disk I/O so badly
# that layer export stalls (observed: one image export hung ~27 min). Batches of
# BUILD_BATCH (default 2, ≈ the runner's CPU count) keep memory/disk in budget.
# The buildable service list is derived from the merged compose config so it
# tracks COMPOSE_FILE (CI adds docker-compose.ci.yml).
# Portable array build (macOS bash 3.2 has no `mapfile`).
_buildable=()
while IFS= read -r _svc; do [ -n "$_svc" ] && _buildable+=("$_svc"); done < <(docker compose config --format json \
  | python3 -c "import sys,json; print('\n'.join(k for k,v in json.load(sys.stdin)['services'].items() if 'build' in v))")
_batch=()
_build_batch() {
    [ "${#_batch[@]}" -eq 0 ] && return 0
    echo "  building: ${_batch[*]}"
    if ! DOCKER_BUILDKIT=1 docker compose build "${_batch[@]}"; then
        echo "ERROR: 'docker compose build ${_batch[*]}' exited non-zero" >&2
        return 1
    fi
    echo "  built OK: ${_batch[*]}"
}
for _svc in "${_buildable[@]}"; do
    _batch+=("$_svc")
    if [ "${#_batch[@]}" -ge "${BUILD_BATCH:-2}" ]; then _build_batch; _batch=(); fi
done
_build_batch
echo "===== DIAG: all compose build batches complete ====="

# Build dbt project images and load into KIND

IMAGE_TAG="$(git rev-parse --short HEAD)-$(date +%s)"
echo "===== DIAG: IMAGE_TAG=${IMAGE_TAG} ====="
echo "Using IMAGE_TAG=${IMAGE_TAG} for dbt project images"

DBT_PROJECTS=(service-1 service-2 service-3)
echo "Building dbt project images with content-addressed tag..."
for project in "${DBT_PROJECTS[@]}"; do
    DOCKER_BUILDKIT=1 docker build \
        -f "dbt/projects/${project}/Dockerfile.local" \
        -t "${project}:${IMAGE_TAG}" \
        "dbt/projects/${project}/"
done

PER_PROJECT=""
for project in "${DBT_PROJECTS[@]}"; do
    [ -n "$PER_PROJECT" ] && PER_PROJECT="${PER_PROJECT},"
    PER_PROJECT="${PER_PROJECT}${project}=${IMAGE_TAG}"
done
export IMAGE_TAG_PER_PROJECT="$PER_PROJECT"
echo "Exported IMAGE_TAG_PER_PROJECT=${IMAGE_TAG_PER_PROJECT}"

# Write the per-project image tags to the bind-mounted tests/e2e/.image-tags file
# (immutable setup metadata). The e2e rebuilds release-controller's production pointers
# from this before each consumer, so a prior test's change to a production
# pointer cannot break a later read.
printf '%s' "$PER_PROJECT" > tests/e2e/.image-tags
echo "Wrote per-project image tags to tests/e2e/.image-tags"

# continuo-execution-controller is already built by 'docker compose build'
# above with the correct tag, so no need to rebuild it here.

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
echo "Loading images into kind (sequential)..."
# Load one image at a time. `kind load` imports a tarball into the node's
# containerd, which is disk-write-bound; on a 2-CPU/7.75GB CI runner, loading
# all images at once thrashes disk I/O and can stall the import. Sequential
# loading keeps disk pressure bounded — the same reason the image build above
# is batched.
for project in "${DBT_PROJECTS[@]}"; do
    kind load docker-image "${project}:${IMAGE_TAG}" --name "${CLUSTER_NAME}"
done
kind load docker-image continuo-execution-controller:latest --name ${CLUSTER_NAME}
kind load docker-image continuo-worker:latest --name ${CLUSTER_NAME}
kind load docker-image dbt-base:latest --name ${CLUSTER_NAME}
kind load docker-image s3-sidecar:latest --name ${CLUSTER_NAME}
kind load docker-image continuo-dbt:latest --name ${CLUSTER_NAME}
# Built locally from a pulled base, so a plain `kind load docker-image` works —
# kind_load_pulled_image is only needed for images pulled directly.
kind load docker-image "${PY_FIXTURE_IMAGE}" --name ${CLUSTER_NAME}
kind load docker-image "${PY_MISMATCH_IMAGE}" --name ${CLUSTER_NAME}
kind load docker-image "${NAMED_USER_IMAGE}" --name ${CLUSTER_NAME}
# The validation image is pulled, not built locally, so a plain `kind load
# docker-image` fails on a containerd-backed image store — see
# scripts/lib/common.sh:kind_load_pulled_image.
kind_load_pulled_image ghcr.io/carolsimone/continuo-python-runtime-postgres:v0.17.0 "${CLUSTER_NAME}"
echo "✓ All images loaded into kind"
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
echo "Starting dbt-compile-and-load..."
docker compose up -d dbt-compile-and-load
echo "Compiling and uploading dbt manifests to MinIO S3..."
docker exec dbt-compile-and-load uv run python -m dbt_upload load --projects-dir /app/projects --target minio --release-id e2e-baseline
echo "✓ dbt manifests compiled and uploaded to MinIO S3 (key: <project>/e2e-baseline/manifest.json)"

# The e2e writes release-controller's production pointers from the per-project
# image tags in tests/e2e/.image-tags (seedBaselineProductionPointers) and reads
# image_tag from the production pointers, the production source of truth, so no
# S3 image-tag sidecar is needed.

# Materialize dbt seeds into e2e_schema. The e2e topology is seeded directly
# through release-controller's announce-topology (no release is parsed), and the standing "seed" schedule is
# not run before the seed-dependent models (e.g. table_a = ref('seed_table_1')),
# so their seed inputs must already exist in the shared dbt database. Only
# service-1 ships seeds; dbt-compile-and-load shares continuo_dbt with the kind
# run-jobs, so seeds land where those jobs read them.
echo "Materializing dbt seeds into e2e_schema..."
docker exec dbt-compile-and-load bash -c "cd /app/projects/service-1 && dbt seed --profiles-dir ."
echo "✓ dbt seeds materialized"

# Create the table that service-1's external_probe_reader model reads and no model
# builds: the table an outside system loads. topology-controller turns that read
# into an unknown-external node, and the unknown-external-node e2e test runs
# the reader, whose Job selects from it. It is created as the warehouse's own
# login, the one dbt and the run Jobs sign in as, so the reader may select from
# it. The local warehouse is Postgres (WAREHOUSE_ENGINE=postgres, the dbt
# profiles' type), and both statements are idempotent.
echo "Creating the outside table e2e_raw.external_probe..."
docker compose exec -T -e PGPASSWORD=local-continuo_warehouse postgres \
  psql -v ON_ERROR_STOP=1 -U continuo_warehouse -d continuo_dbt <<'SQL'
CREATE SCHEMA IF NOT EXISTS e2e_raw;
CREATE TABLE IF NOT EXISTS e2e_raw.external_probe AS SELECT 1 AS id;
SQL
echo "✓ outside table e2e_raw.external_probe created"

# Wait for control plane
echo "Waiting for control plane..."
kubectl wait --for=condition=Ready node/${CLUSTER_NAME}-control-plane --timeout=60s

kubectl create serviceaccount ${CLUSTER_NAME}-app-sa || echo "ServiceAccount already exists, continuing..."
kubectl create clusterrolebinding ${CLUSTER_NAME}-app-admin \
  --clusterrole=cluster-admin \
  --serviceaccount=default:${CLUSTER_NAME}-app-sa || echo "ClusterRoleBinding already exists, continuing..."

# Warehouse credentials for the validation pods, which execution-controller attaches via
# envFrom (VALIDATION_WAREHOUSE_SECRET). The host bridge IP is used because the
# validation Job runs inside kind and reaches Postgres on the host, not via the
# compose service name.
echo "Creating validation warehouse Secret..."
export DOCKER_BRIDGE_IP=$(docker network inspect bridge --format='{{(index .IPAM.Config 0).Gateway}}' 2>/dev/null || echo "")
envsubst < tests/e2e/k8s/validation-warehouse-secret.yaml | kubectl apply -f - || {
  echo "Error: failed to create validation warehouse Secret"; exit 1
}

# S3 keys for the Job pods, which they read by Secret reference
# (JOB_S3_SECRET_NAME).
echo "Creating Job S3 Secret..."
kubectl apply -f tests/e2e/k8s/job-s3-secret.yaml || {
  echo "Error: failed to create Job S3 Secret"; exit 1
}

# The worker PKI: the folder the compose execution-controller reads, and the
# Secrets the worker reads in kind (the compose worker with its kubeconfig, and
# the e2e worker in the cluster).
echo "Creating the worker PKI and the worker's Secrets..."
bash scripts/worker-pki.sh generate compose/worker-pki
bash scripts/worker-pki.sh apply compose/worker-pki default || {
  echo "Error: failed to create the worker's Secrets"; exit 1
}

# The ServiceAccount every Job pod runs under (JOB_SERVICE_ACCOUNT): no
# permission, no token mounted. A Job whose ServiceAccount is missing gets no
# pod, so its attempt ends at the start timeout.
echo "Creating the Job ServiceAccount..."
kubectl apply -f tests/e2e/k8s/job-service-account.yaml || {
  echo "Error: failed to create the Job ServiceAccount"; exit 1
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

mkdir -p execution-controller/kubeconfig
cp kubeconfig/kubeconfig.yaml execution-controller/kubeconfig/kubeconfig.yaml
echo "✓ Copied kubeconfig to execution-controller/"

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
