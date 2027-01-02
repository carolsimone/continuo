# E2E System Test

Comprehensive end-to-end test validating continuo's run orchestration and release checks.

## Test Overview

The suite covers both run orchestration and the dbt release check. The happy-path test exercises a 6-node `ftable_*` topology through every component:
- `run-controller` - Plans and creates runs, dispatches ready tasks, owns the run/task lifecycle
- `catalog` - Applies each promoted release to the Neo4j topology (a node a release drops stays, retired, with its history), serves the topology, code-version and failure-precedent reads (nodes, code versions, precedents), and backs up each tenant's graph to MinIO (`catalog-backup take`)
- `execution-controller` - Hands every attempt to the worker, which runs it as a Kubernetes Job in kind, and decides how each attempt ended
- `topology-controller` - Parses dbt manifests (candidate + legacy paths)
- `release-controller` - Owns the candidate release lifecycle, the live release and each project's production pointer
- `ui` - HTTP API verified to return correct scheduler/task/release data

### Topology layout

```
ftable_a (service-1)  ftable_b (service-1)
              \           /
           ftable_c (service-3)
          /                    \
ftable_d (service-2)   ftable_e (service-2, FAILS)
          \                    /
           ftable_f (service-3)  <- never deployed in failure path
```

## From Blank State (first run / full reset)

Use this when starting from a completely pruned Docker environment.

```bash
# 1. Full reset — wipes all containers, images, volumes, and the kind cluster
make nuke

# 2. Bootstrap everything in the background:
#    - Creates the kind cluster
#    - Builds every image of the stack from docker-bake.hcl (continuo-base and
#      dbt-base included)
#    - Builds the dbt project images and pushes every image a Job runs to
#      the local registry kind pulls from (see "Local image registry")
#    - Compiles dbt manifests (requires postgres to be up briefly)
#    - Writes the kubeconfig into kubeconfig/
#    - Starts docker-compose in detached mode: every component, from the image
#      an install runs, and the worker's forward proxy worker-proxy
bash scripts/setup.sh

# 3. Start the container the suite runs in (e2e-runner), wait until every
#    component is ready and upload the dbt manifests
bash tests/e2e/start-components.sh

# 4. Start the ui container
docker compose up -d ui

# 5. Deploy the worker, from the image setup.sh loaded, into the kind cluster
bash tests/e2e/deploy-worker.sh

# 6. Run the tests
docker exec e2e-runner \
  go test -v -count=1 -timeout 172m /app/tests/e2e/...

# 7. Clean up k8s resources
bash tests/e2e/cleanup-worker.sh
```

> `setup.sh` takes ~10 minutes on first run.

### Another warehouse engine

The stack's warehouse is Postgres. `WAREHOUSE_ENGINE=trino bash scripts/setup.sh` or `WAREHOUSE_ENGINE=duckdb bash scripts/setup.sh` sets it up on Trino over Iceberg or on DuckDB over DuckLake instead (`scripts/lib/warehouse-engine.sh`). `setup.sh` writes the engine into `.env`, so docker compose and every later script use it, the next `setup.sh` that names no engine included. On these two engines:

- only the projects marked `every-engine` in `tests/e2e/k8s/warehouse-projects` get warehouse Secrets, because the SQL of the others is Postgres's;
- `setup.sh` loads no dbt seeds and makes no `e2e_raw.external_probe`;
- run only the tests of every warehouse engine (`-run '^TestE2E_(SchemaCheck|FixContract|Backfill)_'`): the [schema check test](fixtures/schema-check/README.md), the [fix contract test](fixtures/fix-contract/README.md) and the [backfill test](fixtures/backfill/README.md).

## Subsequent Runs

When the kind cluster and all Docker images already exist:

> Every Job signs in with its project's logins, which `tests/e2e/warehouse-logins.sh` makes on the compose Postgres for each project of `tests/e2e/k8s/warehouse-projects` (Trino and DuckDB keep no logins apart, so there it makes only Secrets), with their Secrets in kind, and prints as the worker's `WORKER_SECRET_ROLES`: `setup.sh` and `deploy-worker.sh` run it, and a project it does not list has every Job refused `unknown_secret_role`. A Python project's `csv_source` role names the Secret `continuo-job-s3` (`tests/e2e/k8s/job-s3-secret.yaml`), which `setup.sh`, `provision-k8s-test-env.sh` and `deploy-worker.sh` apply; on an existing cluster without it, run `kubectl apply -n default -f tests/e2e/k8s/job-s3-secret.yaml` once. The same goes for the Job ServiceAccount every Job pod runs under (the worker's `JOB_SERVICE_ACCOUNT=continuo-job`): a Job whose ServiceAccount is missing gets no pod, so its attempt fails at the start timeout. On an existing cluster without it, run `kubectl apply -n default -f tests/e2e/k8s/job-service-account.yaml` once.

```bash
# Tear down stale containers — including any left over from the main project directory
# (the main project uses bare container names like /run-controller, /ui that conflict with this worktree)
docker rm -f run-controller catalog execution-controller execution-controller-2 worker-proxy ui e2e-runner 2>/dev/null || true
docker compose --profile '*' down

# Start (or restart) all docker-compose services, every component included. A
# component whose code changed needs its image built again:
# docker compose up -d --build <component>. The one-shot streams-init
# service creates every Redis stream and consumer group under the continuo:
# prefix and exits; the components wait up to five minutes for their groups.
docker compose up -d
# The compose Redis has no persistence: after it restarts or loses its data,
# run `docker compose up streams-init` to create the streams and groups again.

# Start the e2e runner, wait until every component is ready (catalog waits for
# neo4j, which can take up to 90s) and upload the dbt manifests
bash tests/e2e/start-components.sh

# Start ui
docker compose up -d ui

# If any image changed since last run, or the kind cluster has no local registry
# yet (no tests/e2e/.image-digests), rebuild the images, push the Job images to
# the local registry, reload the worker into kind and deploy both workers (it
# runs deploy-worker.sh):
bash tests/e2e/provision-k8s-test-env.sh
# Otherwise, if images are unchanged, just (re)deploy the worker. It stops,
# naming provision-k8s-test-env.sh, when tests/e2e/.image-digests names no image
# or the local registry no longer holds one of them:
# bash tests/e2e/deploy-worker.sh

# Run the tests
docker exec e2e-runner \
  go test -v -count=1 -timeout 172m /app/tests/e2e/...

# Clean up k8s resources
bash tests/e2e/cleanup-worker.sh
```

`docker compose up -d` interpolates `DOCKER_BRIDGE_IP` into execution-controller's
`S3_ENDPOINT_URL` (MinIO's address, which it writes into the recipes of the Jobs
that read S3), defaulting to `172.17.0.1`, Docker's default bridge gateway.
`scripts/setup.sh` and `make e2e-full` set it to the gateway
`docker network inspect bridge` reports; on a host whose bridge has another
gateway, export it the same way before `docker compose up`.

A component's container runs the image its `Dockerfile.prod` builds, as that
image's own user, with no source mounted, so a change to a component's code runs
only once its image is built again: `docker compose up -d --build <component>`
(`provision-k8s-test-env.sh` builds only the images kind runs). A change to a
test needs no build: docker-compose.yml mounts `tests/e2e`, the modules the
suite imports and `cli` into `e2e-runner`. A change to the `go.mod` of a module
it does not mount (`agent-chat`, `egress-proxy`, `execution-controller`,
`release-controller`, `remediation`) needs
`docker compose build e2e-runner`.

The stack's components seal every file of a tenant's sealed folder with the
install key `scripts/ensure-dev-env.sh` writes into the repository's `.env`
(`OBJECT_ENCRYPTION_KEY`, a random key per stack), and so does the dbt baseline
loader. A test reads and writes MinIO objects as the components do, through the
helpers of `tenant_files_test.go`: `openTenantFile` opens what it reads from a
tenant's sealed folder, `sealTenantFile` seals what it stores there, and
`requireStoredSealed` checks that an object is stored sealed and that none of
its plaintext shows. They take the key from `OBJECT_ENCRYPTION_KEY`, which
docker-compose.yml sets on the `e2e-runner` container the suite runs in, and,
when it is unset, as on a run from the host, from the
`OBJECT_ENCRYPTION_KEY=` line of the repository's `.env`, and fail the test when
neither holds one. Every e2e release is the default tenant's,
so its files sit under `tenants/default/` (`projectFileKey`).

Or use the convenience target (assumes kind cluster and images already exist):

```bash
make e2e-full
```

`make e2e-full` runs `docker compose up -d`, starts the e2e runner and waits for
every component (`start-components.sh`), runs `provision-k8s-test-env.sh`, then
executes the tests.

## Auth e2e suite (OIDC against Dex)

The auth suite exercises the real OIDC login flow (ui in `oidc` mode
against a Dex identity provider). It is skipped unless `UI_AUTH_HTTP_BASE` is
set.

```bash
# Requires the standard stack to be up (run-controller, catalog, redis, …).
docker compose build ui-auth
docker compose --profile auth-e2e up -d dex ui-auth

docker exec -e UI_AUTH_HTTP_BASE=http://ui-auth:8090 e2e-runner \
  go test -v -run TestAuthOIDC /app/tests/e2e/...

docker compose --profile auth-e2e down dex ui-auth
```

Static users (password `password`): `operator@example.com` (operator role via
email override), `viewer@example.com` (viewer), `norole@example.com` (no role —
denied). Dex static users carry no groups claim; the groups-mapping path is
covered by ui unit tests.

## Script Reference

| Script | What it does |
|--------|-------------|
| `scripts/setup.sh` | Full bootstrap, on the warehouse engine `WAREHOUSE_ENGINE` names (when it is not set, the engine of the last setup, which `.env` holds, else Postgres): kind cluster + image builds + an empty local registry with every Job image + dbt manifests + dbt seeds + the outside table `e2e_raw.external_probe` + kubeconfig + compose up |
| `tests/e2e/start-components.sh` | Starts the container the suite runs in (`e2e-runner`, the `e2e` profile), creates execution-controller's second instance (`execution-controller-2`, the `second-instance` profile) stopped, restarts each component that still holds a setting an interrupted test gave it, waits at most five minutes until every component answers its readiness check and listens on the ports the suite dials, asking them all at the same time, and uploads the dbt manifests. It starts no component: `docker compose up -d` does. When one does not answer it names it, prints every container's state and last log lines, and fails |
| `tests/e2e/provision-k8s-test-env.sh` | Rebuilds the worker, Job, dbt and python fixture images, loads the worker into kind, pushes every Job image to the local registry, regenerates kubeconfig, then runs `deploy-worker.sh`, which deploys both workers (it needs the compose stack up, as `make e2e-test` does) |
| `tests/e2e/deploy-worker.sh` | The one script that deploys the e2e workers (`TestOnlyDeployWorkerShDeploysTheE2EWorkers` in `pkg/deploycheck`): the tenant `default`'s in `default`, from `k8s/worker-deployment.yaml` and the image already in kind, and the second tenant's in its own namespace, with `helm upgrade --install` of the chart `deploy/continuo-worker` as a customer installs it (no rebuild), after checking that `tests/e2e/.image-digests` names the Job images, starting the local registry if it stopped, pointing the kind nodes at it and pulling every recorded image onto each node (it stops when the registry no longer holds one); before the tenant `default`'s worker starts it applies the worker's admission policy for `default`, rendered from the chart with `helm template`, and the chart installs the second tenant's, so it needs `helm` (it stops, naming it, when helm is missing); used by CI after `setup.sh` |
| `tests/e2e/cleanup-worker.sh` | Removes the worker, its RBAC and Secrets, the Job S3 Secret, the e2e schedule's Jobs, the `e2e-no-pods` ResourceQuota, the cordon a killed test left on the machines, the workers' admission policies and the second tenant's namespace, with the chart's release in it, from the kind cluster |

### How CI runs it

`.github/workflows/ci-sharded.yml`, the one CI, runs the suite in six shards,
each on a GitHub-hosted runner of its own that brings up its own stack from a
blank state. The runners are x86 on a pull request and on `main`. A release runs
the workflow on arm64 too: `release.yml` calls it for the tagged commit (the job
`ci-arm64`), with the Go tests, the images, the shards and the installs on
arm64, and publishes no chart when a job fails.

The stack's images are built once per run, by the `images` job: every image of
the `e2e` group of `docker-bake.hcl` (the build services of
`docker-compose.yml`, each component's from its `Dockerfile.prod`, the runner
`e2e-runner`, `continuo-dbt`, `s3-sidecar`, the worker, the e2e fixture
images and the dbt project images) and of its `container-tests` group (the test
images `agent-remediation-tests` and `topology-controller-tests`), with
`scripts/ci-push-images.sh`, which pushes an image again when the registry does
not know yet a layer it has just accepted. It pushes each
to `ghcr.io/<owner>/continuo-ci-images:<target>-run-<run id>` and keeps the
build cache in `ghcr.io/<owner>/continuo-ci-cache:<target>`, so a run reuses
the layers of the runs before it (a cache the registry refuses is an error line
of the log and fails nothing); it writes nothing to the GitHub Actions
cache. The cache holds x86 layers, so a run on arm64 neither reads nor writes it
and builds every image in full. The `expire-images` job then deletes the images
older than three days, and the cache versions a newer push left untagged three
days ago or more (`scripts/ci-expire-images.sh`); no shard waits for it. A shard or an
`install` job re-run more than three days after its run finds no images and
needs every job of the run re-run. A pull request
from a fork, and any run Dependabot starts, gets a read-only token and pushes
nothing: the `images` job leaves
its outputs empty, each shard builds its own images in `setup.sh`, and each
`install` job builds the ones the chart names.

The same images also install the chart `deploy/continuo`: the three `install`
jobs, which run beside the shards, load the `chart` group of `docker-bake.hcl`
into a kind cluster (`scripts/install-test/load-chart-images.sh`) and check the
install with `scripts/install-test/run.sh`.

Each shard's `e2e` job runs:

1. `bash scripts/setup.sh` with `STACK_PULL_REGISTRY` and `STACK_PULL_TAG`
   set from the `images` job's outputs, under `scripts/run-with-deadline.sh`,
   which kills every process it started after 45 minutes. While the kind
   cluster is created, it pulls every image of the `e2e` group, up to
   four at once, and tags each with its local name. On a fork's or
   Dependabot's pull request both are empty and it builds the images.
2. `make wait-for-components`: every component container is running
3. On the first shard only, `make test-containers`: it pulls the two test
   images, then runs the tests that need a container: agent-remediation's
   packaging tests and topology-controller's tests, each in its test image (the
   `container-tests` profile of `docker-compose.yml`), and those of s3-sidecar
   and dbt
4. `bash tests/e2e/start-components.sh`
5. `docker compose up -d ui`
6. `bash tests/e2e/deploy-worker.sh` (images pushed and loaded by setup.sh)
7. `docker exec e2e-runner go test -v -timeout 100m -run '<the shard's tests>' /app/tests/e2e/...`
8. `bash tests/e2e/cleanup-worker.sh`

`.github/workflows/warehouse-e2e.yml` runs the
[tests of every warehouse engine](#another-warehouse-engine) on Trino and on
DuckDB, each engine on a runner and a stack of its own that builds its own images:
every night, before a release of continuo (`release.yml` publishes no chart when it
fails), and on a pull request that changes a test, its projects, their base image
or a script that only prepares the warehouse (its `paths`).
`TestEveryWarehouseEngineRunsTheSchemaCheckTest` in `pkg/deploycheck` fails when
an engine of `pkg/warehouse` has no run of them.

A pull request whose every changed file is documentation (`docs/**`, any
`README.md` or `AGENTS.md`, `CONTRIBUTING.md`: the files of the `area/docs`
label in `.github/labeler.yml`) runs no shard. The `changes` job marks it
docs-only, `plan`, `go-tests`, `images`, `expire-images`, `e2e`, `install`,
`topology-controller-image`, `trino-seed-load` and `empty-table-identity` are
skipped, and the final `ci-sharded` job passes when `changes` and `checks`
passed (`scripts/ci-sharded-gate.sh`). A push to main and a run started by hand
run every job.

CI uses `deploy-worker.sh` (not `provision-k8s-test-env.sh`) because
`setup.sh` has already put every image in the image store, pushed the Job images
to the local registry and loaded the worker into kind.

`setup.sh` builds the images through `scripts/lib/stack-images.sh`: the
targets of the `stack` group of `docker-bake.hcl` (the base images
`continuo-base` and `dbt-base`, then the `e2e` group), `BUILD_BATCH` (default
2) per `docker buildx bake` run, so a small host does not build every image at
once. They are loaded into the image store under the names compose, kind and
the local registry look up. A service a compose profile adds
(`COMPOSE_PROFILES`) that `docker-bake.hcl` does not build is then built with
`docker compose build`; in pull or skip mode such a service fails `setup.sh`
before it pulls. An
image built on another names it as a build context
(`contexts = { continuo-base = "target:continuo-base" }`), so the bake run
builds it first. The dbt project images are tagged `STACK_DBT_TAG`, which
defaults to the commit and the time. With `STACK_PULL_REGISTRY` and
`STACK_PULL_TAG` set, `setup.sh` pulls the `e2e` group instead of building;
with `SKIP_IMAGE_BUILD=1` it uses the images already in the image store. `make
test-containers` gets the `container-tests` group the same three ways, just
before it runs them, and `load-chart-images.sh` the `chart` group
(`stack_group_images`). In
both cases it fails, naming each one, when an image of the group is not
in the image store. In pull mode, a pull that fails with an error a later try
can get past (an unexpected status code, a reset connection, a timeout, a 5xx
answer, or a part of the image that the registry does not find yet although it knows
the image's name, as ghcr.io can for a short time after a push)
is tried again after 5, 15, 30 and 60 s. A pull that still fails, or that
fails for another reason, fails `setup.sh`, naming each image, its tries and
docker's last error. `scripts/lib/registry-errors.sh` holds the rule on which
errors are tried again, for these pulls and for the pushes and reads of
`deploy.yml`. Docker's error is read with the image's reference, its
repository and its tag left out, so a tag such as `ui-timeout-fix` matches no
kind of error. When the registry
does not hold an image (`manifest unknown`, or containerd's
`failed to resolve reference …: not found`), the message adds that
ci-sharded's images expire, so an expired one needs every job of its run
re-run. When a pull
could not run at all, it fails naming `xargs`' exit code; the error printed
while pulling says why.
`tests/e2e/provision-k8s-test-env.sh` builds the images it
loads and pushes, the `provision` group of the same file. `scripts/check-stack-images.sh` (`make guards`) fails
when `docker-bake.hcl` leaves out a service `docker-compose.yml` builds, tags
one under another name than compose gives it, builds no image under a name
`scripts/lib/registry.sh` pushes, builds an image `deploy.yml` publishes from
another Dockerfile or folder than `deploy.yml` does (its `chart` group), or
builds no image that `setup.sh` (its `e2e`
group) or `provision-k8s-test-env.sh` (its `provision` group) loads into kind.

The `plan` job splits the tests with `scripts/e2e-shards.py` (run as `uv run --project scripts scripts/e2e-shards.py`, so its Python is the one `scripts/pyproject.toml` names), using the time
each test took in an earlier run (`tests/e2e/durations.json`), so every shard
runs about as long. A test with no recorded time weighs the median. The first
shard's container tests are recorded there too, under `container-tests`, and
the plan gives that shard less e2e time to make up for them. The final
`ci-sharded` job merges the times every shard recorded into the run's
`e2e-durations` artifact (`durations.json`), beside how many shards the plan
made (`shards.txt`).

The `e2e-durations` workflow (`.github/workflows/e2e-durations.yml`) keeps
`tests/e2e/durations.json` current. Each day at 05:23 UTC, and when started by
hand, it runs `scripts/refresh-e2e-durations.sh`:
- It takes the `e2e-durations` artifact of the latest green ci-sharded run of
  a push to main, and plans as many shards as that run planned.
- It measures, with those times, the shards the committed file plans.
- When the slowest of them runs more than 20% longer than the fastest
  (the script's `MARGIN`), and the new times plan a slowest shard at least
  5% shorter (`MIN_GAIN` in `scripts/e2e-shards.py`), it opens the pull
  request `test(e2e): refresh the e2e test durations` from the branch
  `ci/e2e-durations`.
- The refreshed file holds the run's time for every test the suite lists, the
  committed time of a test the run did not record, and no test the suite no
  longer has.
- While a pull request from this repository's `ci/e2e-durations` is open, it
  opens no other. A fork's pull request from a branch of that name does not
  count.
- The run's step summary shows both plans, shard by shard.

The pull request takes the same checks and merge rules as any other. A
GitHub App opens it, because this repository does not let the workflow's own
token open pull requests, and a pull request opened with that token would
start no checks. The App is set up once:
1. In GitHub, open **Settings → Developer settings → GitHub Apps → New GitHub
   App**. Name it, for example, `continuo-e2e-durations`. Turn the webhook
   off.
2. Under **Repository permissions**, give it **Contents: Read and write** and
   **Pull requests: Read and write**, and nothing else.
3. Create it, generate a private key, and install it on this repository only.
4. Add two repository secrets: `E2E_DURATIONS_APP_ID` (the App ID) and
   `E2E_DURATIONS_APP_PRIVATE_KEY` (the whole `.pem` file).
5. Keep the App off every ruleset's bypass list.

Without the secrets, the workflow still plans and reports. It fails only on
a day the shards need new times, with a message that names the two secrets.
To refresh the file by hand instead, download the `e2e-durations` artifact of
a green ci-sharded run and copy its `durations.json` over
`tests/e2e/durations.json`.

Timeouts: each shard's `go test -timeout` is 100 minutes, which covers the
shard's planned time several times over and the suite's longest per-test
context ceiling (47 minutes, the seed reload test), so a wedged test fails
with its own assertion. The step around it allows 110 minutes, the job 150.

A shard runs only some of the tests, in the suite's order, so a test cannot
rely on what another test leaves behind. Each test sets up what it reads:
- A test that posts a release whose check builds upstream nodes from
  production calls `ensureBuiltFromProdRelations` (`helpers.go`) with those
  tables. It creates each missing table and drops only the ones it created.
- A test that starts a run of a schedule announces the topology first
  (`seedTopology`).

## UI Dashboard

After a successful test run the dashboard at **http://localhost:8090** shows live data:

```bash
open http://localhost:8090
```

You should see:
- 1 scheduler card with a **succeeded** badge
- A task table with **6 tasks** (the `ftable_*` topology), each with **succeeded** status
- ISO-8601 timestamps showing when each task ran

## Architecture

The E2E test uses a hybrid setup:

**In docker-compose:**
- PostgreSQL, Redis, Neo4j (data stores), MinIO (S3 — dbt manifests)
- run-controller, catalog, topology-controller, release-controller, remediation, agent-remediation, agent-chat, dead-letter-controller (components). Every component runs from the image an install runs (its `Dockerfile.prod`), as that image's own user, with no source mounted (`TestComposeRunsEveryComponentAsAnInstallDoes` in `pkg/deploycheck`)
- `e2e-runner` (the `e2e` profile, `tests/e2e/Dockerfile`), the container the suite runs in: Go with a filled build cache, kubectl with the kind cluster's kubeconfig, and the docker command with the host's Docker socket, with which the tests stop, start and enter the components' containers. A test that changes a setting of a component (`restartWithSetting` in `compose.go`) stops its container, copies the setting into it as `/tmp/override.env` and starts it again; the `x-overridable` entrypoint of `docker-compose.yml` reads that file. Switching the setting off empties the file, so the component runs with its compose settings alone. A test that was interrupted leaves its setting behind, and `start-components.sh` restarts such a component without it
- execution-controller (health `:8084/ready`, worker port `:50057`), with no Kubernetes access: it hands every attempt to the worker. Its host name names its instance in the worker's lease. A second instance, `execution-controller-2` (the `second-instance` profile: the same image, settings and mounts), exists stopped, for the test of a worker's lease moving; both carry the network alias `execution-controller`, so a lookup of that name reaches whichever runs. It reads `config/dbt-commands.yaml`, whose `projects: service-1:` block runs service-1's dbt as `customname-dbt`, so the suite proves a project's own command dialect
- egress-proxy (forward proxy for the outbound HTTP of agent-chat and agent-remediation; they reach their LLM and GitHub only through it, and reach the stack's own components directly via `NO_PROXY`). Health `:8093/ready`, proxy port `:3128`. Its allowlist is `tests/e2e/config/egress-allowlist.yaml`, which admits `stub-llm`, `stub-github` and the public LLM and GitHub APIs
- the forward proxy `worker-proxy` (image `continuo-worker-proxy:latest`, a build service of `docker-compose.yml` and a target of the `e2e` group of `docker-bake.hcl`, built from `tests/e2e/worker-proxy/`, running as its image's unprivileged user on a read-only root filesystem with no capabilities): ports 3128 and 3129 are published only on the docker bridge's gateway (`DOCKER_BRIDGE_IP`, default `172.17.0.1`), where the worker in kind reaches them, and the proxy dials the target a CONNECT names through compose's DNS, only when `TUNNEL_TARGETS` (`execution-controller:50057`) names it, answering any other `403`; port 3128 tunnels CONNECT unopened, port 3129 answers the TLS handshake itself with a certificate its own authority (`CN=continuo e2e inspecting proxy`) signs, as a proxy that inspects traffic does, and port 3130 (the control port, not published, reached with `docker exec worker-proxy wget`) holds every byte the worker sends (`POST /hold`) and closes the tunnels open meanwhile (`POST /release`), so a test can lose the worker's answer to a Run
- the receiver `stub-otlp` (`tests/e2e/stub-otlp`), the address of node telemetry export for both workers: port 9300 is published only on the docker bridge's gateway, where the workers in kind reach it. It keeps the last 2,000 requests as they came, headers and body, and `GET /received?contains=<text>` returns the ones whose body holds a text, such as a task's id

**In kind cluster (Kubernetes):**
- dbt project jobs (run as k8s Jobs, one per table), every image pulled from the local registry
- Secret `continuo-job-s3` (`tests/e2e/k8s/job-s3-secret.yaml`, the MinIO keys), which `scripts/setup.sh` and `deploy-worker.sh` apply: the Job pods that read S3 themselves (a `python-csv` node's run and validation) read their keys from it by reference, through their project's `csv_source` role
- each project's warehouse logins (`tests/e2e/warehouse-logins.sh`, for the projects of `tests/e2e/k8s/warehouse-projects`): the Secrets `continuo-warehouse-<project>` (its own login, which owns the tables its Jobs build in `e2e_schema`, may create schemas for its release checks, and reads its own tables and what its line in `warehouse-projects` says it reads) and `continuo-warehouse-verify-<project>` (its verify login, which reads the same and creates only in its project's candidate schemas, which the Postgres event trigger `continuo_grant_candidate_schema` gives it), mapped in the worker's `WORKER_SECRET_ROLES`. `continuo_warehouse` owns `e2e_schema` and `e2e_raw` and the tables no project builds (`e2e_raw.external_probe`, `public.right_name`), and `setup.sh` loads service-1's seeds as service-1's own login. A stack set up before each project had its own login keeps tables `continuo_warehouse` owns, which no Job may replace: `warehouse-logins.sh` warns, and `make nuke` and `scripts/setup.sh` make a fresh one
- ConfigMap `continuo-worker-policy` (`tests/e2e/k8s/worker-policy.yaml`), the worker's policy file (its `WORKER_POLICY_CONFIGMAP`), which the same three scripts apply: the chart's starting file for `localhost:5001` plus the commands of `config/dbt-commands.yaml` (`TestTheE2EPolicyFileIsTheStartingFilePlusE2EsDbtCommands` in `worker/config` holds it to both)
- ConfigMap `continuo-worker-settings` (`tests/e2e/k8s/worker-settings.yaml`), the worker's settings (its `WORKER_SETTINGS_CONFIGMAP`), which the same three scripts apply: its key `paused`, the customer's pause switch, is `"false"`; `worker_pause_test.go` turns it on and off again, and its key `maxJobSize` the chart's maximum Job size, which `job_size_test.go` lowers and puts back
- Secret `worker-telemetry-headers`, which `deploy-worker.sh` makes in each worker's namespace from the files of `tests/e2e/telemetry-headers`: the header each worker sends its spans with
- ServiceAccount `continuo-job` (`tests/e2e/k8s/job-service-account.yaml`), which the same three scripts apply: every Job pod runs under it (the worker's `JOB_SERVICE_ACCOUNT`), with no Role bound to it and no token for the Kubernetes API mounted
- the Job network policy (`tests/e2e/k8s/job-network-policy.yaml`, the NetworkPolicy `job-egress`, which selects every pod labelled `continuo.dev/job-network`), which `deploy-worker.sh` applies through `envsubst` in `default`, and the chart `continuo-worker` installs in the second tenant's namespace: the chart's rules, so the pods of the worker's Jobs and check Jobs reach only the cluster's DNS, the worker's file and telemetry ports and the stack's warehouse (the compose Postgres on 5432, or Trino on 28080) and MinIO (9000) at the docker bridge's gateway. kind's network plugin, kindnet, enforces it (kind v0.24.0 and later: `scripts/setup.sh` installs kind again, with Homebrew on macOS, when the kind present is older, and stops, naming the command that deletes it, when the cluster it finds runs a kindnet that may not list NetworkPolicies, as one an older kind created does), so the worker's network policy check passes (`WORKER_JOB_NETWORK_POLICY=on`)
- the worker's admission policy of each worker's namespace (`continuo-worker-jobs.default`, `continuo-worker-jobs.globex`: a ValidatingAdmissionPolicy and its binding, cluster-wide), which `deploy-worker.sh` renders for `default` from the chart with `helm template` (`worker.admissionPolicy.mode=on`, since `auto` leaves the policy out of the source tree's chart, which names continuo's images by tag; the images of `localhost:5001`, the worker's `WORKER_SECRET_ROLES`) and applies before the worker starts, and the chart `continuo-worker` installs for `globex` (`auto`, since its copy records the registry's digests), and `cleanup-worker.sh` deletes: Kubernetes refuses every Job of that namespace that breaks the worker's rules, a Job made by hand included
- the image `continuo-e2e-named-user:latest` (`tests/e2e/fixtures/named-user/Dockerfile`, built on `continuo-dbt:latest` with `USER continuo`), which `scripts/setup.sh` and `provision-k8s-test-env.sh` build and push to the local registry under a tag of its content: its user is a name, so the kubelet refuses to start it

- the worker (Deployment `worker`, `tests/e2e/k8s/worker-deployment.yaml`, its prod image loaded with `kind load`, applied through `envsubst`), whose connection to execution-controller tunnels through the forward proxy `worker-proxy` (`HTTPS_PROXY=http://${DOCKER_BRIDGE_IP}:3128`), so every run proves the worker behind a proxy. It sends the spans of its attempts to `stub-otlp` (`WORKER_NODE_TELEMETRY_EXPORT_ENDPOINT=http://${DOCKER_BRIDGE_IP}:9300`). Its Jobs request 10m of CPU (`WORKER_JOB_SIZES`; `deploy-worker.sh` sets the same for `globex`'s worker), where the chart's default is 250m, so as many run at once as the kind node has memory for, and a `python-api` Job of the project `svc-py-e2e` may use 512Mi (`WORKER_PROJECT_JOB_SIZES`), the limit `TestE2E_PythonNodeRun_MaterializesAndReportsFailures` takes one over
- a second worker, for the suite's second tenant `globex` (`tests/e2e/tenants.sh`), in a namespace of its own, `globex`, also named `worker`, which `deploy-worker.sh` installs with the chart `deploy/continuo-worker` (release `continuo`), as a customer installs it in a cluster of its own: from a copy of the chart that records the digests of continuo's images in the local registry (`pinned_worker_chart`), with the address of the compose execution-controller's worker port, reached through `worker-proxy`, `globex`'s standing token (`token.globex` of the worker PKI, which `scripts/setup.sh` generates before execution-controller starts, so execution-controller registers it for `globex`) and the worker certificate authority as `worker.registration.token` and `caCert`, the Job S3 Secret, the warehouse logins' Secrets and the policy file of `default`, the compose MinIO's bucket (`k8s/worker-log-bucket-secret.yaml`), `stub-otlp` as `worker.nodeTelemetryExport.endpoint`, and the stack's warehouse and MinIO as the Job network's destinations; Helm refuses to take over a worker a deploy of the manifest left there, and the install then stops, naming `cleanup-worker.sh`, which deletes the namespace; every run proves that the chart connects a worker to a control plane outside its cluster and runs that tenant's work, and that two tenants' workers stay apart (`tenants_test.go`)

The worker and the Job pods in kind reach the docker-compose services through the docker bridge's gateway (`DOCKER_BRIDGE_IP`, 172.17.0.1 by default), where compose publishes their ports: the proxy at `:3128`, `stub-otlp` at `:9300`, Postgres at `:5432`, Trino at `:28080` on a stack set up for it (on no other address, because it has no login), and MinIO at `:9000` (execution-controller's `S3_ENDPOINT_URL`, which it writes into the recipes of the Jobs that read S3).

## Local image registry

kind pulls every image a Job runs from a local registry, so each image has a registry digest and a Job can name it `image@sha256:…`. `scripts/lib/registry.sh` holds the steps, and `scripts/setup.sh` and `tests/e2e/provision-k8s-test-env.sh` run them:

- **The registry** is the container `continuo-registry` (`registry:3.1.2`), on the `kind` Docker network. It is published on the host at `127.0.0.1:5001`, where `docker push` reaches it as `localhost:5001`. `setup.sh` starts it empty, so its storage holds only that run's images; `provision-k8s-test-env.sh` starts it when it is not running and keeps what it holds. `make nuke` removes it.
- **kind pulls from it.** Each kind node gets `/etc/containerd/certs.d/localhost:5001/hosts.toml`, which sends `localhost:5001` to `http://continuo-registry:5000`. So one reference, such as `localhost:5001/service-1:<tag>`, works for the host's push and for the node's pull. containerd 2.2 and later read that folder by default; containerd 2.1 reads it only when its CRI plugin's `config_path` names it, so a node whose containerd does not read it gets that setting at the end of `/etc/containerd/config.toml` and containerd restarts once; a node config that already declares the CRI registry table is refused instead, naming the setting to add.
- **What is pushed:** the dbt project images (`localhost:5001/service-<n>:<tag>`), continuo's images that run as Jobs, each under its published name (`localhost:5001/ghcr.io/carolsimone/continuo-dbt:latest`, `…/continuo-s3-sidecar:latest`, the worker's own `…/continuo-worker:latest`, whose stage steps and start-up checks run in Jobs, and the validation image, `localhost:5001/ghcr.io/carolsimone/continuo-python-runtime-postgres:<version>`), where the chart `continuo-worker` names them, and the python fixture images under a tag of their content (`localhost:5001/continuo-e2e-py-probe:<12 hex>`, `localhost:5001/continuo-e2e-named-user:<12 hex>`). The worker's Deployment runs its image as `kind load` loaded it into the node; its `WORKER_IMAGE`, which its Jobs run, names the registry's copy by digest.
- **Pulled onto the node.** Once pushed, `registry_pull_on_cluster` pulls every recorded image by tag onto each kind node (`crictl pull`, from the registry), so a Job's first pod does not spend its 60 s start timeout (`JOB_START_TIMEOUT_SECONDS`) pulling and unpacking an image.
- **execution-controller names them** through its settings in `docker-compose.yml`: `DOCKERHUB_USERNAME=localhost:5001` (the chart's `global.teamImagePrefix`) for the team dbt images, and `localhost:5001/…` for `CONTINUO_DBT_IMAGE`, `S3_SIDECAR_IMAGE` and `VALIDATION_IMAGE`, by the keys `S3_SIDECAR_IMAGE_BY_DIGEST`, `CONTINUO_DBT_IMAGE_BY_DIGEST` and `VALIDATION_IMAGE_BY_DIGEST` of the developer's `.env` (and the compose worker its `WORKER_IMAGE` by `WORKER_IMAGE_BY_DIGEST`), which `scripts/setup.sh` and `provision-k8s-test-env.sh` write from the record (`registry_compose_env`): the worker runs only images named by digest, so before setup has run they are named by tag and the worker refuses `image_without_digest` every Job that runs one of them. The worker's manifest (whose `CONTINUO_DBT_IMAGE` and `CONTINUO_IMAGES` must name the same images, and whose `WORKER_IMAGE` names `localhost:5001/ghcr.io/carolsimone/continuo-worker:latest`) is applied through `registry_pin_refs` (`scripts/lib/registry.sh`), which writes every image the record names by tag as that image by digest, and the worker allows the images of `localhost:5001` (`WORKER_ALLOWED_IMAGES`). A recipe names no pull policy: the worker's Jobs pull an image only when the node lacks it; `registry_pull_on_cluster` pulls every recorded image onto the nodes again after each push, so they run the image the last setup pushed too. A python node's image is pulled only when the node lacks it too, which is why the fixture images carry a tag of their content.
- **The record.** Both scripts write `tests/e2e/.image-digests` (gitignored, mounted into `e2e-runner` with the rest of `tests/e2e`), one line per image after two comment lines: the source image, the image by tag and the image by digest, the digest as the registry reports it:

  ```
  service-1:3f9c2a7e1b0d localhost:5001/service-1:3f9c2a7e1b0d localhost:5001/service-1@sha256:6553f6…
  continuo-e2e-py-probe:latest localhost:5001/continuo-e2e-py-probe:23f3d7b67a45 localhost:5001/continuo-e2e-py-probe@sha256:9b41e0…
  ```

  The tests read it through `recordedJobImage` (`job_images.go`): the python tests post the fixture images by tag, and `TestE2E_Registry_AJobNamedByDigestStartsInKind` (`registry_test.go`) runs a Job that names service-1's image by digest and checks the pod ran that image. The digest comes from the registry, not from `docker image inspect`: after a containerd image store pushes a pulled multi-platform image, Docker records the index's digest, which the registry does not hold.
- **Look inside:** `curl -s localhost:5001/v2/_catalog` lists the repositories, and `curl -s localhost:5001/v2/service-1/tags/list` the tags of one. A Job stuck in `ErrImagePull` on `localhost:5001/…` means the registry is not running (`docker start continuo-registry`) or the node has no `hosts.toml` (run `provision-k8s-test-env.sh`, which writes it again).

## Test Structure

Tests in one shard run one after another on one stack, so each cleans up what it leaves. `cleanupTestData` (`cleanup.go`) deletes every attempt execution-controller holds and every task Job, a run's that no test owns included. A promotion whose seeds changed starts a promote-seed run that holds its seeds' write leases; its attempts, deleted under it, would stay in flight in run-controller for 30 minutes and keep every later run of those seeds waiting. So the cleanup first waits up to 5 minutes for every promote-seed run to end and fails, naming the runs, when one has not; the tests that promote a release wait for its promote-seed runs too (`waitForPromoteSeedRunsToEnd`). A task that times out waiting to succeed names the run and task that hold the lease it waits for (`leaseWaits`).

| File | Purpose |
|------|---------|
| `system_test.go` | `TestE2E_HappyPath_FullTopologyExecution` — 6-node `ftable_*` topology through every component |
| `manual_run_test.go` | `TestManualRun_SeedRunAndRerun` — start a manual run of the seed schedule via the ui's `POST /api/schedules/seed/manual-run` (`StartRun`), wait for completion, start it again |
| `failure_test.go` | `TestE2E_FailurePath_RerunRebasesBothFailureSubtrees` — two parallel failing subtrees, then a rerun rebases both |
| `rebase_test.go` | `TestRebaseFromFailedRun`, `TestRebaseAllInheritedFinalizes` |
| `rebase_upstream_fix_test.go` | `TestRebase_ReRunsAChangedUpstreamNode` — a release changes `ftable_c`, upstream of the failing `ftable_e`, and only `ftable_a`'s image tag: `PreviewRebase` names `ftable_c` (three nodes below it, its last successful duration) with and without the changed upstream nodes; a rebase previewed on the source's release is refused (`FailedPrecondition`, "the live release changed; preview again") and creates no run; a rebase without them re-executes `ftable_e`..`ftable_h`, and one with them also `ftable_c` and `ftable_d`, which succeed; `ftable_a` stays inherited |
| `single_node_run_test.go` | `TestSingleNodeRunLatest`, which also reads where the attempt's time went through the ui's API (`verifyAttemptStages` in `ui_http_test.go`: in the run's attempts and in the node's history the eight stages have ended and add up to the attempt's whole time, the attempt names the pod and the machine Kubernetes names, and the history names the node's type) and what the attempt's final report on `task.status.updated:v1` carries (`verifyNodeTelemetry` in `node_telemetry_helpers_test.go`: the moments its pod told, in the order they happen, its CPU time and memory peak, a split that adds up to the time its runtime ran, and each of its queries, the INSERT with the seed's rows among them, which run-controller returns too, with `ListAttemptQueries`; the ui's API returns the same CPU time, memory peak, number of queries and query list, with no field the contract does not name; the ui's API and `continuo run attempts` tell the memory limit the main container has in the Job Kubernetes holds; and the worker sent the attempt's spans to `stub-otlp`, `verifySpanExport` in `node_telemetry_export_helpers_test.go`: with the Secret's header, the attempt's names on every span, the stages in order, one span a query, and no attribute the span list does not name), `TestSingleNodeRunStale`, `TestSingleNodeRunTargetNotFound` — a target the live release does not hold is refused with `NotFound` and creates no run |
| `cancel_test.go` | `TestCancelMidwayAndStartAgain` — Phase 1: start a manual run of the happy-path topology and let level 0 (the seeds) succeed. Phase 2: cancel the run mid-way; the run moves to `cancelling`, execution-controller fences it (`cancelled_runs.run_id`), deletes its Jobs and reports each attempt `stopped` once its pods are gone, and the run ends `cancelled` (the test waits up to 3 minutes). The test asserts the run is `cancelled`, its in-flight tasks are `cancelled`, the fence row exists, no Job labelled `run-id=<run>` is live (a Job is live while it has no deletion timestamp and is not Complete or Failed) and no pod of the run is unfinished (phase other than `Succeeded` or `Failed`), and run-controller no longer lists the run as active. Phase 3: start a manual run again only after the run is `cancelled`, with no cleanup; the new run gets a new `run_id`. Phase 4: the new run completes `succeeded` |
| `empty_schedule_test.go` | `TestEmptySchedule_ManualStartIsRefused` — `StartRun` of a schedule with no node in the live release, whatever its operation, creates no run: with no cron either it is `NotFound`; once the test inserts a paused `schedules` row of the name by SQL (`UpsertSchedule` refuses the first cron of a name with no model), it is refused with `FailedPrecondition` (an empty selection). `TestEmptySchedule_ACronFireRecordsAFailedRun` — a real fire of run-controller's cron loop: the test inserts a `schedules` row by SQL whose `next_fire_at` is five seconds ahead on the database's clock and whose cron fires once a year (noon on yesterday's date, `Europe/Paris`), so only that slot can fire. Within 90 s (the loop's 60 s tick, should the INSERT's notification be lost, with headroom) `ListRuns` lists one run of the name, of kind `cron`, `failed` with `failure_reason` `empty_selection` and `scheduled_for` the slot, and the row's `next_fire_at` has moved to the cron's next slot with its `version` unchanged. Both tests delete their row and runs at the end |
| `retry_test.go` | `TestE2E_Retry_AFailOnceModelSucceedsOnItsSecondAttempt` — `ftable_retry` (schedule `e2e-retry`) fails its first attempt and succeeds its second: its model reads the `TASK_ATTEMPT` env var and fails the build on attempt 0. The test asserts the attempt rows are exactly `0:failed:task:exit_code` and `1:succeeded`, the task and the run succeed, attempt 1's Job is named after attempt 0's with `-r1`, and the task's Kubernetes Jobs carry the `attempt` labels 0 and 1 |
| `registry_test.go` | `TestE2E_Registry_AJobNamedByDigestStartsInKind` — reads service-1's image from `.image-digests`, applies a Job that names it `localhost:5001/service-1@sha256:…` with pull policy `Always` and command `dbt --version`, and keeps the worker's rules as the worker's admission policy in `default` checks them (`ruleKeepingJob` in `worker_admission_policy_test.go`), waits for the Job to complete, and checks that the pod's `imageID` ends in that digest: kind pulls Job images from the local registry by digest |
| `start_failure_test.go` | `TestE2E_StartFailure_AMissingImageIsRetriedWithoutOverlap` — a single-node run of a node whose image tag does not exist, named by a well-formed digest no image in the registry has, so the worker's rules accept it and the pull fails: every attempt (`max_retries` + 1) fails `start:image_pull`, the task and the run fail, and no pod of an earlier attempt is still pending or running once a later attempt's Job or pod is seen. `TestE2E_StartFailure_AJobThatGetsNoMachineTimesOutWithoutARetry` — the test cordons every machine of the kind cluster, so none takes a new pod: the attempt's pod waits, and the attempt fails `timeout:machine_timeout` about one machine timeout (`JOB_MACHINE_TIMEOUT_SECONDS`, read from the execution-controller container's environment) after its Job was created, with a message that names Kubernetes' reason (`no machine for 1 minute: 0/1 nodes are available: …`), and the task is not retried. The machines are cordoned only for the test: each one the test cordons carries the label `continuo-e2e/cordoned`, `t.Cleanup` uncordons those, and `deploy-worker.sh` (which `provision-k8s-test-env.sh` runs) and `cleanup-worker.sh` uncordon them too (`machines.sh`), so a test binary killed meanwhile cannot leave the reused kind cluster unable to start pods, and a machine you cordoned yourself stays cordoned. `TestE2E_StartFailure_APodThatNeverStartsTimesOutWithoutARetry` — the test deletes the Secret of service-1's warehouse login, which each of the project's pods mounts: the attempt's pod gets a machine, starts no container, and the attempt fails `timeout:start_timeout` about one start timeout (`JOB_START_TIMEOUT_SECONDS`, read the same way) after its pod got the machine, and the task is not retried. `t.Cleanup` creates the Secret again, and `deploy-worker.sh` does so too. Neither test may run in parallel with another |
| `machines_test.go` | `TestE2E_Machines_ACordonOfSomebodyElseStays` — the suite undoes only its own cordon: a machine cordoned before the tests (a Node object with no kubelet) stays cordoned when a test uncordons the machines and when `machines.sh` does. It runs no task and may not run in parallel with another test. A killed run leaves the Node `e2e-cordoned-by-hand`, which the next run of the test deletes |
| `node_timeout_test.go` | `TestE2E_NodeTimeout_ATaskPastItsDeadlineFailsWithoutARetry` — `ftable_deadline` (schedule `e2e-deadline`) declares `timeout_minutes: 1` and sleeps for ten minutes; the announced topology gives it 60 s. The test cordons every machine before the run and uncordons them 20 seconds after the attempt's Job was created, so its pod waits for a machine first. It asserts that the pod carries `activeDeadlineSeconds` = the start timeout + 60 and its Job the machine timeout on top, that the attempt fails `timeout:deadline_exceeded` about at the pod's deadline, counted from the moment the pod got its machine, that Kubernetes itself ended the pod (`status.reason` is `DeadlineExceeded`), that the attempt has a message that says it was stopped at its deadline and names its timeout, and is the only attempt, `ftable_deadline_down` is skipped and never deployed, and the run fails. While the attempt ran, its reports on `task.status.updated:v1` told when its main container and the node's code started, and its final report carries the CPU time and the memory peak its pod told before the deadline, and when its main container started and ended, how long it ran and its exit code. The release check timeout-only test in this file is described under [Release check tests](#release-check-tests) |
| `schema_check_test.go` | `TestE2E_SchemaCheck_EndsEveryReleaseAsWrittenByHand` — sends one release after another of a dbt project and a Python project through continuo, as a team's CI does, and checks how each ends against a result written by hand; after each release that goes live the whole schedule runs green. It runs on Postgres, Trino and DuckDB. The cases are in its [README](fixtures/schema-check/README.md) |
| `fix_contract_test.go` | `TestE2E_FixContract_EveryCaseEndsAsWrittenByHand` — releases two dbt projects and a Python project in which an upstream column changes, runs them with rows, and checks that every table production has built new has the types and sizes written by hand in `fixtures/fix-contract/types.yaml`. It runs on Postgres, Trino and DuckDB. Each case of `cases.yaml` is the expected result of a step of "Fix contract" that is not built: it is skipped and names its issue. The cases are in its [README](fixtures/fix-contract/README.md) |
| `backfill_test.go` | `TestE2E_Backfill_EveryCaseEndsWithTheRowsWrittenByHand` — releases two dbt projects on two schedules and a Python project, runs both schedules twice while the source changes, and checks that every table has exactly the rows written by hand in `fixtures/backfill/rows/start`. Then it runs the cases of `cases.yaml` that need no backfill. Each other case is the expected result of a step of the backfill that is not built: it is skipped and names its issue. It runs on Postgres, Trino and DuckDB. The cases are in its [README](fixtures/backfill/README.md). `TestBackfillExample_ItsPartsFitEachOther` needs no stack: it fails when a case names something that does not exist, or when a release, a folder of rows or a load belongs to no case |
| `rows_test.go` | `TestRowDifferences_…` — the comparison of a table's rows with the expected ones (`rows.go`), which the backfill test uses: it names each missing, double, wrong and unexpected row. It needs no stack |
| `release_check_candidate_build_test.go` | The release check test that pins which tables a check builds, described under [Release check tests](#release-check-tests) |
| `node_lease_test.go` | `TestE2E_NodeLease_ASingleNodeRunWaitsForTheScheduledWriter` — starts a run of `e2e-schedule` (`StartRun`; the run's kind is `manual`) and, once the schedule run's `table_a` is `running` (it has held the node's write lease since its dispatch), a single-node run of `table_a`. Read right after the start, `ListTasks` and `GetRunGraph` show the single-node task `pending` with `wait_reason` `node_lease`, `waiting_on_run_id` the schedule run, and a `waiting_since`. Once the schedule run's `table_a` succeeds, the lease waker dispatches the single-node task, whose wait fields are then empty, and the single-node run succeeds. The test asserts the two Jobs did not overlap: the single-node run's pod started (`status.startTime`) no earlier than the schedule run's pod finished (its latest container `finishedAt`; both are truncated to the second, so an equal second is not an overlap). It then waits for the schedule run to succeed and asserts `node_leases` holds no lease of `table_a`. The single-node run is created while the schedule run's `table_a` container runs, which takes several seconds against a few milliseconds for the start and the two reads; a failure whose message says the schedule run's `table_a` had already ended missed that window, not the lease |
| `run_service_test.go` | `TestE2E_RunService_ARetriedStartRunReturnsTheSameRun` — `StartRun` of `e2e-schedule` twice with one `request_id` returns the same `run_id`, leaves one run of the schedule and one `command_requests` row; the same `request_id` with `operation` `build` is `ALREADY_EXISTS`; a fresh `request_id` while the run is active is `FAILED_PRECONDITION` and stores no record |
| `schedules_test.go` | `TestE2E_Schedules_UpsertPreviewAndDeleteOnAPausedSchedule` — the schedule RPCs on `e2e-schedule`, whose cron the test creates paused so nothing fires: `UpsertSchedule("0 3 * * *", Europe/Paris, paused)` saves version 1 as the caller's identity with no next fire; `ListSchedules` lists it paused with no next fire and the live release's models of it, and its `schedules` row has no `next_fire_at`; `PreviewSchedule` returns three fires, each 03:00 in Paris on consecutive days; `DeleteSchedule` removes the row, and the schedule is still listed, with no cron, since the live release has its models; no run of `e2e-schedule` is created. `t.Cleanup` deletes the row whatever the outcome |
| `schedule_topologies_test.go` | `TestE2E_ScheduleTopologies` |
| `topology_versioning_test.go` | `TestTopologyVersioning_MidRunIsolation` — lazy generation switch (in-flight runs immutable) |
| `catalog_history_test.go` | `TestDroppedNodeKeepsItsHistory` — a release of service-1 promotes with no changed node (production holds the baseline's own hashes), so it needs no validation, and its promotion carries the release's code bundle: catalog makes `e2e_schema.rel_probe` active and records its code version (the test waits until the node's `code_version_promotion_seq` reaches the promotion's seq, which works warm and cold). As a control, `GetNode` finds the node live and `GetNodeVersions` marks exactly one version current. The test then announces the e2e topology without `rel_probe`: `GetNode` with `include_inactive` reports it `inactive`, `GetNode` without it is `NOT_FOUND`, `GetNodeVersions` returns exactly the versions it returned before the drop, none current, and with `current_only` an empty list. A deferred restore announces the default e2e topology again (`seedTopology`) and waits for the promote-seed runs the first release planned, so the next test finds the topology live with `rel_probe` active; the live release stays on the test's first release, which every test that reads it seeds first |
| `unknown_external_node_test.go` | `TestE2E_UnknownExternalNode_ShowsInTheGraphAndNeverRuns` — service-1's `external_probe_reader` model (schedule `external-probe`) reads `e2e_raw.external_probe`, a table no model builds, which `setup.sh` creates in the warehouse. A bootstrap release of service-1 promotes, and the test asserts the table is an `unknown-external` node everywhere: in run-controller's copy of the release (`topology_nodes` with no project and no schedule, and the edge into the reader), in catalog's graph (an active `:Node` of type `unknown-external` that the reader `:DEPENDS_ON`) and in the ui's schedule graph (`GET /api/schedules/external-probe/graph` lists node `.e2e_raw.external_probe`, typed `unknown-external`, and the edge from it to `service-1.e2e_schema.external_probe_reader`). `StartRun(external-probe)` then plans exactly the reader, which succeeds, and no Job is created for the table; a `StartSingleNodeRun` of the table is `INVALID_ARGUMENT`, with no project and with the reader's project (whose refusal names `unknown-external`), and stores no command record; no run of the tenant holds a task for the table. A deferred restore announces the default e2e topology again and waits for the promote-seed runs the release planned |
| `dormant_node_test.go` | `TestE2E_DormantNode_IsListedRunsByHandAndNeverRunsOnASchedule` — service-1's `dormant_probe` model carries the project's owner and no schedule tag. A bootstrap release of service-1 promotes: run-controller's copy of the release holds the model as a `dbt-model` with an empty `schedule_name`, dormant by `model.IsDormant`, and catalog's graph as an active `:Node` with an empty `schedule_name`. Before any run of it, `ListNodes` with `dormant_only` lists it dormant with no task, no last status and no last run, leaves out `rel_probe`, a model of a schedule that `ListNodes` lists as not dormant, and lists only dormant nodes; `GET /api/nodes?dormant=1` lists it the same way; `ListNodes` lists no node of `e2e_raw.external_probe`, the release's `unknown-external` node; `ListScheduleTopologies` counts the release's dormant nodes as `model.IsDormant` counts them and has no tile with an empty name. `StartRun` with no schedule name is `INVALID_ARGUMENT` and stores no command record, and `ListSchedules` lists no empty name. `StartRun` of every schedule of the release creates a run with no task for the node: each run is cancelled as soon as it is created, since its tasks are written with it, and ends `cancelled`. Before the first of these `StartRun` calls the test waits up to 5 minutes for the promote-seed runs of every release to end, requires that no promote-seed run of any release is still active, and applies the ResourceQuota `e2e-no-pods` (`pods: "0"`) to the Jobs' `default` namespace, so none of these runs gets a pod or builds a model; the test removes the quota once they have ended, and `t.Cleanup` removes it however the test ends. No run of the tenant then holds a task for the node. A `StartSingleNodeRun` of it creates a `single_node_run` of exactly its task, which succeeds, and `ListNodes` then lists it, still dormant, with one task, last status `succeeded` and a last run. A single-node run of the node that an earlier attempt left is removed first; the schedules' runs and the single-node run are deleted at the end, and a deferred restore announces the default e2e topology again and waits for the promote-seed runs the release planned |
| `rebaseline_test.go` | `TestE2E_RebaselineRelease_AdoptsSeedsAndValidatesNothing` — with production on the baseline, a release of service-1 posted with `"bootstrap": true, "rebaseline": true` promotes and no validation Job is created for it. run-controller plans no promote-seed run for it and records each service-1 seed in `node_materializations` with `source` `adopted`, the release's id, and the `content_hash` and non-empty `seed_columns_hash` the release stores for it; every `:NodeVersion` catalog records for the release is `healed` (catalog writes a version once per unique id and hash, so a stack where an earlier release wrote these hashes has none to check, and the count is logged); `GET /api/v1/releases/<id>` answers `"rebaseline": true`. A deferred restore announces the default e2e topology again. `TestE2E_RebaselineWithoutBootstrap_Is400` — `"rebaseline": true` without `"bootstrap": true` is a 400 `bad_request` that names the rule, and release-controller records no release |
| `alias_version_test.go` | `TestE2E_AliasedAndVersionedModels_ValidateWithTheirDependants` — service-1's models of schedule `e2e-alias-version`: `alias_src` (alias `alias_src_tbl`), `alias_dep` (reads it through `ref()`), version 2 of the versioned model `ver_src` (unique id `e2e_schema.ver_src.v2`, built as `ver_src_v2`) and `ver_dep` (reads that version through `ref()`). With production holding every baseline node but those four, a release of service-1 validates exactly the four: its `validation.requested:v1` carries `relation_name` `alias_src_tbl` and `ver_src_v2` on the two upstream models, none on the dependants, and names each upstream among its dependant's `upstream_node_ids`. The release promotes, which needs each dependant to read its upstream's copy in the candidate schema, since no run builds the four in production |
| `catalog_backup_test.go` | `TestCatalogBackupTakeWritesAnObjectAndMetric` — runs the `catalog-backup take --tenant default` of catalog's image in the catalog container (`docker exec`; run again, up to three times, when it exits 3 because the scheduled backup holds the lease). stdout is exactly one JSON object (`object_key`, `bytes`, `nodes`, `relationships`, `duration_seconds`); the key is new under `tenants/default/backups/catalog/`, ends in `.jsonl.gz` and its MinIO object's size equals `bytes`; the object gunzips to a header of `format_version` 2 and tenant `default` whose node and relationship totals equal the printed counts and the number of record lines. `catalog-backup list --tenant default` lists the key, newest first. catalog's `/metrics` reports `continuo_catalog_backup_last_success_timestamp_seconds` at or after the second the test started (polled for up to 90 s, past the gauge's 60 s cache). `t.Cleanup` deletes the object it wrote |
| `release_promote_test.go` | dbt release check tests — see [Release check tests](#release-check-tests) |
| `release_promote_python_test.go` | `TestE2E_ReleasePromote_PythonContractSkipsCompileAndPromotes`, `TestE2E_PythonNodeRun_MaterializesAndReportsFailures` — a Python release skips the compile leg, validates via `build_from_columns`, promotes; then each node runs in its own image, in a Job the worker creates (`assertJobRanOnTheWorker`, `job_images.go`, checks the Job carries the worker's label) whose container runs `continuo-runtime run`, and the Job of `py_probe` has the memory and the CPU its contract asks for, and the ui's API tells where the time of the first one's attempt went (`verifyAttemptStages`), and its final report carries its node telemetry (`verifyNodeTelemetry`), with the table the INSERT wrote, and run-controller and the ui's API return the same query list, and the worker sent its spans to `stub-otlp`. The test builds the release's `odcs-bundle.json` from the `.odcs.yaml` files of `fixtures/py-probe/contracts` and uploads it before the release posts. It computes each node's `source_hash` as `continuo-runtime pack` does, so the fixture image's harness reproduces the release's `content_hash`. The bundle's package list is the one the fixture image's `continuo-runtime packages` prints. The contracts' mixed topology includes a `python-csv` node (`py_csv`, no script) whose source csv is seeded into MinIO S3 before the release posts: the validation runner range-fetches its header and checks it against the contract's columns, and the run path fetches the full object, with the two storage keys the worker's Job reads from the Job storage Secret by key, and lands its rows in the warehouse. A `python-api` node (`py_api`) names Secret `continuo-api-probe`: the run test creates that Secret in the Jobs' `default` namespace and checks the script received its key as an env var and that the pod token the script logs is `[MASKED]` in its log in the customer's bucket, then deletes the Secret and checks the run fails instead of hanging. The last two subtests put `PROBE_HOLD_MIB` in that Secret, so `py_api` takes 640 MiB where its Job may use 512Mi (`WORKER_PROJECT_JOB_SIZES`). The first runs it beside `py_probe`: its first attempt ends `oom_killed` with the sentence that names its Job, the limit and the setting, its second one has 1Gi and succeeds, `continuo run attempts` prints both limits and the memory note, and the `py_probe` run succeeds. The second lowers the maximum Job size to 512Mi (`worker.maxJobSize`): the one attempt ends `oom_killed_at_maximum`, and the note names the maximum and the setting that raises it |
| `contracts_test.go` | `TestE2E_PythonRelease_IsPromotedAndPublished`, `TestE2E_PythonRelease_AnInvalidContractIsRejected` — the `py-probe` project is released as kind `python` and promoted. Once catalog's live folder index names the release, `continuo node data-contract e2e_schema.py_probe` prints version 1 with the contract's `team.name`, the object `tenants/default/contracts/live/e2e_schema.py_probe.odcs.yaml` exists in MinIO with `version: "1"`, and `_index.json` lists it with that version and `contract_hash`. On a stack where an earlier run promoted the node, the expected version is the one after the highest catalog holds, or that one when the contract is unchanged. A second release that changes only `team.name` validates nothing (no `validation.requested:v1`, no `validation_node_ids`) and makes version 2, with the same `content_hash`. A bundle whose contract has the type `NUMERIC(12)` is rejected with `reject_reason` `invalid_contract`, the failed node named in `failing_nodes`, in `per_node_results` with its contract file and in the public `reject_detail`, and `continuo_contracts` `0.6.0` (the version topology-controller pins) on the public release status. `TestE2E_DbtContracts_AnInvalidContractIsRejected` pins service-2's production manifest at a copy of its baseline in which the model `e2e_schema.unfixable_infra` (a leaf that reads no table and no model reads) has `config.meta.criticality` `high`, the way `remediation_parse_test.go` pins a doctored manifest, and releases service-1: the release is rejected `invalid_contract` with that model as the only failing node, named in `reject_detail`, and its `parse` row in `per_node_results` is `failed`, carries the model's `original_file_path` and a detail that names `criticality`. `TestE2E_DbtContracts_ASeedWithAnUndeclaredHeaderColumnIsRejected` pins service-1's production manifest at a copy of its baseline in which the seed `e2e_schema.seed_table_2` no longer declares its `id` column (the compile extras beside it still record `id` in the CSV header), and releases service-2: the release is rejected `invalid_contract` with that seed as the only failing node, named in `reject_detail`, and its `parse` row in `per_node_results` is `failed`, carries the seed's `original_file_path` and a detail with `id is in the CSV header but not declared` |
| `ontology_test.go` | `TestE2E_Ontology` — the install's ontology switch and the ontology project, with the four contracts of `fixtures/py-probe` bound to the things of `fixtures/ontology/ontology.yaml`. With the switch off (the compose default), a release of kind `ontology` for `ontology-e2e` is refused with 400. The test then restarts topology-controller, release-controller and catalog with `ONTOLOGY_ENABLED=true` (catalog: `ONTOLOGY_BASE_URL=https://ontology.example/things`). The py-probe project is released and promoted, and its contract bundle says the switch is on and no ontology is released, as a warning. The ontology project then releases `ontology.yaml`: it promotes with nothing validated, its bundle names the project, release and SHA-256 of the file and the project it declares, each py-probe contract has a new version whose `ontology_version` is `<release_id>@sha256:<hex>`, and `continuo node data-contract e2e_schema.py_probe` and the live folder's file carry `domain: e2e` and `https://ontology.example/things/ProbeRow`. A release of `ontology_breaking.yaml` (the same file with `ProbeRow` renamed) is rejected `invalid_contract` with `e2e_schema.py_probe` as the only failing node, no remediation trigger, no new contract version, an unchanged live file and the first ontology still in its production pointer. A release of `service-1` (dbt) as kind `ontology` answers 409. The test turns the switch off again and deletes the production pointers of `ontology-e2e` and `svc-py-e2e` when it ends. If it is interrupted before that cleanup runs, restore the stack with `docker compose up -d --force-recreate topology-controller release-controller catalog` |
| `python_timeout_test.go` | `TestE2E_PythonNodeTimeout_ReachesRunControllerThroughTheRuntimeCLI` — one of the two python contracts of `fixtures/py-timeout` declares `timeoutMinutes: 90`. The test streams the fixture into the fixture image and runs the image's own `continuo-runtime pack` (`docker run`, no bind mount). Its `--image-packages` is the list the image's `continuo-runtime packages` prints. So the runtime release the chart defaults to writes the bundle, not the test. The bundle is uploaded and a Python release posted; once it promotes, run-controller's live release carries `timeout_seconds = 5400` on that node and NULL on every other node. The image must be built on a runtime that reads `.odcs.yaml` files (0.13.0 or later); `scripts/setup.sh` rebuilds it |
| `worker_proxy_test.go` | `TestE2E_Worker_ConnectsThroughATunnellingProxy` — the worker connects through `worker-proxy`'s tunnelling port: the `from_address` execution-controller records for its connection is an address of the proxy's container, and its `/status` (read through the API server's pod proxy) shows the connection `open` and the proxy `<bridge gateway>:3128` (the docker bridge's gateway, which `docker network inspect bridge` reports). `TestE2E_Worker_AnInspectingProxyIsNamed` — with `HTTPS_PROXY` moved to the inspecting port the connection never opens (the worker's lease stays unheld at the same epoch), and the worker's `/status` and an `ERROR` log line say `a proxy inspects traffic to execution-controller:50057; add it to the inspection exclusion list (proxy <bridge gateway>:3129; the certificate received is issued by "CN=continuo e2e inspecting proxy")`, and its metrics count the connection as `inspected`. Moved back, the worker connects again with no problem |
| `worker_reconnect_test.go` | The worker's break-on-purpose tests, which run service-1's `ftable_deadline` (schedule `e2e-deadline`: a dbt model of the worker that sleeps past its pod's deadline of the start timeout plus a minute, so its Job runs until Kubernetes stops the pod). `TestE2E_Worker_ADroppedConnectionLosesNoExitRecord` — the forward proxy's container `worker-proxy` is stopped (`docker stop`) while the Job runs, so the lease is released and the worker cannot connect; the Job ends at its deadline (Kubernetes stops it, or the worker deletes it 30 seconds later) while execution-controller still holds the attempt as running with no exit record; the proxy starts again, the worker connects at a higher epoch and the attempt fails `timeout:deadline_exceeded` with its exit record stored. `TestE2E_Worker_ARestartedWorkerPodAdoptsItsJobs` — the worker pod is deleted while the Job runs; the new pod connects at a higher epoch, the attempt keeps its one Job (no second is created) and fails `timeout:deadline_exceeded` from the new pod's exit record, not `job_missing`. `TestE2E_Worker_TheLeaseMovesWhenItsInstanceStops` — the test starts `execution-controller-2` (`docker start`) and waits for its `/ready`, so execution-controller runs two instances, and a Job of the worker runs; the container of the instance that holds the worker's lease is stopped (`docker stop`), the worker's lease moves to the other instance at a higher epoch (the proxy's lookup of `execution-controller` now reaches it alone), and the attempt fails `timeout:deadline_exceeded` from the exit record the worker sent there, not `job_missing`; when it ends, `execution-controller-2` is stopped, `execution-controller` runs again and holds the worker's lease. `TestE2E_Worker_AJobDeletedWhileTheWorkerPodIsDownFailsJobMissing` — the worker is scaled to zero, the running attempt's Job is deleted, and the worker returns: at its snapshot's end attempt 0 fails `infra:job_missing`, its Stop is written (and numbered, so sent), run-controller retries, attempt 1 gets a Job while attempt 0 has none, and attempt 1 fails `timeout:deadline_exceeded`. `TestE2E_Worker_AnUnansweredRunFailsWorkerOfflineAndItsRetryWaitsForTheStop`: the proxy holds the worker's bytes (its control port, reached with `docker exec worker-proxy wget`), the worker creates attempt 0's Job but its acceptance is lost when the worker is scaled to zero and the proxy released; 30 seconds after the Run's start-by time, not before, attempt 0 fails `infra:worker_offline` with a Stop of it written (unnumbered, since the worker is offline); the worker returns, gets the Stop before attempt 1's Run, and attempt 1's Job appears only once no pod of attempt 0 runs. Each test restores what it scaled, stopped or held in `t.Cleanup`, and none may run in parallel with another |
| `upgrade_adoption_test.go` | `TestE2E_Upgrade_AJobAnEarlierExecutionControllerCreatedIsAdoptedAndSettles` — what an upgrade from a version whose execution-controller created Jobs itself leaves behind, made from a running attempt of `ftable_deadline`: with the worker scaled to zero, the test takes the worker's label `continuo.dev/worker` and every `continuo-worker/` note off the Job and its pod, sets the attempt's `deployments.worker_id` and `start_by` to NULL and deletes its `worker_intents` rows, keeping its `deployed_at` and status (`running`). The worker returns; within a pass of execution-controller's claimer (every 30 seconds) the row names the worker again and a Claim of it is sent, the worker adopts the Job (it carries the worker's label again and the note `continuo-worker/adopted`), and the attempt fails `timeout:deadline_exceeded` from the worker's exit record (ending `deadline_exceeded`), not `infra:job_missing` or `infra:attempt_lost`, and is not retried. It restores the worker it scaled in `t.Cleanup`, and may not run in parallel with another test |
| `tenants_test.go` | `TestE2E_Tenants_EachTenantsWorkRunsOnItsOwnWorker` — the second tenant's worker (`globex`, in the namespace `globex`) holds a lease beside the tenant `default`'s worker, both named `worker`; the test publishes a `globex` release on `release.promoted:v1` under `globex`, its topology at `tenants/globex/topologies/<release>/` with service-1's `ftable_rows_ok` as the one node of the schedule `e2e-tenants` (release-controller publishes for the tenant `default` only, so the test publishes as it would), waits for run-controller's live release of `globex`, stores that schedule for `globex` in run-controller's database, due at once, and starts a single-node run of the tenant `default`'s `table_a` at the same time; each run succeeds, each attempt's row and every intent written for it are its own tenant's, handed to its own tenant's worker, and its Job lies in its tenant's namespace and none in the other's. `globex`'s worker sent its attempt's spans to `stub-otlp` (`verifySpanExport`), so the chart `continuo-worker` turns node telemetry export on. That a worker cannot report, stop or claim another tenant's attempt is proven at execution-controller's worker port (`adapters/workergrpc/tenants_test.go`). It deletes the schedule when it ends |
| `worker_jobs_test.go` | The worker's Jobs on the real stack. `TestE2E_Worker_AJobNameAnotherAttemptHoldsFailsTheAttemptWithoutARetry` — the worker is scaled to zero, a run of `e2e-deadline` starts and its Run waits unsent, the test moves the attempt's start-by time ten minutes on and creates a suspended Job of the name the Run names, with other `task-id` and `attempt` labels and no worker label, as a Job of execution-controller's own path has, that keeps the worker's rules, as the admission policy requires (`ruleKeepingJob`); the worker returns, finds the name taken, creates no Job and seals the exit record `name_taken`: the attempt fails `invalid:job_name_collision` with no retry, execution-controller stores the record, and the other Job keeps its uid and labels and gets no `continuo-worker/` note. `TestE2E_Worker_ARefusalNeverStoredIsSentAgainAndRefusedAgain` — with the worker offline, the test writes the run's unsent Run as recipe version 999, parks it under another worker id and moves the attempt's start-by time ten minutes on; once the returned worker's snapshot is handled (its clock offset is stored, which it reports right after the snapshot), the proxy holds the worker's bytes and the Run is given back and sent: the worker refuses it `recipe_unsupported` (its log names the intent's number), the exit record waits in the proxy, nothing is stored and `worker_connections.done_up_to` stays below the Run; the worker pod is deleted and the proxy released, the new pod gets the Run again and refuses it with the same answer (a worker that keeps running answers from memory, listing the record in its snapshot, so only a new process refuses again), and the record and the "done up to" it carries are only ever read together: the attempt fails `invalid:recipe_refused` once, with `done_up_to` at or above the Run's number. `TestE2E_Worker_AJobIsKeptForTheDebuggingWindowOnceItsRecordIsStored` — a single-node run of service-1's `seed_table_1` succeeds; its Job carries `continuo-worker/exit` (the sealed record, whose digest equals `deployments.exit_digest`) and `continuo-worker/exit-stored-at`, with a `ttlSecondsAfterFinished` of the worker's `JOB_TTL_SECONDS` plus a week; the test moves `exit-stored-at` back to two minutes short of `JOB_TTL_SECONDS` and the Job outlives a whole cleanup interval (the worker cleans up once a minute), then moves it back past `JOB_TTL_SECONDS`, and the worker's next cleanup deletes the Job within 80 seconds. Each test restores what it scaled, held or created in `t.Cleanup`, and none may run in parallel with another |
| `live_output_test.go` | `TestE2E_LiveOutput_ARunningNodesOutputReachesTheViewer` — a run of `e2e-deadline` starts and its attempt runs on the worker; the test opens the ui's live output socket (`/ws/attempt-output`, a gorilla WebSocket with the ui's own origin, no cookie under `AUTH_MODE=dev`) for the attempt and reads, while execution-controller still holds the attempt `running`, the worker's acceptance, the worker's connection up, the start of `dbt-job` and the line dbt prints as `ftable_deadline` starts (`START sql table model`), and beside them the attempt's live numbers (frames `numbers` and `queries`): it is in its warehouse time, the time of the model's one long query grows from frame to frame, the memory, the CPU time and the split of its runtime are there, and the queries that ended before it are listed, as many as the numbers count, by their kind and never with their text. The read of the run page (`GET /api/runs/:id/live-numbers`) names that attempt alone and gives the numbers of the `numbers` frame of the same moment and the queries of the last `queries` frame. It opens the socket again with the cursor of the last entry it read and ends the model's sleep (`endDeadlineQuery`): the new socket repeats no entry it held, and says that `dbt-job` ended with a failing exit code and that the attempt ended `failed` |
| `mask_test.go` | `TestE2E_Masking_APasswordAJobPrintsIsMaskedInEveryCopyOfItsOutput` — a run of `e2e-mask` runs service-1's `ftable_print_secret`, a model that logs the warehouse password its container receives (`local-continuo_wh_service_1`) and the marker `e2e-mask-marker-4711`, which the e2e worker's `WORKER_MASK_PATTERNS` matches, then fails when it produces a row. The test reads the ui's live output socket from before execution-controller knows the attempt until the attempt ends (like the page, the tests of live output open the socket again every two seconds, for at most two minutes, while its first frame says `not_found`), then attempt 0's stored log (its `log_s3_key` in MinIO, which it checks is stored sealed, with no plaintext showing, and opens with the stack's install key) and its failure message: the live output and the log each show `password=[MASKED]` and `marker=[MASKED]`, and none of the three holds the password or the marker. Attempt 0 fails `task:exit_code`, as any dbt error does, so `mask` passed dbt's exit code through |
| `tenant_files_sealed_test.go` | `TestE2E_TenantFiles_TheBaselineIsStoredSealedInTheDefaultTenantsFolder` — reads the raw objects of the baseline the loader wrote in MinIO: service-1's manifest and one node's compiled SQL sit in the folder of the default tenant's projects (`tenants/default/projects/service-1/<baseline release>/`), stored sealed with none of their plaintext showing, and open with the stack's install key, the manifest as dbt's |
| `customer_bucket_logs_test.go` | `TestE2E_Logs_TheCustomersBucketHoldsEveryLogAndContinuoTheFailedOnesCut` — a run of `e2e-rows` runs service-1's `ftable_print_rows`, a model that logs 10,000 table rows and then fails when it produces a row, and `ftable_rows_ok`, which logs a marker and succeeds. The e2e worker writes every full log into MinIO's bucket `continuo-worker-logs` (its `WORKER_LOG_BUCKET`). For the failed attempt 0, the test reads the log the bucket holds at the address its exit record names (`customer_log` in execution-controller's facts), which holds all 10,000 rows, continuo's copy at its `log_s3_key`, which holds the first 5 rows, the line `… 9,995 more rows like these were cut` and the error, and its failure message, which holds the same cut and the error line. The succeeded attempt has no `log_s3_key`, and `GET /api/attempts/<task>/0/log` on the ui answers its log, which execution-controller asks the worker for and the worker reads from the bucket. With the worker scaled to zero, the same route answers 409, saying the worker is offline and naming where the log lies in the bucket; the worker is scaled back to one and reconnects |
| `worker_rules_test.go` | The worker's recipe rules at the connection. `TestE2E_Worker_EachBrokenRuleIsRefusedAtTheConnection` — for each rule a recipe of continuo's can break by its content (`image_without_digest`, `image_not_allowed`, `deadline_over_cap`, `mask_missing`; `job_size_test.go` covers `job_size_over_maximum`): the worker is scaled to zero, a run of `e2e-deadline` starts and its Run waits unsent, the test writes the Run's recipe to break the rule (its main container's image by tag, its image from `registry.e2e.invalid`, which the worker's `WORKER_ALLOWED_IMAGES` of `localhost:5001` does not allow, a machine timeout of 86400 and a deadline of 612001 seconds, together one over the worker's maximum, or its main container's command without the `/continuo-bin/mask --` it starts with) and moves its start-by time ten minutes on; the worker returns, creates no Job and refuses the Run with the rule, writing `recipe_refused` with the rule and the intent's number in its local record (its own log); the attempt fails `invalid:recipe_refused` once, not retried, its message the worker's sentence naming the rule, the stored exit record's ending is `refused`, and `worker_refusals` counts the rule once more. Each rule takes the worker offline and back once, and restores its replicas in `t.Cleanup` |
| `worker_admission_policy_test.go` | The worker's admission policy, which `deploy-worker.sh` applies in `default` and the chart `continuo-worker` installs in the second tenant's namespace. `TestE2E_Worker_AJobByHandThatMountsAKubernetesTokenIsRefused` — as the kind cluster's admin, in `default` and in the second tenant's namespace, a Job made by hand that keeps every rule of the worker (the Job ServiceAccount, the Restricted settings, a deadline, service-1's image by digest, no Secret) but mounts a Kubernetes token is refused by Kubernetes, naming the policy of that namespace (`continuo-worker-jobs.<namespace>`) and the rule, and the same Job without the token is admitted; both are server-side dry runs. Every other e2e test creates its Jobs under the policy, so a Job the worker builds that breaks it fails that test |
| `worker_policy_test.go` | The customer's policy file on the real stack, with the same worker pod throughout (its name and restart count unchanged). `TestE2E_Worker_ThePolicyFileDecidesWhatARoleRuns` — a policy file that gives the `warehouse` role only to continuo's own images makes a single-node run of service-1's `seed_table_1` fail `invalid:recipe_refused` once, its message naming `policy_refused`, the role, the image and the command (`customname-dbt seed`); e2e's own file (`k8s/worker-policy.yaml`) restored, the next run succeeds; with the ConfigMap deleted, the worker reports itself not ready with the failed check `policy_file` (`worker_connections`), Kubernetes counts its pod not Ready, and every attempt of a run fails `infra:worker_not_ready`, naming the policy file; with the file back, the worker is ready and the next run succeeds. The test restores e2e's file when it ends. |
| `worker_pause_test.go` | `TestE2E_Worker_APauseLetsRunningJobsFinishAndRefusesNewRuns` — the customer's pause switch on the real stack, with the same worker pod throughout (its name and restart count unchanged). While a Job of `ftable_deadline` (schedule `e2e-deadline`) runs, the test sets the key `paused` of the ConfigMap `continuo-worker-settings` to `"true"`: the worker reports itself not ready with the failed check `pause` (`worker_connections`), while Kubernetes still counts its pod Ready; a single-node run of service-1's `seed_table_1` fails every attempt `infra:worker_not_ready`, more than one, its message `worker not ready: paused by the customer (…)`; the running Job ends at its own deadline, `timeout:deadline_exceeded` with its exit record stored (ending `deadline_exceeded`, not `stopped`). With the key `"false"` the worker is ready again and the next run succeeds. It turns the pause off in `t.Cleanup`, and may not run in parallel with another test |
| `job_size_test.go` | `TestE2E_JobSize_AReleaseOverTheMaximumPassesOnceAnAdminRaisesIt` — what a team asks for one node, up to the maximum Job size, with the same worker pod throughout. service-1's `ftable_rows_ok` asks for `1536Mi` of memory and `0.5` of CPU in its dbt `meta`. With the key `maxJobSize` of the ConfigMap `continuo-worker-settings` lowered to `1Gi` of memory, a release of service-1 whose nodes all have production's content hash is rejected `job_size_over_maximum` right after the parse, naming the node, both sizes and `worker.maxJobSize`. With the maximum back at `8Gi`, the same code is promoted with no validation, and the Job of the node's next run requests `1536Mi` and `500m` and is limited to `1536Mi`. With the maximum lowered again, the worker refuses the node's next Job (`invalid:recipe_refused`) and run-controller does not try it again. |
| `worker_startup_checks_test.go` | `TestE2E_Worker_StartUpChecksHoldWorkUntilTheyPass` — with e2e-dup-collider's verify login out of the group `continuo_candidate` and svc-py-mismatch-e2e's login on a password its Secret does not hold, a restarted worker pod's warehouse check fails, naming both logins, the warehouse's `password authentication failed` and the candidate schemas they do not share (`_candidate_worker_worker`, `deploy/WAREHOUSE-LOGINS.md`), and no password; its other start-up checks pass, it reports itself not ready with the failed check `warehouse`, and Kubernetes counts its pod not Ready. Every attempt of a single-node run of service-1's `seed_table_1` fails `infra:worker_not_ready`, tried again by run-controller, attempt 0's message naming the check. With both logins mended and `POST /api/workers/default/worker/checks` on the ui, the worker is ready and the next run succeeds; the same POST again runs every start-up check, the bucket check, the file folder check and the node telemetry check again, each one's last run moving past it. The test mends the logins when it ends, and restarts the worker when it failed |
| `worker_network_policy_test.go` | `TestE2E_Worker_TheNetworkPolicyCheckHoldsWorkUntilJobPodsAreLimited` — with the e2e Job network policy deleted, as on a cluster that enforces no NetworkPolicy, a restarted worker reports its network policy check failed, naming the API server and its status port that a Job pod reached, its pod is not Ready, and every attempt of a run fails `infra:worker_not_ready`, naming the check; with the policy applied again and the checks asked for again from the worker page's route, the worker is ready, and its check `node_telemetry` passed, so a Job's pod under that policy reached the worker's telemetry port and the worker read the cluster's keys; with `WORKER_JOB_NETWORK_POLICY` off, the restarted worker is ready and its network policy check is off, with the reason, in execution-controller and on the worker page. It applies the policy and switches the check on again when it ends |
| `job_pod_security_test.go` | `TestE2E_JobPods_HoldOnlyThePodTokenAndRunRestricted` — a single-node run of `ftable_a` succeeds, and its pod, as the cluster admitted it, runs under the Job ServiceAccount `continuo-job` with `automountServiceAccountToken: false` and one projected volume, the pod token, whose one source is a token for the worker's audience `continuo-worker` and which the main container alone mounts, and every container carries `runAsNonRoot`, `allowPrivilegeEscalation: false`, `capabilities: drop: [ALL]`, `seccompProfile: RuntimeDefault` and a read-only root filesystem, and sets no working folder; the ServiceAccount mounts no token and no RoleBinding or ClusterRoleBinding names it. `TestE2E_StartFailure_AnImageWhoseUserIsANameFailsToStart` — a python node whose image is the one `.image-digests` records for `continuo-e2e-named-user:latest` (user `continuo`, a name), named by its recorded digest: every attempt (`max_retries` + 1) fails `start:image_user`, attempt 0's message names the container `python-job` and the user and says to name the user by number, and the run fails |
| `image_contract_test.go` | `TestE2E_PythonImageContractMismatch_FailsInvalid` — the release of python project `svc-py-mismatch-e2e` carries a bundle packed from `fixtures/py-probe/mismatch/py_mismatch.released.odcs.yaml` by the mismatch image's own `continuo-runtime pack`, and names the image the local registry holds for `continuo-e2e-py-probe:mismatch` (the Dockerfile's `mismatch` target), `localhost:5001/continuo-e2e-py-probe:<12 hex>` as `.image-digests` records it, which bakes `py_mismatch.baked.odcs.yaml` instead: the same node `e2e_schema.py_mismatch` with one read changed in meaning. The test first checks the `content_hash` the image's `continuo-runtime hash` computes from its baked contract differs from the one it computes from the released contract. The release is a bootstrap one, so it promotes without validation; `StartRun(e2e-py-mismatch)` then runs the node, the runtime harness finds the image cannot reproduce the `CONTENT_HASH` the worker's Job passes, the worker's exit record carries its result block, and the task fails `invalid` `image_contract_mismatch` after a single attempt, in a Job the worker created. A deferred cleanup deletes the project's production pointer |
| `remediation_python_test.go` | `TestE2E_PythonValidationFailure_VerifiedFix`, `TestE2E_PythonValidationFailure_ReleaseCheckErrorFeedsNextTry`, `TestE2E_PythonParseFailure_VerifiedFix` — a rejected python node is repaired in its `.odcs.yaml` contract, verified by a real release check that stops at `passed`, and proposed for review; the second test proves a failed release check's error feeds the next try and reaches no classifier at all; the third drives the same lane from a parse-stage rejection (a read whose relation is not schema-qualified), where the rejection carries the parser's text inline and no log. Uses the fixture repository under `fixtures/py-remediation-repo`, which `stub-github` serves as a tarball; the test builds each release's bundle from the project's directory there rather than with `continuo-runtime pack`, since the parse scenario's read is one the runtime refuses |
| `dead_letter_test.go` | `TestDeadLetter_MalformedMessagesAreDeadLetteredNotDropped`, `TestDeadLetter_RedriveReachesOnlyItsGroup`, `TestDeadLetter_CLIListsAndRedrives`, `TestDeadLetter_BacklogMetricIsExposed` — a message no consumer can parse is stored by dead-letter-controller and served through `ListDeadLetters`; a redrive of it on `release.promoted:v1` is handled only by the group that failed it (the other groups acknowledge it without a handler) and a repeated redrive publishes nothing; the real `continuo dlq list`/`redrive` binary (built from the `./cli` mount with `GOWORK=off`) drives the same flow; the backlog gauge appears once a dead letter is open. dead-letter-controller is started by `start-components.sh` (health `:8096/ready`, gRPC `:50055`) |
| `remediation_check_approval_test.go` | `TestE2E_AgentRemediation_CheckApprovalWaitsAndRejectHandsOver` — restarts agent-remediation with `AGENT_REMEDIATION_APPROVE_BEFORE_CHECK=true` (the chart's `agentRemediation.approveBeforeCheck`) and drives the `ftable_e` validation rejection to its first try: the fix row waits as `awaiting_approval` with the draft's edits and rationale and no release check, still waits, unanswered, after agent-remediation restarts again, and a Reject through `POST /api/remediation/fixes/:id/check-approval` fails it, hands `ftable_e` over with `check_rejected` in one `remediation.handed_over:v1` and ends the remediation with no fix's release check ever submitted for the release. The test restarts agent-remediation with the setting off when it ends. If it is interrupted before that cleanup runs, restore it with `docker compose up -d --force-recreate agent-remediation` |
| `chat_test.go` | The chat over the ui's WebSocket, with `stub-llm` as the model. `TestChat_StatusQuestionAnswered` — a question runs `continuo schedule status` and gets an answer. `TestChat_AReopenedThreadShowsTheCommandOfTheLiveCall` — a second socket that names the thread receives its history, with the tool call shown by the command the live call showed. `TestChat_ScheduleRunRequiresConfirmAndRuns`, `TestChat_ScheduleRunDenialDoesNotRun` — starting a run asks for a confirmation first; an approval runs the command and a denial does not |
| `egress_test.go` | `TestEgress_ProxyRefusesHostNotOnAllowlist`, `TestEgress_ProxyAdmitsListedHost`, `TestEgress_ChatTrafficGoesThroughProxy` — a `CONNECT` to a host off the allowlist is answered 403 and one to `stub-llm:9100` is answered 200; one chat turn raises the proxy's `continuo_egress_requests_total{decision="allowed"}` count, which shows agent-chat reaches its LLM through egress-proxy. The remediation tests' LLM and GitHub calls go through the proxy as well |
| `seed_topology_test.go` | `seedTopology` helper — announces the e2e topology, each node naming its project's image by the tag of its production pointer and the digest `.image-digests` records for it (the worker runs no image named by tag alone), through release-controller's `announce-topology` (artifact in MinIO, next promotion seq, `release.promoted:v1`), which catalog applies to Neo4j and run-controller stores as its live release on the promotion path. It returns once both have applied it (`waitForAnnouncedTopology` in `announce_topology_test.go`): catalog's `:Meta` and run-controller's `live_release` name the announced release, and the release's `topology_nodes` in run-controller carry every schedule the topology declares, which is what `StartRun` needs to know a schedule |
| `topology_by_reference_test.go` | `TestTopologyByReference_LatePromotionMovesNothing` — announces A, with a model of schedule `e2e-stale-probe`, then B without it, and replays A's `release.promoted:v1` entry under a fresh event id: both catalog's and run-controller's groups acknowledge it without a dead letter, catalog's live pointer and run-controller's live release stay at B, and for 10 s no node of run-controller's live release carries `e2e-stale-probe` and `ListSchedules` does not list it. `TestTopologyByReference_CorruptArtifactIsDeadLettered` — a promotion whose artifact does not match its checksum is dead-lettered as permanent by catalog's and run-controller's groups, and catalog's live pointer does not move |
| `seed_reconcile_test.go` | `TestSeedReconcile_LoadsAChangedSeedOnce` — announces the e2e topology with `seed_table_1` carrying a new `content_hash`: run-controller plans one `promote_seed` run and dispatches the seed in the promotion's transaction, the seed loads with service-1's image and run-controller records the hash in `node_materializations`; announcing the same content again under a new release loads nothing. Restores the default topology (no seed hashes) at the end |
| `seed_reload_test.go` | `TestSeedReload_RebuildsTheViewAndStopsOnAViewContinuoDoesNotOwn` — service-1's `seed_table_1_view` (a dbt view over `seed_table_1`, schedule `seed-view`) is rebuilt by a seed reload, on Postgres. The live release holds `seed_table_1` with the declared columns `id` and `legacy` and no view, and run-controller's `node_materializations` records the seed loaded at that version; a release of service-1 is posted and release-controller's notice (`GET /releases/{id}` and `continuo release notices`) says the load is a `full_refresh` that drops the table, removes `legacy`, rebuilds the view and `reloads`. Its promote-seed run full-refreshes the seed (`plan_reason` `columns changed`) and runs the view (`rebuild: dropped by the load of e2e_schema.seed_table_1`), as `continuo run show` prints, and the view exists. The test then creates `e2e_bi.seed_reader_base`, a view over the seed, and `e2e_bi.seed_reader`, a materialized view over that view, and moves the recorded version back: the seed reconcile's next promote-seed run stops the seed before dbt (`invalid`/`unowned_dependents`, its `dependents_check` listing both objects not allowed at depths 1 and 2 with completeness `exact`), skips the view and drops nothing. `continuo node full-refresh … --acknowledge` naming both objects reloads the seed and rebuilds the view, and the cascade drops the two objects. The release check's seed build of the changed seed ran through the worker (its Job carries the worker's label). `t.Cleanup` drops `e2e_bi` and the view and restores the default topology whatever the outcome |
| `seed_full_refresh_test.go` | `TestSeedFullRefresh_AnOperatorsFullRefreshOverridesAFalseSetting` — an operator's full refresh of service-1's `seed_table_2`, whose `dbt_project.yml` sets `+full_refresh: false`, on Postgres. The test announces the default topology with `seed_table_2`'s full refresh setting false and `seed_table_2_view` (a dbt view over the seed, schedule `seed-view-2`) below it, and builds the view with a single-node run. A single-node full refresh of the seed stores its task with operation `run`, `overrides_full_refresh_setting` and the plan reason `full refresh requested by an operator; +full_refresh: false is overridden for this run, so the table is dropped and created again`; its Job's init container `mask-setup`, the pod's first container, copies mask and continuo-dbt from continuo's `continuo-dbt` image (`/mask install /continuo-bin`), and its team container runs one plain command, `/continuo-bin/mask -- /continuo-bin/continuo-dbt --workdir=/work --full-refresh=e2e_schema.seed_table_2 -- customname-dbt seed --select seed_table_2` (no `--full-refresh` in the seed command), and no container env carries the macro. The seed's table gets a new `oid`, the view is rebuilt with a new `oid`, and its `view_outages` row closes. `t.Cleanup` drops the view and restores the default topology whatever the outcome |
| `ui_http_test.go` | HTTP assertions against the ui (`verifyUIHTTPAPI`) |
| `public_api_test.go`, `ci_token.go` | `TestPublicAPI_Authorization` — the public `/api/v1` release API's refusals (unbound repository, bootstrap without `allowBootstrap`, body/token repository mismatch, garbage token) and a CI token reading `live-release`. `ci_token.go` mints GitHub Actions-shaped tokens from `stub-github`, which the ui trusts as its CI issuer through `tests/e2e/ci-auth.json`; every release the suite submits goes through `/api/v1/releases` with such a token |
| `auth_oidc_test.go` | `TestAuthOIDC` — real OIDC login flow against Dex (auth-e2e profile), plus Dex password-grant bearers against `/api/v1`; skipped unless `UI_AUTH_HTTP_BASE` is set |
| `verify.go` | topology-level assertions (the worker's Kubernetes Jobs, dispatch of ready tasks, failure helpers) |
| `clients.go` | gRPC, Redis, Postgres, Neo4j, S3, and release-controller client setup |
| `helpers.go` | `pollUntil`, k8s Job and pod helpers (a pod's phase, start time and container termination times), `containsAll` |
| `cleanup.go` | Removes all test data from every data store |

## Release check tests

`release_promote_test.go` drives the dbt release check end-to-end through the ui's public API — `POST /api/v1/releases`, authenticated with a GitHub Actions-shaped OIDC token minted by `stub-github` (`ci_token.go`) — the same request a CD pipeline issues. Validation runs **real `continuo-python-runtime-<engine>` K8s Jobs in kind**, which the worker creates from the recipes execution-controller hands it, as it does the compile and seed-build legs' Jobs (a changed model or snapshot is built there by the project's own dbt, in the team's image — see the execution-controller doc's `LegRecipe`); the test asserts that the compile and validation Jobs of the release carry the worker's label, so they ran through the worker, exercising the full event chain:

```
POST /api/v1/releases → release.requested:v1 → topology-controller candidate parse
→ release.parsed:v1 → release-controller derives the changed-node set
→ validation.requested:v1 → execution-controller runs per-node validation jobs,
settling each terminal outcome in-process (the Job watch's observer → service/outcomes.Recorder,
same transaction as the observation) → validation.result:v1 (kind=complete)
→ release-controller promotes → release.promoted:v1
→ catalog loads the topology artifact and swaps the Neo4j topology
```

| Test | What it verifies |
|------|------------------|
| `TestE2E_ReleasePromote_ValidatesAndSwapsTopology` | Full cutover. The live release is pre-seeded with every candidate node **except** `rel_probe`, so the derived changed set is exactly `{rel_probe}` — a self-contained leaf that validates without touching production. Asserts promotion, the Neo4j topology swap, the release's contract bundle holding a `dbt` contract for `rel_probe` (its project and `content_hash`, `team.name` the model's owner, and a `schedule` property equal to the topology node's `schedule`), `continuo node data-contract e2e_schema.rel_probe` printing that contract (same `contract_hash`) with its `team.name`, and the per-node result of `rel_probe`, which succeeded, carrying no dbt log URI: continuo keeps only a failed attempt's log. |
| `TestE2E_ReleasePromote_GatedIntraProjectUpstream` | A changed node with a changed **intra-project** upstream (`rel_probe_down` → `rel_probe_up`): the upstream builds into the candidate schema first (topological gating), the dependent validates against it, then the candidate schema is torn down. |
| `TestE2E_ReleasePromote_GatedCrossProjectUpstream` | A clean **cross-project** chain (`xprobe_down`@service-2 → `xprobe_up`@service-3) validates self-contained — the changed node and its cross-project upstream are both built empty in the candidate schema. |
| `TestE2E_ReleaseCheck_BuildsOnlyTheTablesARebuiltNodeReads` (`release_check_candidate_build_test.go`) | A release of service-2 changes `ftable_d`, whose chain runs two steps into other projects (`ftable_a`, `ftable_b`@service-1 → `ftable_c`@service-3 → `ftable_d`). The check rebuilds `ftable_d` and `ftable_f`@service-3 below it, builds only `ftable_c` and `ftable_e`, the tables those two read, from their production shape (`build_from_prod`, with no `upstream_node_ids`), and builds nothing of `ftable_a` or `ftable_b`. The release promotes, and its validation `per_node_results` name exactly those four nodes. The test creates `ftable_c` and `ftable_e` in production when the stack has not built them. |
| `TestE2E_ReleaseCheck_BuildsFromItsCodeAnUpstreamProductionLacks` (`release_check_candidate_build_test.go`) | The same chain, with no `ftable_c` in production (the test sets it aside while it runs). A release of service-2 changes `ftable_d`; before the plan is fixed, `table.check.requested:v1` asks service-1's login about `ftable_a` and `ftable_b`, service-3's about `ftable_c` and service-2's about `ftable_e`. The check learns that production lacks `ftable_c`, rebuilds it from its own code (`build_from_sql`, waiting for `ftable_a` and `ftable_b`), builds `ftable_a`, `ftable_b` and `ftable_e` from their production shape, and rebuilds `ftable_d` and `ftable_f`. The release promotes, and its validation `per_node_results` name exactly those six nodes. |
| `TestE2E_ReleasePromote_BootstrapSkipsValidation` | `bootstrap:true` promotes directly, skipping validation, and seeds the live release. |
| `TestE2E_ReleasePromote_ATimeoutOnlyChangePromotesWithoutValidation` (`node_timeout_test.go`) | A release that changes only a node's `meta.timeout_minutes` promotes without validation: no node is in the changed set, no `validation.requested:v1` is published and no validation Job runs, and run-controller's live release stores the timeout (`topology_nodes.timeout_seconds`) on the declaring node only. `requireNoOtherNodeTimeout` checks the other nodes and tolerates exactly one timeout besides it: the 60 s that service-1's `e2e_schema.ftable_deadline` model declares for itself (the Python timeout test uses the same check). |

These tests read the dbt manifests that `setup.sh` uploads to MinIO S3, with the `compile-extras.json` it uploads beside each, and use the image tags `setup.sh` pushes to the local registry, so they need no setup beyond the standard blank-state harness. They seed the live release with the `content_hash` topology-controller's own parser gives each baseline node (`contentHashesOf` in `content_hash.go` runs `parse_manifest` in the `topology-controller` container over the manifest and its compile extras), so a node a release leaves unchanged reads as unchanged; a test that writes a manifest of its own copies the baseline's compile extras beside it (`copyBaselineExtras`). `setup.sh` writes the baseline straight to storage, unstamped, so `baselineProjects` stamps each node's compiled SQL of the baseline with the worker's current stamp key, read from its `worker-identity` Secret, as the worker stamps a compile's (`stampBaselineCompiledSQL` in `baseline_stamps_test.go`): a release check that validates a node of a project it does not compile reads that SQL, which the worker serves only once its stamp matches. Compile and seed-build run real dbt, and each validation job runs a real `continuo-python-runtime-<engine>` Job — allow up to ~10 minutes per test, and expect a cold kind run to be slower than a warm one.

Run only the release check tests:

```bash
docker exec e2e-runner \
  go test -v -count=1 -timeout 172m -run 'TestE2E_ReleasePromote' /app/tests/e2e/...
```

## Failure Path Test

`TestE2E_FailurePath_RerunRebasesBothFailureSubtrees` uses the 6-node `ftable_*` topology. It verifies:

- `ftable_e` fails every attempt its budget allows (`max_retries` + 1, so 3 with the default `runs.taskMaxRetries` of 2), each recorded in `task_attempts` with failure class `task`, and reaches `failed` status
- Downstream node (`ftable_f`) is never deployed and is recorded `skipped`
- The scheduler is finalised as `FAILED`

The failure model `ftable_e` runs in the `service-2` Docker image but JOINs `public.wrong_name`, which does not exist. This causes the dbt run to fail at execution time on every attempt.

## Test Flow

### Happy Path
1. **Setup** - Initialize clients, verify components healthy
2. **Cleanup** - Remove any leftover test data
3. **Seed** - Create 6-node `ftable_*` topology in Neo4j via catalog
4. **Start** - `RunService.StartRun` gRPC call → run-controller creates the run (kind `manual`)
5. **Verify Level 0** - Check root jobs (`ftable_a`, `ftable_b`) deploy and complete
6. **Verify Level 1** - Check `ftable_c` unlocks and executes
7. **Verify Level 2** - Check `ftable_d` and `ftable_e` execute
8. **Verify Level 3** - Check `ftable_f` executes
9. **Verify UI** - `GET /api/runs/:id` and `/api/runs/:id/tasks` return `status: "succeeded"` and ISO-8601 timestamps (skipped if `UI_HTTP_BASE` unset)
10. **Cleanup** - Remove all test data

### Manual run and rerun (seed schedule)
1. **Setup** - Initialize clients, verify components healthy, cleanup seed schedule data
2. **Topology** - Announce the e2e topology (`seedTopology`), which returns once catalog and run-controller's live release hold it, with the seed schedule's models
3. **Run 1** - `POST /api/schedules/seed/manual-run` → wait for 3 seed tasks to succeed → scheduler SUCCEEDED
4. **Run 2** - `POST /api/schedules/seed/manual-run` again → wait for second run to complete → scheduler SUCCEEDED
5. **Cleanup** - Remove all seed schedule data

### Failure Path
1. **Setup** - Initialize clients, verify components healthy
2. **Seed** - Create the 6-node `ftable_*` topology in Neo4j
3. **Start** - `RunService.StartRun` gRPC call
4. **Verify Level 0** - Root nodes (`ftable_a`, `ftable_b`) complete successfully
5. **Verify Level 1** - `ftable_c` executes; `ftable_d` and `ftable_e` are deployed
6. **Wait for ftable_e failure** - Poll until `tasks` holds `attempt = max_retries` and `status = 'failed'` and `task_attempts` holds one failed row of class `task` for each attempt from 0 to `max_retries`; `ftable_d` succeeds
7. **Verify the cascade** - Confirm `ftable_f` is never deployed and is recorded `skipped`
8. **Verify scheduler FAILED** - Poll `runs` until `status = 'failed'`
9. **Cleanup** - Remove all test data

## Expected Duration

- Happy path: ~1 minute
- Failure path: ~1 minute (3 attempts, each retry dispatched at once)
- Whole suite, run in one go: about 70 minutes for every test but the seed reload test, which
  adds an estimated 20 to 30 minutes (a release, a 60 s seed reconcile pass and three seed loads).
  `tests/e2e/durations.json` holds each test's time from the last refresh (see "How CI runs it").
- Timeout: 172 minutes for the whole `tests/e2e/...` package (`go test -timeout`) when it runs
  in one go, as `make e2e` and `make e2e-test` run it.
  Derived, not measured: the two longest per-test context ceilings (47m for
  the seed reload test, 40m for the remediation parse test) wedging in one
  run, plus 85m for the rest of the suite (a healthy cold run of it takes about
  70m). Every per-test context has to be
  able to fire before the package timeout, or a wedge prints a goroutine dump
  instead of a named assertion. CI runs a shard of the suite at a time, with
  its own timeout (see "How CI runs it").

## Troubleshooting

**"No space left on device" / Redis MISCONF error:**

This means Colima's virtual disk is full. `scripts/setup.sh` checks it first and stops when too little is free (`scripts/docker-disk-check.sh`), but a run can still fill it later. Check usage with `docker system df`. To resolve:
```bash
# Free up unused build cache and images, those of every stack on the machine
docker builder prune
docker image prune -a

# If still not enough, increase Colima disk (destructive — wipes all Docker data)
colima stop
colima delete
colima start --disk 100  # 100GB
# Then rebuild: make nuke && bash scripts/setup.sh
```

**Test fails with connection errors:**
- Verify docker-compose services are running: `docker compose ps`
- Check component health: `curl http://localhost:8082/health`

**An agent call fails with a 403 or a connection error to `egress-proxy:3128`:**
- egress-proxy refused the host. `docker logs egress-proxy | grep 'egress denied'` names the refused host and port; add them to `tests/e2e/config/egress-allowlist.yaml` and `docker compose restart egress-proxy` (the allowlist is read when the process starts).
- A component the agents should reach directly (a compose service name) belongs in that agent's `NO_PROXY` in `docker-compose.yml`.

**`start-components.sh` names `http://catalog:8087/ready`:**
- catalog waits up to five minutes for Neo4j, which takes up to 90 seconds to start. `docker compose ps neo4j` shows whether it is `(healthy)`, and `docker compose logs neo4j` why it is not.

**Test fails with kubectl errors:**
- Verify kind cluster is running: `kind get clusters`
- Check kubectl can reach cluster: `kubectl cluster-info`

**Test times out waiting for jobs:**
- Check k8s jobs: `kubectl get jobs -l schedule=e2e-schedule`
- Check job logs: `kubectl logs -l schedule=e2e-schedule`

**No pod is created in `default` (Jobs sit without pods):**
- A killed test binary can leave the ResourceQuota of the dormant-node test behind: `kubectl get resourcequota -n default`. Remove it with `kubectl delete resourcequota e2e-no-pods -n default`; `bash tests/e2e/provision-k8s-test-env.sh` does the same.

**Every new pod stays `Pending` (`0/1 nodes are available: 1 node(s) were unschedulable`):**
- A killed test binary can leave the machines cordoned (`kubectl get nodes` shows `SchedulingDisabled`), as the machine-timeout and the node-deadline tests do while they run. Let them take pods again with `bash -c 'source tests/e2e/machines.sh && uncordon_suite_machines'`, which leaves a machine you cordoned yourself as it is; `bash tests/e2e/provision-k8s-test-env.sh` does the same.

**Test fails at the execution-controller health check:**
- Check the container runs: `docker compose ps execution-controller`
- Ask it from inside: `docker exec execution-controller wget -q -O - http://localhost:8084/ready`
- Read its output: `docker logs execution-controller --tail 50`, then start it again with `docker restart execution-controller`

**Test fails with "table does not exist":**
- Verify the migrations job completed (Flyway, then each login's grants and check): `docker compose logs migrations`
- Check the execution outbox table exists: `docker compose exec postgres psql -U continuo_svc -d continuo_execution -c '\dt execution_outbox'`

**Components not starting:**
```bash
docker compose ps -a   # a component that stopped shows its exit code
docker logs catalog --tail 50
docker compose restart catalog run-controller
bash tests/e2e/start-components.sh   # names each component that does not answer
```

**continuo-base image missing (after docker system prune):**
```bash
DOCKER_BUILDKIT=1 docker build -t continuo-base:latest -f Dockerfile.base .
```

**Kubeconfig not accessible:**
```bash
bash scripts/setup.sh
docker exec e2e-runner kubectl cluster-info
```

**The worker does not connect (its lease stays unheld):**
```bash
kubectl get pods -n default -l app=worker
kubectl logs -l app=worker -n default
docker logs worker-proxy --tail 50   # one CONNECT line per connection the worker opens
docker exec continuo-control-plane crictl images | grep continuo
```
A worker whose PKI does not match execution-controller's (after `compose/worker-pki` changed under a running process) is refused: `deploy-worker.sh` warns when it rewrote the folder, and `docker compose run --rm execution-controller-pki && docker restart execution-controller` copies the folder again and makes it read the copy.

**Network connectivity issues:**
```bash
# From a kind node to the docker bridge's gateway, where compose publishes the
# worker's proxy, Postgres and MinIO
docker exec continuo-control-plane bash -c 'echo > /dev/tcp/172.17.0.1/3128' && echo proxy ok
docker exec continuo-control-plane bash -c 'echo > /dev/tcp/172.17.0.1/5432' && echo postgres ok
docker exec continuo-control-plane bash -c 'echo > /dev/tcp/172.17.0.1/9000' && echo minio ok

# From the proxy to execution-controller's worker port
docker exec worker-proxy nc -zv execution-controller 50057
```

**Rebuild all k8s images and redeploy:**
```bash
bash tests/e2e/cleanup-worker.sh
bash tests/e2e/provision-k8s-test-env.sh
```

**Neo4j fails to start ("Neo4j is already running"):**

This happens when Colima is stopped while neo4j is running, leaving a stale `store_lock`. Fix:
```bash
docker run --rm -v continuo_neo4j_data:/data alpine rm -f /data/databases/store_lock
docker-compose rm -f neo4j
docker-compose up -d --force-recreate neo4j
```

The harness signs in with logins of its own, never a component's, so it reads them from `E2E_*` variables and no `REDIS_*` or `POSTGRES_*` credential: `E2E_REDIS_PASSWORD` (default `continuo`, Redis's default user) and `E2E_POSTGRES_PASSWORD` (default `continuo`, the migration login `continuo_svc`). `E2E_WAREHOUSE_DB` (default `continuo_dbt`) selects the warehouse database the harness inspects for dbt-materialized tables; it signs in there as `E2E_WAREHOUSE_USER` (default `continuo_svc`, the superuser, so it reads and drops what any project's login made) with `E2E_WAREHOUSE_PASSWORD` (default `E2E_POSTGRES_PASSWORD`), and creates a table as its owner (`createAs`).

**Maintenance mode (`TestMaintenanceMode`):** starts a single-node run, then restarts the `run-controller` and `release-controller` containers with `MAINTENANCE_ENABLED=true`. With maintenance on it asserts a new node run (via `ui`) and a new public release are refused with HTTP 503 and the `maintenance` code, and that the run already in flight still reaches `succeeded`. It then restarts both components with the flag off and asserts a new run is accepted and succeeds. A `t.Cleanup` turns maintenance off again even on failure. If the test is interrupted before that cleanup runs, restore the stack with `docker compose up -d --force-recreate run-controller release-controller`.
