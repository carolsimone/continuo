# Use docker compose plugin if available (CI), fall back to standalone binary (macOS/Colima)
DOCKER_COMPOSE := $(shell docker compose version > /dev/null 2>&1 && echo "docker compose" || echo "docker-compose")

# On macOS every Go command make runs builds without cgo, the way every image
# builds its binaries (CGO_ENABLED=0 in each Dockerfile), so a host whose C
# toolchain cannot link (a Command Line Tools SDK the linker does not read)
# still builds and tests. Elsewhere cgo stays as the host has it: on Linux the
# race detector needs it. A CGO_ENABLED the caller sets always wins. HOST_OS
# is the host's kernel name; a test sets it to check both cases.
HOST_OS ?= $(shell uname -s)
ifeq ($(HOST_OS),Darwin)
export CGO_ENABLED ?= 0
# On macOS with colima the testcontainers reaper (Ryuk) dies as it starts
# ("can not get logs from container which is dead"), which fails every test that
# starts a container. With it off, only the tests remove their containers; a
# run that is killed leaves them (CONTRIBUTING.md has the command that removes
# them). A TESTCONTAINERS_RYUK_DISABLED the caller sets always wins, and
# elsewhere the reaper stays on.
export TESTCONTAINERS_RYUK_DISABLED ?= true
endif

# Pinned validation-runner image (postgres engine, used by e2e). The full ref
# lives in ONE variable so a version bump edits a single line here;
# scripts/check-validation-image-pin.sh reads the literal off this assignment
# and asserts it agrees with every other pinned location, so keep the complete
# ghcr ref on this line (a bare version string would be invisible to it).
VALIDATION_IMAGE_POSTGRES := ghcr.io/carolsimone/continuo-python-runtime-postgres:v0.28.0

# Build base image (run once or when base changes)
.PHONY: build-base
build-base:
	DOCKER_BUILDKIT=1 docker build -t continuo-base:latest -f Dockerfile.base .

# Build every image docker-compose.yml builds and starts with no profile, each
# component's from its Dockerfile.prod (depends on base)
.PHONY: build
build: build-base
	DOCKER_BUILDKIT=1 $(DOCKER_COMPOSE) build

# Build one component's image for docker-compose.yml. To run the new image too:
# docker compose up -d --build <component>
.PHONY: build-component
build-component:
	@test -n "$(COMPONENT)" || (echo "Usage: make build-component COMPONENT=run-controller" && exit 1)
	DOCKER_BUILDKIT=1 $(DOCKER_COMPOSE) build $(COMPONENT)

# Rebuild base from scratch (rarely needed)
.PHONY: rebuild-base
rebuild-base:
	DOCKER_BUILDKIT=1 docker build --no-cache -t continuo-base:latest -f Dockerfile.base .

# Build every Go component's production image under a tag of its own,
# continuo-<component>:prod, which docker-compose.yml does not use
.PHONY: build-prod
build-prod: build-base
	DOCKER_BUILDKIT=1 docker build -t continuo-run-controller:prod -f run-controller/Dockerfile.prod .
	DOCKER_BUILDKIT=1 docker build -t continuo-execution-controller:prod -f execution-controller/Dockerfile.prod .
	DOCKER_BUILDKIT=1 docker build -t continuo-catalog:prod -f catalog/Dockerfile.prod .
	DOCKER_BUILDKIT=1 docker build -t continuo-release-controller:prod -f release-controller/Dockerfile.prod .
	DOCKER_BUILDKIT=1 docker build -t continuo-agent-chat:prod -f agent-chat/Dockerfile.prod .
	DOCKER_BUILDKIT=1 docker build -t continuo-remediation:prod -f remediation/Dockerfile.prod .
	DOCKER_BUILDKIT=1 docker build -t continuo-agent-remediation:prod -f agent-remediation/Dockerfile.prod .
	DOCKER_BUILDKIT=1 docker build -t continuo-dead-letter-controller:prod -f dead-letter-controller/Dockerfile.prod .
	DOCKER_BUILDKIT=1 docker build -t continuo-egress-proxy:prod -f egress-proxy/Dockerfile.prod .
	DOCKER_BUILDKIT=1 docker build -t continuo-worker:prod -f worker/Dockerfile.prod .

# Build one production component image
.PHONY: build-prod-component
build-prod-component:
	@test -n "$(COMPONENT)" || (echo "Usage: make build-prod-component COMPONENT=run-controller" && exit 1)
	DOCKER_BUILDKIT=1 docker build -t continuo-$(COMPONENT):prod -f $(COMPONENT)/Dockerfile.prod .

up: dev-env
	$(DOCKER_COMPOSE) up

.PHONY: dev-env
dev-env:  ## Create the developer-local .env if missing (no-op when present)
	@bash scripts/ensure-dev-env.sh

down:
	$(DOCKER_COMPOSE) --profile '*' down --remove-orphans --volumes

typecheck:
	uv run mypy .

lint:
	uv run ruff check . --fix

format:
	uv run ruff format .

.PHONY: lint-go
lint-go:  ## Run golangci-lint over Go modules (all, or MODULE=<name>)
	@bash scripts/lint-go.sh $(MODULE)

.PHONY: security-scan
security-scan:  ## Run the vulnerability and secret scanners (SCAN=vuln|secrets|deps|config)
	@bash scripts/security-scan.sh $(SCAN)

.PHONY: e2e-setup
e2e-setup:  ## Provision K8s test environment for E2E testing
	@echo "Provisioning the kind cluster and deploying the worker..."
	@bash tests/e2e/provision-k8s-test-env.sh

.PHONY: e2e-test
e2e-test: e2e-setup  ## Run E2E tests (assumes docker-compose up and e2e-start-components already done)
	@echo "Running E2E tests..."
	@docker exec e2e-runner go test -v -count=1 -timeout 172m /app/tests/e2e/...
	@$(MAKE) e2e-cleanup

.PHONY: e2e-cleanup
e2e-cleanup:  ## Remove the worker and the e2e leftovers from the kind cluster
	@echo "Cleaning up the worker..."
	@bash tests/e2e/cleanup-worker.sh

.PHONY: e2e-start-components
e2e-start-components:  ## Start the e2e runner, wait until every component is healthy and load the dbt manifests
	@echo "Waiting for the components..."
	@bash tests/e2e/start-components.sh

# Remove dangling images, stopped containers, unused networks, and build cache.
# Safe to run between test runs — does NOT delete named volumes or the kind cluster.
.PHONY: prune
prune:
	docker container prune -f
	docker image prune -f
	docker network prune -f
	docker builder prune -f

# Full reset: tears down compose (including volumes), deletes the kind cluster
# and the local registry it pulls from, and runs a full Docker system prune.
# Use when disk is critically low or you want a completely clean slate before
# re-running setup.sh.
.PHONY: nuke
nuke:
	$(DOCKER_COMPOSE) --profile '*' down --remove-orphans --volumes || true
	kind delete cluster --name continuo || true
	docker rm -f -v continuo-registry || true
	docker system prune -af --volumes

.PHONY: e2e-full
e2e-full:  ## Complete E2E test from a running docker-compose env (up -d + start-components + test + cleanup)
	@echo "Starting docker-compose services..."
	@# execution-controller writes MinIO's address at the docker bridge's gateway
	@# into the recipes of the Jobs that read S3 (S3_ENDPOINT_URL in
	@# docker-compose.yml), as scripts/setup.sh starts it.
	@DOCKER_BRIDGE_IP="$$(docker network inspect bridge --format='{{(index .IPAM.Config 0).Gateway}}')" $(DOCKER_COMPOSE) up -d
	@echo "Waiting for neo4j and redis to become healthy..."
	@$(DOCKER_COMPOSE) up -d --wait --no-recreate neo4j redis
	@echo "Waiting for the migrations and streams-init jobs to finish..."
	@for svc in $(MIGRATION_JOBS); do \
		cid=$$($(DOCKER_COMPOSE) ps -aq $$svc); \
		if [ -z "$$cid" ] || [ "$$(docker wait $$cid)" != 0 ]; then \
			echo "$$svc did not exit 0"; $(DOCKER_COMPOSE) logs $$svc; exit 1; \
		fi; \
	done
	@echo "Migrations, grants and streams done."
	@$(MAKE) e2e-start-components
	@echo "Building dbt-base image (required for e2e-setup)..."
	@DOCKER_BUILDKIT=1 docker build -t dbt-base:latest dbt/base/
	@echo "Pulling validation runner (postgres) image (required for e2e-setup)..."
	@docker pull $(VALIDATION_IMAGE_POSTGRES)
	@$(MAKE) e2e-setup
	@docker exec e2e-runner go test -v -count=1 -timeout 172m /app/tests/e2e/...
	@$(MAKE) e2e-cleanup

# ── CI contract: SINGLE entrypoints used identically by local dev and CI jobs.
GO_COMPONENTS := run-controller catalog execution-controller release-controller \
               remediation agent-remediation agent-chat dead-letter-controller egress-proxy worker
# Every long-running component: the Go ones and the Python one.
COMPONENTS := $(GO_COMPONENTS) topology-controller
# One-shot jobs the stack needs before the components: migrations runs every
# Flyway migration and grants each component's login its rights; streams-init
# creates every Redis stream and consumer group.
MIGRATION_JOBS := migrations streams-init

# The groups of `make test-go` that CI runs as jobs of their own (go-test-groups
# prints them): each name below is a group alone, and every other component of
# GO_COMPONENTS joins the last group, so a new component is never left out. The
# three groups take about four minutes each.
GO_TEST_ALONE := pkg catalog
GO_TEST_REST := $(filter-out $(GO_TEST_ALONE),$(GO_COMPONENTS) pkg)

# The host ports the data dependencies publish, which docker-compose.yml reads
# under the same names. A worktree's compose project is named after its
# directory, so two worktrees' stacks share nothing but these ports, and
# COMPOSE_PROJECT_NAME names the project otherwise. Tests never point at another
# worktree's database: an applied migration it does not know about fails its next
# Flyway validation. These are not named REDIS_PORT and the like because those
# are the components' own configuration, which tests read.
#
# make test-deps-up, and make test-go when it starts the dependencies (SKIP_DEPS
# is not 1), and make test-empty-table-identity choose the ports with
# scripts/pick-test-ports.sh before the lines
# below read them, so two worktrees run their stacks side by side with no port
# named. The choice happens while make reads this file, so make -n chooses too
# and writes the file. A goal that only depends on them, such as ci, chooses none
# and reads what the file remembers, else the defaults.
#
# The six ports are the first of these sets in which every port is free: the
# ports TEST_PORTS_FILE (.test-ports in the worktree, not tracked) remembers, the
# defaults, the defaults moved by an offset that the worktree's directory name
# gives. A port is free when nothing listens on it or when this worktree's own
# stack publishes it, which is reused. The script writes the ports to
# TEST_PORTS_FILE, so every later make in the worktree, such as
# make test-go SKIP_DEPS=1, reads them, and prints them in one line. Delete the
# file to choose again.
#
# A port set on the command line or in the environment is used as it is, never
# checked for use, and written to the file, so a port named in use fails at the
# start of the stack, not here. No other port takes its number, and two ports
# named alike fail. The script also gets the COMPOSE_PROJECT_NAME set there, so
# it finds the stack the recipe's compose calls start. Set all four to name a stack by hand:
#   make test-go COMPONENT=pkg PG_HOST_PORT=25432 REDIS_HOST_PORT=26379 \
#     NEO4J_HOST_PORT=27687 NEO4J_HTTP_HOST_PORT=27474 MINIO_HOST_PORT=29000 \
#     MINIO_CONSOLE_HOST_PORT=29001
TEST_PORTS_FILE ?= .test-ports
test_ports_named = $(if $(filter-out undefined,$(origin $(1))),'$(1)=$($(1))')
ifneq ($(if $(filter 1,$(SKIP_DEPS)),,$(filter test-deps-up test-go test-empty-table-identity,$(MAKECMDGOALS))),)
TEST_PORTS_PICKED := $(shell env $(foreach var,PG_HOST_PORT REDIS_HOST_PORT NEO4J_HOST_PORT NEO4J_HTTP_HOST_PORT MINIO_HOST_PORT MINIO_CONSOLE_HOST_PORT COMPOSE_PROJECT_NAME,$(call test_ports_named,$(var))) \
  DOCKER_COMPOSE='$(DOCKER_COMPOSE)' bash '$(CURDIR)/scripts/pick-test-ports.sh' '$(TEST_PORTS_FILE)' '$(notdir $(CURDIR))' && echo picked)
ifneq ($(TEST_PORTS_PICKED),picked)
$(error the host ports of the test dependencies could not be chosen, see above)
endif
endif
-include $(TEST_PORTS_FILE)
PG_HOST_PORT ?= 5432
REDIS_HOST_PORT ?= 6379
NEO4J_HOST_PORT ?= 7687
NEO4J_HTTP_HOST_PORT ?= 7474
MINIO_HOST_PORT ?= 9000
MINIO_CONSOLE_HOST_PORT ?= 9001
export PG_HOST_PORT REDIS_HOST_PORT NEO4J_HOST_PORT NEO4J_HTTP_HOST_PORT MINIO_HOST_PORT MINIO_CONSOLE_HOST_PORT

# Data dependencies for Go tests: Postgres+Neo4j+Redis up, migrated, and holding
# every stream and consumer group, and MinIO up with its buckets (minio-init). The only images built are the one-shot jobs'
# (the Flyway image, and dead-letter-controller's production image, whose
# streams-init binary the job of that name runs, on continuo-base:latest). Each
# job runs the code baked into its image, so each is rebuilt here and a change
# to it is what the tests exercise. Tests reach these on localhost, at the host
# ports above.
.PHONY: test-deps-up
test-deps-up:
	@# Every image it pulls and builds takes about 7 GB of Docker's disk.
	@bash scripts/docker-disk-check.sh 10
	$(DOCKER_COMPOSE) up -d postgres neo4j redis minio
	@# Each migration job is removed before it is started. `compose up <job>`
	@# attaches to an existing container and waits for it to exit, so a job left
	@# Running by an interrupted earlier invocation makes this loop block until
	@# the caller's own timeout fires, with no output naming the cause.
	@# Recreating gives every run a container that is guaranteed to terminate,
	@# and `up --exit-code-from` exits non-zero unless the job exited 0.
	@for f in $(MIGRATION_JOBS) minio-init; do \
	  $(DOCKER_COMPOSE) rm -fsv $$f >/dev/null 2>&1 || true; \
	  $(DOCKER_COMPOSE) up --build --exit-code-from $$f --abort-on-container-exit $$f || exit 1; \
	done

.PHONY: test-deps-down
test-deps-down:
	$(DOCKER_COMPOSE) rm -fsv postgres neo4j redis minio $(MIGRATION_JOBS) minio-init \
	  seed-load-trino seed-load-iceberg-rest seed-load-ducklake-catalog 2>/dev/null || true

# Run go tests for one component (COMPONENT=x) or all. Brings deps up first; points
# DB-backed tests at the local Postgres/Neo4j with the FULL per-component env. The
# Task-1 baseline proved POSTGRES_HOST alone is NOT enough — pkgconfig.LoadPostgres
# requires POSTGRES_DB/USER/PASSWORD and defaults DB_SSLMODE; each component that keeps
# Postgres uses its own database continuo_<svc> (catalog, egress-proxy and worker keep none, so
# their db is empty). Creds (continuo_svc/continuo) come from docker-compose.yml.
# Includes -tags integration (closes the coverage gap). On macOS it sets
# TESTCONTAINERS_RYUK_DISABLED=true itself (see the top of this file); on CI Linux
# runners Ryuk works, so it stays on. With Ryuk off only the tests terminate their
# containers, so a run killed partway leaves them running; CONTRIBUTING.md has the
# command that removes them.
# release-controller pins GOFLAGS=-p=1: its adapters/postgres and
# integration_test packages both TRUNCATE the same shared live-DB tables, so
# running them as parallel package binaries (the default `go test ./...`
# behaviour) races between one package's TRUNCATE and another's assertions.
# catalog pins the same flag for the same reason: adapters/neo4j and
# service/handlers both wipe and rebuild the one shared Neo4j graph.
# pkg runs its Redis- and Postgres-backed tests against the compose Redis and
# the Flyway-built continuo_execution database, one package at a time (-p=1).
#
# PKGS narrows a run to some packages of each component (default ./...), RUN to
# the tests whose names match it (go test -run; passed as written, so ^TestA$
# anchors it, and it holds no single quote), and SKIP_DEPS=1 skips
# test-deps-up, for a run against dependencies already up and migrated:
#   make test-go COMPONENT=execution-controller PKGS=./adapters/postgres \
#     RUN=WorkerConnections SKIP_DEPS=1
#
# The runner is outside the compose network, so Neo4j is addressed by its
# published port (NEO4J_URI), never by the `neo4j` service name the tests
# default to, and MinIO by MINIO_TEST_ENDPOINT, which only tests read
# (objectstoretest.MinIO), so no component's own S3 settings change. REQUIRE_TEST_DEPS=1 turns a test that cannot reach its
# dependency into a failure instead of a skip (pkg/testdeps); without it a
# misaddressed dependency skips whole suites and the run still exits 0.
.PHONY: test-go
PKGS ?= ./...
test-go: $(if $(filter 1,$(SKIP_DEPS)),,test-deps-up)
	@rc=0; for s in $(or $(COMPONENT),$(GO_COMPONENTS) pkg); do \
	  extra=; pkgs='$(PKGS)'; \
	  case $$s in \
	    run-controller) db=continuo_run_controller; \
	      extra="REDIS_ADDR=localhost:$(REDIS_HOST_PORT) REDIS_PASSWORD=continuo";; \
	    catalog) db=; extra="GOFLAGS=-p=1";; \
	    execution-controller) db=continuo_execution; \
	      extra="REDIS_ADDR=localhost:$(REDIS_HOST_PORT) REDIS_PASSWORD=continuo";; \
	    release-controller) db=continuo_release; \
	      extra="RELEASE_TEST_PG_DSN=postgres://continuo_svc:continuo@localhost:$(PG_HOST_PORT)/continuo_release?sslmode=disable REDIS_ADDR=localhost:$(REDIS_HOST_PORT) REDIS_PASSWORD=continuo GOFLAGS=-p=1";; \
	    remediation) db=continuo_remediation;; \
	    dead-letter-controller) db=continuo_dead_letter; \
	      extra="REDIS_ADDR=localhost:$(REDIS_HOST_PORT) REDIS_PASSWORD=continuo GOFLAGS=-p=1";; \
	    agent-remediation) db=continuo_agent_remediation;; agent-chat) db=continuo_agent_chat;; \
	    egress-proxy|worker) db=;; \
	    pkg) db=continuo_execution; \
	      extra="REDIS_ADDR=localhost:$(REDIS_HOST_PORT) REDIS_PASSWORD=continuo GOFLAGS=-p=1";; \
	    *) echo "unknown component $$s" >&2; exit 2;; \
	  esac; \
	  echo "== go test $$s (db=$$db) =="; \
	  (cd $$s && env POSTGRES_HOST=localhost POSTGRES_PORT=$(PG_HOST_PORT) POSTGRES_DB=$$db \
	     POSTGRES_USER=continuo_svc POSTGRES_PASSWORD=continuo DB_SSLMODE=disable \
	     NEO4J_HOST=localhost NEO4J_URI=bolt://localhost:$(NEO4J_HOST_PORT) NEO4J_USER=neo4j \
	     NEO4J_PASSWORD=atlas_password MINIO_TEST_ENDPOINT=http://localhost:$(MINIO_HOST_PORT) \
	     REQUIRE_TEST_DEPS=1 $$extra \
	     go test -tags integration -count=1 $$pkgs $(if $(value RUN),-run '$(value RUN)') -timeout 20m) || rc=1; \
	done; exit $$rc

# Prints the matrix of `make test-go` groups CI runs, one job per group, as
# {"group":["pkg","catalog","run-controller execution-controller …"]}: each
# entry is a COMPONENT value. Fails when GO_TEST_ALONE names a component that
# make test-go does not know.
.PHONY: go-test-groups
go-test-groups:
	@unknown='$(filter-out $(GO_COMPONENTS) pkg,$(GO_TEST_ALONE))'; \
	  if [ -n "$$unknown" ]; then echo "go-test-groups: GO_TEST_ALONE names unknown components: $$unknown" >&2; exit 1; fi
	@printf '{"group":['; sep=; \
	  for g in $(GO_TEST_ALONE) $(if $(GO_TEST_REST),'$(GO_TEST_REST)'); do printf '%s"%s"' "$$sep" "$$g"; sep=,; done; \
	  printf ']}\n'

# Runs the Go packages the branch changes 50 times under the race detector
# (scripts/flake-check.sh), to find a test that fails only now and then before
# CI does: BASE names what the branch is compared with (default origin/main),
# COUNT the runs (default 50). It runs no -tags integration test.
.PHONY: flake-check
flake-check:
	BASE='$(or $(BASE),origin/main)' COUNT='$(or $(COUNT),50)' bash scripts/flake-check.sh

.PHONY: test-ui
test-ui:
	cd ui && npm ci && npm test && npm run knip

# The component containers of the running stack: each of COMPONENTS that
# docker-compose.yml starts without a profile.
STACK_COMPONENTS = $(filter $(COMPONENTS),$(shell $(DOCKER_COMPOSE) config --services 2>/dev/null))

# Waits until every component container of the stack is running, after
# `make stack-up`. A container that is not running after a minute fails it,
# with the container's last log lines.
.PHONY: wait-for-components
wait-for-components:
	@test -n "$(STACK_COMPONENTS)" || { echo "wait-for-components: docker compose config lists none of: $(COMPONENTS)" >&2; exit 1; }
	@bash -c 'source scripts/lib/common.sh && for c in $(STACK_COMPONENTS); do wait_for_container_running "$$c" || exit 1; done'

# The tests that run in a container, against the running stack (`make
# stack-up`). CI's first e2e shard runs test-containers. Each target stops at
# its first failure, and test-containers runs them in this order.
.PHONY: test-containers container-test-images test-agent-remediation-packaging test-topology-controller test-s3-sidecar test-dbt
test-containers: test-agent-remediation-packaging test-topology-controller test-s3-sidecar test-dbt

# Puts the two test images of docker-compose.yml's container-tests profile into
# the image store: built from this checkout, so an edit is what the tests run,
# or pulled when STACK_PULL_REGISTRY and STACK_PULL_TAG name the images job's.
container-test-images:
	@bash -c 'source scripts/lib/stack-images.sh && stack_group_images "$(CURDIR)" container-tests'

# agent-remediation/adapters/packaging shells out to the continuo-runtime CLI,
# which only agent-remediation's images install, so make test-go on the host
# skips this package's integration test. It runs here in agent-remediation's
# test image, which holds continuo-runtime, the Go toolchain and the source.
# docker-compose.yml has the command.
test-agent-remediation-packaging: container-test-images
	$(DOCKER_COMPOSE) --profile container-tests run --rm --no-deps agent-remediation-tests

# topology-controller's tests, in its test image. A test whose store does not
# answer fails instead of skipping (REQUIRE_TEST_DEPS in docker-compose.yml).
test-topology-controller: container-test-images
	$(DOCKER_COMPOSE) --profile container-tests run --rm --no-deps topology-controller-tests

# continuo's own s3-sidecar scripts (compile_extras, parse_rehearsal_check,
# overlay_unpacker), tested in the uv image with PyYAML,
# which compile_extras reads with the Python that runs dbt. The image's Python
# is the one s3-sidecar/Dockerfile runs: change the image tag below when that moves.
# The folder has no uv.lock, so the dependencies are named with --with.
test-s3-sidecar:
	docker run --rm -v "$(CURDIR)/s3-sidecar:/app" -w /app \
	  ghcr.io/astral-sh/uv:python3.14-bookworm-slim \
	  sh -c "uv run --with pyyaml --with pytest pytest tests/ -v"

# Every test under dbt/tests, unit and integration: the compile and S3 upload
# round trip, the partial-parse rehearsal, continuo-dbt's full refresh against
# Postgres and its run with a fake dbt, and the read-only projects mount. It
# names the folder, not a file, so a new test module runs too.
test-dbt:
	docker exec \
	  -e AWS_ACCESS_KEY_ID=minioadmin \
	  -e AWS_SECRET_ACCESS_KEY=minioadmin \
	  -e AWS_DEFAULT_REGION=us-east-1 \
	  -e S3_ENDPOINT_URL=http://minio:9000 \
	  -e S3_BUCKET=continuo \
	  dbt-compile-and-load \
	  uv run --with pytest pytest tests/ -v

# Builds topology-controller's test image alone and runs its tests, starting
# the Redis and the MinIO they need when no stack runs.
.PHONY: test-topology
test-topology:
	DOCKER_BUILDKIT=1 $(DOCKER_COMPOSE) --profile container-tests run --rm --build topology-controller-tests

# Fast gates that need no running stack. CI runs this target verbatim (a single
# `make guards` step), so a gate added here reaches CI automatically;
# check-ci-alignment.sh fails CI if the workflow ever re-inlines one of these
# lines instead.
#
# docker-disk-check.sh comes first: a gate that starts a container fails on a
# full Docker disk with an error far from the cause. 5 GB leaves room for the
# largest image a gate pulls, Prometheus (0.4 GB), and for the containers.
#
# The check scripts:
# - check-component-names: no tracked file outside immutable history (Flyway
#   migrations, the chart changelog, the release notes, the superpowers docs and
#   the NOTES.txt upgrade warnings) may name a retired component in a form that is
#   not an ordinary word: its database, outbox table, environment variables,
#   address, image, compose service, consumer groups or test identifiers. Its
#   _test.sh runs the guard against throwaway fixture repositories: every
#   retired form fails it (status 1, naming the file), history and ordinary
#   prose pass, and so does this repository.
# - check-dead-go: no Go function may be unreachable from every component main
#   (deadcode, see scripts/check-dead-go.sh). golangci-lint's `unused` skips
#   exported names and counts test callers, so it cannot see these.
# - check-ci-alignment: ci-sharded.yml must call shared scripts / Make targets,
#   never re-implement build/run/wait logic (or these guards) inline. Its
#   _test.sh runs it against fixture workflows.
# - check-stack-images: docker-bake.hcl, which setup.sh and ci-sharded's
#   images job build the stack's images from, must build every image
#   docker-compose.yml builds, under the name compose gives it, with one local
#   tag per target, and in the registry under <target>-<tag> with a registry
#   cache and the run's label, every service of the profile container-tests
#   must be in the bake group of that name on the same terms, every image
#   scripts/lib/registry.sh pushes by name must be one it builds, and every
#   image setup.sh or
#   provision-k8s-test-env.sh loads into kind must be one their group (e2e,
#   provision) builds, and the chart group, whose images ci-sharded's install
#   job installs, must be the images deploy.yml publishes, each built from the
#   same Dockerfile and folder. Its _test.sh runs it against fixture
#   repositories; it also holds the provision group, which
#   provision-k8s-test-env.sh builds, to those images. stack-images_test.sh
#   runs the three modes of scripts/lib/stack-images.sh against a stub docker:
#   build (BUILD_BATCH targets per bake run, base images first, then compose
#   builds what a compose profile adds), pull from the images job's registry
#   (up to five tries for a pull that fails with an error a later try can get
#   past),
#   and SKIP_IMAGE_BUILD=1 (both refuse a profile service the bake file does
#   not build), and the same three for one group's images alone. Both need docker
#   with buildx and compose, and jq.
# - lib/registry-errors_test.sh runs scripts/lib/registry-errors.sh, the one rule
#   on which errors of an image registry are worth another try, on the error
#   texts docker and buildx printed in CI runs, and the loop that tries a command
#   again: which errors it tries again, up to which limit, and what of the
#   command's output reaches the caller.
# - check-kubeconfig-export: setup.sh must not reach a kubectl call without
#   exporting the kind cluster's kubeconfig. Only `kind create cluster` writes
#   that context, so an export left inside the create-only branch strands the
#   reuse path — a runner holding a cluster whose context is gone then fails
#   minutes later with a connection-refused far from the cause.
# - check-release-tag-trigger: release.yml's tag glob must not claim another
#   workflow's tag family, which would run the product release workflow on a
#   tag that has no release images behind it. Its _test.sh runs it against
#   fixture workflow folders: overlapping, too narrow and inline-array globs
#   fail, and image tags under jobs: are not read as triggers.
# - check-validation-image-pin: the hand-maintained continuo-python-runtime
#   image tag must not drift between the Makefile, scripts/lib/registry.sh
#   (which pushes it to the local registry kind pulls from), docker-compose's
#   execution-controller and worker, the e2e worker Deployment, the guide on
#   contracts (docs/contracts.md), the execution-controller Go test fixtures,
#   and the chart's rendered default; its _test.sh runs it against fixture
#   trees.
# - lib/registry_test.sh runs scripts/lib/registry.sh, the local registry the
#   setup and e2e scripts push every Job image to, with stub docker, kind and
#   curl: the registry and kind wiring, the digest read from the registry, the
#   record of every image, the content tags of the python fixture images and
#   the pull of every recorded image onto each kind node.
# - lib/warehouse-engine_test.sh runs scripts/lib/warehouse-engine.sh, which
#   gives the setup and e2e scripts the stack's warehouse engine and port: the
#   caller's engine, else the env file's, else postgres, an unknown one refused,
#   and what setup writes into the env file.
# - lib/common_test.sh runs scripts/lib/common.sh, the helpers the setup and
#   e2e scripts share, with stub docker and curl: each helper is defined, and
#   the waits retry the given probe, fail when it never answers and stop at its
#   first success; wait_for_endpoints names each endpoint that did not answer.
# - tests/e2e/warehouse-logins_test.sh runs the script that gives each e2e
#   project its warehouse logins, with stub docker and kubectl: a projects file
#   it cannot honour is refused before any SQL, naming the fault, and each
#   project gets its two logins, the reads its line names and no others.
# - worker-pki_test.sh runs the script that writes the local worker PKI, with a
#   stub kubectl: the files and tokens it writes, those it keeps, and that only
#   the user who ran it can read the keys and the tokens.
# - check-agent-remediation-runtime-pin: the continuo-python-runtime PyPI pin
#   in agent-remediation's Dockerfiles (the CLI it packages proposed fixes with)
#   must equal the X.Y.Z continuo targets, so a lagging pin cannot reject node
#   kinds the current runtime accepts and kill valid repairs before their release check.
#   Its _test.sh runs it against fixture trees: a pin ahead of, behind or split
#   from the target fails, and so does a Dockerfile that drops the pin.
# - check-standalone-modules: a Go module that a production image builds
#   outside go.work (pkg) must build in module mode with a
#   read-only go.sum. Inside the workspace go.work.sum papers over a stale
#   module go.sum, so the gap otherwise surfaces only as a failed image build
#   in the deploy workflow on main, which skips the deploy job. Its _test.sh
#   runs it against throwaway repositories: a missing go.sum entry fails, and
#   so does a standalone build context MODULES does not list.
# - check-go-build: every Go module (each tracked go.mod, the go.work
#   members with the workspace, the others with GOWORK=off) must pass
#   `go build ./...`, which reads no _test.go file. go vet and golangci-lint load
#   the test files, so a non-test file that uses a name only a _test.go file
#   declares passes them and fails govulncheck in CI. The failure names the
#   module and prints the compiler error. Its _test.sh runs it against
#   throwaway repositories with the real go toolchain: such a file fails, the
#   same module with the name in a non-test file passes.
# - check-workflows: actionlint, pinned in the script and run with go run,
#   finds nothing in .github/workflows (expressions, the needs graph, runner
#   labels, action inputs, and each run: block through shellcheck when it is
#   installed). Its _test.sh runs it against fixture workflows: a wrong one
#   fails, naming the file and line, and a correct one passes.
# - check-generated-streams: every file gen-streams writes from
#   pkg/streams/contract.yaml (Go, Python and TypeScript) must equal what the
#   generator produces from the contract, so a contract edit cannot land
#   without its regenerated bindings. It leaves the tree as it found it.
# - gen-node-telemetry -check: pkg/nodetelemetry/names.gen.go must equal what
#   the generator writes from the span list, pkg/nodetelemetry/spans.yaml, so an
#   edit of the list cannot land without its Go names. The generator refuses a
#   list with a name OpenTelemetry gives to SQL text or to a printed message, so
#   such a list fails here too. It writes nothing.
#
# install-test/changelog-check_test.sh runs the chart's CHANGELOG gate
# (changelog-check.sh, which install-test.yml runs on every chart PR) against
# fixture repositories: an entry belongs under [Unreleased], a line added
# under a released version fails unless the diff is that version's release
# cut, and a merge of main after a cut cannot slip a bullet under it.
# install-test/check-datastore-images-anon-pullable_test.sh runs the step of
# install-test.yml that checks every datastore image pulls without a login,
# against a stub helm and docker: a datastore image that cannot be pulled
# fails it, and one of continuo's own component images is out of its scope.
# install-test/load-chart-images_test.sh runs the step of ci-sharded.yml that
# loads the run's images into the install test's kind cluster, against a stub
# docker and kind: every image a release publishes that a render of the chart
# names is loaded, pulled from the images job or built, and a missing one fails
# it with nothing loaded.
# release/open-site-bump-pr_test.sh runs the script that opens the site's
# chart-pin pull request against a local bare repository and a stub gh: the
# one-line edit, the branch, the commit's sign-off and trailers, the pull
# request, and the failures that push nothing.
# release/wait-for-image-publish_test.sh runs the step of release.yml that waits
# for deploy.yml to publish a tag's images against a stub gh, and checks that a
# CHANGELOG-only release cut publishes them.
# release/pin-image-digests_test.sh runs the step of release.yml that records
# the digest of every continuo image in the chart it publishes, against a stub
# docker and a copy of the chart: the record, the chart naming each image by the
# digest recorded for the tag it renders and by tag at any other, a missing
# image or a malformed digest that records nothing, and continuo-images.txt
# naming exactly the images deploy.yml's build-publish matrix publishes.
# release/check-chart-digests_test.sh runs the step of release.yml that refuses
# to push a chart naming a continuo image without its digest, against packaged
# copies of the chart: a complete record passes, and an image or an engine's
# runtime image the record lacks fails, named.
# release/mirror-quickstart-images_test.sh runs the script the
# mirror-quickstart-images workflow uses to copy the MinIO server and client
# images into continuo's ghcr namespace, against a stub docker: both images are
# copied at their source tag, a missing source copies nothing, and a
# single-architecture copy fails.
# check-dead-go_test.sh runs check-dead-go.sh with a stub go and deadcode: a
# deadcode built by another Go is never used, and DEADCODE overrides the choice.
# test-go-env_test.sh runs test-deps-up and test-go with a stub compose, go and
# port probe: the host ports reach compose and the tests, test-deps-up chooses
# them when no port is named (free ones, in the same run as the tests that read
# them) and remembers them for later runs, a stack of the worktree is reused, a
# named port wins, no free port fails before anything starts, PKGS, RUN and
# SKIP_DEPS narrow a run, each one-shot job is rebuilt, and nothing starts on a
# nearly full Docker disk.
# test-integration-targets_test.sh runs every Go component's test-integration
# target with a stub go: it runs every package with -tags integration, and one
# package at a time where test-go does; where a test needs a live dependency, it
# fails without that dependency and never repeats a cached pass; and
# run-controller's stops at a database that holds rows.
# pick-test-ports_test.sh runs the script that chooses those ports with a stub
# probe and compose: the defaults, else the ports remembered, else an offset of
# the defaults that the worktree's name gives, each set whole; a named port is
# kept; and the probe itself sees a real listener.
# flake-check_test.sh runs flake-check.sh --list in a throwaway repository: it
# picks the packages of every changed Go file, committed, uncommitted or new,
# in their modules (a deleted file's too, while its package remains), leaves
# out tests/e2e, deleted packages and packages that build only with tags, keeps
# the caller's database settings from the tests, and fails on a base that does
# not exist and on a package go list cannot read.
# ci-targets_test.sh runs the targets ci-sharded.yml calls with stub compose,
# docker and go: go-test-groups covers every component in exactly one group,
# wait-for-components waits for exactly the stack's component containers, and
# test-containers gets the test images and runs each container test, and e2e
# runs the suite in the e2e runner.
# pr-title-type_test.sh and sync-pr-type-labels_test.sh run the title-to-label
# mapping that the pr-title check and the pr-labels workflow share: which
# titles are accepted and which labels each yields, and (against a stub gh)
# the add and remove calls that keep a pull request's type labels equal to its
# title.
# ci-failed-tests_test.sh runs ci-failed-tests.sh, which prints why one GitHub
# Actions job failed, against a stub gh that answers the logs API and the jobs
# API (the script's own --jq filter applied by jq): a job id, and a job URL
# read on its own host and repository; the log's timestamps, colour codes and
# first-line byte order mark stripped; a multiline assertion kept whole, the
# lines that are no failure left out, and no failed step printed, also with no
# temporary file to be made. A log with no Go test failure, a build error that
# names "Error:" included (status 1), prints the failed (or cancelled) step,
# then up to 30 lines before its first ##[error] line after its opening line,
# and that line, nothing after it. The window ends at that line, not at the
# ##[error] of a step before it, in the second it starts (one that ran entirely
# in that second included, "Set up job" and skipped steps not counted), nor at
# that of a step after it, in the second it ends (counted from the jobs API,
# also when the failed step wrote none, or ran in one second between two
# others), nor at one stamped, to the second, after it ended. A failed post
# step, a step with no opening line (bounded by its end too), a start in
# another form, a job whose steps cannot be read or report no failure, a log
# with no ##[error] line, a long log and a line that is not valid UTF-8 each
# get their own case, and a message gh writes beside a good answer stays out
# of the step's name. A log that cannot be read (its error body and error
# output printed, or the body alone with no temporary file) and an argument
# that names no job give status 2.
# wait-for-pr_test.sh runs wait-for-pr.sh, the wait on a pull request's checks
# and new review comments, against a stub gh that prints gh's hint on every
# call: green, red and pending checks, green checks that wait for every
# required check (ci-sharded by default) and for GitHub to report the pull
# request mergeable, a conflicting pull request (which reports a comment
# first), a comment already there on the first poll with no handled file, a
# merged or closed pull request, each kind of new comment, an approval and a
# handled id that are not reported, a comment that lands as the checks end,
# retried and exhausted gh failures, and no hint text in the output.
# wait-for-dev-deploy_test.sh runs wait-for-dev-deploy.sh, the wait until dev
# runs a continuo commit, against a stub gh that answers continuo-infra's
# deploy runs (applying --limit and --status), the attempts a re-run
# replaced, the runs and jobs of continuo's own deploy workflow, and GitHub's
# compare API from a list of commits, and prints gh's hint on every call: a
# deploy of the commit, or of a later commit that
# includes it, that succeeds (a short sha too, and older than the 30 runs
# created last); a successful deploy of an earlier commit, before or after
# the commit's own and by a re-run too, that ends nothing and is named in the
# waiting line; a failed deploy of an earlier commit, which ends nothing; a
# failed deploy (failure, timed_out, startup_failure), which still waits for
# a later deploy that includes the commit and is running, but not for a
# running deploy of an earlier commit; a failed deploy of a later commit,
# which leaves dev on the commit; a skipped deploy; the newer of a failed and
# a skipped deploy deciding; failed image jobs of the commit, named, which end
# the wait while other jobs still run, but not while the deploy workflow of a
# later commit can still start a deploy; a cancelled deploy workflow, which
# ends the wait only when an image job had failed before; a run that only
# publishes images, which decides nothing; a cancelled deploy,
# which waits and names it; a run whose title names no full sha, left out; a deployed sha GitHub does not
# know, which includes nothing; a run with no start time, which starts when
# it was created; an earlier successful attempt of a re-run run, counted at
# the time it started on every poll, and GitHub asked once for each attempt,
# one it does not hold too; a waiting line printed once per change; GitHub
# asked once per commit whether it includes the commit; the timeout, in
# minutes (with or without an m) and in seconds, which ends the pause between
# polls, while a failed call is still retried after its pause, past the
# timeout and at a timeout of 0 too; retried and exhausted gh failures, the
# count of failures in a row reset by a call that works, and no hint text in
# the output; a sha that is no commit of continuo; and the usage errors.
# The scripts ci-sharded.yml runs, each against stub commands:
# ci-disk-usage_test.sh (the disk report of each CI stage),
# run-with-deadline_test.sh (the deadline that kills every process a step
# started), ci-configure-docker_test.sh (the runner's Docker data folder and
# image store) and install-host-tools_test.sh (kubectl at the kind cluster's
# version, which every tracked mention of the kind node image must name).
# docker-disk-check_test.sh runs the check of the free space on Docker's disk
# against a stub docker: which free space passes, what the failure says, that
# it removes nothing, and that setup.sh and this target run it first.
# lint-go_test.sh runs lint-go.sh against a fixture repository with stub go
# and golangci-lint: the linter is the binary `go tool -n` names in
# tools/golangci-lint, resolved once with GOWORK=off and never taken from PATH;
# it runs with GOTOOLCHAIN set to the Go version go.work names (its toolchain
# line, else its go line, indented or not; 1.26 means go1.26.0), a caller's
# GOTOOLCHAIN gives way to it, cli lints with the workspace off and every other
# module with it on, and a tool module that does not build, a go.work that
# names no Go version or a Go version that cannot start fails before linting.
# lint-go-tagged-files_test.sh, unlike lint-go_test.sh, uses no stub: it runs
# lint-go.sh with the real Go toolchain, golangci-lint and .golangci.yml on a
# throwaway module: a finding in a //go:build integration
# test file fails the lint, and the module passes once it is gone. It builds
# golangci-lint into Go's build cache, where lint-go.sh finds it next.
# security-scan_test.sh runs the vulnerability scan over a one-module fixture
# with stub go, govulncheck and uv: a SARIF report whose rebase failed is
# deleted from the upload, a rebased one is kept, neither changes the scan's
# exit status, and a missing uv fails before the scan.
# e2e-shards_test.sh runs the planner that splits the e2e suite into shards,
# and its refresh verdict: whether a run's times should replace the committed
# ones. refresh-e2e-durations_test.sh runs the script the e2e-durations
# workflow runs, against a stub gh and go and a local bare repository: a
# balanced plan pushes nothing, a drifted one pushes one signed-off commit and
# opens the pull request with the App's token, an open refresh pull request is
# left alone, and a missing token, green run or shard artifact fails.
# ci-expire-images_test.sh runs the expiry of old image versions against a
# stub gh: by age, tagged versions kept with --untagged-only, an
# organization's package under orgs/, an already deleted version tolerated,
# any other failed delete reported, and an owner gh cannot read refused.
# ci-push-images_test.sh runs the build and push of every image CI and the deploy
# publish, against a stub docker: a push refused for a layer the registry does not
# know yet, and a build that does not find its base image yet, are tried again,
# up to a limit, and any other failure is not.
# The scripts deploy.yml publishes an image with, each against a stub docker:
# deploy/push-image_test.sh (the whole build command: tags, both platforms,
# build arguments, build cache and provenance; and the digest it gives) and
# deploy/read-pushed-image_test.sh (the reads of an image just pushed: one
# found at once, at the third try and never, one that lacks a platform, and a
# tag that still names an earlier push).
# ci-sharded-gate_test.sh runs the pass rule of ci-sharded's final job: every
# job succeeded, or on a docs-only pull request changes and checks succeeded
# and the rest was skipped; anything else fails, and so does a NEEDS that holds
# no jobs.
# check-example-alert-rules.sh runs promtool, from the pinned Prometheus image,
# over the example alert rules of deploy/OBSERVABILITY.md and the unit tests in
# scripts/example-alert-rules/ (WorkerOffline fires after 2 minutes, not before).
#
# The tests cover the Go modules no other test target reaches: pkg (the
# cross-cutting static guards, among them pkg/deploycheck's TestNoRetiredNames,
# which fails on a name retired-names.yaml lists in any tracked file, and
# TestOneSentencePerLine, which fails on a line that starts a second sentence
# (a table row aside) in a file that declares "One sentence per line",
# TestEveryArchPackFileDeclaresOneSentencePerLine, which fails on a file of
# docs/arch that does not declare it, and
# TestDocumentsNameOnlyTestsThatExist, which fails on a test name in a
# Markdown or YAML file or a Makefile that no test file declares) and
# tests/e2e/stub-llm (the canned model the remediation e2e scenarios read as
# an LLM's answers, whose tests run against the real contract fixtures on
# disk), tests/e2e/stub-otlp (the receiver of the spans the workers export) and
# tests/e2e/worker-proxy (the forward proxy between the worker in kind and
# execution-controller). GOWORK=off because the last three sit under a go.work
# member but are modules of their own. pkg/lifecycle also runs a second
# time under -race: its concurrency invariants (Go/Shutdown,
# RegisterShutdownHandler/Shutdown racing on the shared handler slice) are only
# checked by the race detector, not by a plain pass/fail test run.
#
# The proto diffs pin the vendored copies to the canonical contracts. ui's
# @grpc/proto-loader reads its copies at boot, so drift silently drops fields
# on the wire instead of failing any build; cli generates its catalog
# stubs from its own copy, so drift there ships a client built from another
# contract. cli generates its run stubs from its own copy of run.proto, so
# drift there ships a client built from another contract. cli's release.proto
# differs from release-controller's only in its go_package line.
.PHONY: guards
guards:
	bash scripts/docker-disk-check.sh 5
	bash scripts/check-component-names.sh
	bash scripts/check-component-names_test.sh
	bash scripts/check-dead-go.sh
	bash scripts/check-dead-go_test.sh
	bash scripts/test-go-env_test.sh
	bash scripts/test-integration-targets_test.sh
	bash scripts/pick-test-ports_test.sh
	bash scripts/flake-check_test.sh
	bash scripts/check-ci-alignment.sh
	bash scripts/check-ci-alignment_test.sh
	bash scripts/check-kubeconfig-export.sh
	bash scripts/check-release-tag-trigger.sh
	bash scripts/check-release-tag-trigger_test.sh
	bash scripts/check-validation-image-pin.sh
	bash scripts/check-validation-image-pin_test.sh
	bash scripts/lib/registry_test.sh
	bash scripts/lib/warehouse-engine_test.sh
	bash scripts/lib/kindnet_test.sh
	bash scripts/lib/registry-errors_test.sh
	bash scripts/lib/stack-images_test.sh
	bash scripts/check-stack-images.sh
	bash scripts/check-stack-images_test.sh
	bash scripts/lib/common_test.sh
	bash tests/e2e/warehouse-logins_test.sh
	bash scripts/worker-pki_test.sh
	bash scripts/check-python-kind-parity.sh
	bash scripts/check-agent-remediation-runtime-pin.sh
	bash scripts/check-agent-remediation-runtime-pin_test.sh
	bash scripts/check-retired-node-kind.sh
	bash scripts/check-standalone-modules.sh
	bash scripts/check-standalone-modules_test.sh
	bash scripts/check-go-build.sh
	bash scripts/check-go-build_test.sh
	bash scripts/check-generated-streams.sh
	go run ./pkg/nodetelemetry/cmd/gen-node-telemetry -check pkg/nodetelemetry/spans.yaml pkg/nodetelemetry/names.gen.go
	bash scripts/check-workflows.sh
	bash scripts/check-workflows_test.sh
	bash scripts/check-read-retention.sh
	bash scripts/check-read-retention_test.sh
	bash scripts/ensure-dev-env_test.sh
	bash scripts/deploy/last-deployed-commit_test.sh
	bash scripts/deploy/push-image_test.sh
	bash scripts/deploy/read-pushed-image_test.sh
	bash scripts/install-test/changelog-check_test.sh
	bash scripts/install-test/check-datastore-images-anon-pullable_test.sh
	bash scripts/install-test/load-chart-images_test.sh
	bash scripts/release/open-site-bump-pr_test.sh
	bash scripts/release/wait-for-image-publish_test.sh
	bash scripts/release/pin-image-digests_test.sh
	bash scripts/release/check-chart-digests_test.sh
	bash scripts/release/mirror-quickstart-images_test.sh
	bash scripts/pr-title-type_test.sh
	bash scripts/sync-pr-type-labels_test.sh
	bash scripts/ci-failed-tests_test.sh
	bash scripts/wait-for-pr_test.sh
	bash scripts/wait-for-dev-deploy_test.sh
	bash scripts/ci-disk-usage_test.sh
	bash scripts/docker-disk-check_test.sh
	bash scripts/run-with-deadline_test.sh
	bash scripts/ci-configure-docker_test.sh
	bash scripts/install-host-tools_test.sh
	bash scripts/ci-targets_test.sh
	bash scripts/sarif-rebase_test.sh
	bash scripts/security-scan_test.sh
	bash scripts/lint-go_test.sh
	bash scripts/lint-go-tagged-files_test.sh
	bash scripts/e2e-shards_test.sh
	bash scripts/refresh-e2e-durations_test.sh
	bash scripts/ci-sharded-gate_test.sh
	bash scripts/ci-expire-images_test.sh
	bash scripts/ci-push-images_test.sh
	bash scripts/check-example-alert-rules.sh
	cd pkg && go test ./...
	cd pkg && go test -race ./lifecycle/...
	cd tests/e2e/stub-llm && GOWORK=off go test ./...
	cd tests/e2e/stub-otlp && GOWORK=off go test ./...
	cd tests/e2e/worker-proxy && GOWORK=off go test ./...
	diff agent-remediation/proto/remediation/v1/remediation.proto ui/proto/remediation/v1/remediation.proto
	diff agent-chat/proto/agentchat/v1/agentchat.proto ui/proto/agentchat/v1/agentchat.proto
	diff catalog/proto/catalog/v1/catalog.proto ui/proto/catalog/v1/catalog.proto
	diff catalog/proto/catalog/v1/catalog.proto cli/proto/catalog/v1/catalog.proto
	diff run-controller/proto/run/v1/run.proto ui/proto/run.proto
	diff run-controller/proto/run/v1/run.proto cli/proto/run/v1/run.proto
	diff execution-controller/proto/execution/v1/execution.proto ui/proto/execution/v1/execution.proto
	cmp run-controller/proto/run/v1/run.pb.go cli/proto/run/v1/run.pb.go
	cmp run-controller/proto/run/v1/run_grpc.pb.go cli/proto/run/v1/run_grpc.pb.go
	test "$$(grep -v '^option go_package' release-controller/proto/release/v1/release.proto)" = "$$(grep -v '^option go_package' cli/proto/release/v1/release.proto)"
	test "$$(grep -v '^option go_package' execution-controller/proto/execution/v1/execution.proto)" = "$$(grep -v '^option go_package' cli/proto/execution/v1/execution.proto)"
	test "$$(grep -v '^option go_package' agent-remediation/proto/remediation/v1/remediation.proto)" = "$$(grep -v '^option go_package' cli/proto/remediation/v1/remediation.proto)"

.PHONY: stack-up
stack-up:
	bash scripts/setup.sh

.PHONY: e2e
e2e:
	bash tests/e2e/start-components.sh
	$(DOCKER_COMPOSE) up -d ui
	bash -c 'source scripts/lib/common.sh && wait_for_http_host http://localhost:8090/api/schedules'
	bash tests/e2e/deploy-worker.sh
	docker exec e2e-runner go test -v -count=1 -timeout 172m /app/tests/e2e/...
	bash tests/e2e/cleanup-worker.sh

# The identity test: compares the empty tables a release check builds with the
# tables a production run creates (tests/empty-table-identity/README.md), on the
# warehouse engine ENGINE names: postgres, trino or duckdb. It starts what the
# engine needs of docker-compose.yml and leaves it running; make test-deps-down
# stops it.
.PHONY: test-empty-table-identity
test-empty-table-identity:
	@case "$(ENGINE)" in postgres|trino|duckdb) ;; *) echo "ENGINE must be postgres, trino or duckdb, got '$(ENGINE)'"; exit 2;; esac
	DOCKER_BUILDKIT=1 docker build -t continuo-dbt:latest -f execution-controller/Dockerfile.continuo-dbt .
	$(DOCKER_COMPOSE) run --rm --build empty-table-identity-$(ENGINE)

# Runs CI's checks locally, one after another, on one stack: what the ci-sharded
# workflow's jobs run at the same time (its trino-seed-load and
# empty-table-identity jobs and the topology-controller production image build
# aside).
.PHONY: ci
ci: guards test-go test-ui stack-up wait-for-components test-containers e2e