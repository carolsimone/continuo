# Contributing to continuo

Thanks for your interest. continuo is maintained by one person, so please read this
before opening a large pull request — it will save us both time.

## Before you start

For anything beyond a bug fix or a docs correction, **open an issue first** and describe
what you want to change. continuo has strong architectural conventions (below), and a
pull request that cuts across them is painful to land no matter how good the code is.

## Licensing and sign-off

continuo is licensed under the Apache License 2.0. Contributions are accepted under the
same license.

We use the [Developer Certificate of Origin](DCO) — a short statement that you wrote the
code, or otherwise have the right to submit it. You agree to it by adding a sign-off line
to each commit:

```
Signed-off-by: Your Name <your.email@example.com>
```

`git commit -s` adds this for you. To sign off a branch you already wrote:

```bash
git rebase --signoff origin/main
git push --force-with-lease
```

A CI check enforces this on every pull request. There is no separate agreement to sign.

We do **not** use per-file license headers. The root `LICENSE` covers the whole
repository; please do not add headers to new files.

## Development setup

Prerequisites: Docker (or [colima](https://github.com/abiosoft/colima)) with buildx, `kind`,
`kubectl`, `jq`, Helm 3.14+, Go 1.25+, Node 20, and [uv](https://docs.astral.sh/uv/) for the
Python components and for the scripts under `scripts/`.

The Python version is written in the repository, not taken from your machine. Each
Python component's `pyproject.toml` names one minor version (`requires-python =
"==3.14.*"`), and its Dockerfile starts `FROM python:` that same version; `make guards`
fails until both agree. Run a script under `scripts/` as
`uv run --project scripts scripts/<path>.py`, never with a bare `python3`: uv takes the
version and PyYAML from `scripts/pyproject.toml`, and downloads that Python once when your
machine has none.

```bash
# Bring up the whole stack
bash scripts/setup.sh
```

`scripts/setup.sh` creates a `kind` cluster, builds every image of the stack (the shared
base image `continuo-base` included) from `docker-bake.hcl`, and writes the
kubeconfig into `kubeconfig/`, which docker-compose mounts into the containers that
call the Kubernetes API. It also runs
`scripts/ensure-dev-env.sh`, which generates a throwaway `.env` — **no real credentials
are needed for local development**, and none should ever be committed. The `.env`
holds, among others, the stack's install key (`OBJECT_ENCRYPTION_KEY`, a random key
of 32 bytes for each stack), which execution-controller, remediation,
agent-remediation, topology-controller and the dbt baseline loader need to start:
the tenants' files the stack stores open only with it, so a deleted `.env` leaves
them unreadable until the baseline is loaded and each project released again. The
script never replaces a key the `.env` already holds.

`scripts/setup.sh`, `make test-deps-up` and `make guards` first check the free space on
Docker's disk (`scripts/docker-disk-check.sh <min GB>`; each names its own minimum). On
macOS that is the disk of the virtual machine Docker runs in, not the Mac's. With less
free, the command stops before it starts anything and prints the free space, the minimum,
what Docker could free and the commands that free it. The check removes nothing itself.

Every component of the stack runs from its production image (`Dockerfile.prod`, `ui/Dockerfile`
for `ui`), as in an install. After a change to a component's code, build its image again and start it:

```bash
docker compose up -d --build run-controller
```

With the stack up, `make test-containers` runs every test that CI runs in containers:
agent-remediation's packaging test, topology-controller, s3-sidecar and dbt. The first two
run in test images of their own (`agent-remediation/Dockerfile.dev` and
`topology-controller/Dockerfile.dev`, the `container-tests` profile of
`docker-compose.yml`), which the target builds first. `make test-topology-controller` runs
topology-controller's tests alone, against the stack's Redis and MinIO, and a test whose
store does not answer fails there instead of skipping (`REQUIRE_TEST_DEPS=1`).

`make test-empty-table-identity ENGINE=<postgres|trino|duckdb>` compares the empty tables a
release check builds with the tables a production run creates, on that warehouse engine
(`tests/empty-table-identity/README.md`). It needs no stack: it starts what the engine needs.

The Go tests run on the host. `make test-go` covers every component and `make test-go
COMPONENT=pkg` one of them. Both first run `make test-deps-up`, which starts Postgres,
Neo4j, Redis and MinIO, rebuilds the one-shot jobs that migrate them and create the Redis
streams, and runs those jobs and the one that creates MinIO's buckets. A test reaches MinIO
at `MINIO_TEST_ENDPOINT`, which `make test-go` sets and only tests read. On macOS every Go command `make` runs, and `scripts/lint-go.sh`,
`scripts/check-dead-go.sh` and `scripts/check-go-build.sh`, builds without cgo (`CGO_ENABLED=0`, as every image does), so a
C toolchain that cannot link does not stop them; set `CGO_ENABLED` yourself to override it.
On macOS `make` also sets `TESTCONTAINERS_RYUK_DISABLED=true`, because the testcontainers
reaper (Ryuk) dies as it starts under colima; set the variable yourself to override it.

Several worktrees can run their stacks side by side. With no port named, `make
test-deps-up` (and `make test-go`, which runs it, and `make test-empty-table-identity`) picks free host ports for Postgres,
Redis, Neo4j and MinIO itself: the ports `.test-ports` remembers, else the defaults (5432, 6379,
7687, 7474, 9000 and 9001), else the defaults moved by an offset that the worktree's directory name
gives, until all six are free. A port is free when nothing listens on it, or when this
worktree's own stack publishes it, so a stack that already runs is reused. The command
prints the ports it chose in one line, such as `test ports: PG_HOST_PORT=5432 …`.

It writes them to `.test-ports` (not tracked), so every later make in the worktree uses
them with no ports named, for example `make test-go SKIP_DEPS=1`. Delete the file to
choose again.

To name the ports yourself, set them on the command line or in the environment. A named
port is used as it is and never checked for use, no other port takes its number, and two
ports named alike fail. A `COMPOSE_PROJECT_NAME` set there too is the project whose stack
is reused:

```bash
make test-go COMPONENT=pkg PG_HOST_PORT=25432 REDIS_HOST_PORT=26379 \
  NEO4J_HOST_PORT=27687 NEO4J_HTTP_HOST_PORT=27474 MINIO_HOST_PORT=29000 \
  MINIO_CONSOLE_HOST_PORT=29001
```

Each worktree's compose project is named after its directory, so the stacks share
nothing else. Never point tests at another worktree's database: a migration it does not
know about fails its next Flyway validation.

To run some packages or tests of a component, against dependencies that are already up:

```bash
make test-go COMPONENT=execution-controller PKGS='./adapters/postgres ./adapters/metrics' \
  RUN='WorkerConnections' SKIP_DEPS=1
```

`PKGS` names the packages of each component in `COMPONENT` (default `./...`), `RUN` the
tests (`go test -run`, passed as written, so `RUN='^TestA$'` picks one test), and
`SKIP_DEPS=1` skips `make test-deps-up`.

Before you push, `make flake-check` runs every Go package your branch changes 50 times
under the race detector, to find a test that fails only now and then. It compares with
`origin/main` (`BASE=` names another ref), counts uncommitted and new files too, and
skips `tests/e2e`. A deleted file counts for the package that still holds others. It runs
no `-tags integration` test, and skips a package that holds only such tests; `make test-go`
runs those once. The tests get none of your shell's database settings (`POSTGRES_*`,
`REDIS_*`, `NEO4J_*`), so a test that needs a database skips instead of writing to a
running stack. `COUNT=` sets the number of runs. A base that does not exist (an unfetched
`origin/main`), and a package `go list` cannot read, fail the run.

A test that needs a container of its own starts it with `testcontainer.Start`
(`pkg/testdeps/testcontainer`), which starts it again when another program took the port
Docker chose for it.

On macOS `make` turns the testcontainers reaper (Ryuk) off, so only the tests remove the
containers they start. Tests terminate them, even when they fail, but a run that is killed
or times out leaves them running. This removes them, along with those of any test run still in progress:

```bash
docker ps -aq --filter label=org.testcontainers=true | xargs -r docker rm -f
```

For the end-to-end suite, see [tests/e2e/README.md](tests/e2e/README.md).

## Architecture conventions

These are enforced by tests, not just by review. [AGENTS.md](AGENTS.md) has the full set;
these are the ones that most often trip people up:

- **Clean Architecture boundaries.** Domain code must not know about Postgres, Redis,
  gRPC, Kubernetes, or S3 — those belong in `adapters/`. Application code depends on
  ports, never on a concrete adapter. `TestServiceHandlersDoNotImportAdapters` in
  `pkg/streams/handler_imports_test.go` fails the build otherwise.
- **Port ownership.** Domain repository ports live in `<component>/domain/repository`;
  technical ports live in `<component>/service/ports`. Adapters *implement* ports and never
  declare them.
- **Stream names are generated, never inlined.** Every Redis stream and consumer group is
  declared in `pkg/streams/contract.yaml`. Add yours there, run
  `go generate ./pkg/streams/...`, and commit the regenerated files. Writing
  `"task.dispatch:v1"` as a literal anywhere — including in tests — fails CI.
- **Shared logic goes in `pkg/`.** Component-specific logic stays in the owning component.
- **Python components use the standard `logging` module**, never `print`, except for
  machine-parsed stdout protocols.
- **Docs are part of the change.** If your pull request alters what a component does,
  update its `<component>/AGENTS.md`, or the `docs/arch/` file it points to for that
  fact, and the matching files under `docs/arch/` (see `docs/arch/RULES.md`) in the
  same pull request.

## Before you open a pull request

```bash
scripts/lint-go.sh --ci     # go vet, staticcheck, gosec, over the integration test files too, with go.work's Go version and the golangci-lint version of tools/golangci-lint/go.mod
make security-scan          # govulncheck, gitleaks, Trivy
```

For `ui`: run the **full** `npm test` (tests live in both `src/client/` and
`tests/`, so a scoped run hides failures) and `npm run build`.

If you change the Helm chart under `deploy/continuo/`, you must also update
`deploy/continuo/values.schema.json`, add an entry to `deploy/continuo/CHANGELOG.md`
under `## [Unreleased]`, and pass `bash scripts/install-test/lint.sh`. CI enforces all
three.

Give the pull request a Conventional Commit title, `<type>[(<scope>)][!]: <summary>`,
for example `fix(run-controller): stop double-dispatching a retried task`. The type is one of
`feat`, `fix`, `refactor`, `docs`, `perf`, `ci`, `test`, `chore`, `build` or `security`,
and `!` marks a breaking change. A CI check fails any other title, and a workflow labels
the pull request from it and from the directories it changes, so there are no labels to
set by hand. [AGENTS.md](AGENTS.md) has the full mapping.

A pull request that changes only documentation (`docs/`, any `README.md` or `AGENTS.md`,
`CONTRIBUTING.md`) runs the guards, lint and the tests that need no stack, and skips the
Go tests, the e2e suite and the chart installs.

## What review looks for

Review judges what no test can check. The rules a reviewer applies to a diff are in
[CODING_STANDARDS.md](CODING_STANDARDS.md); each comes from a fix that only a late review caught.

## Code of conduct

Participation in this project is governed by our
[Code of Conduct](CODE_OF_CONDUCT.md).

## Reporting security issues

Please don't open a public issue — see [SECURITY.md](SECURITY.md).
