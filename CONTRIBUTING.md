# Contributing to Continuo

Thanks for your interest. Continuo is maintained by one person, so please read this
before opening a large pull request — it will save us both time.

## Before you start

For anything beyond a bug fix or a docs correction, **open an issue first** and describe
what you want to change. Continuo has strong architectural conventions (below), and a
pull request that cuts across them is painful to land no matter how good the code is.

## Licensing and sign-off

Continuo is licensed under the Apache License 2.0. Contributions are accepted under the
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
kubeconfig into the component directories that need Kubernetes API access. It also runs
`scripts/ensure-dev-env.sh`, which generates a throwaway `.env` — **no real credentials
are needed for local development**, and none should ever be committed.

Run a component's tests inside its container, for example:

```bash
docker exec topology-controller uv run pytest -v
```

With the stack up, `make test-containers` runs every test that CI runs inside the
stack's containers: agent-remediation's packaging test, topology-controller, s3-sidecar
and dbt.

The Go tests run on the host. `make test-go` covers every component and `make test-go
COMPONENT=pkg` one of them. Both first run `make test-deps-up`, which starts Postgres,
Neo4j and Redis, rebuilds the one-shot jobs that migrate them and create the Redis
streams, and runs those jobs.

Several worktrees can run their stacks side by side. With no port named, `make
test-deps-up` (and `make test-go`, which runs it) picks free host ports for Postgres,
Redis and Neo4j itself: the ports `.test-ports` remembers, else the defaults (5432, 6379,
7687 and 7474), else the defaults moved by an offset that the worktree's directory name
gives, until all four are free. A port is free when nothing listens on it, or when this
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
  NEO4J_HOST_PORT=27687 NEO4J_HTTP_HOST_PORT=27474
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

On macOS with colima, set `TESTCONTAINERS_RYUK_DISABLED=true`. Tests terminate the
containers they start, even when they fail, but a run that is killed or times out leaves
them running. This removes them, along with those of any test run still in progress:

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
  update its `<component>/AGENTS.md` and the matching files under `docs/arch/` (see
  `docs/arch/RULES.md`) in the same pull request.

## Before you open a pull request

```bash
scripts/lint-go.sh --ci     # go vet, staticcheck, gosec, with go.work's Go version and the golangci-lint version of tools/golangci-lint/go.mod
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
Go tests and the e2e suite.

## What review looks for

Review judges what no test can check. Each rule comes from a fix that only a late review
caught:

- **An identifier that changes is followed to every place it is a key.** When a change adds
  or replaces an identifier (an id, a tag, a digest, a name), list every place the old
  identifier is used as a key, a cache path, a storage path or a deduplication id, and say
  for each whether it must change too. An image tag, for example, also named the parse
  cache of that image.
- **A documented mode keeps working.** When a change alters what the chart renders or what a
  script does, list every mode the values comments and the docs describe (side-loaded
  images with an empty `global.imageRegistry`, bring-your-own datastores, a component
  turned off), and say for each whether its output still works. A published chart that
  named every image by digest, for example, broke side-loaded images, which have no
  registry digest.
- **A check says why it fails.** A script that refuses something prints the reason, and
  its test covers the case where what it looks for is absent and asserts that message.
  Under `set -euo pipefail`, a `grep` inside `$(…)` that matches nothing ends the script
  before it prints a word.
- **Two checks of one value agree on every branch.** When a test pins two checks of the same
  value to each other (a chart's `values.schema.json` pattern and the component's own check
  of the setting, say), its examples come from the code of both checks, branch by branch:
  each form one side refuses (another scheme, a missing part, a path, a query), both ends
  of every range and one value past each (port 0, 1, 65535, 65536), and every character one
  side's pattern admits that the other may refuse (`?`, `#`, a space). A proxy setting the
  chart accepted and the worker refused, for example, rendered and then stopped the worker
  at startup.
- **An end-to-end test waits for the state it asserts.** An assertion on state another
  process sets on its own schedule polls until the state holds (`pollUntilDescribed` in
  `tests/e2e`), even right after a signal that usually comes first. A worker's lease, for
  example, is written before the Welcome that makes the worker report its connection open,
  so one read of its status right after the lease races.
- **What a job reads outlives the job that reads it.** When a workflow or script reads an
  artifact, a cache or a run another workflow made, compare how long that is kept with how
  late the reader may come. A refresh that took its shard count from artifacts kept 14
  days, for example, could not plan from times kept 30.
- **A workflow that writes acts on the default branch and on its own pull requests.** When
  a workflow commits, pushes or opens a pull request, say which branch it starts from and
  how it recognises its own pull requests. It checks out the default branch (`ref:`),
  because a run started by hand from another branch would carry that branch's commits. It
  matches its pull requests by head repository as well as branch name
  (`isCrossRepository`), because `gh pr list --head` also matches a fork's branch of the
  same name.
- **A secret stays out of every message.** When a script prints an error that may hold a
  token, say how the token is masked. A literal replacement holds for any token; a regular
  expression breaks on the token's own characters.
- **Output a program reads is valid in its format.** When a script prints JSON or another
  format for a program to parse, say what happens to values the format cannot hold.
  Python's `json.dumps`, for example, writes `Infinity`, which is not JSON, unless
  `allow_nan=False` refuses it.

## Code of conduct

Participation in this project is governed by our
[Code of Conduct](CODE_OF_CONDUCT.md).

## Reporting security issues

Please don't open a public issue — see [SECURITY.md](SECURITY.md).
