# Structure
This is a monorepo with multiple components.
Each component keeps its behaviour, rules and contracts in `<component>/AGENTS.md`, and that file is always current: it states what the component does now, in the present tense.
For a fact `docs/arch` states, that statement may be a pointer: the component's file names the `docs/arch` file and section instead of repeating the fact, and keeps the rules and contracts its reader needs (`docs/arch/RULES.md`).
Read it before you change or review the component.
A pull request that changes what a component does updates the component's file, or the `docs/arch` file it points to, in the same pull request: every statement the change makes false, and every interface, setting, stored field, message or failure it adds or removes.
A pull request that adds a component adds its file.
A pull request whose component files no longer match the code is unfinished, whatever its tests say.
A file that declares "One sentence per line" (a line that starts with those words, as each component's `AGENTS.md` does) keeps it: `TestOneSentencePerLine` in `pkg/deploycheck` (run by `make guards`) fails a line of such a file that starts a second sentence, naming the file, the line and where the second sentence starts.
A sentence ends at `.`, `?` or `!`, with any closing `)`, `"`, `'`, `”`, `’`, `*` or `_`, followed by spaces or tabs and a capital letter, a backtick, or the whole word `continuo` or the name of a top-level folder that holds an `AGENTS.md` (each component's), which an opening `*`, `_`, `(`, `"`, `'`, `“`, `‘` or `[` may precede; the abbreviations `e.g.`, `i.e.`, `etc.` and `vs.`, inline code (a span may cross the line breaks of one paragraph), fenced code blocks (in a list item or a quote too, a quoted one ending with its quote) and the list and quote markers that open a line, nested ones included, end none; a heading line and a table row (a line that starts with `|`, after any indentation and quote markers), in a quote too, are not checked.
Every Markdown file of `docs/arch` declares the rule on the line under its title, and `TestEveryArchPackFileDeclaresOneSentencePerLine` in `pkg/deploycheck` (run by `make guards`) fails one that does not.

## Go components (10)
* `run-controller` — owns runs, tasks, schedules and a copy of every promoted topology, and serves `run.v1.RunService`.
* `catalog` — owns the Neo4j graph (live topology, code versions, failure precedents, data contracts) and serves `catalog.v1.CatalogQuery`.
* `execution-controller` — writes the recipe of each Job the tenant's worker runs ("What it runs" in `docs/arch/components/worker.md` lists them), and decides how each attempt ended.
* `worker` — runs continuo's Jobs where the data lives: every attempt execution-controller hands it ("What it runs" in `docs/arch/components/worker.md` lists them), from its Run intent to its sealed exit record.
* `release-controller` — manages the release check lifecycle, the live release and each project's production pointer.
* `remediation` — classifies a rejected release's failing nodes and emits one heal trigger per round.
* `agent-remediation` — proposes a fix for a rejected release with an LLM, verifies it with a release check and opens the fix PR; also how to add a remediation type.
* `agent-chat` — the chat backend; runs the `continuo` CLI for each tool call the user approves.
* `dead-letter-controller` — stores every dead letter and redrives it to the consumer group that failed it.
* `egress-proxy` — the forward proxy for the outbound traffic of agent-chat and agent-remediation.

## Python component (1)
* `topology-controller` — Python 3.14/uv; parses a release's manifests into its topology artifact and contract bundle.

## Node component (1)
* `ui` — the HTTP API (the public `/api/v1` release API included) and the web UI.

## Supporting pieces (not long-running components)
* `pkg/` — shared Go library; stream constants, node telemetry names, domain models, and utilities consumed by all Go components.
* `tools/golangci-lint/` — the Go module whose `go.mod` names the golangci-lint version `scripts/lint-go.sh` runs (see its `README.md`); outside `go.work`, and Dependabot updates it.
* `cli/` — the `continuo` CLI; a separate Go module (outside `go.work`) that talks to components exclusively via their public gRPC interfaces.
* `tests/e2e/` — end-to-end test harness; spins up the full stack and exercises flows across components. The stack starts on the warehouse engine `WAREHOUSE_ENGINE` names, and `schema_check_test.go`, `fix_contract_test.go` and `backfill_test.go` run on all three (`tests/e2e/fixtures/schema-check/README.md`, `tests/e2e/fixtures/fix-contract/README.md`, `tests/e2e/fixtures/backfill/README.md`).
* `tests/empty-table-identity/` — the identity test: compares the columns, types, sizes and required columns of a release check's empty tables with production's, on every warehouse engine (see its `README.md`).
* `migrations/` (`db/`) — Flyway SQL migrations for all component databases.
* `dbt/base`, `dbt/projects/*` — the dbt base image the e2e project images build on, and those per-project dbt images, which the worker's Kubernetes Jobs run in the e2e suite. The base image runs as user 1000 (named by number, so Kubernetes can check it is not root) and is not published: a team builds its own dbt image on any base. `dbt/tests/test_continuo_dbt.py`, `test_full_refresh_macro.py`, `test_empty_seed_load.py` and `test_empty_run.py` pin `continuo-dbt` (`execution-controller/cmd/continuo-dbt`), which the `dbt-compile-and-load` image copies from the `continuo-dbt` image; `execution-controller/Dockerfile.continuo-dbt` builds that image (a static binary on `scratch`), which deploy.yml's build-publish matrix publishes as `continuo-dbt` and each release retags.

# Review
A reviewer checks a diff against `CODING_STANDARDS.md` (the judgement calls no guard can make) beside this file, each component's `AGENTS.md` and `docs/arch/RULES.md`.

# CLI (`cli/`)
The rules of the `continuo` CLI (public gRPC only, self-describing commands, `describe`, chat flags, request ids) live in `cli/AGENTS.md`.

# Architecture
This repository follows an event-driven, DDD-oriented architecture using Clean Architecture boundaries.
Domain code must stay independent of infrastructure concerns. Databases, Redis, gRPC, Kubernetes, S3, framework code, and serialization details belong in adapters. Application and domain code should depend on ports/interfaces, not concrete infrastructure implementations.
Use CQRS only when it provides a clear benefit: separate write and read models, projections, asynchronous event consumers/producers, or different consistency/read requirements. Simpler components should use a straightforward DDD/application-service structure instead of unnecessary CQRS.
Handlers should be thin and delegate to application/use-case services. Use repositories and other ports to express persistence and external dependencies. Keep adapter implementations behind those ports.
Apply SOLID, clean code, repository, service-layer, and design-pattern practices pragmatically. Prefer clear, testable, explicit code over abstraction for its own sake.
Logic shared across components belongs in `pkg`; component-specific logic belongs inside the owning component.

## Port ownership
A port is owned by the innermost layer whose vocabulary it speaks, and adapters only *implement* ports — they never declare them. Place ports as follows, and have the `adapters/*` package implement them (with a `var _ Port = (*impl)(nil)` assertion):
- **Domain repository ports** — collection-like abstractions over an aggregate (e.g. `RunRepository`, `CancelledRunsRepository`) live in `<component>/domain/repository`.
- **Technical / application ports** — collaborators that are not domain concepts (e.g. `LogUploader`, `OutboxPublisher`, `Clock`) live in `<component>/service/ports`. The `UnitOfWork` interface stays in `<component>/service/uow`.
- **Concrete implementations** — including every `*UnitOfWork` — live in `<component>/adapters/*`.

Rules:
- The dependency arrow always runs adapter → port, never application → adapter. Code under `<component>/service/handlers` must import no `adapters/*` package; reach every collaborator through a port owned by the application/domain layer. This is enforced by the AST guard `TestServiceHandlersDoNotImportAdapters` in `pkg/streams/handler_imports_test.go` — add new components to its `handlerDirs`.
- An interface declared in an adapter package and consumed *only by other adapters* (e.g. a gRPC/Neo4j client seam) is adapter-internal and may stay there; the rule targets application→adapter inversion, not adapter-to-adapter wiring.
- Object storage is reached only through `pkg/objectstore`. The package declares one-method role interfaces (`Reader`, `Writer`, `PrefixDeleter`, `StreamWriter`, `StreamReader`, `Lister`, `Deleter` and `Stater`, which tells an object's size, version and metadata without reading it) and `ReadWriter` (`Reader` and `Writer` together). `Put` and `OpenWriter` take write options: `objectstore.WithMetadata` stores metadata with the object (lowercase keys, as S3 keeps them), which is replaced with the object and which `Stat` returns. `StreamWriter.OpenWriter` opens the upload (the client's is an S3 multipart upload of 8 MiB parts) and returns an `ObjectWriter`, which must always end in `Close` (which completes the object) or `Abort` (which discards it), or the upload stays in the store: write `defer w.Abort()` right after `OpenWriter`, since `Abort` after a successful `Close` does nothing. An `adapters/*` package depends on the narrowest role it uses and never on `*objectstore.Client`, which only `main` builds (`objectstore.New(ctx, objectstore.ConfigFromS3(pkgconfig.LoadS3(v)))`: static keys when both are set, otherwise the AWS SDK's default credential chain). The adapter implements the component's own port by composing the role with the codec of its document, parses a URI it receives once with `objectstore.ParseRef` (a `Ref` value object), and translates `objectstore.ErrNotFound`, `ErrTooLarge` and `ErrInvalidRef` into the port's errors. Adapter unit tests substitute `objectstoretest.Memory`, which a contract test holds to the client's behaviour. No `<component>/domain` or `<component>/service` package imports `pkg/objectstore` or the AWS SDK (`TestNoObjectStoreImportsInDomainOrServicePackages`), and no `adapters/*` file names `objectstore.Client` (`TestAdaptersDependOnObjectStoreRoles`); both guards live in `pkg/streams/domain_json_tags_test.go`.

# Stream and consumer-group names
Every Redis stream and consumer group is declared in `pkg/streams/contract.yaml`. A Go generator emits `pkg/streams/streams.gen.go` (`streams.TaskDispatchV1`, `streams.RunCancelledV1`, `streams.ExecutionControllerTaskDispatch`, etc.) and `topology-controller/streams_contract.py` for Python.

The same file's `vocabularies:` block declares the closed value sets several components agree on: `parse_failure_kind`, `reject_reason`, `validation_op`, `handover_reason`, `approver_source`, `contract_family`, `remediation_source`, `dead_letter_kind`, `node_runtime`, `node_type`, `mode_type`, `run_status`, `task_status`, `operation`, `attempt_status`, `attempt_stage`, `attempt_stage_state`, `query_list_state`, `failure_class`, `failure_reason`, `worker_connection_refusal`, `worker_leave_reason`, `worker_ending`, `worker_refusal`, `secret_role`, `size_group`, `intent_withdrawal_reason` and `dependents_drop_outcome`. The same generator run emits those into the **shared domain packages**, not the transport ones: `pkg/domain/model/vocabulary.gen.go` (one type per vocabulary, such as `model.ParseFailureKind`, `model.RejectReason`, `model.ValidationOp` and `model.HandoverReason`, each with `IsValid()`, and `Healable()` where the contract marks a value `healable`), `topology-controller/domain/contract_vocabulary.py` and `ui/src/server/generated/vocabulary.gen.ts`. Domain, application and adapter code names a contract value from there.

`pkg/streams` and `streams_contract` hold stream and consumer-group names only, and **no `*/domain` package imports either** — enforced by `TestDomainPackagesDoNotImportStreams` in `pkg/streams/domain_imports_test.go` (Go) and `topology-controller/tests/test_domain_imports_no_streams_contract.py` (Python).

Rules:
- Never inline a versioned stream name (`"task.dispatch:v1"`) or a component-prefixed consumer-group name in Go, Python, or tests. Always reference the constant from `pkg/streams` (Go) or `streams_contract` (Python).
- This applies to production code, integration tests, unit-test fixtures, and adapter bindings (`message_processing.stream_name` values must come from the constant, not a local `const fooStreamName = "foo:v1"`).
- The AST wiring detector in `pkg/streams/wiring_test.go` rejects hardcoded versioned-stream literals in component `main.go` files; new occurrences in handlers, bindings, or tests should be removed for the same reason.
- A consumer group is named `<consuming component>-<purpose>`, so the group a stream shows in `XINFO GROUPS` names the component that reads through it (`run-controller-task-status-updated`, `execution-controller-task-dispatch`). `TestConsumerGroupsStartWithTheirComponentName` in `pkg/streams` fails a group in `contract.yaml` that does not start with its `component:` value followed by `-`.
- Adding a new stream, group, or vocabulary value means editing `pkg/streams/contract.yaml`, regenerating (`go generate ./pkg/streams/...`), and committing the regenerated files. CI's `go generate && git diff --exit-code` check enforces freshness.
- The AST guard `TestLifecycleGoNeverWrapsAServerStart` in `pkg/streams/lifecycle_wiring_test.go` discovers every component's `main.go` by glob and fails if a blocking-server method (`Start`/`Serve`/`ListenAndServe`/`ListenAndServeTLS`/`Run`) is called, inside a `lifecycleManager.Go(...)` tracked goroutine, on a receiver that is also stopped by a `RegisterShutdownHandler(...)` closure in the same file — that combination deadlocks the drain step of graceful shutdown, since the server can only return after the shutdown handler that follows the drain runs.

# Node telemetry names
Every span, event, attribute and metric of node telemetry, and the contract of the worker's telemetry port, is declared in `pkg/nodetelemetry/spans.yaml`. A tenant who uses node telemetry export (`docs/node-telemetry-export.md`) reads there what each span and attribute means, so the names that go to the `tenant` are a public contract. A Go generator emits `pkg/nodetelemetry/names.gen.go` (`nodetelemetry.SpanDbtStart`, `nodetelemetry.AttrRunID`, `nodetelemetry.PortTracesPath`, etc.). "Node Telemetry Convention" in `docs/arch/04-component-ownership.md` says which components send and receive node telemetry.

Rules:
- Never write one of these names as a literal in Go. Use the constant from `pkg/nodetelemetry`.
- Adding or changing an entry means editing `spans.yaml`, regenerating (`go generate ./pkg/nodetelemetry/...`) and committing both files. `make guards` fails when the Go file is not what the list gives.
- No name holds SQL text or a printed message. The generator refuses the names OpenTelemetry gives them, such as `db.query.text` and `db.query.summary`; whether a new name of continuo's own holds one is the reviewer's check.
- The two sides of the telemetry port can run different builds ("Mixed versions" in `CODING_STANDARDS.md`). The sender comes with execution-controller, whose worker can be one minor version older, and a Job goes on with its older sender after its worker was upgraded. So the contract has the worker drop a name it does not know and take one that is not there as missing, and a new name needs nothing more. A name never changes its meaning: the new meaning gets a new name. A name that goes away needs a new `pkg/workerprotocol.ProtocolVersion`, so that no older worker waits for it.

# Install-level configuration must reach the code
A property of the operator's environment — warehouse engine, region, auth mode, timezone, an external component's version — is declared once in `deploy/continuo/values.yaml` and must travel from there to every process that acts on it. Two halves of the same bug, both of which have shipped here:

- **A hardcoded literal.** An environment-dependent value baked into code (`dialect="postgres"`, a region, a port, a schema name) works for whoever wrote it and is wrong for every other install.
- **A declared value that stops at the chart.** A key that only feeds a Helm template — picking an image, naming a Secret — makes the system *look* configurable while every component still runs the author's default. This is the harder half to see: grepping the key name finds `values.yaml`, and you conclude it is wired.

Rules:
- A values key that describes the user's environment must reach the components that act on it — normally as a key on the shared ConfigMap in `templates/configmap.yaml`, mirrored into `docker-compose.yml` and any other deployment path. If it is genuinely install-time-only (image selection, Secret naming), that is fine, but say so in the values comment so the next reader need not re-derive it.
- Components **fail closed** at startup on a value they cannot honour, rather than degrading to a default mid-operation. The chart's `continuo.validation.image` (in the library chart `continuo-lib`) already fails an install on an unsupported `validation.engine`; the component must refuse to boot rather than emit another engine's output.
- Where the same set of allowed values is enumerated in two places, pin them to each other with a test (`test_supported_engines_match_the_chart` in `topology-controller/tests/test_config.py`), so the chart cannot start accepting a value the code cannot honour.
- When you remove a hardcoded literal, sweep every site of that concept rather than only the one that was flagged, and separate the **read** sites from the **write/generate** sites. The generate site is usually the real defect: its output leaves the process as an artifact another system executes, so a wrong value there surfaces far from its cause. `topology-controller/tests/test_dialect_guard.py` is the forcing function for the SQL-dialect case; add the equivalent guard when you fix a new instance of this class.

# What continuo stores about a tenant
`docs/tenant-data.md` lists every field continuo keeps about a tenant, one row per field: what it is, where it is kept, how long, who can read it and how it is deleted. A field with no way to delete it says so.

A pull request that stores a new field updates the list in the same pull request. A new field is a Postgres table or column, a graph label, property or relationship type, an object-storage prefix, a stream, a Redis key, or a field an event, a log or a request to the model provider starts to carry. A pull request that changes how long a field is kept, who can read it or how it is deleted updates its row too.

The tests in `pkg/deploycheck/tenant_data_list_test.go` (run by `make guards`) fail when the list has no row for a table or column the migrations under `db/migration` leave, a label or relationship type the package `catalog/service/graphbackup/graphschema` declares, or a stream or plain key prefix of `pkg/streams/contract.yaml`, and when a row leaves one of its five cells empty. A graph property, an object-storage prefix and a field inside an event have no declaration for a test to read, so their rows rest on the pull request alone.

# What continuo does
`docs/features.md` lists every user-facing feature continuo has, one row per feature: what it does, who uses it, how to turn it on, where it is documented and the version it shipped in. A feature merged but in no released version shows `—` as its version.

A pull request that adds or changes a user-facing feature adds or updates its row in the same pull request.

The guides that pin a chart version (`README.md`, `docs/instantiate-continuo.md`, `docs/run-projects-in-continuo.md`) describe that released chart, not `main`: a change they need lands in the docs-pin pull request of the release that ships it (defined under "Helm chart versioning"), while `deploy/` and `docs/arch/` describe `main`.

# Architecture pack
`docs/arch/` states what the whole system does today, in the present tense.
Read `docs/arch/RULES.md` before you change code, and follow it before you finish: a pull request that changes what a component does, its interfaces, the data it owns, its streams, its calls or how it is deployed updates `docs/arch/` in the same pull request.

# Languages
Components should be Go based; `Dockerfile.prod` in the component's folder (`ui/Dockerfile` for `ui`) says how each is built, and the local stack, the e2e suite and a release all run that image.
`Dockerfile.dev` is a test image: only `agent-remediation` and `topology-controller` have one, for the tests that need a tool only an image installs (`make test-containers`).
The exception is `topology-controller`, which is Python 3.14 and uses uv for dependency management.
All the other components should, more or less, use a similar stack but with different dependencies.
Remove any dependency that is not needed.

## Python versions
The Python a project runs is written in the repository, never taken from the machine.
Every `pyproject.toml` (`topology-controller`, `dbt`, `s3-sidecar`, `tests/trino-seed-load`, `tests/duckdb-seed-load`, `tests/empty-table-identity` and `scripts`) names one minor version in `requires-python`, such as `"==3.14.*"`.
The Dockerfile that builds a component's image starts `FROM python:<that version>` (`ghcr.io/astral-sh/uv:python<that version>-…` for `tests/trino-seed-load`, `tests/duckdb-seed-load` and `tests/empty-table-identity`), so changing a component's Python is one line in its `pyproject.toml` and the `FROM` lines of its Dockerfiles.
A test image that names a Python too, such as the uv image of `make test-s3-sidecar`, changes with it.
`TestPythonProjectsRunTheVersionOfTheirImages` in `pkg/deploycheck` (run by `make guards`) fails, naming both files, until the two name the same minor version, and a Dependabot bump of a Python base image to another minor version fails it the same way.
It also fails on a `python` base image whose tag names no minor version (`python:slim`, `python:3`, `python:${VERSION}`), because there is nothing to compare.
`scripts/pyproject.toml` is the one place the Python of the scripts under `scripts/` is written, and it pins their one dependency, PyYAML.
A script runs as `uv run --project scripts scripts/<path>.py` in workflows, scripts, tests and docs alike, and uv downloads that Python once when the machine has none.
A workflow job that runs a script has an `astral-sh/setup-uv` step pinned to a commit SHA.
`TestNoTrackedFileRunsPythonWithTheMachinesVersion` in `pkg/deploycheck` fails on a command that starts with `python` or `python3`, a `uv run` of a script under `scripts/` with no `--project` that selects the scripts project before the script, a `uv run` read through `<( )` (bash drops its exit status), and a Python shebang in a script under `scripts/`.

# Design, plans and decisions (private)
Design documents, implementation plans, and Architecture Decision Records (ADRs) live in the private GitHub repository `carolsimone/arch`, cloned at `/Users/simonecarolini/github/arch`. Every file of it this repository names is a path in that clone, under `/Users/simonecarolini/github/arch/continuo/` (`design/`, `plans/`, `adr/`). That repository is the source of truth for the design and plans behind this system — the intent of a change and the decisions taken. Consult it before designing a change, and record the design/plan/ADR for new work there.

It is append-only and historical: a design or plan describes the system **as of its date**. It is authoritative for intent and decisions, not for current behaviour — verify any file-, function-, or line-level detail against the code before relying on it. Precedence, highest first: the code; tests, guards and CI; this file, each component's `AGENTS.md` and `docs/arch/`; then the designs, plans and ADRs.


## Agent skills

### Issue tracker

Issues and specs are GitHub issues in `carolsimone/continuo`; designs, plans and ADRs are files under `/Users/simonecarolini/github/arch/continuo/`. See `docs/agents/issue-tracker.md`.

### Triage labels

The five default roles as GitHub labels: `needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`. See `docs/agents/triage-labels.md`.

### Domain docs

Multi-context: `GLOSSARY-MAP.md` lists the shared `GLOSSARY.md` at the root and one `GLOSSARY.md` per component; ADRs are in `/Users/simonecarolini/github/arch/continuo/adr/`. See `docs/agents/domain.md`.

# Retired names
`retired-names.yaml` at the repository root lists the names the glossary replaced. `TestNoRetiredNames` in `pkg/deploycheck` (run by `make guards`, so by CI on every pull request) fails when a tracked file holds one: code, UI copy, contracts, generated files, migrations or docs. Each failure reads `<file>:<line>: "<old name>" is a retired name; use "<glossary word>"`. Three places keep old names on purpose and are not checked: the `_Avoid_:` lines of every `GLOSSARY.md`, the released sections (`## [x.y.z]`, `## x.y.z`) of `deploy/continuo/CHANGELOG.md`, `deploy/continuo-worker/CHANGELOG.md` and `docs/release-notes.md`, and the list itself.

A rename pull request adds the old names of its term group to the list, in the same pull request that removes them from the code, so a renamed term cannot come back:
1. Add one entry per old name under `names`: `pattern` (a Go regular expression the guard wraps in word boundaries, so `foo` does not match `foobar`, `foo_bar` or `fooBar`; case-sensitive unless it starts with `(?i)`), `use` (the glossary word) and, when the name is retired only in some places, `paths` (directories, files or globs from the repository root; `*` and `?` stay within one path segment, `**` crosses segments). The file's header shows an example entry. Because of the word boundaries, the pattern lists the name's code forms itself, for example `attempts?|attempt_\w+|[aA]ttempt[A-Z]\w*` for `attempt`, `attempt_id`, `attemptCount` and `AttemptStatus`, and starts and ends with a letter, digit or `_`.
2. Run `cd pkg && go test ./deploycheck/ -run TestNoRetiredNames` and rename every occurrence it lists. A word that is right in its own context (a Kubernetes Job, a dbt snapshot, a library's own name) needs a pattern or `paths` that leave it out, not an exemption.

The guard refuses a list it cannot honour: an unknown key, an entry with no `pattern` or `use`, a pattern that does not compile or matches the empty string, and a path that names no tracked file.

# Helm chart versioning (`deploy/continuo/`, `deploy/continuo-worker/`)
`release.yml` locks the chart's `version` and `appVersion` together — one `vX.Y.Z` git tag stamps both identically and retags every component image to match, so there is no chart-vs-app compatibility matrix to track. The only thing chart versioning has to protect is: **does an unmodified existing user's `values.yaml`/overrides still produce a working install after `helm upgrade` to the new version?**

Two charts ship with every release, at the same version: `deploy/continuo`, the whole install, and `deploy/continuo-worker`, the worker alone in a customer's cluster. Both render the worker's objects, its Job network policy and its admission policy from the library chart `continuo-lib`, which `deploy/continuo/charts/continuo-lib` holds unpacked and `deploy/continuo-worker/charts/continuo-lib` links to, so neither chart needs `helm dependency build`. Every rule below holds for each chart, with its own `values.schema.json` and `CHANGELOG.md`; a change to `continuo-lib` is a change to both. A value both charts have holds one schema and one default (`TestTheWorkerChartsSharedValuesHaveTheMainChartsSchema` in `pkg/deploycheck`), and `scripts/install-test/lint-worker-chart.sh`, which `lint.sh` runs, holds the worker the two charts render to each other.

Whenever a PR changes a chart's `values.yaml`, `values.schema.json`, `Chart.yaml`, `templates/**` or `charts/**`:
- **Update `values.schema.json` to match.** `additionalProperties: false` is set throughout on purpose — adding, renaming, or removing a values key without updating the schema fails `helm lint` (`scripts/install-test/lint.sh`), which is the intended forcing function.
- **Add an entry under `## [Unreleased]`** in the chart's `CHANGELOG.md` (`deploy/continuo/CHANGELOG.md`, `deploy/continuo-worker/CHANGELOG.md`, both for `continuo-lib`) (Added/Changed/Removed/Breaking, [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) format). CI (`scripts/install-test/changelog-check.sh`, wired into `install-test.yml`) fails a PR that touches the chart's user-facing surface without this, and a PR whose diff adds a line under an already released `## [x.y.z]` section — which a merge of main after a release cut does without a conflict — unless the diff adds that version's heading (the release cut itself). It also fails a PR that moves topology-controller's `continuo-contracts` pin in `topology-controller/pyproject.toml` without a CHANGELOG line naming `continuo-contracts <new version>`.
- **Decide the semver bump** the change implies, scoped to the values contract rather than internal component APIs:
  - PATCH — template/default fixes, no values schema change.
  - MINOR — new values added with safe defaults; existing overrides keep working unmodified.
  - MAJOR/Breaking — anything that breaks an unmodified existing values file on upgrade: a renamed/removed key, a previously-optional value becoming required, an immutable field changing (Service selector, PVC size, StatefulSet volumeClaimTemplates), or dropping support for an older `kubeVersion`.
- **If a value becomes newly required**, add an `{{ if .Release.IsUpgrade }}` warning to `templates/NOTES.txt` telling operators what to set — the changelog is easy to miss, but NOTES.txt is what actually prints at `helm upgrade` time.
- Validate with `bash scripts/install-test/lint.sh` (helm lint + template + kube-linter across all four values topologies) before pushing.

Release order: merge the release cut (the PR that adds `## [X.Y.Z]` to `deploy/continuo/CHANGELOG.md`), then push the `vX.Y.Z` tag on that commit. The tag can go at once: the cut's own push publishes its `:<sha>` images, since `deploy/**` is in `deploy.yml`'s release filter, and `release.yml` waits for that run (`scripts/release/wait-for-image-publish.sh`) before `scripts/release/retag-images.sh` checks that every image exists. Pull requests and `main` are tested on x86, so `release.yml` also runs `ci-sharded.yml` on arm64 for the tagged commit (the job `ci-arm64`), and publishes no chart when it fails.

After a release: once `release.yml` has succeeded for `vX.Y.Z` and the docs-pin PR (the one pinning this repository's install guides to `X.Y.Z` and adding its release notes) has merged, run `scripts/release/open-site-bump-pr.sh X.Y.Z`. It opens the pull request in `carolsimone/continuo-site` that moves the public site's quickstart `chartVersion` to `X.Y.Z`; nothing else bumps that pin. It runs with your own `gh` login, and `release.yml` does not call it, because it needs push access to that second repository.

# Pull request titles and labels
Every pull request title is a Conventional Commit title: `<type>[(<scope>)][!]: <summary>`, for example `fix(run-controller): stop double-dispatching a retried task` or `feat(cli)!: drop the --json flag`. The repository squash-merges, so the title becomes the commit message on `main`. The `pr-title` check (`.github/workflows/pr-title.yml`, backed by `scripts/pr-title-type.sh`) fails any other title; a `Revert "…"` title that GitHub generates is accepted. `<type>` is one of the prefixes below, `<scope>` is optional and lowercase (`run-controller`, `ui,cli`), and `!` marks a breaking change.

The `pr-labels` workflow (`.github/workflows/pr-labels.yml`) labels every pull request except dependabot's. Labels are never set by hand: edit the title and the workflow rewrites the type labels. Every label name is lowercase.
- **Type, exactly one, from the prefix:**

  | Prefix | Label |
  |---|---|
  | `feat` | `enhancement` |
  | `fix` | `bug` |
  | `refactor` | `refactoring` |
  | `docs` | `documentation` |
  | `perf` | `performance` |
  | `ci` | `ci/cd` |
  | `test` | `test` |
  | `chore`, `build` | `chore` |
  | `security` | `security` |

  `!` adds `breaking-change`.
- **Area, one or more:** `area/<name>` for each of `run-controller`, `catalog`, `execution-controller`, `release-controller`, `remediation`, `agent-remediation`, `agent-chat`, `topology-controller`, `dead-letter-controller`, `egress-proxy`, `worker`, `ui`, `cli`, `pkg`, `deploy`, `db`, `dbt` whose directory holds a changed file that defines behaviour. Tests, Markdown and generated code (`*.gen.go`, `*.pb.go`, `*_pb2*.py`, the streams contract bindings) do not count, so a pull request that only regenerates stubs or adds a test does not claim the area. `area/e2e` marks a pull request whose every changed file is under `tests/`, and `area/docs` one whose every changed file is documentation. A workflow or script change carries no area; its type label says what it is. The rules are in `.github/labeler.yml`.
- **Left alone:** `p1`–`p3`, `benchmark` and every other label are set by hand and never changed by the workflow.

A new component needs its `area/<name>` label created in the repository and its rule added to `.github/labeler.yml`.

# Tests
Every behaviour a change adds or fixes has a test that runs the real code path.
The test is planned in the issue, before the code is written.
Test each behaviour at the level where it lives:
1. **End to end** (`tests/e2e/`), for a flow that crosses components.
2. **Integration**, against the real dependency of the local stack (Postgres, Redis, Neo4j and MinIO from `docker-compose.yml`, the `kind` cluster from `scripts/setup.sh`), for an adapter.
3. **Unit with fakes**, for domain and application code.

A higher level does not stand in for a lower one.
An end-to-end test is the slowest and flakiest suite, so it checks the flow, and the cases of each step are unit or integration tests.

A **fake** is a small working implementation of a port that keeps its state in memory, such as `objectstoretest.Memory` or run-controller's `uow.FakeUnitOfWork`.
A test that uses a fake checks what the code under test left behind: the state the fake holds and what it was asked to publish, not which calls it received.
A new fake, or a new method on a fake, comes with a contract test that runs the same assertions against the fake and the real adapter, as `pkg/objectstore`'s contract tests do for `objectstoretest.Memory` and run-controller's `repositorytest` suite does for `uow.FakeScheduleRepository`.
A fake whose real adapter cannot run in a test, such as one of a third-party API, says so in its doc comment.

A **mock** is a test double that is told which calls to expect and checks them: `go-sqlmock`, `unittest.mock` (`MagicMock`, `patch`) and `vi.mock`.
A `vi.fn` passed as a callback the code under test receives, such as a React component's `onSend`, is not a mock: the callback is that code's output, so checking its calls checks its interface.
Mocks are allowed in edge cases but are never the default.
A test uses one only when neither a fake nor the real dependency can reach the behaviour, and a comment in the test says why.
Where a skill's own testing guide allows more mocks or asks for a higher level, this section wins.
`CODING_STANDARDS.md` lists what a reviewer checks in a test.

Every issue that asks for a code change has a `## Tests` section: for each behaviour, the level of its test, what it checks, and the fakes or real dependencies it needs.
A planned mock names the edge case that needs it.
A spec's "Testing Decisions" section counts as its `## Tests` section.
`docs/agents/issue-tracker.md` shows an example.

# How to run it
Everything needs to run against docker images within my host machine. I use MacOS M4 and colima to be precise.
All should be added to the `docker-compose.yml` file at the root of the project.

**Basic:**
* `scripts/setup.sh` builds the base image `continuo-base:latest` too; to build it alone: `DOCKER_BUILDKIT=1 docker build -t continuo-base:latest -f Dockerfile.base .`
* Run `bash scripts/setup.sh`: this creates a `kind` cluster, builds every image of the stack (`continuo-base` included) with `docker buildx bake` from `docker-bake.hcl` on top of `docker-compose.yml`,
  and writes the kubeconfig into `kubeconfig/`, which docker-compose mounts into the containers that call the Kubernetes API.
* `make guards`, `make test-deps-up` (so `make test-go` too, unless `SKIP_DEPS=1`) and `scripts/setup.sh` first run `scripts/docker-disk-check.sh <min GB>`, which fails when Docker's disk has less free space than that. Every stack on the machine shares the disk, so an agent removes only what its own run created and leaves the prune commands the message names to the person whose machine it is.
* Every component of `docker-compose.yml` runs from its production image: after a code change, `docker compose up -d --build <component>` builds it again and starts it.
* A component's image holds no tests. `make test-go COMPONENT=<component>` runs a Go component's tests on the host against the stack's datastores, and `make test-containers` runs the tests that need an image of their own (agent-remediation's packaging tests, topology-controller, s3-sidecar and dbt). Tests must pass successfully.
* Abide by the Go coding standards.
* Dead code fails CI twice over: golangci-lint's `unused` catches unexported code, `make guards` runs `scripts/check-dead-go.sh` (`deadcode`: functions no component `main` reaches, exported ones included; intentional exceptions go in `scripts/deadcode.allow`) and `npm run knip` in `ui/` (production mode, config in `ui/knip.jsonc`). Delete the code rather than allowlist it; a test that is the only caller does not make code live.
* `pkg` folder should contain all the logic shared between components.

**Running the e2e test:**
Please read: `tests/e2e/README.md`.

**Database schema in integration tests:**
Integration tests run against the schema the Flyway migrations in `db/migration/` built (`make test-deps-up` applies them). A test never issues DDL, never replays migrations, and never creates test-only tables or databases; it cleans up by `TRUNCATE` or `DELETE` of the rows it owns. A test-only schema drifts from production, and a `DROP` on a shared database breaks every other suite that uses it. A test whose tables are missing fails with a message to run the migrations, rather than rebuilding them.

catalog's Neo4j schema lives in code (`InitSchema`). A catalog test that needs Neo4j DDL, such as the startup migration's tests, runs against its own throwaway Neo4j started with testcontainers (`ownNeo4j` in `catalog/adapters/neo4j`). Every other catalog test runs against the docker-compose Neo4j, on the schema `InitSchema` builds.

# Deployment
continuo deploys as a Helm chart; see `deploy/README.md` for install modes and values.
Provisioning the infrastructure a production install runs against, and obtaining cluster
credentials for it, are managed outside this repository.

# IMPORTANT
* NEVER create a branch directly (no `git checkout -b`, `git branch`, `git switch -c`, or any equivalent). Branch ONLY by creating a git worktree (via the using-git-worktrees skill or `git worktree add`), which branches off `origin/main`. Creating branches off the local checkout drags in un-pushed local commits and messes up my workflow.
* As the very last step before finishing a branch and pushing the last commit it, LLM must:
  * only merge to main from a PR.
  * run e2e tests (read tests/e2e/README.md for how to do that).
  * update `docs/arch/` as `docs/arch/RULES.md` says.
  * whenever you find edge cases on the logic and you solve the problem, let's build a proper test to avoid this issue will resurface again.
* Comments in the code must be reflecting what the code does, not referring to PRs, deprecated features, or other irrelevant information. A new user reading the code must understand what the code does without having prior knowledge.
