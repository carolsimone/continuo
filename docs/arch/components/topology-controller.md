# topology-controller
One sentence per line, so git merges edits to different sentences.

## Purpose

`topology-controller` parses each project's candidate release artifact — a dbt `manifest.json`, or a python project's `odcs-bundle.json`, one ODCS contract per node (kind `python`) — and resolves cross-project dependencies for a release.
It consumes `release.requested:v1`, downloads the artifact named by each of the event's explicit `manifest_keys` entries (one per project; the entry's `kind` selects which parser reads it), resolves dependencies, writes the resolved candidate topology to S3 as one gzipped topology artifact per release and the stored form of every contract (a dbt node's and a Python node's) as one gzipped contract bundle per release, and announces both artifacts' URIs and SHA-256s to `release-controller` on `release.parsed:v1` (used to validate a candidate release before promotion).
No node list and no contract travels on the stream.
It generates the ODCS contract of every dbt model, seed and snapshot it keeps and checks it, and it checks every Python contract, with the pinned `continuo-contracts` library (0.6.0), the same code the producer CI's `continuo-contracts dbt check`, `continuo-runtime validate` and `pack` run, and both outcomes of a parse name that library's version.
Beside each dbt manifest it also reads the `compile-extras.json` the compile Job wrote (see "Compile extras"), and it computes every dbt node's `content_hash` itself (see "Content hash").
A dbt manifest and its compile extras sit in the folder of the tenant's projects, sealed with the tenant's key, and a Python node's validation spec sits in the tenant's `candidate-sql/` folder, sealed the same way: topology-controller opens the first and seals the second with a key derived from the install key (see "Sealed files").
With the install's ontology switch on it also reads the manifest of kind `ontology`, fills in the stored contracts of the projects the ontology declares and checks them against it (see "Ontology").

The component runs a single Redis consumer.

**Runtime**: Python 3.14 / uv (`pyproject.toml` has `requires-python = "==3.14.*"`; `Dockerfile.dev`, the image the tests run in, and both stages of `Dockerfile.prod` use `python:3.14-slim`, the two prod stages pinned to one digest, and a test in `pkg/deploycheck` fails until `requires-python` and every `FROM python:` line name the same minor version).
Not a Go component.

**Image build**: `Dockerfile.prod` is published for `linux/amd64` and `linux/arm64` and runs no step under CPU emulation.
Its `uv` and builder stages run on the build platform (`FROM --platform=$BUILDPLATFORM`); the builder installs the target platform's wheels into `/app/.venv` with `uv sync --frozen --no-dev --no-install-project --no-build --python-platform <x86_64|aarch64>-manylinux_2_28` (chosen from `TARGETARCH`), and `--no-build` fails the build on any locked package with no wheel for the target.
The runtime stage only copies the venv and the component code and runs as the numeric user `65532`.
`tests/test_prod_image_cross_build_guard.py` holds the Dockerfile to that shape, and the `topology-controller-image` job of `ci-sharded.yml` builds the image for both platforms and imports its dependencies on every pull request and push to main that changes `topology-controller/`, except a pull request that changes only documentation (the files of the `area/docs` label in `.github/labeler.yml`), which skips it.

## Owned Storage

None.
Does not own Postgres or Neo4j.

Writes each python node's validation spec to S3, sealed with its tenant's key, at `tenants/<tenant>/candidate-sql/<release_id>/candidate_<unique_id>.json` (a dbt node gets none: its validation reads the compiled SQL its project's compile Job stored) — plus one code-bundle contract document per release at `code-bundles/<release_id>/bundle.json`, plus one topology artifact per release at `tenants/default/topologies/<release_id>/topology.json.gz` (gzipped canonical JSON of every node, the `unknown-external` nodes included; format in `docs/arch/01-topology.md`), plus one contract bundle per release that parses ok at `tenants/default/topologies/<release_id>/contracts.json.gz` (written once, never rewritten; see "Contract bundle").
An `unknown-external` node has no candidate object and no code-bundle entry: it exists only in the topology artifact.
Does not own the bucket; the S3 bucket is shared with `execution-controller` (logs) and `release-controller` (which reads topology artifacts and deletes the validation specs, the code bundle, the topology artifact and the contract bundle of a run its retention prunes that was never promoted).
S3 writes are the only durable side-effect of the candidate parse; the in-memory cross-project registry is rebuilt from scratch for each `release.requested:v1` message and persisted nowhere.

## Inbound Interfaces

### Redis consumer

| Stream | Group | Description |
|---|---|---|
| `release.requested:v1` (read at `continuo:release.requested:v1`) | `topology-controller-release-requested` | Triggers a per-release load of each project's dbt manifest or Python bundle, named by an explicit list of S3 object keys; consumed as a consumer group (`xreadgroup`) |

`release.requested:v1` required message field:
- `payload`: JSON `{release_id, manifest_keys, image_tags, image_digests}` where `image_tags` maps each project name to the image tag its nodes run under (assembled by `release-controller` at activation), `image_digests` maps each project whose image has a digest to that digest (an absent or null `image_digests` names none; any other shape than an object of strings is a permanent decode error) and `manifest_keys` is a list of `{project, s3_uri, kind}` entries — one per project — each `s3_uri` an `s3://bucket/tenants/<tenant>/projects/<project>/<release_id>/manifest.json` (dbt, sealed) or `s3://bucket/<project>/<release_id>/odcs-bundle.json` (python) URI.
  `kind` is `"dbt"`, `"python"` or `"ontology"` and selects the parser for that entry (an `ontology` entry's `s3_uri` is `s3://bucket/<project>/<release_id>/ontology.yaml` and it is read by no parser: see "Ontology"); a producer that predates python support omits it, which defaults to `"dbt"`.
  A missing/invalid payload, one missing `release_id`/`manifest_keys`, an entry with a missing/empty `project`, or entries whose keys span more than one bucket, is treated as a payload-decode error; the message is **not ACKed** and will be replayed.
  A request with no `image_tags` is not a decode error either: the handler publishes a `failed` result with `failure_kind=internal` whose detail names the missing field.
  A `kind` value this build cannot parse is not a decode error — it is threaded through and reported as a permanent per-entry parse failure instead (see Processing Logic).

### HTTP

The process serves two listeners, each bound on all interfaces and served from a daemon thread.

| Port | Path | Answer |
|---|---|---|
| `HTTP_PORT` (default `8086`) | `GET /health`, `GET /ready` | The Kubernetes probes (`adapters/health/server.py`). The port is bound before the first connection to Redis or S3, and a taken port stops the process; it serves once the consumer runs. Both give 200 `OK` while the consumer thread is alive and its `last_heartbeat` is at most 60 s old, and 503 otherwise (see "Consumer Reliability"). Every other path answers 404. |
| `METRICS_PORT` (default `9464`) | `GET /metrics` | The process's Prometheus registry in the text exposition format, `Content-Type: text/plain; version=0.0.4; charset=utf-8` (`adapters/metrics/server.py`). A query string is ignored. Every other path answers 404, `/health` included. |

The metrics listener is a socket of its own, so a scraper can be admitted to `METRICS_PORT` without reaching the probes.
`config.metrics_port()` reads the variable: unset or empty selects `9464`, and any value that is not a whole number from 1 to 65535 written in ASCII digits (so not `9_464`, ` 9464`, `94.64` or `-1`) raises `RuntimeError` naming `METRICS_PORT`.
`config.validate()` calls it, so a bad value stops the process at startup with the other invalid settings.

`main()` binds the metrics port right after `validate()`, before it builds the S3 client or the Redis client and before the consumer thread starts.
A port another process holds makes the bind raise `OSError`: `main()` logs `cannot listen on the metrics port` with the `port` and the `error`, and exits with code 1, so a pod never consumes releases with no scrape target.
The probe listener starts once the consumer thread is running.

## Outbound Interfaces

### Redis producer

| Stream | Description |
|---|---|
| `release.parsed:v1` | Published after a `release.requested:v1` load (success or failure) to `continuo:release.parsed:v1`, with `XADD ... NOMKSTREAM`: a stream missing from Redis raises `MissingStreamError`, an infrastructure error: the consumer pauses and runs the message again until `streams-init` has created the stream; consumed by `release-controller` |

`release.parsed:v1` carries the event envelope as separate stream fields (`event_id` — a UUIDv5 of the tenant, release id and stream —, `tenant_id`, `occurred_at`, `producer`, `schema_version`) and a `payload` field containing JSON.
On success: `{release_id, status: "ok", topology_uri, topology_sha256, node_count, code_bundle_uri, contract_bundle_uri, contract_bundle_sha256, continuo_contracts, parse_ms, contracts_ms, contracts_by_family}`; `topology_uri` is the `s3://` location of the release's topology artifact, `topology_sha256` the lowercase-hex SHA-256 of its stored (gzipped) bytes, and `node_count` the number of nodes it holds.
`contract_bundle_uri` and `contract_bundle_sha256` name the release's contract bundle the same way, and `continuo_contracts` is the version of the `continuo-contracts` library this process checks, stores and hashes contracts with (`service/contracts_library.py`, `LIBRARY_VERSION`, read from the installed package once at import; an installed version that is not `X.Y.Z` fails the import, so the process does not boot).
`parse_ms` and `contracts_ms` are integers on both outcomes: `contracts_ms` is the milliseconds of the four contract stages (`contract_generation`, `contract_validation`, `canonical_hashing` and `contract_bundle`; none of them runs inside another), and `parse_ms` is the milliseconds from the start of the release's record to the instant before the result is handed to the publisher, minus `contracts_ms`, never below 0.
`contracts_by_family` (on `ok` only) is the contract bundle's count by family, `{"dbt": n, "python": n}`, with a family that has no contract left out and `{}` for a release with none.
The message carries no node list and no contract.
The artifact is immutable and is the release's one topology document for its whole life: release-controller validates against it, points the live release at it on promotion, and catalog loads the same object from the URI and SHA-256 on `release.promoted:v1`.
The artifact's document is `{schema_version, tenant_id, release_id, nodes}`, where each node has `unique_id`, `schema_name`, `table_name`, `resolved_relation_id`, `project_name`, `node_type`, `test_count`, `content_hash`, `image_tag`, `original_file_path`, `upstream_unique_ids`, `schedule`, and, when set, `secret_ref`, `timeout_seconds`, `memory_bytes`, `cpu_millicores`, `relation_name`, `seed_columns_hash` and `mode_type` (how a Python node writes its table); it holds no candidate-artifact URI.
`relation_name` is the relation a node's build writes, in its declared spelling, when it differs from `table_name` (an alias, or a versioned model's `<name>_v<version>`).
`seed_columns_hash` is a dbt seed's column fingerprint, set when its project's compile extras name the seed (see "Compile extras").
A versioned dbt model is one node per version: its `table_name` is `<name>.v<version>`, which is also dbt's selector of that version, so its `unique_id` is `<schema>.<name>.v<version>`, and its relation is its alias, which dbt defaults to `<name>_v<version>`.
`unique_id` is `"<schema_name>.<table_name>"` lowercased.
A python node's `schema_name` is the schema of its contract's `id`, which is lower case.
A dbt node's `schema_name` is the schema the manifest writes, in the project's spelling (a schema declared `Analytics` stays `Analytics`, while its `unique_id` and its contract's `id` are `analytics.<table>`), and every node's `table_name` keeps the table's declared spelling.
The identity key folds the table's case because the warehouse lookups that resolve a reference to a node already fold case (`NodeRegistry.to_lookup`) — two declarations differing only in case name one relation and must not mint two identities.
Each node's `upstream_unique_ids` entries are derived the same way (`UpstreamDep.unique_id`), so a downstream reader comparing a node's own `unique_id` against another node's `upstream_unique_ids` never misses a match over a case difference.
`node_type` is `dbt-model`, `dbt-seed`, `dbt-snapshot`, or `dbt-test` for a dbt node (dbt's resource type, with a tracked test's own resource type `test` mapped to `dbt-test`), `python-node`/`python-csv`/`python-api` for a python node, or `unknown-external` for a table that nodes read and no node builds (see the paragraph on unknown-external nodes below) — a contract's optional `kind` custom property selects among them (default `python-node`; `python-csv` has no `script` and reads exactly one `csvSource`, an `s3://` or `https://` location carried through unchanged onto the node's `csv_source`; `python-api` requires `script`, declares no reads, and may name a Kubernetes Secret in an optional `secretRef`).
A `python-api` node has no reads, so it has no upstream edges and is a root of its topology.
A Secret is accepted only on `python-api`, the node type whose `secret_ref` flag is set in the `node_type` vocabulary (generated as `NODE_TYPES_WITH_SECRET_REF` and pinned to the library's refusal by a test of the bundle parser), and its name must fully match `^continuo-api-[a-z0-9]([-a-z0-9]*[a-z0-9])?$` and be at most 253 characters (the library's rule, the same as the Go `model.ValidateApiSecretRef`, both pinned to one shared case fixture).
A Secret on any other kind, a malformed name, or a `python-api` node that declares reads is an invalid contract (`invalid_contract`).
A topology node carries `secret_ref` only when the contract sets it.
`test_count` is the number of dbt tests attached to the node: the parser's second pass walks every `resource_type: test` manifest node once and attributes it to `attached_node` when the manifest sets it (generic tests), else to each of `depends_on.nodes` that resolves to a tracked node (singular tests), counting each test at most once per target.
A model's `test_count` also counts each dbt unit test whose `depends_on.nodes` names it.

A test that tests at least one tracked node — regardless of whether that node's own project is declared on this release — is itself published as a `dbt-test` topology entry: its `unique_id` is dbt's own manifest unique_id (a test writes no relation, so it has no `<schema>.<table>` identity of its own), `compiled_code`/`dependency_sqls` hold its compiled SQL (the same assertion query dbt would run), and it carries no `owner` or `schedule_name` (empty strings) and is never scheduled.
Its `resolved_relation_id` is always `""` — a test writes no physical relation, so it can never claim, or collide on, a table.
A test whose `attached_node` (or, absent that, every `depends_on.nodes` entry) is not a tracked node is skipped entirely: neither counted nor published.
`test_count` stays on the topology artifact through promotion, and `catalog` reads it from the artifact `release.promoted:v1` references and persists it as `:Node.test_count`.

**Unknown-external nodes.**
A table that a node reads and no node of the release builds is published as one node of `node_type` `unknown-external`, whose runtime is `external` (nothing in continuo builds it).
Every node reads the tables its compiled SQL (dbt) or declared reads (python) name (`service/table_refs.py`, `referenced_tables`: every table once per catalog, schema and table, in first-seen order, with a CTE reference, a node's own qualified relation and a schema-qualified table with no name, such as a function call, left out, and an unqualified table that is not a CTE reference raising `UnqualifiedTableReferenceError`; a CTE reference is an unqualified name that names a CTE in scope where the name is used, so a qualified name is a table even when a CTE of the same name is in scope, and an unqualified name outside the scope of the CTE it matches is a table too — see "Dependency resolution rules").
Once every node has resolved cleanly, `domain/external.py` (`unknown_external_nodes`, a domain function that imports neither sqlglot nor the config and whose only side effect is appending an edge to the unknown-external table to the upstream deps of each reader) keeps the table of each such read unless it is built or a system relation: a table counts as built when a node that is not a dbt test writes it, under its declared name (`unique_id`) or under the name its build writes (`resolved_relation_id`, which differs for an aliased or versioned dbt model).
A reader of an aliased model names the relation the model writes, which the registry resolves to the model (see Pass 2), so the reader keeps its edge to the model.
A raw read that names an aliased model's declared name instead of its relation gets no edge and no unknown-external node: such a node would share the model's `unique_id`, and the read of a relation that does not exist fails at validation.
A table of the install's warehouse engine that the engine keeps for itself is a system relation and never a node (see "Dependency resolution rules").
A dbt test reads tables too, but a table only a test reads yields no node, and a test never gains an edge to one.
A dormant node is a node of the release, so the table it writes counts as built and never yields an unknown-external node, while the table of a dbt node the parse leaves out (no owner, or `local_stub`) yields one when a node reads it.
Each table left yields one node whatever the number of its readers or the spelling of its name: its `unique_id` and `resolved_relation_id` are `<schema>.<table>` in lower case, as are its `schema_name` and `table_name`; its `project_name`, `schedule`, `content_hash`, `image_tag` and `original_file_path` are empty, its `test_count` is 0 and its `upstream_unique_ids` is empty.
Each reader gains the node's `unique_id` in its own `upstream_unique_ids`, once, and nodes are added in `unique_id` order, so equal input produces equal artifact bytes.
The nodes are appended to the artifact after the build loop: they sit in no registry lookup, have no candidate object, no code-bundle entry and no image tag.
The database part of a three-part name decides only whether a read is a system relation: once the system relations are out, the registry lookup and this step both ignore it, so the same schema and table in two databases make one dep or one node.
`node_count` on `release.parsed:v1` counts them.

**Dormant nodes.**
A dbt model or snapshot that declares an owner and no tag is kept with an empty schedule: a dormant node (the library's `dbt.schedule`, which gives an untagged model and snapshot `""` and an untagged seed `"seed"`, and which the contract carries as its `schedule` property, left out for a dormant node).
It enters the topology artifact, the code bundle and the candidate schema like any node, with its project, `content_hash`, `image_tag` and file path, and its dbt tests count towards its `test_count` as for any model.
"Dormant" is never stored: `domain/dormant.py` (`is_dormant`) decides it from a node whose type a release builds (runtime `dbt` or `python`, other than `dbt-test`) and whose schedule is empty.
It is the same rule as `pkg/domain/model.IsDormant`, and `tests/fixtures/dormant_cases.json`, a byte-identical copy of `pkg/domain/model/testdata/dormant_cases.json`, pins the two to each other.
A python node is never dormant: its contract requires an owner and a schedule, and an ODCS contract missing `team.name` or the `schedule` property is `invalid_contract`.
`ReleaseTimings.add_nodes` counts the dormant nodes of each project for the `release parsed` line and the `continuo_topology_release_dormant_nodes` gauge.

**Content hash.**
A node's `content_hash` is `"sha256:"` followed by the lowercase hex SHA-256 of its parts joined by `|`.
The folds come from the pinned `continuo-contracts` library (`continuo_contracts.hashing`).
Each part is a bare lowercase hex SHA-256, with no `sha256:` prefix, or `""` when the node has no such part.
The one exception is a seed with no compile extras, whose source part is dbt's own checksum as written (see below).

A dbt node folds four parts, `fold4(source, shared, config, compiled)`, in `service/dbt_hashing.py`:

| Part | dbt model | dbt snapshot | dbt seed | dbt test |
|---|---|---|---|---|
| `source_hash` | SHA-256 of its `raw_code`, normalised (LF line endings, no outer whitespace) | same as a model | the SHA-256 of the seed file's bytes that its compile extras record; without an extras entry, dbt's `checksum.checksum` as written | SHA-256 of its masked `compiled_code` (else its `raw_code`, else the canonical JSON of the node) |
| `shared_code_hash` | the shared fold of its macros, functions, unit tests and project units | its macros, functions and project units | its macros, functions and project units | its macros and functions only (a test folds no project unit) |
| `config_hash` | SHA-256 of the RFC 8785 canonical JSON of its hashed config | same | same | same |
| `compiled_hash` | SHA-256 of its masked `compiled_code`; `""` when it has none | same as a model | `""` | `""` |

A seed or a test still passes its empty compiled part, so its last `|` stays.
A python node folds three parts, `fold3(source, shared, config)` (see "Python contract" below).

*Masking.*
A rendered text (compiled SQL, a rendered config value) is masked before it is hashed.
Masking replaces the manifest's `invocation_id`, its `run_started_at` in the ISO `T` form and in the space form, and the node's own `database` when it stands as a whole identifier (never inside `warehouse_stage`).
These values change with every compile or with the target, not with the code.

*Hashed config.*
The config part hashes the node's `config` with the library's denylist removed (`access`, `description`, `docs`, `freshness`, `grants`, `group`, `meta`, `tags`), every string masked, and nulls and empty containers dropped at every depth.
A test's `severity` is lower-cased.
It adds `relation`, the `schema` and `alias` the node writes, in their declared spelling.
A model whose contract is enforced also adds its declared `columns` in order (each column's `name`, `data_type`, `constraints` and `quote`) and its model-level `constraints`, masked like the rest.
A seed, snapshot or test adds no columns: dbt (1.12.0b1 with the postgres adapter) ignores a seed's `contract.enforced`, and a snapshot's enforced contract is not folded, as the library's `fingerprints.yaml` declares for `dbt-snapshot`; `contract.enforced` itself stays in the hashed config.
The node carries this dict as `hashed_config`.
`meta` is denylisted, so a `meta` change never moves a node.

*Shared part.*
The shared part is the library's `shared_fold` over the code units the node runs: one line per unit, the unit id, a NUL and the unit's digest, sorted by id, joined by LF, then hashed.
A node with no unit has `""`.
The units are:

- `macros`: every macro the node's build reaches that is not dbt's own (dbt's own are the packages `dbt` and `dbt_<adapter type>`).
  The walk starts from the node's `depends_on.macros`, the macros its `raw_code` calls inside `{{ }}` and `{% %}` blocks (so a macro called only in a block the compile did not render is still found), its materialization macro, and its strategy macro (an incremental model's `get_incremental_<strategy>_sql`, a snapshot's `snapshot_<strategy>_strategy`).
  It follows every macro's `depends_on.macros`, dbt's own included.
  At each step the root project's macro of the same name runs in place of a built-in one, as dbt does, and a root macro that calls the built-in it overrides walks that built-in too.
  A bare call resolves in dbt's order: the calling package, the root project, every other installed package, then the adapter's and dbt's.
  When only an installed package and a built-in define the name, both fold: dbt's parser resolves the bare name to the package's macro, while the namespace a node renders with runs the built-in one.
  The materialization macro is chosen as dbt chooses it: an adapter-specific one before a default one, then the root project before an installed package before a built-in one (an installed package's is passed over while the project requires explicit overrides of a built-in materialization and a built-in one exists).
  A macro's digest is the SHA-256 of its `macro_sql`.
- `functions`: every dbt function the node calls (the `function.*` ids of its `depends_on.nodes`), and every function those call, each once.
  A function's digest is the SHA-256 of the canonical JSON of its body record: `raw_code`, `language`, `arguments`, `returns`, each overload's `arguments`, `returns` and `raw_body`, its hashed config and its masked `compiled_code`, with every `description` removed.
  Each function's macro closure folds in as `macros` units.
- `unit_tests` (a model only): each dbt unit test whose `depends_on.nodes` names the model.
  Its digest is dbt's own checksum, or the SHA-256 of its canonical JSON without `created_at` when dbt wrote none.
- project units (a model, seed or snapshot): each `on-run-start` and `on-run-end` hook (an operation node, digest the SHA-256 of its `raw_code`, with the macros it reaches as `macros` units), the root project's `generate_schema_name` and `generate_alias_name` macros, and `project_flags`, the canonical JSON of the `flags` block of `dbt_project.yml`, when it is not empty.

A node's `code_unit_ids` lists every unit its shared part folds, sorted.

*Python contract.*
A python node's `source_hash` and `shared_code_hash` come from the producer CI, since they hash the script and its in-repo imports and assets, which never reach topology-controller.
Its `config_hash` is computed here: the library's `projection_hash` of the node's code projection (`continuo_contracts.python`), the SHA-256 of the canonical JSON of twelve keys (`schema`, `table`, `kind`, `script`, `reads`, `output_columns`, `extra_columns`, `config`, `secret_ref`, `mode_type`, `primary_key`, `assets`).
Its `content_hash` is `fold3` of the two CI parts and that config part.
A Python bundle carries only the two CI parts of each node, so a node's `config_hash` and `content_hash` are computed here from them, with no CI `content_hash` to compare.

*Refused input.*
A value the hashing refuses (a value canonical JSON cannot write, a unit id `shared_fold` refuses, text UTF-8 cannot encode) rejects the release as `invalid_artifact`, with a detail naming the node.
So does a manifest node, test or on-run hook whose field has a shape the hashing reads without the library (see "dbt contracts").
An ODCS contract the library cannot turn into a node, or a dbt contract it cannot generate or that fails its checks, is an invalid contract (`invalid_contract`, see "Python ODCS bundle" and "dbt contracts").

**Python ODCS bundle (`python`).**
A Python project keeps one ODCS v3.2.0 contract per node in its repository (`contracts/<table>.odcs.yaml`, or `contracts/<schema>.<table>.odcs.yaml`; `docs/contracts.md` is the authors' guide).
Its CI packs them with `continuo-runtime pack` into one `odcs-bundle.json` and uploads it to `<project>/<release_id>/odcs-bundle.json` before it posts the release.
The document is `{bundle_version: 1, project, producer: {continuo_python_runtime, continuo_contracts}, image_packages: {<package>: <version>}, nodes: [{path, text, source_hash, shared_code_hash}]}`: each node entry holds a contract file's repository path (ending in `.odcs.yaml`), the file's text as written and the two hash parts the CI computed (bare hex, `shared_code_hash` `""` when the node has none).
`service/odcs_bundle_parser.py` (`parse_odcs_bundle`) reads it in two layers.

- The bundle as a whole is read strictly.
  Any fault refuses it whole as `InvalidOdcsBundleError`, which the handler publishes as `invalid_artifact` with the detail `<project>: <message>`, the message as written for the author: bytes that are not UTF-8 JSON, a document that is not an object, a `bundle_version` other than 1 (a higher one is named as newer than the install reads), a key unknown or missing at the top, in `producer` or in a node entry, a mistyped field, a `project` other than the one the manifest key declares, a path that does not end in `.odcs.yaml`, two entries with one path, a producer `continuo_contracts` that is not `X.Y.Z`, and a producer `continuo_contracts` newer than the installed library (`the bundle was written by continuo-contracts <x> and this install runs <y>: upgrade continuo, or pin an older runtime`; a bundle of an older library is always read).
  Once every contract has been read, two valid contracts of the bundle that declare one id refuse the bundle too, naming the id and the paths (`two contracts declare <id>: <path> and <path>`): each passes its own checks, so neither file is wrong by itself.
  One unique id is one contract of a project's bundle.
  Two projects that declare one unique id are not a bundle fault: see "Contract bundle" below.
- Each contract is read on its own, in path order whatever order the bundle lists them: `continuo_contracts.yaml_strict.load`, then `ContractValidator.check` (`service/contract_validation.py`), then `node_from_odcs` and `build_python_node` (`service/python_node_builder.py`), then a check that the node's unique id equals the contract's `id`.
  - *The validator's cache.*
    `ContractValidator` runs the ODCS JSON schema check and remembers its answer per document, keyed by the SHA-256 of the document's canonical JSON, for up to 100,000 documents across releases (the oldest is forgotten first), the same cache that holds the dbt contracts' checks.
    It then runs continuo's rules, which read the file's path and the release's project and so run on every check.
    `main.py` builds the one validator of the process and hands it to every `CandidateManifestHandler`, which gives it to the parse of each manifest, so what it remembers outlives a release.
  - *A failed contract.*
    A contract that fails any of these steps is not an exception.
    It becomes one `FailedNode` of kind `invalid_contract`, with its file path, its declared kind (`python-node` when it declares none that is a python kind) and a detail that joins every issue as `<path>: <message>` with `; `.
    Its node id is the contract's `id`: in lower case when the id has the shape `<schema>.<table>`, as written otherwise, and the path when it has none.
    Each issue is counted under the stage `validate` and the library's reason (`strict_yaml`, `odcs_schema`, `api_version`, `identity`, `file_name`, `project`, `missing_field`, `unknown_property`, `refused_property`, `refused_field`, `kind_rule`, `column_type`, `primary_key`, `value`).
  - *The id check.*
    The library accepts an id whose ASCII letters are in lower case, while a node's unique id is the id lowered with every letter.
    So a non-ASCII capital (`analytics.Ölstand`) would key the node and its contract under two ids.
    Such a contract is one issue `id`, reason `identity` (counted under the stage `validate`): `id: <contract file> declares the id '<id>', and continuo names its node '<unique_id>': write the id in lower case`.
  - *A valid contract* becomes a `ManifestNode` (`build_python_node` in `service/python_node_builder.py`).
    Its `kind` custom property selects `python-node` (the default), `python-csv` or `python-api`.
    `team.name` is its owner, and its `schema` object's properties are its output columns.
    The custom properties `schedule`, `criticality`, `script`, `readQueries`, `csvSource`, `secretRef`, `timeoutMinutes`, `memory`, `cpu`, `modeType`, `extraColumns`, `assets` and `config` set the node's other fields, and the `primaryKey` columns are a key only on an upsert node.
    The node keeps its contract (`NodeContract`: family `python`, the document, the file's path and the SHA-256 of its text).

The parse returns the valid nodes (each with its contract), the failed contracts (`ParsedArtifact.failed`) and the producer's provenance (`continuo_python_runtime` and `image_packages`).
A bundle with no node entry is an empty artifact, which the handler fails as `<project>: bundle declares no nodes` (`invalid_artifact`); a bundle whose every contract is invalid is not empty and fails `invalid_contract`, naming each one.
The failed contracts are held until the resolve step and published with the failures of the valid nodes in one `publish_failed`, so one rejection names every invalid contract of the release.
A valid contract can still turn out invalid at the resolve step, which lists the tables each node's read queries name: a table the contract cannot list as `<schema>.<table>` (an empty part, or a part that holds a dot, whitespace or a control character, as a quoted identifier can) makes the node a failed node of kind `invalid_contract` naming each such table (`readQueries: table <schema>.<table> cannot be listed as <schema>.<table>: <reason>`; `invalid_contract_reads` in `service/contract_bundle.py`), counted under the stage `normalise` and the reason `value`.

**dbt contracts.**
Every dbt model, seed and snapshot that the manifest's gates keep gets an ODCS contract in `parse_manifest` (`service/parser.py`), from `continuo_contracts.dbt`: `dbt.generate(node, tests, manifest=manifest)` writes it from the node's manifest entry and the tests `dbt.tests_by_node` joins to it, inside the `contract_generation` stage, and `ContractValidator.check_dbt` checks it inside the `contract_validation` stage.
`generate` is called only for a node `dbt.skip_reason` keeps.
A dbt test and an unknown-external table have none.
The parser's own test pass (the `test_count` and the `dbt-test` nodes) does not read `tests_by_node`, so it counts a disabled test that `tests_by_node` leaves out.

- *The run facts come from the contract.*
  `dbt.run_facts(document)` gives the node's `table_name`, `resolved_relation` (the `physicalName`), `project_name`, `node_type` (the `kind`), `schedule_name`, `criticality`, `owner`, `original_file_path`, `materialized`, `timeout_seconds` (`node_timeout.timeout_seconds` of `timeoutMinutes`, `None` when the contract sets none) and `memory_bytes` and `cpu_millicores` (`node_job_size.asked_job_size` of `memory` and `cpu`, each `None` when the contract asks for none).
  Everything else comes from the manifest: the `schema_name` (the schema the project declares, in its own spelling, which dbt builds the relation under and validation's `PROD_SCHEMA` names, while the contract's `id` and the node's `unique_id` hold it in lower case), the SQL, `raw_code`, `config`, the hash parts and `content_hash`, `hashed_config`, `code_unit_ids`, `declared_columns`, `full_refresh`, a seed's columns and the `test_count`.
  The edges come from the compiled SQL.
  The contract's `NodeContract.path` is the run facts' `original_file_path`.
- *The node's contract* is a `NodeContract` (`domain/model.py`): `family` (`dbt` or `python`), the `document`, the `path` (a dbt node's `original_file_path`, as the run facts give it) and `source_sha256` (`Generated.source_sha256`, the SHA-256 of the manifest fields the contract was generated from).
- *The checks.*
  `check_dbt` runs the library's `validate_dbt_contract` through the same `ContractValidator` and cache as a python contract: the cache holds up to 100,000 documents across releases, so a large estate's dbt contracts do not push its python contracts out.
  Each lookup is counted as a `hit` or a `miss`.
- *A failed contract.*
  A node whose contract the library cannot generate (`DbtNodeError`: a field in a shape it cannot read, or a manifest entry with no `config.materialized` or no `original_file_path`) or whose generated contract has issues is not an exception: it becomes one `FailedNode` of kind `invalid_contract` with its project, its `original_file_path` (both read tolerantly, since the library may have refused the field) and, as its detail, the library's message (which starts with the node's id) or every issue as `<path>: <message>` joined with `; `.
  Its node id is the contract's `id`, or the manifest's id when the library cannot read the schema or the name.
  A `DbtNodeError` is counted under the stage `generate` and the reason `manifest_shape`, each issue under the stage `validate` and the library's reason.
- *A relationships test with no target in the manifest.*
  `generate` resolves the target of a strict dbt `relationships` test (the generic test `relationships` in the namespace `dbt`, or with none and dbt's own macro `macro.dbt.test_relationships` first among its `depends_on.macros`, and with an `attached_node`: the only test whose target it resolves) from the entry of its `depends_on.nodes` beside `attached_node`, and raises `DbtNodeError` for an entry the manifest holds neither in `nodes` nor in `sources`.
  A manifest the baseline uploader wrote (`dbt/dbt_upload`, `filter_manifest`, which drops every `local_stub` model and keeps the tests) can name such an entry, so `parse_manifest` gives `generate` each such test as a shallow copy without the entries the manifest does not hold (`_HeldTargets`, one copy per test, chosen by `_resolves_its_target`, which mirrors the library's reading).
  Any other test, one that runs a project's own macro of that name or has no `attached_node` included, is given as the manifest holds it, since the library writes it as `custom` whatever its target is, so the node's `source_sha256` reads the manifest's `depends_on.nodes`.
  With no target, the library writes the test as a `custom` rule that keeps its `to` and `field`, and the reader's contract is valid.
  A target the manifest holds stays, so a relationship to a `local_stub` model the manifest still holds is kept.
  The manifest itself never changes, so the hashes and the parser's own test pass read it as written.
  `ParsedArtifact.relationship_tests_without_target` counts such tests, and the handler logs one `WARN` per release (see "Logs").
- *The id check.*
  The library writes a contract's `id` as `<schema>.<table>` lowered as one string, while the node's unique id is `relation_key` (`domain/model.py`) of the declared schema and the table, each lowered on its own.
  The two can differ where `str.lower` writes a capital `Σ` in another form, which depends on the letters around it (`DATAΣ.Orders`: `dataσ.orders` joined, `dataς.orders` apart), and the parse compares them and rejects a difference.
  The bundle keys a contract by its node's unique id, and catalog's reader refuses a whole bundle with an entry whose document carries another id, so `_contract` adds one issue `id`, reason `identity` (counted under the stage `validate`), to the node's other issues: `id: the contract's id is '<id>', and continuo names its node '<unique_id>': the schema '<schema>' and the table '<table>' lower-case differently apart than joined, so rename the schema or the table`.
  The node is one `FailedNode` of kind `invalid_contract` naming every issue.
- *A seed's header.*
  A seed the compile extras name is also compared with its CSV header: `dbt.seed_header_issues(declared, header)` gives one message for each column in the header and not declared (`<column> is in the CSV header but not declared`), in the header's order, and each column declared and not in the header (`<column> is declared but not in the CSV header`), in the declared order.
  Names compare exactly, the order of the columns does not count, and a seed that declares no column has every header column reported.
  A seed with such a difference, or with contract issues as well, is one `FailedNode` of kind `invalid_contract`: its contract issues first, then the header's messages, and, when there is a header message, a detail that starts with the seed's manifest id (`seed.shop.countries: name is in the CSV header but not declared`).
  Each column is counted under the stage `validate` and the reason `seed_header`.
  A seed that the extras do not name (no `compile-extras.json`, or one that leaves the seed out) has no known header: it is kept, not compared, and listed in `ParsedArtifact.unchecked_seeds`, and the handler logs one `WARN` per release after the last manifest's parse (see "Logs").
  A package seed that has an owner and a tag is kept and compared when the extras name it.
  The seed's extras are fingerprinted (`seed_columns_hash`) as soon as its contract is generated, before the header is compared, so a header column or column type that canonical JSON cannot write (a lone surrogate) is refused as `invalid_artifact` and never reaches a rejection.
- *Which error is which.*
  A `DbtNodeError` from one of the two calls that read a model, seed or snapshot, `dbt.skip_reason` and `dbt.generate`, is that node's `invalid_contract` (named by `dbt.unique_id` when the library can read it, else by the manifest's id: a `unique_id` that fails is no cause of its own).
  A `DbtNodeError` from `dbt.manifest_project` or `dbt.tests_by_node`, which read the manifest as a whole, blames no node's contract: it is an `InvalidNodeSettingError` (`invalid_artifact`), counted under `generate` and `manifest_shape`.
  A dbt test's `fqn` that `dbt.node_project` cannot read, and a kept node or a test with no `fqn`, are `InvalidNodeSettingError` (`invalid_artifact`) too, not counted.
  Any other exception from the library (a `KeyError` out of `generate`, a `CanonicalJsonError` out of the check, since `generate` never returns a contract that canonical JSON cannot write, or run facts the topology cannot take, such as a `kind` that is not a `NodeType`) is a defect: `ContractGenerationError`, which the handler logs at `ERROR` with its traceback and publishes as `internal` with the detail `<project or path>: <message>`, never as `invalid_artifact`.
  A manifest node, test or on-run hook that is not an object, or whose `raw_code`, `compiled_code` or `database` is not text, whose `depends_on` is not an object, or whose `depends_on.macros` or `depends_on.nodes` is not a list of text, a `nodes` that is null, a `macros`, `functions` or `unit_tests` that is not an object, and an entry of those three that is not an object, is an `InvalidNodeSettingError` too, named `manifest: <field> must be <shape>, got <type>` (`nodes.<id>.<field>`, `macros.<id>`, and so on): `parse_manifest` runs `service/manifest_shape.py` right after `dbt.manifest_project` and `dbt.tests_by_node` (which refuse `nodes` that is not an object, and a node that is not an object, with their own message), because the hashing reads these fields without the library and a wrong shape would fail the fold with an `AttributeError` that the consumer retries.
  It is counted once, under `generate` and `manifest_shape`.
  A null node field reads as an empty value, and so does a null `macros`, `functions` or `unit_tests`.
  A node of a kind the parse never reads is not checked.
  Text UTF-8 cannot encode in a rejection is handled when the rejection is published (see "Text UTF-8 cannot encode").
- *Reads.*
  A dbt contract lists the tables its compiled SQL names and the reads the node declares (`config.meta.continuo.reads`).
  The resolve step's `invalid_contract_reads` (`service/contract_bundle.py`) refuses a table or a declared read that cannot be listed as `<schema>.<table>` as a failed node of kind `invalid_contract` (`compiled SQL: table <schema>.<table> cannot be listed as <schema>.<table>: <reason>`, `reads: "<entry>" cannot be listed as <schema>.<table>: <reason>`), counted under the stage `normalise` and the reason `value`.
- *Progress.*
  `progress` is called after each model, seed or snapshot that a gate does not leave out, its failed node included.

**Contract bundle.**
Every release that publishes `ok` writes one contract bundle: the stored form of every contract it carries, a dbt node's and a Python node's, at `tenants/default/topologies/<release_id>/contracts.json.gz` beside its topology artifact.
A release with no contract, an empty release among them, writes one with no contract.
A failed release writes none.

- *Stored form and hash.*
  `store_contracts` (`service/contract_bundle.py`) runs after the resolve step, in the `canonical_hashing` stage.
  For each node with a contract it calls the library's `normalise_python(document, project, reads)` for a python node and `normalise_dbt(document, reads=...)` for a dbt node, where `reads` are the tables the resolve step found in the node's read queries or compiled SQL (`TableRef`s: a system relation of the engine left out, the catalog part dropped, each written `<schema>.<table>`; the library lower-cases, sorts and de-duplicates them).
  A dbt contract's `reads` custom property holds those tables joined with the reads the node declares.
  The stored form of a python node is the authored document with what continuo fills in: the `project` and `kind` (`python-node` when the author wrote none) custom properties, `status: active`, `version: "0"`, the table's `physicalName`, each column's `logicalType` derived from its `physicalType`, and the `reads` custom property of the schema object.
  `contract_hash` is `"sha256:"` and the SHA-256 of the RFC 8785 canonical JSON of the stored form without its root keys `apiVersion`, `kind`, `status` and `version`.
  Between a contract's stored form and its hash, `store_contracts` calls the `bind` callback the handler passes (`bind_contract`, see "Ontology"), so the hash is that of the form the ontology switch decides.
  A contract reaching this step passed every check, so a library error here is a defect: it is logged (`candidate: the library refused a contract that passed every check`), counted under the stage `normalise` or `hash` with the reason `value`, and the release fails `internal`.
  Once a contract's stored form is made, `store_contracts` replaces the node's `NodeContract` by one whose `document` is `None` (its family, path and `source_sha256` kept): nothing reads the producer's document after this step, and a release of 10,000 dbt models would otherwise hold every generated document (about 110 MiB beyond the stored forms, which share their strings) through the code bundle and the bundle writes.
  A contract whose document is gone already raises `ValueError` (stored twice).
- *Shared ids.*
  The bundle keys a contract by unique id and cannot hold two, so `shared_unique_ids` (`service/contract_bundle.py`) names every unique id that more than one node of the release declares (a dbt test, which writes no relation, aside), each with the projects that declare it, sorted, so the answer does not depend on the order of the manifests.
  Two projects that both declare `analytics.daily_kpis` are release-controller's to reject, not a parse fault: the handler leaves every contract of such an id out of the bundle (`store_contracts` gets only the nodes whose id is not shared), publishes `ok`, and release-controller rejects the release `duplicate_table`, naming both projects.
  The handler logs one WARNING for each such id that has a contract (`candidate: a unique id more than one node declares has no contract in the bundle`, with `release_id`, `unique_id` and `projects`).
  The resolve step keys each node's read tables by `ManifestNode.node_key`, the pair (project, unique id), so the reads of one node never replace another's, and each of the two nodes keeps its own upstreams in the topology.
  `build_contract_bundle` still raises on two contracts of one id, as a guard against a caller that left one in.
- *Document.*
  `build_contract_bundle` writes `{schema_version: 1, tenant_id, release_id, odcs_schema_sha256, continuo_contracts, ontology, provenance, summary, failures: [], timings, contracts}`, `ontology` being `null` with the ontology switch off and an object otherwise (see "Ontology").
  `odcs_schema_sha256` names the ODCS schema the contracts were checked against and `continuo_contracts` the library that stored them.
  `provenance` maps each Python project to `{continuo_python_runtime, image_packages}` from its producer bundle, and holds nothing for a dbt project.
  `summary` is `{contracts, by_family: {dbt: n, python: n}, invalid: 0, skipped: 0}`, with no key for a family that has no contract and `by_family` empty for a bundle with no contract.
  `contracts_by_family` (`service/contract_bundle.py`) gives that count.
  The handler publishes the stored bundle's count as the event's `contracts_by_family`, which the writer returns on `ContractBundleRef.by_family` (see the write-once rule below).
  `timings` holds `stages_ms` of every stage that ran before the bundle's own write (a stage that did not run has no entry), the `nodes` and `columns` of every runtime and the `validation_cache` counts (`hit`, `miss`).
  `contracts` maps each unique id to `{family, project, contract_hash, content_hash, source: {path, sha256}, document}`, `family` being `dbt` or `python`, `document` the stored form and `source` a python contract's file path in the repository and the SHA-256 of its text, or a dbt node's `original_file_path` and the SHA-256 of the manifest fields its contract was generated from.
- *Bytes.*
  The object is the RFC 8785 canonical JSON of the document, gzipped with no timestamp and no file name, stored with `Content-Type: application/gzip` and no `Content-Encoding`, so no client decompresses it in transit and a reader downloads exactly the bytes the events' SHA-256 covers.
  `ContractBundleWriter` writes those bytes a piece at a time (`gzipped_canonical_json`): the document's members and the entries of its `contracts` map, each in the UTF-16 code unit order of its key (RFC 8785's order, in which a character beyond the BMP sorts before U+E000 to U+FFFF), each value through `canonical_json` on its own, into `zlib.compressobj(9, DEFLATED, 31)`, whose gzip header is patched as `gzip.compress` patches it (no timestamp, OS byte 255).
  The result is byte for byte `gzip.compress(canonical_json(document), mtime=0)`, while the canonical JSON of the whole document (57.5 MiB at 10,000 models, and about 400 MiB of pieces, text and bytes while one call builds it) is never held: the write holds the compressor, one entry's text and the 3 MiB of output.
  `tests/fixtures/contracts_v1.json`, a byte-identical copy of `pkg/contractbundle/testdata/contracts_v1.json`, pins the builder's output to what the Go reader decodes.
- *Write once.*
  The document records the parse's own timings, so a second parse of the same release (a redelivered request, or a delivery another replica reclaimed while its first handler still runs) would produce other bytes, while an event may already carry the first checksum.
  So `ContractBundleWriter` (`adapters/contract_bundle_writer.py`) reads the key first.
  An object already there is kept, and its reference (the URI and the SHA-256 of the stored bytes) is returned, with the stored bundle's `summary.by_family`: the bundle catalog reads is that one, which may hold other contracts (an earlier version of topology-controller stored it and stopped before it published).
  - With no object there, it creates one with a conditional put (`If-None-Match: *`), which the store applies only while the key is empty.
    A `412 PreconditionFailed`, or a `409 ConditionalRequestConflict` while another writer's conditional put is in progress, means another writer got there first: the writer reads the key again and returns the stored bytes' reference.
    While nothing is readable yet it puts again after a short wait (0.2 s, doubling), five puts at most.
    A conflict that never settles, and every other put failure, reaches the caller: the consumer waits out an unsettled 409 like an outage, so the redelivered message's read finds the other writer's object.
    Every writer of a release therefore returns the checksum of the one object the store holds.
  - A bundle stored by an earlier parse is kept even after an upgrade of the library, so its `continuo_contracts` can differ from the `continuo_contracts` of the event that names it.
  - *The stored counts.*
    When the store holds the writer's own bytes (it created the object, or the winner of a race stored the same bytes), the counts are the document's `summary.by_family`, and nothing else is read.
    Otherwise they are read from the stored bytes the first read fetched, with no second read: the bytes are inflated a mebibyte at a time and only the last mebibyte is kept, since keys sort in canonical JSON and `summary` comes after the large `contracts`, followed only by `tenant_id` and `timings`.
    The last `"summary":` key there (after a `{` or a `,`, since a quote inside a string is escaped) is decoded with `raw_decode` and accepted when the members after it close the document; a key named `summary` nested in a contract's document is followed by its own container's closing bracket first.
    Any other layout (spaces, another key after `timings`, an end longer than a mebibyte) is decoded whole.
    A stored object that is not gzip, cut short, whose JSON cannot be decoded, or whose `summary.by_family` is not a mapping of non-negative integers raises `UnreadableContractBundleError` (`service/errors.py`), and the release fails `internal`: the object is written once, so a redelivery meets the same bytes.
  - The read needs `s3:GetObject` and `s3:ListBucket` on `tenants/`.
    A 404 (`404`, `NoSuchKey`, `NotFound`) is a missing object.
    A 403 or any other error is raised, so a release whose bundle cannot be read fails `internal` (an outage pauses the consumer instead), never overwriting bytes an event may already name.
- *Order.*
  The bundle is written after the code bundle and before the topology artifact, and the outcome is published last, so a published reference never dangles.
- *Readers and life.*
  `release-controller` stores the reference on the run and carries it on `release.promoted:v1`; catalog's `catalog-release-contracts` group reads the bundle of each promotion (`components/catalog.md`), and agent-remediation reads the package list of a rejected release's image from it (`components/agent-remediation.md`).
  Every Go reader decodes it with `pkg/contractbundle.Decode`, which checks the SHA-256 before it reads a byte, caps the object at 64 MiB and the document at 512 MiB, reads only `schema_version` 1 and refuses a document with no `release_id` or a contract with no unique id, each failure permanent.
  The bundle is immutable.
  `release-controller`'s retention deletes it with the other objects of a run that was never promoted; a promoted run's bundle is kept, since its contracts ran in production.

**Ontology.**
A manifest of kind `ontology` is the install's company ontology: one YAML file, `<project>/<release_id>/ontology.yaml`, released by the one project of that kind (release-controller refuses a second).
It declares no node, so the handler takes it out of the set before any manifest is parsed (`ManifestKind.ONTOLOGY`; `S3Source` gives each file the `release_id` of its key's folder).
`ONTOLOGY_ENABLED` decides what the handler does with it.
`config.ontology_enabled()` reads `true` or `false` (unset or empty is `false`, any other value raises `RuntimeError` naming the variable), `config.validate()` calls it so a bad value stops the process at boot, and `main.py` passes the result to the handler once.

- *Switch off.*
  The file is not read: the handler logs `candidate: the ontology switch is off, so the ontology is ignored` (`INFO`, `release_id` and `project`) and the `ontology` stage does not run.
  Each contract is stored with its ontology part taken away (`ontology.strip`: the bindings and the ontology links), so a contract that writes bindings stores and hashes as one that writes none, and the bundle's `ontology` value is `null`.
- *Two ontology manifests* in one release are `invalid_artifact` whatever the switch says (`an install has one ontology: the release carries one from <a> and one from <b>`, the projects sorted).
- *Reading the file.*
  With the switch on, `load_release_ontology` (`service/ontology_binding.py`) reads it inside the `ontology` stage, before any manifest: as UTF-8 text, then `ontology.load`, then the library's `ontology` rule over the file alone.
  A file that is not UTF-8, that the library refuses, that has an error of its own, or whose key names no release id publishes `failed` with `invalid_artifact` and a detail led by the ontology project, after each error of the file's own rule is counted under `("ontology", "ontology")`.
  A loaded file is logged (`candidate: the release's ontology is loaded`, `INFO`, with `release_id`, `project`, `ontology_release_id`, `sha256` and `declared_projects`).
  A release that carries an ontology and no node manifest publishes `ok` with an empty topology and an `ontology` value.
- *Stored form.*
  `bind_contract` runs for each contract inside `store_contracts`, in the `canonical_hashing` stage: `ontology.strip` with the switch off, the stored form as written with the switch on and no ontology, and `ontology.resolve` with an ontology.
  `resolve` fills only a contract whose project the ontology declares: its `domain`, a link `continuo-ontology:<Thing>[.<field>]` on the table and on each bound column, the `property` binding of an unbound column named like a key part or a property of the thing, the type of a bound property, `classification: personal` for a personal one and `primaryKey` for a key part.
  The contract of any other project stays as it is.
- *The check.*
  Once every node has resolved and every contract is stored, and only when an ontology is loaded (so never for a release that has a failed node), `ontology_check.check(ontology, <the stored forms>, rules=RELEASE_RULES, progress=...)` runs inside the `ontology` stage: the rules `contract`, `coverage`, `quality`, `privacy`, `access`, `order` and `drift`.
  The library calls `progress` after each contract, so the liveness heartbeat stays fresh on a large estate.
  Each error is counted under `("ontology", <rule>)`.
  An error that names a contract fails that contract's node: one `FailedNode` of kind `invalid_contract` (the node's id, project, source path and type) whose detail is `ontology <rule>: <message>` for each error of the node, joined with `; `, and the release publishes `failed` with `invalid_contract` and the failed set sorted by node id.
  An error that names no contract fails the release as `invalid_artifact`, with the detail `<ontology project>: ontology <rule>: <subject>: <message>` and no failed node.
  A finding that names a contract the release does not hold is `internal`.
  No node of the ontology project fails: each failed node of an ontology release belongs to another project whose binding the ontology breaks.
  `invalid_contract` is not healable, so no remediation trigger follows.
- *The bundle's `ontology` value.*
  `ontology_envelope` gives `null` with the switch off.
  Otherwise it is `{enabled: true, project, release_id, sha256, declared_projects, findings}`: the ontology project, the release that wrote the file (not necessarily the one being parsed) and the SHA-256 of the file's text, each `null` and `declared_projects` empty when no ontology is released.
  `findings` lists every warning and information finding, the check's and the file's own, sorted by severity, rule, subject and message, each `{severity, rule, subject, message, contract_id}`.
  With no ontology released it holds one warning: rule `contract`, subject `ontology`, message `the ontology switch is on and no ontology is released: bindings are kept as written and not checked`.
  The `release parsed` line counts the findings by severity (`ontology_warnings`, `ontology_information`, each only when found).
- *Text UTF-8 cannot encode.*
  The event that reports a failure is encoded as UTF-8.
  `CandidateManifestHandler._fail`, which every rejection goes through (a manifest's, a bundle's and the resolve step's), publishes a failure whose detail, or a failed node's id, project, file path or detail, holds text UTF-8 cannot encode (a lone surrogate that a manifest, a bundle or the release request's project name can carry as a JSON or YAML escape) as `invalid_artifact`, whatever its kind was, with no failed node and the detail `release <release id>: the failure holds text UTF-8 cannot encode (<the first such text, ascii-escaped and cut at 500 characters>)`.

**Compile extras.**
A dbt manifest does not carry a seed's file bytes, its CSV header, the `flags` block of `dbt_project.yml` or the versions of the installed dbt packages.
The compile Job writes them to `compile-extras.json` and uploads it beside the manifest, at `tenants/<tenant>/projects/<project>/<release_id>/compile-extras.json`, sealed (see `components/execution-controller.md`).
The document is `{version: 1, project, release_id, seeds: {<seed unique_id>: {sha256, header, column_types}}, project_flags, packages}`.
topology-controller fetches it inside the `download` stage, from the same prefix as each dbt manifest.
A missing object (404, `NoSuchKey`, `NotFound`) means no extras and logs one INFO line.
A 403 also means no extras and logs a WARNING naming the key, since the object sits beside the manifest the same credentials just read: granting `s3:ListBucket` on the manifest prefix turns a missing object into a 404.
Any other S3 error propagates like a failed manifest download, so the message is not ACKed and runs again: a connection error or 5xx pauses the consumer first, and any other error is retried until its fifth delivery dead-letters it.
An extras document that does not parse, has another `version`, holds a value of the wrong shape or names another project than the manifest's declared project rejects the release as `invalid_artifact`.
Its `release_id` is not checked.

With extras, a seed's header is also compared with the columns its contract declares (see "dbt contracts").
A seed's source part is the SHA-256 of its file bytes, and the seed carries `seed_columns_hash`: `"sha256:"` and the SHA-256 of the canonical JSON of `{column_types, header}`.
Without an entry for a seed, its source part stays dbt's checksum.
For a seed over 1 MiB that checksum is dbt's `path` checksum, which does not change with the file's content.
The handler logs one WARNING per such seed and lists it in the code bundle's provenance.
`project_flags` feeds the `project_flags` project unit, and `packages` feeds the provenance.

**Task timeout.**
A node's domain team declares its task timeout in minutes, and the topology carries it as `timeout_seconds`.
For a dbt model, seed or snapshot the declaration is `meta.timeout_minutes`, which dbt resolves from the project, folder and model `meta` into the node's `config.meta`, and which the node's contract carries as the `timeoutMinutes` property; a dbt test carries none.
For a python node it is the optional `timeoutMinutes` custom property of its ODCS contract.
Both kinds accept only an integer from 1 to 10,080 minutes (one week): the library's contract check refuses a `bool`, a string, a float, zero, a negative number or a larger one, and `domain/node_timeout.py` holds a python node's bounds.
An absent or null value means the node declares none, and so does an empty value of a dbt node (`""`, `[]` or `{}`).
An invalid value makes the contract an invalid contract (`invalid_contract`, see "Python ODCS bundle" and "dbt contracts"), naming the node and the field, and the release publishes no topology.
`meta` is outside `config_hash`, so declaring or changing a timeout never changes a node's `content_hash`.
Once the release is promoted, `run-controller` sends the timeout with every dispatch of a task at the node (a node that declares none gets the install's `TASK_TIMEOUT_SECONDS`), and the task's Job runs it at most: its pod's deadline, which the recipe execution-controller writes carries, is the start timeout plus that timeout, counted from the moment the pod has a machine (see `components/execution-controller.md`, "Recipes").

**Memory and CPU.**
A node's team may ask for more memory or CPU for the node's Jobs than its size group gives, and the topology carries what it asks for as `memory_bytes` and `cpu_millicores` (thousandths of a core), each left out when the node asks for none.
For a dbt model, seed or snapshot the declaration is `meta.memory` and `meta.cpu`, which dbt resolves from the project, folder and model `meta` as it does the timeout, and which the node's contract carries as the properties `memory` and `cpu`; a dbt test carries none.
For a python node they are the optional `memory` and `cpu` custom properties of its ODCS contract.
The `continuo-contracts` library alone reads both values (`continuo_contracts.job_size`: `memory_bytes`, `cpu_millicores`), for its contract check and for the topology (`service/node_job_size.py`), so a value that passed the check always converts: memory is a whole number of `Mi` or `Gi` from 64Mi to 1Ti, and CPU a number of cores with at most three decimals, or of thousandths of a core (`500m`), from 50m to 64 cores.
An invalid value makes the contract an invalid contract (`invalid_contract`), naming the node and the field, and the release publishes no topology.
Like a timeout, neither is part of a node's `content_hash`, so a release that changes nothing else is promoted with no validation.
topology-controller does not compare them with the maximum Job size, which release-controller does right after the parse (see "Processing" in `components/release-controller.md`).

`release-controller` diffs `content_hash` against the live release to derive the changed-node set for the validation gate, detecting model SQL, seed CSV, snapshot, compiled SQL, macro, function, unit test, project hook and config changes uniformly — a macro edit, a `var()` that changes the compiled SQL or a config change re-validates every node that depends on it even when those nodes' own `.sql` is untouched.

topology-controller writes no SQL for validation.
A python node's validation spec is the object its validation Job fetches to build that node: `PythonSpecBuilder` (`service/python_spec.py`) uploads it to `tenants/<tenant>/candidate-sql/<release_id>/candidate_<unique_id>.json`, timed as one run of the `candidate_upload` stage.
Neither the topology artifact nor the stream names the key, because `release-controller` derives the same key from the release id, unique id and node type (`pkg/topologyartifact.CandidateObjectKey`, which gives a key only for a python node type).
The spec is `{reads, output_columns, config}`, where `reads` is the node's declared read queries (from its contract, sorted by read name) exactly as written, never pointed at any schema: the validation runtime points each read at the candidate schema itself, from the table list release-controller sends.
`output_columns` and `config` are the contract's declared output shape and physical-layout config, carried through unchanged.
A `python-csv` node has no SQL reads (`dependency_sqls` is always empty, so `reads` uploads as `[]`); its spec instead gains a `csv_source` key holding the contract's `csv_source` uri verbatim, so the validation runner range-fetches the file's header and checks it against `output_columns` instead of running a SELECT.
The `csv_source` key is present only for a `python-csv` node.
A dbt node gets no candidate object.
Its validation reads the compiled SQL its project's compile Job stored beside the manifest (`tenants/<tenant>/projects/<project>/<release_id>/compiled/<unique_id>.sql`, named by dbt's own unique_id), exactly as dbt wrote it, with production schema names.
So each dbt node of the topology artifact carries `manifest_unique_id` (its unique_id in its project's manifest, such as `model.shop.orders`; a dbt test's equals its `unique_id`) and `manifest_release_id` (the release whose compile Job wrote the manifest the node was read from: the release itself for its own project, an earlier release for a project read from production, taken from the manifest's S3 key), from which `release-controller` builds the node's `candidate_artifact_uri`.
A dbt seed and an `unknown-external` node have nothing to build from SQL.
`ManifestNode.compiled_code` is dbt's compiled code of a dbt node (empty for a seed and a python node); it feeds the code bundle.
An S3 connection error or 5xx during any upload pauses the consumer and retries the message without rejecting the release; any other upload error is fatal: the handler publishes `status=failed, failure_kind=internal` and ACKs.
`image_tag` on each node is joined from the request's `image_tags` map by the node's `project_name`; a project the map names no tag for keeps an empty tag.

`code_bundle_uri` is a top-level `s3://` URI pointing to a single code-bundle contract document for the whole release, uploaded to `code-bundles/<release_id>/bundle.json` (`contract_version: 1`).
The document is `{contract_version, release_id, nodes, shared_code, tests, provenance}`; `dbt-test` nodes and `unknown-external` nodes are excluded from `nodes` — a test is never a fix target and, having no relation of its own, is never read as source by the remediation LLM either, and an `unknown-external` node has no code of continuo's to read.
For every other node, `nodes` is keyed by the same `schema_name.table_name` unique_id and carries, per node, `runtime` (`"dbt"` or `"python"`), `raw_code`, `compiled_code` (the node's compiled SQL as dbt wrote it — empty for a python node, which has no compiled SQL), the node's resolved `config`, the four hash parts (`source_hash`, `shared_code_hash`, `config_hash`, `compiled_hash`, the last `""` for a seed and a python node), `content_hash`, and `code_unit_ids` (every shared-code unit the node's shared part folds).
A dbt node also carries `hashed_config`, the dict its config part hashes.
For a dbt node, `raw_code` is dbt's own pre-compilation source; for a python node it is a deterministic pretty-printed JSON dump of the parsed contract entry (hash fields, `timeout_minutes`, `memory` and `cpu` excluded; `script` and `secret_ref` included when set, and `mode_type`, `primary_key` and `assets` when they differ from the default) — the node's script itself never reaches topology-controller, so this entry is what the code bundle, and the remediation LLM reading it, see as the node's source.
A python node also carries `projection`, the pretty-printed JSON of the code projection its config part hashes.
`shared_code` maps each folded unit id to `{source, checksum, depends_on}`: `source` is a macro's `macro_sql`, a hook's `raw_code`, a function's canonical body record, a unit test's JSON or the flags block's canonical JSON; `checksum` is the unit's digest; `depends_on` lists only the folded macros it runs directly. dbt's built-in macros are never in it.
A Python bundle carries no shared-code units, so a python-only release contributes nothing to this map.
`tests` maps each tracked dbt test's dbt unique id to `{compiled_code, source_hash, shared_code_hash, config_hash, compiled_hash, content_hash}`.
`provenance` maps each dbt project to `{dbt_version, image_tag, packages, path_checksum_seeds}`: the manifest's dbt version, the image tag the request names for the project, the whole `packages` map of its compile extras (empty without extras) and the unique ids of its seeds whose source part is still dbt's `path` checksum.
The keys `hashed_config`, `compiled_hash`, `projection`, `tests` and `provenance` are additive: `contract_version` stays 1 and the read set of `docs/read-contract.md` is unchanged.
Every shared-code unit id — both `shared_code` map keys and each node's/unit's `code_unit_ids`/`depends_on` entries — is namespaced by project as `<project>:<unit id>` (e.g. `service-a:macro.svc.m1`), using the manifest's declared project (falling back to the manifest's own node project when undeclared).
This keeps two manifests that pin different versions of the same dbt package (and so ship a same-named macro with different source) from colliding on one bundle entry: each project's copy is recorded separately, and every node's `code_unit_ids` points at the copy its own manifest actually hashed against.
Namespacing makes cross-manifest collisions on a unit id impossible by construction — per-node hashes (`shared_code_hash`/`content_hash`) are unaffected by this, since they fold each unit's id as dbt names it (`macro.svc.m1`) with its digest, within one manifest, and never the namespaced id.
The document is consumed by `catalog`, which reads it once per promoted release (carried forward as `release.promoted:v1`'s `code_bundle_uri`) to record node code-version history in the graph.
It exists so that consumer never needs to parse a dbt manifest directly — topology-controller stays the only component in the system that reads dbt's own artifact format.
An empty-manifest release (no manifest files found) publishes `code_bundle_uri: ""` along with a topology artifact holding no nodes.
A release whose manifests *are* found but resolve to zero tracked nodes (e.g. an undeclared-project manifest, where the `EmptyManifest` check is skipped) still builds and uploads a bundle — `nodes: {}` — and publishes that bundle's real `code_bundle_uri` alongside the empty topology artifact, rather than the empty-string sentinel.
A code-bundle upload failure is classified in the same way as a validation-spec upload failure (an S3 outage retries, any other error publishes `status=failed, failure_kind=internal` and ACKs); the bundle is built and uploaded only after every python node's validation spec has uploaded successfully, so a bundle failure never leaves a partially-uploaded topology.

On failure: `{release_id, status: "failed", failure_kind, continuo_contracts, parse_ms, contracts_ms, detail, failed_nodes[]}`.
`failure_kind` is one of the `parse_failure_kind` contract values — `invalid_sql`, `unqualified_reference`, `invalid_contract`, `invalid_artifact`, `internal` — declared in `pkg/streams/contract.yaml` and generated into `domain/contract_vocabulary.py`, which is what the component's own domain and service layers import — and, when the failed set spans more than one kind, is the highest-precedence one (contract declaration order: `invalid_sql`, `unqualified_reference`, `invalid_contract`).
`failed_nodes` is the collected set of every node whose SQL sqlglot rejected or that referenced an unqualified relation and of every invalid contract, a dbt node's (a seed whose declared columns and CSV header differ among them) or a Python node's, each `{node_id, kind, project, file_path, node_type, detail}`, sorted by node id, file path and kind (then by the other fields), whatever the order of the manifests; it is empty for `invalid_artifact` and `internal`, which fail the release on the first manifest or upload problem encountered rather than collecting a per-node set, so such a failure carries no failed node even when an earlier manifest reported invalid contracts.
`invalid_contract` is not healable: release-controller rejects the release under the reject reason of the same name, and remediation proposes no fix for it.
Every `detail` — the release-level one and each node's own — has sqlglot's terminal escape sequences stripped before publishing.
`release-controller` uses this to transition a release from parsing to validating on success, or to reject it (candidate) or fail it (a fix's release check) under the reason `ParseReason` maps from `failure_kind` on failure.

Calls no gRPC services.

## Processing Logic

### On `release.requested:v1`

```
Decode payload {release_id, manifest_keys, image_tags}
  No image_tags → publish status=failed, failure_kind=internal (detail names the missing field), ACK
For each entry: parse_s3_uri(s3_uri) → (bucket, key); strip trailing slash; carry entry.kind (default "dbt")
  All entries must share one bucket (otherwise a permanent error: the consumer dead-letters the message)
Build an S3 source scoped to that bucket + the explicit key list

The handler logs the download ("candidate: downloading manifests", with the count manifest_count() reports),
  then list_manifests() downloads exactly the listed keys (no S3 listing) and records each file's size
    For a dbt entry it also downloads <same prefix>/compile-extras.json
    A file in a tenant's sealed folder (a dbt manifest, its compile extras) is opened in place right after its download
      does not open → UnreadableStoredFileError → publish status=failed, failure_kind=internal, ACK
      404 / NoSuchKey / NotFound → no extras (INFO)
      403 / AccessDenied / Forbidden → no extras (WARNING naming the key and the s3:ListBucket grant)
      any other S3 error → propagates: not ACKed (a connection error or 5xx pauses the consumer)
  No keys → write a contract bundle with no contract and a topology artifact with no nodes,
    publish status=ok with code_bundle_uri="", ACK

Ontology — before any manifest is parsed ("Ontology" above)
  The kind=ontology files are taken out of the set
    Two or more → publish status=failed, failure_kind=invalid_artifact, ACK
    ONTOLOGY_ENABLED false → the file is ignored (INFO), no ontology stage
    ONTOLOGY_ENABLED true → the ontology stage loads it (load_release_ontology)
      → a file that cannot be used: each rule error counted (stage ontology), publish
        status=failed, failure_kind=invalid_artifact, ACK
  Only an ontology and no node manifest → write a contract bundle with no contract and a
    topology artifact with no nodes, publish status=ok with code_bundle_uri="", ACK

Pass 1 — Parse and validate against the declared project
  For each manifest file: parser_for(file.kind) selects the per-kind parser
    Unrecognized kind (`python` is one) → publish status=failed, failure_kind=invalid_artifact,
      detail="<project>: unknown manifest kind '<kind>'", failed_nodes=[], ACK
    kind=dbt: load the compile extras when downloaded (they must name the declared project), then
      parse_manifest(path, image_tag, extras, excluded=<a list per manifest>, declared_project=<the declared project>, validator=<the process's>, progress, timings)
        → ParsedArtifact(nodes, shared_code, provenance, failed, unchecked_seeds,
          relationship_tests_without_target)
      Unreadable extras, another version, a wrong shape or another project → publish
        status=failed, failure_kind=invalid_artifact, failed_nodes=[], ACK
      A first pass reads every `model`, `seed` and `snapshot` node through three gates, in this
        order: no `config.meta.owner`, then a `local_stub` tag, then no tag on a node of an
        installed dbt package. The project is the manifest's own `metadata.project_name` (with
        `_` as `-`), else the declared project; a node whose fqn starts with another name is a
        package's. dbt applies the project's top-level `+meta` to its packages' nodes too, so
        such a node can carry the project's owner. When neither name is known, the third gate
        leaves nothing out. A node a gate leaves out is an excluded model, never a failure: the parser appends an
        `ExcludedModel` (node id, project from its fqn, reason `no_owner`, `local_stub` or
        `installed_package`) to `excluded` and logs nothing. A kept node's first tag is its
        schedule; with no tag, a model or snapshot of the project keeps an empty schedule (a
        dormant node) and a seed of the project takes the schedule `seed`. A package's node
        with an owner and a tag (and no `local_stub` tag) is kept under the package's project,
        so the project check below refuses the release. A `test` node
        is not a candidate of the first pass and is skipped with no log line (the second pass
        below reads it). Any other resource type is skipped with one DEBUG line naming its node id
        and resource type.
      Each kept node records how many columns its `columns` block declares (`declared_columns`),
        its config.materialized ("" for a python node) and, for a seed, its config.full_refresh
        when that is a boolean (anything else counts as unset).
      A versioned model's table_name is "<name>.v<version>" and its resolved relation its alias.
      Each kept node gets its contract (dbt.generate, the contract_generation stage) and the contract is
        checked (check_dbt, the contract_validation stage); the node's schema, table, relation, project,
        kind, schedule, criticality, owner, file, materialization and timeout are read back from it
        (dbt.run_facts, see "dbt contracts"); a seed the extras name is also compared with its CSV header
      A contract the library cannot generate, a contract with issues, a contract whose id is not the node's
        unique_id, or a seed whose declared columns and CSV header differ → one FailedNode (kind
        invalid_contract), held for Pass 3; progress after each node
      Each kept node is hashed (dbt_hashing.hash_dbt_node, see "Content hash"); a seed the extras
        name gains seed_columns_hash, its CSV header and its column types.
      A value the hashing refuses → publish status=failed, failure_kind=invalid_artifact, ACK
      Malformed manifest — invalid JSON, a missing top-level `nodes` key, an
        invalid node shape (missing `schema`/`fqn`, empty `fqn`), a `metadata.project_name` that is not a string,
        a test whose node links are not strings, or a node, test or hook of a shape the hashing cannot read → publish
        status=failed, failure_kind=invalid_artifact, failed_nodes=[], ACK
      A defect of the contracts library (any error but a DbtNodeError) → publish status=failed,
        failure_kind=internal, failed_nodes=[], ACK
      A second pass over the same manifest turns each `resource_type: test` node that
        tests at least one tracked node into its own `dbt-test` ManifestNode: `table_name`
        is the test's own dbt name, `schema_name` the manifest's test schema (a test claims
        no warehouse schema of its own), `candidate_sql` and `dependency_sqls` both hold the
        test's compiled assertion query, and `content_hash` folds the same four parts as a
        model's — except its source part fingerprints that masked compiled assertion, its
        compiled part is "", and its shared part folds no project unit, so a change to what
        the test asserts flips the hash. It carries
        no owner or schedule
        (both empty strings) and is never scheduled. A test whose only targets are untracked
        nodes contributes nothing beyond its `test_count` attribution and is not added to
        the node list at all.
    kind `python`: parse_odcs_bundle(file, excluded=<unused>, progress, timings, validator=<the process's>)
      → ParsedArtifact(nodes, {}, failed, python_provenance) (see "Python ODCS bundle")
      A bundle that cannot be read as a whole (not the JSON of bundle_version 1, an unknown or
        missing key, another project, two entries with one path, a producer continuo-contracts
        newer than the installed one, two contracts of the bundle with one id) → publish status=failed,
        failure_kind=invalid_artifact, detail="<project>: <message>", failed_nodes=[], ACK
      Each contract, in path order: strict YAML, then the cached schema check and continuo's
        rules (the only part timed as contract_validation), then the node, whose unique id must
        equal the contract's id; progress after each one
      An invalid contract → one FailedNode (kind invalid_contract), held for Pass 3
    The parse stage is python_parse for a Python bundle and dbt_parse for a dbt manifest.
    The two parsers produce the same ManifestNode shape, so every later pass is kind-blind.
  Right after each parse returns, before the declared-project checks below, the handler logs one
  "candidate: model excluded" INFO line per excluded model and adds the manifest's excluded models and
  its nodes to the release's counts. A manifest whose every node is excluded therefore leaves one
  exclusion line per node before it fails as empty.
  Each manifest key declares the project it belongs to (manifest_keys[].project).
  The manifest is validated against that declared project, for either kind:
    Zero nodes and no invalid contract (dbt: "no model/seed nodes"; python: "bundle declares
      no nodes") →
      publish status=failed, failure_kind=invalid_artifact, failed_nodes=[], ACK
    Any node whose project_name differs from the declared project (a node of an installed
    dbt package with an owner and a tag, and no `local_stub` tag, among them) →
      publish status=failed, failure_kind=invalid_artifact, failed_nodes=[], ACK
  This rejects an empty or wrong-project upload before it can enter the candidate
  topology — without it, such a candidate would promote with the declared
  project's nodes missing and silently retire that project.

Pass 2 — Build registry (in memory only; no CSV persisted)
  NodeRegistry.of_nodes: one entry per parsed node regardless of kind, excluding dbt-test
  nodes (a test writes no relation, so nothing can reference it)
  Build lookup dict: (schema_name, relation) → NodeRegistryEntry, lowercased, where relation
  is the name the node's build writes (its alias, else its table_name), so a reference to an
  alias finds the node that writes it
  Build ephemeral lookup: (project_name, "__dbt__cte__<relation>") → entry, for each
  ephemeral dbt model (dbt inlines it into a reader of the same project as a CTE of that name)

Pass 3 — Resolve every node's deps before building anything
  The failed list starts with the invalid contracts the parses held, a dbt manifest's and a Python bundle's
  For each node: referenced_tables(node, dialect=dialect, ctes=<set>) names every table the node reads
    and collects the names of the CTEs its SQL defines, then
    the handler drops the refs that are system relations, and resolve_upstream_deps turns the refs the registry holds into its upstream deps
    (a CTE named like an ephemeral model of the node's own project makes that model an upstream,
    listed first in CTE name order, and every table read inside that CTE stays a direct upstream too)
    (sqlglot rules below, dependency_sqls holds compiled SQL for a dbt node, declared reads for
    a python node), and the refs of every node but a dbt test are kept for the unknown-external step
    and the stored contracts
    A node whose refs name a table its contract cannot list as <schema>.<table>, or a dbt node
      that declares a read it cannot list →
      append a FailedNode (kind invalid_contract) naming each such table or read
    UnqualifiedTableReferenceError (kind=unqualified_reference) or InvalidCompiledSqlError
      (kind=invalid_sql — a dependency SQL does not parse under the configured dialect) →
      append {node_id, kind, project, file_path (a Python node's contract file, since its
      SQL is in the contract, else the node's own file), node_type, detail} to a failed list rather
      than stopping on the first one — every remaining node is still resolved, so one release
      is rejected whole and the operator sees every broken node in a single message instead
      of a fix-push-reject loop per node
  If the failed list is non-empty: publish status=failed, failure_kind=<the failed list's
    highest-precedence kind, by contract declaration order>, detail=<"N nodes failed to
    parse: <sorted node ids>">, failed_nodes=<the failed list, sorted by node id>, ACK — no
    validation spec, code bundle or contract bundle is built for this release
  Otherwise unknown_external_nodes(all nodes, refs per node (keyed by project and unique id), system relations of the configured engine)
    makes one unknown-external node for each table some node reads and no node builds, and appends its
    edge to each reader's upstream deps
  A unique id more than one node declares (shared_unique_ids): one WARNING per such id that has a
    contract; its contracts are left out of what store_contracts receives, the release still
    publishes ok and release-controller rejects it duplicate_table
  store_contracts(the nodes whose unique id is not shared, refs per node, system relations) — the canonical_hashing stage —
    turns each node's contract into its stored form (normalise_dbt for a dbt node, normalise_python
    for a Python node, each with the tables its refs name), binds it (bind_contract: strip
    with the switch off, as written with the switch on and no ontology, resolve with an ontology)
    and hashes it (contract_hash); progress after each contract
    → a library error: logged, counted (stage normalise or hash, reason value), publish
      status=failed, failure_kind=internal, ACK
  With an ontology loaded: ontology_check.check over every stored form — the ontology stage, progress
    after each contract
    → an error: counted (stage ontology, reason the rule), publish status=failed,
      failure_kind=invalid_contract with one failed node per contract, or invalid_artifact when
      the error names no contract, ACK

Pass 4 — Upload each python node's validation spec to S3, and shape the topology
  (reached only once every node above resolved cleanly)
  For each python node: PythonSpecBuilder.build(node) uploads
    {reads, output_columns, config[, csv_source]} to tenants/<tenant>/candidate-sql/<release_id>/candidate_<unique_id>.json,
    the reads being the node's declared read queries exactly as its contract writes them
    (the validation runtime points them at the candidate schema itself)
    A dbt node gets no candidate object: its validation reads the compiled SQL its project's
      compile Job stored, which release-controller finds through the node's
      manifest_unique_id and manifest_release_id
    → upload connection error or 5xx: the error propagates, the message is not ACKed, the consumer
      pauses and runs it again (the release is not rejected)
    → any other upload error: publish status=failed, failure_kind=internal, failed_nodes=[], ACK
  Shape each node as {unique_id, schema_name, table_name, resolved_relation_id, project_name, node_type, test_count, content_hash, image_tag, image_digest when set, original_file_path, upstream_unique_ids, schedule, secret_ref when set, timeout_seconds when declared, memory_bytes and cpu_millicores when asked for, relation_name when the relation differs from table_name, seed_columns_hash when set,
    materialized when the dbt node has one (its config.materialized), mode_type on a Python node
    (its modeType: replace, append or upsert), full_refresh when a seed's
    config.full_refresh is a boolean, seed_columns when a seed's extras list its header:
    [{name, type}] in file order, type "" where column_types declares none,
    manifest_unique_id and manifest_release_id on a dbt node}
    (image_tag = image_tags[project_name], "" when the map has no entry for the project;
     image_digest = image_digests[project_name], "" (left out) when the map has none)
  The unknown-external nodes are shaped the same way and appended after the loop: they get
    no candidate object and no code-bundle entry
    (resolved_relation_id = "<schema>.<resolved name>", lowercased, mirroring unique_id's own
     derivation; "resolved name" is a dbt node's alias when it overrides one, else its declared
     name — for a python node, always its declared table, since a contract has no alias concept.
     unique_id is keyed on the DECLARED name; this is keyed on the RESOLVED one, so release-controller's
     duplicate-relation gate can see two differently-named nodes that alias to the same physical
     table, which unique_id alone would miss. A dbt-test node writes no relation, so its
     resolved_relation_id is always "")

Build the release's code bundle {contract_version, release_id, nodes, shared_code, tests, provenance} — excluding
  dbt-test nodes from `nodes`, which ride in `tests` — and upload it to code-bundles/<release_id>/bundle.json
  → upload failure: same classification as the validation specs (outage retries, other errors fail as internal)
  → success: code_bundle_uri = s3://<bucket>/code-bundles/<release_id>/bundle.json

Write the contract bundle through ContractBundleWriterPort — the contract_bundle stage — the canonical
  JSON of build_contract_bundle(stored contracts, python provenance, the timings of every stage run so
  far), gzipped, to tenants/default/topologies/<release_id>/contracts.json.gz, unless an object is
  already there, which is kept
  → same upload classification (a 403 on the read included: it fails as internal)
  → success: contract_bundle_uri, contract_bundle_sha256 (of the stored bytes)

Write the topology artifact through TopologyArtifactWriterPort — canonical JSON of every shaped node,
  dbt-test nodes and unknown-external nodes included, gzipped — to tenants/default/topologies/<release_id>/topology.json.gz
  → same upload classification
  → success: topology_uri, topology_sha256 (of the stored bytes), node_count

Publish release.parsed:v1 status=ok with topology_uri, topology_sha256, node_count, code_bundle_uri,
  contract_bundle_uri, contract_bundle_sha256, continuo_contracts, parse_ms, contracts_ms and
  contracts_by_family, ACK (the record's parse ends just before this hand-over)
```

Every `detail` a `status=failed` publish carries — the release-level one and each `failed_nodes` entry's own — has sqlglot's terminal escape sequences (it underlines the offending token with them) stripped before publishing, so the payload is safe to store and render as plain text.
`failure_kind` is one of the `parse_failure_kind` vocabulary, declared in `pkg/streams/contract.yaml` and generated into `domain/contract_vocabulary.py`; when the collected failed list in Pass 3 mixes `invalid_sql`, `unqualified_reference` and `invalid_contract` nodes, the release-level `failure_kind` is whichever the contract declares first (declaration order is precedence order: `invalid_sql`, then `unqualified_reference`, then `invalid_contract`).

The flow joins the per-project image tags the request carries onto each node; it builds its registry in memory and persists nothing; and it reports parse/resolve failures back as a `status=failed` business signal rather than failing silently.

Ports: the handler depends on `CandidateSpecUploaderPort` (through `PythonSpecBuilder`), `CodeBundleUploaderPort`, `TopologyArtifactWriterPort` (writes the gzipped canonical artifact to S3 and returns its URI, SHA-256 and node count), `ContractBundleWriterPort` (writes the contract bundle once and returns its URI and the SHA-256 of the stored bytes), `CandidatePublisherPort` (whose `publish_ok` takes the topology artifact's and the contract bundle's references, and whose adapter stamps `continuo_contracts` on both outcomes), `ClockPort`, `MemoryProbePort` and `ReleaseObserverPort` (`service/ports.py`); the S3, Redis, process and metrics adapters implement them, pinned by `tests/test_adapters_conform_to_ports.py`.

Failure-handling distinction: a parse or resolve failure that re-delivery cannot fix (malformed manifest JSON or node shape, malformed compile extras or extras of another project, a hash input the hashing refuses, a Python bundle that cannot be read as a whole, an invalid ODCS contract of either family, an unrecognized `kind`, an empty or wrong-project manifest, an unresolvable reference, compiled SQL that does not parse) is published as `status=failed` and the message is ACKed — replaying it would not help.
A payload that is itself malformed (missing, not JSON, wrong shape, entries spanning several buckets) is a permanent message error: the consumer dead-letters it to `consumer.dead_letter:v1` and ACKs it.
A transient failure (an S3 read error, a Redis publish error) propagates so the message is **not ACKed**; it stays in the group PEL and is retried by the reclaim sweep, and an unreachable S3 or Redis pauses the consumer instead of counting a delivery (see Consumer Reliability).

### Stage timing

`CandidateManifestHandler.handle` times every stage of a release's parse and returns the record (`ReleaseTimings`, `service/release_timings.py`) to its caller.
Each stage is wrapped in `ReleaseTimings.stage(...)`, which reads the clock on entry and on exit and, also when the body raises, adds the elapsed seconds, one run and the stage's counts to that stage's `StageRecord`.
A stage that runs more than once (a parse per manifest, an upload per python node) adds up in one record: `seconds` is the sum, `runs` the number of runs, and each count the sum of the counts of every run.
The record holds one `StageRecord` per stage from the start, so a stage that did not run reads zero.
`stages_ms()` reports each stage's milliseconds by name, in stage order.

| Stage | What it wraps | Counts |
|---|---|---|
| `download` | `list_manifests()`, the fetch of every manifest file and of each dbt manifest's `compile-extras.json` | `manifests`, `bytes` (the manifests' summed size) |
| `dbt_parse` | one dbt manifest's `parser.parse(...)`, once per manifest, the `contract_generation` and `contract_validation` runs of its nodes inside it | `manifests`, `nodes` |
| `python_parse` | one python artifact's `parser.parse(...)` (an `odcs-bundle.json`), once per artifact | `manifests`, `nodes` |
| `registry` | building the in-memory node registry and its lookup (Pass 2) | `entries` |
| `resolve` | the loop that resolves every node's upstream deps (Pass 3) | `nodes` |
| `candidate_upload` | one python node's validation-spec upload, inside `PythonSpecBuilder.build` | `nodes` |
| `code_bundle` | building the code bundle and uploading it | none |
| `contract_generation` | one dbt node's `dbt.generate`, once per node a gate keeps, inside its `dbt_parse` run | `nodes` |
| `contract_validation` | one contract's check: the library's schema and rules check of one contract of an `odcs-bundle.json` (the YAML load and the node's build are the parse's own work), inside its `python_parse` run, and `check_dbt` of one dbt node, inside its `dbt_parse` run | `nodes` |
| `canonical_hashing` | `store_contracts`: the stored form and hash of every contract, dbt and python, after the resolve | `contracts` |
| `ontology` | with the switch on and an ontology released: reading and loading the ontology file before the manifests are parsed, and the check of every stored contract against it after `canonical_hashing` (two runs) | `contracts` (the check's run) |
| `contract_bundle` | building the contract bundle and writing it | `contracts` |
| `topology_artifact` | writing the topology artifact | `nodes` |
| `publish` | `publish_ok`, and every `publish_failed` | none |

The table follows `Stage`'s declaration order, which is the order `stages_ms()` reports; `contract_generation` runs inside a `dbt_parse` run, `contract_validation` inside a `python_parse` or `dbt_parse` run and `canonical_hashing` right after `resolve`, so their time also lies inside those spans of the release.
`contracts_ms()` sums the five contract stages (`contract_generation`, `contract_validation`, `canonical_hashing`, `ontology` and `contract_bundle`), none of which runs inside another.
`mark_published()` fixes the end of the parse at the clock's reading just before the outcome is handed to the publisher, and `parse_ms()` is the time from the record's start to that instant minus `contracts_ms()`, never below 0 (it raises before `mark_published()`).
Both are published on `release.parsed:v1`.

A failure publishes through one path, so a failed release times its `publish` stage too.
The record also counts what the release held: `nodes` and `columns` (the declared columns of those nodes) per runtime (`dbt`, `python`), and `excluded` per reason (`no_owner`, `local_stub`, `installed_package`), each naming every runtime or reason from the start, so one that did not occur reads zero, and `dormant`, the dormant nodes per project (a project with none has no entry).
It counts `contract_failures` by (stage, reason), where the stage is `generate` (a part of a dbt manifest entry the library cannot read, or a manifest node field of a shape the hashing cannot read, with the reason `manifest_shape`), `validate` (an issue of a contract's checks, or a column that a seed's CSV header and its contract do not both have, with the reason `seed_header`), `normalise` (a table a contract cannot list, or a stored form the library refused) or `hash` (a hash the library refused) and the reason is one of the library's `REASONS`, `manifest_shape` or `seed_header`, and `validation_cache`, the contract checks whose schema part was answered from the validator's memory (`hit`) or run (`miss`).
`bundle_timings()` renders the part of the record the contract bundle keeps.
It records how the release ended, `outcome` (`ok` once `publish_ok` returned, `failed` once `publish_failed` returned) and, for a failed release, its `failure_kind`.
The record also holds `peak_rss_bytes`, the largest resident set the handler read at a stage boundary (on entry and on exit of every stage but `candidate_upload`, which runs per node and reads no memory), so it is a lower bound of the process's true peak.
The clock and the memory probe reach the handler through `ClockPort` and `MemoryProbePort` (`service/ports.py`), implemented by `MonotonicClock` and `ResidentMemoryProbe` (`adapters/process.py`): the probe reads the resident set from `/proc/self/statm` on Linux and the process's peak resident set from `getrusage` where `/proc` does not exist.

#### Benchmark

`topology-controller/bench/` holds a benchmark of the release parse.
It is a top-level package beside the component code, outside `tests/` and with no `test_` file, so the component's `pytest` run never collects it.
It uses the standard library and the component's own dependencies only.
`bench.estate.generate_estate` builds a seeded synthetic estate (dbt projects with the macros of a real manifest, whose models and seed declare their columns so each gets a generated contract, a seed and a `compile-extras.json` per project, and one python project written as its `odcs-bundle.json`, one valid ODCS contract with its read queries per node), `bench.memory_s3.MemoryS3` stands in for the S3 client and counts puts and bytes, and `bench.run` drives the real `CandidateManifestHandler`, wired as `main.py` wires it, over that estate.
It reads the handler's `ReleaseTimings` record and writes one JSON line per size, pass and repetition: each repetition runs in a new child process, whose first parse (`cold`) has no warm state and whose second (`warm`) parses the same manifests again, with the contract validator's memory already holding every contract, so the warm pass runs no ODCS schema check (it generates each dbt contract again).
Each pass has a release id of its own (`<release>-cold`, `<release>-warm`): the contract bundle is written once per release, so the warm pass writes its own instead of reading back the cold pass's, and both passes write the same number of objects.
The line carries the commit, the machine, each stage's seconds, runs and counts, the puts and the peak memory (`bench/README.md` lists every field).
`bench.compare` turns one result file into a table of median milliseconds per stage, or two into a comparison that marks each stage whose median milliseconds per node rose by more than 20 percent as `slower`.

The benchmark runs by hand (`uv run python -m bench.run`, on the host or in the test image under `--cpus=1`), and no workflow or make target runs it.
Its output goes to the git-ignored `bench/results/` and never gates a build.
Named baselines are kept in `/Users/simonecarolini/github/arch/continuo/design/<date>-topology-controller-baseline/`, with the raw JSON lines and a report.

### Dependency resolution rules (sqlglot)

These rules apply uniformly to both kinds' `dependency_sqls` — a dbt node's compiled SQL and a python node's declared reads are read by the same `referenced_tables` and resolved by the same `resolve_upstream_deps`, so a malformed python read fails the release exactly like malformed dbt compiled SQL.
A `dbt-test` node's compiled assertion query is a dbt node's compiled SQL like any other, so the same rules resolve its edges: the tracked node(s) its query references become its `upstream_unique_ids`, the same way a model's referenced tables become its own.

| Case | Behavior |
|---|---|
| Unqualified name of a CTE that is in scope where the name is used (a CTE reference) | Skipped, before the unqualified-reference check. In a `WITH` list a CTE is in scope in the CTEs defined after it, in the query that carries the `WITH` clause and in that query's subqueries, never in its own body (under `WITH RECURSIVE` every CTE of the list is in scope in every body of the list) and never outside the query that defines it (`_cte_in_scope`, which walks up the parse tree from the table). So the body of `WITH orders AS (SELECT * FROM orders)` reads the table `orders`, which then needs its schema |
| Unqualified name that matches a CTE only outside its scope (beside a subquery that defines a CTE of that name, or inside that CTE's own body) | A table like any unqualified table: `UnqualifiedTableReferenceError` raised. Every CTE name the SQL defines still feeds the ephemeral-model lookup, in scope or not |
| Qualified name that shares a CTE's name (`public.users` beside `WITH users AS (...)`) | A table like any other, because a CTE is always unqualified: it resolves to its registry node or becomes an unknown-external node |
| Qualified self-reference (a read of the node's own schema and relation, such as `{{ this }}` in an incremental model) | Skipped |
| Unqualified table reference | `UnqualifiedTableReferenceError` raised → node fails to load |
| A table with a schema and no name (a schema-qualified function call such as `pg_catalog.generate_series(1, 3)`) | Skipped: it names no relation, so it is neither an upstream dep nor an unknown-external node |
| A function call with no schema (`generate_series(1, 3)`) | sqlglot reports a table with no schema and no name, so `UnqualifiedTableReferenceError` is raised like any table with no schema |
| `unnest(...)` and `VALUES (...)` | sqlglot reports no table, so there is nothing to resolve |
| Table not in registry | Not an upstream dep. It becomes an `unknown-external` node, with an edge from it to the node, unless a node builds it (under its declared or its resolved name), it is a system relation of the engine, or only a dbt test reads it |
| Names that differ only in case | One table: refs are lower-case, and `referenced_tables` returns a table once per catalog, schema and table |
| The same schema and table in two databases (on Trino, `system.runtime.nodes` and `warehouse.runtime.nodes`) | The system one is the engine's own: it resolves to no dependency in the registry lookup, even when a node builds `runtime.nodes`, and never becomes an unknown-external node. The other is an ordinary read, whichever the SQL names first, and the registry lookup and the unknown-external step ignore its database part, so it is one table, one dep on the node that builds `runtime.nodes` or else one unknown-external node, and one edge. |
| Table in registry | Resolved as `UpstreamDep`, unless the read is a system relation of the engine, which resolves to no dependency. The registry is keyed by the relation each node writes, so a read of an aliased or versioned model's relation (`s.orders` for a model declared `orders_v2` with alias `orders`, `s.dim_v2` for `dim.v2`) resolves to that model |
| Read of an aliased model's declared name instead of its relation | No dependency and no unknown-external node: the declared name counts as built, and the read fails at validation, where no such relation exists |
| A CTE named `__dbt__cte__<relation>` where `<relation>` is an ephemeral dbt model of the reader's own project | The ephemeral model is an upstream (dbt inlines it into its readers under that CTE name). Every table read inside the CTE stays a direct upstream too, since the reader's SQL reads it |
| dbt seed reference | Resolved as `UpstreamDep` (seeds are registered in pass 2) |
| A dependency SQL does not parse under the configured engine's dialect (e.g. an un-suppressed Jinja expression leaking literal text, such as a trailing comma inside `{{ config(...) }}` rendering as `('',)`, or an unterminated string literal failing the tokenizer) | `InvalidCompiledSqlError` raised → node fails to load |

The dependency resolver parses each entry of `dependency_sqls` with the sqlglot dialect of the warehouse engine the install targets, so engine-specific syntax (e.g. Postgres' `ARRAY[...] @> ARRAY[...]`) resolves normally on that engine.

The engine comes from `WAREHOUSE_ENGINE`, which the chart sets on the shared ConfigMap from `validation.engine` (`postgres` by default).
`main.py` resolves it to a dialect once at boot and injects it into `CandidateManifestHandler`, which passes it to the resolver, so each node's reads are parsed as the install's engine reads them.
An engine with no dialect mapping fails `config.validate()` at startup rather than reading SQL with another engine's grammar.
The engines it maps are `postgres`, `trino` and `duckdb`, each to the sqlglot dialect of its own name (`config._ENGINE_DIALECTS`), and `pkg/warehouse`'s `TestTopologyControllerMapsEveryEngineToItsDialect` holds that map to `pkg/warehouse.Dialect`, the dialect agent-remediation packages a fix under: the same engines, each to the same dialect.
`pkg/warehouse`'s `TestFamiliesMatchTheChartsEngines` holds those engines to the chart's list.
topology-controller renders no SQL: the validation runtime points a node's compiled SQL or declared reads at the candidate schema itself and prints the query again with the engine's own sqlglot dialect.

The same engine decides which relations are the warehouse's own (`config._SYSTEM_RELATIONS`, a `SystemRelations` per engine, which `main.py` resolves once at boot with `warehouse_system_relations()` and injects into `CandidateManifestHandler`).
On `postgres` a schema named `information_schema` or starting with `pg_` is a system relation; on `trino` a schema named `information_schema`, or any table in the catalog `system`, is; on `duckdb` a schema named `information_schema` or `pg_catalog`, or any table in the catalog `system` or `temp`, is.
The built-in views a DuckDB query reaches as `main.<view>` (`main.duckdb_tables`) are not system relations: a table of that name in the warehouse's `main` schema takes their place.
A table of a system relation never becomes an unknown-external node.
A system relation is judged per read, catalog included, by the handler before the registry lookup and again inside the unknown-external step, which receives every read: it resolves to no dependency, even when a node of the release builds a table with the same schema and name, and it never becomes an unknown-external node.
A node that reads `system.runtime.nodes` and `warehouse.runtime.nodes` on `trino` keeps the second, as a dep on the node that builds `runtime.nodes` or else as an unknown-external node, in either order of the two reads.
The engines listed there are exactly the engines with a dialect, pinned by `test_system_relations_cover_exactly_the_supported_engines`, and `config.validate()` calls `warehouse_system_relations()` so an engine without a list stops the component at startup.

`main.py` also builds the one `ContractValidator` of the process and injects it into every `CandidateManifestHandler`, which gives it to the parse of each manifest kind.
The validator remembers the contracts it has checked, so a contract unchanged since an earlier release is not checked again, and `validator` and `timings` are required by `parse_manifest`, `parse_odcs_bundle` and every kind's parse function.

`LOG_LEVEL` (the chart's `global.logLevel`) sets the root logger's level in `main()`: `debug`, `info`, `warn`/`warning` or `error`, in any case, unset or empty meaning `info`; `config.log_level()` raises at startup for any other value, and `config.validate()` checks it too.

`REDIS_ACL_MODE` (the chart's `credentials.redis.mode`, on the shared ConfigMap) is `shared` or `perComponent`, unset meaning `shared`; `config.redis_acl_mode()` raises `unsupported REDIS_ACL_MODE` for any other value, and `config.validate()` checks it too.
In `perComponent` the component signs in as `REDIS_USERNAME` (`continuo_topology_controller` in the shipped manifests), and `main()` calls `check_permission_fence` (`adapters/redis/fence.py`) right after it builds the Redis client, before the publisher and the consumer: it sends `XINFO GROUPS continuo-permission-probe` and returns only on `NOPERM`.
Any other answer raises `PermissionFenceError` (`redis login <login> can read keys outside its own: apply the rules in deploy/redis-acl-rules.acl`) and the process exits; a Redis it cannot reach yet is waited for up to 5 minutes (1 s doubling to 10 s), and a refused sign-in is raised at once.
In `shared` nothing is checked.

## S3 Behavior

| Operation | Description |
|---|---|
| `download_file` | Download each artifact (dbt `manifest.json` or Python `odcs-bundle.json`) named in `manifest_keys` to a temp path; no S3 listing is performed. A file in a tenant's sealed folder (a dbt manifest, at `tenants/<tenant>/projects/<project>/<release_id>/manifest.json`) is opened with the tenant's key right after its download, so every reader of the temp file reads its plaintext; a contract bundle or an ontology file a team's CI uploads, at `<project>/<release_id>/`, is read as it is |
| `download_file` | Download the `compile-extras.json` beside each dbt manifest (`tenants/<tenant>/projects/<project>/<release_id>/compile-extras.json`), opened with the tenant's key like the manifest. A 404 means no extras (INFO), a 403 means no extras (WARNING), any other error leaves the message unacknowledged (a connection error or 5xx pauses the consumer) |
| `PutObject` | Upload the validation spec for each python node to `tenants/<tenant>/candidate-sql/<release_id>/candidate_<unique_id>.json`, sealed with the tenant's key (the default tenant's, `DEFAULT_TENANT_ID`), each upload with a salt of its own; failure is fatal and aborts the load. A dbt node and an `unknown-external` node have no candidate object. |
| `PutObject` | Upload one code-bundle contract document per release to `code-bundles/<release_id>/bundle.json`; failure is fatal and aborts the load |
| `GetObject`, then a conditional `PutObject` | Read the release's contract bundle key, `tenants/default/topologies/<release_id>/contracts.json.gz`. With no object there, upload the gzipped bundle with `If-None-Match: *` (`Content-Type: application/gzip`, no `Content-Encoding`). An object already there, or one a `412`/`409` answer says another writer stored, is kept, its bytes are hashed and the end of its JSON is read for its `summary.by_family`. A 404 is the only answer read as a missing object, so the read needs `s3:GetObject` and `s3:ListBucket` on `tenants/` |
| `PutObject` | Upload one gzipped topology artifact per release to `tenants/default/topologies/<release_id>/topology.json.gz`; failure aborts the load |

For every upload above, and the contract bundle's read, a connection error or an S3 5xx is an infrastructure error: the consumer pauses and retries the message.
Any other error publishes `status=failed, failure_kind=internal`.

### Sealed files

The files of a tenant's sealed folders (`logs/`, `run-results/`, `projects/`, `seed-checks/` and `candidate-sql/` under `tenants/<tenant>/`) are stored as continuo sealed objects v1 (see `04-component-ownership.md`, "Object Storage Convention").
`adapters/sealed_object.py` (`SealedObjects`, `is_sealed_key`) is the Python twin of `pkg/objectstore/sealed` and `pkg/tenantfiles.Sealed`: it seals and opens a whole object in memory with the `cryptography` package, and the test vectors `tests/fixtures/sealed_object_vectors.json` and `sealed_keys_v1.json`, copies of the Go package's, hold it to the Go code.
`dbt/dbt_upload/sealed_object.py` is a byte-for-byte copy of it, which `TestSealedObjectPythonCopiesMatch` in `pkg/deploycheck` checks.
`S3Source` opens a sealed manifest or compile extras in place right after it downloads it; one that does not open with the tenant's key (changed, cut off, sealed under another key, or stored there in plain text) raises `UnreadableStoredFileError` (`service/errors.py`), and the handler fails the release with `failure_kind=internal` and ACKs, since every redelivery meets the same object.
`CandidateSpecUploader` seals each Python node's validation spec before its `PutObject`, in the default tenant's folder (`DEFAULT_TENANT_ID`), where release-controller keeps every release check.
`OBJECT_ENCRYPTION_KEY` (or `OBJECT_ENCRYPTION_KEY_FILE`), a credential read through `config.secrets.read_secret`, holds the install key, the standard base64 of 32 bytes: `config.object_encryption_key()` raises `RuntimeError` for any other value, without quoting it, and `config.validate()` calls it, so a missing or malformed key stops the process at startup.

## Consumer Reliability

- The `release.requested:v1` consumer runs on a daemon thread with a connection-pooled `redis` client and maintains its own consumer-group offset.
- The consumer never creates its group: the `streams-init` deploy step does (`docs/arch/components/dead-letter-controller.md`, "streams-init").
  `start()` polls `XINFO GROUPS` on `continuo:release.requested:v1` until the group exists, then reads, acknowledges and claims on that key only; it never reads a key of the bare name `release.requested:v1`.
- The wait for the group is bounded to 5 minutes (a delay of 1 s, doubling up to 10 s, with the heartbeat refreshed on every poll).
  A cold start can beat its own Redis or `streams-init` — on Kubernetes the Service DNS name may not resolve, under compose the server may not be accepting connections — and letting that error end the process costs more than the wait, since CrashLoopBackOff then holds the pod down on an exponential delay well past the point Redis is ready.
  The wait is bounded rather than infinite because a group that never appears is a deployment fault the process must signal by failing: a group still missing at the end raises an error that names the key and the `streams-init` step, and a Redis that stays unreachable raises its connection error.
  Connection and timeout failures are waited out as an unreachable Redis, and so is a `NOPERM` reply (a Redis rule still being applied), as `pkg/redis` waits for its groups; a key of the wrong type (`WRONGTYPE`) or an unknown command or subcommand is permanent and raised on the first attempt.
  `main()` records a consumer thread that ended with an error and exits 1.
- Consumer name is `consumer-{random_hex}` (unique per process restart)
- A `NOGROUP` reply while the loop runs means the group was removed.
  Only `streams-init` creates groups, so the loop ends with that error and the process exits 1, restarting the pod to wait for the group again.
- Message is ACKed only after the handler returns without raising; a failure leaves the message in the group PEL.
  A failed `XACK` is logged and leaves the message pending for the reclaim sweep without aborting the batch it came from.
- `parse_release_requested` (`adapters/redis/release_requested_binding.py`) decodes and validates each message before the handler runs, so the composition root only wires parse to handler.
  Handler errors are classified (`adapters/redis/error_class.py`): `PermanentMessageError` (declared in `service/errors.py`, so application code can mark a failure permanent without importing an adapter; the parser raises it) — a payload that is missing, not UTF-8, not JSON, not an object, or whose `release_id` or `manifest_keys` entries have the wrong shape — is dead-lettered at once; a Redis `ConnectionError`/`TimeoutError`, a botocore connection, timeout or truncated-response error (`IncompleteReadError`, `ResponseStreamingError`), a built-in `ConnectionError`/`TimeoutError`, a `socket.gaierror` or an S3 `ClientError` with HTTP status 500 or more is infrastructure; a boto3 or s3transfer `RetriesExceededError`, which an S3 download raises once the transfer's own retries are spent, takes the class of the failure it carries (an S3 connection that keeps dropping mid-body is infrastructure, a download that keeps failing with a 404 is transient); everything else is transient.
- A permanent error, or a transient one on the message's fifth delivery (`times_delivered` of its pending entry), is dead-lettered: the consumer builds a `consumer.dead_letter:v1` entry (producer `topology-controller`, `failure_kind` `permanent` or `transient_exhausted`; `adapters/redis/dead_letter.py`, with the same fields and the same decoded payload as the Go consumers' entry; `Consumer` raises `ValueError` when constructed without a `component_name`, as the Go consumers' `Start` refuses to run without `SetComponent`), appends it with `XADD ... NOMKSTREAM` to `continuo:consumer.dead_letter:v1` (`adapters/redis/keys.py`, `xadd_existing`), and only then ACKs the original.
  While the append fails (a stream missing from Redis raises `MissingStreamError`) the message stays pending and the write is retried with backoff, never the handler.
  One `Message dead-lettered — ACKing to drop from PEL` line is logged per dead letter.
- An infrastructure error pauses the consumer and re-runs the same message, without counting a delivery, with a 1 s doubling to 60 s backoff.
  The wait is cut into 5 s slices; each refreshes `last_heartbeat` and re-claims the messages in hand with one `XCLAIM … JUSTID`, so a peer's reclaim sweep takes none of them mid-pause.
  The messages in hand are the unsettled ones of the batch or reclaim page being dispatched: the paused message and the siblings still waiting for their turn.
  A message that settled (ACKed, dead-lettered and ACKed, or left pending for the next sweep) is not held and keeps aging toward the 60 s reclaim window, however often later messages pause.
  A failing dead-letter write pauses and holds the same way.
- There is no handler deadline: a Python thread cannot be interrupted safely, so a handler that never returns is caught by the heartbeat liveness probe instead.
  See `docs/arch/05-error-classification.md`.
- `/health` and `/ready` report the consumer unhealthy once `last_heartbeat` is more than 60 s old (`adapters/health/server.py`).
  The loop stamps the heartbeat on every pass, and `Consumer.refresh_heartbeat()` stamps it from inside a handler.
  `main.py` hands that method to `CandidateManifestHandler` as its `progress` callback, and the handler calls it after each manifest's parse, after each contract of an `odcs-bundle.json` and after each model, seed or snapshot of a dbt manifest that a gate keeps, its failed node included (both inside the parse), after each node of the resolve loop, after each contract's stored form and after each node of the build loop (a failed node included).
  A release that takes minutes over many nodes therefore keeps `/health` fresh, while a node that hangs stops the calls and lets the probe restart the pod, so liveness keeps its meaning.
  The two stretches with no node loop (from the start through the first manifest's parse, every manifest's download included, and from the last node's build through the code bundle, the contract bundle, the topology artifact and the publish) call nothing, so each stretch must end within the 60 s staleness budget.
- Each loop iteration first runs an `XAUTOCLAIM` reclaim sweep before reading new (`>`) messages.
  Because consumer names are random per restart, a message left pending by a transient failure (or by a crashed consumer) would otherwise never be re-read.
  The sweep claims and re-dispatches any message idle longer than the reclaim window (60s, which covers a handler that finishes within it; a handler that outlives it, with no handler deadline to stop it, can have its message re-dispatched by another replica, while a single replica only sweeps between messages and never overlaps its own handler), so transient failures are retried instead of stranding the release; a still-failing message stays pending for the next sweep, until its fifth delivery dead-letters it
- The main thread waits for the consumer thread to end, or for a stop signal (see "Stop").

## Stop

`SIGTERM` (Kubernetes and Docker send it) and `SIGINT` (a terminal) stop the process (`adapters/stop_signal.py`).
Python is process 1 of its container, and Linux drops a signal that process 1 has no handler for, so `main.py` installs one before it imports the rest of its code.
A `SIGTERM` that arrives earlier, while Python itself starts, is dropped, and Kubernetes kills the process once the grace period has passed.

- **While the process starts** (its imports, its checks, and the wait for a Redis that does not answer yet), no message is in progress, so the signal ends the process at once with exit code 0.
- **Once the consumer thread runs**, the signal handler calls `Consumer.stop()`, and the main thread, which looks for the signal every half second, waits up to 15 s (`STOP_LIMIT_S`) for the thread to end.
  - The message in progress may finish, and it settles as at any other time.
  - No other message is started.
    A message of the same batch or reclaim page that was not started stays pending, and so does one that the blocking read (1 s) brings after the signal.
    An entry the group was not given yet stays unread.
  - A wait ends at once: the wait for the consumer group, the pause of an infrastructure error, the backoff of a failing dead-letter write, the 3 s after a loop pass that failed.
    The message that was paused stays pending.
  - The process then ends with exit code 0, about a second after the signal when no message was in progress.
- **A message still in progress after 15 s** stays pending, and the process ends with `os._exit(0)`.
  A normal exit would first wait for the threads of an S3 transfer, which a hanging download keeps alive.

Every message left pending is delivered again to the next process, once it has been idle for the 60 s reclaim window.
The limit is a constant: it lies below the shortest pod grace period the chart accepts (`global.terminationGracePeriodSeconds`, 20 s or more, 30 s by default), so a process that has its handler ends before Kubernetes would kill it.
`docker compose stop` waits 10 s by default, so it kills the process while a longer message is in progress, and that message stays pending too.
The log says `stopping: no further message is started` (`INFO`; fields `signal` and `limit_s`) and, before or after it, `Consumer stopping: <n> messages not started stay pending` (`INFO`) when there are any, then `stopped` (`INFO`), or `stopped: the message in progress did not finish in time and stays pending` (`WARN`; field `limit_s`).
A signal during the start logs nothing.

## Background Loops

| Loop | Description |
|---|---|
| `release.requested:v1` consumer loop | Blocking `xreadgroup` (1s block, batch of 10); dispatches to `CandidateManifestHandler` |

## gRPC Callers

None -- topology-controller is not called via gRPC by any component.

## Logs

The component writes one JSON object per line on stderr.
`adapters/json_log.py` (`JsonFormatter`, `json_handler`, `configure_logging`) renders every record, and `main()` installs it on the root logger at the level `LOG_LEVEL` names, before it validates the rest of the configuration.
The benchmark's child process installs the same handler, so the benchmark pays the logging cost of production.

| Key | Value |
|---|---|
| `time` | The record's UTC time with millisecond precision, ending in `Z` (`2026-11-10T21:16:25.216Z`). |
| `level` | `DEBUG`, `INFO`, `WARN` or `ERROR`, as the Go components print them: Python's `WARNING` prints as `WARN` and `CRITICAL` as `ERROR`. |
| `logger` | The logger's name. |
| `msg` | The rendered message. |
| each `extra=` field | Every field a call passes in `extra=`, under its own name. An `extra` never replaces `time`, `level`, `logger` or `msg`. |
| `exception` | The formatted traceback, when the record carries an exception. |
| `stack` | The formatted stack, when the call asks for one (`stack_info`). |

A newline, an ANSI escape or a non-ASCII character in a value stays inside its JSON string, so a record is always one line.
A value JSON cannot encode (bytes, a set, a path) prints as `str(value)`, and a field the encoder refuses outright (a dict keyed by tuples, a structure that contains itself) prints as its text, so a field never costs the record its line.

The handler logs three lines per release, each carrying its fields as top-level keys.

| `msg` | Level | Fields |
|---|---|---|
| `candidate: downloading manifests` | `INFO` | `release_id`, `manifests` (how many manifests the source will fetch). Logged before the fetch starts. |
| `candidate: model excluded` | `INFO` | `release_id`, `project` (from the node's fqn, so the package's name for a node of an installed package), `node_id`, `reason` (`no_owner`, `local_stub` or `installed_package`). One line per dbt node a parse leaves out, logged as the manifest's parse returns. |
| `candidate: the ontology switch is off, so the ontology is ignored` | `INFO` | `release_id`, `project` (the ontology project). One line per release that carries an ontology while `ONTOLOGY_ENABLED` is `false`. |
| `candidate: the release's ontology is loaded` | `INFO` | `release_id`, `project`, `ontology_release_id` (the release that wrote the file), `sha256`, `declared_projects`. One line per release whose ontology loaded. |
| `release parsed` | `INFO` | `release_id`, `outcome` (`ok` or `failed`), `failure_kind` (only when `outcome` is `failed`), `nodes` and `columns` (each `{"dbt": n, "python": n}`), `excluded` (`{"no_owner": n, "local_stub": n, "installed_package": n}`), `dormant` (`{"<project>": n}` in project order, a project with no dormant node left out), `ontology_warnings` and `ontology_information` (the warning and information findings of the ontology value, each only when found, and only on a release that published `ok` with the switch on), `stages_ms` (every stage's milliseconds, in stage order) and `peak_rss_bytes`. One line per release that ended published or failed, logged after the source is cleaned up. A handler that raised publishes nothing and logs no `release parsed` line. |

Three more lines name a fingerprint the release could not compute in full:

| `msg` | Level | Fields |
|---|---|---|
| `no compile-extras.json beside the manifest: <key>` | `INFO` | `project`, `key`. One line per dbt manifest whose compile wrote no extras. |
| `<key> was refused with <code>: treating it as missing; ...` | `WARN` | `project`, `key`. The extras object answered 403; the message names the `s3:ListBucket` grant that turns a missing object into a 404. |
| `candidate: seed keeps dbt's path checksum until its project's rebaseline release` | `WARN` | `release_id`, `project`, `seed`. One line per seed whose source part is still dbt's `path` checksum. |

One line names a check the release could not make in full: `candidate: seeds with no known CSV header are not checked against their declared columns` (`WARN`; fields `release_id`, `seeds`, the number of such seeds in the release, and `projects`, the number of each project), logged once per release after the last manifest's parse, and only when a seed has no header to compare.
Another names a relationship the release could not resolve: `candidate: relationships tests whose target the manifest does not hold are custom rules` (`WARN`; fields `release_id`, `tests`, the number of such tests in the release, and `projects`, the number of each project), logged once per release after the last manifest's parse, and only when such a test was given to a contract.

Two lines name a defect, each with the traceback in `exception`: `candidate: the library refused a contract that passed every check` (`ERROR`; fields `node_id`, `project`, `stage` — `normalise` or `hash`), logged when the library refuses to store or hash a contract the parse accepted, and `candidate: the contracts library failed on a manifest` (`ERROR`; fields `release_id`, `project`, `path`), logged when the library fails on a dbt manifest in a way the manifest does not explain.
The release then fails `internal`.

An excluded model (no owner, `local_stub`, or an untagged node of an installed package) is never a failure: it is logged at `INFO`, counted on the `release parsed` line, and release-controller is told nothing of it.
A dormant node is not excluded: it is a node of the release, counted under `dormant`.
A `test` node logs nothing in the parser's first pass, and a resource type the parser does not read logs one `DEBUG` line.

The publisher's two lines print their fields.
`Published release.parsed ok` carries `release_id`, `node_count`, `topology_uri` and `contract_bundle_uri`.
`Published release.parsed failed` carries `release_id`, `failure_kind`, `detail` (the failure detail with ANSI escapes stripped) and `failed_nodes` (how many nodes failed to parse).
The consumer's line for a message it does not ACK renders the cause into `msg` and carries the traceback in `exception`, so the line names the failure on its own.

## Metrics

`GET /metrics` on `METRICS_PORT` (see "HTTP") serves one `CollectorRegistry`, built by `TopologyMetrics` (`adapters/metrics/prometheus.py`).
`main()` builds one `TopologyMetrics("topology-controller")` before it binds the port, serves its `registry`, and hands the same object to every `CandidateManifestHandler` as its `observer` and to the `Consumer` as its `observer`.
The registry holds twelve series and nothing else: it registers no process or Python runtime collectors, and `prometheus_client.disable_created_metrics()` keeps `_created` series out of the exposition.
Every series declares `component` as its first label, with the value `topology-controller`, because a `prometheus_client` registry takes no labels of its own.
Every metric name is a literal string at its definition, so a scan of the source finds every series.

Two ports carry the observations in, so neither the service layer nor the domain imports `prometheus_client`:

- `ReleaseObserverPort` (`service/ports.py`) has one method, `release_finished(timings)`, which takes the `ReleaseTimings` record of a release that ended.
  The handler calls it once per release that ended, published or failed, right after the `release parsed` line and under the same condition (the record's `outcome` is set).
  A handler that raised, for example on an S3 outage the consumer pauses on, calls it for nothing, and the redelivery starts a fresh record, so an interrupted attempt moves no series.
  `NoReleaseObserver` is the default and ignores every release.
- `ConsumerObserver` (`adapters/redis/consumer.py`) has `handled(stream, group, result, seconds)`, `dead_lettered(stream, group, kind)` and `paused(stream, group)`.
  It is adapter-internal: only adapters use it.
  `Consumer._settle` times each handler call with `time.monotonic()` and calls `handled` with `ok` after a success or with the name of the error's class (`permanent`, `infrastructure`, `transient`) after an exception, then `paused` when the class is `infrastructure`, before it waits.
  `_dead_letter_and_ack` calls `dead_lettered` with the dead letter's kind (`permanent` or `transient_exhausted`) once the dead letter is written and before it ACKs the message.
  A message that never reaches the handler (an entry with no fields, a redrive for another group) is not observed.

| Series | Type | Labels | Moves |
|---|---|---|---|
| `continuo_topology_stage_duration_seconds` | histogram | `component`, `stage` | `release_finished` observes each stage's seconds, summed over its runs, once per release, for every stage whose `runs` is above 0. Every `Stage` is exported at 0 from startup, so the first observation of a stage in a pod's life is an increase over a series that already exists. Buckets in seconds: 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600, 1200, 1800. |
| `continuo_topology_releases_total` | counter | `component`, `outcome`, `failure_kind` | `release_finished` adds one under the release's `outcome` and `failure_kind`, or `none` when it has none. The `ok`/`none` pair and `failed` with each `ParseFailureKind` are exported at 0 from startup. |
| `continuo_topology_release_nodes` | gauge | `component`, `family` | `release_finished` sets it to the nodes the release's parses returned, for `dbt` and `python`. |
| `continuo_topology_release_columns` | gauge | `component`, `family` | `release_finished` sets it to the columns those nodes declare, for `dbt` and `python`. |
| `continuo_topology_release_excluded_models` | gauge | `component`, `reason` | `release_finished` sets it to the excluded models of the release's parses, for each `ExclusionReason` (`no_owner`, `local_stub`, `installed_package`). Each is exported at 0 from startup. |
| `continuo_topology_release_dormant_nodes` | gauge | `component` | `release_finished` sets it to the dormant nodes the release holds, summed over its projects (`ReleaseTimings.dormant`); `component` is the process, as on every series. It is exported at 0 from startup. |
| `continuo_topology_release_peak_rss_bytes` | gauge | `component` | `release_finished` sets it to the record's `peak_rss_bytes`. |
| `continuo_topology_contract_failures_total` | counter | `component`, `stage`, `reason` | `release_finished` adds the release's `contract_failures`: one per part of a dbt manifest entry the library cannot read, and one per manifest whose node field has a shape the hashing cannot read (`stage` `generate`, `reason` `manifest_shape`), per issue of a contract's checks (`validate`, the library's `reason`), per column a seed's CSV header and contract do not both have (`validate`, `seed_header`), per table a contract cannot list or stored form refused (`normalise`), per hash refused (`hash`), and per error of the ontology check (`ontology`, the reason being the rule that found it: `ontology`, `contract`, `coverage`, `access`, `order`, `drift`, `quality` or `privacy`). Every stage with every reason of `continuo_contracts.validate.REASONS`, `manifest_shape`, `seed_header` and `continuo_contracts.ontology_check.RULES` (5 stages by 24 reasons) is exported at 0 from startup. |
| `continuo_topology_validation_cache_total` | counter | `component`, `result` | `release_finished` adds the release's `validation_cache`: the contract checks whose ODCS schema part the validator answered from its memory (`hit`) or ran (`miss`). Both results are exported at 0 from startup. |
| `continuo_consumer_handler_duration_seconds` | histogram | `component`, `stream`, `group`, `result` | `handled`. Buckets in seconds: 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300. |
| `continuo_consumer_dead_letters_total` | counter | `component`, `stream`, `group`, `kind` | `dead_lettered`. |
| `continuo_consumer_infra_pauses_total` | counter | `component`, `stream`, `group` | `paused`. |

The three `continuo_consumer_*` series have the names, labels, help text and buckets of the Go consumers' series (`pkg/metrics/consumers.go`), so a dashboard reads them across languages.
`topology-controller` emits no `continuo_consumer_lag` or `continuo_consumer_pending`.

The five release gauges describe the last release that ended, a failed one included.
Each `release_finished` sets every family and every exclusion reason the record names, and the dormant count, so one the release lacked (an empty release, a release with no Python project) reads 0 and the previous release's value does not linger.
Before the first release ends the node, column and peak gauges have no sample, and the skipped-nodes gauge reads 0 for every reason and the dormant gauge 0.
No series carries a node id: every label comes from a closed set.
`docs/arch/metrics.md` lists the series with their labels and meanings.

## Reliability Notes

- No local outbox -- if the Redis publish of `release.parsed:v1` fails, the message is not ACKed and the entire load is replayed.
- The candidate flow has no per-message dedup store.
  A `release.requested:v1` redelivered after a successful publish causes a second `release.parsed:v1` naming the same artifacts (a redelivery rewrites identical topology bytes under the same key, and keeps the contract bundle the first parse wrote, whose bytes record that parse's timings, so both events carry the same contract SHA-256); `release-controller` handles this idempotently (the candidate transition only applies while the release is still parsing, and a duplicate is logged and ACKed).
- An unresolvable reference in pass 3 is permanent, but not fatal on first sight: every node is still resolved, the whole failed set is collected, and the load aborts only once pass 3 finishes — one `status=failed, failure_kind=unqualified_reference` (or `invalid_sql`) publish reports every broken node at once, and the message is ACKed since replaying it would not help.
- Compiled SQL that fails to tokenize or parse (`sqlglot.errors.TokenError` / `sqlglot.errors.ParseError`) in pass 3 is likewise a permanent, collected failure: its node joins the same failed set and the release is reported as `status=failed, failure_kind=invalid_sql` (or `unqualified_reference`, whichever the contract gives precedence when both kinds appear in the set) and ACKed rather than left for the reclaim sweep, which is reserved for transient infrastructure failures.
- An S3 upload failure in pass 4 aborts the load.
  A connection error or 5xx is an infrastructure error and the message is retried after a pause; any other upload error is reported as `status=failed, failure_kind=internal` and ACKed.
  Either every python node's validation spec is uploaded before the topology artifact is written, or no result is published.
- A code-bundle, contract-bundle or topology-artifact write failure is classified the same way, so a result is never published with a dangling `code_bundle_uri`, `contract_bundle_uri` or `topology_uri`.
  The code bundle upload runs only after every python node's validation spec has uploaded, the contract bundle after it, and the topology artifact is written last.
- Releases enter through `release-controller`'s `POST /releases`, which emits `release.requested:v1` for this component to parse.
