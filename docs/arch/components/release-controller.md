# release-controller
One sentence per line, so git merges edits to different sentences.

## Purpose

`release-controller` owns the dbt release check candidate-release lifecycle: it gates every candidate behind a validation that rebuilds the changed nodes and their downstream descendants in a candidate schema, beside an empty table of the production shape of each table those nodes read (across project boundaries; a table production lacks, which the table check finds, is built from its own code instead), and only swaps production (topology, schedules, image tags) when validation passes.
It holds the live release — the single source of truth for what is live — and each project's production pointer, and orchestrates the release state machine across topology-controller, execution-controller, and catalog via Redis streams.
A release check comes in two kinds, a candidate release's, which a team's CI posts, and a fix's, which agent-remediation posts to find out whether a proposed fix holds, and one FIFO queue serialises both, so a fix's release check and a candidate release never build against the same candidate schema at the same time.

**Runtime**: Go component.
Exposes an HTTP API and a read-only gRPC service (`release.v1.ReleaseQuery`, port 50056) and consumes/produces Redis streams; persists to its own Postgres database via a transactional outbox.

## Owned Storage

Postgres (its own database, `continuo_release` unless `POSTGRES_DB` names another).
Tables:

| Table | Purpose |
|---|---|
| `release_checks` | One row per release check, of either kind. `check_id` is the primary key; `check_kind` (`candidate` or `fix`) says which. Shared columns, present and meaningful for both kinds: `status`, `manifest_kind` (`dbt`, `python` or `ontology`, set at creation and immutable thereafter — it decides whether the check takes the compile leg at all, see Processing Logic; a python or ontology check skips it.), `changed_project` (the single project this delta belongs to), the per-project `image_tags` map assembled at activation, the candidate topology reference `candidate_topology_uri` / `candidate_topology_sha256` / `candidate_node_count` (the topology itself is an S3 artifact, never a column), `code_bundle_uri` (S3 URI of the check's code-bundle contract document, set from the `release.parsed:v1` parse result), `candidate_contract_bundle_uri` / `candidate_contract_bundle_sha256` (the reference to the check's contract bundle, `tenants/default/topologies/<check_id>/contracts.json.gz`, set from an `ok` parse result; empty until a parse ends `ok` and for a producer that names none), `continuo_contracts` (the version of the `continuo-contracts` library that read the check's contracts, set from both outcomes of the parse, so a rejected check keeps it; empty until the parse ends), `validation_node_ids`, `fail_reason` (a machine-readable token) alongside `fail_detail` (the operator-facing explanation: a `text NOT NULL DEFAULT ''` column with no length limit. For a candidate it is the same string carried as `error_detail` on every `release.rejected:v1` shape that has the field; the `validation` shape carries none on the event, so the validation summary lives only here. Empty when the fail path supplied none; see the compile, seed-build and validation flows below for what each leg writes), `per_node_results` (tagged by `stage` — `parse`, `compile`, `table_check`, `seed_build`, or `validation` — so results from every leg are accumulated and independently addressable on one check; a `parse` entry also carries the parser's own `detail`, the leg having no log to point at, an entry whose attempt wrote its full log to the customer's bucket carries that attempt's `attempt_id`, and a `table_check` entry is named by its project and carries its Job's message as `detail` when the Job failed, as a failed `validation` entry carries what its Job said of the failure; a `validation` entry also carries the node's release check warnings as `warnings`, a list of sentences), `missing_production_tables` (`text[]`, nullable: the node ids the check's table check found production has no table for, sorted; `NULL` when no table check answered, either because the check builds nothing from its production shape or because it has not got that far, and empty when production holds every table it asked about; every leg after the table check plans from it, see "Which tables a check builds"), `failing_nodes`, `transitions` (history), and `created_at`. Candidate-only columns, meaningless (and reset to their zero value) on a `fix` row: the immutable provenance columns `repo` (GitHub owner/name) and `commit_sha` (full SHA) captured at receipt, `bootstrap` (immutable; promotes without validation when set), `rebaseline` (immutable, default false; a bootstrap that re-baselines fingerprints, so its promotion tells run-controller to adopt every live seed at the release's hash instead of reloading it; the CHECK `release_checks_rebaseline_needs_bootstrap` allows it only with `bootstrap`), `round` (default `1`; on a candidate, how many times a human has asked this rejected candidate to "try again," capped in code at `MaxRounds = 3`; on a fix's release check, the round of the try it verifies), and `rejection_payload` (JSONB, nullable) — the exact `release.rejected:v1` payload this candidate emitted at its (healable) rejection, kept so a later round can replay it verbatim instead of re-deriving it from the aggregate; set at every candidate rejection, whatever the reason — every parse reason (`invalid_sql`, `unqualified_reference`, `invalid_contract`, `invalid_artifact`, `internal_error`), every reason from the compile leg (`compile_failed`, `parse_rehearsal_failed`, `artifact_upload_failed`), `duplicate_table`, `unbuildable_cross_project_upstream`, `seed_build_failed`, `validation_failed` and `upstream_build_from_prod_failed`, regardless of whether that particular reason is itself retryable. Fix-only columns, meaningless on a candidate row: `verifies_release_id` (the rejected candidate this check verifies a fix for), `try` (default `0`; the number, within its `round`, of the try of that candidate's remediation this check verifies), and `source_overlay_uri` (default `''`; the S3 URI of the source-overlay tarball that the compile and seed-build legs of a dbt fix's release check lay over the project, so the check compiles a proposed fix rather than the committed source — always empty for the release check of a python project's fix, which is verified by its packed bundle instead). A `release_checks_kind_status_check` constraint pins kind to status: a `candidate` row's status is never `passed` or `failed`; a `fix` row's status is never `promoted`, `rejected`, or `superseded` — so a check can only ever reach the terminal statuses that belong to its own kind. `status` itself is constrained to `received`, `compiling`, `parsing`, `checking_tables`, `seed_building`, `validating` (shared by both kinds), `promoted`, `rejected`, `superseded` (candidate terminals), and `passed`, `failed` (fix terminals). Four indexes serve the table: `idx_release_checks_active` (on `created_at`, filtered to the six non-terminal statuses) backs the FIFO's single-active-check query for either kind; `idx_release_checks_kind_created` (`check_kind, created_at DESC, check_id DESC`) and `idx_release_checks_kind_status_created` (`check_kind, status, created_at DESC, check_id DESC`) back `GET /releases` and `GET /release-checks`, both of which always filter on kind; `idx_release_checks_verifies` (`verifies_release_id`, filtered to `check_kind = 'fix'`) backs `GET /release-checks?verifies=`, the release page's "Release checks" section. `notices` (`jsonb` NOT NULL DEFAULT `'[]'`) holds the release's seed reload notices (see "Seed reload notices"), always `[]` on a fix's release check and on a rebaseline release. The three contract columns are `text NOT NULL DEFAULT ''`. `parse_ms` and `contracts_ms` (`BIGINT`) and `contracts_by_family` (`JSONB`) are all nullable: the milliseconds of the check's parse without its contract stages, the milliseconds of its contract stages, and the contract bundle's count by family (`{"dbt": n, "python": n}`, a family with none left out), set from the parse result and `NULL` until a parse reports them. `release.NewParseTimings` (`domain/release/parse_timings.go`) holds the presence rule: both durations are set together, and two zero durations mean the producer does not report them, so both stay `NULL` (the compatibility rule of `pkg/events`, which decodes a missing duration as 0, so a parse that reports 0 for both is stored as not reported too); a count that decodes as nil stays `NULL`, and one that decodes as an empty map is stored as `{}` (an `ok` release with no contract). A result of a topology-controller that predates the fields leaves all three `NULL`. The repository's `rowToCheck` reads both durations back or neither, so a row that holds only one of them loads with no duration. The CHECK `release_checks_manifest_kind_check` admits `dbt`, `python` and `ontology`. |
| `live_release` | The live release, one row: the promoted `release_id`, a reference to its topology artifact (`topology_uri`, `topology_sha256`, `node_count`; the topology itself is never a column) and `promotion_seq`, the seq the release was last announced under. Only a candidate's promotion moves `release_id`; a re-announcement changes only the seq. |
| `promotion_sequence` | Single-row counter (`id = 1`, `last_seq`). Every promotion and every announcement takes the next value from it in the transaction that records the announcement, so promotion seqs are strictly increasing per install and never reused. |
| `production_pointers` | One row per project, the project's production pointer: `{project_name, release_id, manifest_s3_key, manifest_kind, image_tag, image_digest, updated_at}`. `image_digest` is the digest the promoted release named beside `image_tag`, `''` when it named none (a promotion writes both, so a stored release that names no digest clears the earlier one). `manifest_kind` (`dbt`, `python` or `ontology`; both `manifest_kind` CHECKs, `release_checks_manifest_kind_check` and `production_pointers_manifest_kind_check`, admit `ontology`). The install's company ontology is the one project whose pointer has the kind `ontology`, with the `manifest_s3_key` `<project>/<release_id>/ontology.yaml` (see "The ontology kind") records how that project's canonical artifact is authored and parsed, so `AssembleManifestSet` can carry the right `kind` forward onto the next release's `manifest_keys` entry for that project without re-deriving it. Records which manifest key and image tag are currently live for each project; the full production manifest set is reconstructed by collecting every project's pointer at activation time. |
| `release_controller_outbox` | Transactional outbox; one row per produced event, drained by the outbox publisher, which wakes on commit and polls every 5 seconds as a fallback. |
| `worker_max_job_sizes` | The maximum Job size each tenant's worker last told, one row per tenant: `tenant_id` (primary key), `max_job_sizes` (JSONB: `default` and `projects`, each an object of `memory_bytes` and `cpu_millicores`, an amount that is not set left out) and `told_at` (when execution-controller stored it, by its database's clock). A copy of `worker.max_job_size.told:v1`, of which the latest `told_at` wins (see "On `worker.max_job_size.told:v1`"). A tenant whose worker has told none has no row. |
| `message_processing` | Inbound dedup ledger (`outbox_entry_id` / message id) for idempotent consumption. |

The component opens `continuo_release` through `pkg/db.Connect` (`POSTGRES_DB` is optional and defaults to `continuo_release`).
The pool allows 15 open and 5 idle connections; `DB_MAX_OPEN_CONNS` and `DB_MAX_IDLE_CONNS` override them (see `docs/arch/04-component-ownership.md`, "Postgres Connection Convention").
Connections live 30 minutes and idle ones 5 minutes.
`DB_SSLMODE` is honoured.
The outbox relay holds one more connection, a dedicated `LISTEN` on `release_controller_outbox`, outside the pool.

A check holds only a reference to its candidate topology.
The nodes live in one immutable S3 artifact per release (`tenants/default/topologies/<release_id>/topology.json.gz`; format in `docs/arch/01-topology.md`), and the check row stores `candidate_topology_uri`, `candidate_topology_sha256` and `candidate_node_count`.
Every read of a check's topology — the changed-set diff, the dependency closures, the fix build sets, rejection evidence, the seed-build leg, per-node validation results, the activation guard, `GET /releases` counts and promotion — goes through the `TopologyArtifactStore` port, never through Postgres.
`GET /releases` reads each check's stored `candidate_node_count`; `GET /live-release` reads the live release's stored `node_count`.

A check holds its contract bundle the same way: topology-controller writes the release's contracts, dbt and python, once to `tenants/default/topologies/<release_id>/contracts.json.gz` (see `components/topology-controller.md`, "Contract bundle"), and the check row stores only `candidate_contract_bundle_uri` and `candidate_contract_bundle_sha256` from the `ok` parse result (`release.ContractBundleRef`), with the `continuo_contracts` version that either outcome names.
release-controller never reads the bundle: it carries the reference on `release.promoted:v1` and on `GET /releases/{id}`, and its retention deletes the bundle of a run that was never promoted.

**`TopologyArtifactStore`** (`service/ports`) is a reader and writer of those artifacts.
`Load(ref)` fetches the object, verifies its SHA-256 against the reference, gunzips and decodes it, and distinguishes a missing object (`ErrTopologyArtifactNotFound`) from an object that fails the checksum, decode or size check, or sits outside the install's bucket (`ErrTopologyArtifactCorrupt`); any other error means the object store was unreachable.
`Write(release_id, topology)` stores the canonical gzipped artifact and returns its reference.
The S3 adapter keeps a small LRU of decoded topologies keyed by reference; artifacts are immutable, so a cached entry never goes stale, and `Write` primes the cache with what a reader of the stored bytes would decode.
Both directions carry every node's declared `timeout_seconds` (`release.Node.TimeoutSeconds`, 0 when the node declares none) and the `memory_bytes` and `cpu_millicores` it asks for (`release.Node.Asked`, 0 for one it does not ask for), and a Python node's `mode_type` (`release.Node.ModeType`, empty on a dbt node), so a topology written and read back keeps them.

E2E production fixtures written by `seedLiveRelease` carry each node's `unique_id`, `content_hash`, and `project_name`.
The helper requires a nonempty project in its input.
`seedProductionPointers` retains baseline pointers for every live project, including the candidate's changed project: assembly replaces that pointer for the candidate, while a fix's release check editing another project still needs it to satisfy the activation guard.
The content hashes supply the change-detection baseline: the e2e harness asks topology-controller's own parser for them (`contentHashesOf`, which runs the parser in the topology-controller container over a manifest and its compile extras), so no second copy of the hash formula exists in Go.

**Startup queue advance.**
After migrations and before the stream consumers start, release-controller advances the release queue once (`handlers.AdvanceQueue`), so a candidate held while maintenance mode was on activates on the restart that turns it off, not at the next submission.
The advance retries with exponential backoff (1 s doubling to 60 s) while Postgres or the object store is unreachable, with readiness held false; any other failure is logged and left to the next queue event.

**Derived candidate URIs.**
The run stores no per-node candidate URI.
`validation.requested:v1` and `release.rejected:v1` carry a full `s3://` `candidate_artifact_uri` derived per node (`candidateArtifactURI`): for `dbt-model`, `dbt-snapshot` and `dbt-test` the compiled SQL its project's compile Job stored, `s3://<bucket>/tenants/<tenant>/projects/<project>/<manifest_release_id>/compiled/<manifest_unique_id>.sql` (`handlers.CompiledCodeKey` in `service/handlers/manifest_layout.go`, from the topology's `manifest_unique_id` and `manifest_release_id`; empty when the topology names neither), dbt's own compiled SQL with production schema names; for `python-node`, `python-csv` and `python-api` the validation spec topology-controller writes, `s3://<bucket>/tenants/<tenant>/candidate-sql/<release_id>/candidate_<unique_id>.json` (`pkg/topologyartifact.CandidateObjectKey`); for `dbt-seed` the seed check file this check's compile copied, `s3://<bucket>/tenants/<tenant>/seed-checks/<release_id>/<project>/<manifest_unique_id>.json` (`compileleg.SeedCheckURI`), when the topology names the seed's `manifest_unique_id` and its `manifest_release_id` is the check's own id, else none, so a seed of a project the check did not compile gets none and its check only confirms that its table holds no row; none for an `unknown-external` node.
Every tenant's folder release-controller names a release's file in is the default tenant's (`releaseTenant`, `pkg/events.DefaultTenantID`, in `service/handlers/manifest_layout.go`): release-controller keeps no tenant on a release and sends every leg under the default tenant, so a dbt manifest, a node's compiled SQL, a Python node's validation spec and a seed check file each sit under `tenants/default/` (`pkg/tenantfiles`), where the components that write them seal them with the default tenant's key; a Python project's `odcs-bundle.json` and the ontology file stay at `<project>/<release_id>/`, as the team's CI uploads them.
Each node of `validation.requested:v1` also carries `candidate_tables` = `release.NodesByID.CandidateTables` (`domain/release/candidate_tables.go`): each upstream's `resolved_relation_id` split at its first dot into `[schema, relation]`, leaving out an unknown-external upstream, the node's own table (an incremental model's read of itself stays on production) and an upstream the topology does not hold, sorted and listed once.
The validation runtime points each listed table of the compiled SQL at the candidate schema and changes nothing else of it ("The candidate SQL" in `execution-controller.md`).
A model or snapshot of `build_from_sql` that the project's own dbt builds (`release.Node.DbtBuildsOneTable`) also carries `manifest_unique_id` and `original_file_path`, by which that dbt finds the node it builds with no rows, and the `memory_bytes` and `cpu_millicores` the node asks for.
`domain/release/testdata/candidate_sql_cases.json` (130 cases, copied into continuo-python-runtime's tests) pins the table list, and byte for byte the SQL the runtime runs with it.

**Production topology.**
The live release references the live topology the same way a check references its candidate: an immutable artifact at `tenants/default/topologies/<release_id>/topology.json.gz`, read through `TopologyArtifactStore`.
Promotion points the live release at the promoted release's own candidate artifact, so no topology is copied.
The artifact lists every node (`unique_id`, `schema_name`, `table_name`, `resolved_relation_id`, `project_name`, `node_type`, `content_hash`, `image_tag`, `upstream_unique_ids`, `schedule`, `secret_ref` when the node names one, and `relation_name`, `seed_columns_hash`, `materialized`, `full_refresh`, `seed_columns`, `manifest_unique_id` and `manifest_release_id` (`release.Node.ManifestUniqueID`, `ManifestReleaseID`) when set, which the store, `announce-topology` and every topology walk keep); the per-node `content_hash` comparison against it determines which nodes a new candidate must validate.
The artifact keeps every `dbt-test` node the promoted candidate carried: change detection diffs a new candidate's tests against it by `content_hash` exactly as it does models, so a test whose compiled SQL is unchanged since the last release is not treated as a new node needing a bind check.
`resolved_relation_id` is the physical relation the node's build actually writes (its dbt alias, when it has one, else the same name as `unique_id`'s own table segment; a versioned model's alias defaults to `<name>_v<version>` while its `unique_id` ends in `<name>.v<version>`); it is what `DuplicateClaims` groups on, not `unique_id`.
`secret_ref` is the `continuo-api-*` Secret name a `python-api` node's production pod reads its credentials from; it is omitted from the JSON when empty and reads as empty when absent.
`candidate_artifact_uri` is not part of the artifact: it is derived per check (see Derived candidate URIs).
`code_bundle_uri` is a release-level column, not a per-node topology field; it is set once from the parse result and carried unchanged onto `release.promoted:v1`.

**Promotion seqs.**
`promotion_seq` numbers every announcement of a topology to the rest of continuo.
`PromotionSequenceRepository.Next` increments the single `promotion_sequence` row and returns the new value; it is called inside the transaction that writes the announcement (a promotion, a re-announcement, or an `announce-topology` command), so a rolled-back announcement takes no seq and committed announcements are strictly increasing.
`LiveRelease.Update` and `LiveRelease.Reannounce` refuse a seq that does not exceed the one the live release already holds.
Consumers keep the highest seq they applied and ignore a lower one, which is how a late or redelivered announcement never replaces a newer topology.

**`announce-topology`.**
A command (`release-controller/cmd/announce-topology`, shipped in the component image) that reads the same `POSTGRES_*` and S3 environment as the component and drives `handlers.AnnounceTopology` / `ReannounceLiveRelease` / `LiveReleaseTopology`.
`--release-id <id> --topology <path|->` writes the supplied nodes as that release's artifact, takes the next seq and queues a `release.promoted:v1` row for it; the live release does not move, so the next real promotion is still diffed against the production release and, carrying a higher seq, replaces the announced topology everywhere.
The release id must match the public release API's id pattern and must not already name a release check or the live release; an empty topology is refused.
`--reannounce-live` announces the live release's own artifact again under a fresh seq (moving every consumer back to it); `--print-live` writes the live release's nodes to stdout and announces nothing. stdout carries one JSON object `{release_id, promotion_seq, topology_uri, topology_sha256}` (or the node array for `--print-live`); diagnostics go to stderr.
A node of the supplied topology, of `--print-live`'s output and of the re-announced artifact keeps its `timeout_seconds`, `memory_bytes`, `cpu_millicores` and `mode_type`, so a re-announce never drops a declared timeout, an asked size or a Python node's mode.
Exit codes: 0 ok, 1 error, 2 usage, 3 nothing promoted yet.
The command writes only the artifact and the outbox row; the running release-controller publishes it.
The benchmark and e2e harnesses use it to load a topology and to restore the live one.

## Inbound Interfaces

### HTTP

| Route | Purpose |
|---|---|
| `POST /releases` | Accept a candidate release for a single project. Body: `{project, release_id, image_tag, image_digest, repo, commit_sha, bootstrap?, rebaseline?, kind?}`. `image_digest` must be `sha256:` followed by 64 lowercase hex digits (`model.ValidateImageDigest`), else 400; it is required for the kinds `dbt` and `python`, whose nodes run in Jobs (`release.ManifestKind.RunsImage`), and a release of either without it is answered 400 after every other field check, before the release id is looked up, naming the project (`invalid candidate: project "<name>" names its image without a digest: send image_digest, the digest (sha256:<64 hex>) your registry reported for the image image_tag names`, from `release.Image.RequireDigest`); a release of kind `ontology` may leave it out; it is one of the release's facts with `image_tag` (`release.Image`), so a resubmit of the id with another digest is a 409. `repo` (GitHub owner/name) and `commit_sha` (full SHA) are required; missing either returns 400. Its caller supplies them: `ui`, the only caller of this route, takes them from a CI token's `repository` and `sha` claims, or passes a human caller's body values through. `kind` is optional (`"dbt"`, `"python"` or `"ontology"`); absent or empty defaults to `"dbt"`, and any other value returns 400. The kind `ontology` has its own answers (see "The ontology kind"). Any other kind returns 400 with `invalid candidate: unknown manifest kind "<kind>" (expected "dbt", "python" or "ontology")`. Answers `202 {release_id, status: "received"}` on success, `400` (plain-text message) for any invalid input, `409` (plain-text message) when the id already names a fix's release check or a candidate with different facts (for a candidate the text names the id once: `release id already names a different candidate: "<id>" has a different project, image tag, kind, bootstrap or rebaseline flag, or source change`), and `500` with the generic body `internal error` for a storage or timeout failure (the detail is logged, never returned). Idempotent on `release_id`: resubmitting a `release_id` with the same project, image tag, kind (absent meaning `dbt`), bootstrap flag, rebaseline flag, `repo` and `commit_sha` is a no-op answered `202`, whatever status the stored candidate has reached; a resubmit that differs in any of them is `409` (`ErrReleaseIDConflict`), so a `202` always means the stored candidate is the one sent. The HTTP adapter decodes the body into its own `ReceiveCandidateRequest` and maps it onto the application layer's untagged `ReceiveCandidateInput`. `bootstrap:true` promotes without validation (see Processing Logic). `rebaseline` is optional (default false) and is accepted only together with `bootstrap:true`; `rebaseline:true` without it returns 400 (`rebaseline is accepted only together with bootstrap`). `source_overlay_uri` and `verifies_release_id` are **refused (400)**: those belong to the release check of a fix, on `POST /release-checks` — a body carrying either is answered with a clear error naming the right endpoint, rather than the values being silently ignored. |
| `GET /releases/{id}` | Full candidate detail: `{release_id, status, changed_project, manifest_kind, transitions, validation_node_ids, reject_reason, reject_detail, failing_nodes, per_node_results, image_tags, image_digests, bootstrap, rebaseline, repo, commit_sha, round, notices, warnings, continuo_contracts, contract_bundle_uri, contract_bundle_sha256}`. `image_digests` names each project of the release whose image has a digest. `notices` is the release's seed reload notices, `[]` when it has none (see "Seed reload notices"). `warnings` is the release check warnings of its nodes, each `{node_id, message}`, `[]` when there is none (see "Release check warnings"). `continuo_contracts` is the version of the `continuo-contracts` library that read the release's contracts, `""` until the parse ends and kept on a release the parse rejected; `contract_bundle_uri` and `contract_bundle_sha256` name the release's contract bundle, `""` until a parse ends `ok` (agent-remediation reads them; ui's public `GET /api/v1/releases/:id` passes on only `continuo_contracts`). `parse_ms`, `contracts_ms` and `contracts_by_family` are in the body only when the check holds them (the keys are absent for a check the parse has not reached and for a check parsed by a producer that does not report them); ui's `GET /api/releases/:id` passes them on, and the public route names none. `manifest_kind` (`dbt` or `python`, or `python` for a check stored with it) says how the artifact is parsed and therefore which legs of the release check the release takes; the UI previews the remaining stages from it. `404` when the id is unknown **or names a fix's release check** — a fix's release check is read through `GET /release-checks/{id}` instead. `reject_detail` is the operator-facing explanation of the rejection (`fail_detail` under its public name; empty string when the release is not rejected, or when the reject path supplied none). A validation, seed-build or plain compile rejection carries a summary of which nodes did not pass, built from the topology: the why stays with each node, in its log and, for a validation node, in its `detail`. execution-controller sends an error text for the whole leg (`error_detail`) only when a setting, a memory limit or the candidate schema stopped it, and `reject_detail` then holds that text. `per_node_results` is an array of `{stage, node_id, status, dbt_log_uri, run_results_uri, attempt_id?, duration_ms, file_path?, node_type?, detail?, warnings?}` accumulated across every leg of the release check; `attempt_id` names the node's attempt in execution-controller when the attempt wrote its full log to the customer's bucket, so the ui opens that log through the worker (a succeeded node has no `dbt_log_uri`: continuo keeps only a failed attempt's log); the `stage` field (`parse`, `compile`, `table_check`, `seed_build`, or `validation`) identifies which leg produced each entry. For the compile leg the single entry's `node_id` is the project name, and for the table check each entry's `node_id` is a project whose tables its Job asked about; `file_path` is non-empty when the failure maps to a specific source file. `duration_ms` is the time the node's Job ran, in whole milliseconds, and is populated for the per-node results of the `compile`, `table_check`, `seed_build` and `validation` legs: the first three read it from the entries of `compile.completed:v1`, `table.check.completed:v1` and `seed.build.completed:v1`, the fourth from the node results on `validation.result:v1`. It is absent (zero) for a node that never started and for a skipped validation node. `node_type` is populated for a `validation`- and a `parse`-stage entry (empty for `compile`/`seed_build`), letting the UI render a `dbt-test` node's row — its "binds"/"does not bind" status and test label — without a separate topology lookup. `detail` is the leg's own diagnostic for that node and is populated for a `parse`-stage entry, which carries the parser's error text with the line and column it rejected (a parse rejection precedes every Job, so the entry has no `dbt_log_uri` to open and this text is the only evidence the failure produces), and for a failed `table_check`-stage entry, which carries its Job's message, and for a failed `validation`-stage entry, which carries what its Job said of the failure (the `detail` of its result on `validation.result:v1`, such as a seed check's refusal naming one CSV value). The compile and seed-build legs report through their log and leave it empty. `warnings` is the entry's own release check warnings, a list of sentences, populated for a `validation`-stage entry alone. `round` (default `1`) is how many times a human has asked this release to "try again" after a rejection; the UI's release page shows it in the status pill once it exceeds 1. |
| `POST /releases/{id}/retry-remediation` | Start another round on a rejected candidate: sends the candidate's stored `release.rejected:v1` payload, unchanged, with the incremented `round`, on `round.requested:v1`. `202 {release_id, round}` on success. `404 {error: "not_found"}` when the id does not exist, or names a fix's release check (a fix's release check is not a release, so it is reported the same as an unknown id — in practice this branch is defensive: the terminal statuses of a fix's release check are `passed`/`failed`, never `rejected`, so the `not_rejected` refusal below already screens every real one out first). `409 {error}` when refused: `not_rejected` (the check is not currently `rejected`), `not_healable` (the stored reason is not one the `reject_reason` vocabulary marks healable — the healable six are `compile_failed`, `seed_build_failed`, `validation_failed`, `duplicate_table`, `invalid_sql`, `unqualified_reference`), `not_retryable` (no stored `rejection_payload` — the release predates the column), `rounds_exhausted` (`round` is already at the cap of 3), `retry_in_progress` (the current round has not yet produced a fix row — its trigger has not reached agent-remediation yet, or the classifier dropped it), or `fix_open` (some node's latest try in the current round is still generating/verifying/proposed, or any try from any round has a PR that is opening/open/merged — the response also carries `fix_id`/`pr_url` when known). `502 {error: "fix_reader_unavailable"}` when the gRPC read to agent-remediation fails outright, as distinct from a `fix_open` refusal. `500 {error: "internal"}` on any other failure (logged server-side). See Processing Logic → `RetryRemediation` for the full rule order. |
| `GET /releases` | Paginated **candidate** history, newest-first — a fix's release check never appears here. Query params: `status` (optional exact-match filter), `limit` (default 20; values that are unparseable, non-positive, or exceed 100 fall back to the default of 20), `cursor` (opaque keyset cursor). Response: `{"releases":[{release_id, status, created_at, resolved_at, node_count, bootstrap, reject_reason, repo, commit_sha}], "next_cursor":"<opaque or empty>"}`. `resolved_at` is non-empty once a release reaches a terminal status. `repo` and `commit_sha` are the release's stored provenance, carried on each row so the UI can resolve the commit author for the Releases tab without a per-release detail fetch. |
| `POST /release-checks` | Accept a fix's release check for a single edited project. Body: `{check_id, project, image_tag, image_digest, kind, verifies_release_id, round, try, source_overlay_uri?}` (`image_digest` checked as on `POST /releases`, and required: a check without it is answered 400 after every other field check, before the check id is looked up, `invalid input: project "<name>" names its image without a digest: a fix's release check carries the digest release <verifies_release_id> recorded for the project's image`, so no fix is verified for a stored release that names no digest). `check_id`, `project`, `image_tag`, `kind` (`"dbt"` or `"python"` — required, with no default: an absent kind is a caller bug, the kind `python` is refused with the message above behind the prefix `invalid input: `, and the kind `ontology` with `a fix's release check cannot have kind "ontology"` as the whole body, whatever `ONTOLOGY_ENABLED` says), `verifies_release_id`, `round` and `try` (each must be ≥ 1) are all required; missing or invalid any of them returns 400. `source_overlay_uri` is optional and accepted only when `kind` is `"dbt"` (400 otherwise) — a Python project (the kind agent-remediation submits a python fix with) is verified by its packed `odcs-bundle.json` instead, uploaded under the check's own canonical manifest key, and carries no overlay. Idempotent on `check_id`; an id that already names a candidate release returns `409`. It is posted by `agent-remediation`; nothing else submits one. `202 {check_id, status: "received"}` on success. |
| `GET /release-checks/{id}` | The full detail of a fix's release check: `{check_id, status, changed_project, verifies_release_id, round, try, created_at, activated_at, finished_at, transitions, validation_node_ids, failing_nodes, fail_reason, fail_detail, per_node_results, warnings, image_tags, image_digests, manifest_kind}`, plus `parse_ms`, `contracts_ms` and `contracts_by_family` once the check's parse reported them (the keys a release's `GET /releases/{id}` names, built by one helper, and left out the same way). `per_node_results` and `warnings` keep the same shape as a candidate's, so the UI renders both kinds with the same components. `activated_at` and `finished_at` are `""` until the check has left the queue / reached a terminal status. `404` when the id is unknown or names a candidate release. |
| `GET /release-checks?verifies=<release_id>` | The release checks of the fixes that verify one rejected candidate, newest first: `{"checks":[{check_id, status, project, round, try, created_at, activated_at, finished_at, fail_reason}]}`. `verifies` is required — `400` when it is absent. This listing exists for the release detail page's "Release checks" section; there is no unfiltered listing of the release checks of every fix. Unpaginated: bounded by rounds × tries × edited projects, which never grows large. |
| `GET /release-queue` | Which release check holds the release queue right now, of either kind: `{"active": null}` when the queue is idle, otherwise `{"active": {check_id, check_kind, status, project, since}}`, with `verifies_release_id`, `round` and `try` added to that object only when `check_kind` is `"fix"`. `since` is the check's `activated_at`. It is the one read that spans both kinds, so an operator (or the UI's in-flight strip) can see a fix's release check holding the queue slot that queued candidate releases are waiting behind. |
| `GET /live-release` | The live release: `{live_release_id, node_count, updated_at}`. The topology itself is the S3 artifact the live release references; this route returns no nodes. |
| `GET /healthz` | Readiness, backed by the `pkg/liveness` registry. Fails (503) when any registered worker (the stream consumers, the outbox publisher) has exited with an error, any consumer read-loop heartbeat has gone stale, **or** any dependency probe (Redis, Postgres) fails; a dependency outage pulls the pod out of the Service endpoints without restarting it, since a restart does not fix a downstream outage. |
| `GET /livez` | Liveness, backed by the same registry but **workers + heartbeats only** (no dependency probes), so a Redis/Postgres outage does not restart a pod whose consumers are already retrying, while a dead or wedged consumer does. |

The HTTP port is 8088, read from `RELEASE_CONTROLLER_HTTP_PORT`; the chart and docker compose set that variable.
The Kubernetes `readinessProbe` points at `/healthz` and
the `livenessProbe` at `/livez` (`deploy/continuo/values.yaml`:
`probePath: /healthz`, `livenessPath: /livez`).

**Release schema check.**
Right after it opens Postgres, before it serves an API request or starts anything else but its health routes and metrics listener, release-controller reads whether `release_checks`, `live_release`, `production_pointers` and `worker_max_job_sizes` exist in the connection's schema (`ports.ReleaseSchema`, read from `information_schema` by `postgres.ReleaseSchema`).
If any is absent, `handlers.CheckReleaseSchemaInitialized` refuses to start: the process logs `Refusing to start: the release database is not migrated` with an error naming the `db-init-migrate` Job and exits 1, so the pod restarts until the migrations have built the schema.
A failed read also exits 1.

**The ontology kind.**
A release of the kind `ontology` is the install's company ontology: one `ontology.yaml`, which declares no node (see `components/topology-controller.md`, "Ontology").
`ONTOLOGY_ENABLED` (`config.OntologyEnabled`, handed to the handlers as `Deps.OntologyEnabled`) reads `true` or `false`; unset or empty is `false`, and any other value (`TRUE`, `1`, ` true`) is recorded on the config validator, so the process exits at boot.
`ReceiveCandidate` and `ReceiveFix` answer:

| Case | Answer |
|---|---|
| Kind `ontology` with the switch off | `400`, `kind "ontology" is accepted only when the install's ontology switch is on (contracts.ontology.enabled)` (`ErrOntologyDisabled`, which matches `ErrInvalidCandidate`). Checked after the field checks and before the transaction, for a stored release id too. |
| `POST /release-checks` with the kind `ontology` | `400`, `a fix's release check cannot have kind "ontology"` as the whole body, with the switch on or off. |
| Kind `ontology` for a project while another project has that kind, in its production pointer or in a candidate release check that has not ended (`ReleaseCheckRepository.ActiveCandidateProjectsWithKind`) | `409` (`ErrOntologyProjectConflict`), `project "<other>" is the install's ontology: an install has one ontology project`, `<other>` the first of the other projects in name order. |
| Kind `ontology` for a project whose production pointer holds another kind, or another kind for the project whose pointer holds `ontology` | `409`, `project "<name>" is released as kind "<stored>": a project cannot change between kind "ontology" and a node kind`. |

The two `409` texts are the whole response body, with no `invalid candidate:` prefix.
A submission of kind `ontology` takes the release-queue advisory lock (`UnitOfWork.LockReleaseQueue`) right after the transaction begins, before it loads the check, so two concurrent submissions for two projects cannot both pass the check and a promotion cannot slip in between the check and the insert.
The conflict rules apply only to a submission that would create a check: a release id already stored is answered by the idempotence rule whatever the production pointers hold now, so a CI retry stays safe.
At intake the kind-change check reads the production pointers only, so a queued dbt release and a queued ontology release of one project both pass it, and the queue advance checks again when a check becomes the next to run (see "Activation guard").
An ontology check has no compile leg (`ManifestKind.HasCompileLeg()` is true for `dbt` alone), so the queue advance moves it from `Received` straight to `Parsing` and emits `release.requested:v1` with the assembled set.
The other projects of the set are their production pointers, so the parse reads their contracts against the new ontology and rejects the release `invalid_contract` when it breaks a binding.
No node changes, so an accepted ontology release takes the nothing-to-validate path, and promotion writes the ontology project's production pointer with the kind `ontology`.
The ontology's pointer is in the manifest set of every later release, so each release is parsed against the production ontology.
`seed-production-pointers` derives rows from topology nodes and so seeds no ontology row.

At startup the HTTP server comes up before the first dependency connection, with only `/healthz` and `/livez`, so `/livez` answers while the process waits for Postgres (`pkg/db.Connect`) and for Redis (`pkg/redis.WaitForRedis`: 1 s → 10 s backoff, 5-minute budget; a Redis error reply such as `WRONGPASS` exits at once; in `REDIS_ACL_MODE=perComponent` the permission fence runs next and stops the start when the login reaches keys outside its own, see `docs/arch/04-component-ownership.md`, "Credential Convention").
The API routes join them (`Server.ServeAPI`) once the release schema check and the Python kind check have passed and the object store and agent-remediation clients exist, before the wait for Redis, since the API needs only Postgres and S3; until then an API path answers 404.
A `startup` gate (`liveness.Registry.AddStartupGate`) holds readiness at 503 until its outbox publisher, consumers and janitor are running.
Between starting the outbox publisher and the consumers, the component advances the release queue once (`AdvanceQueue`), retrying with backoff (1 s → 60 s) while Postgres or the object store is unreachable.
The API shares that HTTP server, so it answers during the Redis wait; its handlers use only Postgres and S3 and write events to the outbox, which the publisher drains once Redis is reachable.

**The HTTP API is internal-only and has no authentication of its own.**
Its callers are `ui` (the `/api/*` proxy routes and the public `/api/v1` release routes) and `agent-remediation` (which submits the release checks of fixes through `POST /release-checks` and reads `GET /releases/{id}` and `GET /release-checks/{id}`; it never calls `POST /releases`).
In a Kubernetes install the chart's NetworkPolicies admit only those two callers to port 8088, and the Service is not exposed by the ingress.
A deploy pipeline never reaches this API directly: it submits through `ui`'s `POST /api/v1/releases`, where `ui` verifies the pipeline's GitHub Actions OIDC token, checks that the pipeline's repository is bound to the project, fills `repo` and `commit_sha` from the token, and only then forwards the request here (see `docs/arch/components/ui.md`, "Public release API (`/api/v1`)").

`POST /releases` is the production entry point for a deploy: each project's artifact sits at its canonical S3 key — `s3://<bucket>/tenants/<tenant>/projects/<project>/<release_id>/manifest.json` for a `dbt` project (the compile leg stores it, sealed with the tenant's key), `s3://<bucket>/<project>/<release_id>/odcs-bundle.json` for a Python project (the domain repo's own CI packs and uploads it directly, before this POST, since there is no compile leg for python; `odcs-bundle.json` is the output of `continuo-runtime pack`) or `s3://<bucket>/<project>/<release_id>/ontology.yaml` for the `ontology` project (the ontology repository's own CI uploads it directly, before this POST), the last two kept as uploaded — and submits a single-project candidate through `ui`, which forwards it here.
`kind` on the request selects which; the canonical key itself is derived from it via `CanonicalManifestKey`, never supplied by the caller.
The request carries no manifest-key list — release-controller assembles the full per-project set at activation time from the production pointers (see Processing Logic).
It also carries no changed-node list — release-controller derives it.
The submission carries `repo` (`github.repository`, e.g. `org/continuo-demo`) and `commit_sha` (`github.sha`) as required provenance fields (`ui` sets them from the pipeline's token); release-controller stores them verbatim and exposes them on `GET /releases/{id}`.

### Maintenance mode

`MAINTENANCE_ENABLED` is read once at startup from the shared ConfigMap; the component refuses to start unless the value is exactly `true` or `false` (see `docs/arch/04-component-ownership.md`, "Maintenance Mode Convention").
While it is `true`:

- `POST /releases` and `POST /releases/{id}/retry-remediation` answer `503` with `Retry-After: 300` and the body `{"error": "continuo is in maintenance mode: new work is not accepted until it is turned off", "code": "maintenance"}`.
- The queue advance activates only the release checks of fixes.
  A candidate release that is already `received` stays `received`, in creation order, and activates after maintenance is turned off (turning it off restarts the component, and the startup queue advance activates it); a fix's release check of a remediation try already in progress still passes through every leg to its verdict.
- `POST /release-checks` stays open, so a try already in progress can submit its runs.
  Reads (`GET`) are never refused.

A run that is already active when maintenance begins drains to its terminal status.

### gRPC — `release.v1.ReleaseQuery` (port 50056)

A read-only gRPC server (`adapters/grpc.ReleaseQueryServer`) on `RELEASE_CONTROLLER_GRPC_PORT` (default 50056), started once everything else is running and stopped gracefully, within 5 seconds, when the process's context ends.
A serve error other than the server having been stopped exits the process non-zero, as an HTTP server failure does, so the pod restarts rather than stay ready without it.
It reads through the same Postgres database and needs nothing else.
The identity interceptor (`pkg/identity`) runs first, then a logging interceptor that logs every call and a failure at error level only when it is the server's.
Server reflection is registered.
It serves two RPCs:

- **`GetReleaseNotices(release_id)`** answers `release_id`, `status` and `notices` (`ReleaseNotice`: `kind`, `node_id`, `project`, `engine_family`, `change`, `columns` (`added`, `removed`, `retyped`), `load` (`operation`, `drops_table`, `reason`), `rebuilds` (`node_id`, `materialized`, `operation`, `schedule`), `refresh_on_schedule` (`node_id`, `materialized`, `schedule`), `warehouse` (`checked`, `completeness`, `outside_continuo`: `object`, `kind`, `owner`), `prediction`, `stop_reason`, `unvalidated`), in node-id order, mapped from the same wire DTOs `GET /releases/{id}` returns (the `run` operation spelled out, no list ever null).
- **`GetReleaseWarnings(release_id)`** answers `release_id`, `status` and `warnings` (`ReleaseWarning`: `node_id`, `message`), the release check warnings of the release in node-id order, those `GET /releases/{id}` returns (see "Release check warnings").

For both, an empty `release_id` is `INVALID_ARGUMENT` (`release_id is required`); an id that names no candidate release, a fix's release check's included, is `NOT_FOUND`; a read error is `INTERNAL`.
Their one caller is the CLI (`continuo release notices` and `continuo release warnings`), run by an operator or by agent-chat (`CONTINUO_RELEASE_CONTROLLER_ADDR`).
In a Kubernetes install the NetworkPolicy `<release>-allow-release-controller-grpc` admits agent-chat alone to port 50056, and agent-chat reaches it at `global.releaseControllerGrpcAddr` (default `release-controller:50056`).
`cli/proto/release/v1/release.proto` is a copy of `release-controller/proto/release/v1/release.proto` that differs only in its `go_package` line, which `make guards` checks.

### Redis consumer

| Stream | Group | Description |
|---|---|---|
| `compile.completed:v1` | `release-controller-compile-completed` | Compile job result from execution-controller. |
| `release.parsed:v1` | `release-controller-release-parsed` | Reference to the resolved candidate topology artifact (`topology_uri`, `topology_sha256`, `node_count`, `code_bundle_uri`) and to the release's contract bundle (`contract_bundle_uri`, `contract_bundle_sha256`), or a parse failure, from topology-controller; both outcomes carry `continuo_contracts`, `parse_ms` and `contracts_ms`, which the check stores, and an `ok` result carries `contracts_by_family`, which it stores too. |
| `table.check.completed:v1` | `release-controller-table-check-completed` | The table check's result from execution-controller: `{release_id, status, per_node[{node_id, status, dbt_log_uri?, attempt_id?, duration_ms?, tables[{schema, name, present}], error_detail?}], recipe_refused?, job_out_of_memory?, error_detail?}`, one `per_node` entry per project, named by the project, with its Job's answer for each table it asked about and, for a Job that failed, its message (see "On `table.check.completed:v1`"). |
| `seed.build.completed:v1` | `release-controller-seed-build-completed` | Aggregate seed-build results from execution-controller. |
| `validation.result:v1` | `release-controller-validation-result` | Unified validation-leg stream from execution-controller. Carries per-node outcomes (`kind=node`, one per node as it settles) and the terminal decision with every node's outcome (`kind=complete`, emitted last), which alone ends the release check (see "On `validation.result:v1`"). |
| `worker.max_job_size.told:v1` | `release-controller-worker-max-job-size-told` | The maximum Job size a tenant's worker told execution-controller, `{told_at, max_job_sizes}` under the worker's tenant: at each connection of the worker and at each change (see "On `worker.max_job_size.told:v1`"). |

### Metrics endpoint

`release-controller` serves Prometheus metrics at `GET /metrics` on `METRICS_PORT` (default `9464`), a listener of its own that is bound during startup; the component refuses to start when the port is taken.
It emits `continuo_consumer_handler_duration_seconds`, `continuo_consumer_dead_letters_total`, `continuo_consumer_infra_pauses_total`, `continuo_consumer_lag` and `continuo_consumer_pending` for every consumer group it runs; `continuo_outbox_published_total`, `continuo_outbox_publish_failures_total`, `continuo_outbox_backlog`, `continuo_outbox_oldest_open_age_seconds` and `continuo_outbox_dead_letters` for `release_controller_outbox`; `continuo_releases_total` and `continuo_release_stage_duration_seconds` for the release lifecycle (see "Metrics"); and `go_sql_*` for its Postgres pool, plus the Go runtime and process collectors.
Every series also carries `component=<name>`.
Lag, pending and backlog are read at scrape time with a 2-second budget.
See `docs/arch/metrics.md` for the series, labels and chart values.

### gRPC — `release.v1.FailedLogErasure` (port 50056, beside `release.v1.ReleaseQuery`)

Failed-log erasure, which an admin starts with `continuo erase` (flow 24 of `03-sequence-flows.md`; its errors in `05-error-classification.md`, "Failed-log erasure").
`EraseTenant` blanks, in every release check, each node result's `detail`, `dbt_log_uri` and `run_results_uri` in `per_node_results`, the same text in `rejection_payload`, and `fail_detail`; statuses, node ids, reasons, timings, `failing_nodes` and release check warnings, which name columns and types and no value, stay.
`ErasePrecedents` does the same for each named node in the candidate release's check and in every fix check that verifies it, and blanks `fail_detail` only where `failing_nodes` holds the node.
Every release check is the install's one tenant's (`pkg/events.DefaultTenantID`), and each check is erased in its own short transaction under its row lock.
A call with `dry_run` set makes the same checks, counts and changes nothing; a second call counts 0; each call that changed something, or that an error stopped once it had begun, logs one `failed-log erasure` line with `tenant_id`, `named`, `failed_log_copies`, `failure_messages`, `failure_lines`, `reason`, the caller's `user_id` and, when an error stopped it, `stopped_by`.

## Outbound Interfaces

### Redis producer

| Stream | Consumed by | Emitted when |
|---|---|---|
| `compile.requested:v1` | execution-controller | A check activates and its `manifest_kind` is `dbt`; the changed project's dbt compile is needed to produce a fresh manifest. Payload: `{release_id, project, image_tag, bucket, candidate_schema, fix, source_overlay_uri?}` — the key stays `release_id` on the wire regardless of check kind. `candidate_schema` (`"_candidate_" + SanitizeSchemaSuffix(check_id)`) is always set, driving the compile Job's parse-export/rehearsal gate (see the execution-controller doc's `LegRecipe`). `source_overlay_uri` is threaded verbatim from the check row and is non-empty only for the release check of a proposed dbt fix; it makes the compile Job lay that overlay over the team's project before dbt runs. |
| `release.requested:v1` | topology-controller | A check becomes ready to parse: a `dbt` check transitions from Compiling to Parsing (on `compile.completed:v1`); a `python` or `ontology` check, which has no compile leg, transitions directly from Received to Parsing at activation. Either way it carries the assembled `manifest_keys` set (the changed project plus every other project's production manifest, each entry's `kind` explicit) and the assembled `image_tags` map (project → image tag) to parse. |
| `table.check.requested:v1` | execution-controller | A parsed check's plan builds at least one table from its production shape (`release.TablesToCheck` is not empty), so before the plan is fixed the check asks which of the tables it may build from their production shape production holds. Payload: `{release_id, project, fix, projects[{project_name, tables[{unique_id, schema_name, table_name}]}]}` — `project` and `fix` as on `seed.build.requested:v1`; one `projects` entry per project that owns such a table, sorted by project, with that project's tables sorted by id, which execution-controller asks about with that project's own `warehouse` login. Written with the transition to `checking_tables`, and carries the release check leg envelope like every leg request. |
| `seed.build.requested:v1` | execution-controller | A check whose fixed plan rebuilds dbt-seed nodes (a new or changed seed, or a seed production lacks) needs their tables created in the candidate schema, with production's types and no rows, before validation, which then checks each of them (`check_seed`); it is sent from the parse leg, or from the table check's answer when the check took one. Payload: `{release_id, mode, project, fix, candidate_schema, image_tags, seeds, seed_ids_in_order, source_overlay_uri?}` — `project` is the releasing project (`ChangedProject`), and `fix` is `true` for a fix's release check, in which each seed build of the releasing project runs the fix's code with that project's `warehouse_verify` role; every other seed build runs with the `warehouse` role of its seed's `project_name`; each `seeds` entry is `{unique_id, project_name, node_type, schema_name, table_name, image_tag}` plus `memory_bytes` and `cpu_millicores` for a seed that asks for them, plus `changed_by_fix: true` for a seed the fix changed (`nodesTheFixChanged`) plus `dependents_check` (a report-mode dependents check against the seed's production relation, the shape of `task.dispatch:v1`'s) on a noticed seed whose load creates its table again and is not refused (see "Seed reload notices"); `source_overlay_uri` is threaded from the check row exactly as on `compile.requested:v1` and is present only for the release check of a proposed dbt fix, so the Job of each seed of the releasing project builds from the project with the proposed files, not the committed ones. |
| `validation.requested:v1` | execution-controller | A check has changed nodes to validate. Its payload names the releasing project (`project`) and the fix mark (`fix`) as `seed.build.requested:v1` does, and so do the requests the table check's answer and a seed build's success send. Each node names its project (`project_name`), whose own `warehouse` login builds or copies its table, and a node the fix changed (the fix's scope, `nodesTheFixChanged`; every node changed against production when the release the fix verifies cannot be read) carries `changed_by_fix: true`, whose Job runs the fix's code with the releasing project's `warehouse_verify` role. The request of a fix's release check carries the fix's `source_overlay_uri` as `seed.build.requested:v1` does (`requestValidation`), and the Job of each model or snapshot of the releasing project that the project's own dbt builds lays it over the project, changed by the fix or not. A model or snapshot built from its code whose dbt materialization is `table`, `view`, `incremental`, `materialized_view` or `snapshot` (`release.Node.DbtBuildsOneTable`) carries `manifest_unique_id`, `original_file_path` and the memory and CPU it asks for, so the project's own dbt builds it; a model of any other materialization (`ephemeral`, DuckDB's `external` and `table_function`, one a team wrote under a name of its own) carries none of them, and the validation runtime builds its table from its SQL alone, since its own build makes no table or can write outside the candidate schema. Like `compile.requested:v1` and `seed.build.requested:v1`, the entry carries the release check leg envelope (`tenant_id` `default`, rendered when the row is published) beside its payload; see `docs/arch/streams.md`, "Release check legs". |
| `release.promoted:v1` | catalog (groups `catalog-release-topology`, `catalog-release-versions` and `catalog-release-contracts`), run-controller (group `run-controller-release-promoted`), execution-controller (group `execution-controller-release-promoted`) | A topology becomes the live one: a candidate is promoted, or a topology is announced without moving the live release (the `announce-topology` command, which announces a supplied topology or re-announces the live release). Only a candidate's promotion or an announcement emits it; a fix's release check never does, whatever its outcome. The payload carries a reference, never the topology: `{release_id, promoted_at, promotion_seq, topology_uri, topology_sha256, changed_node_ids, candidate_schema, code_bundle_uri, contract_bundle_uri, contract_bundle_sha256, repo, commit_sha, bootstrap, rebaseline}`. `promotion_seq` is the seq taken from `promotion_sequence` in the same transaction; `topology_uri`/`topology_sha256` name the promoted release's artifact, which consumers fetch and verify against the checksum. `changed_node_ids` is the sorted, always-present list of non-test nodes of the candidate topology whose `content_hash` differs from, or is absent in, the production topology the promotion replaces (every non-test node when the live release was empty); it is empty on a re-announcement and informational on a bootstrap. `repo`, `commit_sha` and `promoted_at` are the source-change provenance of the release; catalog's versions group records them on each `:NodeVersion` it writes. `code_bundle_uri` is the release's code-bundle S3 URI carried through unchanged from the parse result, and `contract_bundle_uri`/`contract_bundle_sha256` the check's contract bundle reference (catalog's contracts group reads the bundle through it, verified against the checksum); `bootstrap` reflects whether this release skipped validation. Re-announcements and `announce-topology` rows carry empty `changed_node_ids`, `candidate_schema`, `code_bundle_uri`, `contract_bundle_uri`, `contract_bundle_sha256`, `repo` and `commit_sha`. The row is written to `release_controller_outbox` as the bare payload; the outbox publisher renders the event envelope at publish time (`ReleasePromotedFields`), with `event_id` a UUIDv5 of the tenant and `promotion_seq`, so re-publishing the same row repeats the id and every announcement has its own. |
| `release.rejected:v1` | `remediation` (group `remediation-release-rejected`) | A candidate fails at any leg of its release check. **Candidate-only**: the failure of a fix's release check never rides this stream, whatever caused it (see `release_check.finished:v1` below). The payload always carries `release_id` and `reason`; every shape but `validation` also carries `error_detail`. All shapes but `unbuildable_cross_project_upstream`, `job_size_over_maximum` and the table check's additionally carry `repo`, `commit_sha`, `code_bundle_uri`, `failing_nodes`, and `per_node[{node_id, status, dbt_log_uri, run_results_uri}]`; `unbuildable_cross_project_upstream`'s payload is the narrower `{release_id, reason, error_detail}` alone, `job_size_over_maximum`'s is `{release_id, reason, error_detail, failing_nodes, repo, commit_sha, code_bundle_uri}`, naming every node over the maximum, and the table check's (`production_tables_not_checked`, or `recipe_refused` or `job_out_of_memory` when the worker refused a table check Job's recipe or one was killed at its memory limit) is `{release_id, stage, reason, error_detail, repo, commit_sha, code_bundle_uri}`, naming no node, since no node of the release failed. `stage` travels on every one of those but `job_size_over_maximum` and `duplicate_table`, the last otherwise full-shaped: `stage` is `parse`, `compile`, `table_check`, `seed_build`, or `validation`; `reason` is a value of the `reject_reason` vocabulary (declared in `pkg/streams/contract.yaml`, generated into `pkg/domain/model`; every rejection site names a constant from it rather than a literal, pinned by an AST test in `service/handlers`): `invalid_sql`/`unqualified_reference`/`invalid_artifact`/`internal_error` (parse, `stage="parse"`), `compile_failed`/`parse_rehearsal_failed`/`artifact_upload_failed` (compile, `stage="compile"`), `production_tables_not_checked` (`stage="table_check"`), `seed_build_failed` (`stage="seed_build"`), or `validation_failed`/`upstream_build_from_prod_failed` (`stage="validation"`); `duplicate_table`, `job_size_over_maximum` and `unbuildable_cross_project_upstream` carry no `stage` at all. For the parse leg, each `per_node[]` entry carries `kind`, `detail`, `file_path`, `project`, and `node_type` in place of `dbt_log_uri`/`run_results_uri` — the parser's own detail is inline, since no Job ran and so no log exists; `invalid_artifact` and `internal_error` always publish an empty `failing_nodes`/`per_node[]`. For the compile leg, the single `per_node` entry's `node_id` is the project name (a synthetic compile unit, not a dbt node); for validation, entries additionally carry `candidate_artifact_uri`, `node_type`, `file_path`, `project`, `validation_op` (the op the validation request named for the node: `build_from_sql`, `build_from_columns`, `check_binds` or `build_from_prod`; omitted for a node the candidate topology does not hold), and — on every non-ok entry — `changed_ancestors`, the node's transitive upstream ancestors this release changed, each as `{node_id, file_path, project, depth}` with the location this candidate declares and the ancestor's minimum upstream hop distance (see `handleValidationFailed` below). `code_bundle_uri`, on every reason that carries the key, is the release's code-bundle S3 URI, carried from the release aggregate exactly as on `release.promoted:v1`: present but empty for a compile- or parse-stage rejection — the compile leg precedes the parse that produces the bundle, and the parse leg's own rejection never reaches a successful parse for this check — and non-empty for `duplicate_table`, `table_check`, `seed_build`, and `validation`, all of which follow a completed parse. The remediation classifier discriminates by `stage` (falling back to `reason` for the stage-less `duplicate_table`), fetches the dbt log from S3 for a compile/seed_build/validation failing entry (a parse or duplicate_table entry carries its own detail inline, needing no log fetch), and emits ONE `heal.triggered:v1` trigger carrying every failing node of the rejection it newly recorded, a node no fix can reach marked `unfixable`; a table check's rejection is not healable, so the classifier drops it before it reads a node. Each of the seven bodies is rendered by `ports.ReleaseRejectedEncoder`, implemented by `adapters/serialization.ReleaseRejectedJSON`: a rejecting leg names its shape and passes tag-free values (`ports.ReleaseRejection`, whose `PerNode` is the union of the per-node evidence the legs produce), and the adapter owns the wire keys, so the key set of each shape is fixed in one place and pinned there by golden bodies. |
| `release_check.finished:v1` | execution-controller (group `execution-controller-release-check-finished`) | A check of either kind reaches a terminal status — every one of them, not only the healable ones: `promoted`/`rejected`/`superseded` for a candidate, `passed`/`failed` for a fix's. Payload: `{check_id, check_kind, outcome, project, candidate_schema, verifies_release_id, round, try, finished_at}`. Every field is always present regardless of kind — a candidate carries an empty `verifies_release_id` and a zero `round` and `try` rather than omitting the keys, so one consumer decodes the same shape whichever kind ended. `outcome` is the check's terminal `status` value. `candidate_schema` is always named (`CandidateSchemaFor(check_id)`); execution-controller drops that schema on receipt whatever the outcome, and dropping a schema that no longer exists is a no-op. Every terminal path in Processing Logic writes this row in the same transaction as the status change, so the announcement and the terminal status can never disagree. |
| `round.requested:v1` | `remediation` (group `remediation-round-requested`) | An operator retries a rejected release via `POST /releases/{id}/retry-remediation`. The entry carries `events.Envelope` (`event_id` the outbox row's id, `tenant_id` `default`, the tenant the row is stored under, `occurred_at`, `producer` `release-controller`, `schema_version` `1`) and a payload (`events.RoundRequested`) of `release_id`, `round` (the incremented round) and `rejection`, the release's own stored `release.rejected:v1` payload (see above), unchanged. The outbox row's id is deterministic on `(release_id, round)` (a UUIDv5 of `remediation-retry:<release_id>:<round>`), so redelivery is a no-op down the outbox. The remediation classifier classifies the `rejection` exactly as it does `release.rejected:v1`, under the envelope's tenant — see `docs/arch/components/remediation.md`. |

All events are written to the outbox inside the same transaction as the state change and published with an injected `outbox_entry_id` for consumer-side dedup.
`pkg/outbox.Processor` drains `release_controller_outbox` when a writing transaction commits and every 5 seconds.
An `AFTER INSERT` trigger on the table sends a `pg_notify` on the channel `release_controller_outbox` at commit, which wakes the relay through its dedicated `LISTEN` connection; the 5 second poll publishes rows whose retry came due and recovers a notification lost while the listener reconnected.
Each drain claims up to 64 due rows per batch in `(created_at, id)` order, publishes the rows of one aggregate in creation order one row at a time (a row that fails holds back the younger rows of its aggregate in the batch), and gives each row 13 publish attempts before it is dead-lettered to `outbox.dead_letter:v1`.
The claim, the withholding rules and the wake-up are described in `docs/arch/05-error-classification.md`, "Outbox processor resilience".

### gRPC calls to `agent-remediation`

`RetryRemediation` calls agent-remediation's `RemediationFixes.ListFixes({release_id})` (through `adapters/grpc.FixesClient`, implementing the domain-owned `ports.FixReader`) before starting a new round, to check the release is not already a live remediation.
Each returned fix carries `round` (0 on a row that names no round, read the same as round 1), `try` (its number in the round, 0 for the round's hand-over row), its owning-project groups (`pr_projects`), and one `pull_requests` entry per owning project — a batched try opens one pull request per project it edits, so its PR state is a set, not a single value.
The client keeps that set on `ports.FixSummary.PullRequests` (`PRProjects` for the group list); the singular `pr_state`/`pr_url` mirror the first project's row and are used only as a fallback (`EffectivePRs` synthesizes a single entry from them for a fix that carries no `pull_requests`).
The read splits into two checks: first, among fixes belonging to the release's *current* round, each node's *latest* try (`laterTry`: by `try` number, the round's hand-over row, try 0, after every try of its round — an earlier try superseded by a later one on the same node does not count) must not be `generating`/`awaiting_approval`/`verifying` (a try that waits for a person's check approval may still produce a fix), and must not be `proposed` unless it is a **dead end** — every owning project's pull request has been rejected.
A `proposed` try with any owning project still lacking a pull request, or holding one in any non-rejected state, still has a fix that could land and blocks the retry.
Second, across *every* round, no try may have *any* per-project pull request that is `opening`/`open`/`merged` — one project's still-open PR blocks a new round even when a sibling project's PR was rejected.
When several tries qualify the refusal names the lowest node id (deterministic), and its `pr_url` points at that try's first non-rejected pull request so a human lands on a PR that can still move.
A round with no fix rows at all — the round's trigger has not reached agent-remediation yet, or the classifier dropped it — refuses with `ErrRetryInProgress` (HTTP `409 retry_in_progress`) rather than proceeding, since there is nothing yet for a retry to supersede; this is what stops a second `POST` in the seconds after the first from spending a second round before the first round's fix row exists.
Either open-try check refuses with `ErrFixOpen` (HTTP `409 fix_open`).
The client dials `AGENT_REMEDIATION_GRPC_ADDR` (Helm `global.agentRemediationGrpcAddr`, mirrored onto the shared ConfigMap and `docker-compose.yml`; default `agent-remediation:50054`) once at process startup with an insecure (in-cluster) credential, the same pattern every other internal gRPC client in this repository uses; an invalid address fails boot, while an unreachable component surfaces as HTTP `502 fix_reader_unavailable` on the first retry that calls it, rather than at startup — so the caller can distinguish "no, something is in flight" from "release-controller could not find out."
On a cluster whose CNI enforces NetworkPolicy the chart's default-deny would block this edge, so the `allow-agent-remediation-grpc` policy admits `release-controller → agent-remediation:50054` explicitly.

## Processing Logic

Release checks share one FIFO queue: one check, a candidate release's or a fix's, whichever is oldest, is active (`compiling`, `parsing`, `checking_tables`, `seed_building`, or `validating`) at a time; on each terminal outcome the queue advances the next queued check regardless of kind.
The six non-terminal statuses are shared: `received` → `compiling` → `parsing` → `checking_tables` → `seed_building` → `validating`.

### Two kinds of release check

A check's kind is fixed at receipt by which endpoint it is posted to — `POST /releases` always creates a `candidate`, `POST /release-checks` always creates a `fix`, and nothing later changes it.
Every leg of the release check (compile, parse, table check, seed build, validate) runs identically for both kinds; the handlers read `Check.Kind()` only at the points below where the two truly diverge.

**Terminal rules.**
`Fail` is one method serving both kinds: called from every failure path in this section (compile, duplicate-table, unbuildable-cross-project-upstream, table check, seed-build, validation), it routes to the kind-appropriate terminal status internally, so no failure handler branches on kind itself.

| Kind | Passing transition | Passing status | Failing status (via `Fail`) |
|---|---|---|---|
| candidate | `Promote` (from `validating`) | `promoted` | `rejected` |
| fix | `Pass` (from `validating`) | `passed` | `failed` |

A `bootstrap` candidate reaches `promoted` straight from `validating` without a real validation leg (see Activation guard below); a fix's release check is never bootstrap.
`superseded` is a candidate-only terminal status the schema reserves alongside `promoted`/`rejected`; no path currently assigns it.

**What gets promoted.**
Only a candidate calls `promoteToProduction`: it takes the next promotion seq, writes the live release, upserts the changed project's production pointer, and emits `release.promoted:v1`.
A fix's release check calls neither: it never reads or writes the live release or a production pointer and never emits a release event, so proving a fix never touches what is live.
`concludeValidated` is the one function every "the candidate topology passed" path calls; it branches on kind exactly once (`finishFix` vs. `promoteToProduction`), so no path can promote a fix's release check by taking a different route to production.

**What gets assembled.**
Every manifest-set assembly goes through `assembleFor` (`service/handlers/assemble_release.go`), which starts from the same single-project assembly for both kinds: the changed project's fresh manifest key plus every OTHER project's live production pointer.
For a fix's release check naming `verifies_release_id`, `assembleFor` additionally reads that rejected candidate and swaps ITS changed project from its production pointer to its own candidate manifest key (`CanonicalManifestKey(bucket, tenant, project, verifies_release_id, kind)`) and image tag — so the fix is judged against the graph the failure actually occurred in, not that project's unrelated production code.
This matters whenever the fix lands in a different project than the one whose release was rejected.
Both assembly sites call it — queue advance (also where the release check of a python fix emits `release.requested:v1`) and the compile result (where a dbt check's manifest keys are emitted) — so the two legs of a fix's release check cannot disagree about which manifest a project contributes.
A verified release that cannot be read, that never parsed far enough to hold a candidate topology, or that holds the kind `python` (a contract.yaml no parser reads, whose canonical key would name an artifact that does not exist), is logged and the assembly falls back to the plain production set: the fix's release check still runs, against production, a weaker check rather than a stuck one.
Only the verified release's OWN delta is restored this way — sibling edits the same remediation try made in other projects are not co-verified, because one check is one project's delta; the follow-up candidate that runs once every fix PR is merged remains the gate that judges the whole change together.

**What counts as changed.**
Every check's validation build set starts from the candidate nodes whose `content_hash` differs from the live release (`changedNodeIDsFor`, `service/handlers/handle_parsed_manifest.go`).
A node of type `unknown-external` (a table that nodes read and no node builds) is never changed: it has no content, so `DerivedChangedNodeIDs` skips it whether it is new or not, and every consumer of that list (the validation build set, the changed ancestors of a failing node, the fix build sets and the `changed_node_ids` of a promotion) leaves it out.
The first release that carries an unknown-external node therefore re-validates none of its readers, and a release whose only difference from the live release is an unknown-external node promotes through the nothing-to-validate short-circuit.
A dormant node (a dbt model or snapshot with an owner and no tag, whose `schedule` is empty) is a node like any other here: a new one, or one whose code changed, is in the changed set.
It is built from its candidate code when it is in the changed set or below a node that is (`release.PlanValidation`, the changed set's `DescendantsClosure`), and built empty from its production table when a node built from its code reads it directly; one no run has built yet has no production table, so the table check finds it missing and the check builds it from its own code (see "Which tables a check builds").
A node's declared task timeout is not part of its `content_hash`, so a release whose only difference from the live release is a timeout has no changed node and promotes through the nothing-to-validate short-circuit without a validation; the promoted artifact carries the new timeout.
The memory and the CPU a node asks for are outside its `content_hash` too, so a release that changes only them is promoted the same way, once they are within the maximum Job size.
A candidate, and a fix's release check naming no `verifies_release_id`, seed the downstream validation closure with all of them.
A fix's release check naming `verifies_release_id` splits those nodes into two roles (`release.FixBuildSets`): the **scope** — the fix's own delta, nodes whose hash also differs from the rejected release's candidate topology (or are absent from it) — and the **context** — nodes the rejected release changed and validated ok, which the fix did not touch and which the rejected release did not record in `failing_nodes`.
Only the scope seeds the downstream closure (`DescendantsClosure`); a context node is rebuilt from the candidate only when a rebuilt node reads it directly (a context node read by a rebuilt context node included), and a context node behind a table built from its production shape is not built, since nothing in the check reads it, so the fix's node sees the shape that release produced rather than production's older one, without dragging the ancestor's OTHER descendants into this check.
That separation keeps a fix spanning two projects shippable: each project's fix has a release check of its own, and a shared changed ancestor is rebuilt for context without pulling the other project's still-broken descendant — named in the rejected release's `failing_nodes` — back in to re-fail this check.
A node the rejected release recorded as not ok (failed or skipped) that the fix did not touch is in neither set and built from production; a node another candidate promoted since the rejection matches the live release and is in neither set.
When the verified release is unreadable or has no candidate topology, `changedNodeIDsFor` falls back to the plain diff against the live release as scope, the same graceful degradation `assembleFor` takes.

**Which tables a check builds.**
`release.PlanValidation(topology, scope, context, missing)` plans the candidate build from the scope, the context and the tables production lacks (`missing`, the table check's answer).
It rebuilds the scope and every node below it, and each context node a rebuilt node reads directly, repeated upward.
It builds from its production shape (`build_from_prod`) each table a rebuilt node reads directly that is not rebuilt itself and that production holds, across project boundaries.
A table a rebuilt node reads directly that `missing` names is rebuilt from its own code instead, and the tables it reads join the plan by the same rule, repeated upward; `ValidationPlan.Missing` names those nodes.
Such a node is an upstream of the check, not a node the release changed: its validation reads the code production would run (a dbt node's compiled SQL, `tenants/<tenant>/projects/<project>/<manifest_release_id>/compiled/<manifest_unique_id>.sql`, from the release that last compiled its project, a Python node's spec under this release's `tenants/<tenant>/candidate-sql/`), its Job runs with its own project's login, and a missing seed is built by the seed-build leg.
A table `missing` names that no rebuilt node reads is not built.
The check builds no other ancestor: a build from a production shape reads only the production table, so nothing in the check reads a table above it.
For dev's chain `seed_fx_rates_eur` [finance] → `fx_transactions_eur` [finance] → `daily_transactions` [core] → `py_daily_kpis` [project-py] → `dbt_daily_kpis` [core], a release changing `py_daily_kpis` rebuilds it and `dbt_daily_kpis`, builds `daily_transactions` from its production shape, and builds nothing of finance's.
Were production to lack `daily_transactions`, the same release would rebuild it from core's code, with core's login, and build `fx_transactions_eur` from its production shape, with finance's.
A node built from its production shape has an empty `upstream_node_ids` and `candidate_tables`, so its Job waits for no other node; a rebuilt node's lists its upstreams in the leg.
The `unbuildable_cross_project_upstream` check covers only the rebuilt nodes, since the upstreams of a node built from its production shape do not matter; a table rebuilt because production lacks it is a rebuilt node, so the check runs again on the plan the table check fixes.

**The table check.**
The parse leg plans as if production held every table (`PlanValidation(…, nil)`).
When that plan builds a table from its production shape, the check fixes no plan yet: `release.TablesToCheck` lists every buildable node above the plan's rebuilt nodes that the plan does not rebuild (an unknown-external node left out), grouped by the project that owns it, and the check moves to `checking_tables` and asks on `table.check.requested:v1` which of those tables production holds, each project's tables with that project's own `warehouse` login, since a login sees only the tables it may use.
It asks about the whole chain above the rebuilt nodes at once, so one table check always settles the plan, at the price of asking about tables the plan then does not build.
A plan that builds nothing from its production shape skips the table check and goes straight to the seed-build or validation leg.
On the answer (see "On `table.check.completed:v1`") the check stores the nodes production lacks in `missing_production_tables` and plans from them, and the plan is fixed: the seed-build and validation-result legs derive the same plan from the topology and that stored set (`validationPlanFor`), so every leg names the same op for a node; for a check that took no table check the stored set is `NULL`, and they derive the parse leg's plan.
An asked table that a project's Job, though it ended ok, answered nothing for rejects the release `production_tables_not_checked` (the detail says `no answer for <tables>`), so the check never plans a table it did not learn about.
A table dropped from production after the table check fails its build from its production shape, which rejects the release `upstream_build_from_prod_failed`.

**The overlay.**
The release check of a fix is submitted for either manifest kind (`dbt` or `python`), and the kind decides what it actually runs.
The release check of a `python` fix reads the packed `odcs-bundle.json` that `agent-remediation` uploaded under the check's own canonical key, and carries no overlay (`source_overlay_uri` is accepted only with `kind: "dbt"`).
The release check of a `dbt` fix runs the real compile leg against the team's image, and the proposed source reaches it through `source_overlay_uri`: the S3 URI of a gzipped tar of project-relative files, accepted only with `kind: "dbt"` on `POST /release-checks` (`ReceiveFixInput.validate` rejects it otherwise), stored on the check row, and threaded verbatim onto `compile.requested:v1` at queue advance, onto `seed.build.requested:v1` when the parsed check has seeds to build, and onto `validation.requested:v1`.
Execution-controller turns it into an `overlay` init container plus a staging prologue on every team-image init container of the compile Job, which copies the team project into a writable `/work` emptyDir, lays the proposed files over the copy, and runs dbt there (see `components/execution-controller.md`), so the manifest the check parses, the compiled SQL its validation reads, and the validation Jobs it runs all describe the proposed fix rather than the committed source.
Nothing in this component reads the tarball; it is a pointer it carries.

**The identity pass.**
An empty validation seed set is a trivial pass for both kinds, but the two kinds land on different terminals.
A candidate with nothing to validate promotes directly: emitting an empty `validation.requested:v1` would be refused by execution-controller as a permanent parse error, leaving no `validation.completed:v1` and blocking the queue indefinitely, so an empty candidate diff trivially passes the gate.
A fix's release check whose non-empty candidate has every node matching production takes the same trivial pass and ends `passed` without ever touching the live release: that candidate IS production's own already-proven code, so the fix it carries is proven by identity with that baseline — the shape of a fix that restores a compile-broken model to its promoted content, already proved by compiling it, with nothing left to measure.

**The empty-topology failure.**
The one case the identity pass does not cover: a fix's release check whose packaged candidate declares no node at all.
It built and checked nothing and can prove nothing, so `failFixNothingToValidate` fails it with `fail_reason: "nothing_to_validate"` (no `stage`, no per-node results) rather than reporting an unmeasured fix as verified.

**Terminal announcement.**
Every terminal transition, of either kind, on every path in this section, writes a `release_check.finished:v1` outbox row (`enqueueCheckFinished`) in the same transaction as the status change, naming the check's candidate schema so execution-controller can drop it whatever the outcome.
A candidate additionally writes `release.rejected:v1` on a healable-shaped rejection (`emitReleaseRejected`; a no-op when called for a fix's release check) and `release.promoted:v1` on promotion.
A fix's release check writes neither of those: its failure is never a release rejection, whatever caused it, so remediation derives no evidence and opens no heal trigger from it; its only announcement is `release_check.finished:v1`.

### On `POST /releases`
Create a `Received` candidate for the single submitted project.
`ReceiveCandidate` reads any existing check with the id through the write-path `ReleaseCheckRepository.Load` (`SELECT … FOR UPDATE`) inside its transaction.
When there is none it inserts the candidate through `ReleaseCheckRepository.Create`, which is insert-only (`INSERT … ON CONFLICT (check_id) DO NOTHING`) and reports whether it wrote: a row lock cannot cover a row that does not exist yet, so two first submissions of one id can both find none, and the insert is what admits exactly one.
A refused insert means a concurrent submission committed the id first (the insert waits for it), so the check is loaded again and judged as an existing one.
`Save` keeps its upsert for every other write.
For an existing check: a fix's release check is a `409` conflict (`ErrCheckKindConflict`); a candidate is asked `releasecheck.Check.MatchesSubmission`, which compares its changed project, the image tag it holds for that project (activation's `SetAssembledImageTags` keeps that entry while adding every other project's), manifest kind, bootstrap flag, `repo` and `commit_sha` with the submission — a match is a no-op, a mismatch a `409` conflict (`ErrReleaseIDConflict`).
The candidate records its `changed_project`, that project's `image_tag`, its `manifest_kind` (`dbt`, `python` or `ontology`, default `dbt`), and the immutable provenance (`repo`, `commit_sha`) supplied by the caller.
`source_overlay_uri` and `verifies_release_id` on the body are rejected (400) before any of this: those fields belong to `POST /release-checks`.
The queue advance then promotes the next `Received` check — of either kind — to active, and a candidate's `manifest_kind` decides how it proceeds:
- `dbt`: transition to `Compiling`, emit `compile.requested:v1` — CI's manifest still needs a fresh dbt compile before it can be parsed.
- `python`: no compile leg exists — CI already uploaded the `odcs-bundle.json` artifact before this POST — so the release transitions straight to `Parsing` and emits `release.requested:v1` directly, with the manifest set assembled at this same activation (see Manifest-set assembly below).
- `ontology`: no compile leg either — the ontology repository's CI uploaded `ontology.yaml` before this POST — so the release transitions straight to `Parsing` and emits `release.requested:v1` directly, with the set assembled at this activation, which carries the ontology project's new key and every other project's production pointer (see "The ontology kind").

### On `POST /release-checks`
Create a `Received` fix's release check for the single named project (idempotent: an existing `check_id` naming a fix's release check is a no-op whatever its facts; one already naming a candidate is a `409` conflict).
`ReceiveFix` follows the same write path as `ReceiveCandidate`: it reads any existing check with the id through `ReleaseCheckRepository.Load` (`SELECT … FOR UPDATE`), inserts through the insert-only `ReleaseCheckRepository.Create` when there is none, and on a refused insert (a concurrent submission of the id committed first) loads the check again and judges it as an existing one, so two concurrent submissions of one `check_id` cannot overwrite each other's row.
The check records its `changed_project`, `image_tag`, `manifest_kind`, `verifies_release_id`, `round`, `try`, and — for a `dbt` project only — `source_overlay_uri`.
It then takes the same queue advance as a candidate, decided by the same `manifest_kind` switch (compile leg for `dbt`, straight to `Parsing` for `python`); see Two kinds of release check above for where the two kinds' handling of the shared legs actually differs.

### Manifest-set assembly (at activation, not receipt)
Assembly happens at activation — when the queue advance promotes a release out of `Received` — not at receipt.
Under the FIFO queue an earlier release may promote and change another project's pointer before this one activates, so the set must be read from live state at the moment of activation.
The queue advance runs this full assembly (every other project's production pointer, combined with the changed project's new canonical key and submitted image tag) for every release regardless of kind, and always persists the resulting per-project image tags onto the release (`SetAssembledImageTags`) — a `dbt` release needs the changed project's own tag for its `compile.requested:v1` payload, but the full map is stored either way.
What differs by kind is the `manifest_keys` result of that computation: a `python` or `ontology` release, which has no compile leg, emits it immediately in `release.requested:v1`; a `dbt` release's activation-time `manifest_keys` are not emitted at all — a fresh read of the production pointers (same assembly logic) is performed a second time when the release advances from `Compiling` to `Parsing` on `compile.completed:v1` (see below), because an earlier-queued release may have promoted and changed another project's pointer while this one was compiling, and it is *that* second computation's `manifest_keys` that go out on `release.requested:v1`.
Either way, the canonical key is `CanonicalManifestKey`: `tenants/<tenant>/projects/<project>/<release_id>/manifest.json` for a `dbt` project, `<project>/<release_id>/odcs-bundle.json` for `python`, `<project>/<release_id>/ontology.yaml` for `ontology`; the changed project's prior production pointer, if any, is replaced rather than duplicated.
The resulting `manifest_keys` list — one `{project, s3_uri, kind}` entry per project, `kind` explicit on every entry — is emitted in the `release.requested:v1` payload `{release_id, manifest_keys}`.

### Activation guard
Before a release activates, the queue advance verifies that every project of the live release's topology artifact is covered by a production pointer (or is this release's changed project).
An `unknown-external` node of that topology belongs to no project, so the check skips it.
If a live project has no pointer, the release stays `Received`, nothing is emitted, and a warning naming the uncovered projects is logged; a later queue advance retries automatically.
This protects an install whose live release lists projects that have no production pointer yet: without coverage, assembly would omit the unpointered projects and promotion would retire them.
The production pointers are populated from the live release's topology by the `seed-production-pointers` command (shipped in the component image), which records each project's existing manifest key verbatim and is idempotent.
`manifest_kind` is derived per project from its own topology nodes, not hardcoded: any node whose `node_type` is python-family (`python-node`, `python-csv` or `python-api`) makes the project a python project, otherwise `dbt`; a python project is `python`, and its existing manifest key must name an `odcs-bundle.json`, or the seed fails before writing anything.
A node with no project, which only an `unknown-external` node is, is skipped.
A project whose nodes mix python and non-python types fails the whole seed before writing anything — a project is always a single kind.

The queue advance also compares the next check's kind with the production pointer of its changed project, read with the pointers under the queue lock.
A check on the other side of the line between the kind `ontology` and the node kinds than that row (a queued ontology release of a project that a dbt release promoted first, or a queued dbt release of the ontology project) is not activated: a candidate ends `rejected` with the reason `invalid_artifact` and the kind-change text as its detail and emits `release.rejected:v1` with the parse body, a fix's release check ends `failed` with the same reason and detail and no release event, and both emit `release_check.finished:v1` (`rejectInvalidArtifactCheck`, `service/handlers/invalid_artifact_check.go`).
The refusal logs a warning, requests no parse, writes neither the live release nor the production pointers, and the queue advance goes on to the next check.
It runs before the coverage check above.

A check of the kind `ontology` that the queue advance meets while `ONTOLOGY_ENABLED` is off is not activated either: it was accepted while the switch was on and is still queued.
It is rejected the same way, with the intake refusal (`ErrOntologyDisabled`) as its detail (`isOntologyCheckWhileSwitchOff` and `rejectOntologyCheckWhileSwitchOff`, `service/handlers/ontology_switch_off_check.go`), before anything is assembled, and the queue advance goes on to the next check.
The parse result of such a check (`HandleParsedManifest`) is rejected the same way before it is read, because topology-controller ignores the ontology file while the switch is off, so its `ok` vouches for nothing and a promotion would store a file nobody checked as production's ontology.
A check of any other kind is not affected by the switch.

While maintenance mode is on, the queue advance activates only the release checks of fixes; candidate releases stay `received` in creation order (see "Maintenance mode" under Inbound Interfaces).

### On `compile.completed:v1`
This section applies to `dbt` releases only: a Python release never emits `compile.requested:v1` (see the `POST /releases` and Manifest-set assembly sections above), so it never produces this event either.
```
status=failed:
  decode per_node (one entry per compile unit; node_id = project name; failure_reason, when the
    failed container named one, typed as model.FailureReason)
  RecordStageResults("compile", per_node results)
  reason = "recipe_refused" (not healable) when the event says recipe_refused (the worker refused the
           compile's recipe before its Job ran), with the event's error_detail as the detail; else
  reason = "job_out_of_memory" (not healable) when the event says job_out_of_memory (a container of the
           compile Job was killed at its memory limit, whichever step it was), with the event's
           error_detail, the worker's sentence, as the detail; else
  reason = compileRejection(per_node):
     any entry's failed_container is a parse-export container (compileleg.IsParseContainer:
       parse-<ctx>, parse-<ctx>-rehearsal, parse-<ctx>-check) → "parse_rehearsal_failed"
     any entry's failed_container is a step that moves the pod's files (compileleg.IsFileStep:
       the worker's "stage-in" and "stage-out", "mask-setup" (the copy of mask
       and continuo-dbt into the pod), and "upload" of a compile Job an earlier
       version created before the upgrade) → "artifact_upload_failed"
     any entry whose failed_container is "compile" has the failure_reason "compiled_code_unwritten"
       (continuo-dbt could not write the compiled code archive) → "artifact_upload_failed"
     otherwise (failed_container empty, "compile" with no reason, "compile-extras", "overlay"
       or "extras-script") → "compile_failed"
  detail = the fixed sentence of compileRejection (parse-* / file steps / compiled_code_unwritten),
           else the event's error_detail,
           else SummarizeCompileFailure(failing nodes) = "dbt compile failed for: <project> and <project>"
  Reject(reason, detail, failing_nodes=[node_id of failed entries])
  emit release.rejected:v1 {release_id, stage="compile", reason, error_detail=detail, failing_nodes,
       per_node[{node_id, status, dbt_log_uri, run_results_uri}], repo, commit_sha,
       code_bundle_uri=""} (empty: no parse has happened yet)
       (stage stays "compile" for all three reasons; the failed_container
        attribution and its failure_reason are what discriminate parse_rehearsal_failed and
        artifact_upload_failed — continuo-internal, never a model defect — from
        compile_failed. remediation excludes both from heal evidence: a
        rehearsal-gate miss is a project *property*, not something a model
        edit can fix, and an artifact-upload failure is continuo-internal.)
  advance queue
status=ok:
  RecordStageResults("compile", per_node results)
  TransitionFromCompiling (Compiling → Parsing)
  re-assemble manifest set from the production pointers (same logic as activation)
  emit release.requested:v1 {release_id, manifest_keys, image_tags, image_digests}
  advance queue
```

### On `release.parsed:v1`
```
both outcomes: record continuo_contracts on the run (the library version that read the release's contracts)
  and its parse timings (parse_ms, contracts_ms and, on ok, contracts_by_family; release.NewParseTimings),
  in the same transaction
status=failed → reason ← parseReasons[failure_kind] (invalid_contract → invalid_contract, not healable); RecordStageResults("parse", one failed row per failed_nodes entry with file_path/node_type);
                Fail(reason, detail, failing_nodes); emit release.rejected:v1 {stage="parse", per_node[]}; advance queue
status=ok:
  Topologies.Load({topology_uri, topology_sha256, node_count}) — fetch, verify the checksum, decode (image tags are already on the nodes)
    artifact missing or failing the checksum/decode/size check → Reject(reason=internal_error), emit release.rejected:v1, advance queue, return
    S3 connection error / 5xx → the error propagates; the consumer pauses and redelivers the result
  store only the reference on the run (candidate_topology_uri, candidate_topology_sha256, candidate_node_count), code_bundle_uri
    and the contract bundle reference (candidate_contract_bundle_uri, candidate_contract_bundle_sha256)
  DuplicateClaims(topology) non-empty →
  Reject(reason=duplicate_table), emit release.rejected:v1, advance queue, return
      (DuplicateClaims runs two independent checks and merges their results:
       - relation collisions: nodes grouped by resolved_relation_id — the physical relation
         each node's build actually writes — falling back to unique_id for a node whose
         resolved_relation_id is empty. Two nodes with different unique_ids that alias to the
         same relation collide here. A dbt-test node writes no relation and is excluded from
         this grouping entirely, and so is an unknown-external node: nothing builds its table, so it
         writes no relation another node could also write.
       - identity collisions (an unknown-external node is skipped here as well: it holds no identity that
         a built node's declaration could erase): nodes grouped by unique_id, reported only when the group is NOT
         relation-homogeneous (a relation-homogeneous group is already reported above, for the
         same members). Two nodes that share a unique_id but resolve to different relations
         collide here — unique_id is the identity key for every downstream lookup keyed on it
         (the code bundle, the candidate object key, this component's own topology walks, the
         catalog's :Node MERGE), so sharing it silently erases one of the two nodes
         regardless of whether their resolved relations also collide. A group containing a
         dbt-test claimant is always reported here — a test is never relation-homogeneous with
         anything, having no relation of its own, so the relation-homogeneity skip never
         suppresses a shared test id.
       error_detail names every claim, worded per kind ("<relation> is produced by ..." for a
       relation collision, "unique_id <id> is declared by ..." for an identity one) so an
       operator can tell which remedy applies — an alias rename clears a relation collision but
       can never clear an identity one, since it changes resolved_relation_id, not unique_id.
       failing_nodes lists every claimant's own unique_id across every claim, deduplicated.
       per_node carries a rename fix's target/competitor pair ONLY for a two-claimant
       RELATION collision — a rename can only ever fix one competitor (so a three-or-more-way
       relation collision gets none either), and no rename a fix can express changes a
       unique_id (so an identity collision NEVER gets one, regardless of claimant count). Such
       a claim is still rejected and fully named in error_detail/failing_nodes, but contributes
       no per_node entry, and remediation opens no trigger for it; if every claim in the
       release is either an identity collision or a three-or-more-way relation collision,
       per_node is empty. relation_id on a per_node entry carries the contested relation
       itself, separate from node_id (the target claimant's own unique_id) — the two differ
       whenever the target already carries an alias.)
  NodesOverMaxJobSize(topology, the check's project, the default tenant's maximum Job size) non-empty →
      Reject(reason=job_size_over_maximum, not healable; no stage, no per_node; failing_nodes = those nodes),
      emit release.rejected:v1, advance queue, return
      (only when a worker has told a maximum; see "The maximum Job size" below)
  if release.bootstrap: promote directly, skipping validation
      (store the seed reload notices against the live release's topology, none for a
       rebaseline; record candidate topology, update the live release, upsert the changed
       project's production pointer, transition to Promoted,
       emit release.promoted:v1); advance queue, return
  load the live release's topology artifact
  notices, dependents checks = seed reload notices of the candidate against the live release
      (none for a fix's release check); store the notices on the check
  derive scope, context = candidate nodes whose content_hash differs from the live release, or are new
             # (an unknown-external node is never one of them)
             # scope = all of them for a candidate; for a fix's release check naming
             # verifies_release_id, split them (FixBuildSets): scope is the
             # fix's own delta (also differs from the rejected candidate), context is
             # the nodes the rejected release changed and validated ok (untouched by the
             # fix, not in its failing_nodes). A sibling's not-yet-fixed failure (in
             # failing_nodes, untouched) and a node promoted since the rejection (matches
             # the live release) are in neither. Falls back to a live-release-only scope when
             # the verified release is unreadable or has no candidate topology.
  plan = PlanValidation(candidate, scope, context, missing=nil)
          # planned as if production held every table: the table check below fixes it
          # rebuilt = DescendantsClosure(candidate, scope), then every context node a
          #   rebuilt node reads directly, repeated upward (a context node read by a
          #   rebuilt context node is rebuilt too); only scope seeds the downstream
          #   closure, so a shared changed ancestor is rebuilt without dragging its
          #   other descendants — a sibling's still-broken node — into this check
          # fromProd = each direct upstream of a rebuilt node that is not rebuilt itself
          #   (build_from_prod), across project boundaries
          # not built: every other ancestor — a table above a fromProd table is read by
          #   nothing in the check, since its build reads only production; so is a
          #   context node behind a fromProd table
          # an unknown-external node is never built: nodes read it where it is
  inSet = rebuilt ∪ fromProd, sorted by id
  for each rebuilt node: if any of its direct upstreams is absent from the candidate topology:
      Reject(reason=unbuildable_cross_project_upstream), emit release.rejected:v1, advance queue, return
      # a fromProd node's upstreams do not matter: its build reads only its production table
  if inSet is empty:
      if check.kind == fix and the candidate topology is empty:
          Fail(reason=nothing_to_validate, no stage, no per_node) → Failed,
            emit release_check.finished:v1 only
      else if check.kind == fix:
          trivial pass (the candidate is production's own already-proven code):
            transition to Validating then Passed; the live release untouched, no release event
      else:
          promote directly (nothing to validate trivially passes the gate):
            take the next promotion_seq, update the live release, transition to Promoted, emit release.promoted:v1
  else if TablesToCheck(candidate, plan) is not empty:
      # the plan builds a table from its production shape: every buildable node above the
      #   rebuilt nodes that the plan does not rebuild (no unknown-external node), grouped by
      #   the project that owns it, sorted by project, each project's nodes sorted by id
      transition to CheckingTables (records the candidate topology reference)
      emit table.check.requested:v1 {release_id, project, fix,
           projects[{project_name, tables[{unique_id, schema_name, table_name}]}]}
      # the plan is fixed on table.check.completed:v1 (below); parsing's duration is observed now
  else:
      requestCandidateBuild(plan, ended=parsing)
  advance queue

requestCandidateBuild(plan, ended)   # from the parse leg, or from the table check's answer
  for each inSet node: upstream_node_ids = inSet ∩ direct upstreams of node (intra- and cross-project)
                       for a rebuilt node; empty for a fromProd node, which waits for nothing
  if the plan rebuilds a seed (a new or changed seed, a fix's context rebuild, or a seed production lacks):
      emit seed.build.requested:v1 (each seed with its dependents check from dependents checks, when it has one),
      transition to SeedBuilding
      # the seed-build leg creates each seed's table with no rows; validation.requested:v1,
      #   sent on seed.build.completed:v1, checks each of them (check_seed)
  else:
      transition to Validating, emit validation.requested:v1
        (mode=validation, candidate_schema=_candidate_<release_id>,
         nodes carry upstream_node_ids = plan.WaitsFor: a rebuilt node's in-set upstreams, intra- and
           cross-project; none for a node built from its production shape,
         candidate_artifact_uri = the S3 URI of the object the node's validation Job stages
           (a dbt node's compiled SQL, tenants/<tenant>/projects/<project>/<manifest_release_id>/compiled/<manifest_unique_id>.sql,
           a python node's validation spec, from release id + unique_id + node_type; a dbt seed's
           seed check file, tenants/<tenant>/seed-checks/<release_id>/<project>/<manifest_unique_id>.json, when this
           check's compile wrote its manifest, else none),
         candidate_tables = topo.ByID().CandidateTables(node): the [schema, relation] of each upstream
           table built in the candidate schema,
         relation_name = the node's relation_name from the topology, only when set (an alias or
           a versioned model's "<name>_v<version>"; the validation Job names its table by it),
         and validation_op = release.ValidationOpFor(node, plan.Rebuilt))
  observe the duration of the leg that ended (ended: parsing, or checking_tables)
```
`DuplicateClaims` walks the candidate topology for any `unique_id` claimed by more than one node — a relation two nodes both write, the second silently overwriting the first the moment either lands in the live release — and runs above every branch of this handler that can promote: the bootstrap short-circuit immediately below, the nothing-to-validate short-circuit further down, and the post-validation promotion (`handle_validation_result.go`); the seed-build leg never promotes, since the validation leg checks every seed it built.
One check here covers all three paths.
The check is project-agnostic: two nodes in the same project collide exactly as two nodes in different projects do, so `per_node[]` on the rejection carries a `project`/`file_path` (the rename target), the target's `node_type`, and an `other_project`/`other_file_path` (the competing claimant) — the project name alone does not disambiguate a same-project collision, and `node_type` lets remediation tell a python target (whose relation is declared in the project's ODCS contract file, not in `file_path`) apart from a dbt one without its own topology lookup.
A `dbt-test` node writes no relation, so it is exempt from the relation-collision check entirely; it is not, however, exempt from the identity check — two tests sharing a `unique_id` (dbt's own manifest id) still collide there, since `unique_id` is the key every downstream lookup shares regardless of node kind.
Two projects that declare one unique id, Python projects among them, reach this check as one collision that names both: topology-controller publishes such a release `ok` and leaves every contract of that id out of the contract bundle, which keys a contract by unique id, so release-controller is the one that rejects it.

**The maximum Job size.**
A team may ask for more memory or CPU for a node, up to the maximum an admin sets for its project ("The maximum Job size" in `components/worker.md`).
Right after the `DuplicateClaims` check, above every branch that can promote, the handler reads the default tenant's maximum from `worker_max_job_sizes` and compares every node of the check's own project with it (`release.NodesOverMaxJobSize`, through `model.MaxJobSizes.Exceeded`, which the worker's own rule uses too), so a release is rejected even when what its nodes ask for is its only change.
It never judges a node of another project: that node is in production already, and its own project's next release is the one that answers for it.
A fix's release check is judged the same way and fails with the same reason.
`error_detail` names every such node, what it asks for, the maximum and the setting: `ml.churn_score asks for 32Gi of memory, the maximum for project ml is 8Gi. An admin can raise it (worker.maxJobSize)`.
The reason is not healable, since no change of code raises the maximum: the team asks for less, or an admin raises it and the team releases the same code again.
A tenant whose worker has told no maximum, as before its first connection, has none here, so nothing is judged, and the worker's own rule still refuses the Job.

`release.ValidationOpFor` (`domain/release/validation_op.go`) picks execution-controller's per-node build strategy, a value of the contract's `validation_op` vocabulary (`model.ValidationOp`), from the node's kind and whether it is rebuilt from the candidate (`ValidationPlan.Rebuilt`, built by `release.PlanValidation`): a rebuilt dbt node gets `build_from_sql` (its table is created with no rows from its compiled SQL, whose `candidate_tables` the validation pod points at the candidate schema, by the project's own dbt when `release.Node.DbtBuildsOneTable` says so, and otherwise by the validation runtime); a rebuilt python node gets `build_from_columns` (a JSON spec of declared reads + output columns, since there is no SQL to build from); a rebuilt `dbt-test` node gets `check_binds` — its compiled assertion SQL, pointed at the candidate schema the same way, is EXPLAINed there and nothing is created; a rebuilt `dbt-seed` gets `check_seed` — the seed-build leg already created its candidate table with no rows, so its validation Job confirms the table holds no row and checks each value of the seed's CSV against its column's type, reading the seed check file its `candidate_artifact_uri` names (one that holds only the seed's header for a seed too large to copy, whose values go unchecked), and the nodes below the seed wait for that check (`ValidationPlan.WaitsFor`).
A test is a leaf, so it is never in the set as an unchanged upstream (`build_from_prod`); every other in-set node — an unchanged upstream, of either remaining kind, a dormant node included — gets `build_from_prod` regardless, since it carries no candidate artifact to build from.
A build from production fails when its production table cannot be read, such as a table dropped after the table check answered, or one its login may not read; such a failure is the production table's, not the release's code's, and the validation result decides the reject reason from it (see `handleValidationFailed` below).
A table production lacks that the check rebuilds from its own code (`ValidationPlan.Missing`) gets the op of its kind, like any rebuilt node, and its failure is not the release's code's either: it counts with the failed builds from production.
A fix's context rebuild lands in the set as an ancestor of the scope and so is rebuilt; the shared ancestor's OTHER descendants never enter the in-set at all.

An empty in-set is a trivial pass for a candidate and, with one exception, for a fix's release check too.
A candidate with nothing to validate promotes directly because emitting an empty `validation.requested:v1` would be refused by execution-controller as a permanent parse error, leaving no `validation.completed:v1` and blocking the queue indefinitely.
A fix's release check whose non-empty candidate has every node matching production takes the same trivial pass and ends `passed` without touching the live release: that candidate is production's own already-proven code, so the fix it carries is proven by identity with that baseline.
This is the shape of a fix that restores a compile-broken model to its promoted content — the release check has already proved the fix by compiling it, and there is nothing left to measure.
The exception is a fix's release check whose packaged candidate declares no node at all: it built and checked nothing and can prove nothing, so it fails with `reason=nothing_to_validate` rather than being reported as verified.
That failure carries no `stage` and no `per_node` entries, is never a release rejection, and travels only on `release_check.finished:v1`, so remediation derives no failure evidence from it; agent-remediation's reconciler reads the failed status through `GET /release-checks/{id}` and records the try as failed.

A `bootstrap:true` release skips validation entirely: it records the candidate topology, seeds the live release, and promotes directly.
This is the initial cutover (or a trusted re-baseline) against an empty or mismatched live release.
A bootstrap submitted with `rebaseline:true` also sets `rebaseline` on its `release.promoted:v1`: it records the fingerprints of the code production already runs, and run-controller adopts every live seed at the release's `content_hash` and `seed_columns_hash` instead of loading it again.
A non-bootstrap release against an empty live release instead treats every candidate node as changed and validates the whole topology.

### On `worker.max_job_size.told:v1`
`HandleMaxJobSizeTold` (`service/handlers/max_job_size.go`) keeps the maximum the event carries as its tenant's, in one upsert that changes nothing when the row's `told_at` is later (`MaxJobSizeRepository.Save`).
So events of one tenant may arrive in any order, twice, or through a redrive, and the maximum told last is the one kept.
It applies to the release checks parsed from then on: a check already past its parse is not judged again, and a rejected release stays rejected.

### On `table.check.completed:v1`
`HandleTableCheckResult` (`service/handlers/handle_table_check_result.go`) reads the check with `Get`, as the parse and seed-build legs do: the table check leg has a single writer of the row.
```
check unknown → log and drop
check.status != checking_tables → log and drop (a redelivery: the leg already ended)
RecordStageResults("table_check", one entry per project: node_id = the project, status,
     dbt_log_uri, attempt_id, duration_ms, detail = the entry's error_detail, the Job's message)
status=failed:
  reason = recipe_refused (not healable) when the event says recipe_refused (the worker refused a
           table check Job's recipe), or job_out_of_memory (not healable) when it says job_out_of_memory (a
           table check Job was killed at its memory limit), with the event's error_detail, the worker's
           sentence, as the detail;
  else reason = production_tables_not_checked (not healable), detail = release.SummarizeTableCheckFailure(
           every project whose entry is not ok, with its error_detail), in project order:
           "Could not learn which tables production holds: the table check of other
            (warehouse_unreachable: connection refused) failed."
  Fail(reason, detail, no failing nodes)
  candidate → Rejected, emit release.rejected:v1 {release_id, stage="table_check", reason,
       error_detail=detail, repo, commit_sha, code_bundle_uri} (no failing_nodes, no per_node)
  fix → Failed, no release event
  emit release_check.finished:v1, observe checking_tables failed, advance queue
status=ok:
  load the candidate topology and the live release's; derive scope and context as the parse leg did
  asked = TablesToCheck(candidate, PlanValidation(candidate, scope, context, nil))
  missing = each asked node whose table its project's answer (per_node[].tables, by schema and name)
            says production lacks
  an asked table an ok project's answer does not mention (a Job that printed no answer it could
      read) → Reject(reason=production_tables_not_checked, detail names "no answer for <tables>"),
      emit release.rejected:v1, advance queue, return
  RecordMissingProductionTables(missing)   # sorted, stored in release_checks.missing_production_tables
  plan = PlanValidation(candidate, scope, context, missing)
          # one walk up from the rebuilt nodes: each upstream a rebuilt node reads joins the plan;
          #   a context rebuild or a table production lacks among them is rebuilt, and the walk
          #   goes on upward from it (a context rebuild only a missing table reads is rebuilt too)
  for each rebuilt node (a table production lacks included): if any of its direct upstreams is absent
      from the candidate topology: Reject(reason=unbuildable_cross_project_upstream), emit
      release.rejected:v1, advance queue, return
  requestCandidateBuild(plan, ended=checking_tables)   # see On release.parsed:v1
  advance queue
```

### On `seed.build.completed:v1`
```
status=failed:
  decode per_node (one entry per failed seed node)
  RecordStageResults("seed_build", per_node results)
  apply each entry's dependents_check findings to the seed's notice
  detail = the event's error_detail, else SummarizeSeedFailure(failed seeds, each with the project the
           candidate topology declares) = "2 seeds did not build: seed_a (finance) and seed_b (core)"
  Reject(reason=recipe_refused (not healable) when the event says recipe_refused (the worker refused a
         seed's recipe or the schema Job's), else job_out_of_memory (not healable) when it says
         job_out_of_memory (a seed's Job or the schema Job was killed at its memory limit), else candidate_schema_not_created (not healable) when it says
         candidate_schema_not_created, else seed_build_failed, detail, failing_nodes=[node_id of failed entries])
  emit release.rejected:v1 {release_id, stage="seed_build", reason, error_detail=detail, failing_nodes,
       per_node[{node_id, status, dbt_log_uri, run_results_uri}], repo, commit_sha,
       code_bundle_uri, candidate_schema}
  advance queue
status=ok:
  RecordStageResults("seed_build", per_node results)
  apply each entry's dependents_check findings to the seed's notice
  TransitionFromSeedBuilding (SeedBuilding → Validating); the persisted validation_node_ids stay whole:
     each seed the leg built (newChangedSeedIDs) holds no rows, so the validation leg checks it
  emit validation.requested:v1 for the whole validation set,
     each node's op and upstreams from validationPlanFor, which plans from the candidate topology and the
     stored missing_production_tables, so it names what the parse leg or the table check's answer planned:
     each built seed gets check_seed (its candidate_artifact_uri its seed check file), and a node below it
     waits for that check (upstream_node_ids = plan.WaitsFor)
  advance queue
  (a seed-only release runs its seeds' checks and is decided by the validation result, like any other)
```

### Seed reload notices

A notice tells the operator, before promotion, what promoting a release will do to one changed seed whose load creates its table again: what the load does and why, the views the promote-seed run will rebuild (a dormant one included, its `schedule` empty), the nodes below the seed that refresh only on their own schedule (a dormant one, whose `schedule` is empty, only when run by hand) and, once the seed-build leg ran, what the warehouse holds that continuo does not own.
A notice predicts; the dependents check of the run that loads the seed decides, since the warehouse can change in between.

**Building them** (`release.BuildNotices`, `domain/release/notice.go`).
When the parse result arrives (or, for a bootstrap, when it promotes), `releaseNotices` builds one notice per candidate `dbt-seed` that production holds with another `content_hash`, using `pkg/seedreload` with the install's warehouse family and engine (`WAREHOUSE_ENGINE` from the shared ConfigMap, `postgres` when unset, mapped by `pkg/config.LoadWarehouse`; release-controller refuses to start on an engine with no family), as run-controller does: the change is `columns` when production's and the candidate's `seed_columns_hash` are both set and differ, else `rows`; the trigger is a load; `bootstrap` flags a column change `unvalidated`.
A seed whose load neither creates its table again nor is refused gets no notice, and neither does a seed production does not hold.
The candidate topology's `dbt-test` nodes are left out of the walk.
Each notice carries `kind` `seed_reload`, `node_id`, `project`, `engine_family`, `change`, `columns` (the names the candidate adds, removes or retypes, from `seed_columns`, all empty for a rows change), `load` (`operation`, `drops_table`, `reason`), `rebuilds` (`node_id`, `materialized`, `operation`, `schedule`), `refresh_on_schedule` (`node_id`, `materialized`, `schedule`), `warehouse` (`checked`, `completeness`, `outside_continuo`), `prediction` (`reloads`, `stops` or `refused`), `stop_reason` and `unvalidated`; notices are ordered by node id and logged at INFO.
A fix's release check gets none, since it never promotes, and neither does a rebaseline release, whose promotion records every seed as loaded at its new fingerprint and reloads none.
Inputs can differ from run-controller's: a notice compares with production's node, a run with the seed's last successful load.

**The seed-build dependents check.**
For each notice whose load creates the table again and is not refused, `BuildNotices` also returns a report-mode dependents check (`seedreload.Plan.ReportDependentsCheck`, nothing acknowledged), which `seed.build.requested:v1` carries on that seed's entry.
execution-controller runs it in the seed-build pod against the seed's production relation and returns the findings on the seed's `per_node` entry of `seed.build.completed:v1`.

**Applying the findings** (`Notice.ApplyFindings`).
On either branch of `seed.build.completed:v1`, each entry's findings update its seed's notice (an entry for a seed without a notice is logged and ignored): `warehouse` records `checked`, `completeness` and the dependants outside the allowed set as `outside_continuo` (`object` the lowercased `schema.name`, `kind`, `owner`).
A `refused` notice stays refused.
On every warehouse a checked dependents check that lists an object outside continuo, or whose `completeness` is `none`, predicts `stops` with `stop_reason` `unowned_dependents`, since the promote-seed run's load runs its dependents check in `check` mode; anything else predicts `reloads`.

**Reading them.**
The notices are stored on the run (`release_checks.notices`) and returned by `GET /releases/{id}` and by `GetReleaseNotices` on `release.v1.ReleaseQuery`.
ui shows each as a warning strip on the release page; `ui`'s public `GET /api/v1/releases/:id` projects each to `kind`, `node_id`, `project`, `change`, `load` (the load's operation), `columns`, `rebuilds` (`node_id`, `operation`) and `stops_on` (the outside objects, empty unless the prediction is `stops`).
The seed rules never reject a release.

### Release check warnings

A release check warning says what a node's validation found that may fail a later run, such as a column of an enforced dbt contract that can be too small for its model's SQL ("The sizes of an enforced dbt contract" in `components/execution-controller.md`).
It never stops a release: no decision reads it, so a release goes live with its warnings, and a rejected one can have some that are not why it was rejected.
Each arrives as a sentence in `warnings` of the node's result on `validation.result:v1` and is kept on the node's validation entry in `per_node_results` (`releasecheck.NodeValidationResult.Warnings`), one list per node, so a second delivery of a message adds nothing.
A check that still runs has those of the nodes checked so far, and a release has all of them in the transaction that promotes it.
`releasecheck.Check.Warnings` lists them for every reader, one `{node_id, message}` each, in node-id order: `GET /releases/{id}`, `GET /release-checks/{id}` and `GetReleaseWarnings` on `release.v1.ReleaseQuery`.
ui shows them in one warning strip on the release page and on the page of a fix's release check, and returns them from its public `GET /api/v1/releases/:id`.

### On `validation.result:v1`

A single consumer reads both message kinds off one stream.
A `kind=node` message projects that node's outcome into the release's `per_node_results` read model (loads the release `FOR UPDATE`, upserts the one node), so a reader sees the results while the leg runs.
A `kind=complete` message alone ends the release check: it carries the decision (`release_id`, `aggregate_status`, `candidate_schema`) and every node's outcome (`per_node`), which takes the place of the stored `per_node_results` of the validation stage, and it rejects if any of them is non-ok or `aggregate_status` is not ok.
A `kind=node` message whose outbox row or handling waited out a retry can arrive after it: a check that ended and holds the node's outcome drops it, so there is no completeness barrier, and a late message never brings back a failure text that a failed-log erasure blanked.
A `kind=complete` message without `per_node`, as an execution-controller that knows none sends it, decides from the outcomes stored so far: a node absent from them is not counted as failing, and for that node the decision rests on `aggregate_status` alone.
```
on kind=node: upsert per_node_results[node_id] (stage="validation"), or log and drop when the check
   ended and holds the node's outcome
   Nodes skipped by a failed upstream are included: execution-controller emits a
   status="skipped" projection for them even though they never ran.
   The entry's node_type is stamped from the candidate topology by node_id
   (empty when the node is absent from it, e.g. a non-node compile-leg entry).
   A failed node's message carries detail (what its Job said of the failure, such as a
   seed check's refusal naming one CSV value), kept as the entry's detail.
   A node's warnings (what may fail a later run) are kept as the entry's warnings,
   whatever its status, and change no decision.
on kind=complete:
take the release-queue advisory lock first (before the FOR UPDATE load below), so this
   handler holds the two locks a promotion needs — the release-queue advisory lock and the
   run-row FOR UPDATE — in the same global order (advisory → run-row) as the announce
   and advance-queue paths; the whole validation-result handler then
   serialises under the queue lock, and the wait-for graph across processes stays acyclic
load release FOR UPDATE, put the message's per_node in the place of per_node_results where
   stage="validation" (RecordValidationResults, node_type stamped as on kind=node), then read those
missing-node fallback, for a message without per_node alone: a node can be absent from per_node_results
   either because its projection hasn't been consumed yet (each per-node row publishes under its own
   distinct aggregate_id, separate from the terminal's deterministic aggregate_id, so
   per-node rows publish in parallel and relative delivery order isn't guaranteed) or
   because its write was permanently dropped. Either way, do not block or fabricate the node as failing: log
   the missing ids and decide from the authoritative aggregate_status, which reflects
   that node's real outcome regardless of projection visibility. Only stored, non-ok
   nodes count toward failing, so a missing node with aggregate_status ok still promotes.
all stored (and present) nodes ok and aggregate_status ok → handleValidationOK:
   fix → transition to Passed and save; nothing else happens (see below)
   candidate → take the next promotion_seq and point the live release at this release's candidate artifact,
      upsert the changed project's production pointer (canonical key + image tag and digest + release id),
      transition to Promoted, emit release.promoted:v1
the result says recipe_refused and candidate_schema_not_created → Fail(recipe_refused, the result's error_detail, failing_nodes)
   (not healable: the worker refused the schema Job's recipe, so no node ran);
   job_out_of_memory in place of recipe_refused → Fail(job_out_of_memory, the same) (the schema Job was killed at its memory limit)
the result says candidate_schema_not_created → Fail(candidate_schema_not_created, the result's error_detail, failing_nodes) (not healable: no node ran)
the result says recipe_refused → Fail(recipe_refused, the summary below, + "; " + the result's error_detail when it has one, failing_nodes)
   (not healable: the worker refused a node's recipe by a rule of its own settings, such as a role the project does not map);
   job_out_of_memory in place of recipe_refused → Fail(job_out_of_memory, the same) (a node's Job was killed at its memory limit)
any stored node not ok (failed or skipped) / aggregate_status not ok → Fail(reason, detail, failing_nodes):
   reason: release.DecideValidationRejection (domain/release/build_from_prod_failures.go) splits the failed
        nodes (any status but ok and skipped) into built (rebuilt from the release's code: the plan's Rebuilt
        set, validationPlanFor, less its Missing set) and upstream: fromProd (built empty from the production
        table, build_from_prod) and lacking (a table production lacks, rebuilt from its own unchanged code,
        ValidationPlan.Missing). Neither kind of upstream failed on the release's code:
        upstream and no built → upstream_build_from_prod_failed (not healable), failing_nodes = the upstream ids,
             detail = SummarizeUpstreamFailure only: for fromProd "Could not build <ids> from their production
             tables. Run them, then release again." ("from its production table" and "Run it" for one node),
             then for lacking "Could not build <ids> from their code, and production has no tables for them.
             Run them, then release again." ("from its code", "no table for it" and "Run it" for one node),
             each naming at most 5 ids in id order and counting the rest ("a, b, c, d, e and 7 more")
        upstream and built → validation_failed, failing_nodes = every stored node not ok but the upstream ids,
             detail = the summary below + ". " + SummarizeUpstreamFailure
        no upstream → validation_failed, failing_nodes = every stored node not ok
        failing_nodes is sorted by id in every case
   detail = SummarizeValidationFailure (domain/release/failure_summary.go), stored as fail_detail and never
        put on the event (the validation shape has no error_detail). execution-controller sends an error text
        for the whole leg only in the cases above (recipe_refused, job_out_of_memory and candidate_schema_not_created), so it is what the topology can say:
        "3 of 44 nodes failed validation: <node> (<project>), … and N more; 24 were skipped because an upstream
        failed; changed upstream of the failing nodes: <node> (<project>) …". A node the executor skipped
        because an upstream failed is a consequence, so skipped nodes are counted apart and never named. It
        names at most 5 failed nodes and, nearest first, at most 3 changed ancestors of the failed nodes that
        passed (the changes that broke a consumer without breaking their own validation), and counts the
        rest; an ancestor that failed or was skipped is not listed, and the ancestors of a skipped node count
        for nothing.
        With no failing node recorded (only aggregate_status failed) it reads "validation failed, but no
        per-node failure was recorded". It says where to look, not why: the why is in the node's detail and its log.
        It reuses the changed_ancestors computed for per_node, so the graph is walked once. A fix's release check
        gets the same detail, read through fail_detail on GET /release-checks/{id}.
   candidate → Rejected, emit release.rejected:v1 {release_id, stage="validation", reason, failing_nodes,
        per_node[{node_id, status, dbt_log_uri, run_results_uri, candidate_artifact_uri,
                  node_type, file_path, project, validation_op,
                  changed_ancestors[{node_id, file_path, project, depth}]}], repo, commit_sha,
        code_bundle_uri}
   fix → Failed; the same per_node payload is built (see below) but never emitted —
        emitReleaseRejected is a no-op for a fix's release check, so only release_check.finished:v1 announces it
        (per_node sourced from the stored read model, enriched from the candidate topology with each
         node's candidate_artifact_uri, node_type, original_file_path, and project_name — the location
         has to come from the candidate because a rejected release is never promoted, so nothing
         downstream can resolve it from the promoted topology. A failing dbt-test node's node_type
         reads "dbt-test" here exactly as it does on the candidate topology it is stamped from,
         letting agent-remediation recognise and skip it as a fix target without a topology lookup
         of its own.
         changed_ancestors is computed once per rejection and stamped on every non-ok entry:
         DerivedChangedNodeIDs(candidate, the live release) gives the release's changed set, and
         release.ChangedAncestors(candidate, node_id, changedSet) intersects it with the node's
         full transitive upstream closure — across project boundaries — excluding the node itself
         and sorted by id. Each entry carries the ancestor's id plus the original_file_path and
         project_name THIS candidate declares for it and its minimum hop distance (`depth`, computed
         breadth-first over known upstream edges), for the same reason the failing node's own
         location does: a rejected release is never promoted, and an ancestor it renamed or moved
         is still at its old path in the promoted topology, so an upstream fix routed by that
         topology would edit a file that no longer holds the node. It is what lets the remediation
         agent see that several failures descend from one changed node and repair that node once
         instead of once per victim; an ok node gets no list, since nothing about it needs
         explaining)
advance queue
```

Promotion is shared by the validation-passed path, the bootstrap short-circuit, and the nothing-to-validate short-circuit: all point the live release at the candidate topology, upsert the changed project's production pointer (its canonical manifest key, image tag, and this `release_id`), transition the release to `Promoted`, and emit `release.promoted:v1`.
The candidate topology artifact (carrying `content_hash` + joined `image_tag`) becomes the topology the live release references, so the next release's change-detection diff is correct, and the refreshed pointer is what the next release for any other project assembles against.

A fix's release check takes none of that.
Every path in this section that reaches a validated candidate topology calls `concludeValidated`, which checks `Kind()` once and routes a fix's release check to `finishFix` (transitions to `Passed` and saves) instead of `promoteToProduction` — so the live release read, the pointer upsert, the changed-node derivation, and the `release.promoted:v1` emit are simply never reached for one, rather than being made conditional inside `promoteToProduction` itself.
The branch lives in the one function every "validated" path funnels through, so no path can promote a fix's release check by taking a different route to production.
Promotion telemetry is likewise not recorded for one: nothing was promoted.

`promoteToProduction` takes the release-queue advisory lock across the live release read, the `promotion_seq` allocation and the live release move, so a concurrent announce or re-announce cannot read the live release, take a higher seq and clobber the promotion between those steps.
The validation-result handler already holds that lock (it takes it right after `Begin`, before loading the check `FOR UPDATE`), so this acquisition re-enters it as a no-op; the bootstrap and nothing-to-validate promote paths reach `promoteToProduction` holding no check-row lock (they read the check with `Get`, not `Load`), so for them this is the only lock taken and there is no order to invert.
The lock is `pg_advisory_xact_lock`, so a second acquisition in the same transaction simply succeeds.

Before updating the live release, `promoteToProduction` loads the pre-update production topology and computes the changed node IDs with `DerivedChangedNodeIDs` over the candidate's non-test nodes (`changedSincePromotion`; against an empty live release every node but a dbt test or an unknown-external node is changed).
The sorted list travels as `changed_node_ids` on `release.promoted:v1`: catalog's versions group reads it only to set each version's `healed` qualifier, and catalog's topology group refreshes every node's `:Node.content_hash` from the artifact regardless of it; run-controller decides which seeds to load into production by `content_hash`, not from this list.
The event's `repo`, `commit_sha`, and `promoted_at` fields taken from the release's provenance are consumed by catalog's separate version-ingestion handler, which records them as each written `:NodeVersion`'s own provenance stamp.
The event also carries the check's contract bundle reference (`contract_bundle_uri`, `contract_bundle_sha256`), which catalog's contracts group reads to record each node's contract versions and rewrite the live contracts folder.

### On `POST /releases/{id}/retry-remediation`

Unlike every other transition in this section, this one is not driven by an inbound stream message through the FIFO queue advance — it is a synchronous HTTP request triggered by a human clicking "Try again" on a dead-end rejected release, handled inline against a `FOR UPDATE`-locked release row (`RetryRemediation`, `service/handlers/retry_remediation.go`).
It never touches the release's own `status` (a retried release stays `rejected`) or the FIFO queue; the only effects are the round bump and the outbox row.

```
load check FOR UPDATE
check absent → 404 not_found
check.status != rejected → 409 not_rejected
    (a fix's release check is never "rejected" — Fail always lands it on
    "failed" — so the id of a fix's release check is refused here already, before the
    kind check below is ever reached in practice)
check.kind != candidate → 404 not_found
    (defensive: a fix's release check is not a release, reported the same as an
    unknown id; unreachable through this endpoint under normal operation for
    the reason above)
check.fail_reason is not marked healable by the reject_reason vocabulary
    (healable: compile_failed, seed_build_failed, validation_failed,
    duplicate_table, invalid_sql, unqualified_reference) → 409 not_healable
check.rejection_payload empty (no payload was ever stored for this rejection —
    the release predates the column) →
    409 not_retryable
check.round >= MaxRounds (3) → 409 rounds_exhausted
ListFixes(release_id) via agent-remediation gRPC (see "gRPC calls to
    agent-remediation" above):
    RPC error → 502 fix_reader_unavailable
    no fix belongs to release.round → 409 retry_in_progress
    among that round's fixes, any node's latest try (laterTry) is
        generating/verifying → 409 fix_open {fix_id, pr_url}
        proposed, unless every owning project's PR is rejected (a dead end) →
            409 fix_open {fix_id, pr_url}
        (a proposed try whose every per-project PR was closed without
        merging is a dead end and does not block; one still lacking a PR, or
        holding a non-rejected one, still blocks)
    among every round's fixes, any try has any per-project PR that is
        opening/open/merged → 409 fix_open {fix_id, pr_url}
    otherwise, in one transaction:
        round = StartRound(now)  # round + 1; records a
            "round_started" transition
        Save(release)
        payload = {release_id, round: round,
            rejection: the stored rejection_payload, unchanged}, stored
            under the default tenant (outbox.WrapTenant)
        outbox insert: stream=round.requested:v1, deterministic id
            UUIDv5(OID, remediation-retry:<release_id>:<round>), payload
        commit
        202 {release_id, round=round}
```

The refusal order matters: existence, then rejection state (which also screens out every fix's release check), then the defensive kind check, then healability, then whether there is anything to replay, then the round cap, and only then the one check that costs a network call (`ListFixes`) — so a request that a purely local read can already refuse never reaches agent-remediation at all.
The round is capped in code (`release.MaxRounds = 3`), not in the chart or an env var: raising it means shipping a new release-controller binary, an explicit choice against runaway "try again" chains rather than a per-install tunable.
The `retry_in_progress` check exists because a round's fix rows are written asynchronously by agent-remediation, after `round.requested:v1` is consumed — a second `POST` in the window between the round bump and that first row landing would otherwise see an empty current-round fix set and read it as "nothing open," spending a second round and racing the first at the agent.

## Metrics

`adapters/metrics.Telemetry` implements `ports.Telemetry`, the port every handler records the release lifecycle through, and registers the component's own two series on the process's registry (`rcmetrics.NewTelemetry(metricsReg)` in `main.go`).
Handlers call it after the transaction that made the transition has committed, so a transaction that rolled back counts nothing.
Both series are held in the process and restart from zero with the pod.
`docs/arch/metrics.md` lists them with the rest of the endpoint.

- **`continuo_release_stage_duration_seconds{stage,outcome}`** is a histogram, with buckets from 100 ms to 2 h, of the seconds a check spent in `compiling`, `parsing`, `checking_tables`, `seed_building` or `validating`.
  A handler that ends a leg reports `Check.StageDuration(stage)`: the time from the check's last transition into the stage to the transition after it, read from the check's own recorded transitions, so the figure does not depend on when the handler runs.
  It covers every release check, a candidate release's or a fix's.
  A check observes only the legs it takes: a Python check has no compile leg, a check that builds nothing from its production shape has no table check, and a check with no seed to build has no seed-build leg.
  A check that takes the table check observes `parsing` when it asks (`requestTableCheck`) and `checking_tables` when the answer fixes its plan or rejects it (`ReleaseTableCheckCompleted`).
  A check that validates no node (a bootstrap, a release that changes no node, or one whose only changes are seeds it has just built) passes through `validating` in the transaction that enters it.
  Its `ReleaseValidationCompleted` call carries no validated node, and `Telemetry` observes no `validating` sample for it, so the series times only validations that ran.
- **`outcome` is the leg's own result.**
  The compile, parse, table check, seed-build and validation handlers each pass whether their leg's work succeeded, not how the release ends.
  A table check that answered counts `ok` even when the plan it fixes is then rejected `unbuildable_cross_project_upstream`.
  A parse that succeeded on a release that is then rejected for `duplicate_table`, `job_size_over_maximum` or `unbuildable_cross_project_upstream` counts `ok` for `parsing`, and the rejection is counted by `continuo_releases_total`.
  A parse that succeeded on a fix's release check that then fails `nothing_to_validate` counts `ok` too.
- **`continuo_releases_total{outcome,reject_reason}`** counts each candidate release once, when it is promoted (`promoted`, `reject_reason=none`) or rejected (`rejected`, with the reason the check was rejected with).
  A fix's release check is never counted: its failure is not a release rejection, and its own outcome is recorded by `FixFinished`, which exports no series.
  `promoted`/`none` and `rejected`/each value of the `reject_reason` vocabulary exist at 0 from startup.
  Two reasons cannot move in `release-controller`: `nothing_to_validate`, which only a fix's release check ends with, and `upgrade_interrupted`, which the running component never writes.
  Both stay at 0.
- **No other call records anything.**
  `ReleaseReceived`, `ReleaseParseRequested`, `ReleaseSeedBuildRequested`, `ReleaseValidationRequested` and `FixFinished` export no series: the two series cover every check's stage durations and the candidates' outcomes.

## Consumer Reliability

- Six consumer groups (`compile.completed:v1`, `release.parsed:v1`, `table.check.completed:v1`, `seed.build.completed:v1`, `validation.result:v1`, `worker.max_job_size.told:v1`) run in the same process; each maintains its own offset.
- Every consumer runs its handler under a 60 s deadline; the reclaim idle gate is 2 minutes, which `pkg/redis` derives as the deadline plus one minute.
  A message the consumer has in hand never reaches it, because the consumer re-claims those every 5 s, so a peer replica's sweep does not take it; another replica takes over a message left pending by a crashed, stopped or stuck consumer only once it has been idle that long.
  An unreachable dependency (a refused Postgres connection, an S3 5xx) pauses the consumer, which re-runs the same message with a 1 s doubling to 60 s backoff without counting a delivery; a handler that runs out its deadline counts as a failed delivery.
  See `docs/arch/05-error-classification.md`.
- Inbound messages are deduped via `message_processing` (idempotent on the upstream `outbox_entry_id`), so a redelivery is absorbed.
- A message with no payload, one whose payload does not decode, or a `validation.result:v1` message with an unrecognised `kind` is a permanent failure: the handler returns an `ErrPermanent`-wrapped error and the consumer writes the message to `consumer.dead_letter:v1` (producer `release-controller`, `failure_kind=permanent`) before acknowledging it, so it is not retried and not lost.
  Other errors are not ACKed and replay until the fifth delivery fails and dead-letters the message (`transient_exhausted`).
  The `kind=complete` message holds every node's outcome and the authoritative `aggregate_status`, so its decision never needs to defer: a `kind=node` message that hasn't been consumed yet or was dead-lettered blocks neither the release check nor the queue, and leaves no gap in its results.
- A message on any of the inbound streams whose `release_id` no longer has a `release_checks` row (pruned, or reclaimed from a previous consumer for a deleted check) is logged and dropped rather than processed.
  The repository's `Get` returns no row as `(nil, nil)`, so all handlers nil-check the aggregate before use; without that guard a reclaimed message for a missing run would crash the consumer on startup.
- State changes and the outbox row are written in one transaction; the outbox publisher drains rows and XADDs them, injecting `outbox_entry_id` for downstream dedup.
  Its `Render` gives a `round.requested:v1` row the envelope of the tenant the row is stored under (`renderRoundRequested`, chosen by the row's stream), and a leg request row (`compile.requested:v1`, `table.check.requested:v1`, `seed.build.requested:v1`, `validation.requested:v1`), which stores the leg's body alone, the release check leg envelope of `pkg/events.DefaultTenantID` (`renderLegRequest`, through `pkg/events.ReleaseLegFields`, chosen by the row's stream): release-controller keeps no tenants, so every leg runs for the default tenant, and execution-controller stores the leg's attempts and publishes its results under the tenant the envelope names.
  A row it cannot unwrap or decode is permanent.
  The XADD goes to the prefixed key (`continuo:<stream>`) with `NOMKSTREAM`: it never creates the stream, and while the stream is missing (before `streams-init` has run, or after Redis lost its data) the publish fails with `stream <key> does not exist; the streams-init step creates it` and the outbox retries the row, dead-lettering it `transient_exhausted` after its 13 attempts (about 24 minutes).

## Background Loops

| Loop | Description |
|---|---|
| Outbox publisher | Drains `release_controller_outbox` on each commit notification and every 5 seconds, and XADDs each row to its stream. |
| `compile.completed:v1` consumer | Dispatches to the compile-result handler. |
| `release.parsed:v1` consumer | Dispatches to the parsed-manifest handler. A checksum, decode or size failure of an artifact already verified at intake is wrapped in `events.ErrPermanent` (`adapters/redis/topology_errors.go`) and dead-lettered; an unreachable object store pauses the consumer. |
| `table.check.completed:v1` consumer | Dispatches to the table check result handler (`HandleTableCheckResult`), then advances the queue. A payload that does not decode is dead-lettered as permanent. |
| `seed.build.completed:v1` consumer | Dispatches to the seed-build-result handler. |
| `validation.result:v1` consumer | Routes by kind: `node` → per-node projection handler, `complete` → terminal validation-result handler, then advances the queue. |
| `worker.max_job_size.told:v1` consumer | Stores the maximum Job size a tenant's worker told, unless a later one is stored. A payload that does not decode is dead-lettered as permanent. |
| Retention (`PruneFinishedChecks`) | Runs on the janitor interval (`RELEASE_JANITOR_INTERVAL`, default 24h). Deletes terminal release checks of either kind — candidate (`promoted`, `rejected`, `superseded`) or fix (`passed`, `failed`) — whose creation timestamp is older than `RELEASE_RETENTION_DAYS` (default 90 days). Never deletes the check referenced by the live release or by any production pointer (a fix's release check, which writes neither, is never protected by this exception — only a candidate ever is). For each pruned check, also deletes the `tenants/default/candidate-sql/<check_id>/` (python validation specs, in the default tenant's folder) and `code-bundles/<check_id>/` S3 prefixes and, when the check was never promoted, its topology artifact object `tenants/default/topologies/<check_id>/topology.json.gz` and its contract bundle `tenants/default/topologies/<check_id>/contracts.json.gz` (soft-fail — a delete error does not abort the prune); a promoted release keeps both, since they record a topology and contracts that ran in production. |

## S3 Behavior

| Operation | Description |
|---|---|
| `DeleteObjects` | Delete the `tenants/default/candidate-sql/<check_id>/` prefix (`pkg/topologyartifact.CandidateObjectsPrefix` of the default tenant) for each pruned check during retention; soft-fail (`adapters/s3.CandidateSQLDeleter`, over the `objectstore.PrefixDeleter` role, logs a delete error as a warning; the prune continues). |
| `DeleteObjects` | Delete the `code-bundles/<check_id>/` prefix for each pruned check during retention; soft-fail (`adapters/s3.CandidateSQLDeleter`, over the `objectstore.PrefixDeleter` role, logs a delete error as a warning; the prune continues). |
| `DeleteObjects` | Delete the topology artifact (`tenants/default/topologies/<check_id>/topology.json.gz`) of each pruned check whose status is not `promoted`; soft-fail. A promoted release keeps its artifact. |
| `DeleteObjects` | Delete the contract bundle (`tenants/default/topologies/<check_id>/contracts.json.gz`, `pkg/contractbundle.Key`) of each pruned check whose status is not `promoted`; soft-fail. A promoted release keeps its bundle. |
| `GetObject` | Read a check's topology artifact (`tenants/default/topologies/<release_id>/topology.json.gz`) through `TopologyArtifactStore`, verifying its SHA-256; a connection error or 5xx is an infrastructure error (the consumer pauses and retries), a missing object or a checksum mismatch is not. |
| `PutObject` | Write a topology artifact for the `announce-topology` command. |

release-controller, `announce-topology` and `seed-production-pointers` each build one `pkg/objectstore` client from the shared S3 settings.
They pass it to `TopologyArtifactStore` (`adapters/s3`) as the `objectstore.ReadWriter` role, with the bucket it names in every reference, and to `CandidateSQLDeleter` as the `objectstore.PrefixDeleter` role.
`TopologyArtifactStore.Load` parses a stored URI once with `objectstore.ParseRef`; a URI that names no object in that bucket is `ErrTopologyArtifactCorrupt`.

release-controller reads and writes no sealed file and holds no install key: it only names the keys of its releases' sealed files in the events it sends, and deletes the candidate-sql prefix, which needs no key.
S3 credentials resolve from `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` when both are set; when either is unset the AWS SDK's default credential chain applies (environment, shared config, an IAM role or workload identity), so installs that authenticate through a role need no static keys.
The S3 bucket is not managed by release-controller's Helm chart.
A native S3 lifecycle expiry rule (30 days) on the `tenants/<tenant>/candidate-sql/` prefix is configured via a one-time bootstrap for production and the minio-init compose service for development (on `tenants/default/candidate-sql/`); the prune-time delete is the primary reclaim path there, with the lifecycle rule as backstop.
The `code-bundles/` prefix carries the same 30-day lifecycle rule, configured the same way, with the prune-time delete as its primary reclaim path and the lifecycle rule as backstop.

## gRPC Callers

No backend component calls release-controller over gRPC.
The `continuo` CLI calls `release.v1.ReleaseQuery.GetReleaseNotices` for `continuo release notices` and `GetReleaseWarnings` for `continuo release warnings`, and agent-chat runs both commands through the CLI.

## Reliability Notes

- Idempotent on `release_id`: a redelivered `POST /releases` or re-promotion is a no-op; `release.promoted:v1` carries a `promotion_seq`-derived event id, so a republished outbox row repeats it and consumers dedup the redelivery.
- Change detection relies on each candidate node carrying a non-empty `content_hash` (topology-controller folds a dbt node's source, the shared code it runs (macros, functions, unit tests, project hooks), its hashed config and its masked compiled SQL, and a python node's CI source and shared parts with its code projection (`source_hash`/`shared_code_hash`/`config_hash`/`compiled_hash`; see `components/topology-controller.md`, "Content hash"), so it is never empty).
  An empty-vs-empty hash would skip validation; this is structurally avoided upstream.
  Because shared code, config and compiled SQL are folded in, a shared-macro edit, a `var()` that changes the compiled SQL or a config-only change (e.g. a materialization bump in `dbt_project.yml`) changes the hash of every affected node and re-runs them through the validation gate even when that node's own `.sql` is untouched.
- The first release into an empty live release is submitted with `bootstrap:true`: it promotes without validation and seeds the live release from the candidate topology, giving subsequent releases a change-detection base.
  A bootstrap promotes whatever topology it carries, so it must be a trusted one.
