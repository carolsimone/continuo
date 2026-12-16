# catalog
One sentence per line, so git merges edits to different sentences.

## Purpose

`catalog` owns the dependency topology, the code-version history, the contract history and the failure-precedent case base in Neo4j, writes each tenant's live contracts folder to object storage, and serves gRPC topology and catalog queries.
It is the only component that reads or writes Neo4j.
It takes no part in running runs: `run-controller` plans, dispatches and finalizes every run (see `components/run-controller.md`).

It is responsible for:
- swapping a tenant's production topology when `release.promoted:v1` announces a newer promotion, reading the topology from its S3 artifact; it writes no event when it does, since `run-controller` reads each release's schedule names from its own copy of the topology
- recording the code-version history behind the topology from each promoted release's code bundle (a second `release.promoted:v1` consumer group)
- recording each node's contract history from each promoted release's contract bundle, and rewriting the tenant's live contracts folder (`tenants/<tenant>/contracts/live/`) after each promotion that changes it (a third `release.promoted:v1` consumer group)
- deleting the contract history older than `CONTRACT_HISTORY_RETENTION_DAYS`, when that is above 0, never a node's two newest versions
- recording the failure-precedent case base from `heal.triggered:v1`, `fix.pr_opened:v1` and `fix.pr_closed:v1`
- keeping a node a release drops, retired, with its versions, failures and fix PRs
- serving topology and catalog read queries: nodes, code versions, contracts and failure precedents (gRPC `catalog.v1.CatalogQuery`)
- backing up each tenant's graph to object storage on a schedule, keeping the newest backups, and restoring one through the `catalog-backup` command

Every node of the graph belongs to one tenant (`tenant_id`).
catalog keeps no Postgres database: the record of which messages each consumer group processed lives in Neo4j, beside the data those messages wrote.

It calls no `run-controller` RPC: `run-controller` itself fails a run that stops making progress (see `components/run-controller.md`, "Attempt reconcile").

## Owned Storage

### Neo4j

| Entity | Description |
|---|---|
| `Node` node | One per model/seed of a tenant, identified by (`tenant_id`, `unique_id`); carries topology metadata (`schema_name`, `table_name`, `project_name`, `node_type`, `test_count`, `schedule_name`, `image_tag`, `original_file_path`), the node's current `content_hash`, the `release_id` of the promotion that last wrote it, `active` (`true` while the tenant's live release carries it) and `retired_at` (when it left the live topology; `null` while it is live and on a node that was never live). `secret_ref` is the `continuo-api-*` Secret name a `python-api` node's production pod reads its credentials from, read from the promoted topology artifact; it is `null` when the node names none and is cleared when a later contract drops it. `content_hash` is refreshed on every promotion that carries the node, changed or not, and is what the code-version path compares a release's code bundle against. Code-change provenance (commit, repo, promotion time) lives on `:NodeVersion`, reached from `:Node` via `CURRENT` (see "Code-version history — graph model" below). `test_count` is the number of dbt tests declared for the node, read from the promoted topology artifact and defaulted to `0` when absent (`COALESCE(n.test_count, 0)` on read). A table that nodes read and no node builds is a `Node` of `node_type` `unknown-external`, with an empty `project_name`, `content_hash`, `image_tag` and `schedule_name`; it has no code, so it has no `NodeVersion`. A dormant node (a dbt model or snapshot with an owner and no schedule tag) is a `Node` like any of its type, with its project, code and versions, and an empty `schedule_name`; a later release that tags it sets the schedule on the same `Node`. |
| `DEPENDS_ON` relationship | Directed edge from a downstream to an upstream `Node`. Only live nodes have outgoing `DEPENDS_ON`: the swap deletes a node's outgoing edges when it retires it, and draws edges only to live upstreams |
| `NodeVersion` node | One immutable code state of a node, identified by (`tenant_id`, `unique_id`, `content_hash`); pointed at from its `:Node` by `CURRENT`. See "Code-version history — graph model" below. |
| `CodeUnit` / `CodeUnitVersion` node | The same pattern for a shared-code unit (a dbt macro, function, unit test, project hook, `generate_schema_name`/`generate_alias_name` or flags block, as the code bundle lists it), keyed by a project-namespaced `unit_id` and its `checksum`, within the tenant |
| `CURRENT` relationship | Points a `Node` at its current `NodeVersion`, or a `CodeUnit` at its current `CodeUnitVersion`; carries the `promoted_at` and `release_id` at which the pointer was set. A retired `Node` keeps its `CURRENT` edge as the record of its last version; the read paths report no version of a retired node as current |
| `code_version_promotion_seq` property | The per-node ordering watermark, on `:Node` and on `:CodeUnit`: the highest `promotion_seq` the versions group has applied to that node, advanced on every release that mentions it, including one whose code is unchanged. Every pointer write is guarded on it, and writing it takes the node's write lock, which serialises concurrent promotions |
| `USES_CODE` relationship | Points a `NodeVersion` at every `CodeUnitVersion` in scope when that code ran — the transitive closure, so "the model did not change but its hash flipped" resolves to the exact unit that did |
| `ContractVersion` node | One immutable stored contract of a node, identified by (`tenant_id`, `unique_id`, `contract_hash`): `family` (`dbt` or `python`), `project`, `document` (the canonical JSON of the contract's stored form) and `first_release_id` (the release whose promotion first stored it), every property set on creation only. See "Contract history — graph model" below. |
| `CONTRACT_PROMOTED` relationship | `(:Node)-[:CONTRACT_PROMOTED]->(:ContractVersion)`, one per promotion that changed the node's current contract: `version` (the node's counter, 1, 2, 3 …), `promotion_seq`, `release_id`, `promoted_at`, `content_hash` (the node's code fingerprint at the promotion), `continuo_contracts`, `source_path` (a python contract's file, or a dbt node's `original_file_path`), and, on a revert, `same_as_version` |
| `CURRENT_CONTRACT` relationship | Points a `Node` at its current `ContractVersion`; carries `version`, `promotion_seq`, `release_id` and `promoted_at`. A retired `Node` keeps it as the record of its last contract; the read paths report no contract of a retired node as current |
| `contract_promotion_seq` property | The per-node data-contract watermark, on `:Node`: the highest `promotion_seq` whose contract bundle named the node, advanced by every promotion that names it, its contract changed or not. Every edge and pointer write is guarded on it, and the live contracts folder publishes the nodes whose watermark is the promotion's seq |
| `FailurePrecedent` node | One classified failure of one node in one rejected release, identified by (`tenant_id`, `release_id`, `node_id`). Carries `stage` (`parse`, `validation`, `seed_build`, `compile`, or `duplicate_table`), `category`, `reason`, `error_excerpt`, `dbt_log_uri`, `at` (the classifier's `classified_at`), `raw_code`, `content_hash` (both empty for a compile-stage or parse-stage failure — neither ever reaches a completed parse, so neither has a code bundle to read from), and `stub` (`true` for a placeholder a fix created ahead of its failure precedent, completed to `false` once the failure precedent itself lands), and `erased_at` (when a failed-log erasure removed its `error_excerpt` and `dbt_log_uri`; absent on a precedent never erased). See "Failure-precedent case base — graph model" below. |
| `ErrorSignature` node | The tenant's precedent hub for one `signature`, identified by (`tenant_id`, `signature`); carries `category` and `reason`, set once `ON CREATE` — first-seen metadata only, since a later `:FailurePrecedent` sharing the signature can carry a different `reason` (the classifier's rules match the whole lowercased log, not just the key error line). `GetPrecedents`' category+reason fallback therefore filters on each `:FailurePrecedent`'s own properties, never the hub's. Every `:FailurePrecedent` of the tenant sharing a signature links to the same hub, which is what makes a signature (or a `(category, reason)` pair) a cross-release, cross-node lookup key. |
| `Fix` node | The fix one try made for a failure precedent, identified by (`tenant_id`, `fix_id`). Its PR facts live on the linked `:PullRequest`, so a batched fix spanning several nodes MERGEs onto the same `:Fix` from each node's `:FailurePrecedent`. A `:Fix` may also carry `pr_url`, `pr_number` and `pr_state` inline; no writer sets them, and the precedent read falls back to them when the fix has no `:PullRequest`. |
| `PullRequest` node | One fix PR's facts, identified by (`tenant_id`, `fix_id`, `project`) — a fix that touches several projects gets one `:PullRequest` per project. Carries `pr_url`, `pr_number`, `pr_state` (`open` at creation, advanced to `merged` or `rejected` when the PR reaches its terminal outcome), `opened_by`, `opened_at`, and `closed_at` (set when the terminal outcome lands). The open (`fix.pr_opened:v1`) and close (`fix.pr_closed:v1`) events are consumed by independent groups, so either can MERGE this node first: the open write fills every open fact, the close write ON-CREATE-fills the `pr_url`/`pr_number` its own event carries plus `pr_state`/`closed_at`, and whichever lands second fills the rest ON MATCH — the open write backfills `opened_by`/`opened_at` (and `pr_url`/`pr_number` only while still blank) but never overwrites a terminal `pr_state` back to `open`. Either update MERGEs the same node on (`tenant_id`, `fix_id`, `project`) — never a second `:PullRequest`. |
| `HAS_SIGNATURE` relationship | `(:FailurePrecedent)-[:HAS_SIGNATURE]->(:ErrorSignature)` — links a failure precedent to its tenant's signature hub. |
| `PROPOSED` relationship | `(:FailurePrecedent)-[:PROPOSED {project}]->(:Fix)` — links a failure precedent to the fix proposed for it; `project` is the project whose PR proposes this node's fix. Because a batched fix spanning several projects is shared by all their failure precedents and carries one `:PullRequest` per project, `project` scopes a precedent read of one failure precedent to only its own project's `:PullRequest` facts — without it, every project's PR would fan into every failure precedent's `fixes` list. An edge with a null `project` matches any of the fix's PRs. |
| `HAS_PR` relationship | `(:Fix)-[:HAS_PR]->(:PullRequest)` — links a fix to the PR facts for the project it fixes. |
| `RESOLVED_BY` relationship | Two target types, written by different consumers. `(:FailurePrecedent)-[:RESOLVED_BY]->(:NodeVersion)` — links a failure precedent to the code version that resolved it. Two consumers converge on this edge from opposite directions, each guarded on "no existing `RESOLVED_BY` to a `:NodeVersion`" so whichever reaches an open failure precedent first wins. The versions consumer forward-links every still-open failure precedent of a node the moment a new version becomes that node's `CURRENT`, and stamps the edge (`ON CREATE`) with `promoted_at`/`release_id` from that promotion — the detail read path uses the edge's own `promoted_at` as its diff baseline, since a reverted-to `:NodeVersion` keeps its original, earlier `promoted_at` forever. The failure precedents consumer back-links when the fix already landed before the failure precedent was recorded, in two cases: ordinarily, the oldest `:NodeVersion` whose own `promoted_at` is after the failure precedent; for a revert (a promotion reusing an existing, older version node), detected instead through the node's `:CURRENT` edge, whose `promoted_at` the version writer always overwrites. A revert followed by a further promotion can still lose attribution to the version that actually reintroduced the fix. `(:FailurePrecedent)-[:RESOLVED_BY {amended, project}]->(:Fix)` — the case-base provenance edge, written by the provenance consumer for every resolved node when its fix PR merges; `amended` is whether a human changed any of the PR's edits before merge, and `project` is the project whose PR resolved this node. Because a batched fix spanning several projects is shared by all their failure precedents, `project` is what scopes a precedent read of one failure precedent to only its resolving project's `[:EDITED]` edges and `:PullRequest` (see the read paths below); an edge with a null `project` falls back to the whole-fix walk. |
| `EDITED` relationship | `(:Fix)-[:EDITED {path, amended, diff, project}]->(:Node)` — one per file a merged fix PR edited, from the shared `:Fix` to the edited node's `:Node`. Keyed on `path`; carries whether a human `amended` that edit before merge, the amendment `diff`, and the owning `project`. Written only when the target `:Node` exists, live or retired; this writer never creates one. |
| `FAILED` relationship | `(:Node)-[:FAILED {release_id}]->(:FailurePrecedent)` — anchors a failure precedent to the failing node's `:Node`, written only when that `:Node` exists, live or retired; this writer never creates one. |
| `Meta {key:'current_release'}` node | One per tenant: the tenant's live promotion (`release_id`, `promotion_seq`, `updated_at`), and the lock every topology swap of the tenant takes after the backup gate (see "Topology swap pattern"). No catalog read serves the live seq: the schedule graph, the topology tiles and the drift seqs come from `run-controller`. |
| `Meta {key:'contracts-live'}` node | One per tenant whose live contracts folder has been written: the folder's watermark (`promotion_seq`, with its `release_id`), the fingerprint of the publishing settings its files carry (`settings_sha256`), and the live-folder lease (`holder`, `kind` = `live-folder`, `until` on the database clock). It is not the backup gate: renewing or releasing the lease locks only this node, while taking it (which creates the node on a tenant's first rewrite) is a graph write that runs behind the backup gate and is refused while a backup or a restore holds the tenant's lease. The folder's watermark is also the line a node's contract must reach to be current (see "Contract read paths"). It is exported and restored like the tenant's other nodes (see "The live contracts folder") |
| `Meta {key:'backup'}` node | One per tenant that has written: the tenant's backup lease (`holder`, `kind` = `backup` or `restore`, `until` on the database clock) and the backup gate every write of the tenant locks first (see "Unit of work and the backup gate"), and the in-flight marks of messages whose writes span several transactions (`inflight_message_ids`, `inflight_untils`). Every write MERGEs it, so a tenant's first write creates it. It is neither exported nor restored |
| `ProcessedMessage` node | The processed-message marker: one per message a consumer group processed, identified by (`tenant_id`, `group`, `message_id`) and, when the message carries the producer's outbox entry id, also by (`tenant_id`, `group`, `outbox_entry_id`). Carries `processed_at` (the database clock). Written in the transaction that writes the message's data; deleted by the marker sweeper once older than the retention |

No relationship joins nodes of two tenants.

#### Tenant

Every node carries `tenant_id`, and every statement catalog runs against a tenant's data names `tenant_id: $tenant_id` in every label-qualified node pattern, nodes reached through a relationship included.
Statements run through `TenantRunner` (`adapters/neo4j/tenant.go`), which binds `$tenant_id` to its tenant on every statement, refuses an empty tenant, and refuses a statement whose parameters already set `tenant_id`; a repository on a transaction bound to one tenant refuses a call for another (`requireTenant`).
`TestCypherCarriesTheTenant` (`adapters/neo4j/tenant_guard_test.go`) fails any statement in the adapter's non-test files with a label-qualified node pattern that lacks `tenant_id: $tenant_id`; the startup migration (`migrate.go`), the schema DDL (`schema.go`), the marker sweeper's tenant list (`marker_sweeper.go`), the contract history sweeper's tenant list (`contract_history_tenants.go`) and the tenant list of the backup loop and of the live folder's start-up rewrite (`tenants.go`) are the paths it exempts, because they act on every tenant.
A two-tenant integration test proves that every repository method of tenant A reads and writes only tenant A's nodes.

Where a tenant comes from:

| Entry | Tenant |
|---|---|
| `release.promoted:v1` | The envelope's `tenant_id`, which release-controller sets. A message without one is permanent (dead-lettered) |
| `heal.triggered:v1` | The envelope's `tenant_id`, the tenant remediation stored the trigger under. A message without one is permanent |
| `fix.pr_opened:v1`, `fix.pr_closed:v1` | The entry's `tenant_id` field, stamped by agent-remediation's outbox publisher. A message without one is permanent |
| gRPC | The tenant `identity.UnaryServerInterceptor()` places on the request context (`default`); a handler finds no tenant on its context only through a wiring fault, and answers `INTERNAL` |
| Startup migration, marker sweeper, contract history sweeper, the backup schedule's tenant list, the live folder's start-up rewrite | Every tenant (system paths); a sweeper then sweeps, the backup backs up and the rewrite rewrites each tenant in a transaction of its own under that tenant |

The tenant list (`GraphTenants`, `adapters/neo4j/tenants.go`) is the distinct `tenant_id` of the `:Meta` nodes: every write MERGEs its tenant's backup lease node, a `:Meta`, so every tenant catalog has written for is listed.

#### Schema (constraints + indexes)

`InitSchema` (`adapters/neo4j/migrate.go`) brings the graph to the catalog's shape and then applies the schema (`adapters/neo4j/schema.go`), before any consumer or the gRPC server begins serving, while readiness is false; a failure aborts startup.
The schema is derived from `catalog/service/graphbackup/graphschema`, the one table of labels, identity properties and relationship types that the DDL, the backup, the restore and the Cypher guard read.
Every object leads with `tenant_id`:

| Object | Type | Backs |
|---|---|---|
| `node_unique` | constraint, `:Node(tenant_id, unique_id)` unique | The swap's and the versions group's `MERGE (:Node {tenant_id, unique_id})`; two concurrent promotions cannot create two nodes of one identity. |
| `node_project_fqn` | index, `:Node(tenant_id, project_name, schema_name, table_name)` | `GetNode`'s fully-qualified lookup. |
| `meta_key_unique` | constraint, `:Meta(tenant_id, key)` unique | The `MERGE` of the tenant's `current_release` and `backup` nodes, so two writes arriving together on an empty graph cannot create two. |
| `node_version_unique` | constraint, `:NodeVersion(tenant_id, unique_id, content_hash)` unique | Makes a code version's identity its (node, code) pair, so a redelivered release MERGEs onto the version it already wrote. |
| `node_version_uid` | index, `:NodeVersion(tenant_id, unique_id)` | History reads that start from a node's `unique_id`. |
| `code_unit_unique` | constraint, `:CodeUnit(tenant_id, unit_id)` unique | The `MERGE (:CodeUnit)` during version ingestion. |
| `code_unit_version_unique` | constraint, `:CodeUnitVersion(tenant_id, unit_id, checksum)` unique | The same identity guarantee for a shared-code unit's source state. |
| `code_unit_version_unit_id` | index, `:CodeUnitVersion(tenant_id, unit_id)` | The `unit_id` lookups `GetCodeUnitVersions` issues (`UnitVersions` and the node-selector path's batched round trip); the identity constraint covers only the full `(unit_id, checksum)` pair. |
| `failure_precedent_unique` | constraint, `:FailurePrecedent(tenant_id, release_id, node_id)` unique | A failure precedent's identity, matching the classifier's dedup key, so a redelivered `heal.triggered:v1` MERGEs onto the row it already wrote. |
| `failure_precedent_node_id` | index, `:FailurePrecedent(tenant_id, node_id)` | `[:RESOLVED_BY]` linking from both directions: the versions consumer's forward-link and the failure precedents consumer's back-link. |
| `failure_precedent_category_reason` | index, `:FailurePrecedent(tenant_id, category, reason)` | `GetPrecedents`' lookup when no signature is given, which filters on the `:FailurePrecedent`'s own properties. |
| `error_signature_unique` | constraint, `:ErrorSignature(tenant_id, signature)` unique | The hub's MERGE key, and `GetPrecedents`' signature lookup. |
| `error_signature_category_reason` | index, `:ErrorSignature(tenant_id, category, reason)` | Direct lookups of a hub's first-seen category and reason. No read path uses it; the hubs are few, so it costs little. |
| `fix_unique` | constraint, `:Fix(tenant_id, fix_id)` unique | A fix's identity, so a redelivered `fix.pr_opened:v1` MERGEs onto the row it already wrote. |
| `pull_request_project_unique` | constraint, `:PullRequest(tenant_id, fix_id, project)` unique | One PR node per (fix, project). |
| `processed_message_unique` | constraint, `:ProcessedMessage(tenant_id, group, message_id)` unique | The marker's identity: a second marker of one message of one group fails to commit. |
| `processed_message_outbox_unique` | constraint, `:ProcessedMessage(tenant_id, group, outbox_entry_id)` unique | The marker's second key: a producer's outbox row re-sent under a new stream message id is the same message. |
| `contract_version_unique` | constraint, `:ContractVersion(tenant_id, unique_id, contract_hash)` unique | A stored contract's identity, so a redelivered promotion, or the same contract promoted again, MERGEs onto the version that exists. |
| `contract_version_uid` | index, `:ContractVersion(tenant_id, unique_id)` | The contract reads that start from a node's `unique_id`; the identity constraint covers only the full `(unique_id, contract_hash)` pair. |

Each uniqueness constraint owns a range index of its name, so `SHOW INDEXES` lists 19 range indexes beside Neo4j's two LOOKUP indexes.
A uniqueness constraint ignores a node that lacks one of its properties, and Neo4j Community has no property-existence constraint, so the code that writes a node, held to it by the Cypher guard, keeps `tenant_id` present.
After creating the objects, `InitSchema` waits until every index is online (`CALL db.awaitIndexes(300)`), so the first message never runs against an index still being built.

#### Startup migration

`InitSchema` runs these steps in order, on one write session, each statement in its own auto-commit transaction; none takes a tenant's backup gate; the batched steps commit every 1000 rows (`CALL { … } IN TRANSACTIONS`).
Every step acts only on what is not in the catalog's shape yet, so a second run changes nothing and a run a crash stopped resumes at the next start.
Each step logs `Neo4j startup migration step done` with its non-zero counters, and the run ends with `Neo4j startup migration finished`.

Catalog pods that start together, as in a rolling restart with several replicas, run the migration at once and can deadlock on each other's schema locks (`Neo.TransientError.Transaction.DeadlockDetected`).
`InitSchema` retries the whole migration when a step fails with an error the Neo4j driver treats as retryable, up to 5 attempts one second apart, logging `Neo4j startup migration collided with another catalog's; retrying`; every step is idempotent, so a retry finishes what the other pod left.
Any other error fails at once.
Step 4 only fills a missing watermark, so a backup that captured a node before step 4 ran is repaired at the next start.

The migration's tests need DDL, so they run against their own throwaway Neo4j (`ownNeo4j` in `adapters/neo4j`, a `neo4j:5.26.28-community` container started with testcontainers once per package run and emptied for each test).
Every other catalog test runs against the docker-compose Neo4j, on the schema `InitSchema` builds.

1. `DETACH DELETE` every `:Run` (with its `:EXECUTES`) and every `:TopologyRoot`.
2. Relabel every `:Table` as `:Node`, keeping its properties and relationships.
3. Set `tenant_id = 'default'` on every node of a `graphschema` label that has none.
4. On every `:Node` and `:CodeUnit` with no `code_version_promotion_seq`, or still carrying `code_version_promoted_at`, set `code_version_promotion_seq` to the `promotion_seq` of its tenant's `current_release` (keeping a seq it already has) and remove `code_version_promoted_at`.
   A promotion newer than the live one then moves `:CURRENT`, and a redelivered older one cannot.
5. Drop every uniqueness constraint and every range index that backs no constraint whose properties lack `tenant_id` or whose label is `:Table` or `:Run`, whatever its name: `CREATE … IF NOT EXISTS` keeps an object of the same name whatever its definition, so an object under a current name with another definition must go first.
   LOOKUP indexes and every other index type stay.
6. Create the schema above and wait until every index is online.
7. Delete the outgoing `:DEPENDS_ON` of every retired `:Node`.

The restore of a backup runs the same migration once it has loaded (see "Restore"), so a backup an older schema wrote is brought to the current shape.

### Postgres

catalog keeps no Postgres database and opens no Postgres connection: the processed-message markers are `:ProcessedMessage` nodes in Neo4j.
Nothing provisions a database for it (`db/migration/README.md`; `TestProvisioning_ListsExactlyTheComponentsThatKeepPostgres` in `pkg/deploycheck` holds every provisioning site to the list of components that keep Postgres), and the chart's `allow-postgresql` NetworkPolicy does not admit catalog, an edge `scripts/install-test/assert-netpol-reachability.py` checks stays closed.

### Object storage

catalog owns the prefix `tenants/<tenant>/backups/catalog/` of the bucket: the backups of each tenant's graph, one object per backup, named by the UTC second it was taken (`tenants/<tenant>/backups/catalog/20060102T150405Z.jsonl.gz`).
The layout belongs to the backup store adapter (`catalog/adapters/s3/backup_key.go`): the backup service and `catalog-backup` locate a key's tenant through the port (`BackupKeys.Locate`) and never parse one.
A tenant id that is empty, `.` or `..`, or holds a `/`, names no prefix (`ErrInvalidTenant`).
It also owns `tenants/<tenant>/contracts/live/`, the tenant's live contracts folder: one published contract per live node that has one (a dbt model, seed or snapshot, an ephemeral model aside, or a Python node) and the folder's index (see "The live contracts folder").
It reads the rest of what it uses and owns none of it (see "S3" under "Outbound Interfaces").

### Adapter-replaceable ports

The domain repository ports the handlers write through live in `catalog/domain/repository/port.go`.
Every method takes the tenant after the context:

| Port | Storage adapter |
|---|---|
| `ReleasePromotionRepository` (`PromoteRelease`, the topology swap) | Neo4j, on the unit of work's transaction (`releasePromotionRepository`) |
| `CodeVersionRepository` (`WriteBatch`, one batch of a release's code versions) | Neo4j, on the unit of work's transaction (`codeVersionRepository`) |
| `CaseBaseRepository` (`RecordFailurePrecedent`, `RecordFix`, `RecordPullRequestOutcome`) | Neo4j, on the unit of work's transaction (`caseBaseRepository`) |
| `ContractRepository` (`ReadStates`, `Write`, `RecordLiveFolder`: a promotion's contract versions and the live folder's watermark) | Neo4j, on the unit of work's transaction (`contractVersionRepository`) |

The handlers reach them only through the unit of work: `uow.UnitOfWork` (`catalog/service/uow/uow.go`) declares `Processed`, `Write` and the `Tx` whose `Topology()`, `CodeVersions()`, `CaseBase()` and `Contracts()` return the repositories bound to the open transaction; its implementation is `catalog/adapters/neo4j/unit_of_work.go`.

Technical collaborators that are not domain concepts live in `catalog/service/ports/`:
- `CodeBundleReader` (S3 adapter, `adapters/s3`) reads a release's code-bundle document and returns it decoded, surfacing `ErrBundleNotFound` for an absent object, `ErrBundleMalformed` for one that cannot be interpreted and `ErrBundleTooLarge` for one above the size cap, so the handler — not the adapter — decides which failures are retryable.
- `TopologyArtifactReader` (S3 adapter) loads a promotion's topology artifact, verified against the SHA-256 the promotion carried, surfacing `ErrTopologyArtifactNotFound` for an absent object and `ErrTopologyArtifactCorrupt` for one that fails the checksum, decode or size check.
- `BackupStore` (S3 adapter, `adapters/s3/backup_store.go`) speaks records, never bytes.
  `Open` starts a tenant's backup (with a progress callback the sink calls after each write to the object store) and returns a `BackupSink`: the `RecordWriter` (header, nodes, relationships), `Close`, which completes the backup and returns the size the store keeps, and `Abort`, which discards it.
  `OpenRead` returns a `BackupSource`, the `RecordReader` of a stored backup plus `Close`; `Validate` reads a whole backup and returns its header when a restore of the tenant can load it exactly; `List` returns the tenant's backups newest first, each with its key, tenant, the time it was taken, its size and its modification time; `Delete` deletes one.
  The embedded `BackupKeys` locates a key's tenant and time (`Locate`) and checks a tenant id (`CheckTenant`) without reaching the store, so `catalog-backup` checks its arguments before it connects.
  The port's errors are `ErrBackupNotFound`, `ErrNotABackupKey`, `ErrInvalidTenant` and `ErrExportClosed` (a record or a `Close` after the sink was completed or aborted).
  The adapter composes the objectstore roles with gzip and the backup file's codec (`catalog/serialization/backupfile`), owns the content type, the `.jsonl.gz` suffix and the key layout, translates `objectstore.ErrNotFound`, `ErrWriterClosed` and `ErrInvalidRef` into the port's errors, and reads, lists and deletes only keys of the backup layout, so retention can never touch another object.
  `TestCatalogServiceAndDomainDoNotOwnTheBackupFormat` (`pkg/streams`) fails a file under `catalog/service` or `catalog/domain` that imports `compress/*`, catalog's serialization packages or its adapters, and one of the backup's own packages that imports `encoding/json`.
- `BackupLease` (Neo4j adapter, `adapters/neo4j/lease.go`) takes, renews and releases a tenant's backup lease (`Acquire`, `Renew`, `Release`; `ErrLeaseHeld`, `ErrLeaseLost`).
- `GraphSaver` / `GraphLoader` (Neo4j adapters, `adapters/neo4j/graph_saver.go`, `graph_loader.go`) stream a tenant's graph out as records (`Save`) and load records into a wiped tenant (`Wipe`, `Load`), through the `RecordWriter` / `RecordReader` ports; the backup store's sink and source implement them over the backup file's writer and reader (`catalog/serialization/backupfile`), whose `var _` assertions sit in `adapters/s3`.
- `GraphTenants` (Neo4j adapter, `adapters/neo4j/tenants.go`) lists the tenants.
- `ContractBundleReader` (S3 adapter, `adapters/s3/contract_bundle_reader.go`) reads a promotion's contract bundle through `pkg/contractbundle.Decode`, verified against the SHA-256 the promotion carried, and returns its contracts sorted by unique id with its tenant, release and `continuo_contracts`.
  A missing object is `ErrContractBundleNotFound` (retried); a URI that names no object, an oversized object, a checksum mismatch, an undecodable or unsupported document, a document with no `tenant_id`, and a contract with an empty hash or whose document's `id` is not the unique id the bundle keys it by are `ErrContractBundleInvalid` (permanent); any other error keeps its cause, so an outage is recognised.
- `LiveContractsStore` (S3 adapter, `adapters/s3/live_contracts_store.go`) puts and deletes a tenant's published contract files and reads and puts the folder's index; `PublishedRenderer` (`adapters/serialization`, `ODCSYAML`) renders a published contract as YAML, the same document always to the same bytes (ODCS's own order for the top-level keys, a fixed order for the keys catalog writes, the rest sorted).
- `LiveFolderLease` and `LiveFolderState` (Neo4j adapter, `adapters/neo4j/live_folder_lease.go`) take, renew and release the tenant's live-folder lease and read the folder's watermark and settings fingerprint (`RecordSettings` stores the fingerprint behind the backup gate).
  `Acquire` takes the backup gate first and refuses (the lease is not taken, no live-folder node is created, an INFO line is logged) while a backup or a restore holds the tenant's lease, so a restore between its wipe and its load never meets a live-folder node it did not write; `Renew` and `Release` lock only the live-folder node.
- `ContractMetrics` (`adapters/metrics/contract_metrics.go`) counts the stored contracts written and the live folder's writes, and times the group's two steps.
- `BackupMetrics` (`adapters/metrics/backup_metrics.go`) observes each backup.
  `NopBackupMetrics`, in the same package, drops the observations of a process that ends with its backup (`catalog-backup`).
- `BackupFreshness` (implemented by the service layer in `service/backup/freshness.go`, consumed by the metrics adapter) returns the oldest of the tenants' newest stored backups (the zero time for a tenant with none, unknown without a tenant).
  The last-success gauge of `BackupMetrics` reads it.
- `BackupScheduleParser` (cron adapter, `adapters/cron/backup_schedule.go`) reads a backup schedule: UTC only, five cron fields or an `@` descriptor, no `CRON_TZ=` or `TZ=` prefix, an `@every` of at least a minute, and a date that exists.
  The configuration check and the scheduler both read a schedule through it, so a schedule the configuration accepts is one the scheduler runs.

The S3 adapters depend on the narrowest `pkg/objectstore` roles they use — the readers on `objectstore.Reader`, the backup store on `StreamWriter`, `StreamReader`, `Lister` and `Deleter` — and receive the one client `main` builds.
Each parses a URI once with `objectstore.ParseRef`: a URI that names no object is `ErrBundleMalformed` for the bundle reader and `ErrTopologyArtifactCorrupt` for the artifact reader, both permanent.

Read-side ports are defined where they are consumed and are not promoted into `domain/repository/`: `CodeVersionReader`, `PrecedentReader` and `ContractReader` (`Current`, `History`, `ByVersion`, `Live`, `LatestPromotionSeq`, implemented by `adapters/neo4j/contract_query_repository.go` and read by both the contract query service and the live folder) in `service/queries/`; and the adapter-internal `NodeReader` (`GetNode`, `GetNodeLocation`), `CodeVersionHistoryReader`, `PrecedentHistoryReader` and `ContractHistoryReader` seams in `adapters/grpc/handlers.go`.
Every read method takes the tenant after the context.

### Unit of work and the backup gate

One `unitOfWork` instance (`neo4jinfra.NewUnitOfWork`) serves every consumer; it holds no per-message state.
A message names its marker by `uow.Marker{TenantID, Group, MessageID, OutboxEntryID}`.

- `Processed(marker)` reads, in a read transaction, whether the group's marker exists by message id or, when the message carries one, by outbox entry id.
  It takes no gate, so it answers while a backup or a restore holds the tenant's lease.
  A handler calls it first and acknowledges a processed message without reading object storage.
- `Write(marker, final, fn)` runs one explicit write transaction bound to the marker's tenant, with no driver retries (the consumer redelivers a message whose write failed):
  1. Lock the tenant's backup gate: `MERGE (m:Meta {tenant_id, key:'backup'}) SET m._lock = true RETURN <lease held>`.
     Setting the property takes the node's exclusive lock until the transaction ends, so a tenant's writes run one at a time.
  2. A held lease (its `until` lies ahead of `datetime()`) rolls back and returns `uow.ErrWritesPaused`.
  3. Re-check the marker; a found marker (another delivery committed it meanwhile) skips `fn`, removes the message's id from the in-flight list (a delivery that died between batches under that id leaves it there), and commits.
  4. Run `fn` on the transaction (`Tx`); an error rolls everything back and is returned as it is.
  5. When `final`, `CREATE` the marker and remove the message's id from the in-flight list; when not final, add the message's mark to the list (once), drop the marks that have lapsed, and set the mark's lapse time to `datetime()` plus 2 minutes (`uow.InFlightTTL`, see below).
  6. Remove `_lock` (the property never persists) and commit.

Because the gate is the first lock every write transaction takes, it cannot deadlock with a lock taken after it, such as the swap's lock on `current_release`.
Two pods racing on one message serialise on the gate: the loser waits until the winner commits, then finds the winner's marker and skips `fn`, so a message's effect lands once; the marker's uniqueness constraints are a second line of defence.
`neo4jinfra.IsUnavailable` reports `ErrWritesPaused` as an outage, so the consumer pauses and retries the message and writes no dead letter.

The backup lease lives on the same node (`holder`, `kind`, `until`, on the database clock).
`Acquire` takes the gate's lock, so it waits for the tenant's in-flight writes to commit, refuses a live lease whoever holds it (`ErrLeaseHeld`) and takes over an expired one; `Renew` extends only a live lease of the same holder (`ErrLeaseLost` otherwise: once a lease lapsed, writes may have landed since); `Release` ends the holder's lease, live or expired, and leaves another holder's alone.
Every write that locks the node after a lease is taken sees it held.

**In-flight marks.**
A message whose writes span several transactions (the versions group writes a release's code versions in batches of 100 nodes, with the marker in the last; the contracts group writes a promotion's contract versions in one transaction, rewrites the live folder, and records the marker in a second) marks itself on the lease node while it is between two of them.
A handler whose work between two writes can outlast the mark's 2 minutes writes again, not final, to keep it live: the contracts group renews its mark every 30 s (a quarter of `uow.InFlightTTL`) while the live rewrite runs.
A mark names a consumer group and a message id together, because the topology, versions and contracts groups read one `release.promoted:v1` message under one id and each finishes it on its own.
`inflight_message_ids` lists the marks and `inflight_untils` lists, in the same order, the time each lapses, 2 minutes after that message's last non-final batch, so a message's mark lapses on its own clock whatever other messages write.
A mark is live while its lapse time lies ahead of `datetime()`.
A message's final write, or a write that finds its marker, removes that group's mark, and the properties go with the last one; a non-final write also drops the marks that have lapsed.
A backup's `Acquire` returns `ports.ErrWritesInFlight` and takes nothing while any mark is live, and removes the marks that have lapsed when it takes the lease, so a handler that died mid-message holds a backup back for at most 2 minutes; a restore's `Acquire` ignores the marks.
A write never waits for a mark.
The versions and contracts handlers also ask `UnitOfWork.WritesPaused` (a read of the lease node, no gate) before they read object storage, and return `uow.ErrWritesPaused` without downloading the code or contract bundle while a lease is held.

## Background loops

Goroutines started in `main.go` run for the process lifetime; each is tracked by the lifecycle manager, so shutdown waits for it:
- **Stream consumers** — one per consumer group (see "Redis consumers").
- **Marker sweeper** (`adapters/neo4j/marker_sweeper.go`, run by `pkg/retention.Sweeper` as the single target `processed_messages`, every `RETENTION_SWEEP_INTERVAL_MINUTES`, default 60) — deletes `:ProcessedMessage` markers older than the retention: `RETENTION_DAYS` (default 7), raised to the 30-day replay horizon (`model.ReplayHorizon`) when shorter, so a message the streams can still redeliver always finds its marker.
  Cutoffs use the database clock.
  A pass lists, in one cross-tenant read, the tenants that hold an expired marker, then sweeps each in a write transaction of its own that takes the tenant's backup gate first: a tenant whose lease is held is skipped, and the sweep waits for the tenant's in-flight writes.
  The batch limit counts every tenant of the pass together; the runner repeats passes until one deletes fewer than the limit.
  A tenant whose sweep fails is logged and does not stop the others, and the pass returns what it deleted; that tenant is skipped for the rest of the sweep, so it logs once per sweep: the runner calls the pruner's `AfterSweep` when a sweep ends (a pass that deletes fewer than the limit, a failed pass, or the last batch its cap allows), which forgets the failed tenants and is tried again in the next; a pass a shutdown cancels returns the context's error and logs no error.
  `pkg/retention` holds no database code, so catalog links no SQL driver (`TestMain_LinksNoSQLDriver` reads the `go list -deps` closure).
- **Backup scheduler** (`service/backup/scheduler.go`), only while `CATALOG_BACKUP_ENABLED` is true — backs up every tenant at each slot of `CATALOG_BACKUP_SCHEDULE` (see "Backup: the scheduled backup and the restore").
- **Contract history sweeper** (`adapters/neo4j/contract_history_sweeper.go`, run by a second `pkg/retention.Sweeper` as the target `contract_history`, every `RETENTION_SWEEP_INTERVAL_MINUTES`), only while `CONTRACT_HISTORY_RETENTION_DAYS` is above 0 — deletes the contract history older than that many days (see "Contract history retention").
- **Live folder start-up rewrite** (`LiveFolder.RefreshAtStart`) — once at start, rewrites every file of each tenant whose live folder was written with other publishing settings, without holding readiness back; a pass that fails is logged and tried again every minute until one succeeds or shutdown (see "The live contracts folder").

## Inbound Interfaces

### Redis consumers

| Stream | Group | Handler |
|---|---|---|
| `release.promoted:v1` | `catalog-release-topology` | `ReleasePromotedHandler` — loads and verifies the promoted topology artifact and swaps the tenant's topology via `ReleasePromotionRepository.PromoteRelease` only when the promotion's `promotion_seq` is higher than the tenant's live one: retires the nodes the release drops, refreshes every node of the release (`content_hash` included, changed or not), rebuilds `:DEPENDS_ON` and records the promotion on the tenant's `current_release`; publishes no event |
| `release.promoted:v1` | `catalog-release-versions` | `ReleasePromotedVersionsHandler` — reads the release's code-bundle document and topology artifact from S3 and records the `:NodeVersion` / `:CodeUnitVersion` history behind the topology via `CodeVersionRepository.WriteBatch`, in batches; creates inactive a node the swap has not written yet; publishes no event |
| `release.promoted:v1` | `catalog-release-contracts` | `ReleasePromotedContractsHandler` — reads the release's contract bundle from S3, verified against `contract_bundle_sha256`, records each node's `:ContractVersion`, `:CONTRACT_PROMOTED` edge and `:CURRENT_CONTRACT` pointer via `ContractRepository.Write` in one transaction, rewrites the tenant's live contracts folder, then records the folder's watermark and the marker in a second transaction; creates inactive a node the swap has not written yet; stores nothing for a node a newer promotion already reached; publishes no event |
| `heal.triggered:v1` | `catalog-heal-triggered-failure-precedents` | `HealTriggeredFailurePrecedentsHandler` — one message per rejected release and round carries every failing node the classifier recorded; records each node the trigger does not mark `unfixable` as a `:FailurePrecedent`, linking its `:ErrorSignature` hub, anchoring `[:FAILED]` to the node's `:Node` when one exists, and back-linking `[:RESOLVED_BY]` to an already-promoted version when the fix landed first; publishes no event |
| `fix.pr_opened:v1` | `catalog-fix-pr-opened-fixes` | `PrOpenedFixesHandler` — records each opened fix PR as a `:Fix` and links it via `[:PROPOSED]` from the `:FailurePrecedent` of every node in `resolved_node_ids` (falling back to `node_id` when the payload carries none), MERGing a stub `:FailurePrecedent` first when the PR arrives ahead of a failure precedent; publishes no event |
| `fix.pr_closed:v1` | `catalog-fix-pr-closed-provenance` | `PrClosedProvenanceHandler` — stamps a fix PR's terminal `pr_state`/`closed_at` on its `:PullRequest`, and on a **merged** outcome draws the case-base provenance edges: `[:RESOLVED_BY {amended, project}]` from every resolved node's `:FailurePrecedent` to the shared `:Fix`, and `[:EDITED {path, amended, diff, project}]` from that `:Fix` to each edit's `:Node` (skipped when the `:Node` is absent). A **rejected** outcome updates only the terminal state. Publishes no event |

Each consumer is wired as a `parser → handler` binding under `adapters/redis/`: the parser extracts and validates the message's tenant and scalar fields defensively and returns an `events.ErrPermanent`-wrapped error on any malformed field (missing tenant, missing/non-string value, bad UUID, or cross-field rule violation), which the stream consumer writes to `consumer.dead_letter:v1` (producer `catalog`, `failure_kind=permanent`) and then acknowledges, so a single message that keeps failing cannot crash-loop the process and is not lost.
A message without a tenant is refused before its payload is decoded, so nothing is ever written under no tenant.
Each binding passes the outbox entry id the message carries (`outbox_entry_id`) to its handler for the marker.

Every handler runs a message in the same order: (1) `Processed` — a found marker acknowledges the message without reading object storage; (2) read what the message needs from object storage, outside any transaction; (3) one `Write` that writes the data and records the marker.
The versions group writes in batches of 100 nodes (`VersionsBatchSize`), one `Write` each, and records the marker in the last batch's transaction; a failure between batches leaves no marker, and the redelivery writes every batch again, each `MERGE` finding what an earlier delivery wrote.
The contracts group writes the contract versions in one `Write` (not final), rewrites the live folder in object storage, and records the folder's watermark and the marker in a second `Write` (final); a failure after the first leaves no marker, and the redelivery plans against what the first wrote, recording no change twice, and rewrites the folder again.
A `Write` that returns without running its function means another delivery recorded the marker meanwhile, and the message is acknowledged.

| Crash or condition | Result |
|---|---|
| Before the transaction commits | Nothing written; the message is redelivered and processed again |
| After the commit, before `XACK` | Redelivery finds the marker; acknowledged without reading object storage |
| Versions group, after batch k of n | Redelivery writes every batch again, and each `MERGE` finds what it wrote; the marker commits with batch n |
| Contracts group, after transaction A (the versions), before transaction B (the marker) | Redelivery finds the node states transaction A wrote: every node reads as unchanged, so no edge, pointer or version is written twice; the live folder is rewritten (or found already written) and transaction B commits the marker |
| Neo4j unreachable | `neo4jinfra.IsUnavailable` classifies it as infrastructure: the consumer pauses, no dead letter |
| A backup or a restore holds the tenant's lease | `ErrWritesPaused`, classified the same way: the consumer pauses and the write lands once the lease ends |

**Deadlines, outages and redelivery.**
Every catalog consumer is named `catalog` as the producer of its dead letters and runs its handler under a deadline.
`release_promoted`, `release_promoted_versions` and `release_promoted_contracts` allow 5 minutes, because one message writes a whole release into Neo4j (and, for the contracts group, rewrites the live folder, 16 writes at a time); their reclaim idle gate is 6 minutes.
`pkg/redis` derives the gate from the handler deadline (the deadline plus one minute).
A message the consumer has in hand, including one waiting behind slower messages of its batch, never reaches it, because the consumer re-claims those every 5 s; another replica takes over a message left pending by a crashed, stopped or stuck consumer only once it has been idle that long.
The three remediation case-base consumers use the 30 s default deadline and so a 90 s idle gate.
Each consumer registers `neo4jinfra.IsUnavailable` as an infrastructure classifier: a Neo4j connectivity error, the `DatabaseUnavailable` server code, a transaction whose driver retries ran out on either, and `uow.ErrWritesPaused` pause the consumer (1 s doubling to 60 s, `continuo_consumer_infra_pauses_total`) and re-run the same message when Neo4j answers or the lease ends, without counting a delivery.
A message that fails with any other non-permanent error stays pending and is dead-lettered (`failure_kind=transient_exhausted`) when its fifth delivery fails.
A handler that runs out its deadline counts as a failed delivery.
See `docs/arch/05-error-classification.md`.

The `streams-init` step creates every consumer group catalog reads (catalog creates none); a group it creates starts at the beginning of its stream (`XGROUP CREATE … 0 MKSTREAM`) and replays the stream's retained history; the markers and the idempotent writes absorb a replay, and a replayed message without a tenant is dead-lettered.

### gRPC server — `catalog.v1.CatalogQuery` (port 50052)

The server chains `identity.UnaryServerInterceptor()` (which places the caller's identity and the `default` tenant on the context) before the logging interceptor.
Every RPC first reads the tenant from its context and answers `INTERNAL` ("the request carries no tenant") when there is none, before any validation or read; every read then reaches only that tenant's nodes.
All three copies of `catalog.proto` (catalog, ui, cli) are byte-identical, which `make guards` checks.

| Method | Description |
|---|---|
| `GetNode` | Returns per-node topology metadata — `node_type`, `test_count`, `test_count_known`, `inactive` — for a single `:Node` addressed by `(project_name, schema_name, table_name)`. By default only a live `:Node` matches; with `include_inactive` a retired node is also returned (a live match wins when both exist, then the most recently retired), and the response's `inactive` flag says which was found. `test_count_known` is `false` when the node predates `test_count` capture (the property is unset on the `:Node`). Only a known, positive `test_count` is runnable for a `test` operation: an unset count and a known zero both gate (both single-node and whole-schedule test runs enforce this identically). Backs the UI's decision on whether to offer a single-node `test` operation — it offers `test` only when `test_count_known` and `test_count > 0`. Returns `NOT_FOUND` for an unknown node, and for a retired one unless `include_inactive` is set. Not cached — it is a single-row lookup and `test_count` can change on the next release promotion. |
| `GetNodeLocation` | Returns where a node's source lives — `file_path` (dbt `original_file_path`, project-relative; `""` if not captured) and `project_name` — for a single live `:Node` addressed by `unique_id`. Returns `NOT_FOUND` for an unknown or retired `unique_id`. Not cached — a single-row property lookup. |
| `GetNodeVersions` | Returns a node's recorded code-version history, newest first (ordered by `promoted_at` — when each version's code was *first promoted*; a revert that re-points the running code at an existing version does not move it in this ordering, only `is_current` moves). `limit` <= 0 defaults to 20, clamped to a max of 200. `include_code` (default `false`) controls whether `raw_code`/`compiled_code` are fetched from Neo4j at all — a single version's `compiled_code` can run to 256 KiB, so a caller that only needs hashes/provenance leaves it unset. `current_only`, when `true`, returns only the version marked `is_current` — the code the node runs *now* — as a 0-or-1-element list, ignoring `limit`; revert-safe where the default newest-first ordering is not. Returns `NOT_FOUND` for an unknown `unique_id`; a known node with no recorded history (or, under `current_only`, no current version) returns an empty `versions` list. A retired node lists every version it recorded, none `is_current`, and returns an empty list under `current_only`. |
| `GetNodeVersionDiff` | Renders a server-side diff between two named versions of one node, addressed by `from_seq`/`to_seq` (`version_seq` — a stable per-node addressing handle, not a chronological ordering; neither is required to be the newer of the pair). Returns `NOT_FOUND` for an unknown `unique_id`, or for a `from_seq`/`to_seq` that node has no recorded version for. |
| `GetUpstreamChanges` | Returns the node's transitive ancestors' most recent code change, most-recently-changed first, ranked by each ancestor's **effective** last-change time (see below — this is what makes a revert report correctly). Only the live topology is walked: every node of the path, the start node included, must be live, so a retired node has no ancestors. Capped at the 5 most-recently-changed ancestors, and each diff independently capped at 8 KiB with `truncated` set on the diffs that were cut — both caps are contract (prompt-size stability for consumers), not tuning; the ancestor cap is applied in Neo4j before any version body is fetched, so a wide topology cannot pull tens of MiB of code just to discard most of it. `depth` <= 0 defaults to 3 hops server-side; any value above 10 is rejected as `INVALID_ARGUMENT`. `since`, an optional RFC3339 timestamp, excludes ancestors whose effective last-change time predates it. Returns `NOT_FOUND` for an unknown `unique_id`; a node with no changed ancestors (or none surviving the `since` filter) returns an empty `changes` list. |
| `GetCodeUnitVersions` | Returns a shared-code unit's version chain, newest first. Exactly one of `unit_id`/`unique_id` must be set: `unit_id` queries one unit's chain directly; `unique_id` resolves the node's current units first (via its live `:Node`'s `:CURRENT` `:NodeVersion`'s `:USES_CODE` edges) and, in one batched round trip, returns each of their chains concatenated in resolution order. `limit` <= 0 defaults to 20, clamped to a max of 200. Returns `NOT_FOUND` for an unknown `unit_id` or an unknown node `unique_id`; a known unit with no recorded history, a known node whose current version uses no shared code, and a retired node return an empty `versions` list. |
| `GetNodeDataContract` | Returns the contract a live node has now (`ContractVersionView`: `unique_id`, `version`, `contract_hash`, `release_id`, `promoted_at` RFC 3339, `content_hash`, `is_current`, `same_as_version`, `continuo_contracts`, `ontology_version`) for a node addressed by `unique_id`. With `include_document`, `document_yaml` holds the contract's published form as YAML (the stored form with its counted `version` and the `provenance` custom property, without a `servers` list); without it, `""`. A node with no current contract (none recorded, the node retired, or the node left out of the newest promotion the live folder recorded: see "Contract read paths") and an unknown `unique_id` are `NOT_FOUND`; an empty `unique_id` is `INVALID_ARGUMENT`. |
| `ListNodeDataContractVersions` | Lists a node's contract history, one row per promotion that changed its contract, newest first by the counter, without documents; `is_current` marks the version the node's pointer names. `limit` 0 returns every version and a negative `limit` is `INVALID_ARGUMENT`. A retired node, or a node left out of the newest promotion the live folder recorded, keeps its history, none of it current; a node with no history returns an empty list, never `NOT_FOUND`. |
| `GetNodeDataContractDiff` | Returns the fields at which two versions (`from_version`, `to_version`) of one node's stored contract differ, one `ContractFieldChange {path, before_json, after_json}` per changed path in a fixed order (object keys sorted, array elements by index, depth first; an added or removed object is one change). A version below 1 is `INVALID_ARGUMENT`; a version the node has no promotion edge for is `NOT_FOUND`; two equal versions return an empty list. |
| `GetPrecedents` | Returns the tenant's failure precedents matching an error `signature` — or, when `signature` is empty, a `(category, reason)` pair — resolved-first, then newest. Each entry carries the classified failure, the own-timeline version that resolved it (when one exists) with a server-rendered diff against the version it superseded (8 KiB cap, `truncated` flag), any fixes with a pull request (with each fix's live `pr_state`), and — for a failure precedent a merged PR resolved — `edited`, one entry per node the PR touched (which may be an upstream ancestor of the rejected node, live or retired), each carrying its own diff. `limit` <= 0 defaults to 5, clamped to a max of 20, applied before any code body is fetched. `include_code=false` keeps the failing and resolving code bodies off the wire (the diff is always present). No match is an empty list, never `NOT_FOUND` — a signature is a search key, and "no precedent" is a valid answer. Omitting both `signature` and a complete `(category, reason)` pair is `INVALID_ARGUMENT`. |

### Code-version read paths

`GetNodeVersions`, `GetNodeVersionDiff`, `GetUpstreamChanges`, and `GetCodeUnitVersions` (`catalog/service/queries/code_version_query_service.go`, backed by `catalog/adapters/neo4j/code_version_query_repository.go`) read the code-version graph described above.
Each method runs in one read transaction bound to the request's tenant.
A few contract points hold across all four:

- **Every read of `:CURRENT` from a `:Node` goes through a live node** (`coalesce(n.active, true)`): the `is_current` join of `NodeVersions` and `VersionsBySeq`, `CurrentNodeVersion`, `UnitsForNode`, the ancestor versions query and the precedent detail's `res_is_current`.
  A retired node keeps its `:CURRENT` edge as the record of its last version, but none of its versions is current, it has no current version and its current version uses no shared code.
- **Version rows are matched by `unique_id`, not walked.**
  The version rows themselves are matched by `(tenant_id, unique_id)` directly against `:NodeVersion` (the `node_version_uid` index backs this lookup), and the node's `:CURRENT` pointer is joined only to compute `is_current`.
  A node's versions carry no relationship between them, so a retired node still returns its full history.
- **`GetNodeVersions` orders by a version's own `promoted_at`, never `version_seq`.**
  `promoted_at` is when the release that *first* introduced that exact code was promoted; because a version node is immutable, this stamp never moves even when a later revert re-points `:CURRENT` back at it.
  `version_seq` is assigned `max+1` at ingestion time, so a late-arriving older release gets the *highest* seq — it is a stable per-node addressing handle (what `GetNodeVersionDiff`'s `from_seq`/`to_seq` address), not a chronological ordering.
- **`GetUpstreamChanges` ranks, filters, and reports on each ancestor's EFFECTIVE last-change time, not a version's own `promoted_at`.**
  Effective last-change = `max(the ancestor's newest :NodeVersion.promoted_at, its :CURRENT edge's own promoted_at)`.
  A revert re-points `:CURRENT` at an already-recorded, immutable version without changing that version's `promoted_at`; only the `:CURRENT` edge (stamped `{promoted_at, release_id}` by the write path) records when the revert itself happened.
  The reported diff's `To` is the version `:CURRENT` currently points to; `From` is the newest-by-`promoted_at` version other than that one — so a revert reports the actual B→A transition, not the two versions' original creation order.
- **`GetUpstreamChanges`'s ancestor cap is enforced before any version body is fetched.**
  The adapter ranks and `since`-filters ancestor ids using only cheap scalar properties, applies `LIMIT 5` in that same query, and only then issues a second query that fetches the two relevant versions' full bodies for the retained ids.
- **The 5-ancestor and 8 KiB-per-diff caps on `GetUpstreamChanges` are contract, not tuning.**
  agent-remediation's `upstream_changes` context step puts the result as the catalog caps it into the prompts of the types that list it (see `components/agent-remediation.md`), with no further client-side truncation; the `continuo` CLI's `node upstream-changes` command surfaces the same capped diffs to an operator or the LLM chat.
- **`GetNodeVersions.current_only=true` follows the live `:Node`'s `:CURRENT` edge** and returns at most one row — `limit` has no effect on it.
  A retired node is known but reports no current version: an empty list, not `NOT_FOUND`.
  This is the shape agent-remediation's diff steps need as their baseline: the code that runs *now*, not whatever sorts first by `promoted_at`.
- **`GetNodeVersions.include_code=false` keeps `raw_code`/`compiled_code` off the wire between Neo4j and catalog, not merely blank in the response** — the Cypher projection itself substitutes `''` for those two columns rather than fetching and discarding them.
- **Absence of history is a degraded answer, not an error.**
  A known node/unit with no recorded versions or a node with no changed ancestors returns an empty list with an OK status.
  Only an *unknown* `unique_id`/`unit_id` — neither a `:Node` (live or retired) nor a `:NodeVersion` of the tenant (nodes), or neither a `:CodeUnit` nor a `:CodeUnitVersion` (units) — is `NOT_FOUND`.
  `GetCodeUnitVersions`'s node-selector path uses `NodeVersions` as a pure existence probe when `UnitsForNode` comes back empty.
- **Stored code is already redacted.**
  The code a version holds was cleaned by `pkg/sanitize.Text` when it was written, so `GetNodeVersions`, `GetNodeVersionDiff` and `GetUpstreamChanges` (a diff is computed over the stored texts) and the precedents of `GetPrecedents` serve `[redacted:secret]`, `[redacted:key]` or `[redacted:email]` where a credential, a private key or an email address stood.
  agent-remediation's change-diff steps clean the candidate they compare against a catalog version the same way.
- **List limits clamp uniformly**: `limit` <= 0 defaults to 20; any value above 200 is clamped to 200 (`GetNodeVersions`, `GetCodeUnitVersions`).
- **`GetUpstreamChanges`'s `depth` is server-validated, not clamped**: <= 0 defaults to 3 hops; a value above 10 is rejected with `INVALID_ARGUMENT`.
- **`GetCodeUnitVersions`'s node-selector path resolves all of a node's units in one batched round trip** (`UnitVersionsBatch`, `UNWIND` over the resolved unit ids), in the same read transaction.

### Contract read paths

`GetNodeDataContract`, `ListNodeDataContractVersions` and `GetNodeDataContractDiff` (`catalog/service/queries/contract_query_service.go`, backed by `catalog/adapters/neo4j/contract_query_repository.go`) read the contract history graph, each in one read transaction bound to the request's tenant.

- **A node's history is its `:CONTRACT_PROMOTED` edges, ordered by the counter each carries, never by time.**
  The counter is assigned at promotion and never goes backwards.
  The current version is the edge whose counter the node's `:CURRENT_CONTRACT` pointer carries, so after a revert the first edge to the same stored contract is not current.
- **A node's pointer is current only while the node is live and its contract watermark is at or above the live folder's** (`coalesce(n.active, true) AND coalesce(n.contract_promotion_seq, 0) >= folder_seq`, where `folder_seq` is the `promotion_seq` of the tenant's `(:Meta {key:'contracts-live'})` node, 0 before the folder's first rewrite; `currentContractWhere` in `adapters/neo4j/contract_query_repository.go`).
  `Current` and the `is_current` mark of `History` and `ByVersion` apply it.
  Two kinds of node keep a pointer with no current contract, and none of their versions is current: a retired node, and a live node the newest recorded promotion did not carry (the node has no contract any more, for example because its dbt model lost its owner and the release leaves it out, so no bundle names it and its file has left the folder).
  The pointer stays as the record of the node's last contract.
  Once transaction B records a promotion, the watermark rule reads as "the newest recorded promotion carried the node's contract".
  It also covers a promotion whose bundle holds no contract at all.
  Until transaction B commits, the folder's watermark is still the earlier promotion's, so a node the earlier promotion carried keeps its contract.
- **The published form is rendered in the query service**, from the stored document: `contractversion.Published` sets `version` to the counter as text and appends the `provenance` custom property (`contractHash`, `contentHash`, `releaseId`, `promotionSeq`, `promotedAt`, `continuoContracts`, `ontologyVersion` when the version has one, `sourcePath`), and `GetNodeDataContract` passes no server, so the answer carries no `servers` list (that list names an install's warehouse, and the answer is the contract itself).
  `NewContractQueryService` takes `ONTOLOGY_BASE_URL`, so the document of `GetNodeDataContract` has the same absolute ontology links as the live folder's file.
  The version rows (`ContractVersionView`) carry `ontology_version`.
  The live folder's files are the same form with the install's `servers` entry, whose schema is the node's declared schema.
- **A number of a stored contract keeps its text.**
  The contract bundle reader (`adapters/s3/contract_bundle_reader.go`) and the graph read of a stored document (`decodeDocument` in `adapters/neo4j/contract_document.go`) decode with `json.Decoder.UseNumber`, so a number is a `json.Number` holding the text the bundle carried and not a `float64`, which would round an integer above 2^53 and no longer match the contract hash the document was taken under.
  The graph read also refuses text after the document.
  Both canonical encoders (`canonicalJSON` in the Neo4j adapter and `serialization.CanonicalJSON`) write a `json.Number` as its own text, and the YAML renderer writes one as a plain scalar of that text (an integer when it holds no `.`, `e` or `E`, a float otherwise).
- **The diff compares the two stored documents** (`contractversion.Diff`), two scalars being equal when the caller's renderer writes them alike (a number holds the same value whatever Go type decoded it), each changed value written as canonical JSON (`adapters/serialization.CanonicalJSON`: compact, keys sorted, no HTML escaping); a path reads like `schema[0].properties[2].physicalType`, a key that is empty or holds a dot, a bracket or a quote written `["key"]`.

### Failure-precedent case-base read paths

`GetPrecedents` (`catalog/service/queries/precedent_query_service.go`, backed by `catalog/adapters/neo4j/precedent_query_repository.go`) reads the tenant's failure-precedent case base in one read transaction.

- **Multi-query pattern, code fetched only for survivors.**
  An identity query first matches every `:FailurePrecedent` reachable from the requested `:ErrorSignature` — by `signature`, or by `(category, reason)` filtered on the `:FailurePrecedent`'s own properties when `signature` is empty — ranks resolved-first then `at` DESC, and applies `LIMIT` — all on scalar properties, no code bodies touched.
  A failure precedent counts as resolved for this ranking whether the `[:RESOLVED_BY]` edge targets a `:NodeVersion` (own-timeline fix) or a `:Fix` (merged-PR fix).
  Only the surviving `(release_id, node_id)` keys feed a second, batched detail query that fetches each failure precedent's fields, its resolving and prior `:NodeVersion` (when resolved on its own timeline), and its `:Fix`s (each fix's `pr_url`, `pr_number` and `pr_state` read off its linked `:PullRequest`, falling back to the `:Fix`'s own inline values when there is none) — the `:PullRequest` join is scoped to the `[:PROPOSED]` edge's `project` (`pl.project = prop.project OR prop.project IS NULL`) so a failure precedent surfaces only its own project's PR facts; a third, identically-keyed query then walks each fix-resolved failure precedent's `[:RESOLVED_BY]->(:Fix)-[:EDITED]->(:Node)` edges for its edited-node provenance.
- **A failure precedent resolves to exactly one own-timeline version, chosen deterministically even when two `[:RESOLVED_BY]->(:NodeVersion)` edges exist.**
  A race between the forward-link and back-link writers can leave a failure precedent with two such edges.
  The identity query counts `:NodeVersion`/`:Fix` targets together (`count(res) > 0`) so a race never inflates a failure precedent's rank or duplicates its row; the detail query restricts to `:NodeVersion` targets, orders candidates by `promoted_at` ASC then `content_hash` ASC, and takes the first — the oldest resolving version.
- **`PriorVersion` is the version the fix superseded**, found by matching the resolving version's `NodeVersion {tenant_id, unique_id}` set for `promoted_at` earlier than a baseline and taking the newest.
  The baseline is the `[:RESOLVED_BY]` edge's own `promoted_at` when present (stamped by the forward-link), falling back to the resolving version's own `promoted_at` for edges the back-link wrote.
  The resolution diff the query service renders is `PriorVersion → ResolvingVersion`, addressed by each version's `version_seq`.
- **`res_is_current` reads the resolving node's `:CURRENT` through a live node**, so the resolving version of a retired node is never reported current.
- **Edited-node provenance surfaces the `edited` field, scoped to the resolving project.**
  For a failure precedent resolved by a merged fix PR — a `[:RESOLVED_BY {project}]->(:Fix)` edge — the third query returns one `EditedView` per `[:EDITED]` edge the merged `:Fix` drew **for that failure precedent's resolving project** (`ed.project = rb.project`, and the merged `:PullRequest` whose `closed_at` feeds the amended-straddle `pl.project = rb.project`); an edge with a null `rb.project` falls back to the whole-fix walk.
  The edited node need not be the rejected node itself, and may be retired.
  For an edit a human amended before merge, the query additionally resolves the `:NodeVersion`s straddling the PR's close (the first version promoted after the `:PullRequest`'s `closed_at`, and the one immediately before it), so the component renders the merged-truth diff instead of the fix's own pre-merge diff; an edit that was not amended keeps the fix's own stored diff.
  The query service sets each `EditedView`'s `DiffIsShipped` true only on that merged-truth branch, and `precedentToProto` carries it onto the wire as `PrecedentEdit.diff_is_shipped`.
- **`Resolved` folds in fix-only resolution.**
  A precedent is `Resolved` when it has an own-timeline resolving `:NodeVersion`, when the merged PR drew at least one `[:EDITED]` edge, or — even with no `[:EDITED]` edges, because every edit's target `:Node` was absent when the PR merged — when the `[:RESOLVED_BY]->(:Fix)` edge itself exists (`ResolvedByFix`, read via an `exists {}` subquery).
- **`include_code` governs only the failure precedent's failing `raw_code`.**
  The resolving and prior versions' bodies are always fetched (the diff is rendered from them server-side); the query service strips `RawCode`/`CompiledCode` off the response's `resolving_version` when `include_code=false`.
- **`limit` clamps the same way `GetNodeVersions` does**: <= 0 defaults to 5 (smaller than the code-version paths', since precedents feed LLM prompts), clamped to a max of 20.

### HTTP (port 8087)

- `GET /health` — process-up probe; returns 200 while the process can serve HTTP.
- `GET /ready` — readiness probe backed by a liveness registry.
  Returns 200 only when every registered background worker (each Redis stream consumer) is live and the cached dependency probes pass — `redis` and `neo4j` (5 s TTL) and a `startup` gate that holds until every dependency is initialised, the startup migration has finished, and the consumers and gRPC server are started; otherwise 503.
  A consumer goroutine that returns a non-nil error marks itself unhealthy in the registry, flipping `/ready` to 503 so Kubernetes stops routing to the degraded pod.
- `GET /livez` — liveness probe backed by the same registry.
  Returns 200 only when every registered worker is live and its heartbeat is fresh; it excludes the dependency probes `/ready` checks, so a transient Redis or Neo4j outage does not restart a pod whose consumers are already retrying against it.
  The same exclusion keeps `/livez` at 200 while the process waits for Neo4j and Redis at startup and while the startup migration runs.
  Each Redis stream consumer registers both a worker (flips on a genuine, non-nil exit) and a heartbeat probe, cached with a 10 s TTL, so a consumer whose read loop is wedged but has not exited also trips liveness.

Kubernetes points `readinessProbe` at `/ready` and `livenessProbe` at `/livez`.
The health server starts before the process connects to Neo4j: the connection is retried with capped exponential backoff (1 s doubling to 10 s, within a 5-minute wall-clock budget), during which `/livez` answers 200 and `/ready` answers 503.
Credentials Neo4j rejects end the wait at once, as does a shutdown signal; a Neo4j that stays unreachable for the whole budget exits the process with status 1.
A startup migration that fails also exits the process with status 1.

### Graceful shutdown

On SIGTERM/SIGINT the lifecycle manager runs an ordered sequence whose total duration is bounded by `SHUTDOWN_GRACE` (default 15 s) for handlers that honor their context: (1) stop intake by cancelling the root context, so consumers stop reading new work and unwind their in-flight handler — the handler's next Neo4j call fails against the cancelled context, its transaction rolls back, and the message is left un-ACKed for redelivery; a backup in flight is cancelled, which releases the tenant's lease and aborts its upload; (2) drain — wait for the tracked goroutines (consumers, marker sweeper, backup scheduler) to return, capped at half the grace period; (3) close infra — run the registered shutdown handlers (metrics, gRPC and HTTP servers, Neo4j, Redis) against a fresh context with its own deadline, never the cancelled root context.
`main` blocks on the lifecycle completion channel, so there is no fixed sleep.
A backup cancelled on a slow store can outlast the drain; its lease then expires within two minutes, and the bucket's `AbortIncompleteMultipartUpload` rule removes its parts.

### Metrics endpoint

`catalog` serves Prometheus metrics at `GET /metrics` on `METRICS_PORT` (default `9464`), a listener of its own that is bound during startup; the component refuses to start when the port is taken.
It emits `continuo_consumer_handler_duration_seconds`, `continuo_consumer_dead_letters_total`, `continuo_consumer_infra_pauses_total`, `continuo_consumer_lag` and `continuo_consumer_pending` for every consumer group it runs; the three contract series, always, every label pair at 0 from startup (`continuo_catalog_contract_versions_written_total`, the stored contracts the contracts group created, counted once their transaction committed; `continuo_catalog_live_contract_writes_total{op,outcome}`, every write of the live folder by `op` `put`, `delete` or `index` — the interim index included — and `outcome` `ok` or `failed`; `continuo_catalog_contracts_duration_seconds{step}`, the seconds of each promotion's `ingest` and `live_rewrite` steps); while `CATALOG_BACKUP_ENABLED` is true, the five backup series (see "Metrics of the backup"); and the Go runtime and process collectors.
Every series also carries `component=catalog`.
Lag and pending are read at scrape time with a 2-second budget.
See `docs/arch/metrics.md` for the series, labels and chart values.

### gRPC — `catalog.v1.FailedLogErasure` (port 50052, beside `catalog.v1.CatalogQuery`)

Failed-log erasure, which an admin starts with `continuo erase` (flow 24 of `03-sequence-flows.md`; its errors in `05-error-classification.md`, "Failed-log erasure").
`EraseTenant` removes the failure line (`error_excerpt`) and the log address (`dbt_log_uri`) of every `:FailurePrecedent` of the caller's tenant and stamps `erased_at`; `ErasePrecedents` does the same for each named (`release_id`, `node_id`).
The precedent keeps its error signature, its fix relationships and every other property, and `GetPrecedents` returns it with `erased_at` set.
A `heal.triggered:v1` delivered again after a failed-log erasure does not bring the failure line or log address back.
Both are refused with `FAILED_PRECONDITION` while a backup or restore holds the tenant's backup lease, and a backup taken before a failed-log erasure keeps what it erased until it is rotated out.
A call with `dry_run` set makes the same checks, counts and changes nothing; a second call counts 0; each call that changed something logs one `failed-log erasure` line with `tenant_id`, `named`, `failed_log_copies`, `failure_messages`, `failure_lines`, `precedents_erased`, `reason` and the caller's `user_id`; a failed-log erasure is one write, so a call an error stops changes nothing and logs no line.

## Outbound Interfaces

### Redis producer

catalog publishes no stream and has no outbox.
Every stream consumer XADDs a message it cannot process to `consumer.dead_letter:v1` (see "Redis consumers").

### S3

| Operation | Detail |
|---|---|
| `GetObject` | Reads the topology artifact named by `release.promoted:v1`'s `topology_uri` (`tenants/default/topologies/<release_id>/topology.json.gz`), on the topology and versions groups (the topology swap, and the version-ingestion group, which checks the artifact against the code bundle and takes from it the properties of a node it creates). `TopologyArtifactReader` (`adapters/s3`) verifies the object's SHA-256 against `topology_sha256` and keeps the 8 most recently read decoded documents in an in-memory LRU keyed by `(uri, sha256)`, so the two groups reading one promotion share a single fetch; artifacts are immutable, so an entry never goes stale. A missing object (`ErrTopologyArtifactNotFound`) or an unreachable store is a plain error: the message stays in the PEL and is retried, and an unreachable S3 pauses the consumer. An object whose checksum or decode fails, that is oversized, or that names no object is `ErrTopologyArtifactCorrupt`, wrapped in `events.ErrPermanent` so the consumer dead-letters it. |
| `GetObject` | Reads the code-bundle document named by `release.promoted:v1`'s `code_bundle_uri` (`code-bundles/<release_id>/bundle.json`), once per promoted release, on the version-ingestion consumer group. An object absent from storage but possibly still landing is a plain error left in the PEL for redelivery; a malformed or oversized bundle is a permanent failure. |
| `GetObject` | Reads the same code-bundle document, once per rejected release rather than once per node, on the case-base failure precedents consumer group (`HealTriggeredFailurePrecedentsHandler`, driven by `heal.triggered:v1`'s top-level `code_bundle_uri`), and not at all for a message whose every node is unfixable. An object absent from storage but possibly still landing is likewise left in the PEL for redelivery; a malformed or oversized bundle, or a bundle with no entry for a failing node, records the failure precedent without its code rather than retrying — losing the code must never cost the precedent. |
| `GetObject` | Reads the contract bundle named by `release.promoted:v1`'s `contract_bundle_uri` (`tenants/default/topologies/<release_id>/contracts.json.gz`), once per promotion, on the contracts consumer group, bounded at 64 MiB and decoded by `pkg/contractbundle.Decode` after its SHA-256 is checked against `contract_bundle_sha256`. A missing object or an unreachable store is retried (an unreachable S3 pauses the consumer); an invalid bundle is permanent (dead-lettered). A promotion with an empty `contract_bundle_uri` (an announcement) reads nothing. |
| `GetObject`, `PutObject`, `DeleteObject` | Writes the tenant's live contracts folder after each promotion that changes it: `tenants/<tenant>/contracts/live/<unique_id>.odcs.yaml` (`application/yaml`) for each published file it puts, a delete for each file no longer published, and `tenants/<tenant>/contracts/live/_index.json` (`application/json`), read first, put as an interim index before the writes and as the final index last. A missing index reads as none, which needs `s3:ListBucket` on the prefix so the store answers 404, not 403. |
| `CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`, `AbortMultipartUpload` | Writes one backup of a tenant's graph to `tenants/<tenant>/backups/catalog/<UTC time>.jsonl.gz` (content type `application/gzip`) as a stream of 8 MiB parts (`BackupStore.Open`, over `objectstore.StreamWriter`); a backup that fails or is cancelled aborts its upload, so nothing is stored. |
| `ListObjectsV2`, `DeleteObject` | Lists a tenant's backups (retention, `catalog-backup list`, the last-success gauge) and deletes the ones beyond the newest `CATALOG_BACKUP_KEEP` (`objectstore.Lister`, `objectstore.Deleter`). |
| `GetObject` (streamed) | Reads a backup twice during a restore, never whole in memory (`objectstore.StreamReader`). |

catalog owns the `tenants/<tenant>/backups/catalog/` and `tenants/<tenant>/contracts/live/` prefixes and writes nothing else to the bucket.

Requires `S3_ENDPOINT_URL`, `S3_BUCKET`, and `AWS_DEFAULT_REGION` at start-up (all supplied by the shared ConfigMap under Helm).
Startup fails closed on a missing required value, rather than booting a catalog that silently records no code history.
`AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` are injected by the chart's deployment template for every storage-reading component, independently of the replaceable `components` list, so an upgrade carrying an older values file keeps its credentials.
Both are optional.
The one `pkg/objectstore` client `main` builds, which the readers and the backup store share, signs with them when both are set and with the SDK's default credential chain otherwise, which is what an IAM-role or workload-identity install relies on.
A default chain that cannot be loaded stops startup.
A topology artifact or code bundle is read bounded at 64 MiB before decoding, and an oversized document is treated as a permanent failure.
With an external bucket, catalog needs `s3:GetObject` on `tenants/` and `code-bundles/`, `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket` and `s3:AbortMultipartUpload` on `tenants/<tenant>/backups/catalog/`, and `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` and `s3:ListBucket` on `tenants/<tenant>/contracts/live/` (`deploy/continuo/README.md`, "S3 access").

### No calls to `run-controller`

catalog makes no gRPC call to `run-controller` and needs no `RUN_CONTROLLER_GRPC_ADDR`; the chart's NetworkPolicy does not admit catalog to run-controller's gRPC port (`scripts/install-test/assert-netpol-reachability.py` checks that the edge stays closed).
catalog sends `run-controller` nothing: `run-controller` consumes `release.promoted:v1` on a group of its own and reads each release's schedule names from its own copy of the topology.

## Processing Logic

### On `release.promoted:v1` — ReleasePromotedHandler

A message announces a topology as a reference: `release_id`, `promotion_seq`, `topology_uri`, `topology_sha256`, `changed_node_ids`, and the release provenance (`repo`, `commit_sha`, `promoted_at`, `code_bundle_uri`, `bootstrap`), under the envelope's `tenant_id`.
It carries no nodes.
The promotion seq is allocated by release-controller, strictly increasing per install, and is what orders promotions; delivery order does not.
`ParseReleasePromoted` refuses, as permanent, a message whose envelope or payload does not decode and one whose envelope names no tenant.

1. `Processed` on the marker `(tenant, catalog-release-topology, message id, outbox entry id)`; a found marker acknowledges the message without reading object storage.
   The outbox entry id catches a re-XADD of the same upstream outbox row under a fresh Redis message id.
2. `TopologyArtifactReader.Load(topology_uri, topology_sha256)` fetches and verifies the artifact, outside any transaction.
   A checksum or decode failure, or an artifact whose `release_id` or `tenant_id` differs from the message's, is permanent (`events.ErrPermanent`, dead-lettered); a missing object or an outage is retried.
   `dbt-test` nodes are left out of the node list (`promotedNodes`): a test is bind-checked during validation and never scheduled, so it has no place in the live graph.
   An `unknown-external` node stays in the list, as the artifact carries it.
3. One `Write` (final) runs `ReleasePromotionRepository.PromoteRelease` on the transaction, which compares `promotion_seq` with the tenant's live one (see "Topology swap pattern") and returns `applied` (seq greater than the live seq), `redelivered` (seq equal and the same release: the promotion is already live) or `stale` (a lower seq, or an equal seq under another release, which is logged as an anomaly and never applied), and records the marker.
   Every node of an applied release has its properties, `content_hash` included, refreshed from the artifact, changed or not: the code-version path compares that property against each release's code bundle.
   A redelivered or stale promotion writes only the marker.
   The handler emits no event, whatever the outcome.

`release.promoted:v1` has three catalog consumer groups (run-controller and execution-controller read it on groups of their own).
`ReleasePromotedHandler` (group `catalog-release-topology`) performs the topology swap.
`ReleasePromotedVersionsHandler` (group `catalog-release-versions`) records code-version history from the release's code bundle.
`ReleasePromotedContractsHandler` (group `catalog-release-contracts`) records contract history from the release's contract bundle and rewrites the live contracts folder.
The three are decoupled: none waits for another, a failure in the version or contract path does not block the topology swap, and the swap transaction never waits on a bundle or on the live folder.

Node reads consider only live (`active=true`) nodes, apart from `GetNode` with `include_inactive`, the code-version history of a node, and the provenance of the case base.

### On `release.promoted:v1` (versions) — ReleasePromotedVersionsHandler

Records what code each node runs and how it changed over time, behind the `:Node` topology.
Nothing on the promotion path waits for this history, and this group does not wait for the swap.

1. `Processed` on the marker `(tenant, catalog-release-versions, message id, outbox entry id)`; a found marker acknowledges the message without reading object storage.
2. An empty `code_bundle_uri` — an announcement (re-announcement or `announce-topology`) — records only the marker: no retry can produce a bundle that was never written.
3. `CodeBundleReader.Fetch` reads and decodes the bundle from S3.
   An absent or unreachable object is a plain error, so the message stays in the pending-entries list and is retried (then dead-lettered on its fifth delivery); an unreachable S3 (a 5xx or a refused connection) pauses the consumer instead.
   A bundle that decodes badly — malformed JSON, an unknown `contract_version`, a node with an empty `content_hash` — or that is oversized is wrapped in `events.ErrPermanent`, so the consumer dead-letters it, with a loud log.
4. `TopologyArtifactReader.Load` reads the topology artifact (usually from the cache the swap group filled), and `bundleMatchesTopology` checks that the bundle and the artifact both describe the promoted `release_id`, that the artifact belongs to the message's tenant, and that they agree on each shared node's `content_hash`.
   A disagreement means a URI resolved to another release's or another tenant's object, so the message is dead-lettered rather than stamping this release's provenance onto other code.
5. `planVersionWrite` turns each bundle node into a write request: code and compiled code (and a shared unit's source) cleaned through `pkg/sanitize.Text`, which replaces a private key (PEM, and PGP armour), a credential (the password of a URL, a token of a known shape, a bearer token whatever the case of the word, the value of a `password`, `secret`, `token` or key-like name, and the lines under such a key's YAML block scalar) and an email address with the fixed markers `[redacted:key]`, `[redacted:secret]` and `[redacted:email]`, so no stored version, diff or backup holds one (the hashes the bundle carries are of the original text and are stored as is, and a version stored before the rule is not rewritten); a python node's raw code is its `projection` when the bundle carries one, else its `raw_code`, so a stored version shows only what its hash covers; `compiled_code` is cleaned before it is cut, and above 256 KiB truncated on a rune boundary and flagged `compiled_truncated` with a warning, the bundle's `compiled_hash` carried as is, the config encoded as canonical `config_json` (a dbt node's `hashed_config` when the bundle carries it, else its resolved `config`), and the node's shared-code ids (`code_unit_ids`, every unit its shared part folds) expanded through each unit's `depends_on` so the recorded edges name every unit whose source folds into the node's `shared_code_hash`.
   The request carries the artifact's entry of every node the swap writes (`promotedNodes`).
   `changed_node_ids` never triggers a write; it sets the `healed` qualifier only (`healed = bootstrap OR node not in changed_node_ids`), marking a version whose commit and release stamps are approximate because the release that carried it into the graph is not the one that authored it.
6. The request is written in batches of 100 nodes, one `Write` each, the last one final.
   `CodeVersionRepository.WriteBatch` on each:
   1. skips, with one warning per batch naming a sample of five, every bundle node with no entry among the nodes the release's topology swap writes (the handler leaves a `dbt-test` out of that set).
      The plan is made from the bundle's nodes, and the bundle holds no entry for an `unknown-external` node, so no version is written for one: only the topology swap creates and keeps its `:Node`;
   2. creates every node of the batch the tenant's graph does not hold yet, **inactive** (`active=false`, no `retired_at`), with the artifact entry's properties and the release's id; a node the graph holds is left as it is, since the swap owns a node's properties and makes it live when it applies a release that carries it;
   3. reads each node's current version and advances its watermark `code_version_promotion_seq` to the larger of its value and this promotion's seq;
   4. records the shared code the nodes use: MERGEs each `:CodeUnit` and advances its watermark (also for the units of a node whose code is unchanged), MERGEs each `:CodeUnitVersion`, and moves a changed unit's `:CURRENT` where its watermark equals this promotion's seq;
   5. for every node whose `content_hash` differs from its current version's, MERGEs the `:NodeVersion` (`ON CREATE` only) and its `:USES_CODE` edges, then moves the node's `:CURRENT` and forward-links its open failure precedents where its watermark equals this promotion's seq.
      A node whose new version keeps the current version's `source_hash` and changes its non-empty `compiled_hash` (both versions carry one) is counted as a compiled-only move: its compiled SQL changed while its own source did not (a macro, a `var()` or an upstream relation moved it).

   A version is written where the bundle's `content_hash` differs from the hash on the node's `:CURRENT` version: comparing against the graph is what lets any later release converge a graph that missed a write.
   In the statement that moves a node's `:CURRENT` pointer, every still-open `:FailurePrecedent` of that node (`rej.at` older than this promotion, no existing `[:RESOLVED_BY]` to a `:NodeVersion`) is forward-linked `[:RESOLVED_BY]` to the version that just became current.
   The guard is the same watermark the pointer move itself is guarded on, so a stale redelivery cannot claim to resolve anything.

A failure rolls back the batch (and, on the last one, the marker), so the message replays; the graph writes are idempotent, so the replay is a no-op for everything already recorded.

Once the last batch commits, the handler logs one INFO line with the release's totals: versions and unit versions created, `:CURRENT` pointers moved, failure precedents resolved (`PrecedentsResolved`), `compiled_only_moves` (how many nodes moved compiled-only) and `compiled_only_move_ids` (at most 10 of their unique ids).

Out of order: a release `r8` (seq 8) that adds `table_e`, applied by the versions group before the swap, creates `table_e` inactive, writes its version and moves `:CURRENT` (watermark 8); the swap of `r8` then MERGEs `table_e` and makes it live.
A redriven `r7` (seq 7) afterwards writes only the topology marker (stale) and, in the versions group, MERGEs onto the versions it wrote and leaves `:CURRENT` where it is (watermark 8 > 7).

#### Code-version history — graph model

```
(:Node {content_hash})──[:CURRENT {promoted_at, release_id}]──▶(:NodeVersion)
(:NodeVersion)──[:USES_CODE]──▶(:CodeUnitVersion)
(:CodeUnit {unit_id})──[:CURRENT {promoted_at, release_id}]──▶(:CodeUnitVersion)
```

`:NodeVersion` carries `tenant_id`, `unique_id`, the five hashes (`content_hash`, `source_hash`, `shared_code_hash`, `config_hash`, and `compiled_hash`, empty for a node with no compiled part), `runtime`, `raw_code` (a dbt node's raw SQL, or a python node's code projection), `compiled_code`, `compiled_truncated`, `config_json` (a dbt node's hashed config, a python node's config), the provenance stamp (`repo`, `commit_sha`, `release_id`, `promoted_at`), a per-node monotonic `version_seq`, and the `healed` / `backfilled` provenance qualifiers (the versions group writes `backfilled` false; a reader takes a missing value as false).
`:CodeUnitVersion` carries `tenant_id`, `unit_id`, `checksum`, `source`, and the same provenance stamp; its `unit_id` is project-namespaced (`<project>:<unit id>`) exactly as the bundle emits it, so two projects' copies of a same-named dbt macro never collide.
A node's versions carry no relationship between them; each is a free-standing `:NodeVersion` addressed only by `(tenant_id, unique_id, content_hash)` (or, individually, by `version_seq`), and enumerated by matching `unique_id` directly rather than by walking any edge.

Two invariants hold the model together:

- **A version is immutable once written.**
  Every property is set under `ON CREATE`.
  A node that reverts to earlier code re-points `:CURRENT` at the version that already exists rather than writing a new one — the graph holds exactly one version per distinct `(tenant_id, unique_id, content_hash)` ever observed.
- **Ordering is decided in the database, never from a pre-write read.**
  Each node carries a `code_version_promotion_seq` watermark; a release advances it for every node it mentions, then guards its pointer write on it inside the same statement.
  A release that finds the code unchanged still moves the watermark, so a delayed intermediate release cannot later satisfy a stale guard and drag `:CURRENT` backwards.
  And two replicas promoting different releases serialise on the watermark's node write lock (and on the tenant's backup gate), so an older promotion can never delete a newer pointer and install a stale one.

A retired node keeps its `:Node`, its `:CURRENT` edge and its versions; if the node returns to the topology, the swap makes it live again and the next release that changes its code moves `:CURRENT` as for any node.

#### Failure-precedent case base — graph model

```
(:Node)──[:FAILED {release_id}]──▶(:FailurePrecedent)──[:HAS_SIGNATURE]──▶(:ErrorSignature)
(:FailurePrecedent)──[:PROPOSED {project}]──▶(:Fix)──[:HAS_PR]──▶(:PullRequest)
(:FailurePrecedent)──[:RESOLVED_BY]──▶(:NodeVersion)
(:FailurePrecedent)──[:RESOLVED_BY {amended, project}]──▶(:Fix)──[:EDITED {path, amended, diff, project}]──▶(:Node)
```

Every classified failure of a rejected release the case-base consumers see becomes a `:FailurePrecedent` of its tenant, keyed on `(tenant_id, release_id, node_id)`.
`:ErrorSignature` is one hub per tenant and `signature` (not scoped to a release or node), so every past failure precedent of the tenant sharing a signature — or the coarser `(category, reason)` pair — is reachable from one node; this is what `GetPrecedents` matches against.
`[:FAILED {release_id}]` from the node's `:Node` is written only when that `:Node` exists (`OPTIONAL MATCH`), live or retired: a node that was retired still exists and takes its links, and a failure precedent for a node that never reached the topology still stands, unanchored.

`[:RESOLVED_BY]->(:NodeVersion)` has two writers, each guarded on "no existing `[:RESOLVED_BY]->(:NodeVersion)` edge for this failure precedent" so whichever arrives first wins and the second is a no-op.
The guard is scoped to that one target-label family: it never suppresses, and is never suppressed by, the independently-guarded `[:RESOLVED_BY]->(:Fix)` provenance edge a merged fix PR draws, so a failure precedent can carry both an own-timeline version link and a merged-PR provenance link at once.

- The **versions consumer** forward-links every still-open failure precedent of a node to the version that just became its `:CURRENT`, the moment a new version is promoted.
  It stamps the edge `ON CREATE` with that promotion's own `promoted_at`/`release_id`, which the detail read path uses as its diff baseline.
- The **failure precedents consumer** back-links a newly-recorded failure precedent when the fix already landed before it caught up, in two cases.
  Ordinarily, to the oldest `:NodeVersion` whose own `promoted_at` is after the failure precedent.
  For a **revert** — a promotion that reuses an existing, older version node, so the version's own `promoted_at` stays at its original, earlier value — it links instead to the node's `:CURRENT` version, detected through the `:CURRENT` edge's own `promoted_at` being after the failure precedent while the version node's own is not.
  A revert followed by a further promotion can still lose attribution to the version that actually reintroduced the fix.

A `:FailurePrecedent` may exist as a **stub** (`stub: true`, only `at`/`release_id`/`node_id` set) when a `:Fix` arrives before its failure precedent: `PrOpenedFixesHandler` MERGEs a placeholder so the `[:PROPOSED]` edge has an anchor, and `HealTriggeredFailurePrecedentsHandler` later completes it (`stub: false`) with the classification, signature, and code fields when the failure precedent itself lands.

When a fix PR reaches its terminal outcome, `PrClosedProvenanceHandler` records the case-base provenance of the resolution.
On a **merged** PR it draws, per resolved node, `(:FailurePrecedent)-[:RESOLVED_BY {amended, project}]->(:Fix)` (MERGEing a stub `:FailurePrecedent` when one does not yet exist, exactly as the fix path does), and, per file the PR edited, `(:Fix)-[:EDITED {path, amended, diff, project}]->(:Node)` — skipping the `[:EDITED]` edge when the edit's target `:Node` is absent, never creating one.
`amended` on `[:RESOLVED_BY]` is the OR of the PR's per-edit amend flags; `project` is the resolving project.
On a **rejected** PR it updates only the `:PullRequest`'s terminal `pr_state`/`closed_at`.
All writes are idempotent MERGE/SET, so a redelivery converges.

### On `release.promoted:v1` (contracts) — ReleasePromotedContractsHandler

Records which contract each node that has one holds (a dbt model, seed or snapshot, or a Python node) and every promotion that changed it, behind the `:Node` topology, and keeps the tenant's live contracts folder in object storage in step with that history.
Nothing on the promotion path waits for this group, and this group does not wait for the swap.

1. `Processed` on the marker `(tenant, catalog-release-contracts, message id, outbox entry id)`; a found marker acknowledges the message without reading object storage.
2. An empty `contract_bundle_uri` — an announcement (re-announcement or `announce-topology`) — records only the marker: no retry can produce a bundle that was never written.
3. While a backup or a restore holds the tenant's lease (`UnitOfWork.WritesPaused`) it returns `uow.ErrWritesPaused` without reading object storage.
   Otherwise `ContractBundleReader.Fetch(contract_bundle_uri, contract_bundle_sha256)` reads and verifies the bundle, outside any transaction.
   A bundle the reader refuses as invalid is permanent: it is logged at Error (`contract bundle is unreadable — dead-lettering the message`) and dead-lettered.
   So is a bundle whose `tenant_id` is not the envelope's tenant (recording it would put another tenant's contracts in this tenant's graph) or whose `release_id` is not the promoted release (recording it would stamp this promotion onto another release's contracts).
   A missing bundle or an outage is retried.
4. **Transaction A** (one `Write`, not final): `ContractRepository.ReadStates` reads, for every unique id of the bundle, the node's contract watermark, its current contract and counter, its newest counter and the earliest counter of each contract hash it still holds an edge for; `contractversion.Plan` turns the bundle and those states into a write plan; `ContractRepository.Write` writes it, with the bundle's ontology version on each edge the plan creates.
   Being not final, the `Write` marks the message in flight, so no backup starts before transaction B.
   Once it commits, `continuo_catalog_contract_versions_written_total` grows by the stored contracts it created, the `ingest` step's seconds (from the bundle's read to the commit) are observed, and one INFO line (`Contract versions recorded`) logs `contracts`, `versions_created`, `edges_created`, `pointers_moved`, `unchanged` and `superseded`.
5. **The live rewrite**: `LiveFolder.Rewrite` (see "The live contracts folder").
   While it runs, the handler renews the message's in-flight mark every 30 s, each renewal bounded at 30 s.
   A renewal that fails or runs out of time is logged at Warn and the rewrite goes on: once the mark lapses a backup may start before transaction B, which then backs off, and the redelivery finds transaction A's writes and the rewrite done.
   The `live_rewrite` step's seconds are observed.
6. **Transaction B** (one `Write`, final): `ContractRepository.RecordLiveFolder` moves the folder's watermark on `(:Meta {key:'contracts-live'})` to the larger of its value and the promotion's seq, taking the promotion's `release_id` with it when it moves, and stores the fingerprint of the publishing settings the folder's files now carry when the rewrite reports one (an empty fingerprint, from a rewrite that wrote nothing and cannot tell, leaves the stored one as it is); then the marker, which clears the in-flight mark.

A failure after transaction A ends the message with no marker.
Its redelivery plans against what transaction A wrote, which records no change twice and creates no version twice, and rewrites the folder again.

**The plan** (`contractversion.Plan`, sorted by unique id, so the order of the bundle does not matter).
For each contract of the bundle:

- a node whose watermark is above the promotion's seq is **superseded**: a newer promotion already reached it, so this one stores nothing for it, not even a `:ContractVersion`.
  A late promotion never stores a contract nothing points at.
  (The versions group differs here: a late promotion still records its code as a non-current `:NodeVersion`.)
- a node whose current contract hash is the incoming one is **unchanged**, which is also what a redelivery finds; its contract is listed as a version, which the write finds stored, so the node's watermark still advances.
- any other node takes a version and an edge numbered one above its newest edge (its first contract is version 1).
  A change back to an earlier contract takes the next number too, and its edge names in `same_as_version` the earliest version of that contract the graph still holds an edge for; it names none when the retention sweep deleted them all.

**The write** (`ContractRepository.Write`, on transaction A, behind the tenant's backup gate, so a tenant's promotions write one at a time and the states a plan is made from cannot change before it is written):

1. Create every node of the plan the tenant's graph does not hold yet, inactive (`active=false`, no `retired_at`), with the contract's project and the release's id; a node the graph holds is left as it is, since the swap owns a node's properties and makes it live when it applies a release that carries it.
2. Advance every such node's `contract_promotion_seq` to the larger of its value and the promotion's seq.
   Writing it takes the node's write lock, so every later guard of the transaction reads a value no concurrent writer can change.
3. MERGE each `:ContractVersion`, every property set `ON CREATE` only.
4. For each edge of the plan, only while the node's watermark is this promotion's seq and its `:CURRENT_CONTRACT` does not already name the edge's contract: create the `:CONTRACT_PROMOTED` edge, then, in one statement, delete the node's old `:CURRENT_CONTRACT` and create the new one.
   So an older promotion never takes a node's pointer from a newer one, and a plan made from a stale read never records the same change twice.

Out of order: `r8` (seq 8) changes the contract of `analytics.py_daily_kpis` and is applied first (watermark 8, version 2 current).
A redriven `r7` (seq 7) afterwards finds the watermark above its seq and stores nothing for that node; its rewrite of the live folder finds the folder's watermark at 8 and writes nothing.

#### Contract history — graph model

```
(:Node {contract_promotion_seq})──[:CURRENT_CONTRACT {version, promotion_seq, release_id, promoted_at}]──▶(:ContractVersion)
(:Node)──[:CONTRACT_PROMOTED {version, promotion_seq, release_id, promoted_at, content_hash,
                              continuo_contracts, ontology_version, source_path, same_as_version}]──▶(:ContractVersion)
```

`ontology_version` is `<release_id>@sha256:<hex>`: the release of the ontology project that wrote the ontology file the promotion's contracts were resolved against, and the SHA-256 of that file's text.
It is taken from the contract bundle's `ontology` value (`pkg/contractbundle.Document.OntologyVersion()`), is the same on every edge one promotion records, and is not stored (as `same_as_version` is not, on an edge that reverts nothing) when the bundle names no ontology release: the install's ontology switch was off, or it was on and no ontology was released.
A value that is not an object holding a release id and a digest names none.
A contract stored before an ontology was released has an edge with no `ontology_version`, and the first promotion after the release that changes the contract records one.

`:ContractVersion` carries `tenant_id`, `unique_id`, `contract_hash`, `family`, `project`, `document` (the stored form as canonical JSON: keys sorted, compact, each number written as the text the bundle held) and `first_release_id`.
A node that holds the contracts A, then B, then A again has three `:CONTRACT_PROMOTED` edges (versions 1 to A, 2 to B, 3 to A with `same_as_version` 1), two `:ContractVersion` nodes, and its `:CURRENT_CONTRACT` on A with `version` 3.
A promotion that leaves the contract as it was adds no edge.
A retired node keeps its versions, its edges and its pointer; if the node returns to the topology, the next promotion that changes its contract numbers on from its newest edge.

#### The live contracts folder

`LiveFolder` (`service/handlers/live_folder.go`) writes, for each tenant, the contracts in production to the bucket, for external catalogs and tools (DataHub's `odcs` source among them; `docs/contracts.md` is the readers' guide):

```
tenants/<tenant>/contracts/live/<unique_id>.odcs.yaml
tenants/<tenant>/contracts/live/_index.json
```

**What is live.**
The files of a promotion are the current contracts of the nodes whose `contract_promotion_seq` is the promotion's seq, active or not (`ContractReader.Live`, which returns each node's `schema_name` beside its contract), leaving out a contract whose first schema object's `physicalType` is `ephemeral` (an ephemeral model creates no table).
Every bundle names every node of its release that has a contract, dbt and python, and transaction A advances that watermark for each, so a node a release adds gets its file and a node it drops loses its file in the same promotion, without waiting for the topology swap.

**A published file** is the stored contract with these changes (`contractversion.Published`, rendered as YAML by `adapters/serialization.ODCSYAML`, the same document always to the same bytes):

- `version` is the node's counter as text.
- A `servers` list holds the install's warehouse entry, `{server: warehouse, type, host, port, database, schema}`, when `CONTRACTS_SERVER_HOST` is set.
  `type` is `postgres`, `trino` or `duckdb`, from `WAREHOUSE_ENGINE`.
  `database` is written `catalog` on trino and left out when empty.
  On duckdb `host`, `port` and `database` name the Postgres that holds the DuckLake catalog, and the entry carries only `database`, the path DuckDB attaches the lake with (`ducklake:postgres:dbname=<database> host=<host> port=<port>`, each value quoted the libpq way when it holds a blank, a quote or a backslash), and `schema`: ODCS's `duckdb` server takes no other key, and its `Server` object admits none (`Server.entry`).
  `schema` is the schema the node is declared in (`:Node.schema_name`, in the spelling the topology swap stored, so a dbt schema quoted with capitals such as `Analytics` keeps them while the contract's `id` stays lower case); a node no swap has written has none, and its entry takes the contract id up to its first dot (`contractversion.ServerSchema`).
  A rewrite for a promotion names, in each file, the schema its promotion's own topology artifact declares the node in (`handlers.WithDeclaredSchemas`, the artifact the event names and the swap reads), in place of the `schema_name` `Live` returns, which is empty or stale until the swap has run: a file names its final spelling from its first write whichever group handles the promotion first, and a schema that changes only in case is published with the promotion that changes it.
  A rewrite of the whole folder (a new publishing setting, the start-up refresh) reads no artifact and names the graph's schemas.
  An artifact that is corrupt, or another tenant's or release's, leaves the graph's schemas, and one that is missing or unreadable fails the rewrite before it writes, so the message is retried.
  An entry with no schema is left out.
- The `customProperties` end with the continuo `provenance` property, `{contractHash, contentHash, releaseId, promotionSeq, promotedAt, continuoContracts, ontologyVersion, sourcePath}` (`promotedAt` RFC 3339 UTC), which replaces any the stored form carried.
  `ontologyVersion` is the edge's `ontology_version` and is present only when it is not empty (`Live` reads it from the live set's edge); the key order is fixed, so a key the order does not name would sort after `sourcePath`.
- When `ONTOLOGY_BASE_URL` is set, each ontology link of the contract, of its schema objects and of their top-level columns, an `authoritativeDefinitions` entry whose `url` starts with `continuo-ontology:` (`contractversion.OntologyLinkPrefix`), becomes `<base>/<rest>`, so `continuo-ontology:Order.amount_eur` is published as `https://ontology.example/things/Order.amount_eur`.
  Any other `url` is untouched, a link on a nested property is not rewritten, and with no base URL no link is.
  The stored contract, its hash and every edge keep the relative link.

A file's bytes depend only on the node's current version, the schema the node is declared in, the ontology version of that version's promotion and the publishing settings.

**The index** is `{schema_version: 1, tenant_id, promotion_seq, release_id, written_at, settings_sha256, files: [{unique_id, key, version, contract_hash, physical_schema?}]}`, `files` sorted by unique id, `key` the file's name in the folder.
`physical_schema` is set only for a file whose `servers` entry names another schema than the id's (`LiveFolder.indexedSchema`: `Analytics` for `analytics.orders`) and is left out otherwise, as it is for every file of an install with no server host, so an entry with no `physical_schema` stands for a file whose entry names the id's schema.
`settings_sha256` is the fingerprint of the publishing settings (`contractversion.PublishingFingerprint`): the SHA-256 of a canonical text of `type`, `host`, `port` and `database`, or of `server=none` when no host is set, with one more line, `ontologyBaseURL=<quoted URL>`, only when `ONTOLOGY_BASE_URL` is set.
An install that leaves it empty keeps the fingerprint it had without the setting, so the upgrade rewrites no file, and a change of the base URL changes the fingerprint, so the next start rewrites every file (see "Settings changes").

**A rewrite for a promotion** (`Rewrite`):

1. A promotion at or below the folder's watermark writes nothing.
2. Take the tenant's live-folder lease on `(:Meta {key:'contracts-live'})` (holder `live-folder-<uuid>`, ttl 2 minutes, renewed every 40 s, each renewal bounded at 30 s).
   A live lease another rewrite holds, or any take while a backup or a restore holds the tenant's lease, is `ErrLiveFolderBusy`: the message fails and is redelivered.
   A renewal that finds the lease lost, fails or runs out of time cancels the rewrite's writes while the lease still has at least 50 s to run, so no write outlives its lease.
   The lease is released when the rewrite ends, even after its context ended (bounded at 10 s); a release that fails leaves it to lapse.
   The lease is not the backup lease: a rewrite holding it pauses no graph write and stops no backup, and a backup that is under way stops a rewrite from taking it.
3. Under the lease, read the watermark again, then the index.
   An index the store holds but cannot read (not JSON, another `schema_version`, a `written_at` that does not parse, or larger than the store's read cap) is `ports.ErrLiveIndexUnreadable`, naming its key: `LiveFolder.readIndex` logs it at Error (`live contracts index unreadable; no rewrite can go on until it is fixed: delete the index the error names, and the next rewrite puts every file again`, with `tenant_id` and `error`) and the rewrite fails, as does every rewrite after it, until that object is deleted by hand.
   `RewriteAll` reads the index the same way.
   An index written with the same settings for this promotion or a later one means an earlier delivery finished the rewrite but not transaction B: nothing is written, and the settings are reported.
   A promotion older than the newest one whose contracts are recorded (`ContractReader.LatestPromotionSeq`) writes nothing either: that newer promotion's own rewrite writes the folder, and the older set would put superseded files back.
4. Read the live contracts, under the lease, so a later rewrite always writes a later state.
   A file is put when its `(version, contract_hash, physical_schema)` differs from the index's entry (so a change of the declared schema's case alone, which leaves the contract as it is, puts the file again, and an entry with no `physical_schema` is current for a node declared in the id's own schema or in none yet, so an index written without the field puts none of those files), or every file when the folder has no index or its index was written with other settings; a file the index lists that is no longer published is deleted.
5. When there is a file to put or delete, put an **interim index** first: the previous index with every file about to be put or deleted listed at version 0 and an empty hash (which match no contract), keeping the previous promotion, release and settings; with no previous index, it names the promotion and release being written and no settings, which no rewrite takes as finished.
6. Put the files, then delete the files no longer published, 16 at a time; the first failure stops the calls not yet started.
7. Put the **final index** last.

A write that fails ends the rewrite before the final index, so the index still lists every file the folder may hold, and the message's redelivery finishes the work.
An entry left at version 0 is put again when its node is published and deleted when it is not, whatever promotion and settings the next rewrite is for.
So a file a failed rewrite added, deleted, or overwrote with another version or other settings is never left in a state the index does not describe.
Take a node whose file a failed rewrite deleted, and that is published again unchanged before the redelivery: its entry is at version 0 (the interim index lists every file about to be deleted too), so the next rewrite puts its file again.
A reader of the folder takes an entry at version 0 as a file no index vouches for yet, which may be absent.
Each put, delete and index write is counted in `continuo_catalog_live_contract_writes_total{op,outcome}`.

**Settings changes.**
At start, `RefreshAtStart` lists the tenants and, for each one whose stored `settings_sha256` is set and differs from this process's settings, rewrites the folder for the promotion its watermark names (`RewriteAll`, under the lease: every file put, every unpublished file deleted, the index naming the watermark's promotion and release), then stores the new fingerprint behind the backup gate (`RecordSettings`).
A tenant whose folder is current or was never written is left alone, and a newer promotion whose contracts are recorded leaves the folder to that promotion's rewrite, which puts every file written with other settings.
A pass that fails for any tenant is logged and the next pass, a minute later, tries every tenant still behind, until one pass succeeds or shutdown.
The rewrite does not hold readiness back.
While catalog pods roll after a change of these settings, a pod still on the old settings may handle a promotion after the new pod's start-up pass.
It finds an index written with other settings than its own and rewrites every file with the old settings.
Those files keep the old `servers` entry until the next promotion or the next catalog start rewrites them again.

**Backup and restore.**
The backup carries the `:ContractVersion` nodes, both contract relationship types and the `(:Meta {key:'contracts-live'})` node.
A restore brings the folder's watermark and fingerprint back to the backup's (and the lease's fields, so a lease held at the backup holds until its `until` passes) and leaves the folder's objects as they are; a later rewrite reads the index the folder holds, so an index already written for a newer promotion with the same settings is kept.

#### Contract history retention

`ContractHistorySweeper` (`adapters/neo4j/contract_history_sweeper.go`) runs only while `CONTRACT_HISTORY_RETENTION_DAYS` is above 0 (a whole number up to 36500; 0, the default, keeps every version), on a `pkg/retention.Sweeper` of its own (target `contract_history`, every `RETENTION_SWEEP_INTERVAL_MINUTES`).
A pass lists the tenants that hold deletable history, then sweeps each in a write transaction of its own that takes the tenant's backup gate first and deletes nothing while a backup or a restore holds the tenant's lease.
It deletes the `:CONTRACT_PROMOTED` edges whose `promoted_at` is older than the retention on the database clock, never a node's two newest edges by counter and never the edge its `:CURRENT_CONTRACT` names, then the `:ContractVersion` nodes no edge and no pointer reaches any more.
The batch limit counts every tenant of the pass together; a tenant whose sweep fails is logged and skipped for the rest of the sweep, and `AfterSweep` forgets it.
Because a node's newest edge stays, the counter its next change takes is the same after a sweep as before it.
A revert to a contract whose every edge the sweep deleted records no `same_as_version`, and an older edge's `same_as_version` can name a version the sweep has deleted.

### On `heal.triggered:v1` — HealTriggeredFailurePrecedentsHandler

Consumes `heal.triggered:v1` on the case-base group (`catalog-heal-triggered-failure-precedents`, independent of `agent-remediation`'s own group on the same stream).
The binding (`ParseHealTriggered`) decodes the entry with `events.DecodeHealTriggered` and reads the envelope's tenant; an entry that does not decode, or whose envelope names no tenant, is permanent.
It maps each node to the case-base event with `Unfixable` set when the trigger marks it `unfixable`.
One message carries every failing node the classifier recorded for a rejected release and round, so the handler records **one `:FailurePrecedent` per node the trigger does not mark unfixable**: an unfixable node is no precedent a fix can learn from, and the handler logs it and leaves it out.
It publishes no event.

1. Validates the release-level fields — `release_id` and a non-empty `nodes` array are required, and every node, an unfixable one included, must carry `node_id` and `error_signature` (any violation is a permanent error, so one malformed node dead-letters the whole message rather than half-recording it) — plus `classified_at` (RFC3339, permanent error if unparseable).
2. `Processed` on the marker `(tenant, catalog-heal-triggered-failure-precedents, message id, outbox entry id)`; a found marker acknowledges the message without reading object storage.
3. When at least one node is fixable, resolves the failing candidates' code **once for the whole batch**, from the message's single top-level `code_bundle_uri`, outside any transaction: empty (a parse- or compile-stage failure, which precedes the parse that produces a bundle) records every failure precedent with no code and no retry; a bundle absent from object storage but possibly still landing is a plain error, left in the PEL for redelivery; a bundle that fetches but is malformed, oversized, or belongs to a different release than `release_id` (this handler is code-optional by design, unlike `ReleasePromotedVersionsHandler`, which drops the message in this case) is logged and every failure precedent is still recorded without code — losing the code must never cost the precedent.
   A bundle that is readable but holds no entry for one particular node costs only that node its code.
4. One `Write` (final): for each fixable node, `CaseBaseRepository.RecordFailurePrecedent` upserts the `:FailurePrecedent`, its `error_excerpt` and its raw code cleaned through `pkg/sanitize.Text` first (completing a fix-created stub if one exists), MERGEs its `:ErrorSignature` hub and `[:HAS_SIGNATURE]` edge, anchors `[:FAILED {release_id}]` from the node's `:Node` when one exists, and back-links `[:RESOLVED_BY]` when no `[:RESOLVED_BY]` to a `:NodeVersion` exists yet; then the marker.
   A batch is recorded whole or not at all, and a message whose every node is unfixable writes the marker alone.

### On `fix.pr_opened:v1` — PrOpenedFixesHandler

Consumes `fix.pr_opened:v1` on the case-base group (`catalog-fix-pr-opened-fixes`) under the entry's `tenant_id` and records each opened fix PR as a `:Fix`.
It publishes no event.

1. Validates `fix_id`, `release_id`, `node_id` (all required) and `opened_at` (RFC3339); `resolved_node_ids` and `project` are optional.
2. `Processed` on the marker `(tenant, catalog-fix-pr-opened-fixes, message id, outbox entry id)`.
3. One `Write` (final).
   One PR fixes a whole failing set in one project, so the handler records a fix for **every node in `resolved_node_ids`** — falling back to the single `node_id` when the payload carries no resolved set — all sharing the same PR facts.
   For each node, `CaseBaseRepository.RecordFix` MERGEs a `:FailurePrecedent` stub for `(release_id, node_id)` when one does not already exist (`stub: true`, `at` = this PR's `opened_at` as an approximation until the real failure precedent lands and corrects it), MERGEs the `:Fix` on `fix_id`, links it `[:PROPOSED {project}]` from that failure precedent, and MERGEs the `:PullRequest` on (`fix_id`, `project`) linked `[:HAS_PR]` from the `:Fix`.
   On create it sets all open facts (`pr_state: "open"`, `pr_url`, `pr_number`, `opened_by`, `opened_at`); on match — a replay, or a close that was consumed first — it fills `opened_by`/`opened_at` and backfills `pr_url`/`pr_number` only while still blank, but never touches `pr_state`.

### On `fix.pr_closed:v1` — PrClosedProvenanceHandler

Consumes `fix.pr_closed:v1` on the case-base group (`catalog-fix-pr-closed-provenance`) under the entry's `tenant_id` and records a fix PR's terminal outcome — the resolution provenance of the case base.
It publishes no event.

1. Validates `fix_id`, `release_id` (both required) and `closed_at` (RFC3339), and reads `project`, `pr_url`, `pr_number`, `outcome` (`merged` or `rejected`), `resolved_node_ids` and `edits[]` (`path`, `target_node_id`, `amended`, `diff`).
   The `resolved_node_ids` and `edits` are passed through verbatim with **no `node_id` fallback**, so a payload that carries neither still updates the PR's terminal state and draws no provenance edges.
2. `Processed` on the marker `(tenant, catalog-fix-pr-closed-provenance, message id, outbox entry id)`.
3. One `Write` (final) runs `CaseBaseRepository.RecordPullRequestOutcome`.
   It always MERGEs the `:Fix` and its `[:HAS_PR]->(:PullRequest)` on (`fix_id`, `project`) and sets `pr_state`/`closed_at` — matching the same `:PullRequest` `PrOpenedFixesHandler` opened, never a second; a `:PullRequest` created close-first ON-CREATE-fills the `pr_url`/`pr_number` the close event carries.
   Then, **only for a `merged` outcome**, it draws `[:RESOLVED_BY {amended, project}]` from each resolved node's `:FailurePrecedent` (MERGEing a stub when absent) to the shared `:Fix`, and `[:EDITED {path, amended, diff, project}]` from that `:Fix` to each edit's `:Node`, skipped when its target `:Node` is absent.
   A `rejected` outcome passes empty resolved/edits and so updates only the terminal state.

## Backup: the scheduled backup and the restore

A backup copies a tenant's whole graph, so one file restores everything as it was at the time of the backup.
A backup never starts between two batches of one release's code versions (it waits, see "Unit of work and the backup gate"), so a file never holds part of a release's versions.
What matters most is the history nothing else holds: code versions, contract versions and the case base.
A backup never starts between the two transactions of one promotion's contract versions either.
The live topology alone can be rebuilt by re-announcing the live release (`announce-topology --reannounce-live`).
The backup runs inside catalog, over its own Neo4j connection and object-store client: it stops nothing, needs no Kubernetes rights, and works on any Neo4j catalog connects to.

### Configuration

| Env | Chart value | Default | Meaning |
|---|---|---|---|
| `CATALOG_BACKUP_ENABLED` | `catalog.backup.enabled` | `true` | Runs the scheduled backup, and registers the backup series |
| `CATALOG_BACKUP_SCHEDULE` | `catalog.backup.schedule` | `0 2 * * *` | When the backup runs, in UTC: five cron fields or an `@` descriptor that `robfig/cron/v3`'s standard parser reads |
| `CATALOG_BACKUP_KEEP` | `catalog.backup.keep` | `7` | How many of each tenant's newest backups are kept |

They reach catalog through the shared ConfigMap, and `docker-compose.yml` sets the same keys; `TestCatalogBackupKeysMatchTheChart` (`pkg/deploycheck`) holds the three names to the ConfigMap, the compose `catalog` service and `catalog/config/config.go`.
catalog refuses to start, whether or not the backup is enabled, on an `enabled` that `strconv.ParseBool` refuses, on a schedule that is empty, starts with `CRON_TZ=` or `TZ=`, does not parse, is an `@every` under one minute or that no date satisfies, and on a `keep` that is not a whole number of at least 1.
The chart refuses a schedule that is neither five fields nor an `@` descriptor, a non-boolean `enabled` and a `keep` below 1 at render time.

### One backup

`backup.Taker.TakeTenant` (`service/backup/taker.go`) takes the backup of one tenant:

1. Open the backup (`BackupStore.Open`; the S3 adapter opens the multipart upload of `tenants/<tenant>/backups/catalog/<UTC second>.jsonl.gz`) before anything else, so a store that refuses writes fails the backup before the tenant's writes are paused.
2. Take the tenant's backup lease (`Acquire`, kind `backup`, ttl 2 minutes, holder `backup/<hostname>/<uuid>`).
   While a message's writes are in flight (`ErrWritesInFlight`) the backup asks again every 2 seconds, logging once when it starts waiting and once when it gets the lease, until it gets the lease, finds one held (skipped) or its context ends.
   The lock it takes waits for the tenant's in-flight writes to commit; from then on every catalog write of the tenant, on every pod, backs off (`ErrWritesPaused`) while reads go on.
   A lease another backup or a restore holds skips the backup (`ErrSkipped`) and aborts it.
   An `Acquire` that fails otherwise may have committed while its answer was lost, so the backup releases the lease under its own holder (a no-op on a lease it does not have) and fails.
3. While the backup runs, renew the lease every 30 s, each renewal bounded at 10 s.
   A renewal that finds the lease lost (`ErrLeaseLost`) cancels the backup; a transient failure is retried at the next tick.
   A watchdog stops a backup that moves no record for 2 minutes (`ErrStalled`), counted afresh at the start of each step (the counts before the header, the stream, completing the backup) and at every write the S3 sink makes to the object store (`BackupStore.Open` takes a progress callback), so a record that fills several 8 MiB parts moves the watchdog once per write.
   Neither a crashed nor a stuck holder pauses the tenant's writes for much longer than the lease's ttl.
4. Stream the graph (`GraphSaver.Save`) into the backup's sink, record by record (the S3 adapter encodes and gzips them into the upload): in one read transaction pulling 500 records at a time, a header with the counts per label and per relationship type, then every node, then every relationship.
   The tenant's writes are paused, so the counts hold; a stream that disagrees with them, a label or relationship type outside `graphschema`, a value of an unsupported type or a relationship to another tenant's node fails the backup.
5. Confirm the lease is still held (one renewal), so no write can have changed the graph under the read, then complete the backup (`Close`, which returns the size the store keeps: the `bytes` of the result and of `continuo_catalog_backup_bytes`).
6. Release the lease.
   On any failure the lease is released first (on a context that is not cancelled, bounded at 10 s), then the backup is aborted, so nothing is stored and the tenant's writes resume without waiting on the store.
   A release that fails after the backup was stored keeps it a success; the lease then expires within its ttl.
   A shutdown cancels a backup in flight, which aborts and releases within catalog's drain window (half of `SHUTDOWN_GRACE`); a process that ends first leaves the lease to lapse within its ttl and the uploaded parts to a bucket lifecycle rule `AbortIncompleteMultipartUpload`.
7. After a stored backup only, delete the tenant's backups beyond the newest `CATALOG_BACKUP_KEEP` (see "Retention").

Each backup is logged with the same numbers its metrics carry (success at Info, skip at Info, failure at Error, or Warn when shutdown cancelled it) and observed by `BackupMetrics`.

The scheduler (`service/backup/scheduler.go`) computes the next slot in UTC and waits in chunks of at most a minute, reading the clock again each time.
It runs a slot only when it wakes within 5 minutes of it: a slot missed while catalog was down, or slept through by a suspended host, is logged as missed and not caught up, and the next slot runs.
A clock that steps back never repeats a slot.
At a slot it lists the tenants (`GraphTenants`) and backs each up in turn (`Taker.TakeEach`, the one loop over tenants, which `catalog-backup backup` uses too); one tenant's failure does not stop the others, and a tenant-list failure logs and waits for the next slot.
A run that outlasts the next slot skips it.
Each pod runs the scheduler: at a slot the pod that takes a tenant's lease first backs it up, and a pod that finds the lease held counts the tenant `skipped` (one that comes after the lease was released backups the tenant again, under the same key when in the same second).

### Format

One gzipped JSON-lines file per backup.
The S3 backup store applies the format (`catalog/adapters/s3/backup_store.go`, with the codec of `catalog/serialization/backupfile`); the backup service sees only records:

- **Header line:** `format_version` (1), `tenant_id`, `taken_at`, `catalog_version` (from the build info: the module version, else the VCS revision, else `unknown`), and the counts per label (`nodes`) and per relationship type (`relationships`).
- **One line per node:** `{"node": [<labels>], "props": {…}}`, every property.
- **One line per relationship:** `{"rel": <type>, "from": [<label>, <identity values>…], "to": [<label>, <identity values>…], "props": {…}}`, each end named by its label and the values of that label's identity properties (`graphschema.Identity`).

Every property value keeps its Neo4j type: a string, a boolean, null and a list are plain JSON; an integer is `{"$int":"<decimal>"}`, so no reader rounds it; a float is `{"$float":"<shortest exact text>"}`, with NaN, ±Inf and -0 kept; a datetime is `{"$datetime":"<RFC 3339 text>"}`, with nanoseconds — a datetime Neo4j stores with a fixed offset is written in that offset (`Z` for UTC), and one it stores with a zone name carries the name in brackets after it (`2026-10-30T02:00:00Z[UTC]`), since Neo4j holds those two as different values.
Any other type fails the backup, and so does a record whose line would exceed 64 MiB, the longest line the reader accepts (`ErrLineTooLong`), so no backup holds a line no restore loads.
The backup lease node (`(:Meta {key:'backup'})`) is neither exported nor restored, so a restore never brings back a held lease.

```
{"format_version":1,"tenant_id":"default","taken_at":"2026-10-30T02:00:00.5Z","catalog_version":"…","nodes":{"Node":1,"NodeVersion":1},"relationships":{"CURRENT":1}}
{"node":["Node"],"props":{"active":true,"code_version_promotion_seq":{"$int":"7"},"tenant_id":"default","unique_id":"analytics.table_a"}}
{"node":["NodeVersion"],"props":{"content_hash":"9f2c","tenant_id":"default","unique_id":"analytics.table_a"}}
{"rel":"CURRENT","from":["Node","analytics.table_a"],"to":["NodeVersion","analytics.table_a","9f2c"],"props":{"release_id":"r7"}}
```

The backup streams from end to end: catalog holds one page of records and one 8 MiB upload part at a time, whatever the size of the graph (`TestTake_MemoryDoesNotGrowWithTheCatalog` backs up a graph ten times larger within the same heap bound).

### Retention

After each stored backup, `prune` lists the tenant's backups newest first by the time each was taken and deletes all but the newest `CATALOG_BACKUP_KEEP`; the backup just stored always counts as one of them, even when the store holds backups dated after it.
A list failure deletes nothing, and a failed delete does not stop the others; neither fails the backup, and the next backup's retention catches up.
A hand-run backup prunes with the same keep.
Two backups of one tenant in the same UTC second share a key, and the later replaces the earlier.

### Restore

`backup.Restorer.Restore(key)` (`service/backup/restorer.go`) returns the graph of the tenant the key names to that backup:

1. Locate the key's tenant through the store (`BackupStore.Locate`; a key that is not a backup's is `ErrNotABackupKey`).
2. Read the backup once and check it whole (`BackupStore.Validate`, which the S3 adapter runs as `backupfile.Validate` over the decompressed stream) with no lease and no write: the header, every record against `graphschema` and the tenant, every identity value is text (the graph compares other values otherwise than their text, so `1` and `1.0` are one key and NaN matches nothing), no two nodes share an identity and no two processed-message markers a group and an outbox entry id, every relationship end against the nodes, and the counts.
   A backup that cannot be loaded exactly, or that names another tenant, leaves the graph untouched.
3. Take the tenant's lease (kind `restore`; `ErrSkipped` while another backup or restore holds it; an `Acquire` that fails otherwise releases under its own holder), renewed and watched as a backup's is.
4. Open the backup again (`BackupStore.OpenRead`) and compare its header with the validated one before wiping, so a backup deleted or replaced between the two reads leaves the graph untouched.
5. Delete the tenant's graph, apart from the lease node (`GraphLoader.Wipe`, in committed batches).
6. Load the backup (`GraphLoader.Load`): nodes in batches of 500, then relationships, each end matched by its label and identity within the tenant, every statement built from the schema's constants, never from the record's text; check that the graph holds exactly what was loaded; then run the startup migration (`InitSchema`), which brings a backup an older schema wrote to the current shape.
   It runs over every tenant from the operator's process, outside the backup gate, which is safe because on an already migrated graph each of its steps changes nothing.
7. Confirm the lease is still held, then release it.

The backup is read twice and never held whole.
A failure after the wipe returns `ErrPartialRestore`: the tenant's graph is partial and the migration has not run, and catalog writes into it again once the lease is released; running the same restore again repairs it, since a restore always wipes first.
A restore returns the tenant's graph to the time of the backup: the consumer groups are not rewound (their positions live in Redis, and the stream trimmer deletes entries every group has read), so versions of releases promoted after the backup, and failure precedents, fixes and PR outcomes recorded after it, are lost; the topology comes back with a re-announce of the live release.

### `catalog-backup`

The operator command `catalog-backup` (`catalog/cmd/catalog-backup`) ships in catalog's image (`/usr/local/bin/catalog-backup`) and runs in a catalog pod (`kubectl exec deploy/catalog -- catalog-backup …`); the dev image builds it to the same path, outside the source mount the compose stack puts over `/app/catalog`, so it runs as `catalog-backup …` there too.
After a change to `cmd/catalog-backup`, rebuild the image or run `go run ./cmd/catalog-backup` from `/app/catalog`.
It reads `NEO4J_*`, the S3 settings and `CATALOG_BACKUP_KEEP` from the pod's environment and nothing else of catalog's configuration.

| Command | stdout |
|---|---|
| `take [--tenant <tenant>]` | One JSON line per stored backup: `{"object_key","bytes","nodes","relationships","duration_seconds"}`. Every tenant the graph lists when `--tenant` is omitted; a tenant that fails or is skipped does not stop the others. A named tenant the graph does not list is exported as an empty graph, with a warning |
| `list [--tenant <tenant>]` | A JSON array of `{"key","size","last_modified"}`, newest first; a bare `list` covers the tenants the graph lists and warns when there is none |
| `restore <object key> --yes` | `{"object_key","tenant_id","nodes","relationships"}`; the tenant is the key's |

Exit codes: 0 done, 1 an error (a backup of several tenants goes on past one that fails), 2 usage (an unknown command or flag, `restore` without `--yes` or with `--yes=false`, a key outside `tenants/<tenant>/backups/catalog/`, a `--tenant` that is empty, `.` or `..`, or holds a `/`), 3 skipped (another backup or a restore holds a tenant's lease).
Arguments are checked before the command connects, with the S3 adapter's `BackupKeys` (`Locate`, `CheckTenant`), so a usage error needs no Neo4j or S3, and the command itself never parses a key.
A `--` ends the flags: what follows it is positional.
Diagnostics go to stderr.
`SIGINT`/`SIGTERM` cancel the work in flight: a backup aborts its upload and releases the lease.
A hand-run backup is not counted by the component's counters, and is counted by the last-success gauge, which reads the bucket.

### Metrics of the backup

Registered on catalog's `/metrics` only while `CATALOG_BACKUP_ENABLED` is true (`adapters/metrics/backup_metrics.go`):

| Series | Type | Meaning |
|---|---|---|
| `continuo_catalog_backups_total{outcome}` | counter | Backups this pod's scheduler ran: `success` (stored), `failure` (nothing stored) or `skipped` (the lease was held). The three series exist at 0 from registration |
| `continuo_catalog_backup_duration_seconds` | histogram (1 s … 2 h) | How long each stored backup held the tenant's lease, which is how long the tenant's writes waited |
| `continuo_catalog_backup_bytes` | gauge | Size of the last backup this pod stored |
| `continuo_catalog_backup_records{kind}` | gauge | Records of the last backup this pod stored: `node`, `relationship` |
| `continuo_catalog_backup_last_success_timestamp_seconds` | gauge | The oldest of the tenants' newest backups, in Unix seconds (0 for a tenant with none), read from the bucket when Prometheus scrapes, at most once a minute and bounded at 5 s, under Prometheus's default 10 s scrape timeout; so it counts a backup `catalog-backup` took and survives a restart. The read holds no lock: a scrape that comes during another's read serves the last value at once. A failed read logs at Warn and keeps the last value; with no tenant, or before the first read succeeds, it has no sample |

The chart README lists two alerts for installs that scrape: the newest backup older than 26 hours (paired with `absent()`), and catalog's memory near its limit.

## Background Loops

| Loop | Description |
|---|---|
| Redis consumer (`release.promoted:v1`) | Reads `release.promoted:v1` on consumer group `catalog-release-topology`; dispatches to `ReleasePromotedHandler` |
| Redis consumer (`release.promoted:v1` versions) | Reads `release.promoted:v1` on consumer group `catalog-release-versions`; dispatches to `ReleasePromotedVersionsHandler` |
| Redis consumer (`release.promoted:v1` contracts) | Reads `release.promoted:v1` on consumer group `catalog-release-contracts`; dispatches to `ReleasePromotedContractsHandler` |
| Redis consumer (`heal.triggered:v1` failure precedents) | Reads `heal.triggered:v1` on consumer group `catalog-heal-triggered-failure-precedents`; dispatches to `HealTriggeredFailurePrecedentsHandler` |
| Redis consumer (`fix.pr_opened:v1` fixes) | Reads `fix.pr_opened:v1` on consumer group `catalog-fix-pr-opened-fixes`; dispatches to `PrOpenedFixesHandler` |
| Redis consumer (`fix.pr_closed:v1` provenance) | Reads `fix.pr_closed:v1` on consumer group `catalog-fix-pr-closed-provenance`; dispatches to `PrClosedProvenanceHandler` |
| Marker sweeper (`pkg/retention.Sweeper`, target `processed_messages`) | Every `RETENTION_SWEEP_INTERVAL_MINUTES` deletes the `:ProcessedMessage` markers older than the longer of `RETENTION_DAYS` and the replay horizon, per tenant behind the backup gate, skipping a tenant whose lease is held |
| Backup scheduler (`CATALOG_BACKUP_ENABLED`) | At each slot of `CATALOG_BACKUP_SCHEDULE` backs up every tenant's graph and prunes each tenant's backups to the newest `CATALOG_BACKUP_KEEP` |
| Contract history sweeper (`pkg/retention.Sweeper`, target `contract_history`; only while `CONTRACT_HISTORY_RETENTION_DAYS` is above 0) | Every `RETENTION_SWEEP_INTERVAL_MINUTES` deletes the contract promotion edges older than the retention, never a node's two newest or its current one, and the stored contracts no edge or pointer then reaches, per tenant behind the backup gate |
| Live folder start-up rewrite (once) | Rewrites every file of each tenant whose live contracts folder was written with other publishing settings, retrying a failed pass every minute |

## gRPC Callers

| Component | Methods used |
|---|---|
| `ui` | `GetNode`, `GetNodeVersions`, `GetNodeDataContract`, `ListNodeDataContractVersions`, `GetNodeDataContractDiff` |
| `agent-remediation` | `GetNodeLocation`, `GetUpstreamChanges`, `GetNodeVersions`, `GetPrecedents`, `GetNodeDataContract` |
| `continuo CLI` | `GetNodeVersions`, `GetNodeVersionDiff`, `GetUpstreamChanges`, `GetCodeUnitVersions`, `GetPrecedents`, `GetNodeDataContract`, `ListNodeDataContractVersions`, `GetNodeDataContractDiff` |

catalog calls no other component over gRPC.

## Read-side query services (`service/queries/`)

CQRS read-side application services live under `catalog/service/queries/`, mirroring the write-side `service/handlers/` package.
Query services compose read-side stores; command handlers compose write-side stores through the unit of work.

The query services behind `CatalogQuery` are the code-version read paths (`CodeVersionQueryService`), the contract read paths (`ContractQueryService`) and the failure-precedent read path (`PrecedentQueryService`); `GetNode` and `GetNodeLocation` read through `NodeQueryRepository` directly.
Schedule graphs, topology tiles, run graphs, run lists and active-run drift are served by `run-controller` from Postgres (see `components/run-controller.md`, "Run and task reads" and "Schedule reads").

The live promotion seq of a tenant is written on its `:Meta {key:'current_release'}` in the same Neo4j transaction as the topology swap it numbers, and is `0` before the tenant's first promotion.
No catalog RPC reads it.
The seq a consumer compares against runs is `run-controller`'s `live_release.promotion_seq`.

The corrupt-artifact E2E test checks that the permanent dead letter names both the announced SHA-256 and the stored object's SHA-256, and that the live topology pointer remains unchanged.

### Drift contract

The drift seqs all come from `run-controller`: `GetScheduleGraphResponse.promotion_seq`, `GetRunGraph.latest_promotion_seq` and `ListActiveRunDrifts.latest_promotion_seq` are `run-controller`'s `live_release.promotion_seq`.
A run's own promotion seq is `run-controller`'s `runs.promotion_seq`, served by `run-controller`'s `GetRunGraph` and `ListActiveRunDrifts`; no `CatalogQuery` method serves a run's seq.
A run with `run_promotion_seq = 0` means **drift unknown** (the run names no release), a state distinct from a known seq.
The UI surfaces drift only for a *stale* run — one whose seq is below `latest_promotion_seq` — as a `source N releases behind latest` strip (`source 1 release behind latest` when N is 1); the unknown and up-to-date cases render no strip.
Seqs are positive, strictly increasing and allocated per announcement, so the gap between two seqs counts announcements, not only promotions that changed code.

## Topology swap pattern

`ReleasePromotionRepository.PromoteRelease` (invoked by `ReleasePromotedHandler`, on the transaction of a unit-of-work `Write`) replaces a tenant's live topology using a **retire, never delete** pattern.
A `:Node` carries the code-version `:CURRENT` pointer and the case base's `[:FAILED]` and `[:EDITED]` anchors; deleting it would erase all of them.
The `Write` has already locked the tenant's backup gate, so the swap's lock on `current_release` is the second lock its transaction takes.
The whole swap runs in that one transaction:

0. **Lock and decide.**
   `MERGE (m:Meta {tenant_id: $tenant_id, key:'current_release'}) SET m._lock = true RETURN m.release_id, coalesce(m.promotion_seq, 0)`.
   Setting a property takes the node's exclusive lock before the `RETURN` reads it, so a concurrent promotion of the tenant blocks on this statement until the first transaction commits and then reads the seq it wrote.
   `topology.DecidePromotion(liveSeq, liveReleaseID, seq, releaseID)` then returns `applied` when `seq > liveSeq`, `redelivered` when `seq == liveSeq` and the release is the live one, and `stale` otherwise (a lower seq, or an equal seq under a different release, which is also logged as an error).
   For `redelivered` and `stale` the swap removes the lock property and writes nothing else.
   The order promotions arrive in therefore never matters.
1. **Retire** — every `:Node` of the tenant the release does not carry (or that has no `unique_id`): `SET active = false`, `retired_at = $now` when it was live (an already-retired node keeps its `retired_at`), and `DELETE` its outgoing `:DEPENDS_ON`, which describe the live topology only.
   The node keeps its properties, its `:CURRENT` version, its `:FAILED` failure precedents and the `:EDITED` edges of its fixes.
2. **Upsert** — `MERGE (n:Node {tenant_id, unique_id})` for every node of the release, refreshing every property (`content_hash` included, changed or not), `release_id`, `active = true` and `retired_at = null`.
   A node that is back in the release comes back live.
   The refresh covers `node_type` and `project_name` too, so an `unknown-external` node that a later release builds with a model becomes that model in place: one `:Node` holds the `unique_id`, and the readers keep their edges.
   A node that was a model and later becomes an `unknown-external` node (nothing builds the table any more) keeps its code versions and its `:CURRENT` edge in the same way: the swap refreshes its properties in place, and the versions path writes no version for an `unknown-external` node.
   An `unknown-external` node no node of a later release reads is not in that release's artifact and is retired like any node the release drops, keeping its `node_type`.
   `changed_node_ids` sets only the version writer's `healed` qualifier; no `:Node` write branches on it.
3. **Clear outgoing edges** of the release's nodes: `MATCH (a:Node {tenant_id, unique_id})-[r:DEPENDS_ON]->() DELETE r`.
4. **Rebuild `:DEPENDS_ON`** from each node of the release to its upstreams among the live nodes (`WHERE b.active = true`): by this statement the live nodes are exactly the release's, so an upstream that is retired, or that the graph does not hold (a dependency outside this topology), draws no edge.
5. **Record** — set `release_id`, `promotion_seq` and `updated_at` on the tenant's `current_release` and remove the lock property.

The live promotion seq is committed atomically with the topology it numbers, and with the message's marker.

Reference impl: `catalog/adapters/neo4j/release_promotion_repository.go` (`PromoteRelease`).

**Design constraint for any topology-write path:** any handler that changes a tenant's topology MUST follow the same pattern.
Truncate-and-load is not safe in this graph because it destroys the code-version pointers and the case-base anchors that hang off `:Node`.

When the Neo4j Go driver binds `time.Time` parameters into Cypher, it uses `Location().String()` as a timezone identifier and rejects `"Local"`.
Always pass `now.UTC()` at the boundary.

## Configuration

| Env | Default | Meaning |
|---|---|---|
| `NEO4J_URI`, `NEO4J_USER`, `NEO4J_PASSWORD` | required | Neo4j connection |
| `REDIS_HOST`, `REDIS_PORT`, `REDIS_PASSWORD` | required | Redis connection |
| `REDIS_USERNAME` | empty | Redis login (`continuo_catalog` in the shipped manifests in `perComponent` mode); empty signs in as the default user |
| `REDIS_ACL_MODE` | `shared` | `perComponent` makes the component refuse to start unless its login is fenced to its own keys (see `docs/arch/04-component-ownership.md`, "Credential Convention"); any other value fails the start. The chart publishes it on the shared ConfigMap from `credentials.redis.mode` |
| `S3_ENDPOINT_URL`, `S3_BUCKET`, `AWS_DEFAULT_REGION` | required | Object storage; `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` optional |
| `GRPC_PORT` | `50052` | gRPC listener |
| `HTTP_PORT` | `8087` | Health listener |
| `METRICS_PORT` | `9464` | Prometheus listener |
| `RETENTION_DAYS` | `7` | Marker retention, raised to the 30-day replay horizon when shorter |
| `RETENTION_SWEEP_INTERVAL_MINUTES` | `60` | How often the marker sweeper runs |
| `SHUTDOWN_GRACE` | `15s` | Bound of the graceful shutdown |
| `LOG_LEVEL` | `INFO` | Log level |
| `CATALOG_BACKUP_ENABLED`, `CATALOG_BACKUP_SCHEDULE`, `CATALOG_BACKUP_KEEP` | `true`, `0 2 * * *`, `7` | The scheduled backup (see "Backup: the scheduled backup and the restore") |
| `WAREHOUSE_ENGINE` | `postgres` | The install's warehouse engine (the chart's `validation.engine`), from which the published `servers` entry takes its `type`: `postgres` (or empty), `trino` or `duckdb`; any other value stops startup |
| `CONTRACTS_SERVER_HOST`, `CONTRACTS_SERVER_PORT`, `CONTRACTS_SERVER_DATABASE` | empty, `0`, empty | The warehouse entry of the live folder's files (the chart's `contracts.publish.server.*`). A host that is empty or blank after trimming publishes no `servers` entry, and the port and database are not read. With a host, a port outside 1 to 65535 or a database blank after trimming stops startup. The host and database are published trimmed. The chart fills an empty database from `validation.warehouseDatabase` |
| `ONTOLOGY_BASE_URL` | empty | The address the ontology links of published contracts start with (the chart's `contracts.ontology.baseUrl`). Empty, or an absolute `http` or `https` URL with a host name, no credentials, no query, no fragment and no whitespace or control character, with one trailing `/` trimmed; any other value stops startup with a log naming the key. catalog does not read `ONTOLOGY_ENABLED`: a bundle with no ontology release has no ontology version and nothing to resolve in catalog. |
| `CONTRACT_HISTORY_RETENTION_DAYS` | `0` | Days of contract history the contract history sweeper keeps (the chart's `catalog.contractHistory.retentionDays`), a whole number from 0 to 36500; 0 keeps every version and starts no sweeper; any other value stops startup |

A missing required value, or a value catalog cannot honour, stops startup with a log naming every such key.

## Reliability Patterns

- **Processed-message markers**: each consumer group records the message it processed as a `:ProcessedMessage` marker in the same Neo4j transaction as the message's writes, found by `(tenant_id, group, message_id)` or, when the message carries one, `(tenant_id, group, outbox_entry_id)`, so a redelivery or a re-XADD of the same outbox row under a fresh message id is acknowledged without being written twice.
  Each group names its own markers, so the three groups on `release.promoted:v1` keep theirs apart.
- **One transaction per write**: a message's data and its marker commit together or not at all, so a failure leaves nothing to reconcile and the message replays.
- **Writes serialise per tenant behind the backup gate**: two pods racing on one message write it once; a backup or a restore sees a graph no write changes under it; the marker sweeper never deletes markers a restore is loading.
- **The live folder never goes backwards**: a rewrite runs under the tenant's live-folder lease (never taken while a backup or a restore holds the tenant's lease), writes nothing for a promotion at or below the folder's watermark or older than the newest recorded contract promotion, and writes its final index last, so a late or repeated promotion never puts an old contract back and a failed rewrite is repaired by the next one.
- **Topology reconciliation**: the promoted topology artifact named by `release.promoted:v1` is authoritative for the tenant's live topology; nodes missing from it are retired automatically and kept with their history.
- **Tenant from the message**: a message that names no tenant is dead-lettered as permanent, so nothing is written under no tenant.
- **A crashed or stuck backup cannot stop writes for long**: the lease expires two minutes after its last renewal, and a backup that moves nothing for two minutes is stopped and releases it.
- **No coupling to `run-controller`**: catalog sends `run-controller` no event and makes no gRPC call to it; both read `release.promoted:v1` on groups of their own, and `run-controller` plans every run and reads every schedule name from its own copy of the topology.
