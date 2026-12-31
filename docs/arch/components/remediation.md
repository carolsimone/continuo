# remediation
One sentence per line, so git merges edits to different sentences.

## Purpose

`remediation` is the triage gate for the failed nodes of a candidate release's release check.
It consumes `release.rejected:v1` — candidate-release rejections only; the failure of a fix's release check never rides this stream, whatever caused it, so this component never classifies one — fetches the execution log from S3 for each failing node, and deterministically sorts the failure into a category.
Every classification decision — whether the outcome is to emit a trigger or to drop the failure — is recorded in Postgres so that no dropped failure is invisible.
Classification is per node; emission is per release.
Once every node of one rejection has been classified, the component enqueues **one** `heal.triggered:v1` trigger carrying every node it newly recorded in a `nodes[]` array, so the downstream agent works a whole rejected release at a time and answers it with one fix and one pull request.
A node it drops is carried too, marked `unfixable` with its reason, so the agent can hand it over and the release page can say why no fix was proposed.
It also consumes `round.requested:v1` — release-controller's enveloped "try again", carrying a rejected release's stored rejection unchanged and the next `round` — and classifies that rejection with the same code, so a retry walks the same path as the original rejection, one round later, and emits its own single trigger for that round.
Each trigger is stored under the tenant of the message it answers.

**Runtime**: Go component.
HTTP `/healthz` on port 8090.
Depends on Postgres (`continuo_remediation`), Redis, and S3, and on the install key the tenants' sealed files are keyed from (`OBJECT_ENCRYPTION_KEY`).

## Owned Storage

Postgres database `continuo_remediation`.
Tables:

| Table | Purpose |
|---|---|
| `classification_decision` | One row per classified node per stage per round. Records `source` (`parse`, `validation`, `compile`, `seed_build`, or `duplicate_table`), `release_id`, `round` (default `1`; the release's round this decision belongs to — a human's "try again" on a rejected release starts a new round), `node_id`, `category`, `error_signature`, `decision` (`emit` or `drop`), `reason` (matched rule, e.g. `infra:connection_refused`), `dbt_log_uri`, and `created_at`. Natural key `(source, release_id, round, node_id)` gives idempotency: a redelivered rejection or retry neither re-records nor re-emits, while a later round classifies the same node into its own fresh row rather than colliding with an earlier round's. |
| `remediation_outbox` | Transactional outbox; one row per `heal.triggered:v1` trigger — one per (release, round) that newly recorded at least one node — its payload stored under the tenant of the consumed message (`pkg/outbox.WrapTenant`), drained by the outbox publisher, which wakes on commit and polls every 5 seconds as a fallback. |
| `message_processing` | FK target of `remediation_outbox.message_processing_id` (canonical outbox table shape). Not used for inbound consumer dedup; inbound idempotency is enforced by the `classification_decision` natural key `(source, release_id, round, node_id)`. |

The component opens `continuo_remediation` through `pkg/db.Connect` (`POSTGRES_DB` is optional and defaults to `continuo_remediation`).
The pool allows 10 open and 5 idle connections; `DB_MAX_OPEN_CONNS` and `DB_MAX_IDLE_CONNS` override them (see `docs/arch/04-component-ownership.md`, "Postgres Connection Convention").
Connections live 30 minutes and idle ones 5 minutes.
`DB_SSLMODE` is honoured.
The outbox relay holds one more connection, a dedicated `LISTEN` on `remediation_outbox`, outside the pool.

The `classification_decision` table is append-only and auditable: it contains every decision, including dropped infra failures, so the full triage history is queryable without needing downstream systems.

## Inbound Interfaces

### Redis consumer

| Stream | Group | Description |
|---|---|---|
| `release.rejected:v1` | `remediation-release-rejected` | Emitted by release-controller when a release fails at any leg of its release check (parse, compile, table_check, seed_build, or validation). The `stage` field in the payload determines how each failing node is classified. Each message carries one or more failing nodes (one per node for parse, one for compile, one per seed for seed_build, one per model for validation); the handler processes each node independently. A `reason` the `reject_reason` vocabulary marks not healable (such as `parse_rehearsal_failed`, `artifact_upload_failed` or `upstream_build_from_prod_failed`) is excluded entirely at the inbound adapter, before any evidence is built, and so is a validation entry whose `validation_op` is `build_from_prod` — see "Not-healable reasons and nodes built from production" below. |
| `round.requested:v1` | `remediation-round-requested` | Emitted by release-controller when an operator retries a rejected release (`POST /releases/{id}/retry-remediation`). The entry carries `events.Envelope` and a payload of `release_id`, `round` (2 or more) and `rejection`, release-controller's own stored `release.rejected:v1` payload, unchanged. `newRoundRequestedHandler` decodes it with `events.DecodeRoundRequested`, dead-letters as permanent an entry that does not decode or whose envelope names no tenant, and classifies the `rejection` with the same code as `release.rejected:v1` (`classifyRejectionBody`), stamped with the retry's round and stored under the envelope's tenant. |

### HTTP (port 8090)

Two health endpoints backed by the `pkg/liveness` registry, with readiness and
liveness deliberately split:

- `GET /healthz` — readiness.
  Fails (503) when the `release.rejected:v1`
  consumer or the outbox publisher has exited with an error, the consumer
  read-loop heartbeat has gone stale, **or** any dependency probe (Redis,
  Postgres) fails.
  A dependency outage pulls the pod out of the Service
  endpoints so no traffic is routed to it.
- `GET /livez` — liveness.
  Fails (503) **only** for worker/heartbeat failures —
  dependency probes are excluded, so a Redis/Postgres outage does not restart a
  pod whose consumer is already retrying, while a dead or wedged consumer does.

The Kubernetes `readinessProbe` points at `/healthz` and the `livenessProbe` at
`/livez` (`deploy/continuo/values.yaml`: `probePath: /healthz`,
`livenessPath: /livez`).

At startup the health server comes up before the first dependency connection, so `/livez` answers while the process waits for Postgres (`pkg/db.Connect`) and for Redis (`pkg/redis.WaitForRedis`: 1 s → 10 s backoff, 5-minute budget; a Redis error reply such as `WRONGPASS` exits at once; in `REDIS_ACL_MODE=perComponent` the permission fence runs next and stops the start when the login reaches keys outside its own, see `docs/arch/04-component-ownership.md`, "Credential Convention").
A `startup` gate (`liveness.Registry.AddStartupGate`) holds readiness at 503 until its consumers are running.

### Metrics endpoint

`remediation` serves Prometheus metrics at `GET /metrics` on `METRICS_PORT` (default `9464`), a listener of its own that is bound during startup; the component refuses to start when the port is taken.
It emits `continuo_consumer_handler_duration_seconds`, `continuo_consumer_dead_letters_total`, `continuo_consumer_infra_pauses_total`, `continuo_consumer_lag` and `continuo_consumer_pending` for every consumer group it runs; `continuo_outbox_published_total`, `continuo_outbox_publish_failures_total`, `continuo_outbox_backlog`, `continuo_outbox_oldest_open_age_seconds` and `continuo_outbox_dead_letters` for `remediation_outbox`; `continuo_remediation_classified_total{decision,reason}`, which counts the classifier's decisions: each failing node of a rejected release once, when its decision is recorded, with `decision` `emit` or `drop` and `reason` the family of the rule that matched (`infra`, `parse`, `logic`, `test` or `unknown`, so the label holds five values at most); and `go_sql_*` for its Postgres pool, plus the Go runtime and process collectors.
The decisions are counted after the transaction that records them has committed, so a rollback counts nothing and the redelivery that records them counts them once, and a node already recorded for its release and round counts nothing when its rejection is delivered again.
Every series also carries `component=<name>`.
Lag, pending and backlog are read at scrape time with a 2-second budget.
See `docs/arch/metrics.md` for the series, labels and chart values.

## Outbound Interfaces

### Redis producer

| Stream | Consumed by | Emitted when |
|---|---|---|
| `heal.triggered:v1` | `agent-remediation` (group `agent-remediation-heal-triggered`), `catalog` (group `catalog-heal-triggered-failure-precedents`, case base) | At least one node of the rejection has not been seen before within its round (first insertion in `classification_decision` for that `(source, release_id, round, node_id)` key) — a later round reclassifies the same node as a fresh first-insertion, independent of an earlier round's row. Exactly one message is emitted per (release, round), carrying every such node in `nodes[]`, emitted and dropped alike; a dropped node is marked `unfixable`. A redelivery that records nothing new emits nothing. |

All events are written to the outbox inside the same transaction as every `classification_decision` insert of that rejection, and published with a deterministic `event_id` keyed on `(release_id, round)` for consumer-side dedup.

Calls no gRPC services.
Exposes no gRPC services.

## Failure Taxonomy

The domain classifier (`remediation/domain/failure/classify.go`) applies a fixed, ordered rule set.
Precedence: `infra_transient` is checked first so a genuine infrastructure failure is never mislabelled; then `test`, then `logic`; anything unmatched falls to `unknown`.
The classifier is pure and never errors.

| Category | `decision` | Signal |
|---|---|---|
| `infra_transient` | `drop` | Unambiguously infrastructure: connection refused, could not connect to database, OOMKilled, ImagePullBackOff / back-off pulling image, InvalidAccessKeyId / AccessDenied (S3 credentials). Exactly four hard-drop families. |
| `test` | `emit` | dbt test assertion failures: "failure in test", "configured to fail if". |
| `logic` | `emit` | SQL/model defects: relation/object does not exist, compilation error, syntax error, missing ref, type mismatch, ambiguous column. |
| `unknown` | `emit` | Everything else — including the ambiguous resource/permission class (statement timeout, permission denied, deadlock, generic out-of-memory) and an unreachable log (`unknown:log_unavailable`). |

A dropped node is still recorded and forwarded on the trigger, marked `unfixable` (`model.HandoverReason`, the `handover_reason` vocabulary): `classifier_infra` for an `infra_transient` failure and `classifier_unhealable_parse` for a parse failure of a kind not healable, with the failure's key error line (`Classification.Excerpt`, the parser's detail for a parse node) as its detail, cleaned of credentials and email addresses (`Classification.UnfixableDetail` runs `sanitize.Text` over it, which replaces them with `[redacted:secret]`, `[redacted:key]` or `[redacted:email]`, then caps it at 4 KiB), or the matched rule (`Reason`) when the classification holds no line; the rule stays in the node's `reason` and in `classification_decision`.
agent-remediation hands such a node over without a model call, and catalog records no precedent for it.

**Under-drop policy**: only the four confidently infrastructure signal families are dropped.
All ambiguous cases, including signals that might be infra-related but could also be a model problem, fall through to `unknown` and are emitted.
Uncertainty flows to the agent; only confident infra is marked unfixable.

A failure of a fix's release check never reaches this classifier at all: `release.rejected:v1` is candidate-only, so the outcome of a fix's release check travels solely on `release_check.finished:v1` — a stream this component does not consume — and agent-remediation's own gate poller learns the verdict by polling the run it submitted.

A log that cannot be read for good (a URI that names no object, a missing object, one larger than 64 MiB, one in a tenant's sealed folder that does not open with the tenant's key, `sealed.ErrUnreadable`, or a key in the tenants' folder that names no tenant, `tenantfiles.ErrNotATenantKey`) is treated as an empty log and classified `unknown:log_unavailable` with `decision=emit`.
A zero byte in a log, or in the message of a run result (written there as the JSON escape `\u0000`), is read as `�` (U+FFFD), since Postgres stores none and the heal trigger carries the text (`pkg/pgtext`).
The log reader (`adapters/s3/log_reader.go`, over the `objectstore.Reader` role) reads through the sealed store `main` builds over the `pkg/objectstore` client (`pkg/objectstore/sealed.Store`), so a failed-log copy or a run result, which execution-controller stores sealed in its tenant's folder (`tenants/<tenant>/logs/`, `tenants/<tenant>/run-results/`), reads as its plaintext; the client signs with static credentials when both access keys are set, and with the AWS SDK's default credential chain otherwise.
The sealed store derives each tenant's key from the install key, `OBJECT_ENCRYPTION_KEY` (or `OBJECT_ENCRYPTION_KEY_FILE`), a credential holding the standard base64 of 32 bytes, which the chart takes from its Secret `<release>-object-encryption` or from `objectEncryption.existingSecret`; without it, or with any other value, the component refuses to start, naming the variable and never its value.

A `duplicate_table` rejection never reaches this table: `ClassifyDuplicateTable` returns a fixed `logic`/`emit` classification directly from the evidence, with no log fetch at all — the rejection happens at parse time, before any Job runs, so there is no dbt log to scan.

A `stage="parse"` rejection likewise never reaches this table: `ClassifyParse` classifies from the contract kind alone, with no log fetch and no substring rules.
`invalid_sql` and `unqualified_reference` are `logic`/`emit` (reason `logic:<kind>`, signature keyed on the kind and node id, excerpt the parser's own detail text); any other kind is `unknown`/`drop` with reason `parse:not_healable` — a path that covers only a producer newer than this build, since topology-controller reports failed nodes only for the two healable kinds and release-controller forwards each node's kind as it receives it into the `stage="parse"` per-node entries.

## Error Signature Normalization

The signature is derived from one piece of the log: the key error line (`keyErrorLine`, `remediation/domain/failure/classify.go`), which is also the `error_excerpt` carried on the trigger and recorded in the case base.
It is the first line mentioning "error" or "failure" (else the first non-blank line), with ANSI colour codes removed — except when that line is dbt's lead-in `[ERROR]: Encountered an error:`, which precedes every error dbt reports and says nothing about the failure.
Keyed on the lead-in, every failure a node ever raised would share one signature, which is how unrelated compile errors once exhausted the agent's tries and polluted precedent lookup.
When the error line is the lead-in, the key is the message block after it: its consecutive non-blank lines up to the next timestamped log line, at most three, joined with a space — for a compile failure, `Compilation Error in model <name> (models/<name>.sql) <detail> line N`.
A log that ends at the lead-in keys on the lead-in itself.
Fixture tests under `remediation/domain/failure/testdata/` pin the key line for verbatim logs captured from real dbt Jobs, and the compile e2e test asserts the excerpt on a live rejection.

`NormalizeSignature` (`remediation/domain/failure/signature.go`) then produces a stable dedup key from that text.
It strips the parts that do not identify the failure itself:

- The database's echoed statement: everything from a `LINE <n>:` marker that **opens its own line** to the end of the message, newlines included.
  Cut **first**, before the normalizations below.
- The node dbt names around the message: ` in model <name> (<path>)` in the heading, the closing line `compiled code at <path>`, and the node's own line in the list of what the failure came through (`> called by model <name> (<path>)`).
  A macro in that list stays, because it is part of the reason.
  A heading with no message under it keeps the name, because nothing else in it tells two failures apart.
- Candidate schema names (`candidate_<hex>`  → `candidate_schema`)
- UUIDs and invocation IDs
- ISO timestamps and clock times
- Row counts ("got 14 results" → "got N results")
- Source line/column positions
- Remaining standalone digit runs

The echoed statement matters as much as the volatile tokens.
Postgres appends the failing statement to its error as `LINE n: <sql>`, and for a model build that statement is `CREATE TABLE "<schema>"."<node>" AS (SELECT ...)` — so it embeds the failing node's **own relation name**, plus a caret line whose indentation tracks that name's length.
Keeping it keyed the signature on the victim rather than on the fault: two models broken by a single upstream change signed differently, and `SharedUpstreamCause` in `agent-remediation` — which clusters only on identical signatures — could never group them, so the shared cause was repaired once per victim instead of once at the source, silently.
Everything the database says *ahead* of the marker is the diagnosis and is kept, so distinct faults (a missing column vs a missing relation, or two different tokens named by `at or near "x"`) still sign distinctly.
The line anchor is what keeps the cut to echoed context: an engine that states the position inline instead of on its own line — Trino's `Query failed: line 5:8: <diagnosis>` — keeps its whole message, and that position is normalized with the other line/column numbers below rather than taking the diagnosis with it.

The node dbt names is dropped for the same reason.
A release check's models and snapshots are built by the team's own dbt, which writes `Database Error in model <name> (<path>)` above the database's message and `compiled code at <path>` under it, so two models broken by one upstream change differ in both lines.

After stripping, it folds the category with the normalized error text and returns a SHA-256 hex digest.
The same underlying error yields an identical `error_signature` in two different releases, and also across two different nodes that failed for the same reason — which is what lets the downstream agent correlate recurring failures and group co-caused ones.

## Key Flows

### Not-healable reasons and nodes built from production

Before any `FailureEvidence` is built, the inbound adapter (`release_rejected_binding.go::evidenceFromRejected`) checks the payload's `reason` — one of the `reject_reason` vocabulary values release-controller emits, declared in `pkg/streams/contract.yaml` and generated into `pkg/domain/model`: a reason the vocabulary declares and marks not healable (`pkg_model.RejectReason.IsValid()` and not `Healable()`: `parse_rehearsal_failed`, `artifact_upload_failed`, `invalid_contract`, `invalid_artifact`, `internal_error`, `unbuildable_cross_project_upstream`, `nothing_to_validate`, `upgrade_interrupted`, `upstream_build_from_prod_failed`, `production_tables_not_checked`, `candidate_schema_not_created`, `recipe_refused`, `job_out_of_memory`, `job_size_over_maximum`) short-circuits to an empty evidence list, so the consumer ACKs the message having produced nothing at all — no `classification_decision` row, no `heal.triggered:v1` trigger.
The rejection code (`classifyRejectionBody`) logs every rejection that yields no evidence, whichever drop below caused it, with one DEBUG line, `release rejection has no failed node to classify`, carrying `stream`, `release_id`, `stage` and `reason`.
A reason that is empty, or that this build does not declare, is not dropped here: its stage decides.
None of the dropped reasons is a model defect a fix could repair: an `invalid_contract` is a dbt node's or a Python node's contract that breaks the ODCS contract rules, or a seed whose declared columns differ from its CSV header, which its author fixes with the same checks CI runs (`continuo-contracts dbt check` for a dbt project, `continuo-runtime validate` for a Python one), an `invalid_artifact` is a manifest or Python bundle the release ships unreadable or invalid, an `internal_error` is continuo's own failure, and an `upstream_build_from_prod_failed` is the production table of an unchanged upstream that the release check could not build from, which a run of that node settles, and a `candidate_schema_not_created` is a candidate schema the warehouse refused (a missing right, an unreachable warehouse), before any node of the leg ran.
A `production_tables_not_checked` is a table check that could not learn which tables production holds (an unreachable warehouse, a lookup a project's login may not make), before the check planned its candidate build, and its rejection names no node.
A `recipe_refused` is a Job the worker refused by a rule of its own settings (a secret role the project does not map, an image named by no digest), which a setting or a new release fixes.
A `job_out_of_memory` is a Job killed at its memory limit, which an admin raises in the worker's settings.
A `job_size_over_maximum` is a node whose team asks for more memory or CPU than the maximum an admin set for its project, which the team lowers or the admin raises.
`parse_rehearsal_failed` and `artifact_upload_failed` are `stage="compile"`, but neither is a model defect: a parse-rehearsal miss is a project *property* (partial parsing disabled, or an `env_var()` read at parse time that differs between compile and run pods) and an artifact-upload failure is continuo-internal: no change to the dbt project fixes either, so proposing a heal would misdirect the agent onto SQL that was never the problem.
`compile_failed`, `seed_build_failed`, and `validation_failed` resolve to their release check leg; `stage="parse"` resolves to `SourceParse`; the stage-less `duplicate_table` resolves to its own source from `reason`.
`sourceFromPayload` drops a stage it does not know, and a stage-less reason other than those four (`ok=false`): it produces no evidence, no `classification_decision` row, and no trigger.
Within a forwarded rejection, a `per_node[]` entry whose `validation_op` is `build_from_prod` (`pkg_model.ValidationOpBuildFromProd`, of the contract's `validation_op` vocabulary) is never evidence: that node is an unchanged upstream validation built from its production table, and no change to the release's code fixes a build from production.
Nor is a failed entry of a validation rejection that the rejection's `failing_nodes` leaves out (when the payload names `failing_nodes`): release-controller leaves out of `failing_nodes` every unchanged upstream, including one production has no table for, which the check built from its own unchanged code with `validation_op` `build_from_sql`.

A `stage="parse"` rejection is classified by `ClassifyParse` from the evidence alone, with no log fetch: the contract kind topology-controller assigned the node — a `model.ParseFailureKind`, the `parse_failure_kind` vocabulary generated into `pkg/domain/model` so the classifier's domain package names it without importing the stream contract — already says whether a source change can fix it, so no text rule runs.
`invalid_sql` and `unqualified_reference` are `logic` and emitted (reason `logic:<kind>`, signature keyed on the kind and node id, excerpt = the parser's detail); any other kind is dropped with reason `parse:not_healable`.
`invalid_contract`, `invalid_artifact` and `internal_error` never reach this step: the inbound adapter drops those reasons, which are not healable.
`ClassifyParse`'s own drop path is reached only by a producer newer than this build: topology-controller reports failed nodes for the two healable kinds (from `UnqualifiedTableReferenceError` and `InvalidCompiledSqlError`) and for invalid contracts, whose rejection carries the reason `invalid_contract` and is dropped by the adapter, and release-controller forwards each node's kind as it receives it (`handleParseFailed`).

### On `release.rejected:v1` and `round.requested:v1` — classify per node, emit once per release

`release.rejected:v1` carries the rejection as its `payload`; `round.requested:v1` carries it unchanged as `rejection` inside its enveloped payload, with the round beside it.
The rejection consumer (`newRejectionHandler`) takes the tenant from the message's `tenant_id` field, the default tenant when it names none.
The retry consumer (`newRoundRequestedHandler`) takes the envelope's tenant and the retry's round.
Both pass the rejection to `classifyRejectionBody`, which builds the evidence and calls `handlers.ClassifyRejection` with the tenant, so nothing below the inbound adapters can tell which stream a rejection arrived on.

```
0. Exclude a reason the contract declares and marks not healable entirely
   (see "Not-healable reasons and nodes built from production" above) — ACK with no evidence built.
1. Parse the event; extract stage ("parse" | "compile" | "seed_build" | "validation") and,
   for each entry in per_node where status="failed", validation_op is not build_from_prod
     and, for a validation rejection that names failing_nodes, failing_nodes names it:
   build FailureEvidence {source (derived from stage), release_id,
   round, node_id, dbt_log_uri, run_results_uri,
   candidate_artifact_uri, repo, commit_sha, code_bundle_uri, parse_kind,
   detail}. parse_kind and detail are threaded straight from the payload's
   per_node entry's kind/detail fields (set only for source=parse) — the
   contract kind topology-controller assigned the node, and its parser's own
   error text, carried inline because no Job ran and so no log exists.
   round is 0 on the evidence of a release.rejected:v1
   rejection, and a retry stamps its own round on it; ClassifyRejection
   normalizes an unset or zero round to 1 before anything downstream reads
   it, so round 1 and "no round at all" are handled identically.
   When `stage` is absent, the `reason` field is used as the source fallback.
   For source=duplicate_table, FilePath/Project (the rename target),
   OtherProject/OtherFilePath (the competing claimant), and RelationID (the
   contested physical relation, distinct from node_id whenever the target
   carries an alias) are threaded straight from the payload's per_node entry,
   the same way seed_build's are (step 2c). release-controller emits a
   per_node entry for a duplicate_table claim only for a two-claimant
   RELATION collision — a rename fix can only ever target one
   competitor, and no rename can clear an identity collision (two nodes
   sharing a unique_id) at all — so a three-or-more-way relation collision or
   any identity collision has no per_node entry and this loop never visits
   it: no FailureEvidence, no classification_decision row, and no
   heal.triggered:v1 trigger for that claim, even though it still
   appears in the release's error_detail and failing_nodes.
1b. For source=duplicate_table: skip steps 2–2c entirely — the rejection
    happens at parse time, before any Job runs, so there is no dbt log or
    run_results to fetch — and classify directly via
    ClassifyDuplicateTable(ev), which keys the signature on ev.RelationID
    (falling back to ev.NodeID when empty, for a trigger predating the
    field), straight to step 3's Category/Signature/Decision/Reason. Keying
    on the relation rather than the target's own node id matters because the
    target flips between releases (Target prefers whichever project the
    release actually changed): keying on node id would fork one recurring
    collision into two signatures the moment the changed project alternates.
1c. For source=parse: skip steps 2–2c entirely — the rejection happens before
    any Job runs, so there is no dbt log or run_results to fetch — and
    classify directly via ClassifyParse(ev), straight to step 3's
    Category/Signature/Decision/Reason. FilePath, Project, and NodeType are
    threaded from the payload's per_node entry the same way seed_build's and
    validation's are (step 2c), except the source is topology-controller's
    own failed_nodes report rather than the candidate topology — a failed
    parse never produces one.
2. Fetch dbt log text from S3 at dbt_log_uri, opened with the tenant's key.
   - If not found, too large or a sealed log that does not open: logText = "" (→ unknown:log_unavailable).
   - If transient S3 error: return error (message stays in PEL, retried).
2b. If run_results_uri is set: fetch + parse the structured validation result
    (schema_version/status/message/failures/unique_id) via `pkg/validationresult`,
    the shared Go implementation of this wire contract (also used by
    execution-controller). A candidate is accepted only when its schema_version
    matches the contract and its status is one of success | error | fail |
    skipped; anything else — no run_results, no matching JSON object, a wrong
    schema_version, or an unsupported status — is treated the same as a parse
    failure. A transient S3 error returns (retried); a parse failure logs and
    leaves structured=nil (text-log fallback).
2c. Source-path resolution by stage:
    - compile: call ExtractDbtFilePath(logText) to derive the offending
      project-relative source file path from the dbt error output (the log
      names the file as “models/…​.sql”). Compile failures use a synthetic
      project-name NodeID (not a real dbt node) so the log is the only source.
      Result is threaded into FailureEvidence.FilePath.
    - seed_build: the release.rejected:v1 per-node payload carries file_path
      and project from the candidate topology (OriginalFilePath and ProjectName
      on release.Node). These are parsed by the release_rejected_binding adapter
      into FailureEvidence.FilePath and FailureEvidence.Project, and forwarded
      into the heal.triggered:v1 trigger. This allows the agent to
      locate the source file without a `GetNodeLocation` round trip to
      catalog, which is critical for newly-added seeds that exist only in
      the candidate release and are therefore absent from the promoted
      topology `GetNodeLocation` serves.
    - validation: the release.rejected:v1 per-node payload carries node_type,
      file_path, and project from the candidate topology (NodeType,
      OriginalFilePath and ProjectName on release.Node), decoded by the same
      release_rejected_binding fields as seed_build's and forwarded onto the
      trigger. node_type is what lets the agent pick the right type before any
      read: a python node's validation failure is repaired in the contract yaml
      declaring it, not in a SQL file, and its candidate artifact is a JSON
      validation spec, so the agent's empty-artifact skip never fires for it.
      file_path/project give
      the agent the path THIS candidate declares, which `GetNodeLocation` cannot:
      a rejected release is never promoted, so the promoted topology it serves
      holds nothing for a newly-added node and the previous release's path for a
      node whose candidate moved it.
3. ClassifyWithStructured(ev, structured, logText) → Category, Signature, Decision,
   Reason, Excerpt (pure, deterministic). Prefers the structured record: status=fail
   → test; status=error → message through the infra/logic rules. Falls back to the
   text-log Classify path when structured is nil or carries no message. Excerpt is
   the key error line the signature was derived from, capped at 4 KiB.
3a. Steps 1–3 run for EVERY failing node of the message before any write, so the
   whole rejection is classified in memory first and the emit below can carry
   the release's complete failing set.
4. Open ONE transaction for the whole rejection:
   a. For each classified node, upsert classification_decision
      (source, release_id, round, node_id).
      - If already exists (redelivery, or a re-read of this exact round): inserted=false
        → that node does not join the batch. A later round's row has a different
        round, so it is never mistaken for an earlier round's decision.
      - A node joins the batch when inserted, emit and drop alike, so a
        redelivery of a fully-recorded rejection produces an empty batch and
        emits nothing. A dropped node joins marked unfixable: its reason is
        the classification's Unfixable (classifier_infra or
        classifier_unhealable_parse) and its detail the failure's key error
        line, cleaned of credentials and email addresses (the matched rule
        when the classification holds none). Once the transaction that
        recorded the batch's decisions has committed, each newly recorded
        decision is counted in continuo_remediation_classified_total.
   b. If at least one node joined the batch:
      - Build ONE HealTriggered payload: the release-level facts
        (source, release_id, round, repo, commit_sha,
        code_bundle_uri, classified_at) taken from the first batched
        node's evidence, plus one nodes[] entry per batched node carrying its
        own classification, pointers, source location, and changed_ancestors.
        It stays pointer-first: the full log stays behind each node's
        dbt_log_uri and the failing code behind code_bundle_uri, with only the
        capped error_excerpt inline.
      - Enqueue ONE remediation_outbox row (stream=heal.triggered:v1,
        payload stored under the tenant with outbox.WrapTenant, row id =
        SHA1(OID, RemediationEventID(release_id, round)):
        round <= 1 → SHA1(namespace, release_id); round >= 2 → the same SHA1
        input with a "|round|<n>" suffix, so a retry's trigger is never
        mistaken for the rejection's original one).
5. Commit. Every decision row and the single trigger commit together, so a
   crash can leave neither a trigger naming a node with no decision nor a
   recorded emit with no trigger.
```

### Outbox publisher

A background goroutine drains the due `remediation_outbox` rows (`status` `pending`, or `scheduled` once its retry is due) and XADDs each to its stream.
The XADD goes to the prefixed key (`continuo:<stream>`) with `NOMKSTREAM`: it never creates the stream, and while the stream is missing (before `streams-init` has run, or after Redis lost its data) the publish fails with `stream <key> does not exist; the streams-init step creates it` and the outbox retries the row, dead-lettering it `transient_exhausted` after its 13 attempts (about 24 minutes).
Every `heal.triggered:v1` message it publishes carries `events.Envelope` (`event_id` the row's id, `tenant_id` the tenant the row is stored under, `occurred_at` the row's creation time, `producer` `remediation`, `schema_version` `1`), the JSON `payload` (`events.HealTriggered`) and `outbox_entry_id` (the row's id, for downstream dedup).
The publisher's `Render` unwraps the stored tenant and renders the envelope (`renderHealTriggered`), and `xaddArgs` adds `outbox_entry_id`; a row that is not stored under a tenant, or whose payload does not decode, is permanent.
Because an outbox dead letter stores the fields `Render` returns (`renderOriginal` in `pkg/outbox/deadletter.go`), a redriven dead letter keeps its envelope.
A dead-letter row (`DeadLetterEventType`) is rendered with its own fields and no tenant.
catalog, which reads `heal.triggered:v1` beside agent-remediation, writes each message under its envelope's tenant and dead-letters one that names none.
`pkg/outbox.Processor` drains `remediation_outbox` when a writing transaction commits and every 5 seconds.
An `AFTER INSERT` trigger on the table sends a `pg_notify` on the channel `remediation_outbox` at commit, which wakes the relay through its dedicated `LISTEN` connection; the 5 second poll publishes rows whose retry came due and recovers a notification lost while the listener reconnected.
Each drain claims up to 64 due rows per batch in `(created_at, id)` order, publishes the rows of one aggregate in creation order one row at a time (a row that fails holds back the younger rows of its aggregate in the batch), and gives each row 13 publish attempts before it is dead-lettered to `outbox.dead_letter:v1`.
The claim, the withholding rules and the wake-up are described in `docs/arch/05-error-classification.md`, "Outbox processor resilience".

## Payload Shape (`heal.triggered:v1`)

One message per (release, round).
The entry's identity is its envelope's `event_id`, the outbox row's id, derived from `RemediationEventID(release_id, round)`: keyed on `release_id` for `round <= 1`, with a `|round|<n>` suffix folded in for `round >= 2` (a human's "try again"), so a retry's trigger is never mistaken for an earlier round's, and stable on redelivery.
The payload is `events.HealTriggered` (`pkg/events/heal_triggered.go`), which remediation maps from its own domain event (`serialization.HealTriggeredFromDomain`).
The release-level facts are carried once at the top level; every failure of that rejection the classifier newly recorded is one entry in `nodes[]`.
The trigger stays pointer-first: the full log stays behind each node's `dbt_log_uri` and the failing code behind `code_bundle_uri`, and the agent fetches and redacts the full log before any LLM call.
The one piece of error text carried inline is each node's `error_excerpt` — the classifier's key error line, capped at 4 KiB — kept so catalog can record the failure as queryable precedent in its case base.

Release-level fields:

| Field | Description |
|---|---|
| `source` | The release check leg that failed, a value of the `remediation_source` vocabulary (`model.RemediationSource`): `parse`, `validation`, `compile`, `seed_build`, or `duplicate_table`. One rejection has one stage, so the whole batch shares it. |
| `release_id` | The rejected release identifier. |
| `round` | The release's round this trigger belongs to: `1` for the rejection itself, `+1` per human "try again" on the release. |
| `repo` | GitHub owner/name from the originating release. |
| `commit_sha` | Full commit SHA from the originating release. |
| `code_bundle_uri` | S3 URI of the rejected release's code-bundle document, threaded from `release.rejected:v1`'s top-level `code_bundle_uri`. Set for duplicate_table, validation, and seed_build rejections. Present but empty for compile-stage and parse-stage rejections — the compile leg precedes the parse that produces the bundle, and a parse rejection's own leg never reaches a successful parse for this release. |
| `classified_at` | RFC 3339 timestamp of classification. |
| `nodes` | The failing nodes the classifier newly recorded, one entry per node (below), the unfixable ones included. Never empty — a rejection that records no new node emits no message at all. |

Per-node fields (`nodes[]`):

| Field | Description |
|---|---|
| `node_id` | The unique_id of the failing dbt node — for duplicate_table, the target claimant's own unique_id. |
| `relation_id` | Duplicate_table only: the contested physical relation, threaded from `per_node[].relation_id`. Distinct from `node_id` — the two differ whenever the target claimant carries an alias. Used for the classification signature and the remediation agent's rename prompt, both of which need the relation, not the target's own declared name. Empty for every other source. |
| `category` | `logic`, `test`, `unknown`, or, on an unfixable node, `infra_transient`. |
| `error_signature` | Release-stable normalized dedup key (SHA-256 hex). Two nodes broken by one cause sign identically, which is what lets the agent group them. |
| `reason` | The matched classifier rule, e.g. `logic:missing_object`, `infra:connection_refused`, or — for a parse failure — `logic:invalid_sql`/`logic:unqualified_reference`. |
| `error_excerpt` | The classifier's key error line as read, capped at 4 KiB; empty when no log text exists. For a parse failure this is the parser's own detail text (`ClassifyParse`'s excerpt), carried inline because no Job ran and so no log exists. Kept for catalog's failure-precedent case base. |
| `dbt_log_uri` | S3 URI of the full dbt execution log for this node. Empty for a parse failure, which happens before any Job runs. |
| `candidate_artifact_uri` | S3 URI of the object the node's validation Job staged — for a dbt node its compiled SQL as its project's compile Job stored it (`tenants/<tenant>/projects/<project>/<manifest_release_id>/compiled/<manifest_unique_id>.sql`, dbt's own SQL with production schema names), for a python node its validation spec (omitted for seeds, compile failures, and parse failures — a parse rejection never reaches validation). |
| `file_path` | Project-relative source file path. Non-empty for compile failures (extracted from the dbt log) and for seed_build, validation, duplicate_table, and parse failures (threaded from `per_node[].file_path` — from the candidate topology's `OriginalFilePath` for seed_build/validation/duplicate_table, and from topology-controller's own failed-node report for parse; for duplicate_table it is the rename target's file). When present, the agent bypasses the `GetNodeLocation` (catalog) lookup — which is required for correctness, not just economy: that lookup serves the promoted topology, and a rejected release is never promoted. |
| `project` | Owning dbt project name for the failing node. Non-empty for seed_build, validation, duplicate_table, and parse failures (threaded from `per_node[].project`; from the candidate topology's `ProjectName` for seed_build/validation/duplicate_table, from topology-controller's report for parse; for duplicate_table it is the rename target's project). Empty for compile, where `node_id` is the project. |
| `node_type` | The failing node's kind (`dbt-model`, `dbt-seed`, `dbt-snapshot`, `python-node`, `python-csv` or `python-api`), threaded from `per_node[].node_type`. Non-empty for validation, duplicate_table, and parse failures. It is what lets the agent decide a python node's handling without a topology lookup of its own: a validation failure on a `python-node` or `python-api` node matches the `python-validation` type and on a `python-csv` node the `csv-validation` type — both repair the ODCS contract file declaring the node and verify the repair with the fix's release check — a parse failure on a `python-node` node matches the `python-parse` type, which repairs the rejected read's SQL in the same ODCS contract file (the trigger's `file_path` names the node's script, which the parser never reads, so the `contract_file` context step locates the file from the node id instead), while the `duplicate-table` type declines a python claimant and a parse failure on a `python-csv` or `python-api` node matches no type and is handed over with the code `no_type` — each with the reason recorded on the try's fix row — because a python node's relation is declared in its ODCS contract file rather than in `file_path`, and a python-csv node's only read is an S3 URI the parser has nothing to reject in. Empty for compile and seed_build. |
| `other_project` | Duplicate_table only: the competing claimant's project name — the node that also produces the contested relation (`relation_id`). Empty for every other source. |
| `other_file_path` | Duplicate_table only: the competing claimant's file path. Carried alongside `other_project` because two nodes in the *same* project can collide, where the project name alone identifies nothing. Empty for every other source. |
| `unfixable` | Present only on a node the classifier dropped: `{reason, detail}`, `reason` `classifier_infra` (an infrastructure rule matched) or `classifier_unhealable_parse` (a parse failure of a kind not healable), `detail` what failed: the failure's key error line (`error_excerpt` above) cleaned of credentials and email addresses with `[redacted:secret]`, `[redacted:key]` and `[redacted:email]` and capped at 4 KiB, or the matched rule (`reason` above) when the classification holds no line. A consumer's decoder refuses any other `reason`. |
| `changed_ancestors` | The node's transitive upstream ancestors — across project boundaries — whose content changed in this release, sorted by id, stamped by release-controller from the candidate topology (`release.ChangedAncestors`). Each entry is `{node_id, file_path, project, depth}`: the id the agent groups on, plus the location THIS release's candidate declares for the ancestor, which is the file an upstream fix edits — an ancestor the release renamed or moved is still at its old path in the promoted graph. `depth` is the minimum number of upstream hops from the failing node to the ancestor, forwarded verbatim. The node itself is never listed, and neither is an `unknown-external` node (a table no node builds), which has no content and is never changed. This is what lets the agent group nodes broken by one upstream change and repair that ancestor once instead of once per victim. Empty for a node with no changed ancestor, and absent for a compile-stage or parse-stage rejection — neither has a candidate topology to derive ancestors from. |

## Consumer Reliability

- Inbound idempotency is enforced by the natural key `(source, release_id, round, node_id)` in `classification_decision`.
  A redelivered `release.rejected:v1` or `round.requested:v1` message produces the same outcome: every Upsert detects the existing row for that round (`inserted=false`), the batch comes out empty, and nothing is enqueued.
  `round` is part of the key precisely so a retry's replay of the same node is not swallowed by round 1's row.
  The `message_processing` table is present as the FK target of `remediation_outbox.message_processing_id` and is not used for inbound consumer dedup.
- A transient S3 fetch error is not wrapped in `ErrPermanent` and causes the message to stay in the PEL for retry.
  A message with no payload, or one whose payload does not decode, is a permanent failure: the handler returns an `ErrPermanent`-wrapped error and the consumer dead-letters it to `consumer.dead_letter:v1` (producer `remediation`) before acknowledging it (not retried).
- Both consumers (`release.rejected:v1`, `round.requested:v1`) name themselves `remediation` as the producer of their dead letters and run their handler under a 60 s deadline.
  Their reclaim idle gate is 2 minutes, which `pkg/redis` derives as the deadline plus one minute.
  A message a consumer has in hand never reaches it, because the consumer re-claims those every 5 s, so a peer replica's sweep does not take it; another replica takes over a message left pending by a crashed, stopped or stuck consumer only once it has been idle that long.
  An unreachable dependency (a refused Postgres connection, an S3 5xx) pauses the consumer, which re-runs the same message with a 1 s doubling to 60 s backoff without counting a delivery.
  Any other non-permanent error leaves the message pending until its fifth delivery fails and it is dead-lettered (`failure_kind=transient_exhausted`); a handler that runs out its deadline counts as a failed delivery.
  See `docs/arch/05-error-classification.md`.
- Every node's `classification_decision` insert and the single `remediation_outbox` enqueue are performed in one transaction, so a crash cannot produce a trigger naming a node with no decision record, or a recorded emit with no trigger.

## Non-Responsibilities

`remediation` is a triage gate only.
It does not:

- Hold or query any proposed fix, patch, or rewrite.
- Track which remediations succeeded or failed.
- Rank, prioritize, or deduplicate triggers across releases.
- Consume production-run failures.
- Own any lifecycle past emitting the trigger.

All solution state — fixes, what-worked history, agent conversations — belongs to downstream components.

## Background Loops

| Loop | Description |
|---|---|
| Outbox publisher | Drains `remediation_outbox` on each commit notification and every 5 seconds, and XADDs each due row to `heal.triggered:v1`. |
| `release.rejected:v1` consumer | Classifies each rejected-release message with `ClassifyRejection`, under the message's tenant. |
| `round.requested:v1` consumer | Decodes each retry and classifies its `rejection` with the same code, tagged with the retry's `round` and stored under the envelope's tenant. |

## Key Code Paths

| Concern | Path |
|---|---|
| Domain model (evidence, categories, decisions; the source is a `model.RemediationSource`) | `remediation/domain/failure/evidence.go` |
| Deterministic classifier (incl. stage dispatch, ExtractDbtFilePath, and ClassifyDuplicateTable) | `remediation/domain/failure/classify.go` |
| Signature normalization | `remediation/domain/failure/signature.go` |
| Trigger payload (incl. FilePath, Round and Unfixable fields) | `remediation/domain/event/heal_triggered.go` |
| Mapping of the domain trigger to `events.HealTriggered` | `remediation/serialization/serialization.go` |
| Outbox publisher (renders the trigger's envelope under its stored tenant) | `remediation/adapters/redis/outbox_publisher.go` |
| Application handler (round normalization and the trigger, `ClassifyRejection`; each failure's classification and compile-stage FilePath, `classify`) | `remediation/service/handlers/classify_rejection.go`, `remediation/service/handlers/classify.go` |
| Inbound adapter (stage→source mapping, reason fallback, `release.rejected:v1` shape) | `remediation/adapters/redis/release_rejected_binding.go` |
| `round.requested:v1` consumer (passes the rejection to the inbound adapter's `classifyRejectionBody`) | `remediation/adapters/redis/round_requested_binding.go` |
| Decision repository port | `remediation/domain/repository/decision_repository.go` |
| Postgres adapter | `remediation/adapters/postgres/decision_repository.go` |
| S3 log reader (over `objectstore.Reader`) | `remediation/adapters/s3/log_reader.go` |
| Redis ingress + outbox publisher | `remediation/adapters/redis/` |
| Classifier metrics (`continuo_remediation_classified_total`: the port, and its Prometheus adapter) | `remediation/service/ports/classifier_metrics.go`, `remediation/adapters/metrics/classifier_metrics.go` |
| Cleaning of the unfixable detail (`Classification.UnfixableDetail`) | `remediation/domain/failure/classify.go`, over `pkg/sanitize/` |
| DB migrations | `db/migration/remediation/V1__baseline.sql` builds the whole database: `classification_decision` (natural key `(source, release_id, round, node_id)`), `message_processing` and `remediation_outbox` |
