# agent-remediation
One sentence per line, so git merges edits to different sentences.

## Purpose

`agent-remediation` acts on the failures of rejected releases that the `remediation` classifier forwards, across all five failure sources: `parse`, `validation`, `compile`, `seed_build`, and `duplicate_table`.
**The rejected release, not the failing node, is its unit of work.**
It consumes `heal.triggered:v1` — one trigger per (release, round), carrying every failing node of that rejection, a node the classifier judged no fix can reach marked `unfixable` — and answers each try with **one fix row and one pull request**, however many nodes failed.

A **runner** owns the tries budget, inbound dedup, grouping, the release checks of fixes and persistence.
It first partitions the failing set into **clusters** (`domain/cluster`): nodes that fail with an identical error signature *and* share an ancestor this release changed become one cluster targeting that ancestor — so a single upstream break is repaired once, at its source, rather than once in each victim — and every other node becomes its own independent cluster.
Each cluster is matched to a **type**, a YAML file chosen by the trigger's error class and, for a validation or parse failure, the failing node's kind; a shared-upstream cluster matches the upstream type instead.
A type names the **context steps** that read the source files, the dbt log and the precedent the cluster needs, the **prompt step** that asks the model, and the **pre-flight checks** its draft must pass, and the draft carries **edits only**.
Nothing in a type submits anything.

**Every fix is verified by actually running it.**
Once the clusters have produced their drafts and the cross-cluster checks have passed them, the gate submits one **release check** per edited project, which takes the fix through the whole release check (compile, parse, candidate schema, validation) to a terminal `passed`/`failed` verdict without ever promoting.
A python project is verified by the `odcs-bundle.json` its fix packed (kind `python`); a dbt project is verified by re-running it with the proposed files laid over it, packed into a `source-overlay.tar.gz` whose S3 URI travels to the compile Job as `source_overlay_uri`.
The try's fix row is recorded `verifying` and finalized asynchronously by the gate poller: `proposed` when **every** release check of the fix passed, `failed` with the checks' own errors when any did not — and that error becomes the evidence the next try is shown, which replays the whole failing set.

Every type's prompt carries precedent — how similar past failures (by exact error signature, or the broader category/reason class) were resolved before, read from catalog's failure case base.
A dbt node's validation failure carries the node's candidate SQL (dbt's own compiled SQL of the node, as its project's compile Job stored it, with production schema names) and uses a two-call flow: a first call diagnoses the candidate SQL, given the diff of what this release itself changed in the failing model (last promoted version vs. candidate), the diffs of its recently-changed upstreams, and precedent; a second call then applies the diagnosis to the failing node's real source, resolved primarily from the release's code bundle in object storage.
A **python** node's validation failure is handled by a different type, because a python node is not a SQL file but an ODCS contract file (`contracts/*.odcs.yaml`) declaring the relations it reads and the columns it produces: the agent fetches the team's repository at the failing commit, searches it for the file declaring the node, asks the model for that file's corrected content, and packages the result with the same CLI the team's own release CI runs after a merge.
Parse failures are rejected by topology-controller's SQL parser before any Job runs, so they carry neither a dbt log nor a candidate SQL: the agent reads the offending file named in the trigger — resolved under the repository prefix of the trigger's own `project`, since a parse failure's node id is a real node id rather than a project — shows the model the parser's error text, and asks for the one file's corrected content.
A **python-node** node's parse failure takes the python contract type instead: the SQL the parser rejected is one of the node's `readQueries` in the ODCS contract file that declares it, not the script the trigger names, so the agent locates the declaring file from the node id, asks the model to correct the read's SQL, and proves the repair with a release check of kind `python` whose own parse leg is the judge.
A **python-csv** or **python-api** node's parse failure matches no type and is handed over with the code `no_type`: a python-csv node's only read is an S3 URI the parser has nothing to reject in.
Compile failures carry no candidate SQL; the agent reads the offending file named in the trigger and, for a `.sql` file, also gathers its co-located `schema.yml` siblings and the project's `dbt_project.yml`, then asks the model to pick and correct the one file that needs to change.
Seed-build failures read the failing CSV and ask the model for a corrected CSV, with an honest failed-not-proposed outcome when the bad value cannot be inferred.
Duplicate-table failures carry no dbt log at all — the rejection happens at parse time, before any Job runs — so the agent reads the claimant the release changed and every file of its project that names it, names the competing producer by project and path without reading its source, and asks the model to move the claimant to `<name>_v2` in the same schema.

Only the `pull_request` output enqueues the pointer-only `fix.proposed:v1` event, and only once every release check of the try passed.
Every trigger is recorded in Postgres whether it produces a fix, is skipped, is handed_over, or fails, so no trigger is invisible.
The agent never writes to or creates branches in any git repository; fix application is a human action.

**Remediations of committed steps.**
Each trigger is recorded as a **remediation**, a sequence of steps that commit one at a time to Postgres.
A flow file names the order of the steps and the types of failure it handles, and type files name each type's context steps, prompt and pre-flight checks (see "Remediations of committed steps").
The runner keeps the nodes the trigger marks `unfixable`, works under the trigger's tenant, gives every node it leaves to a human a reason code, cleans what it shows the model of credentials and email addresses, names each node's owner as its approver, counts its work in Prometheus series, writes one `remediation.handed_over:v1` when a remediation ends with such nodes, and dead-letters the trigger of a remediation it ends as a system failure, so a redrive resumes it (see "What reaches the model", "Approvers", "Metrics", "Hand-over" and "Redrive").
At every start, before the remediation worker runs and the consumer reads, it fails the fix rows still in flight that belong to no remediation (see "Startup: fix rows with no remediation").

**Runtime**: Go component.
HTTP `/healthz` on port 8092. gRPC `RemediationFixes` server on port 50054.
Depends on Postgres (`continuo_agent_remediation`), Redis, S3, catalog gRPC endpoint (five narrow read RPCs — `GetNodeLocation`, `GetUpstreamChanges`, `GetNodeVersions`, `GetPrecedents`, `GetNodeDataContract` — behind one `GraphClient`, port 50052), release-controller's HTTP API (submitting the release checks of fixes and polling their phase), and GitHub, exclusively via read-only GETs against the Contents API (source file/directory reads), the repository tarball endpoint (whole-tree fetch for the python types), and the Pulls API (PR status polling for the outcome reconciler, and by-branch PR lookup for its opening sweep).
The component image also carries the `continuo-runtime` CLI, from the `continuo-python-runtime` 0.29.0 PyPI package, which the packaging adapter runs as a subprocess (`continuo-runtime pack --project <project>`) to pack a corrected ODCS contract directory into an `odcs-bundle.json`.
Both Dockerfiles pin that version, and `scripts/check-agent-remediation-runtime-pin.sh` holds it equal to the version of the validation image (`v0.29.0`), so the packager checks contracts as topology-controller does and writes the bundle, with its `project` field, and the hash parts the release check reads.
The image also carries `remediation-check`, which checks an install's flow, type and fixture files and lists the steps they may name (see "Conformance"); both Dockerfiles build it from `cmd/remediation-check`.

## Owned Storage

Postgres database `continuo_agent_remediation`.
Tables:

| Table | Purpose |
|---|---|
| `fix` | **One row per try of a release's round**, plus the round's hand-over row — unique on `(release_id, round, try)` (`fix_uniq`). The try addresses the rejection's whole failing set, so the batched columns describe it: `resolved_node_ids` (JSONB array, default `'[]'`) is the failing nodes this try covers, sorted; `node_outcomes` (JSONB object, default `'{}'`) maps each of them to `{status, reason, code}` — how the try ended *for that node*, so a cluster that was skipped leaves its members `skipped` while the rest verify, with `code`, a `handover_reason` value, on a node the runner hands over (absent otherwise); `release_checks` (JSONB array, default `'[]'`) is one release check per edited project, each `{project, kind, check_id, phase, activated_at, error}` — `phase` (`queued`, `running`, `passed`, or `failed`) is the check's last-read phase, `activated_at` when it left release-controller's queue, and `error` its named per-node errors, or the check's own reason and detail when it named no node, empty unless the run failed; and `projects` (`text[]`, default `'{}'`, GIN-indexed as `idx_fix_projects`) is every project the try touched — the failing nodes' projects plus the edited ones — so a listing can be narrowed to one team's work. `node_id`, `release_check_id`, `file_path`, `proposed_sql_uri`, and `diff_uri` are kept as the **representative single-value views** of those lists (first resolved node, the id of the first release check, first edit), derived by `Fix.NormalizeRepresentativeViews()` at every write so the row and the events built from it can never disagree. Also records `source` (`parse`, `validation`, `compile`, `seed_build`, or `duplicate_table`), `round` (default `1`; the release's round this try belongs to — a human's "try again" starts a new round with its own tries), `error_signature` (the representative node's), `try` (the try's number in its round, from 1, restarting at 1 in each round; `0` is the round's hand-over row, `fix.HandOverTry`, the `handed_over` row written once the round's tries are spent), `status`, `confidence` (the *weakest* cluster's — a reviewer judges the whole change at once), `rationale` (composed from facts, not the model's text alone, one block per proposed cluster, blank-line separated: `Failed:` one line per failing node naming its project and error line; then either `This release changed upstream:` lines, nearest first up to three, or `No upstream of <node> changed in this release.` — this whole upstream section is omitted, not just empty, for a compile-stage try, whose trigger carries no changed-ancestor facts to report either way; then `Edited:` one line per changed path naming the node it repairs; for a cross-project cluster, one line per consumer naming it as unable to change in this release and pointing its own project at the follow-up of moving to the new shape; and last, under a "Model's note:" label, the one sentence the prompt step's tool asked the model for describing its own edit — never a cause), `source_resolved`, `model`, `created_at`, source-location columns (`repo`, `commit_sha`), and `file_edits` (JSONB, default `'[]'`) — every file this try changes, each `{path, renamed_from, content_uri, diff_uri, target_node_id}` (`renamed_from` present only on an edit that moves a file, the path it moves from; its diff is a rename diff: `rename from <old>`/`rename to <new>` lines, then the unified diff of the content labelled old on `---` and new on `+++`, the header alone when the content is unchanged). `target_node_id` is what says which node an edit repairs, and for a shared-upstream cluster it names an ancestor that never appears in `resolved_node_ids` at all. A row whose `file_edits` is empty and whose `file_path` is non-empty is read as a single edit synthesized from `file_path`/`proposed_sql_uri`/`diff_uri`, so every reader sees a uniform edits list. Release check column: `verify_error` (why the release checks failed the fix — the evidence the next try is shown). The `trigger_payload` column (JSONB, `NOT NULL`, default `'{}'`) is written by nothing: a new row holds `'{}'`, a row written earlier keeps what it stored, and the heal trigger of a try is `remediation.trigger_payload`. `status` lifecycle: a row is written `generating` (in flight, just before the first model call) and then either finalized directly to a terminal state — `skipped`, `failed`, or `handed_over` — or, once at least one edit exists, written `verifying` and finalized later by the gate poller to `proposed` or `failed`. With check approval on (`AGENT_REMEDIATION_APPROVE_BEFORE_CHECK`), a row with edits is first written `awaiting_approval`, with its edits, diffs and rationale and no release check, and waits for a person's answer: Run the check moves it to `verifying`, Reject to `failed` (see "Check approval"). **Nothing reaches `proposed` without every one of the try's release checks having passed.** `awaiting_approval` and `verifying` are excluded from the try count exactly as `generating` is, so a try in flight neither spends a try nor shifts the try number. `check_approval` (`run` or `reject`), `check_approval_by` (the ui's user id of who answered, `''` when it knows none) and `check_approval_at` hold a person's answer to the row's check approval, all three NULL until one is recorded (`fix_check_approval_whole_check`); the answer is written once, by `AnswerCheckApproval`, and no other write changes it, so the row keeps who let its drafts run or rejected them whatever it becomes. `candidate_fix_sql_uri`/`candidate_fix_diff_uri` are populated only for `validation` fixes (the first call's fix applied to the pre-compiled candidate SQL); always empty for `parse`/`compile`/`seed_build`/`duplicate_table`, which have no candidate SQL. PR-tracking columns: `pr_url`, `pr_number`, `pr_state`, `pr_opened_at`, `pr_opened_by`, `pr_closed_at`, `pr_claimed_at`. The PR lifecycle is persisted one row per `(fix_id, project)` in the `fix_pull_request` child table: a fix whose edits attribute per-node cluster membership and whose paths all map onto a configured project is split into one independent PR per owning project, while a fix whose edits carry no such membership, or whose paths do not all map onto a configured project, instead gets a single `project=''` row that claims every edit as one whole-fix PR; the service/gRPC/ui layers drive both shapes through the same lifecycle. The parent's singular `pr_*` columns above are read-mirrors: nothing writes them, and `Get`/`List` populate them from the first child row ordered by `project`, so every existing reader of the singular fields still renders a live PR. The repository's four PR-writing methods (`BeginPR`, `RecordPR`, `FailStuckOpeningPR`, `RecordPROutcome`) take a `project` argument and compare-and-set the matching child row; `ListOpenPullRequests`/`ListStuckOpening` join the child table and return one row per child PR, each carrying its `project`. The state machine and CAS guards described next apply per child row, with `BeginPR`, `RecordPR`, and `FailStuckOpeningPR` each setting or clearing the child row's own `pr_claimed_at` explicitly as part of their CAS `UPDATE`; the `fix_stamp_pr_claimed_at` trigger sits on the parent `fix` table and guards only its own `pr_claimed_at` column, which nothing writes, so it has no effect on the child table's live claims. `pr_state` lifecycle: `'' → opening → open → merged | rejected`, with `opening → failed` as a retryable error path; `merged` and `rejected` are terminal. Entering `opening` requires `source_resolved=true` **and** `status='proposed'`, both carried by the claim's own compare-and-set: a try's row is written `verifying` with `source_resolved=true` while its release checks are judging it, and a rejection changes nothing but the status, so status is the only thing that separates a fix a human may open a PR for from one that is unverified or already refused. `pr_claimed_at` (nullable) is stamped with the claiming wall-clock time as part of the same `UPDATE` that moves a child row into `'opening'` (`BeginPR`), and cleared back to `NULL` as part of the same `UPDATE` that moves it back out (`RecordPR`, `FailStuckOpeningPR`) — so a row re-claimed after `opening → failed → opening` always carries the second claim's fresh time, and the reconciler's opening sweep can measure a claim's exact age. A child row that is `'opening'` with `pr_claimed_at IS NULL` is reachable only through a manual edit bypassing these methods; the sweep treats it as unmeasurable and never sweeps it, as a defensive backstop. A PR reopened on GitHub after reaching `merged`/`rejected` is not tracked — the reconciler's outcome pass only watches `open` rows (its opening sweep separately watches `opening` rows, to recover or release a stuck claim). The terminal write upserts on `fix_uniq` so it finalizes the in-flight generating row. `idx_fix_release_round` supports the try count (`CountTries`), which counts terminal rows only (`status NOT IN ('generating','awaiting_approval','verifying')`) for one release *and* round, the round's hand-over row left out: the tries are a budget per release per round, so a later release's or a later round's tries are never charged to an earlier one's count, and the next try is numbered after the counted ones. A GIN index on `resolved_node_ids` supports finding every try that addressed a given node. `pr_url` — not a branch re-derived from the row — says where its fix was pushed. `remediation_id` (UUID, `ON DELETE SET NULL` to `remediation`, partially indexed) is the remediation that owns the try, NULL on a row no remediation owns; the startup step fails such a row when it is in flight (see "Startup: fix rows with no remediation"). `approvers` (JSONB array, default `'[]'`) is who must approve what the try did with each node a runner remediation settled at its end, the fixed nodes and the handed-over ones: one `{node_id, owner, source}` per node, sorted by node id, `source` being `bundle`, `contract_file` or `none` (an empty `owner` with `none` says nobody owns the node). A fix row with no remediation id, and one with no approvers recorded, holds `[]` (see "Approvers"). |
| `remediation` | The unit of work of one trigger: one row per `(tenant_id, release_id, round)` (unique), holding the flow, the stored trigger (`trigger_payload`, `trigger_message_id`, `trigger_fields`), `current_try`, the worker's lease (`lease_owner`, `lease_until`), `failure`, and `failures` with `last_error` (how many times in a row the remediation itself failed before a step could run, and the last error). Status: `running`, `done`, `system_failure`; a `system_failure` leaves its try in its status, and a redrive of its dead letter moves it back to `running`. `remediation_claimable` indexes the running rows. |
| `remediation_try` | One whole-release try of a remediation, keyed `(remediation_id, try)`, `try` being the try's number in its round, the same number as its fix row's `try`: `file_revisions` (revision of the flow file and each type file it runs under), `deadline_at` (the time the sweeper ends a `drafting` or `checking` try, informational while `awaiting_approval` or `verifying`). Status: `drafting`, `checking`, `awaiting_approval` (the drafts wait for a person's check approval), `verifying`, `passed`, `failed`. |
| `remediation_cluster` | One cluster of failing nodes in a try, keyed `(remediation_id, try, cluster)`: `kind` (`single`, `shared_upstream`, `cross_project`), `target_node_id`, `members`, `type_name`, `draft` (the cluster's current draft, counted from 1), `outcome` (`{status, reason, code}` of the members of a cluster handed over or fallen back). Status: `gathering`, `proposing`, `preflight`, `checked`, `handed_over`, `fell_back`. |
| `remediation_step` | The journal of every step run, unique per `(remediation_id, try, cluster, step, round)` (cluster 0 for flow-level steps): `kind` (`context`, `prompt`, `check`, `approver`, `output`, `runner`), input digest, `output` and `findings` JSONB, `waiting_on`, model, prompt version, tokens, cache hit, `file_revision`, `failures`, `last_error`. Status: `running`, `waiting`, `done`, `failed`. |
| `agent_remediation_outbox` | Transactional outbox; one row per emitted event (`fix.proposed:v1`, `remediation.handed_over:v1`, `fix.pr_opened:v1`, `fix.pr_closed:v1`, or `consumer.dead_letter:v1`, the dead letter of a runner remediation's trigger), each with the aggregate type `agent_remediation`, the payload of a `fix.proposed:v1`, `remediation.handed_over:v1` or `consumer.dead_letter:v1` row stored under its tenant (`pkg/outbox.WrapTenant`), drained by the outbox publisher, which wakes on commit and polls every 5 seconds as a fallback. Status: `pending`, `scheduled`, `processed`, `failed`. |
| `message_processing` | Shared shape consumed by `pkg/messageprocessing`; one claim per `heal.triggered:v1` message, marked `completed` when its remediation is recorded or resumed; FK target of `agent_remediation_outbox.message_processing_id`. |

The component opens `continuo_agent_remediation` through `pkg/db.Connect` (`POSTGRES_DB` is optional and defaults to `continuo_agent_remediation`).
The pool allows 10 open and 5 idle connections; `DB_MAX_OPEN_CONNS` and `DB_MAX_IDLE_CONNS` override them (see `docs/arch/04-component-ownership.md`, "Postgres Connection Convention").
Connections live 30 minutes and idle ones 5 minutes.
`DB_SSLMODE` is honoured.
The outbox relay holds one more connection, a dedicated `LISTEN` on `agent_remediation_outbox`, outside the pool.

The tables `remediation`, `remediation_try`, `remediation_cluster` and `remediation_step` are written only by the runner, through the `RemediationRepository` and in the same unit of work as the `fix` rows a step changes; the retention sweeper deletes a finished remediation (and, by cascade, its tries, clusters and steps) once it is older than the longer of `RETENTION_DAYS` and the 30-day replay horizon.
The `previous_tries` step reads them for every try of a release (`ListTriesOfRelease`, see "Earlier tries") outside any unit of work.

The `fix` table records one row per try of a release's round: it is written `generating` when the first model call begins and finalized in place to a terminal outcome, or to `awaiting_approval` while its drafts wait for a person's check approval, or to `verifying` while its release checks judge it.
All terminal outcomes — proposed, hand-overs, skips, and LLM failures — are recorded so the full history of tries is queryable, and `node_outcomes` keeps that history readable per node even when one try ended differently for different members of the failing set.

## Inbound Interfaces

### Redis consumer

| Stream | Group | Description |
|---|---|---|
| `heal.triggered:v1` | `agent-remediation-heal-triggered` | Emitted by the `remediation` classifier once per rejected release per round, carrying every failing node of that rejection in `nodes[]`, a node no fix can reach marked `unfixable`. The binding decodes it with `events.DecodeHealTriggered`. Each message is handed to `Runner.Accept`, unfixable nodes and the envelope's tenant included, which records one `remediation`, or resumes the `system_failure` one a redrive answers, and returns; the worker works the tries (see "Remediations of committed steps"). Accepting writes no fix row, so a message dead-lettered after its last delivery leaves no in-flight row behind. A message with an empty `nodes[]` is logged and ACKed without writing anything. A message that does not decode is a permanent failure and is dead-lettered (see Consumer Reliability). |

### gRPC server — `RemediationFixes` (port 50054)

Exposes fix data and the PR lifecycle to ui.
Handlers are thin and delegate to application services; all persistence goes through the `FixRepository` port.
Every `Fix` and `BeginPullRequestResponse` message carries a `repeated FileEdit edits` field, mapped from the domain object's `Edits` list — a nil or empty list produces an absent repeated field, never a list containing a zero-valued element — and each `FileEdit` carries `renamed_from` (the path a moved file leaves, empty for an edit in place) and `target_node_id`, the node whose source that edit changes.
The single-file fields on the same messages (`file_path`, `proposed_sql_uri`, `diff_uri`) are populated straight from the domain object's own same-named fields, not derived from `edits[0]`: they equal `edits[0]` whenever `edits` is non-empty, and for a validation fix whose real-source step did not resolve they describe the candidate fix artifact while `edits` is empty.

Because one try addresses a whole failing set, the `Fix` message also carries the batched fields verbatim from the row: `resolved_node_ids` (every failing node the try addresses, sorted — `node_id` is their representative), `node_outcomes` (a map of node id → `{status, reason, code}`, so a caller can render one node's outcome without inferring it from the try's overall status; `code` is the node's `handover_reason`, empty when the outcome carries none), and `release_checks` — one `ReleaseCheck` message per edited project, each carrying `project`, `kind`, `check_id`, `phase`, `activated_at`, and `error`; the first is the one mirrored onto the scalar `release_check_id`.
`BeginPullRequestResponse` carries `resolved_node_ids` too, because the PR title and body name every node the change fixes — narrowed there to the nodes the try actually repaired (`node_outcomes[id].status == 'proposed'`), since a node the try skipped or failed carries no fix to describe.
`release_check_id` and `verify_error` are likewise mapped verbatim: the release check that carried this try's fix (set while the try is `verifying` and kept on the `proposed`/`failed` row it became) and why the release check failed it.
They are on the wire because they are what lets a reader connect a fix to the release check deciding it, and say why a failed one failed, instead of showing a status word with the reason unread in the database.
`round` and `try` (field 6) are mapped verbatim too, so a caller can name a fix by its round and try ("round 2, try 1") and tell which round's tries it was charged against.
`projects` — every project the try touched, the row's `projects` column — is mapped verbatim as well, so a listing can show the same set the `ListFixes` `project` filter selected by.
`approvers` is the row's `approvers`, one `Approver{node_id, owner, source}` per node and empty on a fix row with no remediation id, which is how the release page shows each node's owner.
`check_approval` is the row's answer to its check approval, `CheckApproval{answer, answered_by, answered_at}` (`answer` a `CheckApprovalAnswer`, `CHECK_APPROVAL_ANSWER_RUN_CHECK` or `CHECK_APPROVAL_ANSWER_REJECT`, `answered_at` RFC 3339), unset while nobody has answered and on a try that never waited.
`BeginPullRequestResponse.approvers` carries only the approvers of the claim's own nodes (the nodes the try fixed, narrowed to the project's members for a per-project claim), the set ui asks to review the pull request.

`pr_projects` (`Service.PRProjects`, `service/fixes/service.go`) is the sorted set of owning-project groups a fix's pull requests split into, and is what `BeginPullRequest`'s `project` argument must name one of.
A fix whose edits carry no cluster members is never split: `pr_projects` is the single `[""]` group.
Once at least one edit attributes members, the groups are `GroupEditsByProject(ProjectRepoPaths, edits)`'s keys, one PR per owning project — unless `ProjectRepoPaths` leaves some edit's path unmapped, in which case that edit lands under the same `""` key the unsplit form uses.
Splitting on that grouping as-is would open a `""` PR (the repository's whole-fix claim: every edit) alongside a named-project PR holding only its own edit, so the mapped edit would be claimed by both.
`PRProjects` collapses the whole fix back to the single `[""]` group whenever the grouping contains `""` alongside a named key, so an incomplete `ProjectRepoPaths` degrades to one whole-fix PR rather than opening overlapping ones.

| Method | Description |
|---|---|
| `ListFixes(filter)` | Returns fixes ordered `created_at DESC`, all fields including `pr_*`. Supports filtering by `status`, `pr_state`, `release_id`, and/or `project` (inbox view: `status='proposed'` AND `pr_state IN ('', 'failed')`; a release page passes `release_id` alone to see its own remediation history across every round; `project`, when set, narrows to fixes whose `projects` array contains it). |
| `GetFix(id)` | Returns a single fix. Returns `NOT_FOUND` when the id is unknown. |
| `AnswerCheckApproval(id, answer, answered_by)` | Records a person's answer to a fix whose status is `awaiting_approval` (`fixes.Service.AnswerCheckApproval`): `CHECK_APPROVAL_ANSWER_RUN_CHECK` lets its release check run, `CHECK_APPROVAL_ANSWER_REJECT` ends the remediation. One compare-and-set on the row (`awaiting_approval`, no answer yet) writes `check_approval`, `check_approval_by` and `check_approval_at` (the component's clock), and the call returns the fix as it then reads; the runner acts on the answer on its next drive (see "Check approval"). The same answer again returns the fix with the answer already recorded (a retry of a call whose response was lost); another answer after one is `FAILED_PRECONDITION` (`fixes.ErrCheckAlreadyAnswered`, `the check approval of this fix was answered already: <who> chose <answer>`), and so is a fix that does not wait (`fixes.ErrNotAwaitingApproval`, `this fix does not wait for a check approval: it is <status>`). `CHECK_APPROVAL_ANSWER_UNSPECIFIED` is `INVALID_ARGUMENT`, an unknown id `NOT_FOUND`. |
| `BeginPullRequest(id, project)` | Atomic compare-and-set on the (fix, project) `fix_pull_request` child row: `project` must be one of the fix's `pr_projects` (`INVALID_ARGUMENT` otherwise); transitions that row's `pr_state` from `''` or `'failed'` to `'opening'`, allowed only when the fix's `source_resolved=true`, and stamps `pr_claimed_at` with the current time read from the component's `Clock` port. Returns `{repo, commit_sha, file_path, proposed_sql_uri, branch_name, release_id, node_id, round, try, resolved_node_ids, rationale, confidence, diff_uri, model, claimed_at, edits, approvers, project}` on success (`try` field 9, `round` field 19) — `edits` is this project's slice of the fix's edits, each naming its `target_node_id`, and `resolved_node_ids` is every failing node this try actually FIXED — the resolved nodes whose `node_outcomes` status is `proposed`, filtered in the repository's claim projection so every consumer of a claim sees the same set — which is what the PR title and body are written from — `branch_name` is `BuildBranch(release_id, round, try, project)`: `remediation/<release_id>/round<r>/try<t>/<project>`, or `remediation/<release_id>/round<r>/try<t>` with no suffix for the unsplit `""` group — `claimed_at` (RFC 3339 with its fraction of a second, since `pr_claimed_at` is stored to the microsecond and `FailPullRequest` compares the two exactly) is `pr_claimed_at` read back from the row, not the client's own clock, and the caller must present it (with `project`) back to `FailPullRequest` to release this exact claim. Returns `FAILED_PRECONDITION` with the existing `pr_url` when this project's row is already `opening` or `open`; also returns `FAILED_PRECONDITION` when `source_resolved=false` and when the fix records no owner/name repository (`fixes.ErrNoRepository`, message `no repository recorded for this fix`) — refused before any write, so a row the opening sweep failed for that reason can never be walked back into `opening`. This is the single-winner idempotency guard that prevents concurrent duplicate PRs for the same (fix, project). |
| `RecordPullRequest(id, pr_url, pr_number, opened_by, project)` | Sets the (fix, project) child row's `pr_state='open'`, `pr_url`, `pr_number`, `pr_opened_at=now()`, `pr_opened_by`, and clears `pr_claimed_at` back to `NULL`. Emits `fix.pr_opened:v1` (carrying `project`) via the transactional outbox. |
| `FailPullRequest(id, claimed_at, project)` | Compare-and-set: resets the (fix, project) child row's `pr_state` from `'opening'` to `'failed'` and clears `pr_claimed_at` back to `NULL`, but only when that row's current `pr_claimed_at` still equals the `claimed_at` argument — the same repository CAS the reconciler's opening sweep uses (`FailStuckOpeningPR`, via `Service.FailStuckClaim`). Called by ui after its own `BeginPullRequest` claim for that project, passing back the `claimed_at` that call returned. Returns `{released: bool}`; `released=false` is not an error — it means the claim already moved on (recorded, or already released by the opening sweep) by the time this call ran, which can happen when the S3/GitHub round trip between `BeginPullRequest` and this call outlives `REMEDIATION_PR_OPENING_GRACE_PERIOD`. Returns `INVALID_ARGUMENT` when `claimed_at` is missing or not RFC3339. |

### HTTP (port 8092)

Two health endpoints backed by the `pkg/liveness` registry, with readiness and
liveness deliberately split:

- `GET /healthz` — readiness.
  Fails (503) when the `heal.triggered:v1`
  consumer, the outbox publisher, the remediation worker or the gate poller
  has exited with an error, the consumer read-loop heartbeat has gone stale, the
  worker's or the poller's heartbeat has gone past its budget (see "Remediations
  of committed steps"), **or** any dependency probe (Redis, Postgres) fails.
  A dependency
  outage pulls the pod out of the Service endpoints so no traffic is routed to
  it.
- `GET /livez` — liveness.
  Fails (503) **only** for worker/heartbeat failures —
  dependency probes are excluded, so a Redis/Postgres outage does not restart a
  pod whose consumer is already retrying, while a dead or wedged consumer, worker or poller does.

The Kubernetes `readinessProbe` points at `/healthz` and the `livenessProbe` at
`/livez` (`deploy/continuo/values.yaml`: `probePath: /healthz`,
`livenessPath: /livez`).

At startup the health server comes up before the first dependency connection, so `/livez` answers while the process waits for Postgres (`pkg/db.Connect`) and for Redis (`pkg/redis.WaitForRedis`: 1 s → 10 s backoff, 5-minute budget; a Redis error reply such as `WRONGPASS` exits at once; in `REDIS_ACL_MODE=perComponent` the permission fence runs next and stops the start when the login reaches keys outside its own, see `docs/arch/04-component-ownership.md`, "Credential Convention").
A `startup` gate (`liveness.Registry.AddStartupGate`) holds readiness at 503 until its consumer, gRPC server and reconcilers are running.

### Metrics endpoint

`agent-remediation` serves Prometheus metrics at `GET /metrics` on `METRICS_PORT` (default `9464`), a listener of its own that is bound during startup; the component refuses to start when the port is taken.
It emits `continuo_consumer_handler_duration_seconds`, `continuo_consumer_dead_letters_total`, `continuo_consumer_infra_pauses_total`, `continuo_consumer_lag` and `continuo_consumer_pending` for every consumer group it runs; `continuo_outbox_published_total`, `continuo_outbox_publish_failures_total`, `continuo_outbox_backlog`, `continuo_outbox_oldest_open_age_seconds` and `continuo_outbox_dead_letters` for `agent_remediation_outbox`; and `go_sql_*` for its Postgres pool, plus the Go runtime and process collectors.
It also emits six `continuo_remediation_*` series (see "Metrics" under "Remediations of committed steps").
Every series also carries `component=<name>`.
Lag, pending and backlog are read at scrape time with a 2-second budget.
See `docs/arch/metrics.md` for the series, labels and chart values.

### gRPC — `remediation.v1.FailedLogErasure` (port 50054, beside `RemediationFixes`)

Failed-log erasure, which an admin starts with `continuo erase` (flow 24 of `03-sequence-flows.md`; its errors in `05-error-classification.md`, "Failed-log erasure").
`EraseTenant` blanks, on every fix row, each failing node's failure line in `trigger_payload`, each node's hand-over message in `node_outcomes`, `verify_error` and the error of each of `release_checks`, and deletes the tenant's ended rounds with their tries, clusters and steps, as the retention sweeper does.
`ErasePrecedents` does the same for the named node in the fixes of the named release, and deletes that release's ended rounds.
Both are refused with `FAILED_PRECONDITION`, naming the round, while a round they would delete is still running.
The server runs `pkg/identity.UnaryServerInterceptor`, so each call carries its caller's user id and tenant.
A call with `dry_run` set makes the same checks, counts and changes nothing; a second call counts 0; each call that changed something, or that an error stopped once it had begun, logs one `failed-log erasure` line with `tenant_id`, `named`, `failed_log_copies`, `failure_messages`, `failure_lines`, `reason`, the caller's `user_id` and, when an error stopped it, `stopped_by`.

## Outbound Interfaces

### Redis producer

| Stream | Consumed by | Emitted when |
|---|---|---|
| `fix.proposed:v1` | (approval surface) | A fix becomes ready for human review — **only** when every release check judging the try reported `passed`. The one writer is the `pull_request` output of the gate poller's drive, in the same transaction as the `verifying → proposed` compare-and-set, so the row and the announcement cannot disagree. A fix nobody ran is not a fix. One event per try, naming every node it resolves and every file it changes. |
| `remediation.handed_over:v1` | none | A runner remediation ends with at least one node whose outcome carries a code: the flow's `on_give_up` output (`hand_over`) writes it in the transaction that ends the remediation, with an id derived from the remediation, so it is written once. The entry carries `events.Envelope` (`tenant_id` the remediation's tenant, `producer` `agent-remediation`) and a payload of `remediation_id`, `release_id`, `round`, `flow`, `tries` and one `{node_id, reason, message, owner}` per node handed over, sorted by node id: `message` is the node's outcome reason cleaned of credentials and email addresses, and `owner` the node's approver, left out when the node has none. |
| `consumer.dead_letter:v1` | `dead-letter-controller` (group `dead-letter-controller-consumer-dead-letters`) | Besides the dead letters its consumer writes, the runner writes one through the outbox when it ends a remediation as a system failure: the dead letter of the remediation's trigger, in the transaction that records the failure (see "Redrive"). |
| `fix.pr_opened:v1` | `catalog` (group `catalog-fix-pr-opened-fixes`) | `RecordPullRequest` is called; payload is pointer-only: `fix_id`, `release_id`, `node_id`, `resolved_node_ids` (every failing node this one PR fixes, sorted — the try's resolved nodes narrowed to those whose own outcome is `proposed`, so a mixed batch's skipped or failed nodes are not named), `pr_url`, `pr_number`, `opened_by`, `opened_at`, `project` (the owning project this PR covers). catalog's case-base fixes consumer records the opened PR as a single `:Fix` node, linked from the `:FailurePrecedent` of every node in `resolved_node_ids`, with the PR's facts (`pr_url`, `pr_number`, `pr_state`, `opened_by`, `opened_at`) recorded once on a `:PullRequest` node keyed by (`fix_id`, `project`) and linked `[:HAS_PR]` from the `:Fix` — see "Failure-precedent case base — graph model" in `components/catalog.md`. |
| `fix.pr_closed:v1` | `catalog` (group `catalog-fix-pr-closed-provenance`) | The PR-outcome reconciler observes a terminal GitHub PR state and `RecordOutcome` performs the CAS `open → merged | rejected`; payload is pointer-only: `fix_id`, `release_id`, `node_id`, `resolved_node_ids` (every failing node the PR actually fixed, sorted — narrowed by `node_outcomes` exactly as `pr_opened` is), `project` (the owning-project group this PR covers; omitted for an unsplit whole-fix PR), `pr_url`, `pr_number`, `outcome` (`merged` or `rejected`), `closed_at` (RFC 3339), and `edits[]` (each `{path, target_node_id, amended, diff}` — whether a human amended that edit before merge, and the amendment diff; empty for a rejected PR). `event_id` is a deterministic SHA1 UUID keyed on `release_id|round|try|project` (the unsplit group's empty `project` keying it on `release_id|round|try` alone), under a namespace distinct from the `pr_opened` id. catalog's provenance consumer stamps the `:PullRequest`'s terminal state and, on a merged outcome, draws the `[:RESOLVED_BY {amended, project}]`/`[:EDITED {path, amended, diff, project}]` case-base edges. |

All events are written to `agent_remediation_outbox` inside the same transaction as the `fix` row write (the runner's hand-over and dead letter in the transaction that ends the remediation) and published with a deterministic `event_id` for consumer-side dedup.

### gRPC calls to `catalog`

`GraphClient` (`adapters/grpc/graph_client.go`) serves five narrow read ports over catalog's `catalog.v1.CatalogQuery` gRPC service.
`Locate`, `UpstreamChanges`, `CurrentVersion` and `CurrentContract` each degrade a `NOT_FOUND` response to an empty/absent result rather than an error; `Precedents` has no such branch and returns any gRPC error as-is, which is moot in practice since `GetPrecedents` never returns `NOT_FOUND` (an unmatched signature is an empty list — see `components/catalog.md`).
Any other gRPC error, on any of the five, is returned to the caller, which decides per port whether that is the step's error (the runner retries the step) or a best-effort degrade (see below).

| Method | Port | Purpose |
|---|---|---|
| `GetNodeLocation` | `NodeLocator.Locate` | Returns the failing node's `file_path` and `project_name`. Called as a fallback by the `failing_node_source` step (a seed_build failure, only when `file_path` or `project` is absent from the trigger), by the `code_bundle_source` step (a validation failure, as the location input to its code-bundle or repository source resolution and for PR targeting, only when `file_path` is absent from the trigger — release-controller otherwise threads both fields onto the trigger from the candidate topology) and by the `upstream_target` step (the changed ancestor's location, only when the trigger carries none). A gRPC error is the step's error, which the runner retries, and an empty result declines the cluster in the first two. Not called for a compile failure (the offending path comes from the trigger and the project is the trigger's `node_id`) or a duplicate_table failure (path and project are threaded directly from the trigger, since a duplicate-table rejection can name a node that was never promoted into the active topology `GetNodeLocation` serves). |
| `GetUpstreamChanges` | `UpstreamChangeReader.UpstreamChanges` | Returns the failing node's most-recently-changed upstream ancestors with their code and config diffs, most-recent first — server-capped at 5 ancestors and 8 KiB per diff. Called once per cluster by the `upstream_changes` context step of the `dbt-validation` and python contract types; best-effort, a failure is logged as a warning and the prompt is built with no upstream section. |
| `GetNodeVersions` (`current_only=true`) | `VersionReader.CurrentVersion` | Returns the code the node runs *now* — the diff baseline for "what this release changed in the failing model". Called by the steps that diff a node's source against it: `own_change_diff` (and `changed_ancestor_diffs`) of `dbt-validation`, and `upstream_target` of the upstream types. A node with no current version simply omits the diff. |
| `GetNodeDataContract` (`include_document=true`) | `CurrentContractReader.CurrentContract` | Returns the failing python node's current contract as its published ODCS YAML (without a `servers` list): the contract as continuo last promoted it. A node with no current contract (none recorded, the node retired, or left out of the newest promotion the live folder recorded), and an unknown node, give `""`. Called by the `current_contract` context step of the python contract types (`python-parse`, `python-validation`, `csv-validation`), once per cluster. The answer is cleaned with the rest of the cluster's evidence, and the contract is reference only. A failed call (a catalog outage, or a catalog that does not serve contract reads yet during a rolling upgrade) is logged as a warning (`current contract unavailable; proceeding without it`, with the node and the error) and degrades to no section. It never fails or declines the cluster. Not called by any other type. |
| `GetPrecedents` | `PrecedentReader.Precedents` | Returns failure precedents matching the trigger's `error_signature`, or — when that has no matches — the broader `(category, reason)` pair, filtering out the failure's own failure precedent. Called by the `failure_precedents` context step, which every built-in type lists. Best-effort; a failure is logged as a warning and the prompt has no precedent section. |

Its own inbound gRPC surface (`RemediationFixes`) is described in the inbound interfaces section above.

### Outbound S3 — code bundle and image packages

| Operation | Purpose |
|---|---|
| `GetObject` (`CandidateSourceReader.NodeSource`, `adapters/s3/candidate_source_reader.go`) | Reads the release's code-bundle document at the trigger's `code_bundle_uri` and decodes it via the shared `pkg/codebundle` contract decoder, returning the one failing node's `raw_code`/`runtime` entry after confirming the document's `release_id` matches the trigger's own — a stale or misrouted object could otherwise resolve to another release's bundle naming the same `unique_id`. Called by the `code_bundle_source`, `changed_ancestor_diffs`, `contract_entry` and `upstream_target` context steps, as the primary source of a failing node's real source — for `dbt-validation` both the base of the own-change diff and the source its second call fixes. An empty URI, an absent object, an oversized object, a body that fails `codebundle.Decode` (malformed JSON, an unsupported `contract_version`), a document for a different `release_id`, a document that decodes but carries no entry for the node, or a dbt-runtime entry with an empty `raw_code` — all map to `ErrNotFound`, a permanent miss that falls back to a GitHub repo read (below). Any other error (S3 unreachable, a non-`NoSuchKey` failure reading the object) is transient and is the step's error, which the runner retries. A URI that names no object, or an object over 64 MiB, is treated as missing (`ports.ErrNotFound`, repo-read fallback). |
| `GetObject` (`CandidateSourceReader.NodeOwners`, same adapter) | Reads the same code-bundle document once, with the same decoding, release check and permanent misses as `NodeSource`, and returns the owner of each requested node: a dbt-runtime entry's `config.meta.owner`, a python entry's `owner` key in its `raw_code` JSON, which is the ODCS `team.name` topology-controller recorded. A node the bundle does not hold, or holds with no string owner, is absent from the answer. Called only by the runner's `node_owner` approver, once per call whatever the number of nodes (see "Approvers"). |
| `GetObject` (`ImagePackagesSource.ImagePackages`, `adapters/s3/image_packages_source.go`) | Reads the package list of the rejected release's image of the failing node's project, which a python fix is packed with. The release's contract bundle reference comes from release-controller's `GET /releases/{id}` (`contract_bundle_uri`, `contract_bundle_sha256`). A release that has a contract bundle is answered by it alone: the adapter reads `tenants/<tenant>/topologies/<release_id>/contracts.json.gz` (at most `contractbundle.MaxObjectBytes`), verifies it with `contractbundle.Decode` and takes `provenance.<project>.image_packages`. Only a release with no contract bundle (one rejected before its parse ended) is answered by the producer bundle the project's CI uploaded, `s3://<bucket>/<project>/<release_id>/odcs-bundle.json` (at most 64 MiB, the bucket from the S3 configuration), whose `project` must be the node's and whose `image_packages` is taken. An object that is absent (404), too large, fails its checksum, is not the document it should be, or records no list for the project is `ports.ErrNoImagePackages`, which names the release, the project and why: the `image_packages` step declines the cluster before the model is called. Any other read error, a 403 included, is returned as it is and the runner retries the step, so a role that cannot tell a missing bundle from a forbidden one keeps its remediation retrying, and ends it as a `system_failure` after five failures. With per-pod roles the role needs `s3:GetObject` on both keys and `s3:ListBucket` on the bucket for the prefix `tenants/` and each python project's own prefix, so that a missing object answers 404 and not 403. The runner's `contract_packages` check reads the same source when the evidence holds no list. |

Each object-storage port has its own adapter in `adapters/s3`: `EvidenceReader`, `CandidateSourceReader` and `ImagePackagesSource` over the `objectstore.Reader` role, `ArtifactWriter` over the `objectstore.Writer` role plus the bucket it names in returned URIs.
All four receive the one sealed store `main` builds over the `pkg/objectstore` client (`pkg/objectstore/sealed.Store`): it opens what it reads from a tenant's sealed folder, and seals what it writes there, with the tenant's key, and reads and writes every other key as the client does.
So a failed-log copy, a run result or a node's compiled SQL, which execution-controller stores sealed (`tenants/<tenant>/logs/`, `run-results/`, `projects/`), reads as its plaintext, a dbt source overlay is stored sealed (see "Artifact keys"), and agent-remediation's own artifacts (`proposed-fix/…`), a code bundle and a contract bundle are read and written as they are.
The client signs with static credentials when both access keys are set, and with the AWS SDK's default credential chain otherwise.
The sealed store derives each tenant's key from the install key (`OBJECT_ENCRYPTION_KEY`, see "Configuration Reference").
An evidence object over 64 MiB, a URI that names no object, an object in a tenant's sealed folder that does not open with the tenant's key (`sealed.ErrUnreadable`), or a key in the tenants' folder that names no tenant (`tenantfiles.ErrNotATenantKey`) is treated as missing (`ports.ErrNotFound`).

### Outbound HTTP — GitHub Contents API

| Endpoint | Purpose |
|---|---|
| `GET /repos/{repo}/contents/{path}?ref={commit_sha}` | Read-only fetch of one file's raw text at the release commit. `Accept: application/vnd.github.raw+json`. Authenticated with `Authorization: Bearer <GITHUB_TOKEN>` when the token is set; unauthenticated otherwise. A 404 maps to `ErrSourceNotFound`. For the offending-file read of the `failing_node_source` step (compile, parse, seed_build and duplicate_table), a 404 is a definitive decline (no retry) and any other non-2xx status or network error is the step's error, which the runner retries. The `code_bundle_source` step uses this endpoint only as its code-bundle fallback (see below): a 404 leaves the source unresolved, which declines the cluster, and any other error is the step's error, which the runner retries. Response bodies over 1 MiB are rejected rather than silently truncated. |
| `GET /repos/{repo}/contents/{dir}?ref={commit_sha}` | Read-only directory listing. `Accept: application/vnd.github+json`. Returns the repo-relative paths of the files (not sub-directories) directly under `{dir}`. Used only by the `failing_node_source` step, for a compile or parse failure, to find `.yml`/`.yaml` siblings co-located with a failing `.sql` model; a 404 or any error is swallowed (this context is best-effort) and the read is simply skipped. |
| `GET /repos/{repo}/contents/{path}?ref={merge_commit_sha}` | The same single-file read, at a merged PR's merge commit rather than a release commit. Used only by the PR-outcome reconciler's amend compare to fetch each edited file's merged content for the byte-comparison against the fix. A 404 (`ErrSourceNotFound`) is treated as an amendment (the file is gone at the merge commit), not an error; any other non-2xx or network error aborts the compare and the fix is retried next pass. |
| `GET /repos/{repo}/tarball/{commit_sha}` | Read-only fetch of the whole repository tree at the release commit, as a gzipped tar. Same base URL and credential as the Contents API calls. Used by the python contract types: the `contract_file` and `failing_siblings` context steps, which have no recorded path for the ODCS contract file declaring the failing node and so must search the tree for it, and, in a pre-flight pass, the checks that need the draft applied to a checkout. The archive is extracted into a fresh temporary directory: GitHub's single generated top-level directory is stripped, symlinks are skipped rather than recreated, any entry that is absolute or escapes the extraction root aborts the extraction, and total decompressed bytes are capped at 200 MiB — so an untrusted archive can neither redirect a write outside the directory nor fill the disk. A 404 maps to `ErrSourceNotFound`, which declines the cluster with the reason recorded; any other non-2xx or network error is transient and is the step's error, which the runner retries. The extracted tree is removed as soon as the step or the pre-flight pass that fetched it finishes, and on any failed fetch before returning. |

The `{path}` for the offending file is formed by joining the owning project's `repo_path` (from `project_repos.yaml`, keyed by project name) with the dbt-project-relative source path.
For compile, the project key is the trigger's `node_id` (the synthetic project id) and the file path comes directly from the trigger.
For seed_build, the file path and project are threaded from the candidate topology on the trigger, falling back to catalog's `GetNodeLocation` when either is absent.
For duplicate_table, the file path and project are threaded directly from the trigger's `file_path`/`project` (the rename target release-controller selected), with no catalog fallback — a duplicate-table rejection can name a node that was never promoted.
For validation, the failing node's source is resolved by the `code_bundle_source` step: the release's code bundle first, keyed by `unique_id` (no path needed); only on a permanent bundle miss does it fall back to this Contents API read, joining `project_repos.yaml`'s prefix for the `project_name` against the `file_path`, both already resolved — from the trigger's own `file_path`/`project` when present, or via `GetNodeLocation` as a fallback otherwise.
No write requests are issued anywhere in this component; it holds no GitHub write permissions.

The `failing_node_source` step treats its offending-file `ReadFile` as load-bearing: a 404 is a definitive decline, any other error is the step's error and the runner retries it.
The compile and parse co-located context reads (`.yml`/`.yaml` files, `dbt_project.yml`, via `ListDir`) swallow every error, including 404s, since that context is optional.
The `code_bundle_source` repo-read fallback sits behind the code-bundle read: it is reached only after a permanent bundle miss, a 404 there leaves the source unresolved (the cluster is declined) and any other error is the step's error.
A *transient* code-bundle fetch error is also the step's error.

`GITHUB_TOKEN` is injected at deploy time from the chart-managed secret `continuo-app-credentials` (key `GITHUB_TOKEN`, sourced from `global.github.token` in Helm values).
No out-of-band secret mechanism is used.

### Outbound traffic through `egress-proxy`

The LLM calls and the GitHub calls use Go's default HTTP transport, which reads `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY`.
In the docker-compose stack and in the Helm chart the first two point at `egress-proxy` (`http://egress-proxy:3128`), which admits the hosts named by `LLM_BASE_URL` and `GITHUB_BASE_URL` (or the providers' public hosts, plus `codeload.github.com` where a tarball download redirects) and, when the bundled MinIO is off, the S3 endpoint, and refuses any other destination with `403`.
`NO_PROXY` lists the services agent-remediation reaches directly: its Postgres and Redis, `minio`, `catalog` and `release-controller`; the `catalog` gRPC client honours the same variables.
See `docs/arch/components/egress-proxy.md`.

### Outbound HTTP — GitHub Pulls API

| Endpoint | Purpose |
|---|---|
| `GET /repos/{repo}/pulls/{number}` | Read-only fetch of one pull request's current state, used by the PR-outcome reconciler. `Accept: application/vnd.github+json`. Authenticated the same way as the Contents API calls above. Any non-2xx response (including 404) is an error: the caller leaves the fix untouched and retries on the next reconcile pass. On success, `state="closed"` with `merged=true` maps to outcome `merged`; `state="closed"` with `merged=false` maps to outcome `rejected`; `state="open"` is not yet actionable and the row is left for a later pass. The response's `merge_commit_sha` is also read: it is the commit the amend compare (below) reads each edited file at on a merged PR. |
| `GET /repos/{repo}/pulls?head={owner}:{branch}&state=all&per_page=1` | Read-only lookup by head branch, used by the reconciler's opening sweep to find a pull request for a claimed-but-unrecorded fix. An empty result array means no PR exists for the branch (not an error). Any non-2xx response is an error and the row is retried next pass. |

This is the only GitHub write-adjacent surface agent-remediation reads from besides source files; the request is still a GET, so GitHub access remains exclusively read-only.

### Outbound HTTP — release-controller

The `ReleaseGateway` port (`adapters/releasehttp`), which implements `ports.ReleaseChecks` and `ports.ReleaseReader` (whose `ContractBundleReader` part reads a release's `contract_bundle_uri` and `contract_bundle_sha256`), is the gate's client of release-controller's cluster-internal HTTP API (which carries no authentication of its own).
It is the only place in this component that issues a non-GET request to another component, and everything it can create is the release check of a fix, which never promotes.
It reads at most 32 MiB of an answer (`maxReleaseBodyBytes`), and a larger one is an error that says so: a release holds the result of every node its release check validated, with the node's failure message and its release check warnings, so the answer grows with the project.
Submitting and polling belong to the gate and the gate poller; a context step only ever *reads* a verdict through `ports.ReleaseReader` (the `failing_siblings` step, to check whether a sibling node it would package alongside its own also failed).
On a cluster whose CNI enforces NetworkPolicy the chart's default-deny would block this edge, so the `allow-release-controller-http` policy admits `agent-remediation → release-controller:8088` explicitly.

| Endpoint | Purpose |
|---|---|
| `POST /release-checks` | Submits a fix's release check for one edited project. The body is `{check_id, project, image_tag, image_digest, kind, verifies_release_id, round, try, source_overlay_uri?}` (`round` and `try` name the try the check verifies, which release-controller stores on the check): `check_id` is minted by `CheckID` (see below), `project` is the edited project, `image_tag` and `image_digest` are read back from the original failing release (`image_tags[project]` and `image_digests[project]` of `GET /releases/{id}`, through `ports.ReleaseReader.Image`), so the check's Jobs run the release's image, and `verifies_release_id` names the rejected release this check is judging; the check's own project is the one the fix edits, which need not be the project whose release was rejected, so naming the release lets release-controller assemble THAT release's candidate for its changed project instead of the live production manifest; otherwise a fix to a downstream project would be validated against the upstream project's production code rather than the candidate whose rejection it answers. `kind` is `"python"` for a project whose fix packed an `odcs-bundle.json` (uploaded under the check's own canonical key, `<project>/<check_id>/odcs-bundle.json`, before the POST) and `"dbt"` otherwise, in which case `source_overlay_uri` names the `source-overlay.tar.gz` this try wrote for that project. `202 Accepted` is success, including release-controller's idempotent-duplicate case where a row for this check id already exists, so a redelivered try resubmits harmlessly. |
| `GET /release-checks/{check_id}` | Polls a submitted fix's release check for its status. `Gateway.Status` maps release-controller's `status` onto a `Phase`: `received` → `queued`; `passed` → `passed` (terminal); `failed` → `failed` (terminal), with per-node error text and the check's own error. Every node release-controller names in the check's `failing_nodes` starts with the check-level `fail_reason — fail_detail`: a rejection release-controller decides itself, such as `duplicate_table`, names its nodes only there and records no failing per-node result. Each per-node result that did not pass then sets its node's text by stage: a failing validation node's text comes from its `run_results_uri` through the S3 evidence reader, and a failing parse node's from its inline `detail` (the parser rejected it before any Job ran, so there is no result object to read), each falling back to the check-level `fail_reason`/`fail_detail` when its own text is missing or unreadable; a compile- or seed_build-stage failure carries its error only in a raw dbt log, so those nodes take the check-level fallback, `fail_reason` plus `fail_detail`, where `fail_detail` is release-controller's topology summary ("dbt compile failed for: finance", "1 seed did not build: …"). The check's own error (`ReleaseCheckStatus.CheckError`) is that `fail_reason — fail_detail`; the gate records it for a failure that names no node, as `release check <id> failed: <reason — detail>` (`fix.FailedCheckReason`, which names the first failed check), and `release check <id> failed without a per-node error` only when the check reported neither. A validation node whose result is unreadable takes the same fallback with the validation summary, which names up to five failing nodes, so the fallback text can name nodes other than the one it is attached to; every other status (`compiling`, `parsing`, `checking_tables`, `seed_building`, `validating`) → `running`. The read also carries the check's `activated_at`, which is what the gate's per-check timeout is measured from. A non-terminal phase is simply reported back; the gate poller decides whether to keep waiting. |
| `GET /releases/{original_id}` | Read against the ORIGINAL failing release, for three different fields. `contract_bundle_uri` and `contract_bundle_sha256` name the release's contract bundle, from which the image-packages source reads the package list of the project's image (empty while no parse of the release ended `ok`). Its verdict's per-node errors name every node that release rejected, which is how the `failing_siblings` step of a python contract type finds out whether another node it would package alongside the one it is fixing also failed — a fix that could never be verified is declined before any model call. And `image_tags[project]` is read by the gate once per edited project before submitting. The trigger carries no image tag, and the release check of a fix needs one to be accepted; reusing the failing release's tag is safe precisely because such a check never promotes, so the tag never reaches the production pointer an image tag otherwise drives. An absent or empty tag for the project is an error and the attempt is retried. |

## Data Flow

### Decoding the trigger

`events.DecodeHealTriggered` decodes a `heal.triggered:v1` message, and `serialization.TriggerFromRequested` maps it to the domain trigger, `remediation.Trigger`, unfixable nodes included, with the envelope's tenant.

- Release level: `source`, `release_id`, `round`, `repo`, `commit_sha` and `code_bundle_uri`.
  `round` is the release's round the trigger belongs to; missing or 0 normalizes to 1, the round every rejection starts a release at.
  It is threaded onto the remediation, onto the fix rows it produces and onto the `fix.proposed:v1` event.
  `code_bundle_uri` locates the release's code-bundle document: it is empty for parse- and compile-stage rejections, both of which precede the parse that produces the bundle, and it is consumed by the validation and upstream types to resolve a node's real source.
- One `TriggerNode` per failing node, carrying `node_id`, `relation_id`, `error_signature`, `category`, `reason`, `error_excerpt`, `dbt_log_uri`, `candidate_artifact_uri`, `file_path`, `project`, `node_type`, `other_project`, `other_file_path`, `changed_ancestors` and, on a node no fix can reach, `unfixable` (`{reason, detail}`).
- `node_type` is the node's kind (`dbt-model`, `dbt-seed`, `dbt-snapshot`, `python-node`, `python-csv`, `python-api`), set on duplicate_table, validation and parse triggers.
  It is what a type's `match.node_types` selects on: a validation failure on a `python-node` or `python-api` node matches `python-validation`, on a `python-csv` node `csv-validation`, a parse failure on a `python-node` node matches `python-parse`, the `failing_node_source` step of `duplicate-table` declines a python or seed claimant, and a parse failure on a `python-csv` or `python-api` node matches no type.
- `error_excerpt` is the classifier's key error line, capped at 4 KiB.
  It is the python contract types' primary evidence, since a python validation failure's message is the engine's own text rather than a dbt log a step can re-read.
- `file_path` and `project` are the node's source location, set on seed_build, duplicate_table, and validation triggers, all from the candidate topology.
- `other_project`, `other_file_path` and `relation_id` locate the competing node that also produces the contested relation, and the relation itself, which differs from `node_id` whenever the target carries an alias.
  All three are set only on a duplicate_table trigger.
- `reason` is the classifier's finer-grained rule (e.g. `logic:missing_object`); with `category` it forms the fallback precedent-lookup key when `error_signature` has no recorded matches.
- `changed_ancestors` is what grouping reads: each entry is `{node_id, file_path, project, depth}`, the id the grouping partitions on plus the location the rejected release's candidate declares for that ancestor.
  `depth` is the ancestor's minimum upstream hop distance from the failing node (1 = direct upstream), and the cross-project strategy picks the nearest.
  The upstream types edit the ancestor at that path, falling back to the promoted graph's `GetNodeLocation` only when the trigger carries no location: an ancestor this release renamed or moved is still at its OLD path in the promoted graph, so the candidate's answer is the one an edit must use.

An empty `nodes[]` is logged and ACKed: there is nothing to fix.

### Remediations of committed steps

`heal.triggered:v1` is consumed by `NewHealTriggeredConsumer`, which hands each message to `Runner.Accept`.
`Accept` records the trigger as a **remediation** and returns; a worker does the work afterwards, one committed step at a time.
The `tries` of the flow file `rejected-release` (3) is how many tries a release round gets.

A remediation is the unit of work of one trigger: one per `(tenant, release, round)`, following the flow `rejected-release`.
It writes `fix` rows, each stamped with `fix.remediation_id`.

```mermaid
flowchart TD
  T["heal.triggered:v1"] -->|"Accept: one transaction, claims the message"| R["remediation running"]
  R -->|"a worker claims it by lease"| OPEN{"open the next try"}
  R -->|"stuck: a step or the remediation failed five times,<br/>or a try past its deadline"| SF["system_failure, try left open,<br/>trigger dead-lettered"]
  SF -->|"a redrive of the dead letter"| R
  OPEN -->|"the flow's tries are spent"| GU["the round's handed_over hand-over row,<br/>hand_over output"]
  OPEN -->|"maintenance mode, or no repository"| SK["skipped try or failed try recorded,<br/>coded nodes handed over"]
  OPEN -->|"otherwise"| D["try drafting: settled nodes carried handed over,<br/>the rest in clusters one at a time,<br/>context steps, then prompt and pre-flight<br/>once per draft"]
  D -->|"every cluster handed over or fell back"| SET["fix row settled, coded nodes handed over,<br/>try failed"]
  D -->|"a cluster checked an edit"| C["try checking: cross-cluster checks,<br/>one commit each"]
  C -->|"a check found something"| REF["fix row failed, try failed"]
  C -->|"every check passed"| V["try verifying: the gate submits<br/>one run per edited project"]
  C -->|"every check passed, check approval on"| W["try awaiting_approval: the fix row<br/>shows the drafts, no deadline, no worker"]
  W -->|"Run the check"| V
  W -->|"Reject"| REJ["fix row failed, nodes handed over<br/>with check_rejected, try failed"]
  REJ --> DONE
  V -->|"the gate refused the drafts"| REF
  V -->|"the gate poller: every run passed"| P["pull_request output,<br/>coded nodes handed over, try passed"]
  V -->|"the gate poller: a run failed"| NEXT["try failed"]
  NEXT --> OPEN
  REF --> OPEN
  GU --> DONE(["remediation done"])
  SK --> DONE
  SET --> DONE
  P --> DONE
```

**Accept.**
The runner's consumer hands `Accept` the decoded trigger, its unfixable nodes included, with the tenant the envelope carries, or none, and `Accept` gives a trigger with no tenant the default tenant (`default`).
One transaction claims the message in `message_processing` (on the Redis message id and the producer's outbox entry id), inserts the `remediation` row with the trigger's payload, message id and stream fields (without the payload), and marks the message completed.
A redelivered message, or the same outbox entry republished under a new message id, commits nothing.
A trigger for a release and round that already has a remediation locks that row (`LockByRelease`, so two redrives of one dead letter cannot both resume it) and goes by its status: one that runs or is done only completes the message, one that ended as a `system_failure` is resumed (see "Redrive") unless the release has a remediation of a later round, and then the message is only completed.
A trigger with no failing node is acknowledged with nothing written.
The worker is woken after the commit.

**Levels and statuses.**
Four tables hold the state, and every level has a closed set of statuses and a table of the moves between them.

| Level | Table | Statuses | What a row is |
|---|---|---|---|
| remediation | `remediation` | `running`, `done`, `system_failure` | One per `(tenant_id, release_id, round)`: the flow, the stored trigger, `current_try`, the lease (`lease_owner`, `lease_until`), `failures` and `last_error` (the remediation's own failures in a row, see "Stuck rules") and, for `system_failure`, the `failure` text. |
| try | `remediation_try` | `drafting`, `checking`, `awaiting_approval`, `verifying`, `passed`, `failed` | One whole-release try, numbered in its round from 1 (the same number as its fix row's `try`): `file_revisions` (the revision of the flow file and of every type file it runs under, by file name) and `deadline_at`, which ends a `drafting` or `checking` try once past and is informational while `awaiting_approval` or `verifying`. |
| cluster | `remediation_cluster` | `gathering`, `proposing`, `preflight`, `checked`, `handed_over`, `fell_back` | One group of failing nodes of a try (`single`, `shared_upstream` or `cross_project`): its `target_node_id`, `members`, matched `type_name` and `outcome` (status, reason and code). |
| step | `remediation_step` | `running`, `waiting`, `done`, `failed` | The journal: one row per run of a step, unique per `(remediation_id, try, cluster, step, round)`, where cluster 0 holds the flow-level steps. |

A remediation moves from `running` to `done` or `system_failure`, and from `system_failure` back to `running` when a redrive resumes it.
A try moves `drafting → checking → verifying → passed`, or `checking → awaiting_approval → verifying` when the install asks for check approval, and `failed` from any status before `passed`.
A cluster moves from `gathering` to `proposing` to `preflight` to `checked`, and ends `handed_over` or `fell_back` from any open status.
A step row is `running` while it runs, `waiting` while the gate's release checks are out, `done` once it finished and `failed` when a run of it errored.

**The journal.**
Each row records the step name, its `kind` (`context`, `prompt`, `check`, `output` or `runner`), the revision of the file that lists it, a digest of its input (the cluster's evidence and the draft, or for a flow-level step every draft it was given), its output, its findings, `waiting_on` (the gate's check ids), and for a model call the model, the prompt version (the first 12 hex characters of the digest of the system prompt and tool name), the tokens in and out and whether the response cache answered.
`failures` and `last_error` count the runs that errored.
Three rows are the runner's own, of kind `runner`: `plan` (a cluster whose type is not among the loaded files, written only when it failed), `preflight` (the cluster's pre-flight pass, one row per draft: its output is the draft as the pass left it, its findings every finding of the pass) and `drafts` (a try's checked drafts read back from the journal, written only when that failed).
A cluster runs its context steps only while it is `gathering`: the first context step its plan lists with no done row runs next, and the last of them moves it to `proposing`.
Its evidence is rebuilt from the outputs of the done context rows it has (the first draft's, in the order they were written, whatever their names) each time a step runs, its draft's prompt is the draft's done `prompt` row whatever its name, a checked cluster's results and gathered evidence come from the done `check` rows of its last draft, and a draft after the first is given the draft before it from that draft's prompt and pre-flight rows (see "Drafts and revisions").
A step reads back the rows of the steps already run, never the loaded files' lists of them, so a step that runs after a restart sees what it would have seen without one, and a try open when the loaded files change (a deploy, an install's edit) finishes on the context steps it ran: a cluster past `gathering` never runs a context step the files add (its next try does), a checked cluster is verified from the checks it ran even when the files list others or no longer define its type, and a cluster in `preflight` runs its pass on the draft of its draft's prompt row.
A new draft's prompt step and pre-flight checks are not read back: they run as the loaded files list them for the cluster's type.
A key of a row's evidence that no registered step provides (only a row an earlier build wrote can hold one) is left out and logged, since no step of the running build can read it.

A row's output is one of the journal records of `agent-remediation/serialization` (`journal.go`): `ContextRecord` (a context step's evidence, or its decline), `PromptRecord` (the model's draft, or its decline, and for a step that made a model call and did not decline the last call it made, its request and the answer it got, which a later draft revises), `CheckRecord` (a check's result and, for a pre-flight check, the evidence it gathered; a cross-cluster check and the gate store the result only, and the gate's record is marked as the gate's, which tells its row from a cross-cluster check's) and `PreflightRecord` (the draft as the pre-flight pass left it).
Each piece of evidence is encoded on its own (`EncodedEvidence`), so it decodes into the Go type the registry gives its key (`Registry.EvidenceType`), and a key with no registered type is refused when encoded.
The same package computes the input digests (`InputDigest`, `DraftsDigest`).
A record's own keys are fixed by its tags, while the domain values it carries (a draft, a check result, an evidence value) carry no tags and are encoded by their Go field names, so golden files under `serialization/testdata/journal` pin the stored JSON of every record shape and of one value of every evidence key's type, checked against the registry, and each golden file must decode back into the same value.
`service/runner` holds no JSON encoding of its own.

**Clusters and types.**
Opening a try groups the trigger's failing set (see "Grouping the failing set").
Each cluster is matched to the first type, in the flow's `types` order, whose `match` selects its cluster shape, the trigger's source and the target node's type.
A single cluster whose target is a dbt test, and a cluster no listed type matches, is `handed_over` when the try opens with its members `skipped`, the code `no_type` and the reason `dbt tests are not fix targets; fix the model or edit the test by hand` or `no remediation type matches this failure`.
Before the grouping, each node **settled for good** becomes a single cluster of its own, already `handed_over` with the outcome it was settled with, which runs no step: a node the trigger marks unfixable (`skipped`, its `unfixable.reason` as code and its `unfixable.detail`, the failure's key error line already cleaned by `remediation`, as reason), and, in a try opened after a failed one, a node the try before handed over with `declined`, `model_refused`, `no_type` or a classifier code.
Those clusters carry the code again, so a settled node stays settled in every later try; only the remaining nodes are grouped.
A node handed over with `drafts_spent` is not settled and is grouped again.

**Stage order.**
A cluster runs its steps in this order, one committed step each:

1. the flow's `context` steps (`previous_tries`), then the type's `context` steps, once per try: their rows are the first round's (each gathers evidence, or declines);
2. the type's `agent.prompt` step, in each draft: the first draft builds its request from the cluster's evidence, with the earlier tries at the failure, and a later draft revises the draft before it (see "Drafts and revisions").
   Every call goes through the response cache, keyed `remediation:<id>:try:<n>:cluster:<k>:draft:<r>`, so a step that runs again after a lost commit is answered from the cache;
3. the type's `preflight` checks, all in one pass over a fresh checkout of the trigger's repository at its commit (a `step.Scratch`: `RepoArchive` fetches the checkout on the first check that asks for it and `ports.CheckoutPatcher`, implemented by `adapters/repofs`, writes the draft's files over it and reports what each path held; a path outside the checkout is refused before anything is fetched): every check runs and every finding is collected, each edit that arrives with no original gets the one the checkout read, and the passing draft's content and unified diff are written to S3 under the keys the prompt step chose.
   A pass that finds something sends the cluster back to the prompt step (stage 2) while it has a round left.

A step declines through its `Declined` flag, never through its text.
A decline ends the cluster, and so does a refused draft in the cluster's last draft.
A **Model refusal** ends it too: when the model provider refuses a request of the prompt step, in any draft, the model handle keeps the refusal and answers the step `step.ErrModelRefused`, and the runner records the step `done`, with the refused call as its last call (the row's answer carries `stop_reason` `refusal` and its `refusal_category`), and settles the cluster as a decline settles it, with the code `model_refused` and the reason `the model provider refused the request for a fix of this node (refusal category: <category>)` (`no refusal category` when the provider named none).
The request is not sent again, on that model or another (the decision record "A model refusal is handed over, not retried on another model", 2026-12-15, gives the reasons), and the try's other clusters go on.
A refused shared-upstream cluster falls back to its members as a decline makes it, and keeps the refusal as its outcome, the cause of its fall back, which no member takes (`remediation.Cluster.MembersOutcome`: node outcomes, the fix row, the settled nodes and the earlier tries a later prompt shows skip it, and it counts no try result).
Each later try of the remediation opens a cluster of that upstream target already `fell_back` with the refusal, which runs no step, and its members as clusters of their own (`refusedUpstreams`), so no request about the refused target is sent again.
A draft that passes pre-flight with no edit ends it too, as a decline: its members are `failed` with the code `declined` and the reason `the fix could not be applied to version-controlled source, so there is nothing to verify`.
The try's drafts then run through the rest of the flow:

4. the flow's `across_clusters` checks, one per commit, over every checked draft with an edit (`edits_map_to_a_project`, `no_path_edited_twice` and `one_manifest_kind`, the three refusals of an edit set no release check could judge, each with the message of its error);
5. with check approval on, the try waits for a person's answer before the gate (see "Check approval");
6. the flow's `gate`, one long check (`release_check`) that submits one release check per edited project and answers later;
7. the flow's output: `on_pass` (`pull_request`) or `on_give_up` (`hand_over`).

**Drafts and revisions.**
A type's `agent.drafts` is how many drafts a cluster has in one try (3 in every built-in type).
A draft is the type's prompt step followed by its pre-flight pass.
When a pass finds something and the cluster has a draft left, the cluster returns to `proposing` with its draft raised by one, and the next draft's prompt step is given the draft before it, read from the journal: its draft, the last model call of its prompt row and every finding of its pre-flight pass, check by check in the order the pass ran them, read from the pass's row.
The step builds the request with `step.RevisionRequest`, which calls `prompt.Revise`: the last request of the draft before (the same system prompt and tool, the same user text, except that a request sent before logs were cut has its logs cut by `cutSentLogs`, as "A capped log with no row dumps" describes), then `## Your previous answer` with the model's last answer as the tool input JSON (`step.AnswerJSON`: the provider's field names in a fixed order, so one answer always renders the same bytes), `## What the checks found` with one line per finding (`<code>: <message>`, followed by ` (<file>:<line>)` or ` (<file>)` when the finding names them), and the instruction to correct every finding and call the tool again with the complete answer.
The `LLMProvider` port stays a single call: a revision is a new request that holds the earlier exchange as text, not a conversation, and it has its own idempotency key, since the draft is part of it.
The context steps do not run again.
A prompt step that made two calls in the draft before (`dbt-validation`: the diagnosis of the candidate SQL, then its application to the real source) revises the last of them: the source fix, keeping the previous draft's candidate fix, model and suspected root, or the diagnosis when its answer held no SQL, whose revised answer then goes on to the source fix as in the first draft.
A draft after the first whose previous draft stored no model call to revise is a step error.
A cluster whose last draft is still refused ends by its shape ("The fallback rule").

The model's refusals are findings of the pre-flight checks, so a revision can correct them: an empty or unchanged answer (`content_changed`, or `no_files` of a contract type's `contract_paths_inside_folder`), a low-confidence one (`confidence_not_low`), a file it was not shown (`target_file_was_shown`) and a contract the packaging tool refuses (`contract_packages`, whose finding keeps the tool's complaint).
The built-in prompt steps return the draft whatever it holds and never decline.
Only a context step declines, for a node no fix can reach (no source, file path, project or repository path, a source that is not a dbt model, no ODCS contract file that declares the node or several (`contract_file` declines it with the locator's error text), another node that also failed the release in the same contract directory (`failing_siblings`), a release that records no package list of the project's image (`image_packages`), or a file to fix over the repository reader's 1 MiB cap, `ports.MaxSourceBytes`).
A side file over that cap is left out of the context and logged.
The three python contract types (`python-parse`, `python-validation`, `csv-validation`) list two more context steps, and each checks `failing_siblings` before `image_packages`, so a cluster whose directory holds a failing sibling is declined for that reason whether or not the release records the package list.
`current_contract` reads the failing node's current contract from catalog (`GetNodeDataContract` with the document; an empty text for a node with no current contract, and for a catalog that cannot answer, which is logged as a warning, since the contract is reference only).
`image_packages` reads, once per cluster, the package list of the rejected release's image of the node's project through the image-packages source and provides it as evidence; a release that records none (`ports.ErrNoImagePackages`) is known before any draft and no draft can change it, so the step declines the cluster with that reason, which it logs, while a read a retry may clear is the step's error.
Their `contract_packages` pre-flight check packs the patched contract directory into an `odcs-bundle.json` with `continuo-runtime pack` and that evidence, every round, and the gate submits the bundle as a release check of kind `python`.
The gate (`plan` in `service/steps/gate/release_check.go`) verifies every project with a packaged contract as kind `python`, uploading the bundle to `<project>/<check_id>/odcs-bundle.json` (`application/json`), and submits no other kind for a python project.
A packaged contract that is not a JSON object with a `bundle_version` key is not an ODCS producer bundle: `plan` returns `errNotABundle` (`the packaged contract is not an ODCS producer bundle: project <project>`) and `Submit` turns it into the finding `packaged_contract_not_a_bundle`, which fails the fix row and the try like any other refusal of the drafts at submit, so no release check is submitted.
`Poll` rebuilds the checks the same way, so it reports the kind each check was submitted as.
The check normally reads no release: the list is in the cluster's evidence.
A cluster whose context steps did not include `image_packages` (a try that opened under workflow files that did not list it, and finishes on the steps it ran) has no list there, so the check reads it itself through the same image-packages source, once per check; a release that records none (`ports.ErrNoImagePackages`), or any other read error, is then the check's error, which names the node and says why and which the runner runs again, never a finding and never a decline.
A read that a retry may clear, such as a repository read or an object-storage read, is the step's error, which the runner runs again, so a transient outage never ends a cluster; only a node the graph, the repository or the bundle does not hold is a decline.
The catalog reads of the runner's context steps (`current_contract`, `upstream_changes` and `failure_precedents`) are the exception: each logs a failed read as a warning and goes on without it, so a catalog outage never ends a cluster.

**Earlier tries.**
The flow's context step `previous_tries` (the flow's `context`, so every cluster runs it first) gathers the earlier tries at the cluster's failure into its evidence.
The runner's own tries come from `ListTriesOfRelease` (`repository.TryLister`, which the Postgres repository bound to the database implements): one snapshot per try of every remediation of the tenant's release, each with its clusters and only the step rows a later try reads (`StepRun.ShownToLaterTries`: a cluster's done pre-flight rows and the done flow-level check rows, a cross-cluster check's or the gate's), so the large outputs of the context and prompt rows are never loaded.
`serialization.TryRecordOf` reads a snapshot into a `TryRecord`: for each cluster its type, target and members, the edits of its last draft as unified diffs, the findings of every round and how it ended when it ended without a checked draft, then the try's cross-cluster findings and the gate's findings.
The fix rows with no remediation id come from the release's `fix` rows of the trigger's source that carry no `remediation_id` and name a member, each read as one cluster of a try numbered by the row's `round` and `try`, with its stored diffs and its release check error as the gate's finding.
A row the startup sweep failed (its verify error or its rationale is the sweep's reason) is left out: no gate judged it, so it is no evidence that its change fails.
The step keeps the tries made before the cluster's own (its trigger's round and its try number, so earlier rounds of the release count) that held any member of the failing cluster, oldest first.
A try whose journal does not decode, and a stored diff that cannot be read, are left out and logged; an error reading the journal or the fix rows is the step's error, so the model is never shown a partial history.

Every prompt step adds the section to its first-draft request (`step.WithPreviousTries`, which renders it with `prompt.WithPreviousTries`; `dbt-validation` adds it to both of its calls), and a revision carries it already, since its revision starts from that request.
The section is headed `## Earlier tries at this failure` and has one `### Round <r>, try <t>` part per try, a fix row with no remediation id included: a diff block per changed file, what pre-flight found, labelled by its draft (`draft <i>: ...`), how the cluster ended (`outcome: <status>: <reason>`, or `outcome: <status> (<code>): <reason>` when the outcome carries a code), what the cross-cluster checks found (`across clusters: ...`) and why the gate failed, or `Nothing was recorded for this try.` It shows the last 3 tries and cuts each diff at 8192 bytes (`prompt.TruncateDiff`), so one large edit cannot dominate the prompt.

**The fallback rule.**
A cluster that declines, or whose draft pre-flight still refuses in the cluster's last draft, ends by its shape.
A single cluster is `handed_over` and its members take the outcome: `skipped` with the code `declined` and the decline text for a decline (a step that gives no text reads `step <name> declined the fix`), `failed` with `declined` for a draft with no edit, and `failed` for a refused draft, with the code `drafts_spent` and the first finding of the last draft as the reason (the first finding of the first check that found one).
A `shared_upstream` cluster is `fell_back`: each member becomes a single cluster of its own, numbered after the try's last cluster and matched to its own type.
A `cross_project` cluster is `fell_back` and its members are `skipped` with the reason that the change that broke them lives in another project and a fix in their own project cannot ship before it, followed by the cause, and with the cause's code: `declined`, which settles them for good, or `drafts_spent`, which leaves them to be grouped again in the next try.
They do not fall back.

**Finishing a try.**
When every cluster has ended, a drafting try with no checked cluster (every cluster was handed over or fell back) is settled: the fix row is `skipped` when every node was skipped and `failed` otherwise, the nodes whose outcome carries a code are handed over (see "Hand-over"), the try fails and the remediation is `done`.
A trigger whose every node is unfixable gives such a try at once: one skipped try (a `skipped` fix row), every node with its classifier code.
Any other drafting try moves to `checking`, runs the cross-cluster checks and submits to the gate.
A cross-cluster finding fails the try's fix row, with the findings' messages joined by `; ` as its reason, and fails the try in the same transaction as the check's row; the remediation keeps running, so the next try opens in the drive's next step and is shown the findings among the earlier tries, or the failing set is handed over once the tries are spent.
The refusal fails only the nodes whose drafts the check judged (the members of each checked cluster), with the code `unverifiable_edits`; every other node keeps how its cluster ended, so a cluster handed over before any draft stays skipped.
A gate that started its release checks leaves the try `verifying` and the gate's row `waiting` on the check ids, and records the fix row `verifying` with the edits, the checks and one composed rationale per cluster.
A gate that refused the drafts at submit is treated as a cross-cluster finding: its row, the failed fix row and the failed try commit together, and the next try opens or the failing set is handed over.
The gate poller reads the verdict: each release check whose phase changed is written to the fix row; every check passed runs `pull_request`, which marks the fix `proposed` and enqueues `fix.proposed:v1` in the same transaction, then hands over the nodes of the fix's final row whose outcome carries a code, passes the try and ends the remediation; a check failed marks the fix row `failed` with the checks' errors and fails the try (its verify error names first the errors of the nodes the try's drafts address, and every failing node only when none of those fails, so a handed-over node's error never leads it), and the next try opens at once, over the whole failing set.
A fix row that is no longer `verifying` already says how its try ended, so the try fails and the remediation ends with nothing emitted and nothing handed over.

**Tries, hand-over, maintenance.**
Opening a try counts the release's terminal tries of the trigger's round (`CountTries`, the round's hand-over row left out) and numbers the new try after them, so the try number restarts at 1 in each round.
When they reach the flow's `tries`, the runner records the round's hand-over row (`giveUp`), an `handed_over` fix row numbered try 0 (`fix.HandOverTry`), hands its nodes over and ends the remediation, in one transaction, so it never runs twice.
The row's outcomes come from the last try's fix row (`handedOverOutcomes`): a node the trigger marks unfixable keeps its classifier outcome, a node handed over with `declined`, `no_type`, a classifier code or `drafts_spent` keeps that outcome, a member whose drafts a check refused is `handed_over` with `unverifiable_edits`, and every other node is `handed_over` with `tries_spent`.
Both hand-over codes carry the message `tried <n> times; the last try failed: <why>` (`triedMessage`, which writes `tried 1 time` when `<n>` is 1), where `<n>` is the round's terminal tries and `<why>` the last try's verify error, or its rationale when a check refused it (`tried <n> times` when no try of this remediation is known).
In maintenance mode the try is recorded as a skipped try, `skipped` for every node with the reason `continuo was in maintenance mode.` and no code, while a node the trigger marks unfixable keeps its classifier outcome and is handed over; a trigger that names no repository is recorded `failed`, every node but the unfixable ones with the code `no_repository`.
Both make no model call and end the remediation.

**Hand-over.**
Every node the runner leaves to a human carries a code of the `handover_reason` vocabulary on its outcome (`fix.NodeOutcome.Code`, `model.HandoverReason`), beside the message in its reason: `classifier_infra` and `classifier_unhealable_parse` (an unfixable trigger node), `no_type`, `declined`, `drafts_spent`, `no_repository`, `unverifiable_edits`, `tries_spent`, `check_rejected` (a person rejected the try's check approval) and `model_refused` (the model provider refused the prompt step's request).
A gate whose release checks fail adds no code: the next try works the node again.
At every end of a remediation with a coded node (a passed gate, a settled try, spent tries, no repository, maintenance with unfixable nodes), in the transaction that ends it, the runner runs the flow's `on_give_up` output with `step.OutputInput.HandedOver`, every node of the final fix row whose outcome carries a code, sorted by node id (`remediation.HandOvers`).
`hand_over` (`service/steps/outputs/hand_over.go`) writes one `remediation.handed_over:v1` outbox row naming each with its code, its message and its owner (see "Approvers"), stored under the remediation's tenant, with `tries` the remediation's current try and the id `UUIDv5(OID, "handed_over|" + remediation id)`: a restart before the commit runs the end again, one after it never drives the remediation again, and the id makes a second write collide with the first.
When the remediation made a try, the output's journal row is saved on it.
With no coded node, nothing runs and nothing is written.
The message of every coded outcome is cleaned of credentials and email addresses (`pkg/sanitize.Text`, which is idempotent) where the runner records it: in each fix row it writes (`recordTry`, the in-flight row a try opens with, the row a redrive reopens) and in `remediation.HandOvers`, from which `hand_over` takes the event's messages.
An error line that echoed a connection string reads `postgres://app:[redacted:secret]@db/x` on the release page and on the event.
The cluster outcomes of the journal are not cleaned.
A fix row's `verify_error`, the error of each release check on it and the reason it is failed with (a system failure's) pass through `fix.CleanedReason` (`pkg/sanitize.Text`) where each is recorded, so a credential or an email address a node's error line echoed reads `[redacted:secret]` or `[redacted:email]` on the Remediation tab and in the `Fix` read.

**Check approval.**
`AGENT_REMEDIATION_APPROVE_BEFORE_CHECK` (the chart's `agentRemediation.approveBeforeCheck`, off by default; `true` or `false`, unset or empty is off, any other value stops start-up) asks a person to approve each fix's release check before it runs code no person has read.
It is an install setting, not a key of the flow file, and it is not the flow's `approver`, the owner who reviews the pull request at the end.
While it is on, a checking try whose cross-cluster checks all passed does not go to the gate: `awaitCheckApproval` (`service/runner/check_approval.go`) records, in one transaction, the try's fix row `awaiting_approval` with the drafts' edits, their diffs, the composed rationale, the weakest confidence, the repository and commit (the row the gate's verifying try records, with no release check), each drafted node's outcome `awaiting_approval`, and moves the try to `awaiting_approval`.
The setting is read at that moment only: a try that waits keeps waiting until a person answers, even after the setting is turned off, and a try already verifying is not stopped when it is turned on.

A try that waits has no deadline and is never ended for waiting: the stuck rules and the sweeper's deadline pass look only at `drafting` and `checking` tries, no worker claims it (`ClaimNext` leaves a remediation whose current try is `awaiting_approval` until the try's fix row holds an answer), and the gate poller reads only `verifying` tries.
Everything it waits on is in Postgres, so it survives a restart of agent-remediation, and the wait is ended only by a person's answer: the release page shows the draft, its diff and its rationale with Run the check and Reject, and ui sends the answer through `RemediationFixes.AnswerCheckApproval`, which records it on the fix row (`check_approval`, `check_approval_by`, `check_approval_at`) once.
The next worker that claims the remediation runs `takeCheckApproval`, which reads the answer from the fix row and rebuilds the checked drafts from the journal: **Run the check** submits them to the gate (`submitGate`), which moves the try and its fix row to `verifying` as it does with the setting off, the answer kept on the row (a gate that refuses the drafts at submit fails the try as with the setting off, but its failed row keeps the drafts the person let run beside the answer, `recordRefusal`, and the next try waits for its own answer); **Reject** (`rejectCheck`) records the try's fix row `failed`, keeping the drafts and the rationale the person saw, every member of a drafted cluster `failed` with the code `check_rejected` and the reason `<who> rejected the release check of the fix` (`a person` when ui knew no user), every other node keeping how its cluster ended, runs the `hand_over` output for the coded nodes, records the gate's row of the try `done` with the rejection as its one finding (`check_rejected`, `<who> rejected the release check of the fix`; `rejectedGateRow`), so a later round's `previous_tries` shows the drafts as refused, as it shows a gate that refused them at submit, fails the try and ends the remediation `done`, in one transaction.
No later try opens after a rejection, since a person chose to stop.
A drive that cannot read the answer, or whose rejection does not commit, counts the error on the remediation's own row.
A remediation that ends as a system failure after the answer (a gate submit that keeps failing) fails the waiting fix row as it fails a verifying one (`FailAwaitingApproval`: `failed`, the reason as `verify_error`, each awaiting node `failed`, the drafts and the answer kept), and a redrive reopens it `awaiting_approval` with the clusters' outcomes, so the next drive acts on the answer the row still holds.

**Lease, heartbeat and park.**
The worker claims the oldest `running` remediation whose lease is free (`FOR UPDATE SKIP LOCKED`) and whose current try is not `verifying`, which belongs to the gate poller, nor `awaiting_approval` with no answer on its fix row, which waits for a person, and holds the lease for five minutes.
Each step reads the remediation with `RemediationRepository.Get`, a read-only snapshot that takes no lock: the lease holder is the only writer, so it can rely on it.
Every step's commit first holds the lease again and then writes the step's row and what the step changes together; no transaction is open across a model call.
A write that decides on the remediation's state inside its own transaction reads it with `RemediationRepository.Load`, called in the unit of work after `Hold`, whose row lock the transaction holds; ending a stuck remediation does.
While a drive runs the worker renews the lease every third of its duration, and a lease another worker took stops the drive quietly with nothing written.
A step is stopped after ten minutes (a per-step deadline) and counts as a failure, recorded with a `last_error` that says it ran too long.
A step that errors records a failure on its own row (`failures` up by one, `last_error` set) and the drive ends with the error.
A drive that fails before any step runs, because the remediation cannot be loaded or its next try cannot be opened, counts that failure on the remediation's own row (`failures` up by one, `last_error` set), and so does a gate poll that cannot load it.
A step that commits after a load that found an open try clears the count, so it holds only failures in a row.
A remediation with no try, or whose try failed, keeps its count until a try opens.
A drive that ended in an error first checks whether the remediation can go no further, and otherwise **parks** it: the worker keeps the lease two minutes longer, so a failing step does not use up its failures in a burst and the oldest remediation is not claimed again at once.

**Stuck rules.**
A remediation can go no further when a step of its current try has not finished and has failed five times in a row (a step row exists until the step is done, so its count is of consecutive failures), when the remediation itself has failed five times in a row before a step could run (`remediation.failures`), when its try is still `drafting` an hour after the try opened, or when it is still `checking` ten minutes after it entered that status (the try's `deadline_at`).
A `verifying` try is not ended by a deadline: its `deadline_at` only records when the gate's release checks should have answered, and no stuck check looks at it.
Nor is an `awaiting_approval` try, which waits for a person with no deadline.
It is governed by the gate's own timeouts (`RELEASE_CHECK_TIMEOUT` plus the install's machine timeout, `JOB_MACHINE_TIMEOUT_SECONDS`, counted from the check's activation, or from the start of the gate step that submitted the checks when no status can be read), and by the failure count on the gate's row when its polls keep failing: five consecutive failed polls end it, and a poll that got through resets the gate row's count and the remediation's own.
A stuck remediation is ended in one transaction after the lease is held (`stuckEnder.endIfStuck`, which serves the runner, the worker, the sweeper and `NextTry`): it becomes `system_failure` with the reason in `failure` (the step and its last error, or the remediation's failures and last error, or the try and its deadline), its current try is left in its status, its try's fix row is `failed` with the reason followed by `; dead-lettered as remediation <id>, redrive it once the cause is fixed` (a `generating` row is failed, and a `verifying` row is failed as a release check that did not pass, with the checks it recorded), and the heal trigger is dead-lettered (see "Redrive").
Every claim, poll and sweep acts only on `running` remediations, so the open try is never driven while it waits.
The runner applies the rules before every step of a drive, before it opens a try (`NextTry` too) and before every gate poll, to the remediation as last committed and on its own clock, so a worker that keeps renewing its lease never drafts or checks past the deadline and never runs a step a sixth time: a drafting try whose deadline passes while a step runs ends before the next step, with no further model call, and a checking try past its deadline never reaches the gate.
On a verifying try only the failure rules apply, so five failed polls of the gate in a row end it at the next poll, before the gate is read.
The worker also applies the rules to the remediation of a drive that failed.
The **sweeper** applies them every minute to the remediations nobody drives (it lists up to 50 whose own failures or a step's failures reached five, and up to 50 whose drafting or checking try is past its deadline), acting on one only after it claimed its lease.

**Gate poller and liveness.**
The gate poller ticks every `RELEASE_CHECK_POLL_INTERVAL`, lists the 20 oldest `verifying` remediations, claims each one's lease, reads it again with `Get` (a snapshot listed without the lease may be torn), polls the gate once with the drafts rebuilt from the journal, releases the lease and wakes the worker.
While a poll runs the poller holds the lease again every third of its duration, as the worker does while it drives, so a status read that outlasts one lease keeps it and its verdict is committed; a lease another process took ends the poll's context at once, so a status read returns, and the poll writes nothing.
The worker and the poller are registered with the liveness registry beside the consumer and the outbox publisher, and each beats at every pass and every lease renewal: the worker is reported wedged after ten minutes (the step limit) plus two minutes (the park) plus one minute without a beat, the poller after `RELEASE_CHECK_POLL_INTERVAL` plus ten minutes plus one.

**Redrive.**
The system failure's transaction also writes one outbox row on `consumer.dead_letter:v1`, stored under the remediation's tenant as an `events.DeadLetteredMessage`: the stream `heal.triggered:v1`, the group `agent-remediation-heal-triggered`, the trigger's message id and key (`TriggerMessageID`, split at `@`), its stream fields with its payload added back (the remediation stores them apart), `failure_kind` `transient_exhausted`, an `error` naming the remediation, its try and the step that stopped it, and as `delivery_count` the failures of what stopped it (the step's, else the remediation's own, else 1).
The row's id derives from the remediation and the message, so each message is dead-lettered once, and a second system failure after a redrive, answering another message, writes a second dead letter.
The outbox publisher renders it as the dead letter's fields with the row's tenant and `agent-remediation` as producer (`renderConsumerDeadLetter`).
dead-letter-controller stores it, and its redrive re-adds the fields to `heal.triggered:v1` addressed to `agent-remediation-heal-triggered` with a fresh `outbox_entry_id`, so it is not taken for a duplicate.
`Accept` then resumes the remediation (`acceptExisting`, `resume`) in one transaction: it claims the message, moves the remediation back to `running` with its failure and its own failures cleared and the redriven message as its trigger's, and, when its try is still open, resets the failures of every step row not done, restarts a `drafting` or `checking` try's deadline from now (an hour, or ten minutes) and moves the try's fix row from `failed` back to `generating` (drafting, checking) or `verifying` (verifying, its edits and release checks kept and its verify error cleared), with the node outcomes it had before (`FixRepository.ReopenFixRow`, which changes only a `failed` row of this remediation: a row reopened `generating` takes back the outcomes `FailGenerating` rewrote, and a row reopened `verifying` the outcomes the try's clusters give).
The try keeps every row it committed, so the next drive or poll continues at the first step with no done row: no committed step runs again and no model call is repeated.
A remediation with no try, or whose try failed, has nothing else to change: the next drive opens its try.
A redrive of a round a later round replaced resumes nothing and only completes its message, and so does a redrive of a remediation that runs or is done.
A "Try again" of round N+1 and a redrive of round N sent at about the same time can leave two remediations of one release running: the redrive checks for a later round before the round N+1 trigger has created its remediation.

**Retention.**
The retention sweeper deletes `done` and `system_failure` remediations last updated more than the longer of `RETENTION_DAYS` and the 30-day replay horizon ago.
The foreign keys delete their tries, clusters and steps, and set the `remediation_id` of their fix rows to NULL.
A `system_failure` waits for its redrive until then; a redrive after it is deleted finds no remediation and starts the round afresh.

**Flow and type files.**
The flows and types are YAML files.
The built-in ones are embedded in the binary from `agent-remediation/files/`, with their conformance fixtures, and an install's own files are read over them at startup from the folder `AGENT_REMEDIATION_FILES_DIR` (see "Install files").
Every document names its `kind`: `flow`, `type` or `fixture`, and the loader reads every `*.yaml` and `*.yml` file below the root of a folder, so a layout means nothing.
It leaves out every file and directory whose name starts with a dot, with everything under such a directory: a Kubernetes ConfigMap mount keeps a second copy of each file under a dot-named directory, which would otherwise define every flow and type twice.
The loader checks the shape (known keys only, value types, unique names, no YAML aliases) and the startup check, `runner.Validate`, checks the meaning against the steps the registry holds.
Each file's revision is the first 12 hex characters of the sha256 of its content, the whole file.

```yaml
kind: flow
version: 1                      # the only supported version
name: rejected-release
trigger: heal.triggered  # the only trigger
types: [dbt-compile, dbt-parse, ...]   # in priority order
context: [previous_tries]       # context steps every cluster runs first
across_clusters: [edits_map_to_a_project, no_path_edited_twice, one_manifest_kind]
gate: [release_check]
tries: 3                        # at least 1
model_may_see: [code, logs]     # the data classes the model may be shown, at least one
approver: node_owner            # the step that names each node's owner
based_on: rejected-release@0123456789ab   # optional, see "Install files"
output:
  on_pass: { action: pull_request, emits: fix.proposed }
  on_give_up: { action: hand_over, emits: remediation.handed_over }
---
kind: type
version: 1
name: dbt-compile
match: { cluster: single, source: compile }   # node_types optional, absent matches any
context: [failing_node_source, dbt_log, failure_precedents]
agent: { prompt: dbt-compile, tools: [], drafts: 3 }   # tools is reserved and must be empty, drafts is at least 1
dependents check: [target_file_was_shown, content_changed, confidence_not_low]
based_on: dbt-compile@0123456789ab   # optional, see "Install files"
```

**Install files.**
`AGENT_REMEDIATION_FILES_DIR` (default `/etc/continuo-remediation-files`) names the folder where an install keeps its own flow, type and fixture files.
`main` opens it with `installFiles` and `loadRunnerFiles` loads it with `remediationfile.LoadInstall` over the built-in files.

- *The folder.*
  An unset or empty variable reads as the default folder, and a folder that does not exist means the install has no files and the built-in files run alone.
  A path that is not a directory, or a folder whose entries cannot be listed, stops startup (`the install's remediation files cannot be read`), so the component never runs without files an install put there.
- *Replacement.*
  A file with the `kind` and `name` of a built-in flow or type replaces that built-in whole: its lists stand as written and none of the built-in's lists is kept.
  A file of another name is added.
  Two files of the install's folder that define one kind and name are refused, the second at its own line with the file and line of the first.
- *One file per path.*
  An install file at the path of a built-in file (`types/dbt-compile.yaml`, say, possible only in a folder with subdirectories, never in the chart's flat ConfigMap) must replace what that built-in file defines.
  `LoadInstall` refuses one whose path holds a built-in flow or type that stays loaded, because no install file replaces it, at the line of the install file's first definition and naming both: `types/dbt-compile.yaml:1: type "my-compile" is in a file with the path of the built-in file that defines type "dbt-compile", which stays loaded; give the install file another path`.
  A replacement at the same path, a byte for byte copy among them, loads, and so does a file at the path of a built-in that another install file replaces.
  `remediation-check` applies the rule across all three kinds with `remediationfile.CheckInstallPaths`, after both loaders succeed: an install file at the path of a built-in file whose flow, type or fixture stays loaded is refused whatever the install file holds (a fixture at `types/dbt-parse.yaml` while the built-in type `dbt-parse` stays loaded: `types/dbt-parse.yaml:4: the fixture of type "dbt-compile" is in a file with the path of the built-in file that defines type "dbt-parse", which stays loaded; give the install file another path`), and so is a flow or type at the path of a built-in fixture that stays loaded (a built-in fixture stays loaded unless an install fixture of the same type, or of the same flow and scenario, replaces it).
  The message names everything the built-in file holds, each kind with its verb (`defines type "a" and holds the fixture of type "b"`).
  The component reads no fixture, so it applies only the flow and type part, in `LoadInstall`.
  So a path names one loaded file across flows, types and fixtures, which `fileRevisions` (the revision of each file a try ran, keyed by path) and `remediation-check`'s file count rely on, with no origin in any stored key.
- *The startup log.*
  Each replacement is logged at Warn, before the files are checked, as `flow <name>: replaced by <file>` or `type <name>: replaced by <file>`, flows first and then types, each by name, so a file the check refuses still shows what it was meant to replace.
  A file with the same bytes as the built-in it names replaces nothing and is not logged.
  `LoadInstall` returns these notes in its report.
- *`based_on`.*
  A flow or type file may carry `based_on: <name>@<revision>`: the built-in it was copied from and that file's revision (the first 12 hex characters of the sha256 of its bytes).
  Startup warns `<file>: based on <name>@<revision>, which is now @<revision>` when the built-in flow or type of that name has changed since, and `<file>: based on <name>, which is not a built-in <kind>` when there is none.
  A `based_on` that is not one name and one revision joined by an `@` is refused at the line of its key.
- *The flow that runs.*
  Heal triggers run only the flow named `rejected-release` (`runner.TriggerFlow`).
  An install adds a type by replacing that flow file: same name, the whole file, with the type added to `types`.
  A flow of another name is loaded, validated and played by `remediation-check` as itself (see "Conformance"), and no heal trigger runs it: `runner.FlowsNoTriggerRuns` notes each one as `flow <name>: no heal trigger runs it`, which startup logs at Warn after the validator's warnings and `remediation-check files` reports among its warnings.
- *Fixtures.*
  The component reads no fixture: it skips every `kind: fixture` document of both folders without decoding it, so an install's fixtures matter only to `remediation-check`, which loads the built-in fixtures and replaces one with an install fixture of the same `type` (a type fixture) or the same `flow` and `scenario` (a flow fixture); any other install fixture is added.
  `LoadInstallFixtures` returns the built-in fixtures it kept and the install's apart, so the check knows which side a fixture comes from whatever its path.
- *Removing a type.*
  The runner always runs the files it loaded at startup.
  A cluster of an open try whose type the loaded files do not define (an install type removed or rolled back while a remediation of it is in flight) fails its `plan` row on every drive (`cluster <n> has type "<name>", which the loaded files do not define`), counted like a step's failure, so at the fifth the remediation ends as a system failure whose reason names the type and its heal trigger is dead-lettered.
  A redrive (`continuo dlq`) once the file is back resumes the remediation with the plan row's failures cleared.
  An install therefore removes or rolls back a type only when no remediation of that type is in flight.

The chart fills the folder from `agentRemediation.files` and docker-compose mounts `tests/e2e/config/remediation-files` there (see the code locations below).
With files set, the chart refuses to render unless they reach the folder the component reads: agent-remediation's `components` entry needs a `remediation-files` volume that is a ConfigMap volume with an empty `configMap.name`, the only form that mounts the chart's ConfigMap with its digest (`checksum/agent-remediation-files`) on the pod template, so a changed file rolls the pod (any name, the chart's own included, is refused, since the pod would keep serving the files it read at startup), and a `volumeMounts` entry of it, with no `subPath`, whose `mountPath` is the entry's `AGENT_REMEDIATION_FILES_DIR`, or `/etc/continuo-remediation-files` when the entry does not set it, compared without a trailing `/` (`continuo.agentRemediation.filesDir` gives that folder, `continuo.agentRemediation.assertFilesMount` checks it); each failure names the entry and what is wrong.
With or without files, an empty-named `remediation-files` volume mounts the ConfigMap of the files only while a `volumeMounts` entry mounts it at that folder (the `mountedAt` field of its entry in `deployment.yaml`'s `$mountedConfigMaps`); mounted anywhere else, or nowhere, it mounts the `project-repos` ConfigMap, as a volume of any other name does, so a `components` list whose volume of that name holds the repository map at `/etc/continuo` keeps it.
The ConfigMap writes each file as a JSON string, which YAML reads as a double-quoted scalar, so the mounted file holds the given bytes, its last newlines included, and its revision is the revision of the file in the install's repository.

`continuo.agentRemediation.assertRemediationFiles` reads each file line by line as the loader does, and fails the render naming the file:
- *Empty documents.*
  The text before a file's first `---` is no document when it holds only blank lines and comments, and the text after every `---` is one, so a `---` that nothing, blank lines and comments alone, another `---` or a directive follows fails the render as `document <n> is empty`.
- *Directives and end markers.*
  A document's content ends at its first `...` end marker or directive line (one that starts with `%`); what follows up to the next `---` may hold only blank lines, comments, end markers and directives.
  A `%` line is text when the content before it does not parse on its own, since it continues a quoted string.
  The directive lines belong to the document the next `---` starts and are read with it by Helm's `fromYaml`, which applies the loader's rules (`%YAML 1.1` only, one `%YAML`, no repeated `%TAG` handle, no unknown directive).
  A directive no `---` follows, other text in that place, and an end marker before any document fail the render.
- *Duplicate keys.*
  `fromYaml` keeps the last of two keys, which the loader refuses, so the chart counts each document's lines that start with `kind` or `version` and a colon (the top-level keys in block style) and fails on two (`document <n>: version is defined 2 times`).
  A duplicate below the top level or in flow style is left to the component and `remediation-check files`, which refuse every duplicate key.

`TestLoad_EmptyDocuments`, `TestLoad_Directives` and `TestLoad_RefusesADuplicateKey` pin the loader's reading of each shape, `scripts/install-test/lint.sh` renders the same shapes, and `TestLoad_AgreesWithTheChartsFixtures` loads every lint fixture file of those shapes (`scripts/install-test/fixtures/remediation-files/{empty-documents,directives,duplicate-keys}`), each `accepted-*` file loading and each `refused-*` file refused.

A refused file stops startup and is logged on a line of its own naming file and line.
The check refuses an unknown step, a step at a stage it may not stand in (a context step in `preflight`, say), a missing stage, a flow that lists a type no file defines or no type, a gate that is not exactly one step that runs the release check, a step that reads evidence no earlier step of its chain provides, `tries` below 1, `drafts` below 1 (a type runs at least one draft), a flow with no `model_may_see` or one naming a class that does not exist, a context step of the flow or of a listed type that provides a key of a class the list leaves out (or a key with no class), a prompt step of a listed type that reads one, a flow with no `approver` or one naming a step that is not an approver, an output whose action is not `pull_request` (on pass) or `hand_over` (on give-up) or whose `emits` is no stream in `pkg/streams/contract.yaml`, an unsupported version or trigger, and two listed types whose matches can select the same failure.
A type no flow lists is a warning.
The loader also refuses, naming file and line, a `match.source` that is not a value of the `remediation_source` vocabulary (`validation`, `compile`, `seed_build`, `duplicate_table`, `parse`; an empty source matches any), since no failure carries it and the type would never select a cluster, and a `based_on` that is not `<name>@<revision>`.
In a fixture it refuses an unknown field, an unsupported version, a fixture that names both or neither of a type and a flow, a flow fixture with no scenario, a trigger with no failing node, a node marked unfixable with a reason no classifier gives, and a `revision` block under an entry of `member_answers`, which the suite never plays (only the fixture's own `answers.revision` is).
The checks run on the merged set of built-in and install files, so an install file that replaces `rejected-release` is checked as the flow every trigger runs.
Startup also refuses a file set that defines no flow `rejected-release`, the flow every heal trigger runs, and `remediation-check files` reports the same refusal.

**Steps and the registry.**
A step is a Go type under `service/steps/*` (`shared`, `source`, `rename`, `validation`, `contract`, `upstream`, `cross`, `gate`, `outputs`) with a `Meta` (name, kind, description, the evidence keys it needs and provides, the stages it may stand at) and the one method of its kind in `service/runner/step`: `Gather` (context), `Propose` (prompt, given a `Model` handle), `Check` (pre-flight), `CheckAll` (cross-cluster), `Submit` and `Poll` (the gate), `Approvers` (approver), `Pass` and `GiveUp` (outputs).
A prompt step reads a `step.PromptInput`: the failure, the evidence, the round (0 for the first) and, in a later round, the previous round's draft, last request and last answer and the findings of its pre-flight pass.
The failure, the evidence and the findings it is given are the runner's cleaned copies (see "What reaches the model").
`step.RevisionRequest` is the one place that decides whether the step revises and builds the request, and every built-in prompt step calls it.
`service/runner/registry.go` is the only non-test file that imports the step packages, and it builds every step from the runner's collaborators (`runner.Collaborators`: the ports the steps read and write through, without the model, plus the reader of the runner's tries, the release checks (`ports.ReleaseChecks`), the clock and the checkout patcher).
`main` builds them field by field from the adapters it built (`runnerCollaborators`), and a test checks that every field is set.
It also holds the Go type of every evidence key, which is how a step's stored output decodes again after a restart.
The runner reaches the model, the gate and the steps only through it, and a guard test holds that.

**What reaches the model.**
Every evidence key has a data class, declared beside its Go type in the registry (`Registry.EvidenceClass`; a step has no class of its own, it provides keys).
`code` covers `source_files`, `candidate_sql`, `code_bundle_source`, `own_change_diff`, `changed_ancestor_diffs`, `upstream_changes`, `contract_file`, `contract_entry`, `current_contract`, `image_packages`, `upstream_target`, `packaged_contract` and `draft`.
`logs` covers `failure`, `dbt_log`, `failure_precedents` and `previous_tries`, which also holds the diffs of the model's own earlier drafts.
The third class, `rows` (rows of data held in a warehouse), is held by no key.
The flow's `model_may_see` lists the classes its model may be shown (`[code, logs]` in `rejected-release`), and `Validate` refuses, at the step's own file and line, a context step of the flow or of a listed type that provides a key of another class, a prompt step of a listed type that reads one (every prompt reads `failure`, so a flow without `logs` refuses every type), and a key with no class.

The runner is the only code that cleans model input, and steps return raw text.
When a cluster's round runs its prompt step, `redactionFor` builds one `sanitize.Redactor` from the journal: it cleans every string of the cluster's gathered evidence, at any depth and in key order (`cleanEvidence`), then the raw findings of each earlier round's pre-flight pass, round by round, and hands the step the cleaned failure, evidence and previous-round findings.
The cluster's pre-flight pass, and every run after a restart, builds the Redactor the same way, so a placeholder always stands for the same value.
The Redactor replaces a private key, a credential (the password of a URL, a token of a known shape, the value of a `password`, `secret`, `token` or key-like name) and an email address with `[redacted:key:<n>]`, `[redacted:secret:<n>]` or `[redacted:email:<n>]`, numbering each distinct value from 1 within its kind in order of first appearance.
A numbered placeholder already in the raw text is a value like any other, so every numbered placeholder in a cleaned text is one the Redactor issued and restoring a cleaned text gives the raw text back exactly.
The previous round's request and answer are not cleaned again: the request was cleaned when it was sent, and the answer holds the model's placeholders.
catalog stores code and excerpts with the fixed markers of `sanitize.Text` (`[redacted:secret]`, `[redacted:key]`, `[redacted:email]`, see `components/catalog.md`), so the change-diff steps run `sanitize.Text` over both texts they compare (`shared.ChangeDiffer`), and a fixed marker is never a number the Redactor issued.

Before pre-flight, and again once every edit has its original and before the fix and its diff are stored, the runner writes each edit the way its original is written (`remediation.KeepFileConventions`): CRLF line endings when every line break of the original is CRLF, LF when it has only LF breaks (a file that mixes the two keeps the answer's), and a final line break exactly when the original ends in one.
A model answers with LF and its own choice of a final newline, so without this a one-line fix of a CRLF file is a rewrite of every line.
An empty original (a new file) or an empty answer is left as it is.

**A capped log with no row dumps.**
Once the Redactor has cleaned them, the prompt step's input (`redaction.prompt`) cuts every text of `logs`-class evidence (`failure`, `dbt_log`, `failure_precedents`, `previous_tries`, the diffs the last two hold included) and every finding of an earlier draft with `remediation.ModelLog` (`modelLogs`), so the rule holds for every log the model is shown, a log stored before the rule included.
The cut comes after the Redactor: a key or a token the cut splits is a placeholder by then, and every placeholder keeps the number the Redactor gives the whole text, whatever the cut leaves out.
`ModelLog` first cuts the row dumps with `pkg/rowdump.Cut`: a run of more than 20 lines next to each other that share one shape (two or more of one column separator, read in the order `|`, tab, `,`, `;`, with the same count; or the same number, three or more, of columns aligned with runs of two or more spaces, as pandas prints a frame, whatever the line width, which a placeholder changes) keeps its first 5 lines, and the rest becomes one line, `… 9,995 more rows like these were cut`, ending CRLF when the rows it stands for do.
An error line (the words error, exception, traceback, fatal or failure in any case, dbt's `FAIL`, or an exception class name such as `ValueError` or `HTTPError`) has no shape, and neither has a Python traceback frame (`  File "…", line N, in f`), so neither is ever part of a run or cut, even when it looks like a row.
Then a text still longer than 64 KiB (`remediation.ModelLogCap`) keeps its start and its end in whole lines, about half the cap each, around one line, `… <n> bytes cut from the middle of this log`, with the log's own line ending: dbt prints the command at the start of its log and the error and the summary at the end.
When whole lines would keep less than half of what fits at an end, the line the cut falls in is cut on a rune boundary instead, so a long error line at the end is never dropped whole, and a cut never keeps the carriage return of a CRLF it splits.
The cap applies to each text on its own.
The journal, the fix rows and the evidence a step reads keep every text whole; only what the model is shown is cut, and a pre-flight pass, which rebuilds the Redactor to restore a draft, cuts nothing.
A revision reuses the previous draft's request uncleaned; a request sent before logs were cut holds a log whole, exactly as the Redactor cleans it now, so `cutSentLogs` replaces, in that request's user text, every cleaned log text and earlier finding the cut changes by its cut, the longest first, so a text that holds another is still whole when its turn comes.
A request sent with its logs cut holds no such text and is reused as sent, and the journal row keeps the request as it was sent either way.

Before pre-flight, `restoreDraft` puts values back into the model's draft and finds what the draft may not keep.
A placeholder in an edit's content becomes its value only when that value occurs, as a whole token, in the edit's original or in a text of `code`-class evidence the cluster was shown (a value that starts or ends with a word character must not touch another one there, so `admin` is shown in `user = 'admin'` and not in `administrator`).
A placeholder for a value only a log, a precedent or a finding held stays in the content and is the finding `unknown_placeholder`.
The same rule decides an edit's path, where a refused placeholder is a finding too, and the rationale, where it stays as marker text and is no finding, since a marker in a pull request's text is harmless.
A numbered placeholder the Redactor never issued, in a path, a content or the rationale, is a finding, and so is a redaction marker (any case, closed or not) that an edit's content holds more often than its original does, so a mangled marker never reaches a pull request while a source file that already holds one stays fixable.
A finding names the token without its brackets and with its colons replaced by spaces, so cleaning it for the next round changes nothing.
The runner's rule is the second result of the pre-flight pass whatever the type lists, after the edit scope's, its findings follow the edit scope's on the pass row, and a pass that finds one sends the cluster back to the model in its next round, or hands it over `drafts_spent` in its last.
The pass row stores the restored draft, and the prompt row keeps its request as sent and the model's answer as received, with placeholders, so no journal row, artifact, release check, fix row or event holds a value only a log held.
The rationale's error lines come from the raw trigger and pass through `sanitize.Text` (`rationaleFactsFor`).

**The edit scope.**
A fix may change only the files inside the edit scope, whatever a type file lists, so a model a crafted log tricked cannot change what a project's image installs or how it connects to the warehouse.
`runPreflight` puts the rule's result first in every pre-flight pass, before the `unknown_placeholder` rule and the type's checks, as the check `edit_out_of_scope`, and runs the type's checks on the draft's edits inside the scope only (`EditScope.Within`), so a refused file never reaches the checkout a check reads or a tool it runs, such as the packager.
`remediation.EditScope` (`NewEditScope` over the repository paths of the install's projects, `PROJECT_REPO_MAP_PATH`) reads a path as an edit names it, in lower case, with a backslash read as a slash and the path cleaned (`./requirements.txt` and `models/../requirements.txt` are `requirements.txt`), and says whether it is outside the scope and which kind of file it is.
The list holds the files a fix of a node never needs that decide what is built, installed, run or fetched beside the project's own models, scripts and contracts, or how the project connects to the warehouse.
A `Makefile` a CI file calls stays inside: it is project code that CI runs, as a model is; `tox.ini` and `noxfile.py` are outside, as dependency lists, since they say what their environments install:

| Kind | Files |
|---|---|
| a CI file | every file under a `.github/`, `.gitlab/`, `.gitea/`, `.forgejo/`, `.woodpecker/`, `.circleci/`, `.buildkite/`, `.azure-pipelines/`, `.tekton/`, `.semaphore/` or `.teamcity/` folder; `.gitlab-ci.yml`, `.gitlab-ci.yaml` and any `*.gitlab-ci.yml` or `*.gitlab-ci.yaml`; `Jenkinsfile`, `Jenkinsfile.*` and a `Jenkinsfile` with a `-` or `_` suffix and no extension; `azure-pipelines.yml` and `azure-pipelines.yaml`; `bitbucket-pipelines.yml`; `.travis.yml`; `.drone.yml`; `cloudbuild.yaml`, `cloudbuild.yml` and `cloudbuild.json`; `.pre-commit-config.yaml`, a composite GitHub action's `action.yml` or `action.yaml`; `buildspec.yml`; `.woodpecker.yml` and `.woodpecker.yaml`; `appveyor.yml` and `.appveyor.yml`; `.cirrus.yml`, `.cirrus.star`; `CODEOWNERS` |
| a file that builds the project's image | `Dockerfile`, `Dockerfile.*`, `*.Dockerfile`, `Containerfile`, `Containerfile.*`, a `Dockerfile` or `Containerfile` with a `-` or `_` suffix and no extension (`Dockerfile-prod`, while `dockerfile_audit.sql` is a project file), `.dockerignore`, `.containerignore`, `docker-bake.hcl`, `docker-compose.yml`, `docker-compose.yaml`, `compose.yml`, `compose.yaml` and their variants (`docker-compose.*`, `docker-compose-*` and `docker-compose_*` ending `.yml` or `.yaml`, such as `docker-compose.override.yml`, which docker compose reads on its own, and `compose.*.yml` or `compose.*.yaml`), every file under a `.devcontainer/` folder, `.devcontainer.json`, `.gitpod.yml` |
| a dependency list | `requirements*.txt`, `requirements*.in`, `*-requirements.txt`, `*_requirements.txt`, `*-requirements.in`, `*_requirements.in`, `constraints*.txt`, a `.txt`, `.in` or `.lock` file in a `requirements/` folder, `pyproject.toml`, `.gitmodules`, `.python-version`, `.tool-versions`, `mise.toml`, `.mise.toml`, `runtime.txt`, `setup.py`, `setup.cfg`, `Pipfile`, `Pipfile.lock`, `poetry.lock`, `uv.lock`, `uv.toml`, `pdm.lock`, `pdm.toml`, `.pdm.toml`, `poetry.toml`, `pixi.toml`, `pixi.lock`, `conda-lock.yml`, `requirements*.lock`, `pylock.toml`, `pylock.*.toml`, `pip.conf`, `pip.ini`, `hatch.toml`, `environment.yml` and `environment.yaml`; `.condarc`, `.npmrc`; dbt's `packages.yml`, `dependencies.yml` and `package-lock.yml`; `tox.ini`, `noxfile.py` |
| a connection profile | dbt's `profiles.yml`, `.env`, `.env.*`, `*.env`, `.envrc`, `.netrc`, `.pypirc`, `.pgpass`, `.databrickscfg`, `.git-credentials` |
| a file continuo reserves for its release check | every file under a `.continuo/` folder, where the release check's source overlay keeps its `delete-paths` member |

A file named like one of the folders above (a file called `.continuo` or `.github`) is outside the scope too.
A `.sql`, `.py` or `.csv` file that only starts like `Dockerfile.`, `Containerfile.`, `Jenkinsfile.` or `.env.`, such as `models/dockerfile.sql`, is a model, a seed or a script of the project, inside the scope.

Each name is outside the scope in every folder, but the names a dbt properties file may carry, dbt's own `packages.yml`, `dependencies.yml`, `package-lock.yml` and `profiles.yml` and a composite action's `action.yml` and `action.yaml`, are inside it under a `models/`, `seeds/`, `snapshots/`, `macros/`, `analyses/` or `analysis/` folder right below a project's root: dbt reads them only at its project's root or in its profiles folder, and a properties file there may carry one of them, such as `profiles.yml` for a model named `profiles`.
A folder that only shares such a name, such as a monorepo's `models/` that holds the projects themselves, is no resource folder, so `models/marketing/profiles.yml` stays outside when `marketing` sits at `models/marketing`, and a path is read from the longest project root that holds it, so a project whose root lies inside another project's resource folder keeps its own `profiles.yml` outside; with no project paths configured, dbt's names are outside in every folder.
`tests/` is no such folder, since a Python project keeps its tests there, and a conda `environment.yml` is outside the scope in every folder, since an ML project keeps one beside each model under `models/`.

`EditScope.Findings` gives one finding per file outside the scope that an edit changes, writes or moves away (an edit's `RenamedFrom` deletes its old file), once per file (two paths that differ only in case are two files), in edit order: `<path> is <kind>, which a fix may not change; a fix that needs it is left to a person`.
Like any finding, it sends the cluster back to the model, whose revision is shown it, while the cluster has a draft left, and in its last draft hands the cluster over `drafts_spent` with the finding as its reason, so the person reads which file and why.
The type's checks still run on the rest of the draft, so a revision sees every finding at once, and do not run when no edit is left inside the scope, so a revision is never told it returned no file.
A placeholder the runner did not restore in such a path is written as words in the finding (`withTokenWords`), as `unknown_placeholder` names one, so cleaning the finding for the next draft never numbers it again.
An edit outside the scope gets no other finding of its own: `restoreDraft` records no `unknown_placeholder` finding for it and `markerFindings` never reads it, since the scope refuses it whatever it holds.
Before the cross-cluster checks and the gate, `finishTry` holds every checked draft, rebuilt from the journal, to the scope again (`scopeFindings`): a draft a runner of an earlier release checked, before the scope was a rule, would otherwise reach a release check, so a finding there commits a flow-level check row named `edit_out_of_scope` and fails the try on it as a cross-cluster check does (`failTryOnFindings`, members `unverifiable_edits`), and the next try's pre-flight holds its drafts to the scope.
`takeCheckApproval` does the same before it submits the drafts of a try a person let run after it waited for check approval.
A draft this runner checked never has one, and the check then writes no row.
`dbt_project.yml` stays inside the scope: the fix of a duplicate table renames the model's settings there, and the built-in `duplicate-table` fixture's fix edits it in every scenario.

**Approvers.**
The flow's `approver` names one step (`node_owner`; required, and validated at startup as a step of kind approver) that says who must approve what the remediation did with each node: the node's owner, whom ui asks to review the pull request.
`node_owner` (`service/steps/approver`) takes the nodes and the try's clusters (`step.ApproverInput`) and returns one `fix.Approver{NodeID, Owner, Source}` per node, `Source` a value of the `approver_source` vocabulary (`model.ApproverSource`).
It asks the `CandidateSourceReader` for the owners of all its nodes at once (`NodeOwners`: one read of the release's code bundle, whatever the number of nodes): a dbt node's owner is its `config.meta.owner` and a python node's the `owner` key of its contract entry, the ODCS `team.name` (`Source` `bundle`).
A node the bundle gives no owner, whether it holds no entry for it, no owner, is itself a permanent miss (`ports.ErrNotFound`) or cannot be read for another reason (logged as a warning), falls back to the first cluster whose `contract_file` evidence declares it, whose `team.name` the `ContractInspector` reads (`Source` `contract_file`); a contract that does not parse is logged and skipped.
The clusters the runner gives it (`workedClusters`) are the ending try's, each with the evidence its done context rows recorded, followed, for each node that try carried as settled from an earlier try (a cluster with no row in the try's journal), by the clusters of the latest earlier try that ran a context step for the node, each with the evidence its own rows recorded there (`settlingClusters`, over `RemediationRepository.ListContextOfEarlierTries`, which reads, in the ending transaction, the earlier tries' clusters that hold those nodes and their done context rows).
Nothing is copied into the later try, so a carried cluster still runs no step, counts no try and is shown to no prompt, while a python node declined after its `contract_file` step keeps that file's owner however many tries later the remediation ends.
A node with neither is recorded with an empty owner and `Source` `none`, so a reader can tell "nobody owns it" from "never looked at".
No bundle read error is the step's error, so an owner never fails the end.
The runner runs the approver inside the transaction that ends the remediation, so the bundle read is the only I/O that transaction makes besides Postgres: for the nodes the passed gate's drafts cover, whose owners reach the `pull_request` output (it stores them on the row it marks `proposed`), and, at every end with a coded node, for the handed-over nodes, whose owners `handOver` stores on the try's fix row and gives to `hand_over`.
A pass that also hands nodes over therefore reads the bundle twice.
The approver writes no journal row.
`FixRepository.RecordApprovers` merges by node id under the row lock (an added entry replaces its node's, the list stays sorted), so recording twice changes nothing, and a verified row with a fixed and a handed-over node ends with both owners.
A maintenance-mode end records approvers only for the unfixable nodes it hands over.
Owners are stored and announced as read, and are not cleaned, since ui needs the value to request a reviewer.

**Metrics.**
The runner counts what it does through the `ports.RemediationMetrics` port, which `adapters/metrics` implements over `pkg/metrics` (a runner built with none counts nothing).
A step collects its samples while its transaction is built, and `commitRun` counts them only after the commit returned, so a step that rolls back counts nothing and the step that runs again counts once.
Tokens and answers are the exception: they are counted when a model call that was not a cache answer returns, since a call whose commit is lost was still paid for.
Every series is labelled `tenant`, the tenant the remediation records, and `flow`, and all but the system failures are labelled `type`, the name of the type file that matched the cluster (`none` for a node no type matched; a node settled in an earlier try keeps the type of the cluster that settled it, and a node the classifier marked unfixable, which no cluster worked, is `none`).

- `continuo_remediation_tries_total{result}` counts each cluster a try worked, once, when the try ends: `passed`, `gate_failed`, `checks_failed` (a cross-cluster check or the gate refused the drafts at submit), `drafts_spent`, `declined`, `check_rejected` (a person rejected the try's check approval) or `model_refused` (the model provider refused the prompt step's request).
  A cluster no type matched, a carried-over one and a shared-upstream one that fell back to its members count nothing, and its members count their own result.
- `continuo_remediation_drafts_total{result}` counts each pre-flight pass: `passed`, `revised` (a check found something and a round is left) or `spent`.
- `continuo_remediation_outcomes_total{outcome,reason}` counts each failing node once, when its remediation ends: `fixed` with an empty `reason`, or `handed_over` with the node's hand-over code as `reason`.
  A node skipped because maintenance mode was on counts neither, and a remediation stopped as a system failure counts its nodes only when it finally ends.
- `continuo_remediation_system_failures_total{reason}` counts each stop: `step_failures`, `remediation_failures` or `deadline`.
  A remediation a redrive resumes and stops again counts again.
- `continuo_remediation_stage_seconds{stage}` times each committed step: `context`, `propose`, `preflight`, `cross_cluster`, `gate` or `output`.
  The flow's own context steps count under their cluster's type, and the cross-cluster, gate and output stages, which belong to no cluster, leave `type` empty.
- `continuo_remediation_model_tokens_total{direction}` counts the tokens in and out of each model call the model answered, an answer with no fix (`ports.AnswerError`) among them.
- `continuo_remediation_model_answers_total{model,stop_reason,category}` counts each model call the model answered, by the model that answered, how its answer ended (`tool_use` for a fix, `end_turn` for an answer that did not call the request's tool, `max_tokens` for one cut off at the token limit, `refusal` for a Model refusal) and the refusal category (the provider's, such as `cyber` or `bio`, or `none`).
  An answer that names no stop reason counts as `tool_use`, and the OpenAI adapters report `tool_use` for every answer they parse.

`deploy/OBSERVABILITY.md` lists the label values and holds the alerts on them (`RemediationHasNoType`, `RemediationSystemFailure`).
The classifier's `continuo_remediation_classified_total` is served by `remediation` (see `components/remediation.md`).

**Conformance.**
`service/conformance` runs every type a flow lists through nine scenarios (`first_draft_passes`, `preflight_revision_passes`, `drafts_spent`, `gate_fails_next_try_learns`, `tries_spent`, `declines_before_model`, `model_declines`, `model_refuses`, `redelivery`) and every flow through eight more (`two_types_one_project`, `two_projects`, `cross_cluster_fails`, `shared_upstream_declines`, `cross_project_declines`, `no_type`, `unfixable`, `maintenance`; a fixture's trigger node may carry `unfixable`), each in a world of scripted fakes (`adapters/scripted`: a scripted model behind the real response cache, release checks that pass or fail as the scenario says, a fixed clock) over the in-memory store (`adapters/memory`, which keeps the Postgres semantics the runner relies on, leases included), driven by the fixture files.
Each scenario's remediation follows a flow the suite names through the runner's `Deps.Flow`, the flow `Accept` records: a flow scenario the flow it plays (`RunFlowScenarios(ctx, name)`), and a type scenario `rejected-release` (`runner.TriggerFlowName`) when it lists the type, else the first flow by name that lists it, whose `tries` the scenario expects.
The component leaves `Deps.Flow` empty, which records `rejected-release`.
So an install's second flow is played as itself, and fixtures copied from `rejected-release` fail the scenarios it cannot handle (two types fixing one project in a flow that lists one type), while a faithful copy of `rejected-release` passes them.
A suite's `Mutate` hook, which a test sets, plants a value into a deep copy of each fixture before its scenarios, and each `Result` carries the model requests of its scenario in call order (`Requests`, read from the world's model, so a response-cache hit repeats none).
`TestSuite_EveryModelRequestIsCleaned` plants an email address and a password in every log, repository file and code-bundle source, adds their placeholders to every scripted answer, and holds that every scenario still passes, that no request shows either value, that some request of every type shows the placeholders and that every checked edit gets the values back.
`remediation-check` sets no hook and reports no request.
Every scenario runs for every type, and each derives its drafts and call counts from the type's `agent.drafts` and the flow's `tries`: in a type of one draft, `preflight_revision_passes` and `model_declines` expect the refused draft handed over as its drafts spent (`drafts_spent`) with the first draft's calls and no more, `model_refuses` refuses the first draft of a type of one draft and the revision of any other, after its first draft was refused, and expects the cluster ended with `model_refused` and no call after the refusal, and `redelivery` passes its first draft, with its second restart after that draft's pre-flight committed instead of between drafts; in a flow of one try, `gate_fails_next_try_learns` expects the failed try handed over.
The scenarios check the code each node is handed over with and the one `remediation.handed_over:v1` written, or that none is written where every node is fixed or maintenance mode skips the trigger.
`remediation-check`, a binary shipped in the image beside the component, has two subcommands and help.

- `files <dir>` loads the files the component would load with `<dir>` as its install folder: the built-in flow, type and fixture files, then the ones under `<dir>` over them (`remediationfile.LoadInstall` and `LoadInstallFixtures`, so replacement, `based_on` and the dot-name rule are the component's), and, once both load, refuses an install file at the path of a built-in file whose flow, type or fixture stays loaded, whatever the kinds of the two files (`remediationfile.CheckInstallPaths`, the one-file-per-path rule across all three kinds).
  It validates the merged set against the registry, checks that it defines the flow every trigger runs, and runs the suite over every flow and every type a flow lists.
  It prints one JSON object to stdout and human text to stderr: `files` (the number of distinct files that hold a flow, type or fixture of the merged set, built-in files included), `errors` (each message once: both loaders read every install file, so a file neither can parse would otherwise be reported twice), `warnings` (the load's notes, a replaced built-in and a `based_on` that has moved or names none, then the validator's, then a `flow <name>: no heal trigger runs it` for each flow other than `rejected-release`, then one `<file>: skipped, no loaded flow lists type <name>` for each built-in type fixture left out) and `scenarios` (`type`, `scenario`, `ok`, `error`; a flow scenario names its flow in `type`).
  When the files do not load or do not validate it reports the errors and runs no scenario.
  A type listed by a flow and with no fixture fails every scenario of it: an install type that replaces a built-in type and ships no fixture is played against the built-in's fixture of that name, while a type the install adds needs a fixture of its own.
  A built-in type fixture of a type no loaded flow lists (an install's `rejected-release` that drops a built-in type cannot remove the type's fixture) is left out of the suite (`builtinFixturesToPlay`), while every built-in flow fixture is played: an install whose flow does not handle a built-in fixture's failure ships its own fixture of the same type, or of the same flow and scenario, which replaces it.
  A fixture that nothing plays fails with one result of its own (`Suite.Run`): an install's type fixture of a type no flow lists, and a flow fixture of a flow no file defines, each naming its file.
  A message names a file by its path under the folder it came from, so a path under `flows/`, `types/` or `fixtures/` that `<dir>` does not hold is a built-in file.
  It exits 0 when nothing is wrong, 1 for an error or a failed scenario and 2 for a usage error, among them a `<dir>` that is not an existing directory (the component itself starts with a folder that does not exist, and `files` does not).
- `steps` prints one JSON array to stdout, one object per step the registry holds, sorted by name: `name`, `kind`, `description`, `needs` and `provides` (the evidence keys it reads and writes), `stages` (where it may stand), `may_stand_as_gate_run` and `data_class` (the data classes `code`, `logs`, `rows` of the evidence it puts in front of the model: the keys it provides and, for a prompt, the keys it reads; `Validate` holds against the flow's `model_may_see` only the keys a context step provides and a prompt reads).
  It is the catalog an install reads to write a file that names only registered steps, and it takes no argument.
- `help`, `-h` and `--help` print the overview of both subcommands, and `help <subcommand>`, `<subcommand> -h` and `<subcommand> --help` the block of one, to stdout with exit 0.

### Startup: fix rows with no remediation

The runner stamps a remediation on every fix row it writes, so a fix row in `generating` or `verifying` with no `remediation_id` is driven by nothing and would stay in flight for good.

`main` therefore calls `FixRepository.FailLegacyInFlight` once at every start, after the fix repository is built and before the runner's worker, gate poller and sweeper start and before the `heal.triggered:v1` consumer reads, so no new work starts while such a row is open.
Until the row is failed, release-controller's retry gate reads the latest try of a node in `generating` or `verifying` as a fix that may still land and refuses a retry with the open fix, and the release page counts it as an active fix and does not offer Try again.
One statement moves every such row to `failed` with the reason `continuo changed its remediation engine while this try was in flight; use Try again`.
A row that was `generating` takes the reason as its rationale.
A row that was `verifying` takes it as its `verify_error` and keeps its rationale, edits and release checks.
Each node outcome still in flight (`generating` or `verifying`) becomes `failed` with the same reason, because the release page reads a node's own outcome in preference to the row status.
A row that belongs to a remediation and a row that is not in flight are never touched, and a second call moves none, so every start runs it.
A runner row whose remediation the retention sweeper deleted also has no `remediation_id` (the column is cleared with the remediation), and it is never in flight, because the sweeper deletes only `done` and `system_failure` remediations, whose rows are terminal.
The reason is the constant `fix.NoRemediationInFlightReason`, and the `previous_tries` step leaves out a row that holds it.
The count is logged (Warn when rows moved, Info when none), a failure of the statement stops startup, and a shutdown that cuts the sweep short stops the process cleanly with exit code 0.
Once the row is `failed`, the release page surfaces the failed try and opens its "Try again" gate for a fresh round.
The chart rolls the agent-remediation Deployment with strategy `Recreate` (`scripts/install-test/assert-recreate.py` holds it to that), so a pod of the previous release has stopped before the sweep runs and cannot write such a row after it: a handler that finished its model call late could otherwise upsert `verifying` after the sweep, and nothing would finish the row.
From the moment the old pod stops until the new one is Ready, the `RemediationFixes` gRPC server answers nothing, so the release page's remediation panel fails to read for those seconds. docker-compose recreates the container on `up` (it stops the old one, then starts the new one), so it needs no setting.

A trigger that fails on every delivery leaves no row behind: `Accept` writes no fix row, and the row of a try is written by the worker that opens it, which the stuck rules end.
The consumer dead-letters the message on its fifth failed delivery, and a redrive of the dead letter reaches `Accept` again.

### Grouping the failing set

`domain/cluster` partitions the trigger's nodes into fix targets before any port is touched.
It is pure — it reads the failing set and a `TopologyView` built entirely from the trigger's own `changed_ancestors` (id, project, depth) and each node's project — so the routing decision is testable without the LLM or any adapter.

`Group(nodes, view, strategies...)` runs each strategy in order; every node no strategy claims becomes its own `KindIndependent` cluster targeting itself.
Output is deterministic: claimed clusters in strategy order, then the independents sorted by node id.

Two strategies are wired, in this order:

`CrossProjectCause` runs first.
A release changes one project, so a failing node whose `changed_ancestors` names an ancestor in ANOTHER project did not change itself, and a fix in its own project could never ship before the change that broke it (its release would be validated against the producer's production code).
Every such node is claimed at that ancestor, whatever its error signature and with no minimum group size; nodes are grouped per target into one `KindCrossProjectUpstream` cluster each, members sorted, clusters ordered by their smallest member.
A node with several cross-project changed ancestors takes the nearest (smallest `depth`), ties on the smallest id: the direct upstream is the contract it reads.
A node or ancestor that names no project is left alone.
A prospective cluster whose members are ALL dbt-test nodes is not emitted: a test is validation evidence, never a fix target, so its members are handed back unclaimed to the next strategy and, failing that, the independent default where they are skipped.
A mixed cluster (holding at least one model/seed/snapshot member) still forms, so the producer is fixed and its tests ride along.

`SharedUpstreamCause` runs on what is left:

- Nodes are bucketed by `error_signature`.
  An empty signature never groups, and a bucket of one is left for the independent default — one node is not evidence of a shared cause.
- Within a bucket, candidate changed ancestors are considered in ascending id order; an ancestor that names no project is never a candidate, since no fix can be placed at a table no node builds (an `unknown-external` node is such an ancestor, though release-controller's changed set never lists one); for each, the still-unclaimed members that list it in `changed_ancestors` are gathered, and a candidate with **at least two** such members becomes one `KindSharedUpstream` cluster targeting it.
  Taking the smallest ancestor id first makes both the assignment and the target choice independent of map iteration and input order.
  A candidate whose gathered members are ALL dbt-test nodes forms no cluster: a test is validation evidence, never a fix target, so those members are left unclaimed for the independent default (where they are skipped) rather than re-adding a column to the model they guard.
  A mixed candidate (at least one model/seed/snapshot member) still forms its cluster, so the model is fixed and its tests ride along.
- A bucket can therefore yield several clusters: the same failure reaching two unrelated changed ancestors gives `{a,b}→u` and `{c,d}→v` rather than falling through to four independent fixes.
  Members are disjoint across clusters, and clusters are emitted ordered by their smallest member.
- Because bucketing is per signature, one ancestor that broke its descendants in two DIFFERENT ways yields one cluster per signature, both targeting it.
  The runner's `coalesceUpstream` (`service/runner/try.go`) merges upstream clusters of either kind naming the same target into one — members unioned and sorted, first occurrence keeping its position, and the merged cluster cross-project if any input was — before any fixing starts.
  Fixing them separately would call the model twice for one file and have both fixes write the target's single artifact key, so the try would record two edits for one path of which only the last written exists.
  An independent cluster cannot collide this way: its target is the failing node itself, and a node appears in the failing set once.

Identical signatures are what make this safe, and they are only identical because the classifier strips the database's echoed `LINE n: <statement>` from the signature — that statement names the failing relation, so without the strip two siblings broken by one upstream change would never sign alike (see `components/remediation.md` § Error Signature Normalization).

The target of a shared-upstream cluster is a node that **may never have failed at all** — it changed, its descendants broke.
It is therefore absent from `resolved_node_ids` while appearing as an edit's `target_node_id`, which is exactly the shape a reviewer needs: two broken nodes, one file changed.

### The release checks of a fix

The gate (`ReleaseCheck.Submit` in `service/steps/gate/release_check.go`) posts one release check per project the try edits, and returns one `fix.ReleaseCheck{Project, Kind, CheckID, Phase: PhaseQueued}` per submission.

```
1. Bucket the edits by project (shared.Group): an edit's repository path is
   resolved against ProjectRepoPaths, choosing the project whose project root
   is the LONGEST prefix of the path (so a nested project resolves to the
   nearest one), ties broken on the smaller project name. A path no project
   claims is ErrUnmappedEdit. Two edits to ONE path is ErrDuplicateEditPath:
   an overlay holds one file per path, so the second edit would silently
   replace the first and the release check would run a file the try does not
   describe.
2. Check EVERY project before submitting ANY of them: a project that packed a
   python bundle may not also carry an edit that is not a python node's
   contract (ErrMixedManifestKinds). Checking first means a try one project
   cannot verify spends no release queue slot on the others, and never
   leaves release checks running for a fix that was never recorded. The
   three refusals are also the cross-cluster checks edits_map_to_a_project,
   no_path_edited_twice and one_manifest_kind, which run before the gate, and a
   refusal the gate meets at submit is a finding that fails the try, so the
   next try is shown why.
3. Per project, in sorted order:
   - checkID = CheckID(release_id, project, round, try).
   - python (the cluster produced a packed bundle): write it to
     <project>/<checkID>/odcs-bundle.json (application/json) — the canonical
     per-check key release-controller reads a Python project's artifact
     from — BEFORE submitting, because that object is read as soon as the
     submission is accepted. kind `python`, no overlay.
   - dbt: read each edit's proposed content back from the artifact the prompt
     step wrote, key it by its path RELATIVE to the project's project root, build a
     deterministic gzip tarball (overlay.Build), and write it to
     tenants/<tenant>/projects/<project>/<checkID>/source-overlay.tar.gz, sealed. kind=dbt,
     source_overlay_uri = that object.
   - Read the ORIGINAL release's image (tag and digest) for the project and POST the
     release check under checkID via POST /release-checks.
```

`overlay.Build` is pure and deterministic: members are written sorted by path with a fixed mode, zero timestamp, and zero ownership, and an edit that moves a file (`RenamedFrom`) adds the old path, relative to the project root, to a reserved member `.continuo/delete-paths` (one path per line, sorted, without repeats, present only when a fix moves a file) that the overlay fetcher reads instead of unpacking and the Job's staging step removes from the project, so the same set of files always produces the same bytes and a redelivery overwrites the object it wrote before rather than leaving two archives to choose between.
An empty, absolute, or upward-traversing member path is refused rather than written, since the archive is unpacked over a real project.

`CheckID(release, project, round, try)` (`service/steps/gate/check_id.go`) mints `verify-<release>-<project>-r<round>-t<try>`, with every character outside `[A-Za-z0-9._-]` replaced by a dash.
It is unique per (project, round, try), legible in every log line and on the release check page, and stable across a redelivery — release-controller's submission is idempotent on it.
The id is capped at 52 bytes (`63 - len("_candidate_")`): release-controller derives the check's candidate schema as `"_candidate_"` plus the id, and PostgreSQL truncates an identifier past 63 bytes rather than rejecting it, cutting the round-and-try suffix and then the project name — two tries would then share one schema and each validate against the other's leftovers.
Past the cap the release-and-project middle is shortened and given an 8-hex digest of what it held, so the prefix and the round-and-try suffix stay whole and two projects whose names diverge only past the cut still get separate schemas.

### Built-in types

`agent-remediation/files/types/` holds the ten types the flow `rejected-release` lists, in this priority order.
A type's `match` selects a cluster by its shape, the trigger's source and the target node's type.
Its `context` steps run after the flow's `previous_tries`, its prompt step makes one model call per round (two in the first round of `dbt-validation`), and its `preflight` checks run in one pass per round.
Every built-in type has `rounds: 3`.

| Type | Matches | Context steps | Prompt step | Pre-flight checks |
|---|---|---|---|---|
| `dbt-compile` | single, `compile` | `failing_node_source`, `dbt_log`, `failure_precedents` | `dbt-compile` | `target_file_was_shown`, `content_changed`, `confidence_not_low` |
| `dbt-parse` | single, `parse`, a dbt node or none | `failing_node_source`, `failure_precedents` | `dbt-parse` | `target_file_was_shown`, `content_changed`, `confidence_not_low` |
| `seed-build` | single, `seed_build` | `failing_node_source`, `dbt_log`, `failure_precedents` | `seed` | `content_changed`, `confidence_not_low` |
| `duplicate-table` | single, `duplicate_table` | `failing_node_source`, `model_rename`, `failure_precedents` | `duplicate-table` | `target_file_was_shown`, `content_changed`, `confidence_not_low`, `rename_matches_plan` |
| `dbt-validation` | single, `validation`, a dbt node or none | `candidate_sql`, `dbt_log`, `code_bundle_source`, `own_change_diff`, `upstream_changes`, `changed_ancestor_diffs`, `failure_precedents` | `dbt-validation` | `content_changed`, `confidence_not_low` |
| `python-validation` | single, `validation`, `python-node` or `python-api` | the contract steps below | `python-contract` | the contract checks below |
| `python-parse` | single, `parse`, `python-node` | the contract steps below | `python-parse` | the contract checks below |
| `csv-validation` | single, `validation`, `python-csv` | the contract steps below | `csv-contract` | the contract checks below, with `csv_read_kept` in place of `reads_kept` |
| `shared-upstream` | `shared_upstream` | `upstream_target`, `failure_precedents` | `upstream` | `content_changed`, `confidence_not_low` |
| `cross-project-upstream` | `cross_project` | `upstream_target`, `failure_precedents` | `upstream` | `content_changed`, `confidence_not_low` |

A single cluster whose target is a dbt test, and a cluster no type matches (a parse failure on a `python-csv` or `python-api` node, say), is handed over with the code `no_type` (see "The fallback rule" and "Hand-over").

**Source-file types** (`dbt-compile`, `dbt-parse`, `seed-build`, `duplicate-table`).
`failing_node_source` reads the offending file from the repository at the trigger's commit, at the owning project's `repo_path` joined with the path.
For compile the project key is the trigger's `node_id` (a compile rejection names the project, not a node) and the path comes from the trigger.
For parse and duplicate_table both come from the trigger's `project` and `file_path`.
For seed_build both come from the trigger, falling back to catalog's `GetNodeLocation`.
For a compile or parse failure on a `.sql` file the step also gathers the co-located `.yml`/`.yaml` siblings and the project's `dbt_project.yml`, best-effort.
It declines the cluster, with the reason recorded, when the trigger names no file or project, the project has no repository path, the file is missing (a definitive 404) or over the reader's 1 MiB cap, or, for duplicate_table, the claimant is a python node (its relation is declared in its contract file) or a dbt seed (its name comes from its CSV filename or project config, never from the CSV's contents).
`duplicate-table` reads only the claimant the release changed and names the competing producer by project and path without reading its source.
continuo names a node by its schema and model name, and in dbt the model name is the file name, so the type moves the claimant to a new name in the same schema rather than adding an alias or a schema: the `model_rename` context step fetches a checkout at the trigger's commit, reads the claimant's dbt project through `ports.ModelReferenceFinder` (`adapters/repofs.ModelReferenceFinder`, which walks the project, skipping hidden directories, `target`, `dbt_packages` and `logs`, reading the project's name and `models` settings tree from its `dbt_project.yml`, each `.sql`/`.py` base name as a model name, each `.sql`, `.py` or YAML file that refs the model as a reference (`ref('<name>')`, `dbt.ref('<name>')`, a relationships test's `to: ref('<name>')`; a two-argument ref only when its package is the project's own name, `remediation.RefsModel`), `dbt_project.yml` as a reference when its `models` tree holds a key of the model's name, and each `.yml`/`.yaml` that parses as a dbt properties file for its `models` entries) and provides `model_rename` (`remediation.ModelRename`, class `code`): the next free name of `<name>_v2`, `<name>_v3`, … (`remediation.NextModelName`; a name already ending in `_v<n>` goes on from `n+1`; a name is taken when the project uses it or catalog's live topology holds `<schema>.<name>`, asked through `ports.NodeLocator`, a failed read logged and read as free), the new path beside the old one, and every file that names the model (its properties entry and each `ref('<name>')`, one- or two-argument).
It declines a claimant that is not a `.sql` file, a project with no repository path and a repository that is not available, and it declines a model whose properties declare neither `continuo.entity` nor `continuo.grain` (in `meta` or `config.meta`) while another model of its project declares one, with the message `Renaming it to <name>_v2 fixes the duplicate, but the model has no metadata: add continuo.entity or continuo.grain to its schema.yml entry.` The `duplicate-table` prompt (`domain/prompt.AssembleModelRename`, tool `propose_fix` with an `updated_files` array) shows the model the plan, the claimant's file and each file that names it, and reads back the file at its new path (an edit with `RenamedFrom` set to the old path) and each other file (an edit in place whose original is the content the plan read); the draft names the old file as its target and its rationale opens with `ModelRename.Explanation` (which node already builds the relation, that the release was refused, the new name, and that the owner may rename it).
`rename_matches_plan` finds `rename_missing` when no edit moves the old path to the new one, `edit_outside_rename` for an edit at any other path than the new path and the plan's references, and `reference_left` for each reference that still names the old model (an entry `- name: <old>` in a properties file, a `ref('<old>')` in a SQL file), edited or not; `content_changed` counts a move as a change even when the content is the same.
When the table in dispute is not the model's name (`remediation.RelationTable` of the relation differs from the file's base name), the model's alias sets it: the plan changes the alias instead (`ModelRename.ChangesAlias`, `OldName`/`NewName` the alias's table names, `NewPath` equal to `OldPath`), the prompt is `prompt.AssembleAliasChange`, the answered model file is an edit in place, and `rename_matches_plan` asks for no move and scans no reference, since the model's name is unchanged.
A cluster that finished gathering before its type listed `model_rename` holds no plan: its prompt declines (`This fix was gathered before continuo planned the rename of a duplicate model; use Try again to start it afresh.`) and its check refuses `rename_not_planned`, so it never fails its step on every drive.
`rename_matches_plan` leaves out of its scan each file the draft moves away, which the fix's release check and the pull request delete.
A parse rejection precedes any Job, so `dbt-parse` shows the model the parser's `error_excerpt` under the heading "SQL parse error:" in place of a dbt log, and a parse or duplicate_table trigger has no dbt log at all.
`dbt-compile` and `seed-build` read the dbt log through `dbt_log`, which provides an empty text when the failure has none.
The model of the compile and parse types names the shown file it corrects (`target_file`) and returns its complete corrected content, and `target_file_was_shown` accepts only one of the shown files (an unambiguous path-suffix match, or an empty target when exactly one file was shown).
`seed-build` shows the failing CSV, asks for the complete corrected CSV, changes only what the error needs and never invents a data value: when a bad value cannot be inferred, the model answers with the CSV unchanged or with low confidence, which `content_changed` and `confidence_not_low` turn into a finding, so the node ends with no fix rather than a false-positive fix.

**`dbt-validation`.**
A validation failure carries the node's candidate SQL, and the type uses two calls in its first draft.
`candidate_sql` reads that SQL from the object `candidate_artifact_uri` names: dbt's own compiled SQL of the node, as its project's compile Job stored it (`tenants/<tenant>/projects/<project>/<manifest_release_id>/compiled/<manifest_unique_id>.sql`), with production schema names, since the validation pod points its upstream tables at the candidate schema itself.
It declines a python node, a dbt seed (whose candidate artifact is its seed check file, not SQL), a failure with no candidate artifact and one whose artifact cannot be read.
`code_bundle_source` resolves the node's real source: the release's code bundle first (keyed by `unique_id`, no path mapping needed), then the repository at the trigger's commit on a permanent bundle miss; a read error that is neither a 404 nor over the cap is the step's error, which the runner retries.
It declines a source that is not a dbt model, a file over the cap and a node whose source, file path, project or the project's repository path is unknown, since the mapping is needed to record the file's repository path on the fix, not only to read it.
`own_change_diff` diffs that source against the version that runs now, `changed_ancestor_diffs` diffs the three nearest changed ancestors against their promoted versions, and `upstream_changes` adds catalog's recent upstream history.
The first call asks the model to fix the candidate SQL, without weakening tests or contracts, and its answer is stored as the candidate artifacts (`round-<r>/try-<t>.sql`, `.diff`) for audit.
The second call asks it to apply that diagnosis to the real source, and its answer is the draft's one edit (`round-<r>/try-<t>.source.sql`, `.source.diff`) whatever it holds: `content_changed` and `confidence_not_low` judge it, so a refused answer is a finding the next draft corrects.
The model's `suspected_root_cause_node` is parsed but neither persisted nor emitted: the root cause is decided by grouping on the release's changed-ancestor topology and proved by a fix's release check.

**Contract types** (`python-validation`, `python-parse`, `csv-validation`).
A python node is an ODCS contract file (`contracts/*.odcs.yaml`) declaring the relations it reads and the columns it produces, and a python-csv node is a contract naming its schema and table, a `csvSource` whose value is the uri of the file the runtime loads (its one read, named `csv`) and the columns it promises that file carries.
The three types repair the file that declares the node, and the model returns the complete new content of every file it changes (`updated_files`).
Their context steps are, in order, `contract_file` (fetches the repository tarball at the commit and locates the one contract file whose `id` is the node's; declines a node id that names no schema and table, a trigger with no project, a repository that is not available, and a node that no file or several files declare), `failing_siblings` (declines when another node declared in the same contract directory also failed validation in the release, since a fix is packaged from the whole directory and the sibling would fail the fix's release check: the two nodes must be fixed together), `image_packages` (declines a release that records no package list for the project's image), `dbt_log` (the runner log), `contract_entry` (the node's normalized contract from the release's code bundle), `current_contract`, `upstream_changes` and `failure_precedents`.
A parse rejection carries the parser's text in place of the runner log and has no code bundle entry, since the rejection precedes the parse that produces one.
`python-parse` repairs only the SQL of the node's declared reads, so that every read parses with every relation schema-qualified, and the type exists because the parser never reads the script the trigger names: the rejected SQL is one of the node's `readQueries` in the contract file.
`python-validation` is told the file declares exactly one node and is confined to what validation checks (the declared reads, the columns and the config), and for a `python-api` node, whose script fetches its own data and which declares no reads, it may change only the columns and the config and is told never to add a read.
`csv-validation` is told the CSV file is the source of truth: the contract is corrected to match the file's header, and the `csvSource` uri may be corrected but the `csvSource` is never removed or renamed.
The pre-flight checks are `contract_paths_inside_folder` (a draft changes a file, inside the contract directory that declares the node, and no file twice), `yaml_reads` (a `.yaml` file reads as a contract), `node_identity_unchanged` (every node the answer's files declared is still declared, with `id`, script, kind, `team.name`, schedule, criticality and `secretRef` unchanged), `reads_kept` (a read may be corrected or replaced, never dropped; `csv_read_kept` for `csv-validation` additionally refuses a node that declared a `csvSource` and no longer does), `no_new_secret_ref` (a fix may add nodes but never grants a node credentials, and a changed `secretRef` is refused by the identity check), `declared_once` (the node is still declared by exactly one contract file, in the directory the fix packages) and `contract_packages` (packs the patched directory with `continuo-runtime pack` and the image's package list, so a contract the packaging tool refuses is a finding, and the packed bundle is what the gate submits).
Both `reads_kept` and `csv_read_kept` apply to every node the answer touches, so a python-node sibling's read in a directory the fix packages whole cannot be dropped either.

**Upstream types** (`shared-upstream`, `cross-project-upstream`).
The cluster's target is a changed ancestor, repaired once for every failing member.
`upstream_target` reads the ancestor's source from the release's code bundle, finds the file and project that declare it (the location the rejected release's candidate declares, carried on the trigger's `changed_ancestors`, then `GetNodeLocation`) and diffs it against the version that runs now.
It declines a cluster with no failing member, an ancestor that is not in the bundle, is not a dbt model, cannot be located (a brand-new ancestor has no promoted location) or whose project has no repository path.
The `upstream` prompt shows the ancestor's source with the diff of what this release changed in it, the node id and error excerpt of every failing member and precedent (loaded from the first member, since every member shares the signature by construction), and returns the ancestor's complete corrected source as the draft's one edit, whose `target_node_id` is the ancestor.
For a cross-project cluster the prompt adds the keep-both clause: the downstream models cannot change in this release, so the repaired model keeps what it now produces and the column or relation the downstream models read.
A cluster that cannot be repaired ends by its shape: the members of a `shared_upstream` cluster become clusters of their own, and the members of a `cross_project` cluster are skipped (see "The fallback rule").

### Artifact keys

The single-file prompt steps (`dbt-compile`, `dbt-parse`, `seed`, the second call of `dbt-validation`, and `upstream`) write their corrected file and unified diff under the try-level keys `proposed-fix/<release_id>/<node_id>/round-<r>/try-<t>.source.sql` and `.source.diff` (or, for the first call of `dbt-validation`, the candidate SQL, `round-<r>/try-<t>.sql`/`.diff`), and every proposed outcome from them carries exactly one edit built from that pair.
For an upstream fix the `<node_id>` in the key is the **ancestor** being repaired, not any of the nodes that failed.
The python contract steps, whose answer is a list of files, write one pair per edit under `proposed-fix/<release_id>/<node_id>/round-<r>/try-<t>/edit-<i>.content` and `.diff`.

Release check artifacts are keyed by the release check instead of the try: a packed bundle goes to `<project>/<check_id>/odcs-bundle.json` (the canonical per-check key release-controller reads a Python project's artifact from) and a dbt source overlay to `tenants/<tenant>/projects/<project>/<check_id>/source-overlay.tar.gz`, in the folder of the remediation's tenant's projects (`pkg/tenantfiles.ProjectKey`), so it is stored sealed with that tenant's key, and the worker stages it into the compile Job through execution-controller, which opens it.
Both are idempotent on a redelivery, the check id being a pure function of (release, project, round, try) and the overlay's bytes a pure function of its files.

### Outbox publisher

A background goroutine drains the due `agent_remediation_outbox` rows (`status` `pending`, or `scheduled` once its retry is due) and XADDs each to its stream.
The XADD goes to the prefixed key (`continuo:<stream>`) with `NOMKSTREAM`: it never creates the stream, and while the stream is missing (before `streams-init` has run, or after Redis lost its data) the publish fails with `stream <key> does not exist; the streams-init step creates it` and the outbox retries the row, dead-lettering it `transient_exhausted` after its 13 attempts (about 24 minutes).
The publisher's `Render` builds each row's fields by its stream (`entry.StreamName`), and `xaddArgs` adds `outbox_entry_id` (the row's id, for downstream dedup) to every message: a `fix.proposed:v1` row (`renderFixProposed`) stores its payload under its tenant (`pkg/outbox.WrapTenant`) and renders as the JSON `payload` beside `tenant_id`, the tenant it is stored under, the remediation's; a `remediation.handed_over:v1` row (`renderRemediationHandedOver`) renders as the full event envelope (`event_id` the row's id, `tenant_id` the stored tenant, `occurred_at` the row's creation time, `producer` `agent-remediation`, `schema_version`, `payload`); a `consumer.dead_letter:v1` row (`renderConsumerDeadLetter`), the dead letter of a runner remediation's trigger, renders as that dead letter's fields under the stored tenant, with `agent-remediation` as producer; and every other row, the pull-request events `fix.pr_opened:v1` and `fix.pr_closed:v1`, renders as the JSON `payload` beside `tenant_id` `default`.
A proposed, handed-over or dead-letter row that is not stored under a tenant or does not decode is permanent.
Because an outbox dead letter stores the fields `Render` returns (`renderOriginal` in `pkg/outbox/deadletter.go`), a redriven dead letter keeps its tenant.
An outbox dead-letter row (`DeadLetterEventType`) is rendered with its own fields and no tenant.
catalog, which reads `fix.pr_opened:v1` and `fix.pr_closed:v1`, writes each message under its `tenant_id` and dead-letters one that carries none.
`pkg/outbox.Processor` drains `agent_remediation_outbox` when a writing transaction commits and every 5 seconds.
An `AFTER INSERT` trigger on the table sends a `pg_notify` on the channel `agent_remediation_outbox` at commit, which wakes the relay through its dedicated `LISTEN` connection; the 5 second poll publishes rows whose retry came due and recovers a notification lost while the listener reconnected.
Each drain claims up to 64 due rows per batch in `(created_at, id)` order, publishes the rows of one aggregate in creation order one row at a time (a row that fails holds back the younger rows of its aggregate in the batch), and gives each row 13 publish attempts before it is dead-lettered to `outbox.dead_letter:v1`.
The claim, the withholding rules and the wake-up are described in `docs/arch/05-error-classification.md`, "Outbox processor resilience".

## LLM Integration

The `LLMProvider` port is backed by one of three adapters selected at boot via `LLM_PROVIDER`:

| Value | Target | Notes |
|---|---|---|
| `anthropic` | `LLM_BASE_URL` when set, otherwise the Anthropic API (`https://api.anthropic.com`) | Model from `LLM_MODEL` env var (e.g. `claude-haiku-5-5`). |
| `openai` | `LLM_BASE_URL` when set, otherwise the OpenAI API (`https://api.openai.com`) | Model from `LLM_MODEL`. |
| `openai-compatible` | Operator-supplied endpoint (`LLM_BASE_URL`, required) | Used for local stub-llm in dev and e2e environments; model from `LLM_MODEL`. |

`LLM_BASE_URL` is the server root every provider's requests go to; empty means the provider's public address.
It is an `http://` or `https://` URL with a host, carries no `user:password@`, `?query` or `#fragment`, and does not end in `/v1` (the adapters append `/v1/...` themselves); a trailing slash is removed.
`pkg/config.LoadLLM` validates it together with `LLM_PROVIDER` at boot, and the process refuses to start on a value it rejects.
`agent-chat` loads the same settings through the same function.

Every request offers one tool, the prompt step's, and the prompts, which every provider shares, tell the model to always answer through it.
The single-file prompt steps (`dbt-compile`, `dbt-parse`, `seed`, `dbt-validation` and `upstream`) offer `propose_fix`, whose answer describes one file, and `duplicate-table` offers `propose_fix` with an `updated_files` array, one entry per file of the rename, each edit stored under `proposed-fix/<release_id>/<node_id>/round-<r>/try-<t>/edit-<i>.content` and `.diff`; the python contract prompt steps offer `propose_python_fix` / `propose_csv_fix`, whose answer is an `updated_files` array of `{path, content}` objects.

The OpenAI adapters (`openai`, `openai-compatible`) force the tool (`tool_choice` names it) and make one plain request with `max_tokens` 16000, which a 120-second limit on the whole request bounds (`llmClientTimeout`, the HTTP client `main` gives them).

The Anthropic adapter works on the current Claude models, `claude-haiku-5-5` (the chart's default), `claude-sonnet-5-5`, `claude-opus-5-5` and `claude-fable-5-2`, with one request shape for all of them; an install on an older model sets `llm.model` to one of these.
These models refuse a forced tool with HTTP 400, so the request sends `tool_choice: {type: "auto"}` and marks the tool `strict`, with a schema that closes every object in it (`additionalProperties: false`, `closedSchema`), so the call's fields always match the schema.
It asks for adaptive thinking with its summary shown (`thinking: {type: "adaptive", display: "summarized"}`) at effort `high` (`output_config: {effort: "high"}`), all fixed in code, allows `max_tokens` 64000, the model's thinking included, and streams the answer (`stream: true`).
The adapter reads the server-sent events and joins the answer in memory at `message_stop`: the answering model and tokens (`message_start`, `message_delta`), how the answer ended (`message_delta`'s `stop_reason` and `stop_details.category`), and the pieces of the input of the request's tool call (`input_json_delta`); thinking and text blocks are read past.
The thinking summary is asked for so the stream sends data while the model thinks: with the thinking hidden, a thinking block sends nothing between its start and its end, and a long think would trip the idle limit; thinking is billed the same whatever is shown.
Nothing is stored per piece: the journal stores the request and the complete answer in the prompt step's row.
No limit bounds the whole Anthropic request: it is stopped when no data comes for 60 seconds, from the request to its headers and then between two reads of the stream, and the step's limit (10 minutes, `runner.DefaultStepTimeout`) bounds it otherwise, so a big model at a high effort can answer for minutes.
A stream that ends before `message_stop`, one that carries an `error` event (such as `overloaded_error`) and one stopped by the idle limit fail the call, and nothing of the answer is kept.

The Anthropic adapter reads how the answer ended before it reads the content:

- `tool_use` with a call of the request's tool: the fix, a `ProposeResult` whose `StopReason` is `tool_use` and `RefusalCategory` is `none`.
  A call in an answer that ended any other way is no fix: it is a `ports.AnswerError` with the stop reason `end_turn` and the detail `the answer ended with <stop_reason> before its <tool> call was complete`.
- `refusal`, before any output or in the middle of the stream: a **Model refusal**, a result (not an error) whose `StopReason` is `refusal` and `RefusalCategory` the provider's `stop_details.category` (`none` when it is null), with no field of a fix; any partial content is thrown away.
  The response cache keeps it like any answer, so a step that runs again after a lost commit replays it instead of asking the model again, and the runner hands the cluster over with `model_refused` (see "Stage order").
- `max_tokens`: a `ports.AnswerError` with the stop reason `max_tokens` and the detail `the answer reached the limit of 64000 tokens before its <tool> call was complete`.
- any other answer with no call of the request's tool (for example `end_turn` with plain text, or a call of another tool): a `ports.AnswerError` with the stop reason `end_turn` and the detail `the answer ended with <stop_reason> without calling <tool>`.

An `AnswerError` is the step's error, so the runner runs the step again; it carries the answer's model and tokens, which the model handle adds to the step's row and counts.
The OpenAI adapters report `tool_use` for every answer they parse.

`TestAnthropic_LiveAnswerIsAFix` (`adapters/llm/anthropic_live_test.go`) runs the adapter against the real Anthropic API, skipped unless `ANTHROPIC_API_KEY` is set, with the model `ANTHROPIC_MODEL` (`claude-haiku-5-5` when unset), and writes the answer's event stream to `ANTHROPIC_RECORD_DIR`, when set, for the adapter's unit tests, which replay the streams under `adapters/llm/testdata/anthropic`.
The workflow `llm-live` (`.github/workflows/llm-live.yml`) runs it for each of the four models on a pull request that changes an LLM adapter of agent-remediation or agent-chat, and once a day, with the repository secret `ANTHROPIC_API_KEY`, a key of the Anthropic Console workspace `continuo-ci`, whose monthly spend limit is $20; a pull request from a fork, which gets no secrets, skips it.
Every tool's parameter schema is rendered by one builder, which gives an array parameter an `items` subschema whose properties are all required, so the model is told an element's exact shape rather than inferring it from the parameter description.
Every prompt step's tool, including the two calls of `dbt-validation`, asks the model for its `rationale` argument as one sentence describing the edit it just made, never a diagnosis or cause of the failure — the composed try rationale (see the `fix` table above) renders it verbatim under its own "Model's note:" label rather than treating it as an explanation of anything else.

**A cluster makes one call per draft it needs**, two in the first draft of `dbt-validation`.
A rejected release with three independent failures makes at least three calls; one whose three failures share a changed ancestor makes at least one.
The response cache keys on the request as well as the idempotency key, so the calls of one remediation do not collide.

The first draft's request is built from the cluster's evidence, and each later draft is a revision: the last request of the draft before, the answer the model gave to it and the findings of the checks (see "Drafts and revisions").
The model handle of the step sets the idempotency key from the remediation, try, cluster and draft, so a revision never shares a key with the draft it corrects.
The evidence a request is built from is the runner's cleaned copy of what the steps gathered, and the model's draft is restored before pre-flight (see "What reaches the model").

Which tool fields are populated differs per type:

- **Python validation** (a validation trigger whose `node_type` is `python-node` or `python-api`): one `propose_python_fix` call per draft.
  The adapter is given the failure text, the runner log, the node's contract entry as the release parsed it, the verbatim ODCS contract file declaring it, the node's current contract as continuo last promoted it (when it has one, under a `Current contract` heading that marks it for reference only: the published form carries the version continuo numbered and its provenance and reads properties, which the model is told not to copy into the file), upstream contract diffs, precedent, and the earlier tries' diffs and why each was refused, and returns `updated_files` (each changed file's complete new content), `rationale`, and `confidence`.
  The prompt tells the model each contract file declares exactly one node, constrains it to what validation actually checks — the node's declared reads, its columns, and config — and forbids touching the fields that identify the node (the id, the schema object's name, script path, team, schedule, criticality), since changing one makes it a different node rather than a fixed one.
  For a `python-api` node the prompt says the script fetches its own data (for example from an HTTP API) and that the node declares no reads, so the model may change only its columns and `config` and is told never to add a read; the node's `secretRef` is on the never-touch list.
  A draft that adds, changes or removes `secretRef` on an existing node (the `node_identity_unchanged` check compares it), or that adds a new node carrying one (`no_new_secret_ref`), is a pre-flight finding, so no release check is submitted for it: a fix may not grant or revoke credentials.
  There is no `suspected_root_cause_node` field: the verdict comes from a real release, not from the model's guess.
- **Python parse** (a parse trigger whose `node_type` is `python-node`): one `propose_python_fix` call per draft, the same tool and answer shape as the python validation call.
  The adapter is given the parser's error text (the trigger's excerpt — there is no runner log, since no Job ran), the verbatim ODCS contract file declaring the node, the node's current contract (when it has one), upstream contract diffs, precedent, and the earlier tries' diffs and why each was refused.
  The prompt constrains the model to the SQL of the node's declared reads — make every read parse with every relation schema-qualified — and forbids touching the columns, config, or any identifying field.
- **Validation (dbt)**: two calls in a cluster's first draft.
  Call 1 is given the candidate SQL, sanitized dbt log, the diff of what this release itself changed in the failing model (last promoted version vs. candidate, from catalog's `GetNodeVersions`), the diffs of its recently-changed upstreams (from `GetUpstreamChanges`, server-capped at 5 ancestors/8 KiB each), and precedent, and returns `proposed_sql`, `rationale`, `confidence`, and `suspected_root_cause_node`.
  Call 2 is given the failing node's resolved real source (the release's code bundle, or a GitHub repo read on a permanent bundle miss) and the call-1 rationale, and returns a corrected version of it, which is the draft's one edit whatever it holds: an empty, unchanged or low-confidence result is a finding of `content_changed` or `confidence_not_low`, so the next draft corrects it.
  A later draft revises the last call of the draft before it.
- **Shared upstream**: one `propose_fix` call per cluster.
  The adapter is given the changed ancestor's source (from the release's code bundle), the diff of what this release changed in it, the node id and sanitized error excerpt of every failing descendant that shares the cause, and precedent (loaded from the first member — every member shares the signature by construction).
  It returns `proposed_sql` (the ancestor's complete corrected source), `rationale`, and `confidence`.
  An empty answer, the ancestor's source returned unchanged, or a low-confidence answer is a finding of `content_changed` or `confidence_not_low`; when the last round is still refused, the cluster falls back to independent per-node fixes rather than failing.
- **Compile**: one call per draft.
  The adapter is given every gathered file (the offending file plus any co-located `.yml`/`.yaml` siblings and `dbt_project.yml`), the sanitized dbt compile error, and precedent, and returns `target_file` (which shown file to change), `proposed_content` (that file's complete corrected content), `rationale`, `confidence`, and `suspected_root_cause_node`.
- **Seed**: one call per draft.
  The adapter is given the failing CSV, the sanitized dbt seed error, and precedent, and returns `proposed_content` (the complete corrected CSV), `rationale`, and `confidence`.
  The seed prompt has no `suspected_root_cause_node` field — a bad seed value has no upstream node to blame.
- **Duplicate table**: one call per draft, made only when the target claimant's `node_type` is `dbt-model` or `dbt-snapshot` — a python or dbt-seed target is declined before any call (a python node's relation lives in its contract file (the ODCS file under `contracts/`), not the named file; a seed's relation name comes from its CSV filename or project config, not the CSV's own content, and treating an edited CSV as a fix would mean accepting a data edit).
  The adapter is given the offending file (the claimant the release changed), the contested relation (`relation_id`, not `node_id` — the two differ once the target carries an alias), the competing producer's `other_project`/`other_file_path` — never the competing file's content — and precedent, and returns `target_file`, `proposed_content` (the complete corrected file, renaming what it produces), `rationale`, and `confidence`.
  No dbt log is involved (there is none) and no `suspected_root_cause_node` field (a naming collision has no upstream node to blame).

Every type's precedent section (the `failure_precedents` step, described under gRPC calls to `catalog` above) is fetched via `GetPrecedents` and rendered the same way regardless of type: the first few resolved precedents in full (excerpt, resolution diff, fix-PR link), every other match as a one-line mention.
`GetPrecedents` additionally returns `edited`, the provenance of the merged fix PR that resolved the precedent — one entry per node the PR touched, which need not be the precedent's own node (a fix for one node's failure can consist of editing an upstream ancestor instead).
A full-rendered precedent shows each `edited` entry whose node differs from the precedent's own as `resolved by editing upstream node <node_id> (<path>):` followed by that node's diff; an entry the server flags `amended` (a human changed the fix before merge) is preceded by a caveat.
The caveat's wording follows the server's `diff_is_shipped` flag on the entry: when `diff_is_shipped` is true the diff was rendered from the promoted post-close `:NodeVersion` — the code that actually shipped — and the caveat says so; when it is false the amended PR merged but the merged version is not recorded yet, so the diff is the originally proposed one and the caveat says the merged version is not recorded rather than claiming it shipped.
The own-node caveat path (a precedent carrying both a `resolution_diff` and an own-node `amended` `edited` entry) uses the same `diff_is_shipped`-aware wording.
A precedent whose `edited` entries all target its own node renders exactly as before, with no upstream wording; a precedent with `edited` entries but no `resolution_diff` still renders in full, using the `edited` diff(s) as the resolution shown.

The `ProposeResult` struct carries every possible field (`proposed_sql`, `proposed_content`, `target_file`, `files` — the multi-file answer — plus `rationale`/`confidence`/`suspected_root_cause_node`/`model`, and how the answer ended, `StopReason` and `RefusalCategory`) regardless of tool; each prompt step reads only the fields its prompt asked for.
Both the Anthropic and the OpenAI-compatible adapter parse `target_file`, `proposed_content`, and `updated_files` from the tool-call arguments alongside `proposed_sql`.
`suspected_root_cause_node` is still in the two single-file prompts' schemas and still parsed onto the draft, but it is **not persisted and not emitted**.
Root cause is decided by grouping on the release's own changed-ancestor topology and proved by a fix's release check, not taken from the model's guess.

If an OpenAI response contains no tool call (or no choices), the adapter returns an error, which is the step's error: the runner runs the step again.
If the tool call is present but the type's content field (`proposed_sql` for validation, `proposed_content` for compile/seed/duplicate_table) is empty or unchanged from the original, the draft has no edit or no change, which `content_changed` turns into a finding.

### Idempotency-keyed response cache

The concrete `LLMProvider` is wrapped at boot by a best-effort caching decorator (`service/llmcache.CachingLLMProvider`) before it enters the runner.
A step commits after its model call, so a lost commit runs the step again, which would re-pay the expensive completion.
The decorator makes the external LLM call effectively-once **per step run**: it keys each request on `sha256(LLM_MODEL ‖ idempotency-key ‖ canonical-JSON(ProposeRequest))` (hex, prefixed `llmcache:`, and stored under the Redis key prefix as `continuo:llmcache:<hex>`), returns a cached `ProposeResult` on a hit, and on a miss calls the wrapped provider and caches the result.
The model id is folded in so results from different models never collide.

The idempotency key scopes the cache to one call of one remediation.
The model handle the runner gives a prompt step (`service/runner/model.go`) sets it to `remediation:<id>:try:<n>:cluster:<k>:round:<r>` and threads it to the decorator through the request `context` (`llmcache.ContextWithIdempotencyKey`), so the `LLMProvider` port signature is unchanged.
Keying by request content alone would let two genuinely distinct tries — which can build a byte-identical prompt — collide, replaying an earlier (possibly failed) result and burning the tries budget without re-consulting the model.
With these keys only a rerun of the same step reuses the completion; a new try or round always gets a fresh call.
If no idempotency key is present on the context, the decorator cannot tell a rerun from a new call and bypasses the cache (calls the provider directly).

The cache is strictly best-effort and can never break the happy path: a `Get` error is treated as a miss and a `Put` error is swallowed — both are logged, neither is surfaced.
Only the wrapped provider's own error propagates.
The store is the `LLMResponseCache` port (`service/ports`), implemented by a Redis adapter (`adapters/redis`) over the component's existing Redis client.
It stores only the small `ProposeResult` as JSON (never the prompt) under a per-entry TTL (`LLM_CACHE_TTL`, default 1h) and never scans keys.
The shared Redis runs `noeviction` — it co-hosts the event streams and the OIDC sessions, which must not be evicted — so the TTL is the cache's only memory bound and is kept short deliberately: the key is scoped to one call of one remediation, so only the rerun of a step after a lost commit (seconds to minutes) needs to hit within it.
A non-positive `LLM_CACHE_TTL` is clamped back to the default at load, so a misconfiguration can never disable expiry.
A pathologically delayed rerun past the TTL misses and re-calls, which is acceptable.

### Prompt logging

The concrete `LLMProvider` is also wrapped by a logging decorator (`service/promptlog.LoggingLLMProvider`), and the boot order is `cache(log(provider))` — the log decorator wraps the raw provider, the cache wraps the log decorator.
So a prompt is logged exactly when the model is actually called: a cache hit returns before reaching the log decorator and records nothing, because nothing is fed to the model.
Each real call logs one `llm prompt` record at INFO carrying the tool name, the system-prompt and user-content byte sizes, and the full `System` and `User` text — the complete prompt sent to the model.
The model handle stamps the failure identity (`source`, `release_id`, `node_id`, `try`) onto the request `context` (`promptlog.ContextWithFailure`) alongside the cache idempotency key, so each logged prompt is correlated to the failure it addresses without changing the `LLMProvider` port signature.
The logged content is exactly what leaves the process for the external model: every string in the prompt has already been cleaned by the runner (see "What reaches the model"), so the logged prompt holds placeholders and never the values, and logging exposes nothing the request does not already send.
Unlike the response cache — which stores only the small `ProposeResult`, never the prompt — this decorator is the one place the assembled prompt itself is captured.

## Payload Shape (`fix.proposed:v1`)

One event per verified try — never per node.
It is pointer-only: it carries no SQL/CSV text, no log content, and no warehouse data.
Consumers fetch the artifacts from S3 using the supplied URIs.
It is emitted only by the `pull_request` output, in the same transaction as the `verifying → proposed` transition.

| Field | Description |
|---|---|
| `event_id` | Deterministic SHA1 UUID keyed on `release_id\|round\|try` — the try's own identity, since one try covers a whole failing set. Stable on redelivery. |
| `source` | The release check leg that failed: `parse`, `validation`, `compile`, `seed_build`, or `duplicate_table`. |
| `release_id` | The release identifier from the inbound trigger. |
| `round` | The release's round this try belongs to; `1` for the rejection itself, incremented by each human "try again". |
| `node_id` | The representative failing node — the first of `resolved_node_ids`. Kept so a single-node consumer reads the same shape it always did. |
| `resolved_node_ids` | Every failing node this try addresses, sorted. A node an edit *targets* but that never failed — the changed ancestor of a shared-upstream fix — is **not** here; it appears only as an edit's `target_node_id`. |
| `error_signature` | Release-stable normalized dedup key from the classifier (SHA-256 hex), the representative node's. |
| `proposed_sql_uri` | S3 URI of the best available proposed fix content — the first edit's content artifact. For parse, compile, seed_build, duplicate_table, and the upstream types, the source artifact (`round-<r>/try-<t>.source.sql`, containing the corrected file's content whether it is SQL, YAML, or CSV). For a python contract fix, `round-<r>/try-<t>/edit-0.content`. |
| `diff_uri` | S3 URI of the unified diff corresponding to `proposed_sql_uri`. |
| `edits` | The full multi-file description of the change: one `{path, content_uri, diff_uri, target_node_id}` per changed file. `target_node_id` is what says which failure each file repairs, and for a shared-upstream fix it names an ancestor absent from `resolved_node_ids`. A batched try is only readable through this list — no single node stands for the cause of all of them. |
| `source_resolved` | `true` when the URIs above point at real version-controlled source. Every draft with an edit reports it, and a draft with no edit never reaches a release check, so in practice every emitted event carries `true`. |
| `rationale` | Composed from facts, not the model's text alone (no warehouse data), one block per proposed cluster separated by a blank line: `Failed:` one line per failing node, its error line passed through `fix.RedactDataValues` first — every single-quoted span and the content of every parenthetical group (covering both the `Key (col)=(value)` unique/FK-violation shape and Postgres's constraint-DETAIL `Failing row contains (v1, v2, ...)` shape) is replaced with `?`, and a double-quoted span is replaced with `"?"` unless its content is a plausible schema identifier (`amount`, `public.wrong_name`), so a warehouse data value embedded in the error (an email, a literal, a timestamp) is redacted (best-effort) before it reaches the persisted or published rationale — `This release changed upstream:` lines (nearest first, up to three) or `No upstream of <node> changed in this release.` — the whole section appears only for a validation-rejection try, since the changed-ancestor analysis is supplied only by release-controller's validation-result path (compile, seed_build, and duplicate_table carry no changed-ancestor facts, so the section is omitted for them even when a node carries a changed ancestor) — `Edited:` one line per changed path naming the node it repairs, one line for each cross-project-cluster member whose project differs from the cluster target's project (a member sharing the target's project is silent, since it can change in this release) naming it unable to change in this release with the follow-up of adopting the new shape left to its own project, and last the model's own one-sentence note (describing its edit, not a cause) under a "Model's note:" label. |
| `confidence` | `low`, `medium`, or `high` — the **weakest** cluster's, since a reviewer judges the whole change at once. |
| `model` | The LLM model identifier used for this fix. |
| `try` | The try's number in its round, from 1; it restarts at 1 in each round, so `round` and `try` together name the try ("round 2, try 1"). |
| `proposed_at` | RFC 3339 timestamp of the fix. |

There is no `suspected_root_cause_node`.
The model's guess at a root cause is neither persisted nor emitted; a shared cause is identified from the release's own changed-ancestor topology, targeted by an edit, and proved by a fix's release check.

## Tries Cap and Hand-over

The budget is the flow's `tries` (3 in `rejected-release`), counted from the release's terminal `fix` rows of the trigger's round, the round's hand-over row left out, and checked each time a try opens.
When they reach `tries`, the runner records the round's hand-over row, `fix(status=handed_over, try=0)`, over the **whole failing set** — every node's `node_outcomes` entry is `handed_over` unless it keeps a code — in the transaction that ends the remediation, and no model call is made.
The hand-over is auditable in the `fix` table.

The budget is per release and per round, not per node and not per failure across releases.
This is a direct consequence of batching: one try fixes everything that failed, so three tries is three whole-release tries, not three tries per broken node.
Within one release the count grows through the gate, where a rejected try is retried over **the same whole failing set**, with the runs' errors as new evidence.
A later release that fails the same nodes is new code and gets its own budget — a rejected fix for an earlier release is precedent for it (via the case base), not a spent try.
`round` is decoded from the inbound trigger (missing or `0` normalizes to `1`) and is what release-controller bumps when a human asks a rejected release to "try again", giving the release a fresh budget.

The try number is round-scoped like the budget: the `fix` table is unique on `(release_id, round, try)`, so the runner numbers each try after the round's own terminal tries, and a round's first try is try 1 even when an earlier round of the release wrote tries of its own.
A round's hand-over row is try 0 and sorts after every try of its round.

## Maintenance Mode

`MAINTENANCE_ENABLED` is read once at startup from the shared ConfigMap; the component refuses to start unless the value is exactly `true` or `false` (see `docs/arch/04-component-ownership.md`, "Maintenance Mode Convention").
While it is `true`, a try that comes due is not worked.
The check runs each time a try opens, so it covers the first try of a round and the follow-up tries after a rejected fix: the runner records a skipped try, `skipped` for every node, with the reason `continuo was in maintenance mode.` and no code, makes no model call, submits no release check, and ends the remediation.
A node the trigger marks unfixable keeps its classifier outcome and is handed over (see "Hand-over").

The skipped try closes the round.
An operator retries the release (`POST /releases/{id}/retry-remediation` through `ui`) once maintenance is off, which starts a new round.
The tries budget still applies: when the round is already at its budget, the round's hand-over row is recorded `handed_over` (see "Tries Cap and Hand-over") rather than a skipped try.

## Consumer Reliability

- **Inbound idempotency**: `Accept` claims the inbound message in `message_processing`, keyed on both the Redis message id and the upstream `outbox_entry_id`, in the transaction that records the remediation.
  The first key catches a Redis replay (a message redelivered after the work committed but before the ACK); the second catches an outbox republish (the classifier re-emitting the same row with a fresh Redis message id).
  On either conflict the transaction commits nothing and the message is ACKed, so a redelivered trigger records no second remediation.
  A transient error before commit rolls the claim back with the rest of the work, so the message stays in the PEL for a clean retry.
  A message with no payload, or one whose payload does not decode, is a permanent failure: the handler returns an `ErrPermanent`-wrapped error and the consumer writes it to `consumer.dead_letter:v1` (producer `agent-remediation`, `failure_kind=permanent`) before acknowledging it (not retried, not lost).
- **Deadline, outages and redelivery**: the consumer runs `Accept` under a 5-minute handler deadline, which only bounds recording the trigger, and its reclaim idle gate is 6 minutes, which `pkg/redis` derives as the deadline plus one minute.
  A trigger the consumer has in hand never reaches it, because the consumer re-claims those every 5 s, so a peer replica's sweep does not take it; another replica takes over a trigger left pending by a crashed, stopped or stuck consumer only once it has been idle that long.
  The liveness heartbeat budget is the deadline plus 2 minutes.
  An unreachable dependency (a refused Postgres connection) pauses the consumer, which re-runs the same trigger with a 1 s doubling to 60 s backoff without counting a delivery.
  Any other non-permanent error leaves the trigger pending; a handler that runs out its deadline counts as a failed delivery, and the fifth failed delivery dead-letters the trigger (`failure_kind=transient_exhausted`).
  See `docs/arch/05-error-classification.md`.
- **Transactional consistency**: the `message_processing` claim and the `remediation` row are written in one transaction.
  Each step of the remediation then commits its journal row with what the step changes in one transaction that first holds the remediation's lease, and no transaction is held across an external call: the model calls, the S3 writes and the release check submissions all happen outside it.
  The `agent_remediation_outbox` enqueue that announces the fix happens in the gate poller's `pull_request` output, in the same transaction as the `verifying → proposed` CAS, so the row and the announcement commit together.
- **Idempotent release checks**: both the artifact writes and the release check submissions are pure functions of the try's identity: the check id is `(release, project, round, try)` and the overlay's bytes are determined by its files — so a rerun of the gate repeats them harmlessly, overwriting the same objects and hitting release-controller's idempotent-duplicate path.
- **Effectively-once LLM calls**: a crash re-runs at most the step that was open, and a model call carries an idempotency key built from the remediation, try, cluster and round, so the re-run is answered from the best-effort idempotency-keyed response cache described under LLM Integration.
  A new try or round uses a different key and always calls the model afresh.
- **Remediation steps**: each step commits on its own after the worker holds the remediation's lease, and a consumer-side deadline does not bound the work, because the consumer only records the trigger; the per-step deadline, the lease, the park and the stuck rules do (see "Remediations of committed steps").
- **Outbox dedup**: the `fix.proposed:v1` entry carries a deterministic `event_id` (SHA1 UUID on `release_id|round|try`) so a redelivered downstream consumer can detect and suppress duplicates.

## Non-Responsibilities

`agent-remediation` generates fixes and exposes their lifecycle over gRPC.
It does not:

- Create GitHub pull requests or open code review branches.
  PR creation is performed by ui, which holds the GitHub App credential.
- Write to, commit to, or push any git repository.
  GitHub access is read-only.
- Auto-apply or merge any proposed SQL change.
- Merge, close, or comment on any pull request; the PR-outcome reconciler only reads PR status via GitHub's Pulls API.
  It observes GitHub's own merge/close decision, made by human reviewers, and mirrors it onto `pr_state`.
- Promote anything to production.
  The one write it issues to another component is `POST /release-checks` (carrying, for a dbt project, a `source_overlay_uri`), and release-controller takes such a release check through to a terminal `passed`/`failed` verdict without ever promoting: it never touches the live release, the production pointers, the Neo4j topology, or the promoted code-version history.
  Verifying a fix and shipping it stay separate acts, the second still requiring a human-approved pull request.
- Open a pull request via the opening sweep.
  The sweep only looks an already-created PR up by branch to recover its URL onto a stranded fix row; the PR itself was created by ui through the GitHub App, exactly as in the normal flow.
- Track whether a fix was accepted or resulted in a passing release.

All code-change decisions — review, approval, and PR creation — are human actions.

## Background Loops

| Loop | Description |
|---|---|
| `heal.triggered:v1` consumer | Hands each inbound message — one rejected release's failing set — to `Runner.Accept`, which records one remediation or resumes the `system_failure` one a redrive answers. |
| Remediation worker | Claims the oldest running remediation by lease (a verifying try excepted), renewing the lease every third of five minutes, and drives it one committed step at a time until it ends, waits on the gate or loses its lease; before every step the stuck rules are applied, and a stuck remediation ends at once. A drive that errs ends the remediation when it is stuck and otherwise parks it for two minutes. Woken by each accepted trigger and each gate poll; otherwise it looks every 2 seconds. |
| Gate poller | Ticks every `RELEASE_CHECK_POLL_INTERVAL`, lists the 20 oldest verifying remediations, claims each one's lease and polls its gate once, renewing the lease every third of five minutes while the poll runs, and acts on a passed or failed verdict. |
| Remediation sweeper | Every minute, ends the remediations nobody drives that have a step failed five times in a row, have failed five times in a row themselves before a step could run, or have a drafting or checking try past its deadline (a verifying try is left to the gate's timeouts), each as a system failure that dead-letters its trigger. |
| Outbox publisher | Drains `agent_remediation_outbox` on each commit notification and every 5 seconds, and XADDs each due row to `fix.proposed:v1`, `remediation.handed_over:v1`, `fix.pr_opened:v1`, `fix.pr_closed:v1`, or `consumer.dead_letter:v1` depending on the row's stream field. `Render` unwraps the tenant of a `fix.proposed:v1` row (rendered as `payload` and `tenant_id`), a `remediation.handed_over:v1` row (rendered as the event's envelope) and a `consumer.dead_letter:v1` row (rendered as the dead letter's fields), each permanent when it is not stored under a tenant or does not decode; the pull-request rows carry the default tenant. |
| PR-outcome reconciler | Ticks every `REMEDIATION_PR_POLL_INTERVAL` (default 60s). Each pass lists up to 50 fixes with `pr_state='open'`, oldest-opened first; for each it calls `GET /repos/{repo}/pulls/{number}` (GitHub Pulls API) and maps a merged PR to `merged` and a closed-unmerged PR to `rejected`. For a closed PR it loads the fix `View` (the `Getter` port, the repository's `Get`), narrows its `Edits` to this PR's owning project (`fix.GroupEditsByProject`; the unsplit `""` PR carries the whole fix's), and derives the same per-project resolved node subset `pr_opened` named. For a **merged** PR it then runs the amend compare (`resolveClosedEdits`, `service/fixes/amend.go`): for each of the project's edits it reads the merged file at the PR's `merge_commit_sha` (GitHub Contents API, `SourceReader`) and the fix's proposed content from S3 (`EvidenceReader`), and stamps `amended` when the two differ under `normalizeContent` (CRLF→LF, trailing newlines stripped) — a file **gone** at the merge commit (`ErrSourceNotFound`) counts as amended, while any other fetch error (a non-404 GitHub read, or an S3 read of the proposed content or the diff) aborts the compare and leaves the row `'open'` for the next pass rather than recording a verdict from partial reads. Each edit also carries its unified diff, read from S3 and truncated to 8 KiB (`diffByteCap`). A **rejected** PR skips the compare entirely — its edits never merged, so there is nothing to compare — and carries no per-file detail, only the resolved subset. The closed PR then calls `Service.RecordOutcome(edits, resolved)`, which performs the single-winner CAS `pr_state: open → merged|rejected` and enqueues the `fix.pr_closed:v1` outbox row (carrying the per-edit `amended` flags, diffs, and resolved subset) in one transaction; a CAS miss (the row already left `open`) is a no-op. Per-row errors (a failed GitHub read, a compare abort, a failed `View` load, or a failed `RecordOutcome`) are logged and skipped — one bad row never blocks the rest of the batch — and are retried on the next pass. A compare abort is a plain transient error: it never flips the degraded signal, which only a `PRStatus` permission error does. A `401`, or a `403` that is not rate limiting (no `Retry-After` header and `X-RateLimit-Remaining` != 0), signals the token lacks `Pull requests: Read` and is classified as a permission error that flips the reconciler to a degraded state; rate-limited `403`s and `429`s are treated as transient and simply retried. While degraded, an actionable ERROR log (`grant the GitHub token 'Pull requests: Read'`) fires only on the healthy→degraded transition — not every pass — and a subsequent clean read clears it (recovery logged once). This distinguishes a standing permission gap — which stalls the whole close-loop and never self-resolves — from transient errors or genuinely still-open PRs. |
| Opening sweep (same reconciler, same tick) | Recovers `pr_state='opening'` claims left stranded when ui's `RecordPullRequest` call fails after the PR was already created on GitHub (that step is explicitly best-effort; see `ui/src/server/routes/remediation.ts`), and releases genuinely abandoned claims for retry. Each pass reads one page of up to 50 fixes with `pr_state='opening'`, ordered `(created_at, id)` and resuming after the keyset cursor (`repository.OpeningCursor`) the previous pass returned — not always the same oldest 50 rows — each carrying its `pr_claimed_at`; for each row the sweep recomputes the deterministic branch name (`remediation/<release_id>/round<r>/try<t>`, `fixes.BuildBranch` — derived from the try's own identity, since one try fixes a whole failing set and no single node names it) and calls `GET /repos/{repo}/pulls?head=…` (GitHub Pulls API). A found PR — at any claim age — is recorded via `Service.Record` exactly as the client-side flow would have, closing the gap: a CAS guarded on `pr_state='opening'` (the same guard `RecordPullRequest`'s own call to `Service.Record` uses) transitions `opening → open` with `pr_url`/`pr_number` set and `pr_claimed_at` cleared to `NULL`, so the UI stops inviting a duplicate PR; if ui's own `RecordPullRequest` call for this exact claim reaches the row first, this call's CAS misses and is a no-op, never a second write or a second `pr_opened` event. When no PR is found, the sweep compares `now - pr_claimed_at` (wall-clock, via the reconciler's `Clock` port) directly against `REMEDIATION_PR_OPENING_GRACE_PERIOD`: a claim younger than the grace period is left untouched and retried next pass, while one older than it calls `Service.FailStuckClaim(id, observedClaimedAt)` — the repository's `FailStuckOpeningPR` compare-and-set, guarded on the exact `pr_claimed_at` this pass observed (`opening → failed`, `pr_claimed_at` cleared to `NULL` only on a CAS hit), which ui's claim guard (`pr_state IN ('', 'failed')`) accepts as retryable once it fires. The CAS is what keeps a second reconciler instance (or an operator's retry) from clobbering a claim released and re-claimed since this pass listed it: a miss (row already left `'opening'`, or re-claimed with a different `pr_claimed_at`) is logged and left alone, never treated as an error. `pr_claimed_at` is stamped by `BeginPullRequest` from the component's own clock — or, for a claim taken by a binary that does not set the column itself, by the `fix_stamp_pr_claimed_at` trigger (see the `fix` table above) — and cleared on every exit from `'opening'` (`RecordPullRequest`, `FailPullRequest`, `FailStuckOpeningPR`), so a fix re-claimed after a prior failure (`opening → failed → opening`) always ages from its own, second claim. A row with `pr_claimed_at IS NULL` is left untouched rather than failed, since an unmeasurable claim can never safely be judged stale; a warn log fires on every pass such a row is seen. Age is read from a stored timestamp, so a claim taken moments before a pass runs is never raced: its age is always far short of the grace period regardless of poll interval. A per-row GitHub error leaves the row untouched — an inconclusive read is not a confirmed miss — and does not block the rest of the batch; the one exception is a repo that is not owner/name (`ports.ErrInvalidRepo` from `FindByBranch`), which no retry can ever resolve: that claim is failed on the spot through the same `FailStuckClaim` compare-and-set, whatever its age, with one warn line naming the fix and project; because the pass has already advanced its cursor past this page before handling any row in it, an error or a left-alone row here never re-anchors the following pass at the same prefix. When a page comes back short of the 50-row limit, the reconciler wraps its cursor back to the start, so a full rotation through every stuck `'opening'` row repeats indefinitely and a handful of persistently unresolvable rows (a standing GitHub error, for instance) can never keep the rows behind them out of every pass. A permission error (401, or a non-rate-limited 403) from the branch lookup feeds the same degraded signal as the outcome loop's `PRStatus` reads (see `updateHealth` below): either loop hitting a permission error marks the reconciler degraded, and a clean read from either loop clears it. |
| Retention sweeper (`pkg/retention.Sweeper`) | Every `RETENTION_SWEEP_INTERVAL_MINUTES` (default 60), using DB-clock cutoffs: deletes processed `agent_remediation_outbox` rows older than `RETENTION_DAYS` (default 7) and `message_processing` claims, whatever their state, older than the longer of `RETENTION_DAYS` and the 30-day replay horizon, skipping a claim an outbox row still references, and `done` or `system_failure` remediations last updated more than the longer of `RETENTION_DAYS` and the same horizon ago (their tries, clusters and steps go with them); each delete is a bounded `LIMIT` loop. |

The retention sweeper runs through `ApplicationLifecycle.Go`.
The signal-driven shutdown calls `Shutdown(cancel, 5*time.Second)` to cancel and drain that worker before the deferred Postgres close.

## Configuration Reference

| Env var | Required | Default | Description |
|---|---|---|---|
| `RETENTION_DAYS` | no | `7` | Days a processed outbox row is kept; dedup claims are kept at least 30 days |
| `RETENTION_SWEEP_INTERVAL_MINUTES` | no | `60` | Minutes between retention sweeps |
| `LOG_LEVEL` | no | `info` | `debug`, `info`, `warn`/`warning` or `error`, any case; any other value fails startup |
| `AGENT_REMEDIATION_APPROVE_BEFORE_CHECK` | no | off | Check approval: `true` makes a try whose drafts passed every check wait for a person's Run the check or Reject on the release page before its release check runs (see "Check approval"). Unset, empty or `false` is off; any other value stops start-up naming the key. Published on the shared ConfigMap from the chart's `agentRemediation.approveBeforeCheck` (default `false`). |
| `MAINTENANCE_ENABLED` | yes | — | `true` or `false`, nothing else; the component refuses to start on any other value, an unset one included. While `true`, a try that comes due is recorded as a skipped try (see "Maintenance Mode"). Published on the shared ConfigMap from the chart's `maintenance.enabled` (default `false`). |
| `POSTGRES_HOST` | yes | — | Postgres host |
| `POSTGRES_USER` | yes | — | Postgres login (`continuo_agent_remediation` in the shipped manifests) |
| `POSTGRES_PASSWORD` | yes | — | Postgres password |
| `POSTGRES_DB` | no | `continuo_agent_remediation` | Database name |
| `POSTGRES_PORT` | no | `5432` | Postgres port; the component refuses to start on a value that is not a port number from 1 to 65535 |
| `DB_SSLMODE` | no | `disable` | Postgres SSL mode |
| `DB_MAX_OPEN_CONNS` | no | `10` | Maximum open Postgres connections in the pool; the component refuses to start on a value that is not a whole number of at least 1 |
| `DB_MAX_IDLE_CONNS` | no | `5` | Maximum idle Postgres connections; may not exceed the open limit |
| `REDIS_HOST`, `REDIS_PORT` | yes | — | Redis address (via `pkg/config.LoadRedis`) |
| `REDIS_USERNAME` | no | `""` | Redis login (`continuo_agent_remediation` in the shipped manifests in `perComponent` mode); empty signs in as the default user |
| `REDIS_PASSWORD` | yes | — | Redis password; process refuses to start if missing |
| `REDIS_ACL_MODE` | no | `shared` | `perComponent` makes the component refuse to start unless its login is fenced to its own keys (see `docs/arch/04-component-ownership.md`, "Credential Convention"); any other value fails the start. The chart publishes it on the shared ConfigMap from `credentials.redis.mode` |
| `LLM_PROVIDER` | yes | — | `anthropic`, `openai`, or `openai-compatible` |
| `LLM_MODEL` | yes | — | Model identifier (e.g. `claude-haiku-5-5`) |
| `LLM_API_KEY` | no | `""` | API key for `anthropic`/`openai` providers |
| `LLM_BASE_URL` | optional; required for `openai-compatible` | `""` | Server root the provider's requests go to (no `user:password@`, `?query`, `#fragment` or trailing `/v1`); empty means the provider's public address |
| `LLM_CACHE_TTL` | no | `1h` | Per-entry TTL for cached LLM propose results (Go duration). Only needs to cover the rerun of a step after a lost commit; kept short to bound memory on the shared `noeviction` Redis. A non-positive value is clamped to the `1h` default; a value that is not a Go duration at all fails start-up naming the key. |
| `GITHUB_TOKEN` | no | `""` | Read-only fine-grained PAT with `Contents: Read` and `Pull requests: Read` on the dbt repo. In Helm, sourced from `global.github.token` in the chart-managed secret `continuo-app-credentials`. When empty, requests to the Contents API are sent unauthenticated (subject to GitHub's lower unauthenticated rate limit) rather than failing outright. |
| `PROJECT_REPO_MAP_PATH` | no | `""` | Path to `project_repos.yaml`, which maps each project name (dbt or python) under its top-level key `projects:` to its project root within that project's own repository — production is a data mesh of one repository per team; the single shared checkout this map implies is the dev/e2e convenience, not the deployed shape. In Helm, set to `/etc/continuo/project_repos.yaml` and backed by the `continuo-app-project-repos` ConfigMap (built from the `projectRepos` values alone: the chart ships no project of its own, so an empty `projectRepos` renders `projects: {}`). The file is read once at startup; the pod template carries a `checksum/project-repos` annotation, the sha256 of that rendered ConfigMap, so a `helm upgrade` that changes the map rolls the pod. A volume naming an operator-owned ConfigMap carries no such digest, and an edit to it takes effect after `kubectl rollout restart deployment/agent-remediation`. In docker-compose (dev/e2e), bind-mounted from `tests/e2e/config/project_repos.yaml`, which maps the demo projects and the suite's fixture projects. Empty (or a project name absent from the map) means the `failing_node_source` step declines compile, parse, seed and duplicate-table clusters (their source read always goes through this mapping). For validation the `code_bundle_source` step declines the cluster even when the code bundle successfully supplied the source — the mapping is needed to record the file's repository path on the fix, not only to read it — and it additionally removes validation's GitHub repo-read fallback for the (rarer) case where the code bundle permanently misses the node. |
| `GITHUB_BASE_URL` | no | `https://api.github.com` | GitHub REST API root; override for e2e stub (`stub-github`) |
| `CONTINUO_CATALOG_ADDR` | no | `catalog:50052` | catalog gRPC endpoint (`GraphClient`'s `GetNodeLocation`/`GetUpstreamChanges`/`GetNodeVersions`/`GetPrecedents` calls) |
| `AGENT_REMEDIATION_HTTP_PORT` | no | `8092` | `/healthz` port |
| `AGENT_REMEDIATION_GRPC_PORT` | no | `50054` | `RemediationFixes` gRPC server port |
| `AGENT_REMEDIATION_FILES_DIR` | no | `/etc/continuo-remediation-files` | The folder of the install's own flow, type and fixture files, which load over the built-in ones (see "Install files"). An empty value reads as the default folder, and a folder that does not exist means no install files; a path that is not a directory, a folder whose entries cannot be listed and a file the load or the startup check refuses stop startup. The chart mounts the ConfigMap `<fullname>-agent-remediation-files` there, read-only, from `agentRemediation.files` (default `{}`), and publishes the variable on agent-remediation's `components` entry; docker-compose sets it and mounts `tests/e2e/config/remediation-files` at the same path. |
| `REMEDIATION_PR_POLL_INTERVAL` | no | `60s` | Interval between PR-outcome reconciler passes (Go duration). A non-positive value falls back to the default; a value that is not a Go duration at all fails start-up naming the key. |
| `REMEDIATION_PR_OPENING_GRACE_PERIOD` | no | `10m` | How long, measured as wall-clock time against the fix's stored `pr_claimed_at`, the opening sweep waits before releasing a `pr_state='opening'` claim with no matching GitHub PR back to `'failed'`. A non-positive value falls back to the default; a value that is not a Go duration at all fails start-up naming the key. |
| `WAREHOUSE_ENGINE` | no | `postgres` | The warehouse engine this install runs, published to every component on the shared ConfigMap from the chart's `validation.engine`. It resolves, through `pkg/warehouse.Dialect`, to the sqlglot dialect the packaging CLI renders a corrected contract's declared reads under, the one topology-controller's own engine→dialect map names (`pkg/warehouse`'s `TestTopologyControllerMapsEveryEngineToItsDialect` reads that map), so a release that component accepts is never packaged here under a dialect it never validated against. An engine with no dialect mapping fails startup rather than packaging under another engine's rules. |
| `RELEASE_CONTROLLER_URL` | no | `http://release-controller:8088` | release-controller's HTTP root, used to submit the release checks of fixes and poll their status. |
| `RELEASE_CHECK_TIMEOUT` | no | `20m` | How long a fix awaits the verdict of its release check, its wait for a machine left out, before the gate ends the try as failed (Go duration). `JOB_MACHINE_TIMEOUT_SECONDS` comes on top, 80 minutes in all with the defaults. Measured from when that release check left the release queue and started running, so a backlog of other runs never spends it; when no status can be read at all, measured from when the try's fix row was recorded instead. A non-positive value falls back to the default; a value that is not a Go duration at all fails start-up naming the key. |
| `JOB_MACHINE_TIMEOUT_SECONDS` | no | `3600` | The install's machine timeout, how long a Job may wait for a machine (whole seconds from 60 to 86400, on the shared ConfigMap from the chart's `execution.machineTimeoutMinutes`; docker-compose sets 60, as for `execution-controller`). A fix's release check may take this much longer than `RELEASE_CHECK_TIMEOUT`, so the gate does not give up a check while its Job may still get a machine; a check more than one of whose Jobs waits long can still time out. Any other value fails start-up naming the key. |
| `OBJECT_ENCRYPTION_KEY` | yes | — | The install key every tenant's sealed files are keyed from, a credential (or `OBJECT_ENCRYPTION_KEY_FILE`): the standard base64 of 32 bytes, from the chart's Secret `<release>-object-encryption` or `objectEncryption.existingSecret`. Without it, or with any other value, the component refuses to start, naming the variable and never its value. |
| `RELEASE_CHECK_POLL_INTERVAL` | no | `15s` | Interval between gate poller passes (Go duration). A non-positive value falls back to the default, so a misconfiguration can never produce a hot loop; a value that is not a Go duration at all fails start-up naming the key. |

## Key Code Paths

| Concern | Path |
|---|---|
| Fix entity + unified diff | `agent-remediation/domain/fix/fix.go` |
| Prompt assembly (validation candidate + real-source, parse, compile, seed, duplicate table) | `agent-remediation/domain/prompt/prompt.go` (`Assemble`, `AssembleSourceFix`, `AssembleParseFix`, `AssembleCompileFix`, `AssembleSeedFix`), and the duplicate-table rename in `agent-remediation/domain/prompt/model_rename.go` (`AssembleModelRename`) |
| Prompt assembly (shared-upstream and cross-project upstream fix) | `agent-remediation/domain/prompt/upstream.go` (`AssembleUpstreamFix`) |
| Prompt assembly (python-csv contract fix) | `agent-remediation/domain/prompt/csv.go` (`AssembleCsvContractFix`) |
| Prompt assembly (python contract fix and python parse fix — one request shape, one `propose_python_fix` tool) | `agent-remediation/domain/prompt/python.go` (`AssemblePythonContractFix`, `AssemblePythonParseFix`) |
| Revision request (`Revise`) and the earlier-tries section (`WithPreviousTries`, `TruncateDiff`), shared by every runner prompt step | `agent-remediation/domain/prompt/revise.go`, `agent-remediation/domain/prompt/previous_tries.go` |
| Event payloads + deterministic IDs | `agent-remediation/domain/event/` (proposed, pr_opened, pr_closed, the event types of the hand-over and dead-letter rows) |
| `heal.triggered:v1` binding (decode, the runner's `Accepted`) | `agent-remediation/adapters/redis/heal_triggered_binding.go` |
| Mapping of `events.HealTriggered` to the domain trigger, unfixable nodes included | `agent-remediation/serialization/heal_triggered.go` |
| Runner: hand-over (`giveUp`, `handedOverOutcomes`, `handOver`, `settledNodes`), the stuck rules and the dead letter (`stuck.go`), the redrive's resume (`resume.go`) | `agent-remediation/service/runner/try.go`, `agent-remediation/service/runner/stuck.go`, `agent-remediation/service/runner/resume.go` |
| `hand_over` output (`remediation.handed_over:v1`) | `agent-remediation/service/steps/outputs/hand_over.go` |
| Failing-set grouping — `Group`, the `Strategy` strategy seam, `CrossProjectCause` (changed ancestor in another project), and `SharedUpstreamCause` (same signature + shared changed ancestor) | `agent-remediation/domain/cluster/` |
| Deterministic source-overlay tarball builder | `agent-remediation/service/overlay/overlay.go` |
| Contract-yaml search across a repository checkout, and the node-declaration read (identity fields + declared read names) a proposed edit is checked against (`ContractLocator` + `ContractInspector`) | `agent-remediation/adapters/repofs/contract_locator.go` |
| PR lifecycle application service (claim/record/fail/fail-stuck-claim/record-outcome + outbox) | `agent-remediation/service/fixes/service.go` |
| PR-outcome reconciler loop, incl. permission-gap degraded signal and the opening sweep (recover-or-fail stuck `pr_state='opening'` claims, CAS-guarded fail, cursor-paginated rotation) | `agent-remediation/service/fixes/reconciler.go` |
| Deterministic branch-name builder (`BuildBranch`), shared by `Service.Begin` and the opening sweep so they never drift apart | `agent-remediation/service/fixes/service.go` |
| Port interfaces, incl. `PullRequestBranchFinder` (by-branch PR lookup for the opening sweep) | `agent-remediation/service/ports/` |
| Postgres UoW + fix repo (incl. CAS for BeginPR, RecordPR, RecordPROutcome, and FailStuckOpeningPR; open-PR listing; keyset-paginated stuck-opening listing) | `agent-remediation/adapters/postgres/` |
| S3 evidence reader (`evidence_reader.go`, over `objectstore.Reader`) and artifact writer (`artifact_writer.go`, over `objectstore.Writer`) | `agent-remediation/adapters/s3/` |
| S3 code-bundle candidate-source reader (`NodeSource` for the validation, upstream and contract steps, `NodeOwners` for the `node_owner` approver; decodes via `pkg/codebundle`, over `objectstore.Reader`) | `agent-remediation/adapters/s3/candidate_source_reader.go` |
| Graph read ports (`NodeLocator`, `UpstreamChangeReader`, `VersionReader`, `PrecedentReader`) | `agent-remediation/service/ports/graph_reader.go` |
| Candidate-source port | `agent-remediation/service/ports/candidate_source_reader.go` |
| gRPC graph client (`GetNodeLocation`/`GetUpstreamChanges`/`GetNodeVersions`/`GetPrecedents` over `catalog.v1.CatalogQuery`) | `agent-remediation/adapters/grpc/graph_client.go` |
| gRPC `RemediationFixes` server | `agent-remediation/adapters/grpc/fixes_server.go` |
| GitHub read-only source reader (file read + directory list) | `agent-remediation/adapters/github/source_reader.go` |
| GitHub read-only repository archive (tarball fetch + hardened extraction) | `agent-remediation/adapters/github/repo_archive.go` |
| Contract packaging adapter (`continuo-runtime pack` subprocess) | `agent-remediation/adapters/packaging/cli_packager.go` |
| ODCS contract locator and inspector | `agent-remediation/adapters/repofs/contract_locator.go` |
| Image-packages source (the release's contract bundle, or the project's `odcs-bundle.json` for a release that has none) | `agent-remediation/adapters/s3/image_packages_source.go` |
| `current_contract` and `image_packages` context steps | `agent-remediation/service/steps/contract/current_contract.go`, `agent-remediation/service/steps/contract/image_packages.go` |
| release-controller HTTP gateway (release check submit, status poll, image-tag read) | `agent-remediation/adapters/releasehttp/gateway.go` |
| GitHub read-only PR status reader (Pulls API: by-number status for the outcome reconciler, by-branch lookup for the opening sweep) | `agent-remediation/adapters/github/pr_status.go` |
| Project→repo map config loader | `agent-remediation/config/config.go` (reads `PROJECT_REPO_MAP_PATH`, parses `project_repos.yaml`) |
| Project→repo map file (docker-compose dev + e2e) | `tests/e2e/config/project_repos.yaml` (bind-mounted at `/etc/continuo/project_repos.yaml`) |
| Project→repo map file (Helm chart) | `projectRepos` values alone, `projects: {}` when empty (rendered into `continuo-app-project-repos` ConfigMap, mounted at `/etc/continuo`; digest in the pod template's `checksum/project-repos`) |
| Anthropic LLM adapter | `agent-remediation/adapters/llm/anthropic.go` |
| OpenAI-compatible LLM adapter | `agent-remediation/adapters/llm/openai.go` |
| Best-effort LLM response caching decorator | `agent-remediation/service/llmcache/caching_provider.go` |
| Redis LLM response cache adapter | `agent-remediation/adapters/redis/llm_response_cache.go` |
| Redis consumer + outbox publisher | `agent-remediation/adapters/redis/` |
| Runner state types (remediation, try, cluster, step statuses and their moves; trigger, evidence, draft, finding, check result) | `agent-remediation/domain/remediation/` |
| Flow and type definitions, and the type-selection rule (`Match.Selects`, `Set.TypeFor`) | `agent-remediation/domain/flow/` |
| Repository port of the runner's tables (`RemediationRepository`: `Get` for a snapshot read, `Load` for a read in a unit of work after `Hold`, leases, `ErrLeaseLost`) | `agent-remediation/domain/repository/remediation_repository.go` |
| Runner — accept, drive, try opening, cluster steps, pre-flight pass, gate submit and poll, journal | `agent-remediation/service/runner/` (`accept.go`, `runner.go`, `try.go`, `cluster.go`, `gate.go`, `journal.go`, `checked_clusters.go`) |
| Journal records, the per-key evidence codec and the input digests, with golden files of the stored JSON | `agent-remediation/serialization/journal.go`, `agent-remediation/serialization/testdata/journal/` |
| Journal wire values of a model call (a prompt row's last request and answer) and the reader of one try's journal into a `TryRecord` | `agent-remediation/serialization/model_call.go`, `agent-remediation/serialization/tries.go` |
| Earlier-try records (`TryRecord`, `TryRecords`) and the reader port of every try of a release (`TryLister`) | `agent-remediation/domain/remediation/tries.go`, `agent-remediation/domain/repository/remediation_repository.go` |
| Runner — worker, gate poller, sweeper and the stuck rules | `agent-remediation/service/runner/` (`worker.go`, `poller.go`, `sweeper.go`, `stuck.go`) |
| Step registry (the only non-test file that imports the step packages) and the startup check of the files against it | `agent-remediation/service/runner/registry.go`, `agent-remediation/service/runner/validate.go` |
| Data classes (`flow.DataClass`), the flow's `model_may_see` and `approver`, and the evidence key classes (`Registry.EvidenceClass`) | `agent-remediation/domain/flow/workflow.go`, `agent-remediation/service/runner/registry.go`, `agent-remediation/service/runner/validate.go` |
| Model-input cleaning and the draft's restore (`redactionFor`, `redaction.prompt`, `modelLogs`, `cleanEvidence`, `restoreDraft`, `markerFindings`), over the numbering `Redactor` and `Text` of `pkg/sanitize` | `agent-remediation/service/runner/clean.go`, `pkg/sanitize/` |
| The log the model may see (`remediation.ModelLog`, `ModelLogCap`) over the row-dump cut (`rowdump.Cut`) | `agent-remediation/domain/remediation/model_log.go`, `pkg/rowdump/` |
| Approvers (the `node_owner` step, the runner's `approversFor`, `fix.Approver`, `FixRepository.RecordApprovers`) | `agent-remediation/service/steps/approver/node_owner.go`, `agent-remediation/service/runner/approver.go`, `agent-remediation/domain/fix/approver.go` |
| Runner metrics (the `RemediationMetrics` port, its Prometheus adapter, the after-commit sample collector) | `agent-remediation/service/ports/remediation_metrics.go`, `agent-remediation/adapters/metrics/remediation_metrics.go`, `agent-remediation/service/runner/observe.go` |
| Gate: bucket edits by project, build the overlay or upload the contract, submit one release check per project and poll them; the check id with its candidate-schema length cap | `agent-remediation/service/steps/gate/release_check.go`, `agent-remediation/service/steps/gate/check_id.go`, `agent-remediation/service/steps/shared/edit_groups.go` |
| Step contract (`Kind`, `Meta`, the step interfaces, `Model`, `Scratch`) | `agent-remediation/service/runner/step/` |
| Revision helpers of a prompt step (`RevisionRequest`, `AnswerJSON`, `FindingLines`) and the earlier-tries section (`WithPreviousTries`) | `agent-remediation/service/runner/step/revision.go`, `agent-remediation/service/runner/step/answer.go`, `agent-remediation/service/runner/step/previous_tries.go` |
| `previous_tries` context step | `agent-remediation/service/steps/shared/previous_tries.go` |
| Checkout patcher port (`CheckoutPatcher`) and its local-disk implementation | `agent-remediation/service/ports/checkout_patcher.go`, `agent-remediation/adapters/repofs/checkout_patcher.go` |
| Steps, by group: shared checks and context, source-file steps, validation, contract (python and csv), upstream, cross-cluster checks, gate, outputs | `agent-remediation/service/steps/` (`shared`, `source`, `rename`, `validation`, `contract`, `upstream`, `cross`, `gate`, `outputs`) |
| A dbt project's model references in a checkout (the rename of a model) | port `agent-remediation/service/ports/model_references.go` (`ModelReferenceFinder`), adapter `agent-remediation/adapters/repofs/model_references.go`; the plan and its pure helpers in `agent-remediation/domain/remediation/rename.go` (`ModelRename`, `NextModelName`, `RefsModel`) |
| Built-in flow, type and fixture files (embedded) | `agent-remediation/files/` (`flows/`, `types/`, `fixtures/`) |
| YAML loader of the flow, type and fixture files | `agent-remediation/adapters/remediationfile/` (`loader.go`, `fixture.go`) |
| Install files over the built-ins: `LoadInstall` (the built-in flows and types with the install's over them, and a report whose `Notes` are the startup log lines for replacements and `based_on` mismatches, the refusal of an install flow or type file at the path of a built-in file whose flow or type stays loaded), `LoadInstallFixtures` (replacement by type, or by flow and scenario; the kept built-in fixtures and the install's apart), `CheckInstallPaths` (the path refusal across flows, types and fixtures, which `remediation-check` runs) | `agent-remediation/adapters/remediationfile/install.go` |
| Install folder (`installFiles`, `AGENT_REMEDIATION_FILES_DIR`), the startup load of both file sets (`loadRunnerFiles`) | `agent-remediation/main.go`, `agent-remediation/config/config.go` |
| The flow every heal trigger runs (`runner.TriggerFlow`) and the note on every other flow (`runner.FlowsNoTriggerRuns`) | `agent-remediation/service/runner/accept.go` |
| Install files (Helm chart) | `agentRemediation.files` values (`deploy/continuo/values.yaml`, `values.schema.json`), rendered into the `<fullname>-agent-remediation-files` ConfigMap (`deploy/continuo/templates/agent-remediation-files-configmap.yaml`, each file a JSON string), mounted read-only at `/etc/continuo-remediation-files` through the `remediation-files` volume of agent-remediation's `components` entry while that volume is mounted at `continuo.agentRemediation.filesDir`; digest in the pod template's `checksum/agent-remediation-files`; `continuo.agentRemediation.assertRemediationFiles` (`deploy/continuo/templates/_helpers.tpl`) fails the render on a file of a `kind` other than flow, type or fixture, of an unsupported `version` (`pkg/deploycheck` pins its kinds and versions to `remediationfile`'s and `flow.SupportedVersion`), with a top-level `kind` or `version` line written twice, with an empty document, or with a misplaced directive or end marker; `continuo.agentRemediation.assertFilesMount`, which `templates/deployment.yaml` calls for agent-remediation's `components` entry, fails the render while files are set and the entry would not mount the chart's ConfigMap of them through an empty `configMap.name`, with no `subPath`, at its `AGENT_REMEDIATION_FILES_DIR` (an operator's own list, or an older chart's list that `helm upgrade --reuse-values` keeps); `scripts/install-test/lint.sh` renders each refused shape and reads the default folder from `config.go`'s `defaultFilesDir` |
| Install files (docker-compose dev + e2e) | `tests/e2e/config/remediation-files` (bind-mounted at `/etc/continuo-remediation-files`, holding only a `.gitkeep`, which the loader skips) |
| Postgres implementation of the runner's repository | `agent-remediation/adapters/postgres/remediation_repository.go` |
| In-memory store with Postgres semantics, and the scripted world of fakes | `agent-remediation/adapters/memory/`, `agent-remediation/adapters/scripted/` |
| Conformance suite (type and flow scenarios) | `agent-remediation/service/conformance/` |
| `remediation-check files <dir>`, `steps` and help (shipped in the image) | `agent-remediation/cmd/remediation-check/main.go` |
| Runner wiring (`runnerCollaborators`, `startRunner`, the consumer `NewHealTriggeredConsumer`) and the startup step that fails fix rows with no remediation (`failLegacyInFlight`, calling `FixRepository.FailLegacyInFlight`, implemented in `adapters/postgres/fix_repository.go` and `adapters/memory/memory_fix.go`) | `agent-remediation/main.go`, `agent-remediation/adapters/redis/heal_triggered_binding.go`, `agent-remediation/adapters/postgres/fix_repository.go` |
| DB migrations | `db/migration/agent_remediation/V1__baseline.sql` builds the whole database: `fix` and `fix_pull_request`, the runner's `remediation`, `remediation_try`, `remediation_cluster` and `remediation_step`, `message_processing` and `agent_remediation_outbox` with its claim indexes and notify trigger |
