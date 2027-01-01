# Streams Contract
One sentence per line, so git merges edits to different sentences.

The Redis Stream names and consumer-group names used across continuo components,
and the closed value sets those components agree on, are declared in a single
YAML file: `pkg/streams/contract.yaml` — `streams:` for the transport names,
`vocabularies:` for the value sets.

A Go generator at `pkg/streams/cmd/gen-streams/` reads this file and produces
eleven files, split so that transport names and domain vocabulary land in
different packages:

- `pkg/streams/streams.gen.go` — Go constants for every stream and group.
- `pkg/streams/streams_test_access.gen.go` — Test-only accessor used by the
  contract integrity test.
- `pkg/domain/model/vocabulary.gen.go` — Go types for every vocabulary.
- `pkg/domain/model/vocabulary_test_access.gen.go` — Test-only accessor used by
  the vocabulary integrity test.
- `topology-controller/streams_contract.py` — Python constants for the
  topology-controller component (filtered to streams it produces or consumes).
- `topology-controller/domain/contract_vocabulary.py` — Python `StrEnum`s for
  every vocabulary.
- `ui/src/server/generated/vocabulary.gen.ts` — TypeScript vocabulary arrays
  and union types for the UI.
- `ui/src/server/generated/redis-keys.gen.ts` — the Redis key prefix, for the
  UI's session keys.
- `deploy/continuo/files/redis-acl-rules.json`, `deploy/redis-acl-rules.acl`
  and `compose/redis-users.acl` — the Redis rule of each component's login (see
  "Redis access rules").

`pkg/streams` and `streams_contract` hold transport names only, and no domain
package imports either: the AST guard `TestDomainPackagesDoNotImportStreams`
(`pkg/streams/domain_imports_test.go`) walks every module's `domain/` tree, and
`test_domain_imports_no_streams_contract.py` does the same under
`topology-controller/domain`.
Domain code that needs a contract value names it
from `pkg/domain/model` (Go) or `domain/contract_vocabulary` (Python) instead.

`make guards` runs `scripts/check-generated-streams.sh`, which copies the seven constant and vocabulary artifacts, regenerates them in the working tree, compares them with the snapshots, and restores the originals on exit.
It compares against the working tree rather than the index, so regenerated but unstaged files pass locally.
A generator failure, a missing artifact, or any content difference fails the guard, so checked-in bindings match `pkg/streams/contract.yaml` in CI.

## Naming policy

- **Stream name**: lowercase, dot-separated, ending with `:vN`.
  Example:
  `task.status.updated:v1`.
  The version is part of the identity; a v2 stream is a
  separate entry.
- **Consumer group name**: lowercase kebab-case, no underscores, in the form
  `<consuming component>-<purpose>`, so the group a stream shows in `XINFO GROUPS`
  names the component that reads through it.
  Example:
  `run-controller-task-status-updated`.
  `TestConsumerGroupsStartWithTheirComponentName`
  (`pkg/streams/consumer_group_prefix_test.go`) fails a group in `contract.yaml`
  that does not start with its `component:` value followed by `-`.
- **Go stream constant**: PascalCase including version suffix.
  Example:
  `TaskStatusUpdatedV1`.
- **Go group constant**: PascalCase, component-prefixed.
  Example:
  `RunControllerTaskStatusUpdated`.
- **Python constants**: `SCREAMING_SNAKE_CASE` of the Go identifier.

## Adding a stream or consumer group

1. Edit `pkg/streams/contract.yaml`.
   Add a new `streams:` entry with `name`,
   `const`, `description`, `producers`, and any `consumers`.
2. Run `go generate ./pkg/streams/...` from the repo root.
3. Commit the YAML and all regenerated files together.
4. Deploy.
   `streams-init` creates the stream and its groups from the regenerated contract; no component creates them.

CI fails if `go generate` would produce a diff that isn't committed.

## Redis keys and stream creation

**Key prefix.**
`key_prefix` in `contract.yaml` is `continuo:`, and every Redis
key the system owns is that prefix followed by the contract name: the stream
`task.dispatch:v1` lives at `continuo:task.dispatch:v1`.
This covers the
streams, the dead-letter streams (`continuo:consumer.dead_letter:v1`,
`continuo:outbox.dead_letter:v1`) and the plain keys: the ui's login sessions
(`continuo:uisession:<id>`), agent-chat's rate-limit windows
(`continuo:agent-chat:ratelimit:<user>`), agent-remediation's LLM response
cache (`continuo:llmcache:<hash>`) and execution-controller's live buffer of
the running attempts' output (`continuo:attempt-output:{<attempt>}`, a stream
of plain entries, read with `XREAD` by no consumer group, and its hash
`…:held`, see `components/execution-controller.md`, "Live buffer"), the hash
of their live numbers beside it (`…:numbers`, see "Live numbers" there) and its
log read relay (`continuo:log-read:requests` and `continuo:log-read:{<read>}`,
plain streams read with `XREAD` by no consumer group, see
`components/execution-controller.md`, "Log read relay").
Consumer group names carry no prefix.
The
generator emits the prefix as `streams.KeyPrefix` (Go),
`streams_contract.KEY_PREFIX` (topology-controller) and `KEY_PREFIX` in
`redis-keys.gen.ts` (ui).
Go code builds a key only with `pkg/redis.Key(name)`;
topology-controller does it with `adapters/redis/keys.py` (`key`).
`TestRedisKeysCarryThePrefix` (`pkg/streams/redis_keys_guard_test.go`) fails a
production Go site that hands a Redis command a key outside the prefix.

**Bare stream names.**
A stream's bare contract name (`task.dispatch:v1`) is not a
continuo key.
A consumer reads only the prefixed key of its stream, with one read
loop and one reclaim loop, no producer writes a bare name, no login's rule reaches
one, and no step reads or deletes a key of that name.

**Dedup identity.**
A handler dedups a message (`message_processing`, the
catalog processed-message marker, a trigger's message id) under
`pkg/redis.DedupMessageID(ctx, msg)`: the entry ID followed by `@` and the
prefixed key it was read from.
The outbox entry ID, the second dedup key, does
not depend on the physical key.
A dead letter keeps the raw entry ID of its message
(`original_message_id`) and names the key it was read from (`original_key`).
Consumers read only prefixed keys, so every dead letter a consumer writes names
one.
Its event id and the record dead-letter-controller stores for it use one
identity, `events.ConsumerDeadLetter.DedupMessageID`, which keeps the raw entry
ID when `original_key` is empty or equals the stream name, and appends `@<key>`
otherwise.
A stored record keeps the identity it was stored under: one that
names the stream's unprefixed key, or no key, stays keyed by its raw entry ID,
and two dead letters of one group for entries with one ID on different keys stay
two records.
dead-letter-controller stores an unreadable entry of its own
dead-letter streams under `pkg/redis.DedupMessageID` too.

**Who creates streams.**
Only the `streams-init` step creates a stream or a
consumer group (`docs/arch/components/dead-letter-controller.md`, "streams-init").
For every group in `streams.Groups` it runs `XGROUP CREATE <key> <group> 0
MKSTREAM`, and it creates the streams that have no group.
Retired streams are
not created.

With `REDIS_INIT_CREATE_STREAMS=false` it does none of this.

- **Consumers** never create a group.
  `pkg/redis.StreamConsumer.Start` waits up
  to five minutes (`StartupPolicy`) for its group on the prefixed key, then
  fails with a message that names the key and the `streams-init` step (see
  `docs/arch/05-error-classification.md`, "Startup wait for the consumer
  group").
  A read that answers `NOGROUP` later ends `Start`.
  topology-controller's
  consumer waits the same way, reads the prefixed key, and exits 1 when it
  cannot start.
- **Producers** append with `XADD ... NOMKSTREAM` to the prefixed key: the
  outbox publishers of agent-remediation, release-controller, remediation,
  execution-controller and run-controller, dead-letter-controller's redrive
  publisher, topology-controller's candidate publisher and every consumer's
  dead-letter write.
  A missing stream is the error `stream <key> does not
  exist; the streams-init step creates it` (`pkg/redis.MissingStreamError`).
The
  outbox retries the row 13 times over about 24 minutes and then dead-letters it
  `transient_exhausted`.
  After Redis loses its data, `streams-init` runs again;
  consumers stop until it has.

**Operations.**
`dead-letter-controller` reads, trims, releases and redrives
the prefixed keys, and deletes the prefixed key of every retired stream.
The
consumer lag and pending gauges (`pkg/metrics/consumers.go`) and
`continuo_stream_length` read the prefixed keys only.

**Redis access rules.**
`redis_access` in `contract.yaml` lists the Redis grants
a component needs beyond the streams it produces and consumes: plain-key prefixes
(`keys`) or every key under the prefix (`all_streams`), with the commands
granted.
From the contract and the producer and consumer lists the generator
writes one rule per component login (`continuo_<component>`) and one for the
`streams-init` step (`continuo_redis_migrate`: `XGROUP CREATE`, `XGROUP DESTROY`,
`XINFO GROUPS` and `EXISTS` on `continuo:*`).
No rule names a stream's bare
contract name.
The files are
`deploy/continuo/files/redis-acl-rules.json`, `deploy/redis-acl-rules.acl` and
`compose/redis-users.acl`.
In `REDIS_ACL_MODE=perComponent` each component signs in
as its login: the chart's bundled Redis loads the rules with each login's
generated password and the default user off, an external Redis carries the
logins its owner created from `deploy/redis-acl-rules.acl`, and docker-compose
loads `compose/redis-users.acl`, which gives every login the password
`local-<login>` and keeps `user default` with the password `continuo` for the
test suites and the e2e harness.
No rule's key patterns cover the key
`continuo-permission-probe`, and every rule allows `XINFO GROUPS`, so each
component refuses to start unless Redis answers `NOPERM` to `XINFO GROUPS` on it
(see `docs/arch/04-component-ownership.md`, "Credential Convention").
A rule that
lacks a command or a key the release needs answers `NOPERM` when the component
first uses it.
In `REDIS_ACL_MODE=shared` every component signs in with one
password and the rules are not applied.

## Stream catalog

Every stream that `contract.yaml` declares, with its producers and its
consumer groups (`component`: `group`).

| Stream | Producers | Consumer groups |
|---|---|---|
| `task.dispatch:v1` | run-controller | execution-controller: `execution-controller-task-dispatch` |
| `task.status.updated:v1` | execution-controller | run-controller: `run-controller-task-status-updated` |
| `outbox.dead_letter:v1` | run-controller, execution-controller, release-controller, remediation, agent-remediation, dead-letter-controller | dead-letter-controller: `dead-letter-controller-outbox-dead-letters` |
| `consumer.dead_letter:v1` | run-controller, catalog, execution-controller, release-controller, remediation, agent-remediation, topology-controller, dead-letter-controller | dead-letter-controller: `dead-letter-controller-consumer-dead-letters` |
| `run.cancelled:v1` | run-controller | execution-controller: `execution-controller-run-cancelled` |
| `release.requested:v1` | release-controller | topology-controller: `topology-controller-release-requested` |
| `release.parsed:v1` | topology-controller | release-controller: `release-controller-release-parsed` |
| `validation.requested:v1` | release-controller | execution-controller: `execution-controller-validation-requested` |
| `validation.result:v1` | execution-controller | release-controller: `release-controller-validation-result`; execution-controller: `execution-controller-validation-result-teardown` |
| `table.check.requested:v1` | release-controller | execution-controller: `execution-controller-table-check-requested` |
| `table.check.completed:v1` | execution-controller | release-controller: `release-controller-table-check-completed` |
| `worker.max_job_size.told:v1` | execution-controller | release-controller: `release-controller-worker-max-job-size-told` |
| `seed.build.requested:v1` | release-controller | execution-controller: `execution-controller-seed-build-requested` |
| `seed.build.completed:v1` | execution-controller | release-controller: `release-controller-seed-build-completed` |
| `compile.requested:v1` | release-controller | execution-controller: `execution-controller-compile-requested` |
| `compile.completed:v1` | execution-controller | release-controller: `release-controller-compile-completed` |
| `release.promoted:v1` | release-controller | catalog: `catalog-release-topology`, `catalog-release-versions`, `catalog-release-contracts`; execution-controller: `execution-controller-release-promoted`; run-controller: `run-controller-release-promoted` |
| `release.rejected:v1` | release-controller | remediation: `remediation-release-rejected`; execution-controller: `execution-controller-release-rejected` |
| `release_check.finished:v1` | release-controller | execution-controller: `execution-controller-release-check-finished` |
| `round.requested:v1` | release-controller | remediation: `remediation-round-requested` |
| `heal.triggered:v1` | remediation | agent-remediation: `agent-remediation-heal-triggered`; catalog: `catalog-heal-triggered-failure-precedents` |
| `fix.proposed:v1` | agent-remediation | none |
| `remediation.handed_over:v1` | agent-remediation | none |
| `fix.pr_opened:v1` | agent-remediation | catalog: `catalog-fix-pr-opened-fixes` |
| `fix.pr_closed:v1` | agent-remediation | catalog: `catalog-fix-pr-closed-provenance` |

The run lifecycle rides three of them.
`run-controller` decides every attempt of every
task: in the transaction that creates a run, makes a task ready or fails an
attempt it retries, it adds the attempt's row and writes one `task.dispatch:v1`
entry for it to its outbox, and it writes an attempt's dispatch again, with its
`known_status`, whenever it has heard nothing of the attempt within its window.
execution-controller accepts each `(task_id, attempt)` once, hands it to the
tenant's worker, which runs it as one Kubernetes Job and sends its progress and
exit record over the worker connection (no stream carries a Job's status), and
reports the attempt on `task.status.updated:v1`:
`queued` once accepted, `running` once its main container starts, each again when
the worker tells something new of the attempt, then
`succeeded`, `failed` with a failure class and reason, or `stopped` for an
attempt of a cancelled run, once no pod of it can run again.
Each report carries every fact known of the attempt so far, and a
repeated dispatch is answered with the latest report.
`run-controller` applies a report
by rank in the run's transaction, writing in that same transaction the
dispatches a success makes ready or the next attempt of a retried failure;
execution-controller never retries.
A run's cancel travels on
`run.cancelled:v1`, from `run-controller` to execution-controller alone: `run-controller` writes
it in the transaction that cancels the run, naming no attempt,
and again for each window in which attempts it asked to stop have not
answered, naming those attempts.
execution-controller fences the run, so no
gate starts work for it, stops every attempt of it, and reports each `stopped`
once no pod of it can run again; the report of the last one ends the run
`cancelled`.
A run's terminal status is its `runs` row; no stream carries it.

## Vocabularies

A `vocabularies:` entry is a closed set of string values two or more components
agree on, travelling as a field on a stream payload.
Each value carries a
`healable` flag saying whether a remediation try can fix the condition it
names by changing the user's source.
Declaration order is significant: a
consumer that must pick one value out of several applies it as precedence.

The vocabularies that carry a failure or the status of an attempt are:

- **`parse_failure_kind`** (`model.ParseFailureKind`) — why topology-controller
  could not resolve a candidate release.
  `invalid_sql` and
  `unqualified_reference` are healable; `invalid_contract` (a dbt node's or a
  Python node's contract that does not satisfy the ODCS contract rules, or
  a seed whose declared columns differ from its CSV header; one failure names
  every invalid contract of the release), `invalid_artifact` and `internal` are
  not.
  It travels as `failure_kind` on `release.parsed:v1` and as
  each `failed_nodes[]` entry's `kind`.
- **`reject_reason`** (`model.RejectReason`) — why release-controller ended a
  candidate release's or a fix's release check short of promotion.
  It travels as `reason`
  on `release.rejected:v1` and as the check's stored fail reason.
  Of its twenty
  values, six are healable — `compile_failed`, `seed_build_failed`, `validation_failed`,
  `duplicate_table`, `invalid_sql`, `unqualified_reference` — and those are
  exactly the rejections the remediation classifier turns into a heal trigger
  and that release-controller's retry endpoint accepts.
  The other fourteen —
  `parse_rehearsal_failed`, `artifact_upload_failed`, `invalid_contract`, `invalid_artifact`,
  `internal_error`, `unbuildable_cross_project_upstream`,
  `nothing_to_validate`, `upgrade_interrupted`, `upstream_build_from_prod_failed`,
  `production_tables_not_checked` (the table check could not learn which tables production holds, so the check could not plan its candidate build),
  `candidate_schema_not_created` (no node of the leg ran, since the warehouse refused the candidate schema),
  `recipe_refused` (the worker refused a Job of the leg by a rule of its own settings, such as a secret role the project does not map),
  `job_out_of_memory` (a Job of the leg was killed at its memory limit),
  `job_size_over_maximum` (a node of the releasing project asks for more memory or CPU than the maximum Job size an admin set for the project) — are refused as not healable, since a retry of one
  would spend a round for nothing, and remediation's binding drops a
  rejection of any of them before it reads a node.

- **`dead_letter_kind`** (`model.DeadLetterKind`) — why a stream message or an
  outbox row was dead-lettered: `permanent` (the handler or publisher reported
  an error no retry can fix), `transient_exhausted` (a retryable error
  persisted through the delivery or retry limit) or `trimmed` (the stream's
  retention cap removed an entry a consumer group had not finished).
  It
  travels as `failure_kind` on `consumer.dead_letter:v1` and
  `outbox.dead_letter:v1`, and `dead-letter-controller` stores it with each
  dead letter.
  It is an
  operational vocabulary, the delivery outcomes of the transport, emitted into
  the shared domain packages with the others.

- **`failure_reason`** (`model.FailureReason`) and **`failure_class`**
  (`model.FailureClass`) — how an attempt of a task ended.
  A `failure_reason`
  says why an attempt failed — `exit_code` (`task`); `oom_killed`, `step_oom_killed`, `evicted`
  (`resource`); `node_lost`, `job_missing`, `worker_offline`, `worker_not_ready`,
  `control_plane_unavailable`, `attempt_lost`, `create_failed`,
  `warehouse_unreachable`, `compiled_code_unwritten` (`infra`); `image_pull`, `invalid_image`,
  `missing_config`, `create_container` (`start`); `machine_timeout`, `start_timeout`,
  `deadline_exceeded` (`timeout`); `dbt_nothing_to_do`, `oom_killed_at_maximum`, `invalid_node_type`,
  `malformed_dispatch`, `job_name_collision`, `recipe_refused`, `image_contract_mismatch`,
  `seed_full_refresh_disabled`, `seed_full_refresh_macro_conflict`,
  `seed_full_refresh_kept_table`, `seed_load_macro_conflict`,
  `seed_table_replace_unsupported`, `seed_load_macro_unused`, `seed_load_refused`,
  `unowned_dependents`, `engine_mismatch`,
  `seed_full_refresh_undefined`, `full_refresh_undefined`, `empty_run_refused` (`invalid`) — and
  each one names,
  in its `class:` attribute, the `failure_class` it is filed under.
  The
  generator refuses a `class:` that is not a declared `failure_class` value and
  emits the mapping as `FailureReason.Class()` (Go) and `FAILURE_REASON_CLASS`
  (Python, TypeScript).
  execution-controller records both in
  `deployments.facts` for every failed attempt and carries both on the attempt's
  failed `task.status.updated:v1` report, where a class that is not its
  reason's is a permanent parse error.
  `run-controller` stores both on the attempt's
  `task_attempts` row and decides a retry by the class: `task`, `resource`,
  `infra` and `start` are retried while the task has retries left, `timeout`
  and `invalid` never.
  The twelve seed reload reasons: `seed_full_refresh_disabled`
  is decided by `run-controller`'s planner, which stores the task failed with it
  before any dispatch, for an automatic load of changed columns of a seed set to
  `+full_refresh: false` (an operator's full refresh overrides the setting
  instead); `seed_full_refresh_macro_conflict` and
  `seed_full_refresh_kept_table` by `continuo-dbt`, the team container's command
  of a load that overrides the setting, which names one on its termination
  message when it finds the project's own `should_full_refresh` macro (before
  dbt) or finds that dbt kept the table; `seed_load_macro_conflict` and
  `seed_table_replace_unsupported` by `continuo-dbt` in the team container of a
  Trino seed load, which names one when it finds the project's own `seed`
  materialization for `trino` (before dbt) or finds after a failed load that
  the seed's catalog cannot replace a table; `seed_load_macro_unused` by the
  same program when a seed loaded without the macro's mark; `seed_load_refused`
  by the same program when it stops a seed load before it changes the table;
  `unowned_dependents`, `engine_mismatch` and
  `warehouse_unreachable` by a seed's check-mode dependents check in its pod, nothing
  dropped; `seed_full_refresh_undefined` and `full_refresh_undefined` by
  execution-controller when a `full_refresh` dispatch arrives and its project's
  dbt-commands block lacks the command, before any container starts.
  `empty_run_refused` ends no task: `continuo-dbt` names it in a release check, when it cannot run the project's own dbt on a changed model or snapshot with no rows, such as in a project that defines `run_hooks` itself.
  Neither
  vocabulary carries a `healable` flag.
  See
  `docs/arch/05-error-classification.md`, "execution-controller: how an attempt
  ended".

- **`attempt_status`** (`model.AttemptStatus`) — where one attempt of a task
  stands: `dispatched` (`run-controller` dispatched it and has no report of it yet),
  `queued` (execution-controller accepted it), `running` (its main container
  started), `succeeded` and `failed` (it ended), and `stopped` (it was stopped
  on request because its run was cancelled, and no pod of it can run again).
  It travels as `known_status` on `task.dispatch:v1`, where `run-controller` sends
  `dispatched`, `queued` or `running`, and as `status` on
  `task.status.updated:v1`, where execution-controller reports `queued`,
  `running`, `succeeded`, `failed` or `stopped`.
  Each consumer refuses a value
  outside what it is sent: `run-controller` refuses, as a permanent parse error, a
  report whose `status` is not one of those five, and execution-controller
  fails a dispatch whose `known_status` is not `dispatched`, `queued` or
  `running` as `invalid` / `malformed_dispatch`.
  Like the failure vocabularies
  it carries no `healable` flag.
  `task_attempts.status` stores exactly these
  six values.

One vocabulary names how validation prepares a node of a candidate release:

- **`validation_op`** (`model.ValidationOp`) — `build_from_sql` (a dbt model
  or snapshot built from its compiled SQL, its upstream tables pointed at the
  candidate schema, with no rows, by the project's own dbt or, for a materialization
  the project's dbt does not build in a check, by the runner), `build_from_columns` (a
  python node built from its validation spec), `check_binds` (a dbt test whose
  compiled SQL is EXPLAINed against the candidate schema, building nothing),
  `check_seed` (a changed dbt seed, whose candidate table the seed-build leg
  created with no rows: the runner confirms the table holds no row and checks
  each value of the seed's CSV against its declared type and its table's
  type, writing nothing)
  and `build_from_prod` (an unchanged upstream built empty, with its production
  table's columns and types, copying no rows).
  release-controller names it per node on `validation.requested:v1` and
  on each `per_node[]` entry of a validation rejection on `release.rejected:v1`;
  execution-controller passes it to the validation runner as `VALIDATION_OP`;
  remediation never turns a failed `build_from_prod` node into a failure to
  fix.
  It carries no `healable` flag.
  The runner's candidate-schema ops,
  `ensure_schema` and `drop_schema`, are execution-controller's own and are not
  in it.

Three vocabularies describe a remediation of a rejected release:

- **`remediation_source`** (`model.RemediationSource`,
  `model.RemediationSources()`) — the release check leg whose failure a
  remediation works on: `validation`, `compile`, `seed_build`,
  `duplicate_table` and `parse`.
  remediation's classifier sets it from the
  rejection's stage and reason, and it travels as `source` on
  `heal.triggered:v1`, whose decoder refuses a value outside the set.
- **`handover_reason`** (`model.HandoverReason`, `model.HandoverReasons()`) —
  why a failing node of a rejected release is left to a human instead of
  fixed: `tries_spent`, `drafts_spent`, `declined`, `no_type`,
  `classifier_infra`, `classifier_unhealable_parse`, `no_repository`,
  `unverifiable_edits`, `check_rejected` and `model_refused` (the model
  provider refused the request for a fix, a Model refusal).
  remediation marks a node no fix can reach with
  `classifier_infra` or `classifier_unhealable_parse`, as `unfixable.reason`
  on its `heal.triggered:v1` entry, and the decoder refuses any other
  value there.
  agent-remediation stores one value on each node outcome
  it hands over (`fix.node_outcomes[].code`, gRPC `NodeOutcome.code`) and
  sends it as each node's `reason` on `remediation.handed_over:v1`, whose
  producer refuses a value outside the set.
  The ui shows a sentence for each
  value (`ui/src/client/handover-text.ts`, typed by `HandoverReason`, so a
  value without a sentence does not compile).

- **`approver_source`** (`model.ApproverSource`, `model.ApproverSources()`) —
  where agent-remediation read the owner of a node it asks someone to approve:
  `bundle` (the owner the release's code bundle records), `contract_file` (the
  `team.name` of the node's ODCS contract file in the repository) and `none` (no
  owner was found, and the owner is empty).
  It is the `source` of each approver
  on a fix (`fix.Approver.Source`), stored in the fix row's
  `approvers` column and carried by the gRPC `Approver.source`.
  The ui types it
  as `ApproverSource` (`ui/src/client/types.ts`).

None of the three carries a `healable` flag.

Three more vocabularies describe runs and travel as strings on
`run.v1.RunService` messages (`run-controller/proto/run/v1/run.proto`), not on a stream;
`run-controller`, `ui` and the CLI name their values from the generated code:

- **`run_status`** (`model.RunStatus`, `model.RunStatusValues()`) — where a run
  stands: `pending`, `running`, `cancelling`, `succeeded`, `failed`,
  `cancelled`, `skipped`.
  A run is active while `pending`, `running` or
  `cancelling` and holds its schedule.
  It is `Run.status`, `RunSummary.status`,
  `NodeTask.run_status` and `ScheduleSummary.last_run_status`.
- **`task_status`** (`model.TaskStatus`, `model.TaskStatusValues()`) — where one
  task of a run stands: `pending`, `dispatched`, `queued`, `running`,
  `stopping`, `succeeded`, `failed`, `cancelled`, `skipped`.
  It is
  `Task.status`, `NodeTask.task_status`, `RunGraphNode.status` and the status
  filter of `ListTasks`, which refuses a value outside the set as
  `INVALID_ARGUMENT`.
  `run.RunStatus` and `run.TaskStatus` in
  `run-controller/domain/aggregate/run` are pinned to these two sets by
  `run-controller/domain/aggregate/run/status_test.go`.
- **`operation`** (`model.Operation`) — the verb a run applies to its nodes:
  `run`, `test`, `build`, `full_refresh`.
  `run` is the default and travels as
  the empty string on the wire and as `model.OperationRun` in Go, and
  `model.ParseOperation` accepts both `""` and `"run"` for it.
  `full_refresh`
  is marked `single_node_only`: `IsSingleNodeOnly()` is true only for it, so
  `StartRun` refuses it and only `StartSingleNodeRun` accepts it.
  The
  TypeScript bindings expose `OPERATIONS` and `SINGLE_NODE_ONLY_OPERATIONS`.

Three vocabularies name where the time of an attempt went and what became of its
query list, and travel as strings on gRPC calls, not on a stream:

- **`attempt_stage`** (`model.AttemptStage`) — the stages of an attempt, in the
  order they happen: `continuo_lease_wait`, `continuo_wait`,
  `kubernetes_wait`, `kubernetes_start`, `runtime_start`, `warehouse_time`,
  `runtime_work`, `runtime` and `continuo_end`.
  `runtime` stands in the place of the three before it in what `run.v1.RunService`
  returns of an attempt that goes on, and wherever nobody told how the time of its
  runtime splits up.
  "The stages of an attempt" in `components/run-controller.md` says when each
  starts and ends.
  `ListRunAttempts` and `ListNodeTasks` carry it, with the next one.
  The live numbers of a running attempt (`Numbers`, `WatchOutput` and `ListLiveNumbers`) use it for
  the stage the attempt is in.
- **`attempt_stage_state`** (`model.AttemptStageState`) — what is known of the
  length of a stage: `ended`, `current` (the attempt is in it now) or `unknown`
  (when it started, when it ended or whether the attempt got to it was not told).
- **`query_list_state`** (`model.QueryListState`) — what became of the query list
  of an attempt, which `ListAttemptQueries` returns: `not_ended`, `no_breakdown`,
  `listed`, `lost` or `deleted`.
  "The query list of an attempt" in `components/run-controller.md` says what each
  means.

The graph-node vocabularies are `node_type` (`model.NodeType`: `dbt-model`,
`dbt-seed`, `dbt-snapshot`, `python-node`, `python-csv`, `python-api`,
`dbt-test`, `unknown-external`) and `node_runtime` (`model.NodeRuntime`:
`dbt`, `python`, `external`).
A `node_type` value names its `runtime:`, and
the generator emits `NodeType.Runtime()`, `SupportsFullRefresh()` (the
`full_refresh:` attribute, true for `dbt-model` and `dbt-seed`) and
`AllowsSecretRef()` (the `secret_ref:` attribute, true for `python-api`).
The
runtime `external` means nothing in continuo builds the node, and
`unknown-external` is its only type: a table that nodes read and no node
builds.
The vocabulary `mode_type` (`model.ModeType`: `replace`, `append`, `upsert`)
says how a Python node writes its table, as its contract's `modeType` does.
Every run of a `replace` node builds the table new.
topology-controller writes the value and run-controller reads it, to rebuild
the views below such a node.
`NodeType.IsExternal()` reports `Runtime() == external`, and the Go
components ask it that way rather than comparing the string; the UI reads the
same fact from `NODE_TYPE_RUNTIME`.
`NodeType.IsBuilt()` is true for a type a
release builds (runtime `dbt` or `python`, other than `dbt-test`),
`BuiltNodeTypes()` lists those types, and `model.IsDormant(type, schedule)` is
true for a built type with an empty schedule: a dormant node.
Only a run
started by hand executes a dormant node, with one exception: a run whose task
creates the table of a seed or of a Python node again rebuilds the dormant views and
materialized views below that node.
topology-controller's `is_dormant`
(`domain/dormant.py`) is the same rule, and a shared fixture pins the two.

The contract vocabulary is `contract_family` (`model.ContractFamily`): which
producer wrote a node's ODCS contract, `dbt` (a dbt model, seed or snapshot,
whose contract topology-controller generates from its manifest entry and its
tests) or `python` (a Python node, whose project authors the contract in a file
of its repository and packs it into `odcs-bundle.json`).
It is the `family` of
each contract of a release's contract bundle (`pkg/contractbundle`), the key of
`summary.by_family` and of `contracts_by_family` on `release.parsed:v1`
(and of release-controller's `ParseTimings`), and the `family` of each
`:ContractVersion` in catalog.
The wire carries the same strings as the values.
topology-controller's `ContractFamily` is the generated enum, and the ui reads
the generated `ContractFamily` type.

Five vocabularies travel on the worker protocol (`pkg/proto/worker/v1`), not on a
stream:

- **`worker_connection_refusal`** (`model.WorkerConnectionRefusal`) — why
  execution-controller refused a worker's registration, control stream or
  certificate renewal: `token_refused`, `worker_id_invalid`,
  `certificate_request_invalid`, `protocol_unsupported`, `version_unsupported`,
  `hello_expected`, `worker_mismatch` and `worker_removed` (the worker is on
  the deny list, `worker_removals`).
  It travels as `reason` on the `Refusal`
  message.
- **`worker_leave_reason`** (`model.WorkerLeaveReason`) — why an
  execution-controller instance asked a worker to leave: `shutdown` or
  `connection_max_age`.
  It travels as `reason` on the `Leave` message.
- **`worker_ending`** (`model.WorkerEnding`) — how an attempt the worker ran
  ended, in the plain word its Kubernetes adapter turns Kubernetes' words into:
  `none`, `killed_by_signal`, `out_of_memory`, `out_of_memory_at_maximum`, `step_out_of_memory`, `evicted`, `node_lost`,
  `vanished`, `launch_failed`, `image_pull_failed`, `invalid_image`,
  `missing_config`, `image_user`, `create_failed`, `machine_timeout`, `start_timeout`,
  `deadline_exceeded`, `name_taken`, `refused` (the worker refused the Run
  before it created a Job, or a required input of its recipe before any
  container that reads it ran), `stopped` (the worker ended
  the attempt because it was asked to stop) and `unknown_attempt` (the worker
  holds nothing of an attempt a Claim or a StopRun asked about).
  It travels as `ending` on
  the `Exit` message, and execution-controller alone decides what it means
  (`model.ReasonOfEnding`, a test holds every word to a meaning).
- **`worker_refusal`** (`model.WorkerRefusal`) — why the worker refused a Run
  before it created a Job, or a file a Job's recipe stages in:
  `recipe_unsupported`, `run_fenced` (a StopRun of
  the Run's run reached the worker first, so execution-controller ends the
  attempt stopped, not failed), `start_by_passed` (the Run reached the
  worker after its start-by time, read as the failure reason
  `worker_offline`, `infra`, or as stopped when a stop was asked for),
  `clock_off` (the worker's clock is more than 10 seconds off the database's,
  read as `worker_not_ready`, `infra`, or as stopped when a stop was asked
  for), `not_ready` (one of the worker's checks keeps it from work: a
  start-up check that failed before every start-up check had passed at
  once since the worker started, its customer's bucket, its file folder,
  its policy file or the maximum Job size it cannot tell, the text naming the `worker_check`, read as
  `worker_not_ready`, `infra`, or as stopped when a stop was asked for),
  `image_without_digest` (an image of the recipe is named by no
  sha256 digest), `image_not_allowed` (an image of the recipe lies under none
  of the repositories the worker's settings allow), `deadline_over_cap` (the
  recipe's deadline, its machine timeout included, is over the worker's maximum),
  `job_size_over_maximum` (the recipe's node asks for more memory or CPU than
  the maximum Job size of its project), `unknown_secret_role` (a
  container names a secret role the worker's settings map to no Secret for
  the recipe's project), these five read as
  `recipe_refused`, `invalid`; `stamp_mismatch` (an input a container with a secret role reads does not
  match the stamp the worker made of it when a Job of its cluster staged it
  out: a required one refuses the attempt, read as `recipe_refused`,
  `invalid`, an optional one is left out) and `folder_refused` (a container
  that does not carry every secret role of a container with a role writes a
  scratch folder that container reads, outside a Job that runs a fix's
  code, read as `recipe_refused`) and `stamp_refused` (the recipe names a
  stamp name for an output whose scratch folder a container without a secret
  role writes, in any Job, read as `recipe_refused`) and `mask_missing` (a
  container that carries a secret role does not run its command under the
  `mask` the recipe's `mask-setup` step installed, in any Job, read as
  `recipe_refused`) and `policy_refused` (a
  container that carries a secret role breaks the customer's policy file,
  read as `recipe_refused`).
  It travels as `refusal` on the `Exit` message whose ending is
  `refused`.
- **`worker_check`** (`model.WorkerCheck`) — one of the checks a worker
  reports about itself: the start-up checks `kubernetes_permissions`,
  `images`, `warehouse`, `quota` and `network_policy` (a check Job proves
  the cluster enforces the Job network policy), each of which keeps the
  worker from work until every one has passed at once since it started, and
  `pause` (the customer's pause switch, listed first), `log_bucket`,
  `file_folder` (the worker's file folder is nearly full; "File folder" in
  `components/worker.md`), `policy_file`, `max_job_size` (the worker can read
  the maximum Job size; "The maximum Job size" in `components/worker.md`) and
  `clock`, which keep it from work whenever they fail, and `node_telemetry` (the worker can take node
  telemetry; "Telemetry port" in `components/worker.md`), which never keeps
  it from work;
  declaration order is the order the worker lists them in and
  the first failed one is the check a `not_ready` refusal names.
  A check the worker's settings switch off (`network_policy`, with
  `WORKER_JOB_NETWORK_POLICY` off) never runs, never keeps the worker from
  work and travels with `off` set and the reason as its problem.
  It travels as `check` on each `CheckResult` of the worker protocol's
  `CheckResults` and as `failed_check`, and execution-controller exports it
  as the label `check` of `continuo_worker_check`, but for a check that is
  off.
- **`worker_file_state`** (`model.WorkerFileState`) — what became of one file an attempt's recipe names: for an input the worker stages into the pod, `staged`, `absent` (the store holds no file where execution-controller keeps it: the Job runs without an optional input and does not start without a required one), `refused` (the worker refused it because it does not match its stamp, `stamp_mismatch`: the Job runs without an optional one and does not start without a required one) or `failed` (the worker or execution-controller could not be reached in time, or the file could not be written); for an output it stages out of the pod, `stored` (execution-controller stored it where it keeps it) or `missing` (the containers did not write it, the stage-out step did not run, or storing it took longer than the wait).
  It travels as `state` on each `FileEnd` of the `Exit` message, and execution-controller records a dbt task's parse cache from it.

One vocabulary names what the drop after a seed's full refresh on a
late-binding warehouse did to one object an operator acknowledged:
`dependents_drop_outcome` (`model.DependentsDropOutcome`): `dropped`, `skipped`
(the warehouse no longer lists the object as reading the seed, so it is never
dropped) and `failed` (the drop could not remove it, or could not run).
It travels as `outcome` on each entry of `dependents_check.drops` in
`task.status.updated:v1`.

One vocabulary names what a container of a recipe needs a login for:
`secret_role` (`model.SecretRole`, `model.SecretRoles()`): `warehouse` (the
project's own warehouse login), `warehouse_verify` (the project's login that
reads what the project reads and creates only in the candidate schemas, which
a fix's code runs with),
`csv_source` (the storage keys, endpoint and region a `python-csv` node reads
its CSV source with) and `api_secret` (a `continuo-api-<name>` Secret a
Python node's contract names, the one role that names its Secret).
It travels on no stream: execution-controller writes it as the `name` of each
role of a recipe's container (`pkg/recipe`, `pkg/proto/worker/v1`), and the
worker maps it to a Secret for the recipe's project (`WORKER_SECRET_ROLES`;
see `components/worker.md`, "Secret roles").
`TestTheChartsSecretRolesAreTheVocabularysRoles` (`worker/config`) holds the
roles the chart's `worker.secretRoles` schema accepts to it, and
`TestTheChartsPolicySchemaIsTheWorkers` the roles its `worker.policy` schema
accepts.

One vocabulary names which Job size of the worker's settings a Job runs with:
`size_group` (`model.SizeGroup`): `dbt` (a dbt task of a run, and the seed build
and the empty run of a release check), `compile` (the compile of a release check), `python-node`,
`python-csv` and `python-api` (a Python task, by its node type) and
`validation` (every other Job of a release check, the dependents drop and the
worker's own check Jobs).
It travels on no stream: execution-controller writes it as the `size_group` of
a recipe's Job (`pkg/recipe`, `pkg/proto/worker/v1`), and the worker looks the
size up in its settings (`WORKER_JOB_SIZES`, `WORKER_PROJECT_JOB_SIZES`; see
`components/worker.md`, "The size of a Job").
`TestTheChartsJobSizesAreTheWorkers` (`worker/config`) holds the
groups the chart's `worker.jobSizes` accepts to it.

One vocabulary names why execution-controller withdrew a worker intent before
it was sent, so it never reaches the worker: `intent_withdrawal_reason`
(`model.IntentWithdrawalReason`): `run_cancelled` (the attempt's run was
cancelled before its Run intent got a number), `worker_offline` and
`control_plane_unavailable` (the Run was still unsent 30 seconds after its
start-by time, and its attempt fails for that reason), and `drop_overdue`
(a dependents drop's Run was still unsent when its seed load stopped waiting
for it, 55 seconds after the drop was written).
It is stored
in `worker_intents.withdrawn_because`, whose check constraint a schema test
pins to the vocabulary.

Beyond `healable` and `class`, a value may carry `runtime`, `full_refresh` and
`secret_ref` (on `node_type`), `single_node_only` and `default` (on
`operation`, the default being the value a message that names none stands for),
and a vocabulary may set `list_func` to have the generator emit a function that
lists its values in declaration order (`RunStatusValues`, `TaskStatusValues`).
The generator is `pkg/streams/cmd/gen-streams`.

`release-controller/service/handlers.IsHealableReason` reads the flag directly,
so the retry gate and the contract cannot diverge.
An AST test in that package
fails any `Fail(...)` call that passes a bare string literal as the reason, and
the UI pins a prose label for every value (`ui/src/client/release-helpers.ts`).

Adding a value means editing `contract.yaml`, regenerating, and committing the
regenerated files, exactly as for a stream.

## Component usage

- **Go**: `import streams "github.com/carolsimone/continuo/pkg/streams"`, then
  reference constants directly: `streams.TaskStatusUpdatedV1`,
  `streams.RunControllerTaskStatusUpdated`.
- **Python (topology-controller)**: `from streams_contract import RELEASE_REQUESTED_V1, TOPOLOGY_CONTROLLER_RELEASE_REQUESTED`.
- **Vocabularies, Go**: `import "github.com/carolsimone/continuo/pkg/domain/model"`,
  then `model.ParseFailureKind`, `model.RejectReason` and their values.
  Each
  type carries `IsValid()` and `Healable()`, and a `<Type>s()` function
  returning every value in contract order.
  `model.NodeType` also carries
  `Runtime()`, `IsExternal()` and `SupportsFullRefresh()` — the node kinds a single-node full
  refresh can rebuild (`full_refresh: true` in the contract: `dbt-model`,
  `dbt-seed`); run-controller's single-node selector (`run-controller/domain/runplan`) and execution-controller's
  command resolution both gate on it.
  `AllowsSecretRef()` reports the node
  kinds whose contract may name a `continuo-api-*` Secret (`secret_ref: true`:
  `python-api`); `model.ValidateNodeSecretRef` combines it with the Secret-name
  rule, and execution-controller's `withAPISecret` calls it before attaching
  the Secret to a pod.
  `model.FailureReason` also carries `Class()`, the
  `model.FailureClass` the contract files it under.
  `model.AttemptStatus` types
  a dispatch's `KnownStatus` and a report's `Status` in `pkg/events`, and the
  statuses of `run-controller`'s `run.AttemptStatus` take their five contract values from
  it.
- **Vocabularies, Python**: `from domain.contract_vocabulary import ParseFailureKind`,
  plus the `<VOCABULARY>_HEALABLE` frozenset for the healable subset and
  `NODE_TYPES_SUPPORTING_FULL_REFRESH`, and `NODE_TYPES_WITH_SECRET_REF`, which
  a test of the Python bundle parser pins to the contracts library's
  secretRef rule (a Secret on any other node type is an invalid contract).
  `FAILURE_REASON_CLASS` maps each `FailureReason` to its `FailureClass`.
- **Vocabularies, TypeScript (ui)**: `ui/src/server/generated/vocabulary.gen.ts`
  exports each type and its value list, and `NODE_TYPE_RUNTIME`, from which
  the topology decides that a node type is `unknown-external`;
  `NODE_TYPES_SUPPORTING_FULL_REFRESH`
  decides where the node page offers Full refresh.
  `NODE_TYPES_WITH_SECRET_REF`
  and `FAILURE_REASON_CLASS` are exported alongside it, and `ATTEMPT_STATUSES`
  lists the `attempt_status` values.
- Component `Config` structs do not carry stream or group fields.
  Stream and
  group names are passed to `pkg/redis.NewStreamConsumer` at the wiring site in
  `main.go`, so the constant only appears there.

## Consumer identity and throughput

`pkg/redis.NewStreamConsumer` derives a **stable per-pod consumer name**
(`<group>-<hostname>`, falling back to a time-seeded name only when the
hostname is unavailable).
Because the name is stable across restarts, a
restarted process re-attaches to its own pending-entry list (PEL) instead of
minting a fresh consumer every boot, so the consumer-group registry holds one
entry per process rather than one per boot.
A dead pod's PEL is still recovered by the
`XAUTOCLAIM` reclaim sweep (see `docs/arch/05-error-classification.md`).

Throughput within a single consumer is tuned by `WithWorkerPool(n,
aggregateKeyField)`:

- **Default `n = 1`** — strictly-serial processing.
  Every binding opts into
  parallelism deliberately.
- **`n > 1`** — each read batch is sharded across `n` lanes by a hash of the
  message's `aggregateKeyField` value (for example `run_id`).
  All messages
  for one aggregate land on the same lane, so per-aggregate ordering is
  preserved (same key → same lane → FIFO) while distinct aggregates process in
  parallel.
  A message missing that field hashes to a single stable lane, so it
  is never reordered; it just forgoes parallelism.
  The full batch completes
  before the next read, so ack-after-success and PEL semantics are unchanged.
  Sizing note: per-aggregate `SELECT … FOR UPDATE` serialization in the write
  store means `n > 1` only adds throughput across aggregates, so size `n`
  against concurrently-active aggregates rather than raw message rate.

## Notable stream payload conventions

A few streams carry a `stage` discriminator that changes how consumers process
the message.
These are documented here as cross-cutting facts; full payload
schemas live in the component dossiers.

**`release.requested:v1`** — emitted by release-controller once a release is
ready to parse: a `dbt` release emits it on transitioning from Compiling to
Parsing (`compile.completed:v1` ok path); a Python release has no compile
leg, so it emits it directly on activating from Received to Parsing.
The
payload is `{release_id, manifest_keys, image_tags, image_digests}`; `image_tags` maps each
project to the image tag its nodes run under (assembled when the release is
activated) and is always present, and `image_digests` maps each project whose
image has a digest (`sha256:<64 hex>`, named by its release) to that digest, an
object that is always present and empty when no project has one; an absent
`image_digests` reads as empty.
Each `manifest_keys` entry is
`{project, s3_uri, kind}`, with `kind` (`"dbt"` | `"python"`) explicit on
every entry — release-controller always sets it, never omits it — selecting
which of topology-controller's two parsers reads that entry's artifact: a dbt
`manifest.json` or a python project's `odcs-bundle.json`.
For a dbt entry
topology-controller also reads the `compile-extras.json` beside the manifest
(same prefix), which no field names.
topology-controller's
decoder tolerates an absent `kind` by defaulting to `"dbt"` regardless, so a
future or third-party producer that omits the field still parses.
The entry
carries the JSON as its single `payload` field, with no envelope fields beside
it.
The payload is `events.ReleaseRequested` (`pkg/events/release_requested.go`),
which renders `manifest_keys` as a list and `image_tags` and `image_digests` as
objects even when empty.
`pkg/events/testdata/release_requested_v1*.json` are golden payloads:
release-controller's Go test renders each from its input, topology-controller's
tests decode an identical copy, and a Go test fails when the two copies differ.
See `docs/arch/components/topology-controller.md` for the per-kind parse and
failure behavior.

**`release.parsed:v1`** — emitted by topology-controller once it has
resolved (or failed to resolve) a candidate release's manifests into a
topology; consumed by release-controller (group
`release-controller-release-parsed`).
The event envelope travels as
separate stream fields (`event_id`, `tenant_id`, `occurred_at`, `producer`,
`schema_version`) beside a JSON `payload`.
The stream carries no node list: the
resolved topology is a gzipped artifact in S3 (see `01-topology.md`) and the
event names it.
On success the payload is `{release_id, status: "ok",
topology_uri, topology_sha256, node_count, code_bundle_uri,
contract_bundle_uri, contract_bundle_sha256, continuo_contracts, parse_ms, contracts_ms,
contracts_by_family}`, where
`topology_uri` is the artifact's `s3://` location and `topology_sha256` the
SHA-256 of its stored bytes; `node_count` counts every node of the artifact,
the `unknown-external` nodes (a table that nodes read and no node builds) included.
`contract_bundle_uri` and `contract_bundle_sha256` name the release's contract
bundle the same way: the stored form of every dbt and Python contract, at
`tenants/default/topologies/<release_id>/contracts.json.gz`, written once (see
`docs/arch/components/topology-controller.md`, "Contract bundle").
On
failure it is `{release_id, status: "failed", failure_kind, continuo_contracts,
parse_ms, contracts_ms, detail, failed_nodes[]}`.
Both outcomes carry `continuo_contracts`, the version
of the `continuo-contracts` library topology-controller read the release's
contracts with, which release-controller stores on the run (a contract bundle
written by an earlier parse of the same release is kept, so its own
`continuo_contracts` can differ from the event's).
The contract fields decode
empty from an entry that does not carry them.
`parse_ms` and `contracts_ms` (both outcomes) are the milliseconds of the parse without its contract stages and of those stages, and `contracts_by_family` (`ok`) counts the stored bundle's contracts by family, `dbt` and `python` (its `summary.by_family`, also when another parse of the release stored the bundle first); they decode as 0 and nil from an entry that does not carry them.
`failure_kind` is one of the `parse_failure_kind` vocabulary values (declared in
`pkg/streams/contract.yaml`, generated into `pkg/domain/model` and
`topology-controller/domain/contract_vocabulary.py`) — `invalid_sql`, `unqualified_reference`,
`invalid_contract`, `invalid_artifact`, `internal` — whose declaration order is also its
precedence order.
topology-controller resolves every node before publishing
a failure: a node whose compiled SQL sqlglot rejects, or that references a
relation without a schema qualifier, and every contract, a dbt node's or a Python node's, that fails
its checks, declares an id that is not its node's unique id, or names a table it cannot list, and every seed whose declared columns and CSV header differ (`invalid_contract`), is collected
into `failed_nodes` rather than failing the release on the first one found, so one message carries every
broken node at once; `failure_kind` is then the highest-precedence kind across
that collected set.
An unreadable/empty/wrong-project manifest, contract or ODCS bundle (a bundle a
newer `continuo-contracts` wrote among them, or two contracts of one bundle with one id)
(`invalid_artifact`) or continuo's own wiring/S3 failure (`internal`) is fatal
on first sight instead, and both publish `failed_nodes: []`.
Each
`failed_nodes` entry is `{node_id, kind, project, file_path, node_type,
detail}`, and the entries are sorted by node id, file path and kind.
Every `detail` — the release-level one and each node's own — has
sqlglot's terminal escape sequences stripped before it is published, so it is
safe to store and render as plain text.
See
`docs/arch/components/topology-controller.md` and
`docs/arch/components/release-controller.md` for the full behavior.

**`validation.requested:v1`** — emitted by release-controller when a release
has nodes to validate; consumed by execution-controller (group
`execution-controller-validation-requested`).
The entry carries the release
check leg envelope (see "Release check legs" below), and the flat JSON `payload` carries
`release_id`, `mode` (`validation`), `project` and `fix` (see "Release check legs"), `candidate_schema` and every node to validate, each with
`unique_id`, `project_name`, `schema_name`, `table_name`, `node_type`,
`image_tag`, `upstream_node_ids` (the nodes of the leg it waits for: a rebuilt
node's upstreams in the leg, none for a node built from its production shape),
`candidate_artifact_uri`, `candidate_tables`, `validation_op`,
`prod_schema` and, only when set, `image_digest` (the node's from the topology
artifact) and `relation_name` (the relation the node's build writes when
it differs from `table_name`: an alias, or a versioned model's
`<name>_v<version>`).
A model or snapshot of `build_from_sql` that the project's own dbt builds (`release.Node.DbtBuildsOneTable`; `components/release-controller.md`, "Redis producer", lists the materializations) also carries `manifest_unique_id` and `original_file_path`, dbt's unique id of the node and the path of its file, and, only when the node asks for them, `memory_bytes` and `cpu_millicores`.
The payload of a fix's release check carries the fix's `source_overlay_uri` too, which the Job of each model or snapshot of `project` that the project's own dbt builds lays over the project, changed by the fix or not.
A node without `manifest_unique_id` or `original_file_path` (one of another materialization, or any one a release-controller of the previous version sends) is built by the validation runtime from its compiled SQL alone.
execution-controller names the validation Job's table
(`TABLE_NAME`) by `relation_name` when it is present, else by `table_name`.
`candidate_artifact_uri` is the `s3://` object the node's validation Job
stages: for a dbt model, snapshot or test the compiled SQL its project's
compile Job stored (`tenants/<tenant>/projects/<project>/<manifest_release_id>/compiled/<manifest_unique_id>.sql`,
as dbt wrote it, with production schema names; empty when the topology names
neither field), for a python node its validation spec
(`tenants/<tenant>/candidate-sql/<release_id>/candidate_<unique_id>.json`), for a dbt seed
the seed check file the release check's own compile Job wrote
(`tenants/<tenant>/seed-checks/<release_id>/<project>/<manifest_unique_id>.json`: its CSV
text, delimiter and declared column types), and empty for a seed of a
project the check did not compile.
`candidate_tables` (always present, `[]` when empty) lists, as
`[schema, relation]` pairs sorted and listed once, the tables of the node's
upstreams the release check builds in the candidate schema
(`release.NodesByID.CandidateTables`: each upstream's `resolved_relation_id` split at its
first dot, leaving out an unknown-external upstream, the node's own table and
an upstream the topology does not hold); the validation runtime points each
listed table of the staged SQL at the candidate schema.
See
`docs/arch/components/release-controller.md` and
`docs/arch/components/execution-controller.md`.

**Release check legs** — the four leg requests (`compile.requested:v1`,
`table.check.requested:v1`, `seed.build.requested:v1`, `validation.requested:v1`)
and the four leg results (`compile.completed:v1`, `table.check.completed:v1`,
`seed.build.completed:v1`, `validation.result:v1` of either kind) carry the
shared event envelope as separate stream fields
(`event_id` the outbox row's id, `tenant_id`, `occurred_at` the row's
`created_at`, `producer`, `schema_version` 1) beside the leg's JSON `payload`,
rendered by `pkg/events.ReleaseLegFields` (`pkg/events/release_leg.go`).
The
`tenant_id` is the tenant the leg runs for.
release-controller keeps no tenants:
its outbox row stores the request's body alone, and its relay renders every leg
request with the default tenant; execution-controller
reads the request's tenant with `pkg/events.DecodeReleaseLeg`, which refuses an
entry with no envelope, another `schema_version`, no tenant or a payload that is
not JSON (the request is dead-lettered), stores every deployment of the leg under
that tenant and publishes each of the leg's results under it.
release-controller
reads a leg result's `payload` field alone.
Each leg request names the image
the release's projects run in: `compile.requested:v1` the changed project's
`image_tag` and, when it has one, its `image_digest`; the seed-build and
validation requests `image_tags` and `image_digests` (each project whose image
has a digest), and each node its `image_tag` and, when set, its
`image_digest`.
execution-controller runs the team image of a compile Job, a seed build or an
empty run by digest when the request names one, and refuses a request
whose digest is not `sha256:` followed by 64 lowercase hex digits as permanent;
every other container of a validation Job runs continuo's own images, which no release names.
`validation.requested:v1` and `seed.build.requested:v1` carry `project`, the
releasing project (`release.ChangedProject`), whose secret roles the schema
Jobs run with; a request without it, as a release-controller of the
previous version sends during a rolling upgrade, takes the project of the
release's newest compile, and one of a release with no compile is refused as
permanent; `compile.requested:v1` names it as
`project` too.
Each node of the two carries `project_name`, the project it belongs to, whose
own login builds or copies its table in the candidate schema.
The compile, seed-build and validation requests carry `fix`, `true` for a fix's release check, which
makes the Jobs that run the fix's code sign in with the releasing project's
`warehouse_verify` role (see `components/execution-controller.md`, "Secret
roles"); a request without it is no fix's.
`table.check.requested:v1` carries `project` and `fix` too, but its Jobs run
no fix's code: each signs in with the `warehouse` role of the project whose
tables it asks about.
Each node of `validation.requested:v1` the fix changed carries
`changed_by_fix: true`: its Job runs the fix's code with that verify role, as does
the Job of every model and snapshot of `project` that the project's own dbt
builds, since dbt loads the whole project; every other node's Job runs with the
`warehouse` role of its `project_name`.
A node without it is not changed by a fix.
Each seed of `seed.build.requested:v1` the fix changed carries `changed_by_fix: true` too.
The Job of every seed of `project` lays the request's `source_overlay_uri` over the project and loads with the releasing project's verify role, and a seed of another project (one production lacks) loads with the `warehouse` role of its `project_name`.
Every validation request carries these fields: the parse leg's, the one the
table check's answer sends and the one a seed build's success sends.

**`release.promoted:v1`** — emitted by release-controller when a topology
becomes the live one: a candidate's promotion, or an announcement that moves no
release (the `announce-topology` command, which announces a supplied topology
or re-announces the live release).
It carries a
reference, never the topology.
The event envelope travels as separate stream
fields (`event_id`, `tenant_id`, `occurred_at`, `producer`, `schema_version`)
beside a JSON `payload` of `{release_id, promoted_at, promotion_seq,
topology_uri, topology_sha256, changed_node_ids, candidate_schema,
code_bundle_uri, contract_bundle_uri, contract_bundle_sha256, repo, commit_sha,
bootstrap, rebaseline}`.
`contract_bundle_uri` and `contract_bundle_sha256` name
the promoted release's contract bundle, carried through from its parse result;
both are empty on an announcement and on a release that names none.
`rebaseline` is
set only together with `bootstrap`, on a release that re-baselines
fingerprints: run-controller then records every live seed as loaded at the release's
`content_hash` and `seed_columns_hash` instead of loading it again (catalog
and execution-controller ignore it).
`topology_uri` is the S3
location of the release's immutable gzipped artifact
(`tenants/default/topologies/<release_id>/topology.json.gz`, see
`01-topology.md`) and `topology_sha256` the SHA-256 of its stored bytes;
consumers verify the bytes against it.
`promotion_seq` is a per-install,
strictly increasing number allocated by release-controller from its
`promotion_sequence` table in the transaction that records the announcement;
`event_id` is a UUIDv5 of the tenant and that seq, so each announcement has its
own id and a republished outbox row repeats it.
`changed_node_ids` is the
sorted list of nodes, other than dbt tests and `unknown-external` nodes, whose
`content_hash` differs from the previous production topology, empty for an
announcement.
Consumers order by
`promotion_seq`, never by arrival: catalog's topology group
(`catalog-release-topology`) applies a promotion only when its seq is
greater than the envelope tenant's live one, catalog's versions group
(`catalog-release-versions`) records code versions and moves a node's
`CURRENT` version only for a seq not below the node's watermark, catalog's
contracts group (`catalog-release-contracts`) reads the contract bundle,
verified against its SHA-256, records each node's contract versions only for a
seq not below the node's contract watermark (storing nothing for a node a newer
promotion reached) and rewrites the tenant's live contracts folder in object
storage, and records only its marker for a promotion with no contract bundle; an
invalid bundle, or one of another tenant or release, is dead-lettered and a
missing one retried; run-controller
(`run-controller-release-promoted`) stores the release's topology in its own Postgres
and moves its live-release pointer only when the seq is greater than the live
one, and execution-controller (`execution-controller-release-promoted`) drops the
release's `candidate_schema` when the payload names one.
catalog and run-controller
refuse, as permanent, an envelope without a `tenant_id`.
Both catalog's
topology group and run-controller verify the artifact the same way: a missing object is
retried, an object that fails the checksum or names another release is
dead-lettered, and an S3 outage pauses the consumer.
See
`docs/arch/components/catalog.md`, `docs/arch/components/run-controller.md` and
`docs/arch/components/release-controller.md`.

**`release.rejected:v1`** — **candidate-only**: emitted by release-controller for every
terminal rejection of a candidate release, regardless of which leg failed.
The
failure of a fix's release check never rides this stream, whatever caused it —
its only announcement is `release_check.finished:v1` (below).
The payload always carries
`release_id` and `reason`; every shape but `validation` also carries `error_detail`.
Every shape but `unbuildable_cross_project_upstream`, `job_size_over_maximum` and the table check's
additionally carries `repo`, `commit_sha`, `code_bundle_uri`, `failing_nodes`, and `per_node[]`
(each entry: `node_id`, `status`, `dbt_log_uri`, optional `run_results_uri`);
`unbuildable_cross_project_upstream`'s payload is the narrower `{release_id, reason, error_detail}`
alone, `job_size_over_maximum`'s is `{release_id, reason, error_detail, failing_nodes, repo,
commit_sha, code_bundle_uri}`, naming every node over the maximum, and the table check's (`production_tables_not_checked`, or `recipe_refused`
when the worker refused a table check Job's recipe, or `job_out_of_memory` when one
was killed at its memory limit) is `{release_id, stage,
reason, error_detail, repo, commit_sha, code_bundle_uri}`, naming no node.
`stage` (`parse` | `compile` | `table_check` | `seed_build` | `validation`) travels on every one of those
but `job_size_over_maximum` and `duplicate_table`, the last otherwise full-shaped.
Parse entries carry
`kind`, `detail`, `file_path`, `project`, and `node_type` in place of
`dbt_log_uri`/`run_results_uri` — the parser's own detail is inline on the
entry, so there is no log to point at.
Validation entries
additionally carry `candidate_artifact_uri` (the same URI `validation.requested:v1`
named: a dbt node's compiled SQL as its project's compile Job stored it, or
a seed's seed check file), `validation_op` (`build_from_sql`,
`build_from_columns`, `check_binds`, `check_seed`, or `build_from_prod` for an unchanged
upstream built from its production table) plus the candidate topology's
`node_type`, `file_path`, and `project` for that node; `stage` `validation`
carries `validation_failed`, or `upstream_build_from_prod_failed` when every failed node
is built from production or is a table production lacks that the check rebuilt
from its own code; seed_build entries carry
`file_path`/`project` from the same source, and the payload carries
`candidate_schema`.
Consumers must not assume `stage` is always `validation`
— every leg reuses this single stream.
The remediation classifier
(group `remediation-release-rejected`) triages the failing set;
execution-controller (group `execution-controller-release-rejected`) consumes it too, as an
idempotent candidate-schema teardown backstop, dropping `candidate_schema` when
the payload carries one and it is not already reclaimed by the
`release_check.finished:v1` or `validation.result:v1` path.
`release.promoted:v1` has the same execution-controller teardown backstop
(group `execution-controller-release-promoted`).
See `docs/arch/components/release-controller.md`
for the full per-leg payload shape.

**`release_check.finished:v1`** — emitted by release-controller for every terminal
status of every release check, of either kind: `promoted` | `rejected` | `superseded`
for a candidate release, `passed` | `failed` for a fix's release check.
The payload
is `{check_id, check_kind, outcome, project, candidate_schema, verifies_release_id,
round, try, finished_at}`; every field is always present regardless of kind — a
candidate carries an empty `verifies_release_id` and a zero `round` and `try` rather than
omitting the keys, so one consumer decodes the same shape whichever kind ended.
`candidate_schema` is always named, so the sole consumer — execution-controller
(group `execution-controller-release-check-finished`) — can drop that schema on receipt
whatever the outcome; a drop of a schema already gone (the `validation.result:v1`
teardown got there first) is a no-op.
See `docs/arch/components/release-controller.md`
and `docs/arch/components/execution-controller.md` for the full behavior.

**`round.requested:v1`** — emitted by release-controller when an
operator asks a rejected release to "try again" (`POST
/releases/{id}/retry-remediation`).
The entry carries `events.Envelope`:
`event_id` is the outbox row's id (a UUIDv5 of
`remediation-retry:<release_id>:<round>`), `tenant_id` the tenant the row is
stored under (`default`), `occurred_at` the row's creation time, `producer`
`release-controller` and `schema_version` `1`.
Its JSON `payload`
(`events.RoundRequested`, `pkg/events/round_requested.go`)
holds `release_id`, `round` (the incremented round, 2 or more) and
`rejection`: the release's own stored `release.rejected:v1` payload, which
release-controller keeps on the `releases.rejection_payload` column, carried
unchanged.
`remediation` consumes it on its own consumer group
(`remediation-round-requested`).
It decodes the entry with
`events.DecodeRoundRequested` and dead-letters as permanent an
entry that does not decode (another `schema_version`, a `round`
below 2, a `rejection` that is not a JSON object) or whose envelope names no
tenant.
It classifies the `rejection` through the same code that reads
`release.rejected:v1`, stamped with the round and stored under the envelope's
tenant, so a retry re-runs the identical per-node triage one round later.
The
request that produces this event is refused before it is ever published unless the
release is `rejected`, its stored reason carries the `reject_reason`
vocabulary's `healable` flag (`compile_failed`, `seed_build_failed`,
`validation_failed`, `duplicate_table`, `invalid_sql`, `unqualified_reference`
— every other reason, including `invalid_contract`, `invalid_artifact`, `internal_error`,
`parse_rehearsal_failed`, `artifact_upload_failed`,
`unbuildable_cross_project_upstream`, `nothing_to_validate`,
`upgrade_interrupted`, `upstream_build_from_prod_failed`,
`production_tables_not_checked`, `candidate_schema_not_created`,
`recipe_refused`, `job_out_of_memory` and `job_size_over_maximum`, is refused here as not healable), it has
a stored rejection payload at all (every reason's rejection handler stores
one regardless of whether that reason later turns out to be healable), its round is below the cap
(`MaxRounds = 3`), and agent-remediation's `ListFixes` reports
no try still in flight, proposed, or already carrying an
opening/open/merged PR for the release.
See
`docs/arch/components/release-controller.md` (`RetryRemediation`) and
`docs/arch/components/remediation.md` for the full behavior.

**`heal.triggered:v1`** — emitted by remediation **once per rejected
release per round**, carrying every failing node of that rejection
the classifier newly recorded, in a `nodes[]` array.
The release, not the
node, is the unit of remediation: one trigger becomes one remediation and at
most one fix and one pull request downstream.
The entry carries
`events.Envelope`: `event_id` is the outbox row's id (a UUIDv5 of the
trigger's `RemediationEventID`, itself derived from the release and, from
round 2, the round), `tenant_id` the tenant of the message the rejection came
from, `occurred_at` the row's creation time, `producer` `remediation` and
`schema_version` `1`, beside `payload` and `outbox_entry_id`.
remediation
stores the row's payload under its tenant (`pkg/outbox.WrapTenant`), and its
outbox publisher renders the envelope in `Render`, which also builds the
stored fields of an outbox dead letter, so a redrive keeps them.

The payload (`events.HealTriggered`, `pkg/events/heal_triggered.go`)
has release-level fields (`source`, a `remediation_source` value,
`release_id`, `round`, `repo`, `commit_sha`, `code_bundle_uri`,
`classified_at`) at the top level; each `nodes[]` entry carries its own
`category`, `error_signature`, `reason`, `error_excerpt` (the classifier's key
error line, capped at 4 KiB), `dbt_log_uri`, `candidate_artifact_uri`,
`file_path`/`project`/`node_type`, the duplicate-relation fields
(`relation_id`, `other_project`, `other_file_path`), `changed_ancestors` (each
`{node_id, file_path, project, depth}`, `depth` the ancestor's minimum
upstream hop distance from the failing node) and, on a node the classifier
judged no fix can reach, `unfixable`: `{reason, detail}`, `reason`
`classifier_infra` (an infrastructure rule matched) or
`classifier_unhealable_parse` (a parse failure of a kind not healable) and
`detail` what failed: the failure's key error line (the node's `error_excerpt`)
cleaned of credentials and email addresses, which read `[redacted:secret]`,
`[redacted:key]` or `[redacted:email]`, or the matched rule (the node's
`reason`) when the classification holds no line.
A node a fix can reach has no
`unfixable`.
The
payload stays pointer-first — the full log lives behind each node's
`dbt_log_uri` and the failing code behind `code_bundle_uri` (threaded from
`release.rejected:v1`'s top-level `code_bundle_uri`; empty for parse- and
compile-stage rejections, both of which precede the parse that produces the
bundle) — so catalog's failure-precedent case base can record the batch
without pulling the full log or code inline.
`events.DecodeHealTriggered`
reads an entry and refuses, wrapping `events.ErrMalformedEnvelope`, an
unreadable envelope, another `schema_version`, an empty `release_id`, a
`round` below 1, a `source` outside its vocabulary, a node with no
`node_id` and an `unfixable.reason` other than the two above.
`events.DecodeHealTriggeredPayload` reads a payload as a store holds it, the
`heal.triggered:v1` payload as the stream carried it, and refuses what
`events.DecodeHealTriggered` refuses in a payload, a missing or 0
`round` included.

`agent-remediation` decodes all of it: `reason`, together with `category`, is
its fallback precedent-lookup key (`GetPrecedents`) when the exact
`error_signature` has no recorded match; `code_bundle_uri` is the primary
source of the `dbt-validation` type for a failing node's real code (falling back to a
GitHub repo read only on a permanent bundle miss); and `changed_ancestors` is
what lets it group same-signature failures that descend from one changed
ancestor and repair that ancestor once — and each entry's
`file_path`/`project` are the location the REJECTED release's candidate
declares for the ancestor, which is the file the fix edits: an ancestor this
release renamed or moved still sits at its old path in the promoted graph.
It hands each `unfixable` node over with its `unfixable.reason` as code, its
`unfixable.detail` as message and no model call.
`file_path` is derived
from the dbt log for `compile` sources and threaded from the candidate
topology for `seed_build`, `validation`, and `duplicate_table`; an absent one
falls back to catalog's `GetNodeLocation` RPC.
catalog writes the batch under
the envelope's tenant, records a `:FailurePrecedent` only for the nodes with no
`unfixable`, and dead-letters, as permanent, an entry that does not decode or
whose envelope names no tenant.
See `docs/arch/components/remediation.md` for
the full payload shape.

**`remediation.handed_over:v1`** — emitted by agent-remediation once
per remediation that ends with nodes a human must fix: in the transaction
that ends the remediation, the flow's `on_give_up` output (`hand_over`) writes
one outbox row with an id derived from the remediation
(`handed_over|<remediation id>`), so the event is written once.
The entry
carries `events.Envelope` (`event_id` the row's id, `tenant_id` the
remediation's tenant, `occurred_at` the row's creation time, `producer`
`agent-remediation`, `schema_version` `1`) beside `payload` and
`outbox_entry_id`.
The payload (`events.RemediationHandedOver`,
`pkg/events/remediation_handed_over.go`) holds `remediation_id`, `release_id`,
`round`, `flow`, `tries` (the number of the last try the remediation ran, which is how many tries its round made, 0 when it
handed nodes over before any try) and `nodes[]`, each `{node_id, reason,
message, owner}`: `reason` a `handover_reason` value, `message` the node's
outcome reason cleaned of credentials and email addresses, and `owner` the
node's approver, the owner its code bundle or its ODCS contract names, left out
when the node has none.
`events.RemediationHandedOverFields` refuses a payload with an
empty `remediation_id`, `release_id` or `flow`, a `round` below 1,
negative `tries`, or a node with no `node_id` or a `reason` outside the
vocabulary, and the outbox publisher dead-letters such a row as permanent.
No
component consumes the stream: it is there for people and tools outside
continuo.

**`outbox.dead_letter:v1`** — emitted by every outbox-owning component's
`pkg/outbox.Processor` for a terminal outbox row: a permanent payload error,
or a transient error whose retry budget was exhausted.
Producers: `run-controller`,
`execution-controller`, `release-controller`, `remediation`,
`agent-remediation`, `dead-letter-controller` (for its redrive outbox).
The payload carries
`original_event_type`, `original_stream`, `original_aggregate_id`,
`failure_kind` (`permanent` | `transient_exhausted`), `error`, `attempts`,
`failed_outbox_id`.
It is an operational DLQ signal; `dead-letter-controller`
is the only consumer of it.
The publishers that append the row do not cap the
stream; the trim loop bounds it (see "Stream trimming").
See `docs/arch/05-error-classification.md` §Outbox processor resilience
for the classification and backoff mechanics.

**`consumer.dead_letter:v1`** — written by a stream consumer for a message it
gave up on: one whose handler reported a permanent error, or whose handler still
failed transiently on its fifth delivery (see
`docs/arch/05-error-classification.md` §Stream consumer resilience for how a
consumer decides).
The consumer appends the entry first and acknowledges the
original only after the append succeeded; while the append fails the original
stays pending.
The entry carries `events.Envelope`, the header of a
`consumer.dead_letter:v1` entry, as Redis fields of its own, next to one JSON
`payload` field:

| Field | Value |
|---|---|
| `event_id` | UUIDv5 of `consumer.dead_letter\|<tenant_id>\|<group>\|<stream>\|<dedup message id>` in the namespace `events.EventIDNamespace` (`2f0c5a7e-8d14-4b63-a1f9-6c3e5b2d7a40`), where the dedup message id is `ConsumerDeadLetter.DedupMessageID`: the raw entry ID when `original_key` is empty or equals the stream name, and the entry ID followed by `@` and the key otherwise. The id names the message and group, not the write, so writing a dead letter again after a failed acknowledgement repeats it. |
| `tenant_id` | the original message's `tenant_id` field, or `default` when it has none |
| `occurred_at` | when the consumer wrote the entry: UTC, with microseconds and a `Z` suffix (for example `2026-10-03T12:34:56.789012Z`) |
| `producer` | the consuming component (`run-controller`, `catalog`, `execution-controller`, `release-controller`, `remediation`, `agent-remediation`, `topology-controller`). A consumer refuses to run without a component name: Go's `Start` returns an error when `SetComponent` was not called, and Python's `Consumer` raises `ValueError` at construction. |
| `schema_version` | `1` |
| `payload` | JSON object, below |

The payload (`events.ConsumerDeadLetter`, `pkg/events/consumer_dead_letter.go`)
carries `original_stream`, `original_group`, `original_message_id`,
`original_key` (the Redis key the message was read from: consumers read only the
prefixed key, so that is the key every dead letter they write names, while a
stored dead letter may name the stream's unprefixed key, whose name is the
stream's own, or no key, and keeps the identity it was stored under),
`fields` (every field of the original message, as strings), `failure_kind` (a
`dead_letter_kind` value), `error` (the text of the error that decided it; the
Python consumer prefixes the exception type) and `delivery_count` (the pending
entry's delivery counter when the message was given up on, 1 for a permanent
error on first delivery).

`pkg/events/testdata/consumer_dead_letter_v1.json` is the golden entry whose
`original_key` is the stream's own name, and
`consumer_dead_letter_v1_prefixed_key.json` beside it the golden entry for a
message read from the prefixed key, which is what consumers write.
`topology-controller/tests/fixtures/` holds identical copies of both; the Go and
Python suites each build the entry from a fixture's input and compare it to the
fixture's fields, and a Go test fails when two copies differ, so both producers write the same fields and the same decoded
payload.
The bytes of the `payload` field can differ: Go's `json.Marshal`
escapes `<`, `>` and `&`, and Python's `json.dumps` does not.

Producers are every component that runs a stream consumer: `run-controller`,
`catalog`, `execution-controller`, `release-controller`, `remediation`,
`agent-remediation` (Go, `pkg/redis.StreamConsumer`) and `topology-controller`
(Python, `Consumer`).
agent-remediation also writes one from its outbox when
it ends a remediation as a system failure: the dead letter of the
remediation's `heal.triggered:v1` message in its group, with the
message's fields and payload as received, `failure_kind`
`transient_exhausted`, an `error` naming the remediation, its try and the step
that stopped it, and the failures of what stopped it as `delivery_count`.
The
row is stored under the remediation's tenant, with an id derived from the
remediation and the message, so each message is dead-lettered once.
A redrive
of it resumes the remediation (`docs/arch/components/agent-remediation.md`).
`dead-letter-controller` is the only consumer of the
stream.
Consumers append without a length cap; the trim loop bounds the stream
(see "Stream trimming").

**`fix.pr_closed:v1`** — emitted by agent-remediation when its
PR-outcome reconciler observes a terminal GitHub pull request state (merged,
or closed without merge) for a fix whose `pr_state` is `open`; the CAS
`open → merged | rejected` and this outbox row commit in the same transaction.
The payload is pointer-only: `fix_id`, `release_id`, `node_id`,
`resolved_node_ids` (every failing node the PR addressed, sorted; `node_id` is
that set's representative), `project`, `pr_url`, `pr_number`, `outcome`
(`merged` or `rejected`), `closed_at`, and, on a merged outcome, `edits[]`
(each `{path, target_node_id, amended, diff}` — whether a human amended that
edit before merge, and the amendment diff).
`event_id` is a deterministic SHA1
UUID derived from `(release_id, round, try, project)` — one owning-project PR of a
split fix per id, and the unsplit group's empty `project` keying its id
on `(release_id, round, try)` alone — under a namespace distinct from the
`fix.pr_opened:v1` id, so the two events never collide.
Like
`fix.pr_opened:v1` and `fix.proposed:v1`, the entry carries
`payload`, `tenant_id` and `outbox_entry_id`.
agent-remediation's outbox
publisher stamps `tenant_id` in `Render`, so an outbox dead letter's stored
fields keep it: `default` on the pull-request events, and on
`fix.proposed:v1` the tenant the row is stored under, the
remediation's.
catalog's
case-base provenance consumer (group
`catalog-fix-pr-closed-provenance`) records the resolution under that
tenant, and dead-letters, as permanent, an entry that carries none: it
stamps the `:PullRequest`'s terminal `pr_state`/`closed_at`, and for a merged
outcome draws `[:RESOLVED_BY {amended, project}]` from every resolved node's
`:FailurePrecedent` to the shared `:Fix` and `[:EDITED {path, amended, diff,
project}]` from that `:Fix` to each edit's `:Node`.
See
`docs/arch/components/agent-remediation.md` for the full payload shape.

**`table.check.requested:v1`** and **`table.check.completed:v1`** — the table
check of a release check, between release-controller and execution-controller,
which runs after the parse when the check's plan builds a table from its
production shape, and before the plan is fixed.
The request's payload is `{release_id, project, fix, projects[{project_name,
tables[{unique_id, schema_name, table_name}]}]}`: per project that owns a
buildable table above the check's rebuilt nodes, which the plan does not
rebuild (`release.TablesToCheck`), the tables that project's own `warehouse`
login is asked about.
execution-controller (group `execution-controller-table-check-requested`,
deduplicated per release) writes one `table_check` row per project, whose Job
runs the validation image's `tables_exist` op with that login.
The result's payload is `{release_id, status, per_node[{node_id, status,
dbt_log_uri?, run_results_uri?, attempt_id?, duration_ms?, tables[{schema, name, present}],
error_detail?}], recipe_refused?, job_out_of_memory?, error_detail?}`: one `per_node` entry per
project, `node_id` the project, `tables` its Job's answer in the order asked
(`[]` when the Job printed none), and, for an entry that is not `ok`, the Job's
message as `error_detail`; it names no candidate schema.
release-controller (group `release-controller-table-check-completed`) stores
the tables production lacks on the check (`release_checks.missing_production_tables`)
and plans from them, or rejects the release `production_tables_not_checked`
(not healable), or `recipe_refused` when the result says the worker refused a
Job's recipe, or `job_out_of_memory` when it says a Job was killed at its memory
limit.
See `docs/arch/components/release-controller.md` ("The table check") and
`docs/arch/components/execution-controller.md` ("The table check").

**`worker.max_job_size.told:v1`** — the maximum Job size a tenant's worker told,
from execution-controller to release-controller.
It carries the shared event envelope, whose `tenant_id` is the worker's, beside a
JSON `payload` of `{told_at, max_job_sizes}` (`pkg/events.MaxJobSizeTold`, pinned
by `TestMaxJobSizeTold_GoldenEntryRoundTrips` in `pkg/events`).
`max_job_sizes` is `{default, projects}`: `default` holds for every project, and
`projects` maps a project's name to its own, where an amount it leaves out is the
default's.
Each is an object of `memory_bytes` (bytes) and `cpu_millicores` (thousandths of a
core), an amount that is not set left out.
`told_at` is when execution-controller stored it, on its database's clock, and is
later than that of every event of the same worker before it.
execution-controller writes one each time the worker connects and each time the
setting changes, so an event can repeat the maximum of the one before.
release-controller (group `release-controller-worker-max-job-size-told`) keeps the
one with the latest `told_at` per tenant, so events may arrive in any order, and
rejects a release whose own project's nodes ask for more (`job_size_over_maximum`).

**`seed.build.requested:v1`** and **`seed.build.completed:v1`** — the seed-build
leg of a candidate release, between release-controller and execution-controller.
Each `seeds` entry of `seed.build.requested:v1` is `{unique_id, project_name,
node_type, schema_name, table_name, image_tag}`, with `image_digest` when the
seed's image has one (the seed-build Job then runs the team image by it), with
`memory_bytes` and `cpu_millicores` when the seed asks for them (as
`task.dispatch:v1` carries them), and, on a seed whose release
notice predicts a load that creates its table again and is not refused, `dependents_check`
in the shape `task.dispatch:v1` carries it; execution-controller runs it in the
seed-build pod against the seed's production relation, always in `report`
mode.
Each `per_node` entry of `seed.build.completed:v1` (`{node_id, status,
dbt_log_uri?, run_results_uri?, attempt_id?, duration_ms?}`) carries `dependents_check` with
the findings when the seed's pod ran a dependents check, in the shape
`task.status.updated:v1` carries them, and release-controller applies them to
the seed's notice.
The seeds of a fix's release check carry none.
The seed-build Job creates each seed's candidate table with no rows, and the
validation request that follows names each built seed with `validation_op`
`check_seed`.

**`validation.result:v1`** — the results of the validation leg, from
execution-controller to release-controller.
A validation result's `kind=node` row (`{kind, release_id, stage, node_id,
status, dbt_log_uri?, run_results_uri?, attempt_id?, duration_ms?, detail?,
warnings?}`) of a node that
failed carries `detail`, what the node's Job said of the failure (its result
block's message, else its last lines, else what Kubernetes or the worker said),
such as a seed check's refusal naming one CSV value, its column and its line;
the `detail` of a node stopped at its deadline starts with
`stopped at its deadline`, and that of one killed at its memory limit with the
worker's sentence; release-controller keeps it as the node's per-node
result's `detail`.
`warnings` holds the node's release check warnings, one sentence each, of a node
that passed or failed (see "The sizes of an enforced dbt contract" in
`components/execution-controller.md`); release-controller keeps them as the
node's per-node result's `warnings`, and no decision reads them.
Its `kind=complete` row (`{kind, release_id, aggregate_status, per_node,
candidate_schema}`, with the marks and the `error_detail` described below when
they apply) is written last and tells in `per_node` every node's result again, by
node id, with the fields of the node's own row but `kind`, `release_id` and
`stage`.
Each `kind=node` row is in an outbox lane of its own, so one that waits out a
retry can arrive after the `kind=complete` row: release-controller shows the
nodes' own rows while the leg runs, and ends the release check from the
`kind=complete` row alone.
A node of any leg's result whose attempt wrote its full log to the customer's
bucket carries `attempt_id`, the attempt's id in execution-controller (a
`kind=node` row, and each `per_node` entry of a leg's result); release-controller
keeps it as the node's per-node result's `attempt_id`, and the ui reads that
log through the worker by it (execution-controller's `ReadLog`).

A seed-build result, and a validation result's `kind=complete` row, of a leg
whose candidate schema execution-controller could not create carries
`candidate_schema_not_created` (`true`) and the schema Job's message as
`error_detail`, every node `skipped`; release-controller rejects it
`candidate_schema_not_created`, or `recipe_refused` when the result also says
`recipe_refused` (the worker refused the schema Job's recipe), or
`job_out_of_memory` when it says `job_out_of_memory` (the schema Job was killed
at its memory limit, so it is not tried again).
A leg result (`compile.completed:v1`, `table.check.completed:v1`,
`seed.build.completed:v1` or a validation result's `kind=complete` row) of a
leg one of whose Jobs the
worker refused (`recipe_refused`: a node's, or the schema Job that creates the
candidate schema, which is then not tried again and the result also says
`candidate_schema_not_created`) carries
`recipe_refused` (`true`) and the worker's sentence for the refused node with
the lowest id as `error_detail`, such as
`refused (unknown_secret_role): container compile names the role
warehouse_verify, which the worker's settings (WORKER_SECRET_ROLES) map to no
Secret for the project sales`; release-controller rejects the release
`recipe_refused`, which is not healable, with that sentence in its detail.
A leg result of which no Job was refused and one was killed at its memory limit
carries `job_out_of_memory` (`true`) and the worker's sentence in the same way,
such as `the compile Job of project sales was killed at its memory limit of
2Gi; an admin can raise it (worker.projectJobSizes)`; release-controller rejects
the release `job_out_of_memory`, which is not healable either, with that sentence
in its detail.
A `compile.completed:v1` node entry names the container that failed first as
`failed_container` and, when that container named why on its termination
message, the reason as `failure_reason`: `compiled_code_unwritten`, continuo-dbt
in the `compile` container could not write the compiled code archive, which
release-controller rejects `artifact_upload_failed`, not healable.

**`task.dispatch:v1`** — dispatches one attempt of one task, from `run-controller` to
execution-controller (group `execution-controller-task-dispatch`).
The event envelope
travels as separate stream fields (`event_id`, `tenant_id`, `occurred_at`,
`producer` `run-controller`, `schema_version` 1) beside a JSON `payload` of `{run_id,
task_id, attempt, known_status, schedule_name, node_key, project_name,
schema_name, table_name, node_type, operation, image_tag, image_digest, secret_ref,
job_name, timeout_seconds, memory_bytes, cpu_millicores, memory_kills, content_hash, plan_reason, dependents_check,
overrides_full_refresh_setting, release_id, task_ready_at, dispatched_at}`
(`pkg/events.TaskDispatch`, pinned by
`pkg/events/testdata/task_dispatch_v1.json`, for a seed's load with its
dependents check by `task_dispatch_v1_dependents_check.json`, for a load
that overrides the seed's full refresh setting by
`task_dispatch_v1_overrides_full_refresh_setting.json`, for a node whose
image has a digest by `task_dispatch_v1_image_digest.json`, and for a task whose
dispatch tells when it was ready by `task_dispatch_v1_node_telemetry.json`).
`image_digest` is
the node's in the run's release, omitted when the release named none:
execution-controller then runs the image by digest instead of by `image_tag`.
`operation` is the
task's own: the run's, unless a seed reload gave the task another (a seed's
`full_refresh`, a seed's `run` in a full refresh's run, a view's `run` in a full
refresh's run, a Trino materialized view's `full_refresh`).
`plan_reason` is why `run-controller` chose that operation or
added the task, omitted when empty.
`dependents_check`, omitted on every task but
a seed load that creates its table again, is `{mode, engine_family, relation, allowed,
acknowledged}` (`pkg/events.DependentsCheck`): `mode` `check` on every warehouse
(`report` is the mode of a seed-build leg's check), `engine_family` `schema_bound` or `late_binding`,
`relation` the seed's `<schema>.<table>`, `allowed` the relations of the views
the run rebuilds and `acknowledged` the objects an operator named; both lists
are always arrays, `[]` when empty.
`overrides_full_refresh_setting` is an
optional boolean, omitted when false: `true` on the load of a seed set to
`+full_refresh: false` that an operator's full refresh makes create its table
again, on any warehouse, so the team container runs continuo-dbt with its full
refresh macro (see `docs/arch/components/execution-controller.md`, "Full
refresh, seed loads, and dependent views"); execution-controller refuses it on
a node that is not a `dbt-seed` (`invalid` / `malformed_dispatch`).
Every
dispatch of a task, retries, lease grants and questions included, carries the
same `operation`, `plan_reason`, `dependents_check` and
`overrides_full_refresh_setting`.
`release_id` is the release the run runs on, `task_ready_at` when the attempt's
task was ready to be dispatched and `dispatched_at` when the attempt was
dispatched, both on `run-controller`'s clock and in UTC: execution-controller
hands them to the worker in the attempt's Run intent, for the attempt's node
telemetry, and decides nothing from them.
`task_ready_at` is omitted when the attempt has no continuo lease wait: on a task that
takes no write lease, such as a test, and on every attempt after a task's first.
A question about an attempt repeats the three as the first dispatch told them.
`attempt` is 0-based and
`run-controller`'s numbering; `known_status` is `run-controller`'s view of the attempt, a value of
the `attempt_status` vocabulary — `dispatched` until execution-controller
acknowledged it, then `queued` or `running`; `timeout_seconds` is how long the attempt's container may run once
its Job has started its pod; `memory_bytes` and `cpu_millicores` are the memory, in
bytes, and the CPU, in thousandths of a core, the node asks for its Jobs in the
run's release, each omitted when it asks for none; `memory_kills` is how many attempts of the
task before this one ended `oom_killed`, omitted when none did; `content_hash` is the node's content hash in the
run's release, omitted when run-controller holds none.
A python node's pod
receives it as `CONTENT_HASH`, and a harness that finds its image does not hash
to it fails the attempt `invalid` / `image_contract_mismatch`, which is never
retried.
No retry budget travels.
`run-controller` never
dispatches an `unknown-external` node, and execution-controller answers a dispatch that
names one with a failed report, `invalid` / `invalid_node_type`.
`run-controller`'s outbox
translator (`run-controller/adapters/postgres/outbox_publisher.go`) stores the bare
payload, beside the run's tenant, for each `TaskDispatched` a run records — at the run's creation, when a
success makes tasks ready, when a failure is retried, and when the attempt
reconcile asks about a quiet attempt — and its relay renders the envelope at
publish time from the row (`event_id` the row's id, `tenant_id` its tenant,
`occurred_at` its `created_at`).
The row's `event_type` is the stream name and its aggregate is
the run (`scheduler`), so the relay publishes a run's dispatches in the order
they were written.
`pkg/events.DecodeTaskDispatch` refuses only an entry whose
attempt cannot be named (no envelope, another `schema_version`, a `run_id` or
`task_id` that is not a UUID, a missing or negative `attempt`); every other
field reaches execution-controller as written, which records an attempt whose
fields cannot run as failed.
execution-controller refuses, as permanent, an
entry whose envelope names no tenant.

**`task.status.updated:v1`** — reports one attempt, from execution-controller
to `run-controller` (group `run-controller-task-status-updated`).
The envelope (`producer`
`execution-controller`, `schema_version` 1, `event_id` the outbox row's id,
`tenant_id` the tenant of the dispatch the attempt came from) travels beside a
JSON `payload` of `{run_id, task_id, attempt, job_name,
status, queued_at, job_created_at, pod_has_machine_at, memory_limit_bytes, pod_name, machine_name,
main_container_started_at, code_started_at, runtime_exited_at, node_telemetry,
started_at, finished_at, execution_seconds, exit_code,
failure_class, failure_reason, error_message, log_s3_key, run_results_uri,
parse_cache, parse_cache_reason, dependents_check}` (`pkg/events.TaskStatusReport`, pinned by
`pkg/events/testdata/task_status_updated_v1_{queued,running,succeeded,failed,dependents_check,dependents_drop,node_telemetry}.json`).
`dependents_check`, omitted on a report of an attempt that ran no dependents check, is
what the seed's dependents check found (`pkg/events.DependentsCheckFindings`):
`{drop_semantics, completeness, checked, dependents, drops}`, each dependant
`{schema, name, kind, owner, depth, allowed}` and each drop `{schema, name,
kind, outcome, error}`; `dependents` is always an array, and `drops`, what the
drop after a successful late-binding load did to each object an operator
acknowledged (`outcome` `dropped`, `skipped` or `failed`, `error` only on a
failure), is omitted when no drop ran.
`run-controller` stores it on the attempt (`task_attempts.dependents_check_findings`).
`status` is a value of the `attempt_status` vocabulary, `queued`, `running`,
`succeeded`, `failed` or `stopped`; a report is cumulative, carrying every fact known of
the attempt so far, with an unknown fact omitted and times in UTC.
`job_created_at` is when the attempt's Job was created and `pod_has_machine_at`
when its pod got a machine; `pod_name` and `machine_name` name the pod and the
machine it runs on.
`memory_limit_bytes` is how much memory the attempt's main container may use, as
its Job says in Kubernetes; it is told with `job_created_at`, and omitted when
the worker told none.
`run-controller` stores the five with the attempt (`attempt_telemetry`).
`main_container_started_at` is when `mask` started in the attempt's main
container, `code_started_at` when the node's runtime handed over to the node's
code, and `runtime_exited_at` when the runtime exited, as the telemetry process
in the pod told the worker; the last one is known at the attempt's end.
execution-controller writes another `queued` or `running` report
each time the worker tells it one of these eight.
`node_telemetry`, which only the report of an attempt's end carries, is what the
rest of its node telemetry adds up to (`pkg/events.NodeTelemetry`):
`{cpu_time_seconds, memory_peak_bytes, runtime_start_seconds,
warehouse_time_seconds, runtime_work_seconds, query_totals, queries}`.
`cpu_time_seconds` and `memory_peak_bytes` are the main container's, `mask`'s own
processes included.
The memory is read once a second, so a peak shorter than that can be missed, and
of an attempt that ran for less than a second most of it.
Runtime start, warehouse time and runtime work split the time from
`main_container_started_at` to `runtime_exited_at`.
Warehouse time is all the time in which at least one query waited for the
warehouse; runtime start is what is left of the time until the node's code
started, and runtime work what is left of the time after that.
`query_totals` has one `{kind, count, time_seconds, rows}` for each kind of query,
over the attempt's queries that ended, as its pod told them.
`queries` is the query list, at most the 300 slowest queries that fit the exit
record ("Telemetry port" in `components/worker.md`), in the order the node sent
them: each `{position, kind, table, sent_after_seconds, time_seconds, rows,
before_code_start, failed}`, `position` its place among all of the attempt's
queries and `sent_after_seconds` counted from `main_container_started_at`.
It holds kinds, names of tables, times and numbers, and no SQL.
A number nobody measured is omitted, so a reader never takes it for 0: the three
of the split, with the totals and the list, when nothing told the attempt's
queries ("no breakdown"), and `rows` when the warehouse reported none.
`queries` alone is omitted, beside totals that count them, when a restart of the
worker may have lost some of them.
A reader goes by the split: without it, a `code_started_at` that an earlier report
told is still there and divides nothing.
The answer to a repeated dispatch or a cancel tells the last report again without
its `queries`, since an attempt's row keeps no list a report told.
`run-controller` stores the three moments and the numbers of `node_telemetry` with
the attempt (`attempt_telemetry`), and `queries` in rows of their own
(`attempt_queries`), which it deletes after the days the install keeps query lists.
The times come from several clocks.
People read them, as an attempt's stages or a node's usual duration, and nothing
is decided by comparing two of them.
`queued_at` is execution-controller's clock.
`job_created_at` and `pod_has_machine_at` are continuo's server time, the
database's clock, which the worker turns its own into, in milliseconds.
For a moment the worker missed or saw late, Kubernetes' own time stands, which
is cut to the second; "Attempts" in `components/worker.md` says how far off it
can be.
`main_container_started_at`, `code_started_at` and `runtime_exited_at` are
continuo's server time too: the telemetry process measures how far the clock of
the pod's machine is off the worker's, and the worker turns them into its own
clock first.
`started_at` and `finished_at` are the times the kubelet of the machine the pod
ran on wrote: that machine's clock, in whole seconds.
One that Kubernetes does not give is absent, as `finished_at` is of a container
it cannot find any more, and `execution_seconds` is absent without both.
`pkg/events.DecodeTaskStatusReport` refuses, as
permanent, an unreadable envelope or another `schema_version`, a `run_id` or
`task_id` that is not a UUID, a missing or negative `attempt`, a `status` other
than those five (`dispatched` included, which only `run-controller` sends), a `failed`
report without a declared `failure_reason` or whose `failure_class` is not that
reason's class, and any other report, a `stopped` one included, that names a
failure.
A `stopped` report may carry `error_message` as a note and no
failure: execution-controller writes `worker offline since <RFC3339 time>` on an
attempt of a worker it settles stopped while the worker stays offline.
`run-controller`'s `ParseTaskStatusReport` also refuses, as permanent, an envelope
without a `tenant_id`.
`run-controller` finds a report's run by the envelope's tenant and the
`run_id`, so a report whose envelope names another tenant than its run's is
dead-lettered as permanent.
Each report row's
aggregate is the task, so a task's reports publish in the order they were
written.
`run-controller` applies a report only when it ranks higher than the attempt's
status (`dispatched` < `queued` < `running` < final), or, at equal rank on an
attempt that has not ended, to its facts alone.

**`run.cancelled:v1`** — the cancel of a run, from `run-controller` to
execution-controller (group `execution-controller-run-cancelled`).
The envelope
(`producer` `run-controller`, `schema_version` 1, `event_id` the outbox row's id,
`tenant_id` the run's tenant) travels beside a JSON `payload` of
`{run_id, cancelled_by, reason, attempts}`
(`pkg/events.RunCancelled`, pinned by
`pkg/events/testdata/run_cancelled_v1.json` and
`run_cancelled_v1_attempts.json`), each `attempts` entry `{task_id, attempt,
job_name, timeout_seconds}`, `timeout_seconds` the timeout the attempt
stored at its dispatch, left out when it stores none.
`run-controller` writes it with `attempts` empty in the transaction that
cancels the run, and again from its attempt reconcile, naming each attempt it
asked to stop that has not answered, 5 minutes after the stop was requested and
then at gaps of 10, 20, 40 and 60 minutes and every 60 after that.
The row's
`event_type` is the stream name and its aggregate the run (`scheduler`), like
the run's dispatches, so every dispatch written before the cancel publishes
before it.
execution-controller refuses, as permanent, an entry whose
envelope names no tenant.
`pkg/events.DecodeRunCancelled` refuses, as permanent, an
unreadable envelope or another `schema_version`, a `run_id` that is not a
UUID, and an attempt entry without a UUID `task_id`, a non-negative `attempt`
or a `job_name`.
execution-controller fences the run, stops every attempt of
it that it holds and every attempt named, and answers each with a `stopped`
report (or the attempt's last report, when its row has ended).

## Dead-letter streams and redrive

`consumer.dead_letter:v1` and `outbox.dead_letter:v1` are the two operational
dead-letter streams.
Both live under the `continuo:` prefix.
`dead-letter-controller` is the only consumer of both,
one group each (`dead-letter-controller-consumer-dead-letters` and
`dead-letter-controller-outbox-dead-letters`), and stores every entry in
`continuo_dead_letter`.
The trim loop keeps an entry of either stream until
`dead-letter-controller` has stored it.

**Consumer dead letter** (`consumer.dead_letter:v1`).
The fields name the
original stream, group and message id, carry the original message's fields, and
add `failure_kind`, `error` and `delivery_count`.
The stored dead letter is
unique per (stream, group, message id) and redrivable when the original fields
are present.

**Outbox dead letter** (`outbox.dead_letter:v1`).
The outbox processor writes
it in the transaction that marks the row `failed`.
The fields are
`original_event_type`, `original_stream`, `original_aggregate_id`,
`failure_kind`, `error`, `attempts`, `failed_outbox_id`, `outbox_table`,
`original_created_at` (RFC 3339 with nanoseconds) and `original_fields`: a JSON
object of the string fields the row would have published, rendered by the
component's publisher (`pkg/outbox.Renderer`; every Go component's publisher
implements it).
`original_fields` is the empty string when the publisher cannot
render the row (for example a payload that does not decode); that dead letter
is stored but not redrivable.
The stored dead letter is unique per (outbox
table, failed outbox id).

**Loop guards.**
A dead-letter row of an outbox carries the sentinel
`aggregate_type` and `event_type` `outbox_dead_letter`, and the processor never
dead-letters such a row.
`dead-letter-controller`'s own two consumers are built
without dead-lettering: a failure to store an entry leaves it pending until the
store recovers, so a dead letter never feeds the stream that is being read.
An
entry that cannot be decoded is stored as an unreadable, non-redrivable dead
letter and acknowledged, so it does not redeliver forever.

**Redrive fields.**
A redrive publishes the stored fields to the prefixed key of the original
stream (`XADD ... NOMKSTREAM`, so a stream missing from Redis fails the publish and the outbox retries it) through `dead-letter-controller`'s outbox and adds:

| Field | Meaning |
|---|---|
| `redriven_from` | The id of the dead letter the entry came from. Always present on a redrive. |
| `redrive_group` | The one consumer group the entry is addressed to: the group that failed the message. Absent when every group should receive it, as for an outbox event that was never published to any group. |
| `outbox_entry_id` | The redrive's own outbox row id, stamped at publish time so consumers deduplicate a republish. |

Every consumer routes these fields before its handler runs
(`pkg/redis.StreamConsumer` for Go components, `Consumer._dispatch` and
`adapters/redis/redrive.py` for topology-controller).
An entry whose
`redrive_group` names another group is acknowledged without reaching the
handler.
For the named group, or for an entry with no `redrive_group`, both
redrive fields are removed, so the handler sees exactly the original fields.
A pending entry that no longer has any fields (the trim loop removed it
after delivery) is acknowledged and skipped.

**What a redrive may address.**
A dead letter is redrivable only while the contract still addresses it: its stream is neither retired nor missing from `contract.yaml`, and the group a consumer or quarantine dead letter names still reads that stream.
Otherwise `dead-letter-controller` lists it with `not_redrivable_reason` and refuses its redrive; a retired stream's open dead letters stay listed until the replay horizon expires them.

**Replay horizon.**
`model.ReplayHorizon` is 30 days.
A consumer keeps its
dedup records at least that long, a dead letter can be redriven until its
original message is that old, and `dead-letter-controller` deletes older dead
letters hourly.
For a consumer dead letter the original time is the message id's
timestamp; for an outbox dead letter it is `original_created_at`.

## Stream trimming

Redis streams only shrink when something trims them.
Publishers append with an
`XADD` that sets no length cap (and `NOMKSTREAM`): this covers every component's outbox
publisher and `topology-controller`'s candidate publisher.
`dead-letter-controller` alone bounds stream length, through a trim loop.

**Schedule and lock.**
The loop runs once at startup and then every 5 minutes
(`trimmer.Interval`).
Each run takes a Postgres advisory lock
(`pg_try_advisory_lock`), so with several replicas one trims at a time; a
replica that does not get the lock skips the run.
The loop covers every stream
declared in `contract.yaml`, at its prefixed key.
A run that finishes without an error stamps
`continuo_stream_trim_last_success_timestamp_seconds`.

**Trim rule.**
The loop reads `XINFO GROUPS` for a stream and considers only the
consumer groups the contract declares for it (`streams.Groups`).
A group has
needed everything from the smaller of its oldest pending entry id and the
successor of its last-delivered id onward.
The stream is trimmed (`XTRIM MINID`)
up to the smallest such id over the contract groups present in Redis, so an
entry stays until every contract group has acknowledged it, except that no
entry older than the retention cap below is ever kept: when a group still needs
older entries, they are quarantined and the trim goes to the cap instead.
A
stream whose key does not exist is skipped.

- **A group missing from Redis** (`streams-init` has not created it, or Redis
  lost it) cannot be waited for.
  While any contract group of the stream is
  missing, the loop trims the stream to the retention cap and no further, so a
  group that starts later still finds every entry newer than the cap.
  Nothing is
  quarantined for the missing group; groups that are present are still
  quarantined for as below.
  The same holds when no contract group of the stream
  is present.
- **A group in Redis that the contract does not declare** is ignored: it never
  holds trimming back, and each run logs a warning that names it.

**Retention cap with quarantine.**
`STREAM_RETENTION` (default `72h`; the chart
publishes it on the shared ConfigMap together with `STREAM_TRIM_ENABLED`) is the age past which the loop no longer
waits for a lagging group.
Entries older than the cap that a present contract
group still needs (undelivered or pending) are first stored as dead letters,
then trimmed with the rest.
Each is a `trimmed` dead letter of `source`
`quarantine`, keyed `quarantine|<stream>|<group>|<message id>`, holding the
entry's fields and addressed to that group, so it is redrivable (see "Dead-letter
streams and redrive") and `continuo dlq list quarantine` lists it.
The cap
therefore deletes an entry from Redis but never before its payload is stored.
If
storing fails, that stream is left untrimmed for the run and the loop goes on
with the other streams.

**Budget.**
One run quarantines at most 50,000 entries per stream.
A run that
reaches the budget trims only up to the first entry it did not store, and the
next run continues from there, so a very large backlog drains over several runs
and never loses an entry unstored.

**Retired streams.**
`contract.yaml` lists under `retired_streams:` the stream
names that no component produces or consumes.
Each run `DEL`etes the prefixed key
of every retired stream that exists, by name, with no key scan, and logs a
warning when it deleted one.
The list is empty: every stream the contract
declares is live, and every stream is at `:v1`.
`dead-letter-controller` lists
an open dead letter of a retired stream, or of a stream the contract does not
declare, as not redrivable.

**Switches and bounds.**
`STREAM_TRIM_ENABLED=false` turns the loop off (the
component logs a warning at startup, and streams grow until trimmed by hand).
`dead-letter-controller` refuses to start with a `STREAM_RETENTION` that is not a
Go duration or lies outside (0, 720h): an entry quarantined at or past the 30-day
replay horizon could never be redriven.
With the trim loop on it also refuses to
start when the effective `DB_MAX_OPEN_CONNS` is below 2, because the loop holds one
connection for its advisory lock while quarantining needs another.

**Dedup records.**
A redrive inside the replay horizon is deduplicated against the
original handling only while the consumer still has its dedup record.
`run-controller`, `execution-controller` and `agent-remediation` therefore
keep their `message_processing` rows, whatever their state, at least as long as
`model.ReplayHorizon` (30 days), and longer when `RETENTION_DAYS` is longer;
`catalog` keeps its `:ProcessedMessage` markers in Neo4j for the same time.
`release-controller` and `remediation` write no dedup rows.
Each pruner also keeps
a dedup row while any row in its component outbox still references it, regardless
of that outbox row's status.

The loop's series (`continuo_stream_trimmed_entries_total`,
`continuo_stream_quarantined_total`, `continuo_stream_length`, the Redis memory
gauges and `continuo_consumer_lag` / `continuo_consumer_pending` for every
contract group) are listed in `docs/arch/metrics.md`.

## Out of scope

- Stream payload schemas — component dossiers document them; see `docs/arch/components/`.
- Per-environment overrides for stream or group names — names are code-level
  identifiers, not deployment-tunable.
