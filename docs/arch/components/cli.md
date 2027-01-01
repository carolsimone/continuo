# continuo CLI
One sentence per line, so git merges edits to different sentences.

## Purpose

`continuo` is a standalone command-line client of the system, intended primarily for an LLM chat agent to call (humans use it too).
It exposes a small set of schedule, run and model-node operations, dead-letter and precedent reads, and a self-description command, composing the public gRPC surfaces of `run-controller` (`run.v1.RunService`), `catalog`, `dead-letter-controller` and `release-controller` (`release.v1.ReleaseQuery`).

It provides:
- `schedule list` — every schedule the live release carries or that has a cron, with its cron, model count and last-run status
- `schedule set-cron <name> <cron> <timezone> [description]` — set when a schedule runs on its own: a cron (five fields as one argument, or a descriptor such as `@daily`) in an IANA timezone
- `schedule remove-cron <name>` — remove a schedule's cron, so it runs only when someone starts it
- `schedule pause <name>` / `schedule resume <name>` — stop and restart a schedule's automatic runs, keeping its cron
- `schedule run <name>` — start a new run of a schedule now
- `schedule test <name>` — run dbt tests for every tested model in a schedule now
- `schedule build <name>` — dependency-ordered `dbt build` (run + test) of a schedule now, cascade-skipping descendants of a failed node
- `schedule cancel <name> <reason>` — stop the active run of a schedule, recording why
- `schedule status <name>` — a schedule's latest run and the status of each of its tasks (the `run show` shape), with the node-lease wait of each pending task that waits for another run to finish writing its node
- `schedule runs <name>` — a schedule's completed runs, newest first
- `schedule graph <name>` — the dependency graph (nodes and edges) of a schedule, including an `unknown-external` node for each table its nodes read and no node builds and each dormant node they read (a node continuo builds that belongs to no schedule, marked `dormant`)
- `run show <run-id>` — one run and, for each of its tasks, its own operation, its plan reason (why the planner chose it, such as a seed's load reason or `rebuild: …`), the status, attempt number, failure class and reason of its latest attempt and node-lease wait
- `run graph <run-id>` — the nodes of a run and the dependencies among them, with the run's promotion sequence beside the live one
- `run attempts <run-id> [task-id]` — every attempt of a run's tasks, or of one task, with timings, exit code, error and the locations of its log and results, its stages: where its time went, with the pod and the machine it ran on, its CPU time, its memory peak with the memory limit it had, and its queries added up per kind, and what a memory kill of a task led to
- `run queries <task-id> <attempt>` — the queries one attempt sent its warehouse, or the slowest of them, each with its kind, table, time and rows and never its text
- `run cancel <run-id> <reason>` — cancel one run by id, recording why
- `run rerun <run-id>` — re-execute what did not succeed in a failed or cancelled run, on the release it ran on
- `run rebase-preview <run-id> [with-changed-upstream]` — what a rebase of a failed or cancelled run on the live release would re-execute, and the `release_id` of that live release; creates no run
- `run rebase <run-id> <release-id> [with-changed-upstream]` — restart a failed or cancelled run from its failure on the live release; `<release-id>` is the `release_id` that `run rebase-preview` printed
- `node list` — the node list, one page at a time: every node the live release builds, one that never ran included, each with its `node_type` and whether it is `dormant` (`--dormant` lists only the dormant nodes), with per-node run statistics over each node's most recent 50 runs and the task timeout the node's tasks get (`timeout_seconds`, always present: the live release's declared timeout, else the install default) with whether it is declared (`timeout_declared`, always present); resolves a bare table name into the `<project> <schema> <table>` triple every other node command takes
- `node history <project> <schema> <table>` — the recent run history of one model node, enriched with the `content_hash` each run executed (in `--human` mode, rendered as an `EXECUTED_HASH` column), the `node_type` the node had in it, the node-lease wait of a run whose task waits for another run to finish writing the node, and the `blocking_objects` of a seed task whose load stopped with `unowned_dependents`
- `node run <project> <schema> <table> [source-run-id]` — run one model node now; by default with its latest metadata, or pinned to the metadata snapshot of a past run when a run id is given
- `node test <project> <schema> <table> [source-run-id]` — run one model node's dbt tests now, with the same latest-or-earlier-release choice
- `node build <project> <schema> <table> [source-run-id]` — run and test one model node now (`dbt build`), with the same latest-or-earlier-release choice
- `node full-refresh <project> <schema> <table> [source-run-id]` — rebuild one dbt model or seed from scratch now (`dbt --full-refresh`), with the same latest-or-earlier-release choice; only a dbt model or seed accepts it.
  A seed's full refresh also rebuilds the continuo views that read it, in the same run, and the repeatable `--acknowledge <schema>.<name>` names an object outside continuo that the refresh may drop
- `node full-refresh-preview <project> <schema> <table> [source-run-id]` — what `node full-refresh` with the same arguments (and `--acknowledge`) would run: the tasks with their operations and plan reasons, the continuo views a seed's full refresh rebuilds, the nodes below that refresh only on their own schedule, and a refusal; creates no run
- `release notices <release-id>` — the seed reload notices of a candidate release: for each seed whose load the release changes, what the load does, the views it rebuilds, what refreshes on its schedule, what the warehouse holds outside continuo, and whether the load is predicted to go ahead or stop
- `release warnings <release-id>` — the release check warnings of a candidate release: what may fail a later run of a node and did not stop the release, each as a node id and one sentence
- `erase tenant <tenant-id>`, `erase attempts <task-id>/<attempt>...` and `erase precedents <release-id>/<node-id>...`, each with `--reason` and an optional `--dry-run` — failed-log erasure, an admin's command: it removes, for good, the failed-log copies continuo keeps and the failure messages and failure lines taken from them, for the whole tenant or for the named attempts or failure precedents (flow 24 of `docs/arch/03-sequence-flows.md`).
- `node versions <project> <schema> <table>` — the node's recorded code-version history, newest first; `--include-code` (default off) opts into fetching `raw_code`/`compiled_code`
- `node diff <project> <schema> <table> <from> <to>` — a server-rendered diff between two recorded versions of the node
- `node upstream-changes <project> <schema> <table>` — the node's ancestors' most recent code changes, most-recently-changed first
- `node code-units [<unit-id>] [--project <p> --schema <s> --table <t>]` — a shared-code unit's version chain, or a node's units' chains concatenated
- `node data-contract <unique_id>` — the contract a node has now, with its version and its published ODCS document as YAML
- `node data-contract-history <unique_id> [limit]` — a node's contract versions, newest first, one per promotion that changed its contract
- `node data-contract-diff <unique_id> <from> <to>` — the fields that differ between two versions of a node's contract
- `precedents --signature <sig> | --category <cat> --reason <r>` — top-level, cross-node: how a classified validation failure was rejected and fixed before, resolved-first then newest
- `describe` — a machine-readable catalog of every command, for LLM discovery

It owns no storage, constructs no Redis client, and runs no server.
It is invoked on demand and exits.

**Runtime**: Go (separate module `github.com/carolsimone/continuo/cli`, deliberately outside the parent `go.work`).

## Pure gRPC client

The CLI consumes components only through their public gRPC interfaces.
It imports no backend internal implementation — no `run-controller/*`, `catalog/*`, `pkg/*`, or any domain/service/adapter package.
Its only dependencies are cobra, grpc, protobuf, and the generated stubs of the public `.proto` contracts.

Those contracts are vendored under `cli/proto/`, and the stubs are regenerated (`make proto`) from the vendored copy, never from a component's source tree.

`make guards` fails when `cli/proto/run/v1/run.proto` or its generated stubs differ from `run-controller`'s `run.proto`.
New behavior composes public RPCs client-side rather than reaching into component internals.

`make guards` also fails when `cli/proto/catalog/v1/catalog.proto` differs from catalog's own copy, and `TestVendoredDeadLetterProtoMatchesComponent` (`cli/proto_vendor_test.go`) fails when the dead-letter copy differs from dead-letter-controller's in anything but `go_package`.
`make guards` also fails when `cli/proto/release/v1/release.proto` differs from `release-controller/proto/release/v1/release.proto` in anything but its `option go_package` line.

## Owned Storage

None.

## Configuration

| Flag | Environment variable | Purpose |
|---|---|---|
| `--endpoint` | `CONTINUO_RUN_CONTROLLER_ADDR` | gRPC address of the `run-controller` component |
| `--catalog-endpoint` | `CONTINUO_CATALOG_ADDR` | gRPC address of the `catalog` component. The catalog client dials with `grpc.MaxCallRecvMsgSize(32 MiB)`, sized to match the server's largest legitimate response (`GetNodeVersions` with `include_code=true` at the default page size), well above the gRPC library's 4 MiB default. |
| `--dead-letter-endpoint` | `CONTINUO_DEAD_LETTER_ADDR` | gRPC address of `dead-letter-controller` |
| `--release-endpoint` | `CONTINUO_RELEASE_CONTROLLER_ADDR` | gRPC address of `release-controller` (default `localhost:20056`), read by `release notices` and `release warnings`. The release client takes answers up to 32 MiB too, since the warnings of a large release are over gRPC's default of 4 MiB |
| `--execution-endpoint` | `CONTINUO_EXECUTION_CONTROLLER_ADDR` | gRPC address of `execution-controller`'s internal port (default `localhost:20058`), called by `erase` |
| `--agent-remediation-endpoint` | `CONTINUO_AGENT_REMEDIATION_ADDR` | gRPC address of `agent-remediation` (default `localhost:20054`), called by `erase` |
| `--timeout` | `CONTINUO_TIMEOUT` | gRPC deadline applied to each call |
| `--human` | — | emit human text on stderr instead of JSON on stdout |
| `--json` | — | forward-compatibility no-op; JSON is the default output |
| — | `CONTINUO_REQUEST_ID` | the request id every command that starts or cancels a run sends as `request_id`; when unset, the CLI mints one UUIDv4 per process (`client.RequestID()`, `cli/internal/client/request_id.go`), so a command the client retries repeats the id of its first try and one invocation never names two. The chat sets it per approved tool call (see `components/agent-chat.md`) |
| — | `CONTINUO_ACTOR` | initiating identity forwarded to `run-controller` on every mutating command — recorded as `cancelled_by` on `schedule cancel` and `run cancel`, as the run initiator on `schedule run`/`test`/`build`, `run rerun`, `run rebase` and `node run`/`test`/`build`/`full-refresh`, and as the schedule's `updated_by` on `schedule set-cron`, `pause` and `resume` (via the `x-continuo-user-id` gRPC metadata header; `schedule cancel` and `run cancel` carry it in the request's `cancelled_by` field); empty selects the `run-controller` component's own system identity |

## Commands and the RPC each consumes

| Command | Component | Public RPC(s) |
|---|---|---|
| `schedule list` | `run-controller` | `ListSchedules` |
| `schedule set-cron <name> <cron> <timezone> [description]` | `run-controller` | `ListSchedules` + `UpsertSchedule` (with the version it read) + `PreviewSchedule` (the words of the saved cron, best-effort) |
| `schedule remove-cron <name>` | `run-controller` | `DeleteSchedule` |
| `schedule pause <name>`, `schedule resume <name>` | `run-controller` | `ListSchedules` + `UpsertSchedule` (with the version it read) |
| `schedule run <name>` | `run-controller` | `StartRun` |
| `schedule test <name>` | `run-controller` | `StartRun` (`operation=test`) |
| `schedule build <name>` | `run-controller` | `StartRun` (`operation=build`) |
| `schedule cancel <name> <reason>` | `run-controller` | `CancelActiveRun` |
| `schedule status <name>` | `run-controller` | `ListSchedules` + `GetRun` + `ListTasks` + `ListRunAttempts` (composed client-side) |
| `schedule runs <name>` | `run-controller` | `ListRuns` |
| `run show <run-id>` | `run-controller` | `GetRun` + `ListTasks` + `ListRunAttempts` (composed client-side) |
| `run graph <run-id>` | `run-controller` | `GetRunGraph` |
| `run attempts <run-id> [task-id]` | `run-controller` | `ListRunAttempts` |
| `run queries <task-id> <attempt>` | `run-controller` | `ListAttemptQueries` |
| `run cancel <run-id> <reason>` | `run-controller` | `CancelRun` |
| `run rerun <run-id>` | `run-controller` | `StartRerun` |
| `run rebase-preview <run-id> [with-changed-upstream]` | `run-controller` | `PreviewRebase` |
| `run rebase <run-id> <release-id> [with-changed-upstream]` | `run-controller` | `StartRebase` |
| `schedule graph <name>` | `run-controller` | `GetScheduleGraph` |
| `node list [--search <table>] [--project <p>] [--operation run\|test\|build] [--dormant] [--limit <n>] [--offset <n>]` | `run-controller` | `ListNodes` (`--dormant` sends `dormant_only`) |
| `node history <project> <schema> <table>` | `run-controller` | `ListNodeTasks` |
| `node run <project> <schema> <table> [source-run-id]` | `run-controller` | `StartSingleNodeRun` (`metadata_source=latest`, or `release_of_run` + `source_run_id` when the fourth argument is given) |
| `node test <project> <schema> <table> [source-run-id]` | `run-controller` | `StartSingleNodeRun` (`operation=test`, same metadata-source mapping) |
| `node build <project> <schema> <table> [source-run-id]` | `run-controller` | `StartSingleNodeRun` (`operation=build`, same metadata-source mapping) |
| `node full-refresh <project> <schema> <table> [source-run-id] [--acknowledge <schema>.<name>]...` | `run-controller` | `StartSingleNodeRun` (`operation=full_refresh`, same metadata-source mapping, `acknowledged_dependents` from each `--acknowledge`) |
| `node full-refresh-preview <project> <schema> <table> [source-run-id] [--acknowledge <schema>.<name>]...` | `run-controller` | `PreviewSingleNodeRun` (read-only; the request `node full-refresh` sends, without a request id) |
| `release notices <release-id>` | `release-controller` | `GetReleaseNotices` (read-only; prints `{release_id, status, notices}`, each notice with `kind`, `node_id`, `project`, `engine_family`, `change`, `columns`, `load`, `rebuilds`, `refresh_on_schedule`, `warehouse`, `prediction`, `stop_reason`, `unvalidated`, every list `[]` when empty, and a `schedule` of `""` in `rebuilds` or `refresh_on_schedule` naming a dormant node; exits 2 for a missing, blank or extra id, 3 when no candidate release has the id, 5 when release-controller is unreachable, 6 otherwise; `--human` prints one line per notice on stderr) |
| `release warnings <release-id>` | `release-controller` | `GetReleaseWarnings` (read-only; prints `{release_id, status, warnings}`, each warning with `node_id` and `message`, `[]` when there is none; the exit codes of `release notices`; `--human` prints one line per warning on stderr) |
| `node versions <project> <schema> <table>` | `catalog` | `GetNodeVersions` |
| `node diff <project> <schema> <table> <from> <to>` | `catalog` | `GetNodeVersionDiff` |
| `node upstream-changes <project> <schema> <table>` | `catalog` | `GetUpstreamChanges` |
| `node code-units [<unit-id>]` | `catalog` | `GetCodeUnitVersions` |
| `node data-contract <unique_id>` | `catalog` | `GetNodeDataContract` (`include_document=true`; prints `{"contract":{unique_id, version, contract_hash, release_id, promoted_at, content_hash, is_current, same_as_version, continuo_contracts, document_yaml}}`; exits 2 for a wrong number of arguments, 3 when the node has no contract, is retired or is unknown, 5 when catalog is unreachable, 6 otherwise) |
| `node data-contract-history <unique_id> [limit]` | `catalog` | `ListNodeDataContractVersions` (`limit` a whole number from 0, default 0 for every version; prints `{"versions":[...]}`, the rows of `node data-contract` without `document_yaml`; never `not_found`: a node with no history or an unknown one gives an empty list; exits 2, 5 or 6) |
| `node data-contract-diff <unique_id> <from> <to>` | `catalog` | `GetNodeDataContractDiff` (versions of 1 or more; prints `{"changes":[{path, before_json, after_json}]}`, empty for two equal versions; exits 2 for a wrong argument, 3 when the node has no promotion for one of the versions or is unknown, 5 or 6) |
| `precedents` | `catalog` | `GetPrecedents` |
| `dlq list [source] [stream]` | `dead-letter-controller` | `ListDeadLetters` (open dead letters, newest first, at most 50; `all` or an omitted `source` matches every source; each carries `not_redrivable_reason` when it cannot be redriven, and its human line ends with `(not redrivable: <reason>)`) |
| `dlq show <id>` | `dead-letter-controller` | `GetDeadLetter` (with `not_redrivable_reason`) |
| `dlq redrive <ids> <reason>` | `dead-letter-controller` | `RedriveDeadLetters` (mutating, so the chat confirms before running it; `<ids>` is one id or several separated by commas; the reason is required; the caller's identity is sent as `x-continuo-user-id` from `CONTINUO_ACTOR`; a dead letter past the replay horizon or not redrivable exits 4, `conflict`) |
| `erase tenant <tenant-id>` | `execution-controller`, `catalog`, `release-controller`, `agent-remediation`, `run-controller` | `EraseTenant` on each component's `FailedLogErasure`: first every call with `dry_run` set, in that order, then, unless `--dry-run`, every real call in the same order; the first error stops it (mutating; prints `{dry_run, components:[{component, failed_log_copies, failure_messages, failure_lines}], total}`) |
| `erase attempts <task-id>/<attempt>...` | `execution-controller`, `run-controller` | `EraseAttempts`, the same way (each argument split at its first `/`; the attempt a whole number from 0) |
| `erase precedents <release-id>/<node-id>...` | `execution-controller`, `catalog`, `release-controller`, `agent-remediation` | `ErasePrecedents`, the same way (each argument split at its first `/`, so a node id may hold one) |
| `describe` | — | none (pure introspection of the cobra tree) |

`schedule status` has no dedicated server RPC.
It resolves the schedule name to its latest `run_id` via `ListSchedules` and then prints exactly what `run show` prints for that run.
`run show` reads the run (`GetRun`), pages through its tasks (`ListTasks`, page size 200) and pages through its attempts (`ListRunAttempts`, page size 200) to find each task's latest attempt; the composition is entirely client-side, and the components expose no combined endpoint.
The JSON is `{run, tasks}`.
`run` is `{run_id, schedule_name, kind, operation, status, failure_reason, release_id, promotion_seq, initiated_by, created_at, started_at, completed_at, last_progress_at, cancelled_at, cancelled_by, cancellation_reason}`, with timestamps in RFC3339 UTC and `failure_reason`, `release_id`, `initiated_by`, every timestamp but `created_at` and the cancel fields omitted when empty.
Each entry of `tasks` is `{node, operation, plan_reason, status, attempt, failure_class, failure_reason, wait_reason, waiting_on_run_id}`: `node` is `<project>.<schema>.<table>`, `operation` is the task's own operation (`run`, `test`, `build` or `full_refresh`, which a seed reload can make differ from the run's), `plan_reason` is why the planner chose the task (a seed's load reason, or `rebuild: …` for a view a seed's load drops; an empty string when none was recorded; in `--human` mode a task's line adds its operation when it is not `run`, and `why: <plan_reason>` when it has one), `attempt` is the 0-based number of the task's current attempt, `failure_class` and `failure_reason` are those of the task's latest attempt (empty strings when it did not fail or the task has no attempt yet), and `wait_reason` (`node_lease`) with `waiting_on_run_id` (the run whose task holds the lease; empty while no task holds it and the grant is on its way) are set for a pending task that waits for its node's write lease and are empty strings otherwise.
A task's `status` is its `task_status` value: `pending`, `dispatched` (an attempt was sent and not yet accepted), `queued` (the attempt was accepted and waits for Job capacity to run in), `running`, `stopping` (a cancel asked the task's attempt to stop, and it has not yet stopped), `succeeded`, `failed`, `cancelled` or `skipped`; its `Long` help names them all.
The run's `status` is `pending`, `running`, `cancelling` (a cancel was accepted and the run waits for its Jobs to stop), `succeeded`, `failed`, `cancelled` or `skipped`; the schedule is held while the run is `pending`, `running` or `cancelling`.
A schedule that has never run prints `{"run":null,"tasks":[]}`, and a name `schedule list` does not list is `not_found` (exit 3).

`schedule list` prints `{schedules:[{schedule_name, cron, cron_words, has_cron, paused, version, next_fire_at, description, timezone, model_count, has_active_run, last_run_id, last_run_status, last_run_at, updated_by, updated_at}]}`, one entry per schedule name the live release carries or that has a cron, ordered by name.
`cron` is empty and `version` 0 while the schedule has no cron (`has_cron` false: it runs only when someone starts it); `cron` and `version` are the fields `set-cron`, `pause` and `resume` print too.
`model_count` counts the models of the live release with the schedule's tag, so a schedule with a cron and a `model_count` of 0 records a failed run at each fire.
`cron_words`, `next_fire_at`, `description`, `last_run_at`, `updated_by` and `updated_at` are omitted when empty, and `next_fire_at` is absent while the schedule is paused.

`schedule runs <name>` prints `{runs:[{run_id, schedule_name, status, created_at, completed_at, failure_reason}], total_count}` from one `ListRuns` page: the newest completed runs (`succeeded`, `failed`, `cancelled` or `skipped`) at the server's default page size, each with its two times in UTC to the millisecond.
`total_count` counts every completed run of the schedule, so a count above the length of `runs` means older runs exist that the command does not list.
A run that has not ended is not listed (`schedule status` shows it), and a schedule with no completed run, or one that does not exist, prints `{"runs":[],"total_count":0}` with exit 0.

The `run` commands address one run by its UUID; an id that is not a UUID is a `usage` error (exit 2).
`run show` prints the same JSON as `schedule status`.
`run graph` prints `{nodes:[{project_name, schema_name, table_name, schedule_name, node_type, status, task_id, wait_reason, waiting_on_run_id, waiting_since}], edges:[{from_node_id, to_node_id}], run_promotion_seq, latest_promotion_seq}` from `GetRunGraph`: an edge points from the dependent node to its dependency, node ids are `<project>.<schema>.<table>`, and the two promotion sequences differ when a release was promoted after the run started (0 means unknown).
`run attempts` prints `{attempts:[{task_id, project_name, attempt, job_name, status, failure_class, failure_reason, exit_code, dispatched_at, queued_at, started_at, finished_at, execution_seconds, telemetry, error_message, log_s3_key, run_results_uri}], memory_notes:[{task_id, note}], total_count}`, ordered by task id and attempt number, as one page of at most 200 attempts; the optional `[task-id]` restricts it to one task, and a count above the length of `attempts` means the list is truncated.
`telemetry` is `{stages:[{stage, state, milliseconds}], whole_milliseconds, task_ready_at, job_created_at, pod_has_machine_at, main_container_started_at, code_started_at, runtime_exited_at, end_recorded_at, pod_name, machine_name, cpu_time_milliseconds, memory_peak_bytes, memory_limit_bytes, query_totals:[{kind, count, milliseconds, rows}]}`, as `run-controller` works it out ("The stages of an attempt" in `docs/arch/components/run-controller.md`): its times and the attempt's `dispatched_at` and `queued_at` carry milliseconds, `started_at` and `finished_at` are in whole seconds, a stage whose length is `unknown` has no `milliseconds`, a number that was not measured is left out, as is a memory limit nobody told, and an attempt that was refused has no `telemetry`.
With `--human` the command writes a line of the stages under each attempt, a line with its CPU time and memory peak (or `not measured`), the peak with the memory limit when it is known (`memory peak 217.0 MiB of 1 GiB`), a line with its queries per kind when it has any, and a line with its pod and machine once one is known.
The memory limit is known from the creation of the attempt's Job on.
`memory_notes` holds one note for each task of which an attempt ended `oom_killed` or `oom_killed_at_maximum`, also when a later attempt succeeded: how much memory the attempts had, and which setting to change (`memoryNote`), as in ``Try 1 was killed at 1 GiB. Try 2 ran with 2 GiB and used 1.3 GiB. Set `memory: 2Gi` on this node.``
A try is an attempt counted from 1.
A kill of one of continuo's own steps (`step_oom_killed`) has no note, since the node's memory has nothing to do with it.
The advice names, rounded down to a whole number of Mi, the limit of the attempt that succeeded, else the largest one tried; when that one was killed too, it says to set more than that.
After a kill at the maximum of its project the note names the maximum and the admin's setting: `Killed at 8 GiB, the maximum for project ml. An admin can raise it (worker.maxJobSize).`
The note knows the limit alone, so it says the same of a size an admin set above the maximum.
There is no note until the memory limit of an attempt after the first kill is known, unless no attempt goes on, for a task of which nobody told a limit (a kill at the maximum has its note then too), and for the last task of a truncated page, whose later attempts may be missing; `memory_notes` is left out when it would be empty.
With `--human` the note stands under the last attempt of its task.
The ui shows the same notes (`memoryNote` in `ui/src/client/attempt-stages/memory-note.ts`), and the tests of both read one list of cases, `cli/internal/cmd/run/testdata/memory_notes.json`.
The split of the runtime, the CPU time and the memory peak come with the attempt's end: only once an attempt has ended does a `runtime` with no split read `runtime (no breakdown)`, whether its length is known or not, and only then is the line with the CPU time there, when the attempt can have got to its runtime.
`run queries` prints `{state, queries:[{position, kind, table, sent_after_milliseconds, milliseconds, rows, before_code_start, failed}], total_count, totals:[{kind, count, milliseconds, rows}]}` from `ListAttemptQueries` ("The query list of an attempt" in `docs/arch/components/run-controller.md`): `queries` is empty in every `state` but `listed`, and a `total_count` above its length means it holds the slowest queries.
With `--human` it says how many queries it shows (`300 of 1204 queries shown: the slowest`) or why there is no list, writes a line per query, with `before the model started` on one sent before the node's code started, and ends with the queries per kind.
Its `<attempt>` counts from 0; one that is no whole number of 0 or more is a `usage` error (exit 2), and an attempt that does not exist is `not_found` (exit 3).
An unknown run lists nothing for `run graph` and `run attempts` and exits 0, where `run show` is `not_found` (exit 3).

`run cancel <run-id> <reason>` calls `CancelRun` and prints `{run}` with the run as the cancel left it: `cancelling` while an attempt is still being stopped, `cancelled` when nothing was in flight.
The reason must be non-empty.
It sends no request id and is not repeated on a transport failure, because a second cancel of a cancelling or cancelled run succeeds and changes nothing; a run that already ended `succeeded`, `failed` or `skipped` is `conflict` (exit 4), and an unknown run is `not_found` (exit 3).
The cancelling identity is taken from `CONTINUO_ACTOR`.
`run rerun <run-id>` calls `StartRerun` and prints `{run_id, schedule_name}` of the new run, which re-executes the source run's tasks that did not succeed, and their descendants, on the source run's release.
`run rebase-preview <run-id> [with-changed-upstream]` calls `PreviewRebase`, creates no run and is not refused in maintenance mode; it prints `{release_id, promotion_seq, total_nodes, will_run, failed_or_skipped, new_nodes, changed_upstream, downstream, inherited, changed_nodes:[{project_name, schema_name, table_name, downstream, last_success_seconds}]}`.
`run rebase <run-id> <release-id> [with-changed-upstream]` calls `StartRebase` with the `release_id` the preview printed as the release the caller approved, and prints `{run_id, schedule_name}` of the new run.
When the live release is no longer `<release-id>`, run-controller refuses with `FAILED_PRECONDITION` and nothing starts; the command reports `conflict` (exit 4) marked not retryable, because resending the same `release_id` is refused again, and its message tells the caller to run `run rebase-preview` again, show the new counts for approval and rebase with the new `release_id`.
`[with-changed-upstream]` is `true` or `false` (default `false`) on both rebase commands, and any other value is a `usage` error rejected before the RPC.
`run rerun`, `run rebase` and `run rebase-preview` refuse a run that is not `failed` or `cancelled`, a run that names no release, a test run and a run that leaves nothing to re-execute with `conflict` (exit 4); `run rerun` and `run rebase` also refuse a run whose schedule already has an active run.
`run cancel`, `run rerun` and `run rebase` are mutating, so the chat confirms with the user before running them; the chat's tool catalog lists `run rebase`'s `<run-id>` and `<release-id>` as required parameters and `[with-changed-upstream]` as optional.

`node list` passes each `NodeSummary` through (`task_count` is the tasks in the node's stats window, at most 50): `last_status` is the newest task's status (`succeeded`, `failed`, `running`, `stopping`, `queued`, `dispatched`, `cancelled`, `skipped` or `pending`; its `Long` help names them all), `timeout_seconds` is the timeout the node's tasks get and `timeout_declared` says whether the live release declares it (`true`) or it is the install default (`false`); both fields are always present.
`node_type` is the node's type in the live release and `dormant` is true for a node continuo builds that belongs to no schedule; both are always present.
A run started by hand executes a dormant node (`node run`), and any run whose task creates the table of a seed or of a Python node again includes it only to rebuild it, as a view or materialized view below that node; a rerun or rebase of that run rebuilds it again if the rebuild did not finish.
A node that never ran has `task_count` 0, `last_status` `""` and no `last_run_at` or measured statistics, and is listed after the nodes that ran.
The human table on stderr ends with a `DORMANT` column (`yes` or `-`).

**Schedule crons.**
`schedule set-cron`, `remove-cron`, `pause` and `resume` change only when a schedule runs on its own; which models it runs comes from their dbt tag.
All four are mutating (the chat asks the user to approve each), forward `CONTINUO_ACTOR` as the `x-continuo-user-id` header so `run-controller` records it as `updated_by`, send no request id, and exit 7 (`maintenance`) in maintenance mode.

- `set-cron <name> <cron> <timezone> [description]` takes the five cron fields as ONE argument (a cron split over several arguments, or a blank argument, is `usage`, exit 2, before any RPC).
  It reads the schedule (`ListSchedules`) and sends `UpsertSchedule` with the cron and timezone given, the listed paused flag and description (a `[description]` given replaces it) and the listed version as `expected_version` (0 for a schedule with no cron, whose save is then a first cron, saved with no version: it overwrites an edit saved between the read and the save, the last write winning).
  When that save is `ABORTED` it reads again and saves once more with what the other edit left; a second `ABORTED` is `conflict` (exit 4, "changed by <who> while this ran; run it again", `<who>` read from the list).
  A paused schedule stays paused.
  It prints `{schedule_name, cron, cron_words, timezone, description, paused, version, next_fire_times}`: `next_fire_times` the next three fires (none while paused), and `cron_words` from a best-effort `PreviewSchedule` of the saved cron, omitted when it fails.
  A name longer than 50 characters is `usage` (exit 2) with the server's message, and a cron or zone the parser refuses is `usage` with the parser's message; a first cron for a name no model of the live release has is `not_found` (exit 3), and its message adds a "did you mean" when a listed name differs only by case.
- `remove-cron <name>` sends one `DeleteSchedule` and reads nothing; it prints `{schedule_name, has_cron:false}`, and succeeds for a name with no cron.
- `pause <name>` and `resume <name>` read the schedule, find the exact name (a name not listed is `not_found`, exit 3, whose message adds a "did you mean" when a listed name differs only by case; a schedule with no cron is `not_found` too, since there is nothing to pause or resume), and send it back with its cron, timezone and description, `paused` flipped and `expected_version` the version read.
  A schedule already in the requested state is not written and prints `"changed":false`.
  An `ABORTED` is `conflict` (exit 4), naming who saved in between.
  They print `{schedule_name, paused, changed, cron, timezone, version}`, and `resume` adds `next_fire_at`.

The client retries `UpsertSchedule` and `DeleteSchedule` on a plain `UNAVAILABLE` only (not for maintenance), up to three tries with waits of 100 ms and 400 ms, and returns their `ABORTED` at once: with an `expected_version` above 0 it is a stale version, which sending the same request again cannot settle; with `expected_version` 0 (a first cron) it means other edits saved first on each of the server's three tries, which sending the request again can settle.
`PreviewSchedule`, a read, is not retried.
A version counts the edits of one stored cron: `remove-cron` followed by `set-cron` of the same name stores a new cron at version 1, so a version another caller read before the removal can match the new cron and an `expected_version` of 1 then overwrites it.

`schedule cancel <name> <reason>` requires a non-empty `reason` positional describing why the run is being stopped; a blank reason is rejected before the RPC is sent.
A successful cancel means the run is `cancelling`, not that it has stopped: it ends `cancelled` once execution-controller has stopped every Job of it, which `schedule status` shows.
A second cancel of a cancelling run succeeds and changes nothing, keeping the first cancel's time, author and reason.
Its JSON is `{run_id, schedule_name, cancelled_at}`, where `cancelled_at` is the time the command received the answer, not the time of the first cancel; a repeat of the command under the same request id answers with the run the first call cancelled; human mode writes `Cancelling run <id> for schedule '<name>'; it ends cancelled once its Jobs have stopped` to stderr.
The cancelling identity (`cancelled_by`) is sourced from the `CONTINUO_ACTOR` environment variable rather than a command argument — when it is unset or empty, the `run-controller` component records its own system identity as the canceller.

`node history` and `node run` both address a single model node by its `<project> <schema> <table>` identity triple.
`node history` requests the newest 50 tasks of that node (the page size is fixed; `run-controller` clamps it) and passes every `NodeTask` field but the task's `attempts` through to JSON under `runs` (`run_status` is the run's status, `task_status` the task's), so the caller sees the image each run used alongside its status and any error.
`run attempts <run-id> <task-id>` prints the attempts of one of these tasks.
An unknown node yields `{"runs":[]}`, not an error.

Each run's JSON carries `wait_reason`, `waiting_on_run_id` and `waiting_since` (RFC3339, as `NodeTask` carries it) while the run's pending task waits for its node's write lease: `wait_reason` is `node_lease`, `waiting_on_run_id` the run whose task holds the lease (empty while no task holds it and the grant is on its way).
The three are omitted when the task waits for nothing.

Each run's JSON carries `attempt`, the zero-based number of the task's current attempt (0 on the first try), and `failure_class` and `failure_reason`, which say why the task's latest attempt failed and are omitted while empty (an attempt that did not fail carries neither).

Each run's JSON also carries `content_hash` and `node_type` — the node's content hash and type in the release the run ran on, read by `run-controller` and returned on `ListNodeTasks` (`NodeTask.content_hash`, `NodeTask.node_type`).
So the runs from before a dbt model became a Python node keep `dbt-model`.
No second component is called, so `node history` has a single source.
Both are omitted for a run that names no release or whose release lacks the node.
Each run also carries `blocking_objects` (`NodeTask.blocking_objects`), the `<schema>.<name>` of each object outside continuo that stopped a seed task's load with `failure_reason` `unowned_dependents`, and `[]` on every other run; these are the objects to name with `node full-refresh --acknowledge`, and the chat reads them here.
Under `--human`, each line ends with an `EXECUTED_HASH` column (the first 12 characters of `content_hash`, or `-` when unavailable).

`node versions` lists a node's recorded code-version history, newest first (ordered by when each version's code was *first* promoted — a revert does not move a version's position in this list, only which row's `is_current` is set), via `GetNodeVersions`; `--limit` defaults to 20 and is clamped server-side to 200.
`--include-code` (default off) requests `raw_code`/`compiled_code`; left off, catalog never fetches those columns from Neo4j, keeping the default response well under the CLI's 32 MiB receive limit even though a single version's `compiled_code` can run to 256 KiB.
`node diff <project> <schema> <table> <from> <to>` renders a server-side diff between two of a node's recorded versions via `GetNodeVersionDiff`; `<from>` and `<to>` each address a `version_seq` — a stable per-node handle, not a chronological position, so `<from>` need not be the older version.
`node upstream-changes` lists a node's ancestors' most recent code changes, most-recently-changed first — ranked by each ancestor's *effective* last-change time, so a revert reports the actual before/after of the revert rather than the two versions' original creation order — via `GetUpstreamChanges`; results are capped server-side at the 5 most-recently-changed ancestors (enforced before any version body leaves Neo4j) with each diff independently capped at 8 KiB (contract, not a client option), `--depth` defaults to 3 hops and is rejected above 10, and `--since` (RFC3339) excludes ancestors whose effective last-change time predates it.
`node code-units` lists a shared-code unit's version chain via `GetCodeUnitVersions`, addressed by exactly one of a positional `<unit-id>` or `--project`/`--schema`/`--table` (which resolves the named node's current units first and, in one batched catalog round trip, concatenates each of their chains); supplying both or neither selector is a usage error.

The three contract commands address a node by its unique id, `<schema>.<table>` in lower case (the `schema_name` and `table_name` of a `node list` row joined by a dot and written in lower case: catalog's contract reads do not fold case, and `node list` shows a schema declared with capitals in its declared spelling), not by `<project> <schema> <table>`, and are read-only.
`node data-contract` prints the published form catalog renders: the stored contract with its counted `version` and the `provenance` custom property, without the install's `servers` list.
In every row `same_as_version` is present only on a revert (the earlier version with the same `contract_hash`), `is_current` only when true, and `release_id`, `promoted_at` and `continuo_contracts` only when the version carries them; `promoted_at` is RFC 3339 UTC.
`--human` prints one line per version or changed path on stderr.

All four code-version commands return `not_found` (exit 3) for an unknown node/unit/version and, for a known node/unit with no recorded history, an empty list rather than an error — the same degrade-to-empty contract `catalog` applies server-side.

`precedents` is the one top-level (non-`node`) command in this group: a precedent is cross-node by nature, so it is not addressed by `<project> <schema> <table>`.
It looks up how a classified failure was rejected and fixed before, via `GetPrecedents`, selected either by `--signature` (the exact classifier signature) or by `--category`/`--reason` together (both required to use that form; `--signature` wins when both are given).
Results are resolved-first, then newest, capped by `--limit` (0 selects the server default of 5, clamped server-side to a max of 20, applied before any code body is fetched).
`--include-code` additionally returns the failing candidate's raw code and the resolving version's raw code; the error excerpt and the resolution diff (a unified diff from the version a fix superseded to the version that resolved it, capped server-side at 8 KiB with a truncated flag) are always included regardless of that flag.
Giving neither `--signature` nor a complete `--category`/`--reason` pair is a `usage` error (exit 2); an unknown signature or an unseen `(category, reason)` pair is not an error — it returns an empty `precedents` list with exit 0, since "no precedent" is a valid answer.

`node run` starts a single-node run of the node.
With three arguments it calls `StartSingleNodeRun` with `metadata_source=latest`, so the run uses the node's current topology metadata.
An optional fourth positional argument, `[source-run-id]`, switches the call to `metadata_source=release_of_run` with that id as `source_run_id`: the new run reads the node from the release the source run ran on, so it reuses the image the source run executed.
The id is typically taken from `node history`.
`run-controller` validates the source run synchronously — it must exist and have included this node (`NotFound`, exit 3 `not_found`) and must already be terminal (`FailedPrecondition`, exit 4 `conflict`); a malformed id is `InvalidArgument` (exit 2 `usage`).
The client sends exactly one of the two mode combinations the server accepts, so `latest` never carries a run id and `release_of_run` always does.
A fourth argument that is present but blank (an unset shell variable passed as `"$SOURCE_RUN_ID"`) is a usage error (exit 2) rejected before any RPC: latest mode is selected only by omitting the argument, so a caller who asked for a snapshot never silently gets a run against current code.
The source-run argument is positional: `agent-chat` builds its tool schema from the positional arguments in `continuo describe` and only the flags a command marks for the chat, and rejects any value beginning with `-`.
The initiating identity is forwarded from `CONTINUO_ACTOR` as the `x-continuo-user-id` gRPC metadata header (the CLI cannot import `run-controller`'s identity package, so the header name is mirrored as a local constant).
`run-controller` plans the run in the transaction that creates it, so a run it cannot plan fails synchronously and creates no run: a node the release does not hold is `NotFound` (exit 3 `not_found`), and a source run that names no release is `FailedPrecondition` (exit 4 `conflict`).
On success the command reports acceptance, not completion: the run and the dispatch of its task are durably recorded, and the run's outcome surfaces through `node history`.

`node test` is identical to `node run` except it calls `StartSingleNodeRun` with `operation=test`, so the target runs its dbt tests (`dbt test --select <node>`) rather than being built.
It shares the optional `[source-run-id]` argument and its mode mapping, the `CONTINUO_ACTOR` identity forwarding, and the refusal and acceptance contract with `node run`.
If the node has no known, positive `test_count` — evaluated by `run-controller` in the live release, or in the source run's release in snapshot mode — the start is refused with `FailedPrecondition` (exit 4 `conflict`) and no run is created.

`schedule test` is identical to `schedule run` except it calls `StartRun` with `operation=test`: every node in the schedule with a known, positive `test_count` runs `dbt test` independently (a flat fan-out, not the schedule's normal dependency order); a node without tests gets no task, and a schedule with no tested node still creates a run, which finishes `skipped`.

`node build` is identical to `node run` except it calls `StartSingleNodeRun` with `operation=build`, so the target runs `dbt build` (materialize and test in one invocation) rather than only `dbt run` or only `dbt test`.
It shares the optional `[source-run-id]` argument and its mode mapping, the `CONTINUO_ACTOR` identity forwarding, and the acceptance-not-completion contract with `node run` and `node test`.
Unlike `node test`, a node with no dbt tests defined is still built; there is no `no_tests` skip for build.

`schedule build` is identical to `schedule run` except it calls `StartRun` with `operation=build`: the whole-schedule run uses `dbt build` in the schedule's normal dependency order (unlike `schedule test`'s flat fan-out), and cascade-skips the descendants of any node that fails, rather than fanning out independently.
As with `node build`, a node with no tests defined is still built.

`schedule run`, `test` and `build` of a name longer than 50 characters, the longest a run carries, are `usage` (exit 2) with the server's message (`InvalidArgument`), and create no run; their `Long` says so.

`node full-refresh-preview` takes the arguments and the `--acknowledge` chat flag of `node full-refresh` and calls `PreviewSingleNodeRun` with the same request, without a request id; it creates no run, is not retried, and its `Long` tells the chat to run it first and show the plan before it asks the user to approve `node full-refresh`.
It prints `{release_id, promotion_seq, operation, drop_semantics, replaces_seed_table, tasks, refresh_on_schedule, refused, refusal_code, refusal_message}`, `replaces_seed_table` being true when `drop_semantics` is `late_binding` and the response's `drops_seed_table_first` is false (Trino's seed load macro, or a run-controller older than the field), and the human steps say "Replace the table …" only then: each task with `project_name`, `schema_name`, `table_name`, `node_type`, `operation`, `plan_reason`, `rebuild_seed_key`, `overrides_full_refresh_setting` and `dependents_check_mode`, each node in `refresh_on_schedule` with `node_key`, `schedule_name` and `materialized`, both lists `[]` when empty.
A refusal of the run is a preview that succeeds (exit 0): `refused` is true, `refusal_code` is the CLI error code `node full-refresh` would exit with (`output.FromGRPC` of the refusal's gRPC code: `not_found`, `usage` or `conflict`) and `refusal_message` the server's message.
A request the server cannot parse is `usage` (exit 2).
`--human` writes the plan to stderr as the numbered steps the ui's Full refresh dialog shows, with the same wording for the load: "Replace the table …, never dropping it." when `replaces_seed_table` is true (Trino), else "Drop the table and load the CSV into a new one.", and a rebuilt view "may be stale" on a late-binding warehouse.

`node full-refresh` is identical to `node run` except it calls `StartSingleNodeRun` with `operation=full_refresh`, so the target's production table is dropped and rebuilt from scratch: the project's `full_refresh` command for a dbt model, or the project's `seed_full_refresh` command for a dbt seed — a distinct, optional command from the plain `seed` load (see `components/execution-controller.md`).
It shares the optional `[source-run-id]` argument and its mode mapping, the `CONTINUO_ACTOR` identity forwarding, and the refusal and acceptance contract with `node run`.
A seed's full refresh follows the seed reload rules (`components/run-controller.md`, "Seed reloads"): the run also rebuilds the continuo views that read the seed, which `run show` lists as tasks whose `plan_reason` starts with `rebuild:`, and on every warehouse the seed's task stops before the load with `unowned_dependents` when an object continuo does not own reads the seed and no `--acknowledge` names it; a named object is gone after the load (Postgres drops it with the table, and on Trino and DuckDB execution-controller drops it once the load has succeeded).
The repeatable `--acknowledge <schema>.<name>` sends each named object in `acknowledged_dependents`, which the server trims, lowercases and de-duplicates and which lets the load drop those objects; on anything but a seed's full refresh the server refuses it (`InvalidArgument`, exit 2 `usage`).
`node history` lists the objects a stopped load named in `blocking_objects`.
`--acknowledge` is a chat flag, so the chat can name these objects too.
A seed set to `+full_refresh: false` is fully refreshed too: the request overrides the setting for its run.
The seed's task runs the plain `seed` command (operation `run`, `plan_reason` `full refresh requested by an operator; +full_refresh: false is overridden for this run, so the table is dropped and created again`) and dbt drops and creates the table.
That task fails, never retried, with `seed_full_refresh_macro_conflict` when the project defines its own `should_full_refresh` macro, and with `seed_full_refresh_kept_table` when dbt kept the table anyway.
The command's `Long` help states both reasons.
A project whose governing command block has no `seed_full_refresh` (seed) or `full_refresh` (model) command gets an accepted run whose task fails with `seed_full_refresh_undefined` or `full_refresh_undefined` before any container starts.
Only a dbt model or a dbt seed can be full-refreshed; for a snapshot, a dbt test, or a python node `run-controller` refuses the start with `InvalidArgument` (exit 2 `usage`) and creates no run — the command itself does not check the node type.
There is no `schedule full-refresh`: a full refresh always targets exactly one node, and `StartRun` rejects `operation=full_refresh` outright with `InvalidArgument` (mapped to `usage`, exit 2).

**Request ids.**
`schedule run`/`test`/`build`, `schedule cancel`, `run rerun`, `run rebase` and `node run`/`test`/`build`/`full-refresh` send a `request_id` (`client.RequestID()`, which is `CONTINUO_REQUEST_ID` when set and otherwise one UUIDv4 for the process).
`run-controller` runs each such command once per id and answers a repeat with the same arguments with the run the first call started or cancelled (see `components/run-controller.md`, "Idempotent commands").
The dialled `run-controller` client repeats a command RPC (`StartRun`, `StartRerun`, `StartRebase`, `StartSingleNodeRun`, `CancelActiveRun`; `CancelRun` is not repeated) that failed `UNAVAILABLE`, other than for maintenance, or `ABORTED`, up to 3 tries in all (waits of 100 ms and 400 ms), sending the same request and so the same id; reads are not repeated.
The same id with other arguments is `ALREADY_EXISTS`, reported as `conflict` (exit 4) and not retryable.
The JSON keys that name a run are `run_id`, `last_run_id` and `run_status`; `has_active_run` says whether a run holds the schedule and `task_count` counts a node's tasks in its stats window.
`schedule graph` emits `{schedule_name, nodes:[{table_name, schema_name, project_name, node_type, dormant}], edges:[{from_node_id, to_node_id}]}` and carries no owner, criticality, timestamps or status.
`dormant` is always present: true for a node continuo builds that belongs to no schedule (the graph holds one only as an upstream of a node that reads it).
A run started by hand (`node run`) executes such a node, and no cron or schedule run includes it, except to rebuild it as a dormant view or materialized view below a seed or a Python node: a run whose task creates that node's table again rebuilds it, and a rerun or rebase of that run rebuilds it again if the rebuild did not finish.
It is false for every other node, an `unknown-external` one included.
A node of `node_type` `unknown-external` is a table no node builds: its `project_name` is empty, its id (in an edge) is `.<schema>.<table>`, nothing runs it, and the `node` commands, which take a project, cannot address it (`run-controller` refuses an empty project as `INVALID_ARGUMENT`, which the CLI reports as `usage`, exit 2).
`run graph` lists tasks only, so it never lists an unknown-external node.

## Output contract

The CLI is LLM-first: on success it emits a single JSON object to **stdout**.
Under `--human` it emits a compact human-readable summary to **stderr** instead, leaving stdout empty.

Errors are emitted as a structured JSON envelope (to stdout, or to stderr under `--human`) and mapped to a fixed exit code by error code:

| Error code | Exit code | Meaning |
|---|---|---|
| `usage` | 2 | argument/flag problem detected before the RPC, or `InvalidArgument` from the server |
| `not_found` | 3 | the named schedule, node or source run does not exist (a schedule exists when a model of the live release carries its tag or it has a cron), the release the run would read does not hold the node, or a first cron names a schedule no model of the live release has (`NotFound`); `pause` and `resume` of a schedule with no cron |
| `conflict` | 4 | a run is already active for the schedule (schedule run), `run-controller` refused the run's selection (a schedule with no node in the live release, a `test` of a node without data tests, a source run that has not finished or names no release), or the schedule has no pending, running or cancelling run to cancel / the run ended before the cancel reached it (cancel), or the live release is not the `release_id` given to `run rebase`, or the run is not `failed` or `cancelled` (rerun, rebase) or has ended `succeeded`, `failed` or `skipped` (`run cancel`), or another edit saved the schedule while `set-cron`, `pause` or `resume` ran (`FailedPrecondition` / `AlreadyExists` / `Aborted`); `AlreadyExists` means a request id was reused with other arguments, and `Aborted` that concurrent repeats of one request id kept rolling back (a run command) or that the schedule is not at the version read (a schedule edit) |
| `unavailable` | 5 | the target component is unreachable (`Unavailable` / `DeadlineExceeded`) |
| `internal` | 6 | unexpected server error (`Internal` / `Unknown`) |
| `maintenance` | 7 | continuo is in maintenance mode and refused the command's new work; not retryable until maintenance is turned off |

A successful command exits `0`.
The error envelope carries `code`, `message`, and a `retryable` flag; `unavailable` is marked retryable; `conflict` is retryable except when it reports a request id reused with other arguments (`AlreadyExists`) or a `run rebase` whose `release_id` is no longer the live release, which resending cannot fix; `maintenance` is not.

**Maintenance refusals.**
`run-controller` and `dead-letter-controller` refuse new work in maintenance mode with gRPC `UNAVAILABLE`, the message `continuo is in maintenance mode: new work is not accepted until it is turned off` and the trailer `continuo-maintenance: true` (see `docs/arch/04-component-ownership.md`, "Maintenance Mode Convention").
A unary client interceptor on the `run-controller` and `dead-letter-controller` clients reads that trailer and reports the refusal as the `maintenance` code instead of `unavailable`, which is what separates a deliberate refusal from an unreachable component.
The mutating commands (`schedule run`/`test`/`build`, `schedule set-cron`/`remove-cron`/`pause`/`resume`, `run rerun`, `run rebase`, `node run`/`test`/`build`/`full-refresh`, `dlq redrive`) document exit 7 in their `exit_codes` annotation; `schedule cancel`, `run cancel`, `run rebase-preview` and the read commands are not refused. gRPC status codes are translated to this vocabulary in one place so no command imports `google.golang.org/grpc/codes` directly.

## Self-description

`continuo describe` serializes the cobra command tree into a machine-readable catalog so an LLM can discover the entire surface in one call.
For each runnable command it emits the path, `short`, `long`, positional `args`, `flags` (name, shorthand, usage, default — including inherited global flags), `examples`, and the `output_schema` / `exit_codes` annotations.
A flag carries `"chat": true` when its command lists it in the `chat_flags` annotation (comma-separated flag names), which marks the flags the chat may set; only a command's own flags can be chat flags, and `--acknowledge` of `node full-refresh` and `node full-refresh-preview` is the only one.
A flag that may be given more than once (a string array or slice) carries `"repeated": true`.
A command carries `"mutating": true` when its `mutating` annotation is `"true"`, and `"not_for_chat": true` when its `not_for_chat` annotation is: the chat makes no tool of such a command.
The three `erase` commands are the only ones with this second mark, which a test holds.
Each of these marks is omitted when false.
A test fails a `chat_flags` name that is blank or is not a string or string-array flag of its own command (a string slice would split one approved name on its commas).
Another test fails an argument of a command without the `not_for_chat` mark that is not one `<name>`, `[name]` or `[<name>]` with a name the chat can give a tool parameter (`components/agent-chat.md`, "Tool Execution").

The catalog is derived from the command tree, not hand-maintained: a new command appears automatically.
Cobra's auto-generated `help` and `completion` commands and any hidden commands are excluded.
A test enforces that every first-class command carries a non-empty `Long` and at least one `Example`, and that each declared `output_schema` matches the JSON the command actually emits.
`agent-chat`'s tests read a copy of what `continuo describe` prints, `agent-chat/adapters/cliexec/testdata/describe.json`, which `make -C cli describe-copy` writes; `TestAgentChatsCopyOfDescribeIsWhatTheCLIPrints` in `cli/internal/cmd` fails when the two differ.
The `output_schema` of `schedule status` and `run show` spell out the fields of `run` and of each element of `tasks`, and that of `node history` the fields of each element of `runs`, the node-lease wait fields and `blocking_objects` included.

## Inbound Interfaces

None.
The CLI runs no server and consumes no Redis streams.

## Outbound gRPC calls

| Component | Methods used |
|---|---|
| `run-controller` | `ListSchedules`, `GetScheduleGraph`, `GetRun`, `ListRuns`, `GetRunGraph`, `ListRunAttempts`, `ListAttemptQueries`, `ListTasks`, `CancelRun`, `StartRerun`, `PreviewRebase`, `StartRebase`, `StartRun` (`operation` in `{"", "test", "build"}`), `CancelActiveRun`, `UpsertSchedule`, `DeleteSchedule`, `PreviewSchedule`, `ListNodes`, `ListNodeTasks`, `StartSingleNodeRun` (`operation` in `{"", "test", "build", "full_refresh"}`); `EraseTenant`, `EraseAttempts` (`run.v1.FailedLogErasure`) |
| `catalog` | `GetNodeVersions`, `GetNodeVersionDiff`, `GetUpstreamChanges`, `GetCodeUnitVersions`, `GetPrecedents`, `GetNodeDataContract`, `ListNodeDataContractVersions`, `GetNodeDataContractDiff`; `EraseTenant`, `ErasePrecedents` (`catalog.v1.FailedLogErasure`) |
| `release-controller` | `GetReleaseNotices`, `GetReleaseWarnings` (`release.v1.ReleaseQuery`); `EraseTenant`, `ErasePrecedents` (`release.v1.FailedLogErasure`) |
| `execution-controller` | `EraseTenant`, `EraseAttempts`, `ErasePrecedents` (`execution.v1.FailedLogErasure`, the internal port) |
| `agent-remediation` | `EraseTenant`, `ErasePrecedents` (`remediation.v1.FailedLogErasure`) |
