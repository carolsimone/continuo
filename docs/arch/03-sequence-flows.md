# Sequence Flows
One sentence per line, so git merges edits to different sentences.

## 1. Schedule Startup

Every run is planned by `run-controller` in the transaction that creates it.
The entry points are the cron fire (kind `cron`), gRPC `StartRun` (kind `manual`, with a `request_id`), `StartRerun` (Flow 4), `StartRebase` (Flow 10), `StartSingleNodeRun` (Flow 9) and the seed reconcile (Flow 11, Phase 7).
Each goes through one `runstart.Planner` method (`Schedule`, `Rerun`, `Rebase`, `SingleNode`, `Seeds`), which reads the slice of a stored release (`topology_nodes`, `topology_edges`) its `run-controller/domain/runplan` selector needs and returns a `Selection{Stamp, Graph, Plan}`; `Planner.Start` then stores the run's tasks, adds attempt 0 of each ready task that takes its node's write lease (Flow 9a) to `task_attempts` and writes its `task.dispatch:v1` to `run_controller_outbox`.
The run row, its tasks, their first attempts and their dispatches commit together or not at all.

```mermaid
sequenceDiagram
  participant Cron as run-controller cron
  participant ST as run-controller
  participant PG as run-controller Postgres
  participant R as Redis
  participant EC as execution-controller

  Cron->>ST: cronloop Pass(now) — ListDue: the due rows of schedules that are not paused, of every tenant, oldest next fire first, up to 100, no lock kept
  ST->>PG: begin transaction (one per due schedule, bounded by 30 s, under the row's tenant)
  Note over ST,PG: LoadForUpdate — lock the schedule's row<br/>Schedule.Due(now) → the latest due slot and the number of older slots it leaves unfired<br/>maintenance mode → the slot is consumed with no run (skipped_maintenance)<br/>StartRunHandler.HandleCronFire — the row authorises the fire, EnsureNoActiveRun (an active run → skipped_active, no run written)
  Note over ST,PG: Planner.Schedule — LiveStamp: topology advisory lock, read live_release (release_id, promotion_seq)<br/>ScheduleGraph: the schedule's nodes in that release, their one-hop dbt-seed upstreams, the edges among them (an unknown-external node and a dormant node have no schedule and are no seed, so neither is in this graph)<br/>runplan.WholeSchedule{Operation}.Select → Plan{Tasks, Ready}<br/>withReloads (every operation but test, a seed task to load or a Python node that replaces its table): ViewClosure reads the views below each such node, whatever their schedule<br/>a task that creates its table again adds each view and materialized view below it, a dormant one included, as a rebuild task (Flow 14)
  alt selection refused — ErrEmptySelection (no live release, or no node of the schedule in it), ErrInvalidNodeType, ErrNoTests (operation=test)
    Note over ST,PG: NewPendingRun + SaveRun — runs INSERT stamped with the live release and scheduled_for = the slot<br/>Run.MarkDispatchTerminal → status=skipped (ErrNoTests) or status=failed with failure_reason empty_selection / invalid_node_type, refusal logged at WARN<br/>no task rows, no outbox row
  else selection planned
    Note over ST,PG: NewPendingRun + SaveRun — runs INSERT, kind=cron, initiated by system, operation run, release_id + promotion_seq, scheduled_for = the slot<br/>ON CONFLICT on uq_runs_scheduled_for: a slot that already has its run inserts nothing, and the fire goes on to move the next fire<br/>Planner.Start → Run.Start: one tasks row per planned task (task_id = TaskIDFor(tenant, run, node_key),<br/>node_key, job_name, image_tag, operation, max_retries = TASK_MAX_RETRIES), all in one COPY<br/>a run that writes its nodes (every operation but test): each ready task claims its node's write lease, in node-key order<br/>a task that gets none stays pending, waiting, with no attempt and no dispatch (Flow 9a)<br/>each other ready task made dispatched with dispatched_at, attempt 0 of each added to task_attempts<br/>(one INSERT … SELECT FROM unnest, status dispatched, first check due 5 min after the dispatch, on run-controller's clock)<br/>each recorded as TaskDispatched, in key order, with its node's timeout (declared, else TASK_TIMEOUT_SECONDS)<br/>runs: planned_at, total_task_count, status=RUNNING, started_at, last_progress_at<br/>run_controller_outbox: one task.dispatch:v1 row (pkg/events.TaskDispatch, attempt 0, known_status dispatched) per task dispatched, written by pkg/outbox.CreateAll in one statement
  end
  Note over ST,PG: Schedule.Fired(slot) → next_fire_at moves to the first slot after it<br/>Save at the row's own version, which a fire keeps
  ST->>PG: commit
  Note over ST: after the commit — continuo_cron_fires_total{outcome} +1, {outcome="missed"} + the older slots, both logged<br/>a fire that failed or ran out of its 30 s rolled back instead: the pass counts {outcome="failed"} +1 (not when shutdown ended it), and its slot stays due
  ST->>R: publish task.dispatch:v1 per task dispatched (pkg/outbox.Processor renders the envelope, event_id = the outbox row id. Every dispatch of a run shares the run as aggregate, so they publish in the order written)

  R->>EC: consume task.dispatch:v1 (execution-controller-task-dispatch)
  Note over EC: TaskDispatchHandler, one transaction — no row of (task_id, attempt 0), no later attempt, the dispatch can run,<br/>no Job of it, known_status dispatched → CreateAttempt: deployments row (pending) + its queued report (execution_outbox, kept as last_report)<br/>the dispatcher is woken (pg_notify on deployments)
  EC->>R: publish task.status.updated:v1 (queued)
  R->>ST: consume task.status.updated:v1 (run-controller-task-status-updated)
  Note over ST: AttemptReportHandler → Run.RecordAttemptReport: attempt 0 dispatched → queued (next check in 30 min), task queued, progress clock stamped
  Note over EC: deployer.Dispatcher claim — lock admission_capacity, count the Job capacity each tenant holds,<br/>mark due rows reserved within MAX_CONCURRENT_JOBS and each tenant's Job capacity, tenants in turn, commit (pending → reserved)
  Note over EC: launch, one transaction per row — handed to the tenant's worker (Flow 17): the recipe of its Job, labelled task-id and attempt,<br/>TASK_ATTEMPT in the pod env, the pod's activeDeadlineSeconds = start timeout + timeout_seconds, the Job's = machine timeout + that,<br/>written in a Run intent<br/>reserved → starting (the launch writes no outbox row)
  Note over EC: the worker creates the Job and tells when it did and when its pod got a machine:<br/>each kept in the row's facts + another queued report, one transaction each (Flow 17)<br/>then it tells when the main container has started: starting → running + the running report, one transaction
  EC->>R: publish task.status.updated:v1 (running)
  R->>ST: consume task.status.updated:v1
  Note over ST: Run.RecordAttemptReport: attempt 0 queued → running (next check in 30 min), task running, progress clock stamped
  Note over EC: once no pod of the attempt can run again: the worker delivers its log, stored in S3, then its exit record,<br/>stored in one transaction — facts and outcome recorded on the row, running → done, capacity released,<br/>dispatcher woken, the final report written (Flow 2, Flow 3)
```

Step by step, for a planned run:

1. A pass of the cron loop finds the schedule due and fires it in a transaction of its own, which locks the schedule's row and reads its latest due slot; `StartRunHandler.HandleCronFire` checks the active-run guard.
   (`StartRun` instead runs `StartInTransaction` in the transaction of `commands.Once`, which refuses a schedule name longer than 50 characters, the longest a run carries, with `INVALID_ARGUMENT` before it reads any schedule or the topology, then takes the topology lock and checks that a model of the live release carries the schedule's tag or the schedule has a row in `schedules`, then the active-run guard.)
2. `Planner.Schedule` takes the topology lock, reads the live release and the schedule's graph in it, and `runplan.WholeSchedule` chooses the tasks and the ready ones.
   `Planner.withReloads` then plans the views below the tables the run creates again (every operation but `test`): `TopologyRepository.ViewClosure` reads the views, materialized views and ephemeral nodes below each seed and each Python node that replaces its table, whatever their schedule, and a task that creates its table again adds each view and materialized view among them, a dormant one included, as a rebuild task that waits for it (Flow 14).
3. `Run.Start` stores every task with the install's retry budget.
   On a run that writes its nodes each ready task claims its node's write lease, and one that gets none stays `pending` and waits (Flow 9a).
   `Run.Start` makes each other ready task `dispatched`, adds its attempt 0 (`dispatched`, first check due in 5 minutes) and records its `TaskDispatched`; the run becomes `running` with `planned_at` set, and one `task.dispatch:v1` row per task dispatched goes to `run_controller_outbox`.
   The transaction commits.
4. The relay publishes each dispatch, rendered under the shared envelope.
5. execution-controller accepts attempt 0 of each task once: a `pending` deployment row and a `queued` report, in one transaction.
6. `run-controller` applies the `queued` report: the attempt and the task become `queued`.
7. The dispatcher claims Job capacity for the row and hands the attempt to the tenant's worker (Flow 17): the recipe of its Job — labelled with the task and the attempt, `TASK_ATTEMPT` in the pod, a machine timeout for its wait for a machine, and, from the moment the pod has one, the start timeout plus the dispatch's `timeout_seconds` as the pod's `activeDeadlineSeconds` — goes into a Run intent, and the row becomes `starting`.
8. The worker creates the Job and tells when it did, when its pod got a machine and when its main container started: each writes another report in the transaction that keeps it, `queued` until the main container's start, which makes the row `running`.
9. `run-controller` applies each report: the first `running` one makes the attempt and the task `running`, and one of the status the attempt has already moves nothing but its facts and its next check.
   The attempt then ends as in Flow 2 (success) or Flow 3 (failure).

For a cron fire, the same transaction moves the schedule's `next_fire_at` to the slot after the one fired and saves the row at its own version, so the run of the slot (`runs.scheduled_for`) and the next fire commit together.
Only the latest due slot fires: a schedule whose slots came due while `run-controller` was down fires the latest once, late, and counts the older ones as `missed` (at most 1000 per fire).
A slot that already has its run (a second pass, a second replica, a restart) writes no second run, and an active run of the schedule or maintenance mode consumes the slot with no run, which is not caught up later.
A fire that does not end within 30 seconds, fails, or meets a run another caller started at that moment rolls back and leaves its slot due for a later pass; a row whose stored cron does not parse is left out of every pass and logged.

> Because the tasks and their attempts commit with the dispatches, every `task.dispatch:v1` names a task and an attempt `run-controller` already holds.
> A `task.status.updated:v1` report for a run `run-controller` never created under the tenant of the report's envelope (`postgres.ErrNotFound` from the run's lock, which a run of another tenant returns too), for a task the run it names does not hold (`run.ErrTaskNotHeld`, including a task another run holds) or for an attempt `run-controller` never dispatched (`run.ErrAttemptNotIssued`) never becomes valid; the stream binding wraps each in `pkg/events.ErrPermanent`, so the consumer dead-letters it at once instead of retrying it.

> The `task.dispatch:v1` payload carries the run (`run_id`, `schedule_name`), the task and its attempt (`task_id`, `attempt`, `known_status`, `job_name`), the node as the run's release holds it (`node_key`, `project_name`, `schema_name`, `table_name`, `node_type`, `image_tag`, `image_digest` when the release named one, `secret_ref`), the run's `operation`, the attempt's `timeout_seconds`, and, for the attempt's node telemetry, the run's `release_id`, `task_ready_at` when the attempt has a continuo lease wait, and `dispatched_at`.
> No retry budget travels: `run-controller` decides every retry.

> `StartRun` carries `operation` (`""` \| `"run"` \| `"test"` \| `"build"`); a single-node-only operation (`full_refresh`) is refused with `InvalidArgument` before any transaction opens.
> The cron fire always passes `run`.
> `runplan.WholeSchedule` branches on the operation:
>
> - `operation=test`: a flat fan-out — one task per node of the schedule's graph whose `test_count` is known and positive, every one ready at creation, none waiting on another, each dispatching `dbt test --select <node>`.
>   A node whose count is zero or unknown is left out.
>   When no node is left, the selector returns `ErrNoTests`, and the run is recorded `skipped` — for the cron fire and `StartRun` alike — since a schedule with no confirmable tests is a benign outcome.
> - `operation=build` (and the default `""`/`"run"`): the tasks wait on one another along the graph's edges.
>   A task is ready at creation when no upstream of it in the graph is a pending task of the plan; each success dispatches the tasks it makes ready (Flow 2) and a failure on the last allowed attempt skips the pending tasks below it (Flow 3).
>   No node is dropped for `test_count == 0`: `dbt build --select <node>` both materializes and tests every node in the topology.
>
> An empty graph is `ErrEmptySelection` whatever the operation.
> A run's `operation` is stored on its `runs` row and on each of its tasks, inherited by every derived run (rerun/rebase), and carried on every `task.dispatch:v1` dispatch, so re-running or rebasing a build stays a build, and every attempt of a task runs the same verb.

### A cron edit wakes the cron loop

```mermaid
sequenceDiagram
  participant U as ui / continuo CLI
  participant ST as run-controller (gRPC)
  participant PG as run-controller Postgres
  participant CL as run-controller cron loop

  U->>ST: UpsertSchedule(schedule_name, cron, timezone, description, paused, expected_version) — no request_id
  Note over ST: schedules.Service.Upsert — a name longer than 50 characters → INVALID_ARGUMENT<br/>CronParser.Parse(cron, timezone) (refused → INVALID_ARGUMENT, the parser's message)<br/>Get the row — expected_version above 0 and not the row's → ABORTED<br/>no row → SchedulePolicy.EnsureNameCarried (no model of the live release with the tag → NOT_FOUND)<br/>schedule.New / Replace / ReplaceUnreadable — version + 1, updated_by = the caller, next_fire_at counted from now (none while paused)
  ST->>PG: Save at the version read — UPDATE … WHERE version = it, or INSERT … ON CONFLICT DO NOTHING for a first cron (autocommit)
  Note over ST,PG: saved over by another edit first → expected_version 0: read again and save over it, up to three tries — above 0: ABORTED
  PG-->>CL: pg_notify('schedules') once the statement commits (statement trigger schedules_changed)
  ST-->>U: the schedule as saved + its next three fires
  CL->>PG: Pass(now) — nothing due, EarliestFireAfter(now) → the new next_fire_at
  Note over CL: sleeps until that instant, at most 60 s, or until the next notification
  CL->>PG: the pass at the slot fires it as above
```

An edit takes no topology lock and holds the schedule's row only for its one statement: a save of a row a fire has locked waits for that fire to commit, and since a fire keeps the version, the save then finds the version it read.
`DeleteSchedule` removes the row, and its notification makes the loop drop the schedule's next fire; a run of it in progress goes on.

### Run-creation refusals

A selection that cannot make a valid run is refused by its `runplan` selector (or by `runstart.ErrSourceHasNoRelease` for a source run that names no release, or a source task that names no node) before anything is written.
What the refusal becomes depends on the entry point:

| Entry point | Refusal outcome |
|---|---|
| Cron fire (kind `cron`) | A run is still recorded with no tasks, stamped with its slot and finished `failed` with `failure_reason` `empty_selection` or `invalid_node_type`; the refusal is logged at WARN and counted under that outcome. A schedule that has a cron and no model in the live release ends so at every fire. An already-active schedule consumes the slot with no run (`skipped_active`). |
| `StartRun` | `ErrNoTests` records a `skipped` run, as for cron. Every other refusal rolls the transaction back and no run exists and no `command_requests` record is stored (the same `request_id` may be sent again); the RPC answers the refusal's status. An already-active schedule answers `FailedPrecondition`. |
| `StartRerun`, `StartRebase`, `StartSingleNodeRun` | Every refusal rolls the transaction back, stores no request record and no run exists; the RPC answers the refusal's status. A rebase whose `expected_release_id` is not the live release is refused the same way (`FailedPrecondition`, `the live release changed; preview again`). |

`Server.commandError` (`run-controller/internal/grpc/runservice/commands.go`) maps a refusal to the RPC's status:

| Refusal | gRPC status | ui HTTP status |
|---|---|---|
| `runplan.ErrTargetNotFound` | `NotFound` | 404 |
| `runplan.ErrFullRefreshUnsupported`, `ErrExternalNode` (a run of an `unknown-external` node, a table that nodes read and no node builds) | `InvalidArgument` | 400 |
| `runplan.ErrEmptySelection`, `ErrNoTests`, `ErrRerunOfTestUnsupported`, `ErrInvalidNodeType`, `ErrNothingToRerun`, `runstart.ErrSourceHasNoRelease` | `FailedPrecondition` | 409 |

`commandError` also answers `AlreadyExists` for a `request_id` reused with other parameters and `Aborted` for a claim lost to concurrent repeats that kept rolling back (see "Command request ids").
The ui maps the codes through `grpcToHttpStatus` (`ui/src/server/routes/grpc-status.ts`): `NotFound` 404, `InvalidArgument` 400, `FailedPrecondition` and `AlreadyExists` 409, `Aborted` 503 with `Retry-After: 1` (the browser keeps its request id on a 5xx, so the retry sends the same id).
An infrastructure error inside a run-creating RPC, a Postgres outage among them, answers `Internal` (500), as every other `run-controller` RPC does.

### Command request ids

The commands that start a run (`StartRun`, `StartRerun`, `StartRebase`, `StartSingleNodeRun`) and `CancelActiveRun` take a UUID `request_id`, and `run-controller` runs each once per tenant and id.
The id comes from the caller:

| Caller | Where the id comes from |
|---|---|
| `ui` (browser) | The `useActionRequestId` hook (`ui/src/client/request-id.ts`) mints a UUID per user action. `take(fingerprint)` returns the id already sent when the press repeats it (same fingerprint, within two minutes) and a new id otherwise; `renew()` runs once the server has given its final answer. The browser sends it as `request_id` in the JSON body, which the route requires (400 without a UUID) and forwards unchanged. |
| `continuo` CLI | `client.RequestID()`: `CONTINUO_REQUEST_ID` when set, otherwise one UUIDv4 per process, so a retried command repeats its first try's id. |
| `agent-chat` | For every mutating tool call it sets `CONTINUO_REQUEST_ID` to the UUIDv5 of the thread id and the tool call id, so an approved call that is run again starts one run. |

```mermaid
sequenceDiagram
  participant C as caller (ui / CLI)
  participant ST as run-controller (RunCommands)
  participant PG as run-controller Postgres

  C->>ST: StartRun(request_id, schedule_name, operation)
  Note over ST: commands.Once — Find (tenant, request_id): no record<br/>Begin · Claim(command_requests: request_id, fingerprint, new run id) — the loser of two concurrent identical calls waits here on the key<br/>StartRunHandler.StartInTransaction — run, tasks, attempts, dispatches · Commit (record and run together)
  ST-->>C: StartRunResponse { run_id } — outcome created
  Note over C: response lost, or a 5xx / UNAVAILABLE / ABORTED
  C->>ST: StartRun(same request_id, same arguments)
  Note over ST: commands.Once — Find: record with the same fingerprint → nothing is written
  ST-->>C: StartRunResponse { run_id } — the first call's run, outcome replayed
  C->>ST: StartRun(same request_id, other schedule_name)
  ST-->>C: AlreadyExists "request_id reused with different parameters" — outcome conflict
```

`CancelActiveRun` finds the schedule's active run inside the transaction and claims the record under that run after it cancelled it; a cancel of a schedule with no active run stores nothing and is `FailedPrecondition` (outcome `no_run`).
`tests/e2e/run_service_test.go` exercises a retried `StartRun`.
Each call is counted in `continuo_command_requests_total{command,outcome}`.

## 2. Steady-State Success Path

```mermaid
sequenceDiagram
  participant R as Redis
  participant EC as execution-controller
  participant ST as run-controller
  participant PG as run-controller Postgres

  EC->>EC: the worker's exit record (Flow 17): the main container exited 0 → model.ExitRecord.Facts → model.Classify → succeeded
  Note over EC: the log and run results in S3: delivered by the worker before its exit record<br/>one transaction: deployment row facts + outcome=ok, running → done, capacity released<br/>+ execution_outbox: the succeeded report (every fact of the attempt), kept as last_report
  EC->>R: publish task.status.updated:v1 (succeeded)
  R->>ST: consume task.status.updated:v1 (run-controller-task-status-updated)
  Note over ST,PG: AttemptReportHandler.Handle (1 tx) — LoadRunForUpdate (runs row FOR UPDATE)<br/>Run.RecordAttemptReport — task row, then attempt row, both FOR UPDATE<br/>attempt running → succeeded (ranks higher), facts copied, next check cleared<br/>the report names the task's current attempt → tasks.status=succeeded, terminal_task_count+1, progress clock
  Note over ST,PG: TaskGraph.ReadyCandidates — the pending, undispatched tasks of the run that read this node directly<br/>over the run's release edges, each with its node, Job name and the statuses of its upstream tasks in the run<br/>every upstream succeeded → a run that writes its nodes: TaskCollection.TakeLeases claims each ready task's node lease, a task that gets none stays pending (WaitForLeases)<br/>→ TaskCollection.MarkDispatched (status='pending' AND dispatched_at IS NULL → dispatched) for the others<br/>→ attempt 0 of each task it changed (AddAttempts, one statement) + TaskDispatched, in key order<br/>TaskCollection.ReleaseLease — the ended task's own node lease is deleted, after the leases above are taken<br/>terminal_task_count == total_task_count → status=succeeded|failed, completed_at<br/>SaveRun + run_controller_outbox: one task.dispatch:v1 per task dispatched<br/>run's operation writes the table → node_materializations records the node's content_hash in the run's release
  ST->>R: publish task.dispatch:v1 (attempt 0 of each task the success made ready)
  R->>EC: consume task.dispatch:v1
  Note over EC: CreateAttempt — deployments (pending) + queued report → claim → launch: the attempt is handed to the tenant's worker (Flow 17),<br/>which reports running when its main container starts
```

Step by step:

1. Every attempt of a task ends through the worker: its exit record reaches execution-controller, which decides from it with `model.Classify` (Flow 17).
2. The pod log (and a result block, when the pod printed one) is in S3 before the exit record arrives, since the worker delivers it first.
   Then one transaction records the facts and `outcome=ok` on the deployment row, moves it `running` → `done` (freeing its capacity), and writes the `succeeded` report, carrying the queue, start and finish times, the duration, the exit code and the S3 keys.
3. The relay publishes the report on `task.status.updated:v1` (aggregate the task, so a task's reports arrive in the order written).
4. `run-controller` consumes it on `run-controller-task-status-updated`, deduplicated on the message id and the carried `outbox_entry_id`.
5. In one transaction `AttemptReportHandler` locks the run row, then the task row, then the attempt row.
   The report ranks higher than `running`, so the attempt becomes `succeeded` with the report's facts and no next check; it names the task's current attempt, so the task becomes `succeeded` and counts terminal.
   What the node telemetry of the attempt adds up to is stored with it, and its query list in `attempt_queries` ("The stages of an attempt" and "The query list of an attempt" in `components/run-controller.md`).
6. On a run whose `planned_at` is set, `TaskGraph.ReadyCandidates` reads the tasks that read this node directly over the run's release edges; each whose every in-run upstream has succeeded is ready.
   On a run that writes its nodes each ready task first claims its node's write lease (`TakeLeases`), and one that gets none stays `pending` and waits for the lease waker (Flow 9a).
   Each other ready task is made `dispatched` by `MarkDispatched`, gets its attempt 0 (`dispatched`, first check in 5 minutes) and one `task.dispatch:v1` row.
   The ended task's own lease is then deleted (`ReleaseLease`), after the leases the transaction takes.
   The run finalizes when every task has ended, and the loaded version is recorded for a run whose operation writes the table.
7. The relay publishes each new dispatch.
8. execution-controller consumes it and accepts attempt 0 of the downstream task (Flow 1 from here).
9. The new attempt is claimed, launched and followed like the first.

Readiness is decided in the report's transaction, over the edges of the release the run is stamped with, so a promotion that lands mid-run never changes which tasks a run waits on.
The run row is held `FOR UPDATE`, so the reports of one run apply one at a time; and `MarkDispatched` changes only a task that is still `pending` with `dispatched_at IS NULL`, so a redelivered success, or two upstream successes in a row, dispatch each downstream task once.
A task that is ready but whose node's write lease another task holds, or another pending task waits for, stays `pending` with `wait_reason` `node_lease` until the lease waker grants it the node.
A replayed `succeeded` report finds the attempt already final and changes nothing.
An inherited task (Flow 4, Flow 10) is stored `SUCCEEDED`, so it counts as a satisfied upstream.
A run whose `planned_at` is `NULL` dispatches no ready task and skips nothing (`run-controller` cancels such runs at startup — see Flow 6).
A run's terminal status is its `runs` row; finalization publishes no event.

**Python-family Job and its Secret.**
A python-family node (`python-node`, `python-csv`, `python-api`) runs as a single-container `python-job` pod instead of a dbt pod (Flow 17), whose container runs `continuo-runtime run`.
The pod's container names the `warehouse` role of the node's project, which the worker maps to that project's login Secret; a `python-api` node whose `task.dispatch:v1` carries `secret_ref` (the node's `secret_ref` in the run's release) also names the `api_secret` role with that `continuo-api-*` Secret, first, so the sources are `[api Secret, login Secret]` and the login Secret wins a duplicate key.
Every attempt's dispatch carries `secret_ref` from the run's release, and `deployments.job_params` keeps it, so each `-r<attempt>` Job of a retried task names the same Secret.
A `python-csv` node's container reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from two keys of the Job storage Secret: its recipe names the Secret and the keys, never the values, and the worker writes them into the Job as `secretKeyRef` values, so the node reads its CSV directly with those keys and the CSV never passes through continuo.
A Secret that does not exist leaves the pod in `CreateContainerConfigError`, a start error: the worker deletes the Job and its exit record says `missing_config`, which execution-controller reports as the attempt's failure.
Validation Jobs never reference the api Secret.

**Python-family Job and its content hash.**
Every dispatch also carries the node's `content_hash` in the run's release, which `deployments.job_params` keeps, and a python-family pod receives it as `CONTENT_HASH`.
The harness hashes the contract, script, imports and assets baked into the image.
When they do not hash to `CONTENT_HASH` it refuses to run and prints a result block whose `reason` is `image_contract_mismatch`.
The worker's exit record carries the block, and execution-controller reads that reason from it (`model.ResultBlockFailure`) and reports the attempt failed `invalid` / `image_contract_mismatch`, so `run-controller` fails the task without a retry: every attempt would run the same image.

## 3. Retry and Terminal Failure Path

`run-controller` decides whether a failed attempt is followed by another; execution-controller only reports how the attempt ended.
The decision reads the failure's class (`run.Retryable`): `task`, `resource`, `infra` and `start` are retried while the task's attempt is below its `max_retries` (`TASK_MAX_RETRIES`, default 2, stamped on the task when its run was created); `timeout` and `invalid` never are.

```mermaid
sequenceDiagram
  participant R as Redis
  participant S3 as S3
  participant EC as execution-controller
  participant ST as run-controller
  participant PG as run-controller Postgres

  Note over EC: the worker's exit record, once no pod of the attempt can run again (Flow 17) → model.ExitRecord.Facts → model.Classify → failed, with a failure_reason and its class<br/>(exit_code, oom_killed, oom_killed_at_maximum, evicted, node_lost, job_missing, deadline_exceeded, or a start error / machine_timeout / start_timeout —<br/>for those three the worker deleted the Job and waited until its pods were gone)
  EC->>S3: the pod log, when the pod ran: the worker delivers it before its exit record
  Note over EC: one transaction: deployment row facts + outcome=failed (done), capacity freed<br/>+ execution_outbox: the failed report (failure_class, failure_reason, error_message, every fact), kept as last_report<br/>no next attempt: execution-controller never retries
  EC->>R: publish task.status.updated:v1 (failed)
  R->>ST: consume task.status.updated:v1 (run-controller-task-status-updated)
  Note over ST,PG: AttemptReportHandler (1 tx) — Run.RecordAttemptReport: run row, task row, attempt row locked<br/>attempt n running → failed with its class, reason and facts, next check cleared
  alt class task / resource / infra / start, and n < max_retries
    Note over ST,PG: TaskGraph.Node — the task's node in the run's release<br/>AddAttempts — attempt n+1 dispatched, Job ComputeJobName(…, n+1) = "<prefix>-<run id[:8]>-r<n+1>", first check in 5 min<br/>tasks: status dispatched, attempt n+1 (never failed, never counted terminal), progress clock<br/>the task keeps its node's write lease<br/>run_controller_outbox: one task.dispatch:v1 (attempt n+1, known_status dispatched, the node's timeout, memory_kills: the task's attempts so far that ended oom_killed)
    ST->>R: publish task.dispatch:v1 (attempt n+1)
    R->>EC: consume task.dispatch:v1
    Note over EC: CreateAttempt — a new deployments row for (task_id, n+1) (pending) + its queued report<br/>claim, launch: handed to the tenant's worker under the new Job name, reserved → starting<br/>the worker reports running when the new attempt's main container starts<br/>its Job has twice the memory for each memory kill, up to the project's maximum Job size
  else class timeout / invalid, or n = max_retries
    Note over ST,PG: tasks: status failed, terminal_task_count+1, progress clock<br/>TaskGraph.PendingDescendants: recursive walk down the run's release edges through the run's pending, undispatched tasks<br/>TaskCollection.MarkSkipped (status='pending' AND dispatched_at IS NULL) → terminal_task_count += tasks skipped<br/>TaskCollection.ReleaseLease — the failed task's node lease is deleted<br/>every task ended → status=failed, completed_at
  end
```

Step by step:

1. The worker's exit record of attempt `n` arrives once no pod of the attempt can run again (Flow 17), and `model.Classify` decides a failure reason from it; the reason's class is fixed by the contract's vocabulary (`exit_code` → `task`, `oom_killed` → `resource`, `oom_killed_at_maximum` → `invalid`, `deadline_exceeded` → `timeout`, …).
2. The worker delivers the pod log before its exit record; then one transaction records the facts and `outcome=failed`, moves the row to `done` (freeing its capacity) and writes the `failed` report with `failure_class`, `failure_reason`, `error_message` and every fact seen of the attempt.
   Because the report is written only once no pod of the attempt can run again, the next attempt never runs beside the pod it replaces.
3. The relay publishes the report on `task.status.updated:v1`.
4. `run-controller` consumes it, locks the run, the task and the attempt, and moves attempt `n` to `failed` with the report's class, reason and facts.
5. **Retried** — the class is `task`, `resource`, `infra` or `start` and `n` is below the task's `max_retries`: in the same transaction `run-controller` reads the task's node from the run's release, adds attempt `n+1` (`dispatched`, its own `-r<n+1>` Job name, first check in 5 minutes), makes the task `dispatched` at attempt `n+1` and writes one `task.dispatch:v1` with the node's timeout and the number of the task's attempts that ended `oom_killed`, for each of which the worker doubles the memory of the new Job ("After a memory kill" in `components/worker.md`).
   The failure and its retry commit together, so a crash between them cannot lose the retry or run it twice.
   Nothing is skipped, the task is never counted terminal and it keeps its node's write lease.
6. The relay publishes the dispatch; execution-controller accepts `(task_id, n+1)` once, creates its row with a `queued` report, and the dispatcher hands it to the tenant's worker, whose Job carries `attempt=n+1` and `TASK_ATTEMPT=n+1`.
   From here the new attempt follows Flow 1 and Flow 2, or this flow again.
7. **Final** — the class is `timeout` or `invalid`, or `n` equals `max_retries`: the task becomes `failed` and counts terminal; on a run whose `planned_at` is set `TaskGraph.PendingDescendants` walks the run's release edges down through pending, undispatched tasks and `MarkSkipped` skips them, adding them to `terminal_task_count`; the task's node lease is deleted; the run finalizes `failed` once every task has ended.

**An attempt that never gets a Job.**
Some attempts fail before any pod exists, and are reported `failed` at once, through the same report:

- The dispatch handler refuses a dispatch that cannot run — a node type the vocabulary does not declare or the type `unknown-external`, which is never run (`invalid` / `invalid_node_type`), or a `known_status`, `job_name`, `image_tag`, `timeout_seconds` or `operation` that cannot run (`invalid` / `malformed_dispatch`) — by creating the attempt's row `failed`.
  `run-controller` fails the task at once, since `invalid` is never retried.
- The attempt fails when its Job cannot be created: a dispatch the recipe builder refuses for good (a command no resolver can build, or an api Secret the node may not name) fails `invalid` / `malformed_dispatch` at once, a tenant with no registered worker fails `infra` / `create_failed` once the launch's tries (3, with backoff) are spent, and the worker's exit record reports a Job name that is another task's or attempt's, whether a Job of it exists or the worker still holds it (`name_taken`, `invalid` / `job_name_collision`) or a Job Kubernetes refused on three tries (`launch_failed`, `infra` / `create_failed`); `run-controller` retries an `infra` failure like any other.
- The dispatch handler claims from the tenant's worker an attempt `run-controller` asks about as acknowledged but of which it holds no row, and reports it `infra` / `attempt_lost` (Flow 8) when the worker answers that it holds nothing of it, or at once when the tenant has no worker; `run-controller` retries it.

The skip runs in the same transaction as the final failure that causes it, so a run never shows a final failure whose descendants are still waiting.
A task below a failed node is never dispatched (its readiness needs every upstream `SUCCEEDED`), so the walk finds every task the failure blocks; a task on another branch keeps running, and the run finalizes `failed` once that branch has ended too.

## 4. Rerun Flow (new run on source's schedule)

```mermaid
sequenceDiagram
  participant U as User
  participant UI as ui
  participant ST as run-controller
  participant R as Redis
  participant EC as execution-controller

  U->>UI: POST /api/runs/{id}/rerun { request_id }
  UI->>ST: StartRerun(request_id, source_run_id)
  Note over ST: RunCommands.StartRerun → commands.Once (claim the request id, a repeat replays the first run) → StartRerunHandler.HandleInTransaction<br/>GetRun(source) — absent → NotFound<br/>Run.CanBeRerunSource — source FAILED|CANCELLED with ≥1 non-SUCCEEDED task, else FailedPrecondition<br/>EnsureNoActiveRun — no active run on the source's schedule_name, else FailedPrecondition
  Note over ST: one transaction — Planner.Rerun: the source must name a release and each source task a node_key (else ErrSourceHasNoRelease)<br/>Graph(source's release, source task keys) → runplan.Rerun{Source}.Select<br/>executed: source tasks that did not succeed + their descendants among the source's tasks, along that release's edges<br/>inherited: every other source task — stored SUCCEEDED with inherited_from_task_id (root-resolved), never dispatched<br/>NewDerivedRun(kind=rerun, source_run_id, the source's release stamp, the source's operation) + SaveRun<br/>Planner.Start — tasks stored, each ready task takes its node's write lease or waits for it (Flow 9a), and each task that holds its lease gets attempt 0 and one task.dispatch:v1<br/>source row left untouched — stays at its terminal status
  alt selection refused
    ST-->>UI: commandError status — transaction rolled back, no run, no request record
  else planned
    ST-->>UI: StartRerunResponse { run_id, schedule_name }
    ST->>R: publish task.dispatch:v1 (per task dispatched, via pkg/outbox.Processor)
    R->>EC: consume task.dispatch:v1 — as in Flow 1 from here
  end
```

**Seed reloads:** a rerun applies the seed reload rules (Flow 14) to the seeds it loads again, an operator's full refresh when the source's operation is `full_refresh`; a rebuild it executes again keeps its own operation, reason and seed while that seed's success is carried over.
A rebase does the same, and also brings in every rebuild of the source that did not succeed, and the seed it rebuilds after when the source ran it, though they are in no schedule; `PreviewRebase` counts the rebuilds the rules add under `downstream`.

**Differences vs. Flow 1 (cron and manual runs):** the rerun runs on the **source's** release, not the live one, so it reproduces the source's topology whatever has been promoted since.
The source run is never mutated; the schedule's run history grows by one entry per rerun.

**Differences vs. Flow 10 (rebase):** a rerun reads the source's own release restricted to the source's tasks (no drift, no new arrivals), whereas a rebase reads the source schedule's graph on the live release, adds new arrivals and their descendants and, as an option, the changed nodes upstream of what it re-executes.
A rerun goes through `StartRerunHandler` and a rebase through `StartRebaseHandler`, over one shared transaction body (`derivedRunCreation`), both inside `commands.Once`, and both start with the same `Planner.Start` (tasks, first attempts and `task.dispatch:v1` dispatches in one transaction).

**Test-run source unsupported, build/full-refresh source inherited:** `runplan.Rerun` refuses a source whose operation is `test` with `ErrRerunOfTestUnsupported` (`FailedPrecondition`, no run) — a derived run re-executes nodes with the source's tasks as its only input, which say nothing about the tests a test run selected; the caller triggers a fresh `node test` instead.
A source with nothing left to execute is `ErrNothingToRerun`.
Any other source operation (`build`, `full_refresh`, the default `""`) becomes the derived run's own operation, carried on every `task.dispatch:v1` dispatch, so a rerun of a build re-runs `dbt build` and a rerun of a full refresh re-runs the same `full_refresh`/`seed_full_refresh` command against the same single node (a full-refresh source run always has exactly one task).
`runplan.Rebase` (Flow 10) applies the same rule.
This does not affect single-node `release_of_run` runs, which legitimately allow a test operation against a source's release.

## 5. Component Process Startup (Pre-Flight)

Before any component participates in the flows above, it runs an environment validation step:

```mermaid
sequenceDiagram
  participant OS as OS / container env
  participant M as main()
  participant V as pkg/config.Validator
  participant CFG as config.Load()
  participant SVC as components

  M->>V: create Validator{}
  M->>CFG: Load(v) — calls LoadPostgres/LoadRedis/LoadS3 with v
  CFG->>V: v.Require(key) for each Tier-1 env var
  M->>V: v.Missing()
  alt any missing
    M->>OS: log.Error("missing required env vars", keys...) + os.Exit(1)
  else all present
    M->>SVC: initialize connections, start goroutines
  end
```

All Tier-1 required keys are accumulated before any `os.Exit(1)` so the operator sees the full list of missing vars in a single log line.
The component will not attempt any DB or Redis connection until this check passes.

`catalog` additionally treats Neo4j as a dependency that may still be starting: `NewNeo4jClientWithRetry` retries connectivity failures (unresolvable Service name, refused connection) with capped exponential backoff — 1 s doubling to 10 s, within a 5-minute wall-clock budget — and returns at once on rejected credentials or when the process context is cancelled (TLS handshake failures, which the driver reports as connectivity errors, are retried like the rest).
Its HTTP health server starts before that wait: `/livez` answers while it runs, so the liveness probe does not restart the pod, and `/ready` returns 503 through a `startup` dependency probe until initialisation completes, which includes the startup migration of the graph (`InitSchema`: the tenant on every node, `:Node`, the tenant-led constraints and indexes), run before any consumer or the gRPC server starts.
A Neo4j that never comes up within the budget, or a migration that fails, ends in `os.Exit(1)`.

Every Go component that keeps a Postgres database (`run-controller`, `execution-controller`, `release-controller`, `remediation`, `agent-remediation`, `agent-chat`, `dead-letter-controller`) waits for it the same way, before Redis, with its health server and startup gate already up.
`pkg/db.Connect` retries a refused, dropped or unanswered connection and the replies `cannot_connect_now` and `too_many_connections` for up to 5 minutes, since a new pod's connections are refused until the NetworkPolicy in front of Postgres admits its IP.
Any other reply, such as a wrong password or a missing database, exits 1 at once; a shutdown signal during the wait exits 0; an exhausted budget exits 1.

Every Go component (`run-controller`, `catalog`, `execution-controller`, `release-controller`, `remediation`, `agent-remediation`, `agent-chat`) treats Redis the same way.
`pkg/redis.WaitForRedis` pings Redis with capped exponential backoff — 1 s doubling to 10 s, within a 5-minute wall-clock budget (`DefaultStartupPolicy`) — and retries every failure that is not an error reply from the server (unresolvable host, refused dial, EOF, timeout) plus the replies Redis sends while starting (`LOADING`, `BUSY`, `MASTERDOWN`, `TRYAGAIN`, `CLUSTERDOWN`, max clients).
Any other reply (`WRONGPASS`, `NOAUTH`) fails at once with `os.Exit(1)`; a shutdown signal during the wait exits 0; an exhausted budget exits 1.
Once Redis answers, `pkg/redis.Connect` runs the permission fence in `REDIS_ACL_MODE=perComponent`: `XINFO GROUPS continuo-permission-probe` must be answered `NOPERM`, or the component exits 1 with `redis login <login> can read keys outside its own: apply the rules in deploy/redis-acl-rules.acl` (see `docs/arch/04-component-ownership.md`, "Credential Convention"); topology-controller and ui run the same check before they consume or build their session store.
Each component starts its health server before its first dependency connection and registers a startup gate (`liveness.Registry.AddStartupGate`): `/livez` answers 200 during the wait, and readiness returns 503 until the component calls `Done()` once its consumers and servers run.
`release-controller` serves its API and health routes on one HTTP server.
The health routes answer from the start and an API path answers 404 during the wait for Postgres; the API routes join them before the wait for Redis, so the API answers during that wait, since its handlers use Postgres and S3 only and record events in the outbox, which the publisher drains once Redis is reachable.

With the bundled datastores (`redis.enabled=true`, `postgresql.enabled=true`) the chart also gates pods before the process starts: every component in `continuo.redis.clientComponents` (the eight Go components, `ui` and `topology-controller`) gets a `wait-for-redis` init container that waits for `PING` → `PONG`, signed in as the component's own login (`REDIS_USERNAME`) in `perComponent` mode, and every Postgres-backed component gets `wait-for-migrations`, signed in as the component's own Postgres login, which checks through the `postgres` maintenance database that the login may connect to its database, then that `public.flyway_schema_history` exists and the login may select from it (the migrate Job grants that after Flyway, so it means the database is migrated and the grants are in place), then that the table has a row — so the probe raises no server-side error while it waits, and a wrong password stops the pod there.
BYO installs render neither gate and rely on the in-code waits.

`execution-controller` also refuses to start on an execution database that lacks a column its code reads.
Once Postgres is open, and before it waits for Redis, `handlers.CheckSchema` looks the required columns up in `information_schema` (`service/handlers.RequiredColumns`, among them `deployments.facts`, `deployments.attempt`, `deployments.last_report`, `deployments.tenant_id`, `cancelled_runs.run_id`, the worker's tables and columns and `deployments.worker_id`); while one is missing it logs `Refusing to start: the execution database is not migrated`, naming the column, and exits 1, so the pod restarts until the migration (the chart's `db-init-migrate` Job) has applied.
`wait-for-migrations` passes once any migration has run, so a new pod can start before the migration that adds a column has applied.
execution-controller holds no Kubernetes access, so it waits for no cluster: once Redis answers it starts its deploy dispatcher, its background loops, its worker port and its consumers.

## 6. Schedule Cancellation

A cancel stops a run's work, and the run ends only once that work has stopped: `run-controller` moves the run to `cancelling`, execution-controller fences it and stops its attempts, and the run ends `cancelled` on the report of its last stopped attempt.

```mermaid
sequenceDiagram
  participant U as user
  participant UI as ui
  participant ST as run-controller
  participant R as Redis
  participant EC as execution-controller
  participant W as worker

  U->>UI: POST /api/runs/:id/cancel { cancellation_reason }
  UI->>ST: CancelRun(run_id, cancelled_by?, cancellation_reason?) gRPC (the CLI sends CancelActiveRun(request_id, schedule_name, …) and the run is the schedule's active one)
  Note over ST: T1, one transaction — LoadRunForUpdate(the run), Run.Cancel:<br/>BeginStop — pending tasks (and in-flight tasks with no open attempt) → cancelled, their waits for a node lease ended and their node leases released,<br/>dispatched/queued/running tasks with an open attempt → stopping<br/>RequestStops — each such attempt: stop_requested_at, checks_sent 0, next check in 5 min<br/>runs → cancelling (cancelled_at, cancelled_by, cancellation_reason, completed_at NULL)<br/>run_controller_outbox INSERT run.cancelled:v1 (attempts: [])
  ST-->>UI: RunResponse { run } (CancelActiveRun answers { run_id })
  UI-->>U: 200 OK { run }

  ST->>R: publish run.cancelled:v1 (via pkg/outbox.Processor, after every dispatch of the run written before it)
  R->>EC: consume run.cancelled:v1 (execution-controller-run-cancelled)
  Note over EC: T2, one transaction — HoldRunForFence (run's advisory lock, exclusive)<br/>INSERT cancelled_runs(run_id) ON CONFLICT DO UPDATE cancelled_at<br/>LockOpenOfRun: pending/reserved → done, outcome stopped, stopped report (no Run of it was written, so no Job exists)<br/>an attempt on the worker: its unsent Run withdrawn and done, stopped report,<br/>or terminating, stop_requested_at in facts, and named in its worker's StopRun (Flow 19)<br/>no Kubernetes call
  EC->>W: after commit: StopRun(run, attempts), numbered and sent by the instance holding the worker's lease
  Note over W: deletes the run's Jobs, waits until no pod of them can run,<br/>delivers the log and sends each attempt's exit record (ending stopped, or its own result when its container ended first)
  W->>EC: Exit(stopped)

  Note over EC: T3, one transaction — the exit record stored:<br/>worker_stop stopped → Classify → stopped<br/>deployment → done, outcome stopped — task.status.updated:v1 status=stopped with the log key, then ExitStored
  EC->>R: publish task.status.updated:v1 (stopped)
  R->>ST: consume task.status.updated:v1 (run-controller-task-status-updated)
  Note over ST: T4, one transaction — Run.RecordAttemptReport:<br/>attempt → stopped, task stopping → cancelled, counted terminal<br/>last task ended → run cancelled, completed_at, continuo_run_cancel_seconds after commit

  R->>EC: task.dispatch:v1 of the run, read after the fence
  EC->>EC: TaskDispatchHandler: no row → HoldRunForDispatch, fence found →<br/>no Job, attempt stored done/stopped, stopped report
```

The four steps for one task, `table_a`, whose attempt 0 runs on the tenant's worker and is running when the user cancels (Flow 19 follows the StopRun in the worker):

| Step | `run-controller` database | execution-controller database | The worker's cluster | The next step starts on |
|---|---|---|---|---|
| Before | run `running`, task `running`, attempt 0 `running` | deployment `running`, on the worker | Job active, pod running | the user's cancel |
| T1 cancel (`run-controller`) | run `cancelling`, task `stopping`, attempt 0 `stop_requested_at` set and next check in 5 min; `run_controller_outbox` row `run.cancelled:v1`, `attempts` empty | — | — | the commit, then the relay |
| T2 fence (execution-controller) | — | `cancelled_runs` row for the run; deployment `terminating`, `stop_requested_at` in its facts; `worker_intents` row `stop_run` naming attempt 0, no number | — | the commit, then the StopRun |
| The worker | — | — | the StopRun's Job judged `stopped` and deleted with foreground propagation; the pod gets SIGTERM, its grace period, and is gone; the exit record sealed on the Job | the exit record |
| T3 settle (execution-controller) | — | deployment `done`, outcome `stopped`, `exit_ending` `stopped`; `execution_outbox` row `task.status.updated:v1` `stopped`, with the log key | — | the commit, then the relay |
| T4 report (`run-controller`) | attempt 0 `stopped`; task `cancelled`; the task's node lease released; run `cancelled` with `completed_at` when it was the last task in flight | — | — | — |

The other tasks of the same run: a `pending` task ends `cancelled` in T1, its wait for a node lease ending and the lease of each task T1 cancels released (a `stopping` task keeps its lease until its report ends it); a row waiting for Job capacity (`pending` or `reserved`) ends `stopped` in T2, its `stopped` report in the same commit, since no Run of it was written and so no Job of it exists; a reserved row a launch holds is waited for, so the launch hands it to the worker first and T2 then withdraws its unsent Run, ending it `stopped`, or names it in the StopRun once its Run was sent; a started row no worker holds (an attempt an execution-controller of an earlier version started, Flow 21) moves to `terminating`, and the pass that claims it from the tenant's worker writes a Claim and a Stop of it; a dispatch still on the stream meets the fence when it is read and is stored `stopped` without a Job.
A task whose attempt's container ends before the stop reaches it is reported with what it reached: a success makes the task `succeeded` (and records the version it loaded), and a failure whose container finished before the stop reached the worker (its exit record's `worker_stop` is `own_end`) is reported with its own class and reason and makes the task `failed`, never retried.
A cancel with nothing in flight ends the run `cancelled` in T1 itself, with no task `stopping`.
execution-controller makes no Kubernetes call for any of this: the worker deletes the run's Jobs (Flow 19).

While the run is `cancelling` it holds its schedule (the active-run index covers `cancelling`), so a manual run, rerun or rebase on the schedule is refused and a cron fire consumes its slot with no run; its reports dispatch, retry and skip nothing.
A second `CancelRun` or `CancelActiveRun` of it succeeds and writes nothing.

When a stop goes unanswered — the cancel or a dispatch was lost, a `stopped` report was dead-lettered, a pod does not stop — `run-controller`'s attempt reconcile sends `run.cancelled:v1` again 5 minutes after the stop was requested, then at gaps of 10, 20, 40 and 60 minutes and every 60 minutes after that, naming each unanswered attempt with its Job name.
execution-controller re-sends the last report of a named attempt whose row has ended, stops one whose row it holds, asks the tenant's worker to stop one it holds no row of when the tenant has a worker (Flow 19: the record is rebuilt `terminating`, with the attempt's `timeout_seconds`, and named in the StopRun, and the worker's answer settles it, or the offline settle once the worker stays offline until no pod of it can run), and otherwise stores and reports `stopped` one it holds no row of.
A cancel still waiting after 15 minutes counts in `continuo_runs_cancelling_overdue` and is logged at ERROR on each re-send.
A warehouse statement a deleted pod sent may outlive the pod.
`CancelRun` (cancel by run id) and `CancelActiveRun` (cancel by schedule name, once per request id) go through the same cancellation transaction.

### Startup settle

A run whose `planned_at` is `NULL` holds tasks that record neither when they were dispatched nor which of them wait on which, so no attempt report can move it on.
When `run-controller` starts, `main` calls `runsettle.Settle` before the retention sweeper, the consumers and the cron loop start:

1. One transaction lists every active (`pending`, `running` or `cancelling`) `runs` row with `planned_at IS NULL` (`RunRepository.ListUnplannedActive`).
2. Each listed run is cancelled in a transaction of its own: `LoadRunForUpdate`, and when it is still active and unplanned, `Run.Cancel` by `identity.SystemUserID` with reason `runsettle.Reason` ("the run's tasks were not planned by run-controller, so it cannot continue"), writing `run.cancelled:v1` so execution-controller fences the run and stops its attempts.
   Such a run has no open attempt in `task_attempts`, so the cancel ends its unended tasks `cancelled` and the run `cancelled` at once.
   A run that finished, that `run-controller` planned, or that is already `cancelling`, between the list and its own transaction is left as it is.

An error in either step exits `run-controller` with status 1.
Every run `run-controller` creates is planned in its creating transaction, so on an install whose runs all came from `runstart.Planner` the settle cancels nothing.

## 7. Topology Versioning — Lazy Promotion Switch

Shows what happens when `release.promoted:v1` arrives while a run is in-flight.

```mermaid
sequenceDiagram
  participant RC as release-controller
  participant R as Redis
  participant S3 as S3
  participant ST as run-controller
  participant CAT as catalog
  participant NEO as Neo4j

  note over ST: Run S1 is in flight — stamped release_id=V1, promotion_seq=P1 — its tasks were planned from V1

  RC->>R: release.promoted:v1 (release_id=V2, promotion_seq=P1+1, topology_uri, topology_sha256)
  R->>ST: consume release.promoted:v1 (run-controller-release-promoted)
  ST->>S3: GET topology_uri — verify SHA-256 against topology_sha256 (before the transaction)
  Note over ST: one transaction under the topology advisory lock<br/>SaveRelease — topology_releases / topology_nodes / topology_edges for V2, then analyze_topology(), which runs ANALYZE topology_nodes, topology_edges as their owner<br/>live_release → V2 only because P1+1 > live seq
  note over ST: S1 still names V1 — its readiness and skip reads use V1's edges,<br/>its dispatches (a retry's and a question's included) carry V1's image_tag and timeout

  R->>CAT: consume release.promoted:v1 (catalog-release-topology)
  CAT->>S3: GET topology_uri — verify SHA-256 against topology_sha256
  CAT->>NEO: tx for the envelope tenant — lock the backup gate, then :Meta current_release, read promotion_seq, swap only if P1+1 > live seq
  CAT->>NEO: MERGE Node nodes SET image_tag=T2 ..., record the processed-message marker, commit

  note over ST: Next run (S2) — Planner.LiveStamp reads live_release under the topology lock
  ST->>ST: S2 stamped V2 / P1+1 — its tasks come from V2's nodes and edges, image_tag=T2
```

Key invariant: a run is stamped with the release it runs on when it is created, and every read of its tasks' connections and nodes (`TaskGraph.ReadyCandidates`, `TaskGraph.PendingDescendants`, `TaskGraph.Node`, `AttemptRepository.LockQuestion`) names that release, so a promotion never changes an in-flight run.
A new cron or manual run, a rebase and a `latest` single-node run read the live release at creation (`Planner.LiveStamp`); a rerun and a `release_of_run` single-node run read their source run's release.
A promotion moves `live_release` and the topology retention pruner deletes a release no committed run names, both under the topology advisory lock, so the release a new run names cannot be pruned before the run commits; a release is kept for as long as it is live or any run, finished or not, names it.
A `release.promoted:v1` with a lower `promotion_seq` than the live one (a delayed delivery) leaves both run-controller's pointer and catalog's graph as they are; one with an equal seq under the live release (a redelivery) changes nothing.
catalog's graph serves topology and catalog reads only: no run is planned from it and no schedule name is read from it, since `run-controller` reads both from its own copy of the release.

## 8. Attempt Reconcile and Stalled Runs

Reports can be lost — a relay dead-letters a row, a pod of execution-controller loses a record — so `run-controller` never waits on one forever.
Every open attempt carries a next check (`task_attempts.next_check_at`), and `run-controller`'s attempt reconcile (`run-controller/service/attemptreconcile.Loop`, a pass at startup and every 60 seconds) asks execution-controller about each attempt nothing was heard of within its window, by sending the attempt's dispatch again with `known_status`.
The same pass fails a run left with nothing in flight as `stalled`, after granting each free node a waiting task of it is next in line for.

```mermaid
sequenceDiagram
  participant L as run-controller attempt reconcile
  participant PG as run-controller Postgres
  participant ST as run-controller report consumer
  participant R as Redis
  participant EC as execution-controller

  loop every 60 s
    L->>PG: DueAttempts — open attempts (dispatched, queued, running) not asked to stop, with next_check_at ≤ the pass's time on run-controller's clock, of a pending or running run, whose node the run's release holds (≤ 500, longest due first)
    loop each due attempt, one transaction each
      L->>PG: LockQuestion — the attempt FOR UPDATE SKIP LOCKED, still open, due and of an active run, with its task, run, node in the run's release and two moments
      Note over L,PG: Question.Dispatch → the attempt's TaskDispatched again, known_status = the attempt's status<br/>MarkQuestioned — checks_sent + 1, next_check_at = the question's time + the next window<br/>run_controller_outbox: one task.dispatch:v1
    end
    L->>R: (relay) publish task.dispatch:v1 per question
    R->>EC: consume task.dispatch:v1
    alt a row of (task_id, attempt) is held
      EC->>R: its last report again (queued, running, succeeded, failed or stopped)
    else no row, known_status dispatched
      EC->>R: the attempt created (pending), queued report
    else no row, known_status queued or running
      EC->>R: the row rebuilt waiting for the tenant's worker and a Claim of it written (Flow 18), queued report, or, with no worker, a failed report, infra / attempt_lost
    end
    R->>ST: task.status.updated:v1
    ST->>PG: apply the report by rank — an equal rank on an open attempt moves only its facts and next check<br/>a failure is retried or final (Flow 3)
    L->>L: lease waker pass — RepairEnded, then Grantable and one grant per waiter, each in a transaction of its own (Flow 9a)
    L->>PG: StalledRuns — pending, running or cancelling runs with no work in flight (no task dispatched, queued, running or stopping, and no pending task waiting for a node lease whose holder is one of those or that is queued behind an older waiter of a running run) and last_progress_at older than 5 min, ≤ 100
    loop each stalled run, one transaction each
      Note over L,PG: LoadRunForUpdate, Run.FailStalled re-checks under the lock<br/>a running run's waiting task next in line for a free node: GrantableWaits, Run.GrantLease (as the waker grants), SaveRun, task.dispatch:v1 → the run is not stalled<br/>after the commit: continuo_node_lease_wait_seconds, logged<br/>otherwise a cancelling run → cancelled, no failure_reason<br/>any other: pending, undispatched tasks → skipped (counted terminal), runs → failed, failure_reason stalled, completed_at<br/>after the commit: continuo_runs_stalled_total + 1, logged at ERROR<br/>a grant that errors rolls the check back and is tried once more in a new transaction<br/>failing again, Run.FailStalledWithoutGrants ends a run idle for 10 min, logged at ERROR with the grant error, and leaves a younger one for the next pass
    end
    L->>PG: DueStops — cancelling runs with an open stop-requested attempt whose next_check_at ≤ the pass's time on run-controller's clock, ≤ 100
    loop each such run, one transaction each
      Note over L,PG: LockStops — its open stop-requested attempts FOR UPDATE SKIP LOCKED<br/>MarkQuestioned each — checks_sent + 1, next_check_at = the re-send's time + the next stop window<br/>run_controller_outbox: run.cancelled:v1 naming those attempts, each with its timeout
    end
    L->>PG: CountCancelling → continuo_runs_cancelling, continuo_runs_cancelling_overdue
  end
```

Step by step:

1. **Due attempts.**
   `AttemptRepository.DueAttempts` reads, through `idx_task_attempts_due`, up to 500 `dispatched`, `queued` or `running` attempts that were not asked to stop and whose `next_check_at` is at or before the pass's time on `run-controller`'s clock, whose run is `pending` or `running` and whose node the run's release holds for the tenant, longest due first, across every tenant; the rest wait for the next pass.
2. **Lock.**
   For each, a transaction of its own, under the tenant of its attempt: `LockQuestion` locks the attempt (`FOR UPDATE SKIP LOCKED`) and re-checks that it is still open, due and of an active run, reading its task, its run with its release, its node in that release and when its task was ready and it was dispatched; an attempt another transaction holds, or that no longer qualifies, is skipped.
3. **Ask.**
   `Question.Dispatch` rebuilds the attempt's dispatch — the same attempt number, Job name, node, release, two moments and timeout — with `known_status` the attempt's status as `run-controller` knows it.
   `MarkQuestioned` adds one to `checks_sent` and moves `next_check_at` to the next window, and the dispatch goes to `run_controller_outbox`.
4. **Answer.**
   execution-controller answers by what it holds of `(task_id, attempt)` (`model.DecideDispatch`): a held row's last report again; no row, while `run-controller` still knows the attempt as `dispatched` — the attempt created and a `queued` report; no row, though `run-controller` knows it as `queued` or `running` — the row rebuilt waiting for the tenant's worker and a Claim of the attempt written for that worker in the same transaction, answered with what the worker holds of it (the Claim names the attempt's Job, which the worker adopts when it holds no Job of its own for the attempt, Flow 21), or, when the worker holds nothing or the tenant has no worker, a `failed` report, `infra` / `attempt_lost`.
   A repeated dispatch never runs an attempt twice.
5. **Apply.**
   `run-controller` applies the answer like any report (Flow 2, Flow 3): an answer that ranks higher moves the attempt and the task; one of equal rank on an open attempt moves only its facts and its next check; `attempt_lost` is an `infra` failure, retried while the task has retries left.
6. **Stalled runs.**
   The pass first runs one lease waker pass (Flow 9a), so a node released since the waker's last pass is granted to its waiter before the scan; a failed waker pass is logged and the scan still runs.
   `AttemptRepository.StalledRuns` then reads up to 100 `pending`, `running` or `cancelling` runs with no work in flight whose `last_progress_at` is more than 5 minutes old, oldest first.
   A run has work in flight when a task of it is `dispatched`, `queued`, `running` or `stopping`, or a `pending` task of it waits for a node lease whose holder is one of those or that is queued behind an older waiter of the same node whose run is `running` (older: the earlier `lease_wait_since`, then the lower task id, the order in which the waker grants); only a lease or an older waiter on the waiting task's node in the run's own tenant counts.
   For each, a transaction of its own: `LoadRunForUpdate`, then `Run.FailStalled` re-checks under the lock.
   A `running` run's waiting task that is next in line for a free node is first granted that node's lease and dispatched (`GrantableWaits`, `Run.GrantLease`, as the waker does), and a run granted any task is not stalled: the transaction saves it with the dispatches and, once it has committed, the wait is observed in `continuo_node_lease_wait_seconds`.
   Otherwise, a `cancelling` run ends `cancelled` with no failure reason, and any other run has its pending, undispatched tasks skipped (counted terminal), records `failure_reason` `stalled` and finalizes `failed`.
   Once that transaction has committed, the run is counted in `continuo_runs_stalled_total` and logged at ERROR; a transaction that fails to commit counts and logs nothing.
   A grant that returns an error rolls the check back (`run.ErrGrantFailed`) and is tried once more in a new transaction; when it fails again, `Run.FailStalledWithoutGrants` ends a run idle for 10 minutes (`run.StallAfterFailedGrant`) the same way, logged at ERROR with the grant error, so a grant that keeps failing cannot hold its node's queue, and leaves a run idle for less to the next pass, which returns the grant error.
7. **Cancels sent again.**
   `AttemptRepository.DueStops` reads up to 100 `cancelling` runs with an open stop-requested attempt whose `next_check_at` has passed.
   For each, a transaction of its own: `LockStops` locks the run's open stop-requested attempts (`FOR UPDATE SKIP LOCKED`) and re-checks that one is due, `MarkQuestioned` moves each to its next stop window (`run.NextStopCheckAfter`: 5 minutes after the stop, then gaps of 10, 20, 40 and 60 minutes, then every 60), and `StopQuestion.Cancel` writes `run.cancelled:v1` naming those attempts with their Job names and their timeouts (the timeout each node declares in the run's release, else `TASK_TIMEOUT_SECONDS`, as each dispatch carries it) (see Flow 6).
   The pass ends by setting `continuo_runs_cancelling` and `continuo_runs_cancelling_overdue` (`CountCancelling`, overdue after 15 minutes).

The windows (`run.NextCheckAfter`):

| Attempt status | First question | Later questions |
|---|---|---|
| `dispatched` | 5 minutes after the dispatch | at gaps of 10, 20, 40 and 60 minutes, then every 60 minutes |
| `queued` or `running` | 30 minutes after the latest report the attempt took | every 30 minutes |

For example, an attempt dispatched at 10:00 of which nothing is heard is asked about at about 10:05, 10:15, 10:35, 11:15, 12:15 and every hour after that (each pass runs within a minute of the due time), until a report arrives; when the first dispatch never reached execution-controller, the first question that does creates the attempt, since `run-controller` still knows it as `dispatched`.
A dbt model that runs for 4 hours is asked about every 30 minutes, and each answer — its `running` report — moves its next check another 30 minutes.
A run in which every attempt waits for Job capacity is not stalled: its tasks are `dispatched` or `queued`, which counts as in flight.
Nor is a run stalled whose pending tasks wait for a node lease that a task in flight holds: it waits on that holder's attempt, which is asked about.
A pending task queued behind an older waiter of a running run waits for the grant that serves that waiter first, and a waiting task next in line for a free node is granted it by the stall check itself.

Every legitimate wait of a run has a clock of its own — an attempt in flight is asked about, a task that becomes ready is dispatched in the transaction that readies it or, when its node's write lease is held or an older task waits for it, waits for the lease waker or, failing that, the stall check to grant it the node (a wait behind a holder in flight is covered by the holder's attempt being asked about), and every Job is bounded by its machine timeout, its start timeout and its deadline — so a run with nothing in flight and no progress for 5 minutes is left so only by a defect in `run-controller`.
The waker grants a freed node before the scan and the stall check grants one the waker has not reached, so a wait that ends its run is one no grant serves: its node is held by a task that ended without releasing the lease, the run's release holds no such node, or its grant keeps failing.
Failing it frees its schedule's active-run slot instead of holding it forever.
The 5 minutes and the windows are fixed, not operator settings.

## 9. Single-Node Run

An ad-hoc, one-task run for a single dbt node.
Its synthesised schedule name is neither the schedule tag of a model of the live release nor a row of `schedules`, so `ListSchedules` does not list it.
No schedule's run executes a dormant node (a node continuo builds that belongs to no schedule), except to rebuild a dormant view or materialized view below a seed or a Python node: a run whose task creates that node's table again rebuilds it, and a rerun or rebase of that run rebuilds it again if the rebuild did not finish (Flow 14).
Otherwise only a run started by hand executes it, and a single-node run does: the ui starts one from the node's page or from the ▶ on the dormant node in a schedule's graph, and a rerun of such a run runs the node again.

```mermaid
sequenceDiagram
  participant U as user/API client
  participant UI as ui (BFF)
  participant ST as run-controller (gRPC)
  participant R as Redis
  participant EC as execution-controller

  U->>UI: POST /api/nodes/:project/:schema/:table/run { request_id, source_run_id?, operation? }
  UI->>ST: StartSingleNodeRun(request_id, project_name, schema_name, table_name, metadata_source, source_run_id?, operation?)
  Note over ST: Server.StartSingleNodeRun — validate fields (INVALID_ARGUMENT on bad input)<br/>RunCommands.StartSingleNodeRun → commands.Once (claim the request id)<br/>release_of_run: GetRun(source) — absent → NotFound — not terminal → FailedPrecondition<br/>Run.HasTaskAt(node) — no such task → NotFound
  Note over ST: StartSingleNodeRunHandler.HandleInTransaction — the transaction of commands.Once<br/>Planner.SingleNode — release: the source's (release_of_run — none → ErrSourceHasNoRelease) or the live one (latest)<br/>Graph(release, [node key]) → runplan.SingleNode{Key, ProjectName, Operation}.Select<br/>a seed target (operation other than test): the seed reload rules add the views a full refresh of the seed rebuilds (Flow 14)<br/>NewSingleNodeRun — kind='single_node_run', schedule_name='single-node-run-<8hex>', stamped with that release<br/>Planner.Start — one task, ready at creation → it claims its node's write lease (operation test claims none): with the lease, its attempt 0 and one task.dispatch:v1 (operation, timeout_seconds) in run_controller_outbox<br/>when another task holds the node, the task stays pending, waiting for the lease (Flow 9a)
  alt refused — ErrTargetNotFound (the node is not in the release, or another project owns it), ErrExternalNode (the node is an unknown-external node, checked before the project), ErrFullRefreshUnsupported, ErrSeedFullRefreshDisabled, ErrAcknowledgementNotAllowed, ErrNoTests, ErrInvalidNodeType, ErrSourceHasNoRelease
    ST-->>UI: NotFound | InvalidArgument | FailedPrecondition (commandError) — transaction rolled back, no run
    UI-->>U: 404 | 400 | 409
  else planned
    ST-->>UI: StartSingleNodeRunResponse { run_id, schedule_name }
    UI-->>U: 200 OK
    ST->>R: publish task.dispatch:v1 (via pkg/outbox.Processor)
    R->>EC: consume task.dispatch:v1
    Note over EC: identical to Flow 1 from here<br/>deployments (pending) + queued report → deployer.Dispatcher claim (reserved) → launch: handed to the tenant's worker, starting → the worker creates and follows the Job (it reports running when the main container starts, running) → once no pod of the attempt can run again, its exit record records the outcome, releases the slot (done) and writes the final report<br/>a retried failure gets its next attempt from run-controller (Flow 3)
  end
```

> Differences vs. Flow 1 (schedule startup): synchronous gRPC entry; the synthesised `schedule_name` is no schedule of the tenant; the selection is one node, so exactly one task is produced, with one `task.dispatch:v1` (attempt 0) unless another task holds the node's write lease, in which case the task waits `pending` and is dispatched later (Flow 9a); every refusal fails the RPC and creates no run.
> In `latest` mode the run reads the live release; in `release_of_run` mode it reads the source run's release, so it runs the node as that run built it.
>
> An `unknown-external` node (a table that nodes read and no node builds, node type `unknown-external`, no project) is never a target: the request must name a `project_name`, so an empty one is `INVALID_ARGUMENT`, and a key that names an unknown-external node is refused with `ErrExternalNode` (`INVALID_ARGUMENT`) before its project is compared.
>
> `operation=test` runs `dbt test --select <node>` for the target instead of its default verb.
> A single-node test against a target with no known-positive `test_count` (a known zero or unset count) is refused with `ErrNoTests` (`FailedPrecondition`) — unlike a whole-schedule test (Flow 1), whose `ErrNoTests` records a `skipped` run.
>
> `operation=full_refresh` rebuilds the target from scratch: the project's `full_refresh` command for a `dbt-model` (`dbt run --full-refresh --select <node>` by default), or the project's `seed_full_refresh` command for a `dbt-seed` (`dbt seed --full-refresh --select <node>` by default — a distinct, optional key from the plain `seed` command; see `components/execution-controller.md`).
> A seed's full refresh is an operator's request under the seed reload rules (Flow 14): the run also rebuilds the continuo views below the seed, the seed's own task runs `full_refresh` only for a seed that leaves `+full_refresh` unset and `run` where `+full_refresh: true` already creates the table again, and `acknowledged_dependents` names the objects outside continuo its dependents check lets the load go past, which are gone after the load.
> A seed set to `+full_refresh: false` is fully refreshed too: the operator's request overrides the setting for that run.
> The seed's task runs `run` (the plain `seed` command) and carries the mark `overrides_full_refresh_setting`, so continuo-dbt adds its full refresh macro to a copy of the project and dbt drops and creates the table (on Trino the seed load macro replaces it) (see "Full refresh, seed loads, and dependent views" in `components/execution-controller.md`).
> A single-node run of another operation that must load changed columns of such a seed is refused with `ErrSeedFullRefreshDisabled` (`InvalidArgument`).
> It is single-node only — `StartRun` rejects `operation=full_refresh` with `INVALID_ARGUMENT` before any transaction opens, since a full refresh is never fanned out across a schedule.
> A target that resolves to a snapshot, a dbt test, or a python node is refused with `ErrFullRefreshUnsupported` (`InvalidArgument`), since a full refresh against an unsupported node type is a caller error.
> A rerun of a full-refresh run (Flow 4) inherits `operation=full_refresh` and re-dispatches what did not succeed: the one node, or, for a seed, the seed's load and the rebuilds below it that did not succeed, a rebuild keeping its own operation and reason while the seed's success is carried over.
> The rerun plans the seed again with the same rules, so the task of a `+full_refresh: false` seed carries the mark `overrides_full_refresh_setting` again.
> A rebase of a single-node run (Flow 10) is refused with `ErrNothingToRerun` (`FailedPrecondition`): its synthesised `schedule_name` names no schedule of the live release, so its live graph is empty and a rebase never widens one node's run into a schedule's.
> The one exception is a run of a seed or a Python node whose rebuilds did not all succeed: the rebase widens its graph with those rebuilds, and with that node when the source ran it (`withOwedRebuilds`), and re-executes what did not succeed on the live release.

### ListNodeTasks read path

Before it starts a single-node run the UI fetches the node's task history: `GET /api/nodes/:project/:schema/:table/runs` → `run-controller.ListNodeTasks(project_name, schema_name, table_name, limit=50)`.
This is a pure read with no side effects.
`run-controller` executes one SQL query (`NodeRunRepository.List`) that picks the node's newest tasks, ordered by `runs.created_at DESC`, and joins every attempt of them, and works out where the time of each attempt went ("The stages of an attempt" in `components/run-controller.md`) and the medians of the node's last 10 succeeded runs ("`ListNodeTasks`" there).
The result drives the node detail page and populates the release picker used by the `metadata_source=release_of_run` branch of Flow 9.
The picker groups these runs client-side into the distinct releases the node can be re-run against — one entry per `image_tag` — and resolves the operator's pick to that snapshot's most-recent terminal run, whose `run_id` becomes the `source_run_id` sent to `StartSingleNodeRun`.

### GetNode read path

The node detail page also fetches per-node topology metadata: `GET /api/nodes/:project/:schema/:table/meta` → `catalog.GetNode(project_name, schema_name, table_name, include_inactive=true)`, an uncached single-row Neo4j `:Node` lookup returning `{node_type, test_count, test_count_known, inactive}` — a node a later release retired still resolves, flagged `inactive`, so the page can offer operations that run from an older release of it.
The UI uses `test_count_known && test_count == 0` to disable the page's `test` operation option before it ever reaches `StartSingleNodeRun`, so `StartSingleNodeRun`'s `ErrNoTests` refusal (`FailedPrecondition`, Flow 9) is a defensive backstop rather than the primary UX signal.

### 9a. A Single-Node Run Behind a Writer (Node Write Lease)

Two runs never write one node at once.
A task that writes its node holds the node's write lease (a `node_leases` row) from the transaction that dispatches its attempt 0 until the transaction that ends it.
A ready task whose node is held, or whose node an older pending task waits for, stays `pending` with `wait_reason` `node_lease` and no attempt, and the lease waker dispatches it once the node is free (the attempt reconcile's stall check does so, under the run's lock, for a node the waker has not reached).
A run whose operation is `test` takes no lease.
The trace is the one `TestE2E_NodeLease_ASingleNodeRunWaitsForTheScheduledWriter` drives: a cron run's `table_a` holds the node, a single-node run of the same node is triggered meanwhile, and its task runs only after the cron run's has ended.

```mermaid
sequenceDiagram
  participant U as user / API client
  participant ST as run-controller
  participant PG as run-controller Postgres
  participant W as lease waker
  participant R as Redis
  participant EC as execution-controller

  U->>ST: StartRun(e2e-schedule) — run C
  Note over ST,PG: Run.Start — the ready task of table_a claims its node's lease: TakeLeases inserts the node_leases row<br/>table_a dispatched, attempt 0, one task.dispatch:v1
  ST->>R: task.dispatch:v1 (run C, table_a)
  R->>EC: consume — table_a's Job of run C runs (Flow 1)
  U->>ST: StartSingleNodeRun(table_a, latest) — run S
  Note over ST,PG: Planner.SingleNode, Run.Start — the task claims its node's lease: the node is held, so TakeLeases inserts nothing<br/>WaitForLeases: task pending, wait_reason node_lease, lease_wait_since = run-controller's time, no attempt, no task.dispatch:v1
  ST-->>U: StartSingleNodeRunResponse { run_id, schedule_name }
  U->>ST: ListTasks(run S) and GetRunGraph(run S)
  ST-->>U: status pending, wait_reason node_lease, waiting_on_run_id = run C (joined from node_leases when read), waiting_since
  EC->>R: task.status.updated:v1 (run C, table_a, succeeded)
  R->>ST: consume (run-controller-task-status-updated)
  Note over ST,PG: Run.RecordAttemptReport (run C) — table_a succeeded, the tasks it readies take their leases,<br/>then ReleaseLease deletes the table_a row<br/>the statement trigger sends pg_notify('node_leases'), delivered at the commit
  PG-->>W: notification on node_leases (else the 60 s pass, or the attempt reconcile's pass)
  W->>PG: RepairEnded (nothing to repair), Grantable → run S's table_a task, the oldest waiter of the free node
  Note over W,PG: one transaction — LoadRunForUpdate(run S), Run.GrantLease: TakeLeaseForWaiter inserts the row for run S's task<br/>MarkDispatched (wait_reason and lease_wait_since cleared), attempt 0 added with that time as its task_ready_at, TaskDispatched, progress clock<br/>SaveRun, run_controller_outbox task.dispatch:v1
  ST->>R: (relay) publish task.dispatch:v1 (run S, table_a)
  R->>EC: consume — table_a's Job of run S starts only now (Flow 1)
  EC->>R: task.status.updated:v1 (run S, table_a, succeeded)
  R->>ST: consume — Run.RecordAttemptReport (run S): task succeeded, lease released, run S succeeded
```

Step by step:

1. Run C's `table_a` is dispatched with attempt 0 and holds the node's lease while its Job runs.
2. Run S is created while it does.
   `Run.Start` stores run S's task and asks for its lease: the node is held, so the task is made to wait.
   It stays `pending` with `wait_reason` `node_lease` and `lease_wait_since`, has no attempt and sends no dispatch.
   Run S is `running`; its progress clock holds the instant it was planned, and the wait does not move it.
3. A read of the task (`ListTasks`), the run graph (`GetRunGraph`) or the node's history (`ListNodeTasks`) shows the wait: `wait_reason`, `waiting_since` and `waiting_on_run_id`, the run whose task holds the lease, which is read from `node_leases` at that moment.
4. The report that ends run C's `table_a` deletes the lease in its own transaction, after the transaction has taken the leases of the tasks it dispatches.
   The delete notifies the `node_leases` channel when the transaction commits, which wakes the lease waker.
5. The waker's pass repairs the leases of ended tasks (none here) and reads, for each free node, its oldest waiter (of the node's own tenant) whose run is `running`: run S's task.
   It grants it in a transaction of its own: the run is locked, the lease is taken for the task, the task becomes `dispatched` with its attempt 0 and a `task.dispatch:v1` goes to `run_controller_outbox`.
   The wait is observed in `continuo_node_lease_wait_seconds`, as it is when the attempt reconcile's stall check grants a node under the lock of a run it would otherwise fail.
6. execution-controller accepts the dispatch and runs the Job; the Job of run S starts after the Job of run C has finished.
   Each success records the version it loaded in `node_materializations`, so the row ends naming the later writer.
   The report that ends run S's task releases its lease.

Neither lease is left for the waker's repair: each task releases its own in the report that ends it, and `continuo_node_leases_repaired_total` stays where it was.
When a wait is on a node whose holder is in flight, or behind an older waiter of a running run, the run is not stalled (Flow 8); when the node is free, the waker grants it before the stall scan and, for a node the waker has not reached, the stall check grants it under the run's lock.

## 10. Rebase from Failed/Cancelled Run

A new run on the source's schedule that restarts the source from its failure on the live release: it re-executes the source's tasks that did not succeed, the live schedule's nodes the source never ran, every node below those and, with `include_changed_upstream`, every changed node upstream of what it re-executes, while inheriting every other success.
A node is changed when its `content_hash`, `node_type`, `secret_ref` or upstream nodes differ between the live release and the release the source's result for the node was built on — the source's release for a node the source ran, the release of the run that ran it for a success the source inherited; `image_tag` alone is not a change.
A view of another schedule that the source rebuilt below a seed or a Python node is looked up in both releases, so a node that reads it is not changed for it.
Such a view is a task of the rebase only when the source did not finish its rebuild or the rebase creates the table above it again.
The changed nodes upstream are looked for among the tasks of the rebase, so one that is upstream only through a view of another schedule whose rebuild finished is neither listed nor executed.
The ui previews the selection before it confirms, and the trigger names the release it previewed.
The source run is never mutated; the schedule's run history grows by one row per rebase trigger.

```mermaid
sequenceDiagram
  participant U as user/API client
  participant UI as ui (BFF)
  participant ST as run-controller (gRPC)
  participant R as Redis
  participant EC as execution-controller

  U->>UI: GET /api/runs/{src_run_id}/rebase-preview?include_changed_upstream=true|false
  UI->>ST: PreviewRebase(source_run_id, include_changed_upstream)
  Note over ST: runreads.RebasePreviewer — GetRun(source) (absent → NotFound), Run.CanBeRebaseSource (else FailedPrecondition)<br/>an active run does not refuse a preview<br/>transaction, rolled back: Planner.Rebase (no expected release, LiveStamp takes the topology lock) → runplan.Rebase.Preview<br/>RunReadRepository.LastSuccessDurations(changed nodes)
  ST-->>UI: PreviewRebaseResponse { release_id, promotion_seq, counts by reason, changed_nodes }
  UI-->>U: 200 preview (last_success_seconds null when never succeeded)
  U->>UI: POST /api/runs/{src_run_id}/rebase { request_id, include_changed_upstream, expected_release_id }
  UI->>ST: StartRebase(request_id, source_run_id, include_changed_upstream, expected_release_id)
  Note over ST: RunCommands.StartRebase → commands.Once (claim the request id) → StartRebaseHandler.HandleInTransaction<br/>GetRun(source) — absent → NotFound<br/>Run.CanBeRebaseSource — terminal FAILED|CANCELLED, ≥1 non-SUCCEEDED task, else FailedPrecondition<br/>EnsureNoActiveRun — no active run on the source's schedule_name, else FailedPrecondition
  Note over ST: one transaction — Planner.Rebase: LiveStamp (topology lock), a non-empty expected_release_id other than the live release → ErrLiveReleaseMoved before anything else is read<br/>the source must name a release and each source task a node_key (else ErrSourceHasNoRelease)<br/>TaskCollection.RunReleasesOf(root tasks of the inherited source tasks) → each source task's BuiltOn release<br/>Graph(each BuiltOn release, source task keys) + ScheduleGraph(live release, source's schedule_name) + Graph(live release, that schedule's nodes and the nodes the source held beyond it) → runplan.Rebase{Source, SourceGraphs, LiveUpstreams, IncludeChangedUpstream}.Preview (the plan it confirms is the one a preview shows)
  Note over ST: an unknown-external node of a graph is left out first (never a task, never a new arrival, and its edge changes no node's upstreams)<br/>seed = source tasks that did not succeed and whose node the live graph holds ∪ nodes of the live graph the source never ran<br/>executed = seed ∪ every descendant of it<br/>with include_changed_upstream also every changed ancestor of an executed node and its descendants, repeated until none is left out<br/>inherited = every other source success the live graph still holds — stored SUCCEEDED with inherited_from_task_id (root-resolved, chain depth ≤ 1)<br/>dropped = source tasks whose node the live graph no longer holds (left out of the run)
  Note over ST: NewDerivedRun(kind=rebase, source_run_id, live release stamp, source's operation) + SaveRun<br/>Planner.Start — tasks stored, each executed task with no pending upstream in the plan takes its node's write lease (or waits for it, Flow 9a) and, holding it, is dispatched → attempt 0 + task.dispatch:v1 in run_controller_outbox<br/>source row left untouched
  alt live release is not expected_release_id (ErrLiveReleaseMoved)
    ST-->>UI: FailedPrecondition "the live release changed#59; preview again" (commandError) — transaction rolled back, no run
    UI-->>U: 409 { code: "release_moved" } — the dialog previews again
  else selection refused (ErrRerunOfTestUnsupported, ErrNothingToRerun, ErrInvalidNodeType, ErrEmptySelection, ErrSourceHasNoRelease)
    ST-->>UI: FailedPrecondition (commandError) — transaction rolled back, no run
    UI-->>U: 409
  else planned
    ST-->>UI: StartRebaseResponse { run_id, schedule_name }
    UI-->>U: 200 OK
    ST->>R: publish task.dispatch:v1 (per task dispatched, via pkg/outbox.Processor)
    R->>EC: consume task.dispatch:v1
    Note over EC: identical to Flow 1 from here<br/>deployments (pending) + queued report → deployer.Dispatcher claim (reserved) → launch: handed to the tenant's worker, starting → the worker creates and follows the Job (it reports running when the main container starts, running) → once no pod of the attempt can run again, its exit record records the outcome, releases the slot (done) and writes the final report
  end
```

> Differences vs. Flow 4 (rerun): rebase reads the source schedule's graph on the **live** release, so new arrivals, their descendants, topology drift and (as an option) changed upstream nodes land in the run, and the run is stamped with the live release; rerun reads strictly the source's own release restricted to the source's tasks.
> Rerun runs in `StartRerunHandler` and rebase in `StartRebaseHandler`, over one shared transaction body; both use `Planner.Start` and the `task.dispatch:v1` dispatch path, and both refuse a test-operation source.

## 11. dbt release check Release (Validate-Then-Promote)

A candidate dbt release targets a single dbt project: that team's CI submits a one-project candidate through `ui`'s public API (Flow 11c).
`release-controller` runs the release through its legs in order — **compile** (dbt compile to produce the changed project's manifest), the parse (Phase 2), **table check** (only when the plan builds a table from its production shape: ask each project that owns such a table, with its own login, which of those tables production holds, so a table production lacks is built from its own code instead), **seed_build** (create the table of any new/changed dbt seed, and of any seed production lacks, in the candidate schema, with production's types and no rows), and **validation** (an empty build of every changed node and every node below it, beside an empty table of the production shape of each table those nodes read, and a check of each seed the seed build created) — and swaps production only if every leg passes.
A failure on any leg emits a uniform `release.rejected:v1` event with a `stage` field and a `per_node` array; `remediation` consumes every rejection and builds a `FailureEvidence` appropriate to the stage.
`release-controller` owns the lifecycle, holds the live release (its id and a reference to its topology artifact) and the production pointers (one per project: its live manifest key + kind + image tag + release id).
Releases run a FIFO queue: one release is active at a time, each terminal outcome advances the next, and each promotion refreshes the changed project's production pointer.

A candidate for a **python** project follows the same queue and Phases 2–6 below, but skips Phase 1b entirely: its CI uploads the `odcs-bundle.json` that `continuo-runtime pack` wrote from its ODCS contracts (kind `python`), not `manifest.json`, to the canonical key before it submits the release, so on activation `release-controller` transitions the release straight from Received to Parsing and emits `release.requested:v1` directly — there is no `compile.requested:v1`/`compile.completed:v1` round trip and no `compile` leg or `compile`-stage rejection for it.
Phase 4 also differs per node kind: a changed-closure python node validates via `build_from_columns` (a JSON spec of declared reads + output columns) rather than `build_from_sql`.
See `docs/arch/components/release-controller.md` (Processing Logic → `POST /releases`) and `docs/arch/components/execution-controller.md` (`LegRecipe`) for the full per-kind behavior.

```mermaid
sequenceDiagram
  participant CI as CI deploy
  participant UI as ui
  participant S3 as S3
  participant RC as release-controller
  participant R as Redis
  participant MC as topology-controller
  participant EC as execution-controller
  participant CAT as catalog
  participant ST as run-controller
  participant RM as remediation

  Note over CI,RC: Phase 1 — submit (one project per release)
  CI->>UI: POST /api/v1/releases {project, release_id, image_tag, image_digest, bootstrap?, rebaseline?} (bearer: GitHub Actions OIDC token, Flow 11c)
  UI->>RC: POST /releases {project, release_id, image_tag, image_digest, bootstrap?, rebaseline?, repo, commit_sha}
  Note over RC: create Received release for this project (idempotent on release_id)<br/>FIFO queue advance → Compiling<br/>refuse a dbt or python release without image_digest (400, naming the project)<br/>record changed_project, its image (image_tag, image_digest), repo, commit_sha<br/>release_controller_outbox INSERT for compile.requested:v1
  RC->>R: publish compile.requested:v1 {release_id, project, image_tag, image_digest?, bucket, candidate_schema}<br/>(envelope tenant_id = default, the tenant every leg runs for)

  Note over EC,RC: Phase 1b — compile (changed project's manifest is compiled first)
  R->>EC: consume compile.requested:v1
  Note over EC: the compile Job's recipe (LegRecipe) handed to the tenant's worker in the launch's transaction, every container one plain command, no shell:<br/>initContainer "mask-setup" copies mask and continuo-dbt into the pod, every container with a secret role runs under mask, "extras-script" (s3-sidecar) copies compile_extras.py into /shared,<br/>"compile" runs the resolved compile command through continuo-dbt with DBT_TARGET_PATH=/compile-target (a scratch emptyDir),<br/>and continuo-dbt then writes each node's compiled code into one archive beside the manifest (compiled_code_unwritten when it cannot),<br/>"compile-extras" (team image, no warehouse login) runs compile_extras.py with the team image's python3, writing compile-extras.json:<br/>each seed's file SHA-256, CSV header and column types, the dbt_project.yml flags, the installed dbt package versions,<br/>and seed-checks.tar: one seed check file per seed (its CSV text, delimiter and declared column types),<br/>then per context (prod, candidate) "parse-ctx" exports the parse cache into /parse-ctx-target,<br/>"parse-ctx-rehearsal" parses again with its debug log in a file, and "parse-ctx-check" (s3-sidecar) reads that log<br/>(the rehearsal gate — fails parse_rehearsal_failed if partial parsing is disabled or the project re-parses under run-pod conditions),<br/>the last container being the pod's main container,<br/>the worker stamps and stages out manifest.json, the archive and both parse caches (a fix's compile only the candidate one), and compile-extras.json and seed-checks.tar with no stamp, and execution-controller stores them, each beside its stamp,<br/>each member of the archive as an object of its own under compiled/, with its own stamp, and each seed check file under tenants/<tenant>/seed-checks/{id}/project/<br/>the worker's exit record settles the node → aggregate compile.completed:v1
  EC->>R: publish compile.completed:v1 {release_id, status, per_node[{node_id, status, dbt_log_uri, attempt_id?, failed_container?, failure_reason?}]}
  R->>RC: consume compile.completed:v1
  alt compile failed
    Note over RC: RecordStageResults("compile") + Reject(reason) where reason is compile_failed,<br/>parse_rehearsal_failed (failed_container is a parse-export container, parse-ctx, parse-ctx-rehearsal or parse-ctx-check), or<br/>artifact_upload_failed (failed_container is stage-in, stage-out, mask-setup, or upload of a compile Job an earlier version created before the upgrade,<br/>or failed_container is compile with the failure_reason compiled_code_unwritten), derived from failed_container and failure_reason<br/>emit release.rejected:v1 {release_id, stage="compile", reason, failing_nodes,<br/>per_node[{node_id,status,dbt_log_uri,run_results_uri}], repo, commit_sha,<br/>code_bundle_uri=""} (empty: no parse has happened yet)
    RC->>R: publish release.rejected:v1
    RC->>R: publish release_check.finished:v1 {check_kind="candidate", outcome="rejected", ...}
    R->>RM: consume release.rejected:v1
    alt reason is parse_rehearsal_failed or artifact_upload_failed
      Note over RM: continuo-internal failure, not a model defect — no FailureEvidence built,<br/>no classification_decision row, no heal.triggered:v1 (excluded before classification)
    else reason is compile_failed
      Note over RM: stage="compile" → SourceCompile — ExtractDbtFilePath(log) → file_path<br/>classify + emit ONE heal.triggered:v1 whose nodes[] carries file_path (no candidate SQL)
    end
  else compile ok
    Note over RC: TransitionFromCompiling → Parsing, manifest set and images (project → image tag and digest, the changed project's plus every other project's production pointer's) were assembled at activation and ride on release.requested
    RC->>R: publish release.requested:v1 {release_id, manifest_keys, image_tags, image_digests}
  end

  Note over MC,RC: Phase 2 — candidate parse
  R->>MC: consume release.requested:v1
  MC->>S3: download each manifest named in manifest_keys (explicit key list), and the compile-extras.json beside each dbt manifest<br/>(404 or 403 → no extras, any other error → message not ACKed)
  Note over MC: each manifest_keys entry's kind (dbt manifest / Python bundle) selects the parser<br/>both produce the same ManifestNode shape, so every later step is kind-blind<br/>a Python bundle is read strictly (a newer continuo-contracts, another project or two contracts of its own with one id → failure_kind=invalid_artifact),<br/>then each ODCS contract on its own with continuo-contracts: strict YAML, the cached schema check, the rules, the node, whose unique id must equal the contract id<br/>an invalid contract becomes a failed node of kind invalid_contract, held for the resolve<br/>a manifest node, test or hook of a shape the hashing cannot read (not an object, a compiled_code that is not text, a depends_on that is not an object) → failure_kind=invalid_artifact<br/>parse dbt model/seed/snapshot nodes (a versioned model is one node per version, table_name name.vN), or the node of each valid Python contract<br/>generate the ODCS contract of each dbt node a gate keeps from the node and its tests (continuo-contracts dbt.generate, the contract_generation stage) and check it (contract_validation), then read the node's schema, table, relation, project, kind, schedule, criticality, owner, file, materialization and timeout back from the contract<br/>a seed the compile extras name is also compared with its CSV header, and a column that only one of the two lists has is a difference<br/>a dbt contract the library cannot generate, a contract with issues or a seed whose header and declared columns differ becomes a failed node of kind invalid_contract, held for the resolve<br/>a dbt node with no owner, tagged local_stub, or untagged and of an installed dbt package (the project is metadata.project_name, else the declared project) is left out<br/>a model or snapshot of the project with an owner and no tag is a dormant node with an empty schedule, a seed of the project with no tag takes the schedule seed<br/>dbt content_hash = fold4(source, shared, config, compiled): source = normalised raw_code (model, snapshot),<br/>the seed file's SHA-256 from the compile extras (else dbt's checksum), or the masked compiled SQL (test)<br/>shared = shared_fold of the macros, functions, unit tests and project units it runs<br/>config = SHA-256 of the canonical hashed config, compiled = SHA-256 of the masked compiled SQL (model, snapshot)<br/>python content_hash = fold3(CI source_hash, CI shared_code_hash, projection_hash of its code projection)<br/>a malformed compile-extras.json, extras of another project or a refused hash input → failure_kind=invalid_artifact<br/>resolve upstreams via sqlglot through the relation each node writes (qualified refs only — dbt compiled SQL or python declared reads),<br/>a CTE named like an ephemeral model of the reader's project makes that model an upstream<br/>once every node has resolved, each table a node reads and no node builds (a table a node writes under its declared or its resolved name, a system relation of the install's warehouse engine and a table only a dbt test reads are not) becomes one unknown-external node, keyed schema.table, and each reader gains an edge to it<br/>dbt: no candidate object, each dbt node names its manifest_unique_id and manifest_release_id (the release whose compile Job wrote its manifest and compiled SQL)<br/>a contract that names a table it cannot list as schema.table (a dbt node's compiled SQL or declared reads, a Python node's read queries) → a failed node of kind invalid_contract<br/>store each contract (normalise_dbt for a dbt node, normalise_python for a Python node, with the tables its SQL or reads name) and hash it (contract_hash), leaving out every contract whose unique id more than one node declares (two projects), so the release still publishes ok and release-controller rejects it as duplicate_table<br/>python: upload the validation spec {reads (the declared read queries as written), output_columns, config} → S3 tenants/<tenant>/candidate-sql/{release_id}/candidate_{unique_id}.json<br/>(upload failure is fatal, failure_kind=internal)<br/>build one code-bundle document (contract_version 1) → S3 code-bundles/{release_id}/bundle.json<br/>(runs only after every python node's validation spec has uploaded)<br/>write the contract bundle once (canonical JSON of every stored contract, gzipped) → S3 tenants/default/topologies/{release_id}/contracts.json.gz,<br/>kept as it is when an earlier parse of the release already wrote it, SHA-256 of the stored bytes<br/>join release.requested image_tags onto each node by project_name (a request without image_tags fails the release, failure_kind=internal)<br/>write the topology artifact (gzipped canonical JSON of every node, dbt-test and unknown-external nodes included — an unknown-external node has no candidate object and no code-bundle entry) → S3 tenants/default/topologies/{release_id}/topology.json.gz, SHA-256 of the stored bytes<br/>(an upload connection error or 5xx pauses the consumer and retries without rejecting the release. Any other upload error is fatal, failure_kind=internal)
  alt a node's SQL does not parse / references an unqualified relation / a dbt or Python contract is invalid
    MC->>R: publish release.parsed:v1 {status=failed, failure_kind, continuo_contracts, parse_ms, contracts_ms, detail, failed_nodes[]}
    R->>RC: consume release.parsed:v1 (failed)
    Note over RC: store continuo_contracts and the parse timings (parse_ms, contracts_ms) on the check<br/>reason ← failure_kind (invalid_sql | unqualified_reference | invalid_contract | invalid_artifact | internal_error), RecordStageResults("parse") one failed row per failed node,<br/>each carrying node_id, status, file_path, node_type and the parser's own detail — the leg has no log, so GET /releases/{id} serves that text as the failure's evidence →<br/>release.rejected:v1 {stage="parse", per_node[]: kind, detail, file_path, project, node_type}, advance queue
    RC->>R: publish release_check.finished:v1 {check_kind="candidate", outcome="rejected", ...}
  else parsed and uploaded ok
    MC->>R: publish release.parsed:v1 {status=ok, topology_uri, topology_sha256, node_count, code_bundle_uri, contract_bundle_uri, contract_bundle_sha256, continuo_contracts, parse_ms, contracts_ms, contracts_by_family} (no node list)
    R->>RC: consume release.parsed:v1 (ok)
    Note over RC: load the artifact from topology_uri through the verifying store (checksum against topology_sha256)<br/>missing object or checksum mismatch → Reject(internal_error)<br/>S3 connection error / 5xx → pause and retry<br/>record only the reference on the check (candidate_topology_uri, candidate_topology_sha256, candidate_node_count) and code_bundle_uri<br/>store the contract bundle reference, continuo_contracts and the parse timings (parse_ms, contracts_ms, contracts_by_family)<br/>every later read of the topology goes through the store, which caches the decoded artifact<br/>candidate artifact URIs are derived: a dbt model/snapshot/test's compiled SQL s3://{bucket}/{project}/{manifest_release_id}/compiled/{manifest_unique_id}.sql,<br/>a python node's spec s3://{bucket}/candidate-sql/{release_id}/candidate_{unique_id}.json,<br/>a dbt seed's seed check file s3://{bucket}/seed-checks/{release_id}/{project}/{manifest_unique_id}.json when this check's compile wrote its manifest,<br/>none for any other seed or an unknown-external node
  end

  Note over RC: Phase 3 — change detection + gate
  alt DuplicateClaims(topology) non-empty
    Note over RC: two independent checks run unconditionally and merge into one result —<br/>a RELATION collision: two or more nodes write the same physical relation, grouped by<br/>resolved_relation_id (a dbt node's alias, when it has one, else its declared name — falls<br/>back to unique_id when a node carries no resolved_relation_id), so two differently-named<br/>nodes that alias to the same table still collide — the second write would silently overwrite<br/>the first the moment either lands in the live release<br/>an IDENTITY collision: two or more nodes share a unique_id without all resolving to the<br/>same relation — every downstream lookup keyed on unique_id (the code bundle, the candidate<br/>artifact store, NodeRegistry, catalog's :Node MERGE) sees only one of them,<br/>silently erasing the other from the graph, the code bundle, and the artifact store, whether<br/>or not their relations also collide<br/>checked above every path that can promote — bootstrap below, nothing-to-validate below,<br/>and the post-validation promotion (the seed-build leg never promotes)<br/>an unknown-external node is skipped by both checks — nothing builds its table<br/>Reject(reason=duplicate_table, stage-less)<br/>per_node carries a rename target/competitor pair only for a two-claimant RELATION collision<br/>an identity collision, or a three-or-more-way relation collision, is named in<br/>error_detail/failing_nodes but gets no per_node entry<br/>also stamps code_bundle_uri (parse already succeeded by this point)
    RC->>R: publish release.rejected:v1
    RC->>R: publish release_check.finished:v1 {check_kind="candidate", outcome="rejected", ...}
  else a node of the releasing project asks for more than the maximum Job size the worker told
    Note over RC: Reject(job_size_over_maximum), not healable, naming each such node, what it asks for and the maximum<br/>(no maximum told yet → nothing is judged)
    RC->>R: publish release.rejected:v1 {release_id, reason, error_detail, failing_nodes, repo, commit_sha, code_bundle_uri}
    RC->>R: publish release_check.finished:v1 {check_kind="candidate", outcome="rejected", ...}
  else bootstrap:true OR nothing to validate (in-set empty)
    Note over RC: promote directly (skip validation) — the same trivial pass a fix's release<br/>check takes over an empty in-set (Flow 11a), landing here on the candidate terminal instead<br/>take next promotion_seq, the live release ← candidate topology artifact reference<br/>upsert the changed project's production pointer, transition Promoted
    RC->>R: publish release.promoted:v1 {release_id, promotion_seq, topology_uri, topology_sha256, changed_node_ids, ..., code_bundle_uri, contract_bundle_uri, contract_bundle_sha256, bootstrap, rebaseline}
    RC->>R: publish release_check.finished:v1 {check_kind="candidate", outcome="promoted", ...}
  else has changed nodes
    Note over RC: changed = content_hash diff vs the live release's topology artifact<br/>(empty live release / new node ⇒ treated as changed, except an unknown-external node, which is never changed)<br/>inSet = PlanValidation(changed), planned as if production held every table: rebuilt = changed + downstream,<br/>fromProd = each table a rebuilt node reads directly, built from its production shape (cross-project), nothing above it<br/>(an unknown-external node is never built)
    opt the plan builds a table from its production shape (TablesToCheck not empty)
      Note over RC: transition CheckingTables<br/>TablesToCheck: every buildable node above the rebuilt nodes that the plan does not rebuild, grouped by the project that owns it
      RC->>R: publish table.check.requested:v1 {release_id, project, fix, projects[{project_name, tables[{unique_id, schema_name, table_name}]}]}
      R->>EC: consume table.check.requested:v1
      Note over EC: 1 tx: one table_check row per project, pending (no candidate schema, no schema Job), deduplicated per release<br/>each row's recipe (VALIDATION_IMAGE, VALIDATION_OP=tables_exist, TABLES, the warehouse role of that project, never the releasing project's) handed to the worker<br/>its exit record settles the row, the tables_exist answer kept in facts.tables → aggregate table.check.completed:v1
      EC->>R: publish table.check.completed:v1 {release_id, status, per_node[{node_id = project, status, tables[{schema, name, present}], error_detail?}]}
      R->>RC: consume table.check.completed:v1
      alt a table check Job failed
        Note over RC: RecordStageResults("table_check") + Reject(production_tables_not_checked, or recipe_refused when the worker refused a recipe, or job_out_of_memory when a Job was killed at its memory limit), not healable<br/>detail: Could not learn which tables production holds: the table check of other (warehouse_unreachable: connection refused) failed.<br/>emit release.rejected:v1 {release_id, stage="table_check", reason, error_detail, repo, commit_sha, code_bundle_uri} (no node), and the check ends here
        RC->>R: publish release.rejected:v1
        RC->>R: publish release_check.finished:v1 {check_kind="candidate", outcome="rejected", ...}
      else every project answered
        Note over RC: RecordStageResults("table_check"), store missing_production_tables (the asked tables production lacks)<br/>inSet = PlanValidation(changed, missing): a table a rebuilt node reads that production lacks is rebuilt from its own code,<br/>with its own project's login, and the tables it reads join the plan by the same rule<br/>every later leg plans from the stored set
      end
    end
    alt a rebuilt node has a direct upstream absent from the candidate topology (checked on the plan the table check fixes too)
      Note over RC: Reject(unbuildable_cross_project_upstream)
      RC->>R: publish release.rejected:v1
      RC->>R: publish release_check.finished:v1 {check_kind="candidate", outcome="rejected", ...}
    else the plan rebuilds a seed (new or changed, or one production lacks)
      Note over RC: transition SeedBuilding
      RC->>R: publish seed.build.requested:v1 {release_id, per changed-seed node}
      R->>EC: consume seed.build.requested:v1
      Note over EC: 1 tx: seeds → deployments (mode=seed_build) gated + schema Job try 1 (schema_create) + its Run intent to the tenant's worker<br/>the worker creates the candidate schema → exit record → the gate opens (3 failed tries, or 1 the worker refused, that got no machine in time or that was killed at its memory limit → every seed skipped,<br/>seed.build.completed:v1 {candidate_schema_not_created, recipe_refused when refused, job_out_of_memory when killed, error_detail} → Reject(candidate_schema_not_created, or recipe_refused, or job_out_of_memory), not healable)<br/>each changed seed's recipe (the resolved seed_build command run through continuo-dbt --empty-seed=engine, DBT_TARGET_SCHEMA=candidate, the candidate parse cache staged by the worker) handed to the worker<br/>dbt creates the seed's candidate table with production's types and inserts no row<br/>its exit record settles the node → aggregate seed.build.completed:v1
      EC->>R: publish seed.build.completed:v1 {release_id, status, per_node[{node_id,status,dbt_log_uri,attempt_id?}]}
      R->>RC: consume seed.build.completed:v1
      alt seed_build failed
        Note over RC: RecordStageResults("seed_build") + Reject(seed_build_failed)<br/>emit release.rejected:v1 {release_id, stage="seed_build", reason, failing_nodes,<br/>per_node[{node_id,status,dbt_log_uri,run_results_uri}], repo, commit_sha,<br/>code_bundle_uri, candidate_schema}
        RC->>R: publish release.rejected:v1
        RC->>R: publish release_check.finished:v1 {check_kind="candidate", outcome="rejected", ...}
        R->>RM: consume release.rejected:v1
        Note over RM: stage="seed_build" → SourceSeed — ExtractDbtFilePath(log) → file_path<br/>classify EVERY failed seed + emit ONE heal.triggered:v1 carrying them all,<br/>an infra-dropped one marked unfixable (no candidate SQL)
      else seed_build ok
        Note over RC: TransitionFromSeedBuilding → Validating, the validation set stays whole<br/>each built seed gets validation_op check_seed, candidate_artifact_uri its seed check file,<br/>and the nodes below it wait for its check
        RC->>R: publish validation.requested:v1<br/>{candidate_schema=_candidate_{id}, per node:<br/>node_type, image_tag, image_digest when set, candidate_artifact_uri, candidate_tables, upstream_node_ids, relation_name when set}
      end
    else buildable, no changed seeds
      Note over RC: transition Validating
      RC->>R: publish validation.requested:v1<br/>{candidate_schema=_candidate_{id}, per node:<br/>node_type, image_tag, image_digest when set, candidate_artifact_uri, candidate_tables, upstream_node_ids, relation_name when set,<br/>manifest_unique_id, original_file_path and asked size for a node of build_from_sql}
    end
  end

  Note over EC: Phase 4 — self-contained validation (one empty-build Job per node, gated in dependency order)
  R->>EC: consume validation.requested:v1
  Note over EC: 1 tx: per node → deployments (mode=validation), under the envelope's tenant, gated<br/>+ schema Job try 1 (schema_create: ensure_schema on _candidate_{id}), pending until the dispatcher claims it for the tenant's worker<br/>(inbound dedup is per-release; no transaction waits for the schema Job)
  Note over EC: the worker's exit record of the schema Job → the gate opens: roots → pending, nodes with upstreams → blocked<br/>a failed try → the next, 5 s then 10 s later (dispatcher hands it to the worker)<br/>3 failed tries, or 1 the worker refused, that got no machine in time or that was killed at its memory limit → every node skipped, validation.result:v1 kind=complete {candidate_schema_not_created, recipe_refused when refused, job_out_of_memory when killed, error_detail}<br/>→ release-controller rejects candidate_schema_not_created, or recipe_refused, or job_out_of_memory (not healable, no remediation)
  loop claim pending rows, launch them, unblocking downstream as upstreams settle ok
    Note over EC: claim — lock admission_capacity, count the Job capacity each tenant holds, mark due rows reserved (per tenant candidate and production rows alternate, releases take turns, the tenant holding fewer Jobs first)<br/>launch, one transaction per row — the node's recipe (LegRecipe) and file places go into a Run intent for the tenant's worker, reserved → starting
    Note over EC: build_from_sql (changed dbt model or snapshot), the empty run: the worker's stage-in step stages the node's compiled SQL at /candidate/compiled.sql,<br/>empty-sql (the runtime, no login) points each table of CANDIDATE_TABLES at the candidate schema, refuses anything but one read query<br/>and writes a select over it that returns no row → a snapshot only: copy-production creates it empty, with production's columns →<br/>dbt-empty-run (the team image, continuo-dbt) runs the project's run or snapshot command on that select, DBT_TARGET_SCHEMA={candidate}, no hook, no grant →<br/>the runtime reads the columns of the table dbt created, and for a model compares their sizes with those its SQL gives:<br/>a column of an enforced dbt contract too small for its SQL fails the node (contract_too_small), one that may be gives a warning<br/>(TABLE_NAME = the node's relation_name when set, else its table_name, for every op)<br/>build_from_columns (changed python node): the worker stages the spec (declared reads + output columns) at /candidate/spec.json → EXPLAINs each read pointed at the candidate schema, creates the empty typed table from the spec<br/>check_binds (changed dbt-test node): staged like build_from_sql, but EXPLAINs the query against the candidate schema and creates nothing<br/>a staged file that is not stored fails the node candidate_object_missing at the stage-in step<br/>check_seed (a seed the seed build created with no rows): the worker stages its seed check file at /candidate/seed.json →<br/>confirms the table holds no row, checks each CSV value against its column's type, writes nothing<br/>build_from_prod: single validation container, no file → build an empty table shaped like the prod table<br/>(unchanged upstreams of every kind, unchanged seeds included, that production holds use build_from_prod)<br/>a table production lacks is rebuilt from its own code by the op of its kind, with its own project's login
    Note over EC: the worker creates and follows the Job, reports the main container's start (starting → running)<br/>a start error, the machine timeout or the start timeout ends the Job, and its exit record says why<br/>the node then fails
    EC->>S3: store the runner's log the worker delivers (outside any transaction)
    Note over EC: on the worker's exit record — outcomes.Recorder.Record, in the transaction that stores the record,<br/>with the release and node of the deployment row:<br/>RecordOutcome (outcome set, → done, capacity released, dispatcher woken),<br/>then gating — ok unblocks ready downstream,<br/>non-ok skips all reachable downstream
    EC->>R: publish validation.result:v1 kind=node (per node, as it settles, under the leg's tenant)<br/>{kind:"node", release_id, stage="validation", node_id, status, dbt_log_uri?, run_results_uri?, attempt_id? (the attempt whose log the customer's bucket holds), duration_ms?, detail? (a failed node's message), warnings? (what may fail a later run)}
    R->>RC: consume kind=node → upsert per_node_results (read model)
  end
  Note over EC: per-release advisory lock + emission sentinel (exactly-once):<br/>when every node has an outcome (none still pending, blocked, reserved, starting, running or terminating) → build decision
  EC->>R: publish validation.result:v1 kind=complete (emitted last — it alone ends the release, so delivery order does not matter)<br/>{kind:"complete", release_id, aggregate_status, per_node[every node's result again, by node id], candidate_schema}

  Note over RC: Phase 5 — promote or reject
  R->>RC: consume kind=complete
  Note over RC: load release FOR UPDATE — the message's per_node takes the place of the stored per_node_results (stage="validation")<br/>a kind=node message that arrives later changes nothing
  alt every stored node ok and aggregate_status=ok
    Note over RC: take next promotion_seq, the live release ← candidate topology artifact reference<br/>upsert the changed project's production pointer, transition Promoted
    RC->>R: publish release.promoted:v1 {release_id, promotion_seq, topology_uri, topology_sha256, changed_node_ids, ..., code_bundle_uri, contract_bundle_uri, contract_bundle_sha256, bootstrap, rebaseline}
    RC->>R: publish release_check.finished:v1 {check_kind="candidate", outcome="promoted", ...}
  else any stored node failed / aggregate_status not ok
    Note over RC: Reject using stored per-node results<br/>a failed node validation built from production (build_from_prod) failed on its production table, not on the release's code<br/>a table production lacks, rebuilt from its own unchanged code, counts the same way<br/>only such upstreams failed → upstream_build_from_prod_failed (not healable), failing_nodes = those nodes, the detail asks to run them and release again<br/>(for a table production lacks: Could not build X from its code, and production has no table for it. Run it, then release again.)<br/>a node built from the release's code failed too → validation_failed, failing_nodes leave those upstreams out, the detail ends with the same request<br/>no such upstream failed → validation_failed<br/>emit release.rejected:v1 {release_id, stage="validation", reason, failing_nodes,<br/>per_node[{node_id,status,dbt_log_uri,run_results_uri,candidate_artifact_uri,<br/>node_type,file_path,project,validation_op}], repo, commit_sha,<br/>code_bundle_uri}
    RC->>R: publish release.rejected:v1
    RC->>R: publish release_check.finished:v1 {check_kind="candidate", outcome="rejected", ...}
    R->>RM: consume release.rejected:v1
    Note over RM: a reason the contract marks not healable (upstream_build_from_prod_failed among them) → no evidence, nothing recorded<br/>stage="validation" → SourceValidation — node_type/file_path/project/changed_ancestors carried directly from the payload<br/>a node whose validation_op is build_from_prod is never evidence<br/>classify EVERY other failed node + emit ONE heal.triggered:v1 carrying them all, an infra-dropped one marked unfixable<br/>(forwarded verbatim — the agent falls back to catalog GetNodeLocation only when file_path is absent)
  end
  Note over RC: advance FIFO queue

  Note over CAT,ST: Phase 6 — production swap
  R->>CAT: consume release.promoted:v1 (catalog-release-topology group)
  Note over CAT: envelope with no tenant_id → ErrPermanent, dead-lettered<br/>processed-message marker found → acknowledged, nothing read<br/>load topology_uri through the verifying store (checksum against topology_sha256)<br/>missing object → retry — checksum mismatch → ErrPermanent, dead-lettered
  Note over CAT: PromoteRelease (Neo4j, 1 tx for the envelope tenant) — lock the backup gate (lease held → back off),<br/>then lock :Meta current_release and compare promotion_seq:<br/>seq > live → apply — equal seq, same release → redelivery, no-op — lower → stale, no-op<br/>apply = retire, never delete:<br/>retire each :Node not in the release (active=false, retired_at) and delete its outgoing :DEPENDS_ON<br/>MERGE release nodes (node_type, image_tag, schedule_name), active=true — an unknown-external node merges like any node (node_type unknown-external, empty project_name), and one that a later release builds changes type in place<br/>rebuild :DEPENDS_ON among live nodes (each reader of an unknown-external node depends on it)<br/>SET :Meta current_release = release_id + promotion_seq<br/>CREATE the processed-message marker, commit
  R->>CAT: consume release.promoted:v1 (catalog-release-versions group)
  Note over CAT: processed-message marker found → acknowledged, nothing read<br/>GET code_bundle_uri → code-bundles/{release_id}/bundle.json<br/>(absent → retry via PEL — undecodable → ErrPermanent, dead-lettered)<br/>checked against the topology artifact (same release, same content_hash per node)<br/>batches of 100 nodes, one tx each behind the backup gate, the marker in the last<br/>a bundle node with no :Node yet → created inactive from the artifact (the swap makes it live)<br/>an unknown-external node has no bundle entry, so it gets no :NodeVersion<br/>per bundle node, compare content_hash vs the node's :CURRENT :NodeVersion<br/>(graph-authoritative — changed_node_ids only sets healed provenance)<br/>differs → MERGE :NodeVersion (+ :USES_CODE to the exact :CodeUnitVersions),<br/>move :CURRENT under the code_version_promotion_seq watermark<br/>same statement: forward-link [:RESOLVED_BY] every still-open :FailurePrecedent of the<br/>node to the version that just became :CURRENT
  R->>CAT: consume release.promoted:v1 (catalog-release-contracts group)
  Note over CAT: processed-message marker found → acknowledged, nothing read<br/>empty contract_bundle_uri (an announcement) → marker only<br/>backup or restore holds the lease → back off, nothing read<br/>GET contract_bundle_uri → tenants/default/topologies/{release_id}/contracts.json.gz, checked against contract_bundle_sha256<br/>(absent → retry — invalid, or of another tenant or release → ErrPermanent, dead-lettered)<br/>transaction A behind the backup gate: per contract, a node a newer promotion reached stores nothing,<br/>an unchanged contract hash adds no edge, any other change MERGEs a :ContractVersion,<br/>draws :CONTRACT_PROMOTED (next version number, same_as_version on a revert) and moves :CURRENT_CONTRACT,<br/>all under the contract_promotion_seq watermark, message marked in flight<br/>rewrite the live folder under the tenant's live-folder lease (not taken while a backup or a restore holds the tenant's lease, in-flight mark renewed every 30 s):<br/>interim _index.json listing every file about to be put or deleted, then each changed tenants/{tenant}/contracts/live/{unique_id}.odcs.yaml, the deletes, the final _index.json<br/>transaction B: the folder's watermark and settings fingerprint, then the marker
  R->>ST: consume release.promoted:v1 (run-controller-release-promoted group)
  Note over ST: before opening a transaction, read topology_uri through the verifying store (checksum against topology_sha256)<br/>missing object → retry — corrupt or oversized object, or another release's artifact → ErrPermanent, dead-lettered — S3 outage → consumer pauses
  Note over ST: one transaction under the topology advisory lock — store the release once (topology_releases, topology_nodes, topology_edges, dbt tests dropped, an unknown-external node and its edges kept)<br/>move live_release only when promotion_seq is higher than the live one — equal seq, same release → redelivery — lower → stale, kept as history — equal seq, another release → logged, pointer stays<br/>when the pointer moved: delete node_materializations rows of nodes the release lacks, then run the seed reconcile (Phase 7)
  R->>EC: consume validation.result:v1 kind=complete (execution-controller-validation-result-teardown group)
  Note over EC: teardown — 1 tx: schema Job try 1 (schema_drop: drop_schema on _candidate_{release}) and its Run intent<br/>to the worker of the tenant whose rows used the schema, unless a drop of it is under way<br/>(execution-controller holds no warehouse connection; a failed drop is tried again, 6 tries from 1 min apart,<br/>unless the worker refused it or it got no machine in time)

  Note over EC: every release_check.finished:v1 published above — at compile, parse,<br/>duplicate-table, maximum-Job-size, unbuildable-upstream, table check, seed-build, or validation rejection, or<br/>at promotion — is separately consumed (group execution-controller-release-check-finished),<br/>deletes the check's seed check files (tenants/<tenant>/seed-checks/{id}/, a failed delete delivers the message again)<br/>and writes the drop of the check's candidate_schema whatever the outcome. A drop<br/>the validation-result teardown already wrote is skipped or a no-op. A check rejected/failed<br/>before it ever reaches the validation leg (compile, parse, duplicate_table,<br/>job_size_over_maximum, unbuildable_cross_project_upstream, table check, or seed_build) never publishes a<br/>validation.result:v1 kind=complete, so release_check.finished:v1 is its only<br/>schema-drop trigger — this covers a fix's release check (Flow 11a) exactly<br/>the same way it covers a candidate, since both kinds share these same legs.

  Note over ST,EC: Phase 7 — load the live release's changed seeds into prod
  Note over ST: seed reconcile — runs inside the promotion transaction above when the live release moved, and every 60 s, under the topology lock<br/>for each dbt-seed of the live release, compare its content_hash with node_materializations (the image is not compared)<br/>hash already loaded → nothing — no content_hash → skip — a build still pending or running → wait — a build that failed at this hash → not retried — otherwise → build<br/>a rebaseline promotion records every seed of the release as adopted at the release's content_hash and seed_columns_hash (loaded, no run, a WARNING when it is also the first promotion)<br/>otherwise, first promotion run-controller applies: a bootstrap release adopts nothing, any other release records the seeds outside changed_node_ids as adopted (loaded, no run)
  Note over ST: seeds to build → Planner.Seeds over the live release → runplan.Seeds (every seed ready, a key named twice is one task)<br/>ONE run, kind=promote_seed, stamped with the live release, name promote-seed-{8 hex}<br/>run id derived from the tenant, release_id and the count of the release's earlier promote-seed runs<br/>each seed's build request (attempt_content_hash, attempt_run_id) recorded, then Planner.Start — task rows, run status=RUNNING<br/>each seed takes its node's write lease (a seed whose node another task holds waits pending, Flow 9a)<br/>and each seed that holds its lease gets attempt 0 and one task.dispatch:v1 in run_controller_outbox, all in the same transaction
  ST->>R: publish task.dispatch:v1 (one per seed dispatched, each carrying the node_type, image_tag, image_digest when set, timeout and content_hash of the live release)
  R->>EC: consume task.dispatch:v1
  Note over EC: runs each seed attempt as an ordinary production task and reports it on task.status.updated:v1,<br/>so run-controller retries a failure by its class on the task's budget, records every attempt,<br/>and finalises the run
  Note over ST: a task of a run that names a release succeeds → node_materializations records that node's content_hash and seed_columns_hash in the release as loaded (source=build)
```

**Self-contained validation (zero model edits).**
The validation build set is the changed nodes and their downstream descendants, rebuilt from their code, and an empty table of the production shape of each table those nodes read directly, across project boundaries; a table above such a table is not built, since its build reads only production (`components/release-controller.md`, "Which tables a check builds").
A table those nodes read that production lacks, such as a dormant node no run has built, is rebuilt from its own code instead, with its own project's login, and the tables it reads join the build set by the same rule.
The table check finds those tables before the plan is fixed: when the plan builds a table from its production shape, release-controller asks each project that owns a buildable table above the rebuilt nodes, with that project's own `warehouse` login, which of them production holds (`table.check.requested:v1`, one Job per project running the validation image's `tables_exist` op), stores the tables production lacks on the check, and every later leg plans from them; a table check that cannot answer rejects the release `production_tables_not_checked`, which is not healable.
An `unknown-external` node (a table that nodes read and no node builds) is never changed or built, so the candidate schema holds no table for it and no `upstream_node_ids` entry names it.
Each changed node's validation reads one object in S3, named by the per-node `candidate_artifact_uri` of `validation.requested:v1`: for a dbt model, snapshot or test, the compiled SQL its project's compile Job stored (`tenants/<tenant>/projects/<project>/<manifest_release_id>/compiled/<manifest_unique_id>.sql`), exactly as dbt wrote it with production schema names; for a python node, the validation spec `topology-controller` uploads to `tenants/<tenant>/candidate-sql/<release_id>/candidate_<unique_id>.json` (its declared read queries exactly as written, its output columns and physical-layout config); for a seed the seed build created, its seed check file, which the compile Job of this release check wrote (`tenants/<tenant>/seed-checks/<release_id>/<project>/<manifest_unique_id>.json`: its CSV text, delimiter and declared column types), and none for a seed of a project the check did not compile.
Beside it, `candidate_tables` lists the `[schema, relation]` pairs of the node's upstream tables the release check builds in the candidate schema (`release.NodesByID.CandidateTables`: an unknown-external upstream and the node's own table are left out).
`execution-controller` builds each table of a node built from its production shape as an empty table in `_candidate_<release>`, and each rebuilt node once its upstreams in the check are built.
A changed dbt model or snapshot is built by the project's own dbt, with no row, in the team's image (the empty run, "Validation" under `LegRecipe` in `components/execution-controller.md`), so its candidate table has the columns, types, sizes and required columns a production run gives it.
A model's column whose enforced dbt contract is too small for the model's own SQL then fails the node, and one that may be too small goes live with a release check warning ("The sizes of an enforced dbt contract" in `components/execution-controller.md`).
Every node below a changed one is compared too, so a wider column in one model can reject the release for the enforced dbt contract of a model below it, which the release did not change; the message names that model, its column and both types.
A model of any other materialization than those the project's own dbt builds in a check (`release.Node.DbtBuildsOneTable`, `components/release-controller.md`) is built by the validation runtime from its compiled SQL alone.
Every validation Job's main container runs the external `continuo-python-runtime-<engine>` image (PostgreSQL, Trino and DuckDB), released from the `continuo-python-runtime` repository and pinned by the chart's `validation.engine` and `validation.imageTag` independently of `global.imageTag`/`appVersion` (the chart refuses a tag below v0.29.0, the first runner that compares an enforced dbt contract with the model's SQL, as it refuses one below v0.27.0, the first with the ops of an empty run, one below v0.20.0, the first with the `check_seed` op a seed's check runs, one below v0.19.0, the first with the `tables_exist` op the table check runs, one below v0.18.1, the first that reads a staged file, points its upstream tables at the candidate schema itself and finds a candidate schema that is there without creating it, and a `components` entry that sets `VALIDATION_IMAGE` to anything but `__VALIDATION_IMAGE__`); the engine adapter, the runtime harness, and the validation-result contract are installed into the image from PyPI at pinned versions — no dbt.
The image is dual-role — its default command runs the python-node harness — so execution-controller sets the command explicitly to `["continuo-runtime","validation-op"]` on every validation and schema Job pod.
(The runtime, contract, and both engine adapters publish to PyPI from that same repository on the same `v*` tag that publishes the images; the image installs those published, versioned packages, and an outside adapter author consumes the same published `continuo-engine-contract`.)
For `build_from_sql` nodes (changed models and snapshots), `build_from_columns`, `check_binds` and `check_seed` (when the seed has a seed check file), the recipe names the object as the required input `candidate`, which the worker's stage-in step stages into the `candidate` emptyDir, which the runtime container mounts read-only, so no container of the Job holds continuo's storage keys; a file that is not stored fails the node at the stage-in step with `candidate_object_missing: …` (release the project again so its compile stores it).
The compiled SQL of a `build_from_sql` or `check_binds` node, and a seed's check file, reach the pod only once each matches the stamp the worker made of it when the release's compile staged it out (see `components/worker.md`, "Stamps"); one that does not fails the node `recipe_refused` (`stamp_mismatch`), which no retry can fix.
A Python node's spec, which continuo's side writes, carries no stamp: continuo's runtime image reads it only as data.
For a node the project's own dbt builds, the Job's first runtime container, which holds no login, reads `/candidate/compiled.sql` (`CANDIDATE_SQL_PATH`), points each schema-qualified table that `CANDIDATE_TABLES` lists at the candidate schema (a name with no schema and the engine's own relations are never moved, and every character but those schemas' names stays the team's: "The candidate SQL" in `components/execution-controller.md`), refuses anything but one read query (exit 2), and writes a select over it that returns no row, which the project's dbt then runs in the place of the node's SQL; a snapshot first gets an empty copy of production's table.
The table dbt creates is `<candidate>.<table>`, where `<table>` is the node's `relation_name` when it has one (an alias or a versioned model's `<name>_v<version>`), else its `table_name`, and the main container fails the node when that table is not there.
The warehouse connection of these containers comes from the `warehouse` login role of the project the node belongs to, or `warehouse_verify` in a fix's release check, for each such node of the project the fix changes, which the worker maps to that project's Secret.
For `build_from_columns` nodes (changed python models), the runtime container reads the JSON validation spec at `/candidate/spec.json` (`CANDIDATE_SPEC_PATH`) instead, EXPLAINs each declared read pointed at the candidate schema the same way, and creates the empty table directly from its declared output columns — same warehouse connection, no compiled SQL involved; only a `python-csv` node's runtime container keeps storage keys, to read its CSV file's header.
For `check_binds` nodes (changed dbt-test nodes), the runtime container reads the test's compiled assertion query from `/candidate/compiled.sql` and points it at the candidate schema exactly as `build_from_sql` does, but EXPLAINs it instead of creating a table — a test binds or fails to bind without ever writing to the warehouse.
For `check_seed` nodes (each seed the seed build created with no rows), the runtime container reads the seed check file at `/candidate/seed.json` (`SEED_CHECK_PATH`), confirms that the seed's candidate table holds no row, whatever the team's dbt did (a seed's `post-hook`, or a seed command that never calls continuo-dbt's macro), and checks each CSV value against the type of its column in that table and the seed's declared type, so a value the engine itself would take, such as `'EURO'` in a `varchar(3)` column on DuckDB or Iceberg, fails the node; it writes nothing, and its refusal names one value (its column, CSV line and value) and counts the rest, which reaches the release's per-node result as its `detail`.
A seed with no seed check file only has its table confirmed empty.
`build_from_prod` nodes — including unchanged upstreams of every kind, an unchanged seed among them — run as a single container that reads no file; the runner builds an empty table shaped like the prod table.
A dormant node is validated like any model: built from its compiled SQL when it changed or sits below a changed node, built empty from its production table when it is only an upstream of those, and built from its own code when it is such an upstream and no run has built its production table yet.
A build from production fails when its production table cannot be read, as for a table dropped after the table check answered; when every failed node is built from production, or is a table production lacks that the check rebuilt from its own code, release-controller rejects the release `upstream_build_from_prod_failed` and names them, and the operator runs them and releases again.
The `s3-sidecar` image runs in the compile leg, with no storage keys (it hands `compile_extras.py` to the team image and checks the parse rehearsal), and lays a fix's overlay out for each Job in which the fixed project's own dbt runs; the team image runs in the compile, seed builds, empty runs and scheduled runs.
Because the validation pod points the compiled SQL's upstream tables at the candidate schema, a model whose source reads `FROM analytics.table_a` validates against the candidate schema — teams never template their schema names.
`release-controller/domain/release/testdata/candidate_sql_cases.json` (copied into continuo-python-runtime's tests) pins the table list, and byte for byte the SQL the runtime runs with it: the node's compiled SQL with only the listed tables' schemas replaced.
The candidate schema itself is created and dropped by the engine adapter, not execution-controller: execution-controller writes a schema Job the worker runs (harness `ensure_schema` before the fan-out, its rows held behind a gate until it succeeds, and `drop_schema` after the aggregate result is consumed) and never connects to the warehouse; the same teardown first deletes the release's seed check files, `tenants/<tenant>/seed-checks/<release_id>/`, which hold the rows of every seed of the compiled project and live only while the check runs.
No dbt of a check creates the schema: every leg finds it there.
A schema the warehouse refuses on three tries (a missing right, an unreachable warehouse), or whose schema Job got no machine within the machine timeout, fails the leg as `candidate_schema_not_created`, a reject reason that is not healable: no node ran, so remediation drops it and the release page shows the schema Job's message.
Nothing in production is touched during validation.

**Gating and exactly-once aggregation.**
Each node's `deployments` row starts `blocked` if its `upstream_node_ids` is not empty (a rebuilt node with upstreams in the check; a node built from its production shape has none); a node is dispatched only once all its upstreams have settled `ok` (their empty tables now exist).
A non-`ok` terminal skips all reachable downstream nodes.
When no node remains non-terminal, a per-release advisory lock plus an insert-once emission sentinel guarantee a single `validation.result:v1` `kind=complete` is produced even under redelivery or crash-retry.
`aggregate_status` is `ok` iff every per-node status is `ok`.

**Reject reasons.**
A release check's `fail_reason` takes one of twenty values.
Nineteen of them end a candidate release in `Rejected` and emit a uniform `release.rejected:v1`; the twentieth, `nothing_to_validate`, only ends a fix's release check — never a candidate — as `Failed`, announced solely by `release_check.finished:v1` (the failure of a fix's release check never rides `release.rejected:v1` at all, whatever reason it failed on, so a failed fix is never handed back to the remediation classifier as though it were a new failure someone had shipped).
For the nineteen that reach `release.rejected:v1`, the event always carries `release_id`, `reason`, and `error_detail`.
Sixteen of the nineteen additionally carry `repo`, `commit_sha`, `failing_nodes`, `per_node[]` (each entry: `node_id`, `status`, `dbt_log_uri`, optional `run_results_uri`), and a top-level `code_bundle_uri` (the release's code-bundle S3 URI); the three exceptions are `unbuildable_cross_project_upstream`, whose payload is the narrower `{release_id, reason, error_detail}` with none of those keys, `job_size_over_maximum`, whose payload `{release_id, reason, error_detail, failing_nodes, repo, commit_sha, code_bundle_uri}` names the nodes over the maximum and carries no `per_node[]`, and `production_tables_not_checked`, whose payload `{release_id, stage, reason, error_detail, repo, commit_sha, code_bundle_uri}` names no node, the shape a `recipe_refused` or `job_out_of_memory` of the table check takes too.
`stage` travels on every reason that reaches the event but `duplicate_table`, which is otherwise full-shaped, `job_size_over_maximum` and `unbuildable_cross_project_upstream`.
`code_bundle_uri` is non-empty for `duplicate_table`, `job_size_over_maximum`, `production_tables_not_checked`, `seed_build_failed`, `validation_failed`, `upstream_build_from_prod_failed`, `candidate_schema_not_created` and a `recipe_refused` or `job_out_of_memory` of the table check, seed-build or validation leg, all of which follow a completed parse; it is present but empty for the reasons that come before a completed parse — `compile_failed`, a `recipe_refused` or `job_out_of_memory` of the compile leg, `parse_rehearsal_failed`, `artifact_upload_failed` (the compile leg) and `invalid_sql`, `unqualified_reference`, `invalid_contract`, `invalid_artifact` as topology-controller reports it, `internal_error`, `upgrade_interrupted` (the parse leg itself, which never reaches a successful parse for this check).
The `invalid_artifact` release-controller itself raises (a check of the kind `ontology` while the ontology switch is off, or a check whose kind crosses the line between `ontology` and the node kinds) carries the check's stored `code_bundle_uri`, empty at activation or with the parse result because no parse result has been applied to the check yet, with empty `failing_nodes` and `per_node[]`.
`stage` is `parse` for the six parse reasons, `compile` for `compile_failed`/`parse_rehearsal_failed`/`artifact_upload_failed`, `table_check` for `production_tables_not_checked`, `seed_build` for `seed_build_failed`, `validation` for `validation_failed` and `upstream_build_from_prod_failed`, `seed_build` or `validation` for `candidate_schema_not_created`, by the leg whose schema was not created, and `compile`, `table_check`, `seed_build` or `validation` for `recipe_refused` and `job_out_of_memory`, by the leg whose Job the worker refused or was killed at its memory limit; `duplicate_table`, `job_size_over_maximum` and `unbuildable_cross_project_upstream` carry no `stage` at all.
The twenty reasons are: `invalid_sql` (a node's compiled SQL does not tokenize or parse under the configured dialect; `stage="parse"`; healable), `unqualified_reference` (a node references a relation without a schema qualifier; `stage="parse"`; healable), `invalid_contract` (a dbt node's or a Python node's contract fails the ODCS contract rules, a table its SQL or read queries name, or a read a dbt node declares, cannot be listed as `<schema>.<table>`, or a seed's declared columns and CSV header differ; one rejection names every invalid contract of the release; `stage="parse"`; not healable — the author fixes the contract or the dbt project, which CI's `continuo-runtime validate` and `continuo-contracts dbt check` check with the same library), `invalid_artifact` (a malformed dbt manifest, a Python bundle that cannot be read as a whole — a newer `continuo-contracts` wrote it, it names another project, or two of its contracts declare one node —, an unrecognized manifest kind, or a manifest that is empty or names another project, all reported by topology-controller, or release-controller's own rejection of a stored check of the kind `python`, a kind no new release takes, with the detail `kind "python" is no longer accepted: release the project as "python", one ODCS contract per node (docs/contracts.md)`: it ends the check at activation or at the next result of its parse, seed-build or validation leg, before any promotion, writes neither the live release nor a production pointer, and ends a fix's release check `Failed` with no release event; `stage="parse"`; not healable), `internal_error` (a node's runtime has no candidate-artifact builder, or a candidate-artifact, code-bundle, contract-bundle or topology-artifact S3 write failed with an error other than an S3 outage, or the topology artifact the result names is missing or fails its checksum when release-controller loads it — also the reason a build reports for any `failure_kind` its own contract does not declare; `stage="parse"`; not healable), `duplicate_table` (the assembled candidate topology has a relation collision — two or more nodes write the same `<schema>.<table>` — or an identity collision — two or more nodes share a `unique_id` without all resolving to the same relation; no explicit stage; `per_node[]` carries the rename target's `project`/`file_path`/`node_type`, the contested `relation_id`, and the competing `other_project`/`other_file_path` — but only for a relation collision with exactly two claimants; an identity collision, or a relation collision with three or more claimants, produces no `per_node` entry and therefore no heal trigger, though it still names every claimant in `failing_nodes`/`error_detail`), `job_size_over_maximum` (one or more nodes of the releasing project ask for more memory or CPU than the maximum Job size an admin set for it; no explicit stage; not healable — the team asks for less, or an admin raises `worker.maxJobSize` and the same code is released again), `unbuildable_cross_project_upstream` (an in-set node depends on an upstream absent from the candidate topology; no explicit stage), `compile_failed` (dbt compile job failed for a reason other than the two below; `stage="compile"`), `parse_rehearsal_failed` (a container of the compile Job's parse-export leg failed — `parse-<ctx>`, `parse-<ctx>-rehearsal` or `parse-<ctx>-check`: partial parsing is disabled for the project, or the project re-parses under run-pod conditions; `stage="compile"`), `artifact_upload_failed` (a step that moves the compile Job's files failed: the worker's `stage-in` or `stage-out`, the copy of `mask` and continuo-dbt into the pod (`mask-setup`), continuo-dbt's archive step in the `compile` container (`compiled_code_unwritten`), or the `upload` container of a compile Job an earlier version created before the upgrade; `stage="compile"`), `seed_build_failed` (a candidate seed-build job failed; `stage="seed_build"`), `validation_failed` (one or more validation jobs failed, and not every failed node is built from a production table; `stage="validation"`), `upstream_build_from_prod_failed` (every validation node that failed is an unchanged upstream validation builds from its production table, `build_from_prod`, or a table production lacks that the check rebuilt from its own unchanged code, so neither failure is the release's code's; `stage="validation"`; not healable — the detail reads `Could not build <ids> from <its production table|their production tables>. Run <it|them>, then release again.` for the first kind and `Could not build <ids> from <its code|their code>, and production has no <table|tables> for <it|them>. Run <it|them>, then release again.` for the second, each naming up to five ids and counting the rest), `production_tables_not_checked` (the table check could not learn which of the tables the check may build from their production shape production holds, so the check could not plan its candidate build; the detail names each project whose table check Job failed, with the Job's message, as in `Could not learn which tables production holds: the table check of other (warehouse_unreachable: connection refused) failed.`; `stage="table_check"`; no node named; not healable), `upgrade_interrupted` (a check that was waiting on its parse result when release-controller moved candidate topologies into artifacts, a result that could not arrive; stored checks carry it, and release-controller assigns it to no new check; `stage="parse"`; not healable — submit the release again), `nothing_to_validate` (the candidate of a fix's release check declares no node at all, so nothing was built or checked and the fix is unproven: it ends the check `Failed` without ever emitting `release.rejected:v1`), `candidate_schema_not_created` (execution-controller could not create the check's candidate schema after three tries, so no node of the seed-build or validation leg ran; the detail is the schema Job's message; not healable), `recipe_refused` (the worker refused the recipe of a Job of the compile, table check, seed-build or validation leg, or of the schema Job that creates its candidate schema, by a rule of its own settings, such as a secret role the project does not map, before the Job ran; the detail is the worker's sentence, after the summary of the failed nodes for a validation whose schema was created; the stage is the leg's; not healable), and `job_out_of_memory` (a container of such a Job was killed at its memory limit, so the Job is not run again; the detail is the worker's sentence, as in `the compile Job of project sales was killed at its memory limit of 2Gi; an admin can raise it (worker.projectJobSizes)`, after the same summary for a validation; the stage is the leg's; not healable).
For `invalid_sql`, `unqualified_reference` and `invalid_contract`, each `per_node[]` entry carries `kind`, `detail`, `file_path`, `project`, and `node_type` in place of `dbt_log_uri`/`run_results_uri` — the parser's own error text is inline, since no Job ran and so no log exists; `invalid_artifact`, `internal_error` and `upgrade_interrupted` always publish an empty `failing_nodes`/`per_node[]`, since topology-controller fails the first two on the first manifest or upload problem it meets (and a check carrying the third failed before it parsed) rather than collecting a per-node set the way it does for the two SQL reasons and for invalid contracts.
For `validation_failed` and `upstream_build_from_prod_failed`, per-node entries additionally carry `candidate_artifact_uri`, `validation_op` (how the validation leg prepared the node: `build_from_sql`, `build_from_columns`, `check_binds`, `check_seed` or `build_from_prod`) plus the candidate topology's `node_type`, `file_path`, and `project` for that node; a `validation_failed` rejection in which a build from production failed too leaves those nodes out of `failing_nodes`, and its stored detail ends with the `upstream_build_from_prod_failed` sentence — the kind is what routes the failure to the right type in agent-remediation (a python node's contract fix, described in Flow 11a, rather than a dbt source fix — for the two healable parse reasons as well as for `validation_failed`), and the location is the path *this* candidate declares, which no promoted-topology lookup can supply for a release that was rejected.
`parse_rehearsal_failed` and `artifact_upload_failed` are release-controller's `compileRejection` mapping of the compile Job's `failed_container` attribution and its `failure_reason` (see Flow 11 above) onto a reject reason distinct from `compile_failed`, so a rehearsal-gate miss or a failed file step is never presented as a dbt SQL error.
Remediation consumes every leg's rejection and discriminates by `stage` (falling back to `reason` when `stage` is absent) to build `FailureEvidence` with the appropriate source (`SourceParse`, `SourceCompile`, `SourceSeed`, `SourceValidation`, or `SourceDuplicateTable`) — except a rejection whose reason the `reject_reason` vocabulary marks not healable (`parse_rehearsal_failed`, `artifact_upload_failed`, `invalid_contract`, `invalid_artifact`, `internal_error`, `job_size_over_maximum`, `unbuildable_cross_project_upstream`, `upgrade_interrupted`, `upstream_build_from_prod_failed`, `production_tables_not_checked`, `candidate_schema_not_created`, `recipe_refused`, `job_out_of_memory`), which it excludes entirely (no evidence built, no classification, no trigger) before source resolution, since none is a model defect a fix could repair.
It also builds no evidence from a `per_node[]` entry whose `validation_op` is `build_from_prod`: that node failed on its production table, and no change to the release's code fixes it.
The classifier's own drop path for a non-healable parse kind (`ClassifyParse`, reason `parse:not_healable`) is reached only by a producer newer than this build: topology-controller reports failed nodes for the two healable kinds (`UnqualifiedTableReferenceError` and `InvalidCompiledSqlError`) and for `invalid_contract`, whose rejection the binding drops before classification as not healable, and release-controller forwards each node's kind as it receives it (`handleParseFailed`).
For compile, the evidence-producing reasons extract `file_path` from the dbt log so the agent can read the real source file directly; `seed_build`, `validation`, `duplicate_table`, and `parse` need no extraction — release-controller already threads `file_path`/`project` (plus `node_type` for validation, duplicate_table, and the two healable parse reasons, and `kind`/`detail` for parse) onto each `per_node[]` entry.

**Rejection detail.**
`fail_detail` (public name `reject_detail`) is the operator-facing explanation stored beside `fail_reason`.
Where release-controller knows the cause without a log (parse, `duplicate_table`, `job_size_over_maximum`, `unbuildable_cross_project_upstream`, the parse-export containers and the file steps of the compile leg) it writes that cause.
For `validation_failed`, `seed_build_failed` and a plain `compile_failed`, execution-controller sends no error text for the leg as a whole, so it writes a summary built from the topology: which nodes failed, with their project, how many more were skipped because an upstream failed, and the changed upstream nodes that passed.
A producer's own text, when one is sent, wins.

**Failure-precedent case base.**
`heal.triggered:v1` (emitted by `remediation` once per rejected release and round, carrying every classified failure, a dropped one marked `unfixable`), `fix.pr_opened:v1` (emitted by `agent-remediation` when an operator records a fix PR), and `fix.pr_closed:v1` (emitted by `agent-remediation`'s PR-outcome reconciler on a terminal GitHub PR state) each carry a consumer group on `catalog`, alongside their other consumers — `agent-remediation`'s trigger consumer and `catalog`'s case-base failure precedents consumer (group `catalog-heal-triggered-failure-precedents`) both read `heal.triggered:v1`; `catalog`'s case-base fixes consumer (group `catalog-fix-pr-opened-fixes`) reads `fix.pr_opened:v1`; `catalog`'s case-base provenance consumer (group `catalog-fix-pr-closed-provenance`) reads `fix.pr_closed:v1`.
`heal.triggered:v1` names its tenant in its envelope, and each pull-request event carries `tenant_id` (`default`), which agent-remediation's outbox publisher stamps beside `payload`; catalog writes each message under its tenant, with the processed-message marker in the same transaction, and dead-letters a message without one.
The failure precedents consumer loops the message's `nodes[]` and records each node not marked `unfixable` as its own `:FailurePrecedent` (a message whose every node is unfixable writes only the marker), linked to the tenant's `:ErrorSignature` hub keyed on the classifier's `error_signature` and anchored `[:FAILED {release_id}]` from the node's `:Node` when one exists, live or retired; the fixes consumer records each opened PR as a `:Fix`, `[:PROPOSED]` from its failure precedent (MERGing a stub failure precedent first if the PR arrives before it), with the PR's own facts (`pr_url`, `pr_number`, `pr_state`, `opened_by`, `opened_at`) recorded once on a `:PullRequest` node keyed by (`fix_id`, `project`) and linked `[:HAS_PR]` from the `:Fix` — a fix spanning several projects gets one `:PullRequest` per project.
`[:RESOLVED_BY]` is a shared relationship type with two target-label families, written independently: `(:FailurePrecedent)-[:RESOLVED_BY]->(:NodeVersion)` — linking a failure precedent to the own-timeline code version that fixed it — converges from both directions: the versions consumer (Phase 6 above) forward-links every still-open failure precedent of a node the moment a new version becomes its `:CURRENT`, stamping the edge with that promotion's own timestamp; the failure precedents consumer back-links a newly-recorded failure precedent to an already-promoted version when the fix landed first — ordinarily the oldest version promoted after the failure precedent, or, for a revert (a promotion that reuses an existing, older version node), the node's `:CURRENT` version instead.
Both writers guard on "no existing `[:RESOLVED_BY]->(:NodeVersion)` edge", scoped to that one target-label family, so whichever direction arrives first wins; a race between them still leaving two `:NodeVersion` edges is resolved deterministically on read (oldest-by-`promoted_at` wins).
Independently, `(:FailurePrecedent)-[:RESOLVED_BY {amended, project}]->(:Fix)` is the merged-PR provenance edge: on a merged outcome, the provenance consumer draws this edge for every node the PR resolved (MERGEing a stub `:FailurePrecedent` when needed), stamping `project` so a precedent read of a fix spanning projects surfaces only the resolving project's edits, and, per file the PR edited, `(:Fix)-[:EDITED {path, amended, diff, project}]->(:Node)` — skipped when the edit's target `:Node` is absent; a rejected outcome updates only the `:PullRequest`'s terminal `pr_state`/`closed_at`, drawing neither edge.
Because the guard is scoped per target-label family, a failure precedent can carry both a `:NodeVersion` link and a `:Fix` link without either suppressing the other.
`GetPrecedents` (gRPC) and `continuo precedents` (CLI) read this case base by signature or `(category, reason)` — both filtered on each `:FailurePrecedent`'s own properties — resolved-first then newest, and a failure precedent resolved only via the `:Fix` edge surfaces the merged PR's edited-node provenance alongside the classified failure.

**Bootstrap and empty-diff short-circuits.**
A `bootstrap:true` release skips validation entirely: it records the candidate topology, seeds the live release, and promotes — the initial cutover (or a trusted re-baseline) against an empty or mismatched live release.
A bootstrap also submitted with `rebaseline:true` re-baselines fingerprints: its `release.promoted:v1` carries `rebaseline`, and `run-controller` records every live seed as loaded at the release's `content_hash` instead of reloading it.
A non-bootstrap release against an empty live release instead treats every candidate node as changed and validates the whole topology.
A release whose diff is empty (e.g. an image-tag-only bump) trivially passes the gate and promotes directly.
All three promotion paths take the next promotion seq, point the live release at the candidate topology artifact and upsert the changed project's production pointer, so the next release's change-detection diff is correct and any other project's next release assembles against the refreshed pointer.


**Promoted seeds run like anything else.**
A seed of the live release whose content the warehouse does not hold is loaded into the production schema by an ordinary run, created by `run-controller`'s seed reconcile and planned by `run-controller` through `Planner.Seeds` in the same transaction.
Going through a real run is what makes a production seed build observable and recoverable: `run-controller` has a run for the terminal events to land against, and the tenant's worker follows the seed's Job to its end like any other.
The seeds appear as a run named `promote-seed-<id>`, each seed is a task with the install's retry budget (`TASK_MAX_RETRIES`), and a failed seed build is retried by its failure class, recorded attempt by attempt, and, once final, visible as a failed run an operator can rerun.
A reconcile pass that finds every seed already loaded creates nothing.
The reconcile compares `content_hash` only: a seed whose content is unchanged is not reloaded because its project's image changed.
At most one build of a seed runs at a time (a seed whose latest build request is pending or running waits), and a build that failed at the desired `content_hash` is not retried by the reconcile: it waits for the seed's content to change or for an operator to rerun the run.
A pass numbers its run one past the promote-seed runs the release already has and derives the run id from the release id and that number; an id another run already holds moves the pass to the next number.
A succeeded task of a run that names a release (a promote-seed run, or a rerun of one) records its node's `content_hash` in that release as the version last loaded, which is what the next pass compares against.
While maintenance mode is on no pass runs and no run is created.

The run's operation is the default `operation=""` (`run`).
Each task carries its own operation, which the seed reload rules set (Flow 14): a seed task keeps `run`, which `execution-controller`'s `CommandResolver` resolves to the project's plain `seed` key (`dbt seed --select <node>` by default, or the project's own dialect equivalent), except a seed whose columns changed while it leaves `+full_refresh` unset, which gets `full_refresh` and the project's optional `seed_full_refresh` key.
What the plain load does depends on the warehouse: on Postgres and DuckDB it truncates and inserts, or drops the table (with `cascade` on Postgres; dbt-duckdb drops a DuckLake table without it) and creates it again when the seed sets `+full_refresh: true`; on Trino execution-controller runs it with its seed load macro, which replaces the table in one commit, never drops it, and keeps its column types unless the load is a full refresh.
Every run that loads a seed — cron and manual runs that load the seeds their nodes read, this promote-seed run, a single-node run, a rerun and a rebase — applies the same rules, so a load that creates the table again also rebuilds the continuo views below the seed in the same run, a dormant one included.
See **Full refresh, seed loads, and dependent views** in `components/execution-controller.md` and "Seed reloads" in `components/run-controller.md`.

**Seed reload notices.**
When the parse result arrives, release-controller stores on the release one notice per changed seed whose load will create its table again or be refused, built against production with the same rules, and sends each such seed that will load to the seed-build leg with a report-mode dependents check against its production table; the leg's findings update the notice.
`GET /releases/{id}`, the release page and `continuo release notices` show them.
A fix's release check and a rebaseline release get none, and a notice never rejects a release (Flow 14).

**Promotion is a lazy switch ordered by promotion seq.**
`PromoteRelease` swaps the tenant's live `:Node` topology, and only for a `promotion_seq` greater than the tenant's live one, retiring and never deleting: a node the release drops stays, inactive, with its versions, failures, fix PRs and `:CURRENT` edge, and loses only its outgoing `:DEPENDS_ON`.
No run is planned from this graph: `run-controller` stores its own copy of each promoted release and plans every run from it, so in-flight runs are unaffected — an existing run keeps the release it is stamped with and reads that release's nodes and edges — and the next run reads `run-controller`'s live release at creation.
See **Flow 7 (Topology Versioning — Lazy Promotion Switch)** for the consumption-side detail.
`node_type` is threaded through the promotion MERGE so the graph's topology and catalog reads type every node correctly.

**Contract history and the live folder follow the promotion seq too.**
catalog's contracts group records a node's contract change only while no newer promotion has reached the node (its `contract_promotion_seq` watermark), and stores nothing at all for a node a newer promotion reached, so a late or redriven promotion never moves `:CURRENT_CONTRACT` back and never stores a contract nothing points at.
The live folder (`tenants/<tenant>/contracts/live/`) is rewritten only for a promotion above the folder's watermark and not older than the newest recorded contract promotion, under a lease of its own, with the final `_index.json` written last, so external catalogs reading the folder never see an older promotion's contracts come back.
A node has a current contract only while it is live and its `contract_promotion_seq` is at or above the folder's watermark, so a node the newest recorded promotion did not carry keeps its history and has no current contract.
See `docs/arch/components/catalog.md`, "On `release.promoted:v1` (contracts)".

### 11a. Batched Remediation and the Release Checks of Fixes

One rejected release is one unit of remediation, whichever of the five sources rejected it — `parse`, `compile`, `seed_build`, `validation`, or `duplicate_table`.
However many nodes it failed on, the classifier emits **one** trigger, each try of the agent covers the whole release, and a human reviews **one** pull request.
A parse rejection carries the parser's detail inline on each `per_node` entry, so the classifier reads no log and the agent shows that detail in place of one.
And no fix is offered for review until a real release check has proven it: every try ends by submitting a **release check** per edited project to `release-controller`, a check of `check_kind="fix"` that takes the identical legs a candidate release takes (compile → parse → seed_build → validate, sharing the same FIFO queue) but ends at the fix's terminal `passed` or `failed` rather than the candidate terminal `promoted` or `rejected`, and never reads or writes the live release.

Two facts make the batching more than bookkeeping.
`release.rejected:v1` stamps each failing node's `changed_ancestors` — the ancestors this release changed that the failure descends from, each with the file path and project this candidate declares — so the agent can see that several failures share one cause, and can edit that ancestor where THIS release holds it rather than where the promoted graph still places it.
And the classifier's `error_signature` ignores the database's echoed `LINE n: <statement>`, so two siblings broken by the same upstream change sign identically instead of being keyed on the relation each of them happened to be building.
Together they let one edit, to a node that may never have failed, resolve several failures.
Each ancestor also carries `depth`, its minimum upstream hop distance, and each failing node its `project`: a node whose changed ancestor lives in ANOTHER project is fixed at that ancestor, never in its own project, because a release changes one project and a consumer-side fix could never ship before the change that broke it.
An ancestor that names no project is never a cluster target: the changed set leaves an `unknown-external` node out, and the clustering skips an ancestor with an empty project, so no fix is placed at a table no node builds.

```mermaid
sequenceDiagram
  participant RC as release-controller
  participant R as Redis
  participant RM as remediation (classifier)
  participant CAT as catalog (case base)
  participant RA as agent-remediation
  participant UI as ui
  participant EC as execution-controller
  participant GH as GitHub (read-only)
  participant LLM as LLM provider
  participant S3 as S3

  Note over RC: a release fails validation on several nodes (Flow 11)
  RC->>RM: release.rejected:v1 { stage=validation,<br/>per_node[node_id, node_type, project, file_path,<br/>changed_ancestors{node_id,file_path,project,depth}] }
  Note over RM: classify EVERY failing node, record one classification_decision each,<br/>then emit ONE trigger for the whole failing set, a dropped node marked unfixable
  RM->>RA: heal.triggered:v1 { release_id, round, repo,<br/>commit_sha, code_bundle_uri, nodes[...] }
  RM->>CAT: (same message, case-base group) one :FailurePrecedent per node not marked unfixable

  RA->>RA: Accept: one transaction claims the message and records a remediation,<br/>then a worker drives it one committed step at a time
  Note over RA: try n opens: group the failing set (domain/cluster)<br/>a node settled for good (unfixable, declined, no_type) stays handed over<br/>changed ancestor in ANOTHER project: ONE cluster at that producer<br/>then same signature + shared changed ancestor: ONE cluster targeting that ancestor<br/>everything else: one independent cluster each<br/>each cluster is matched to the first flow type whose match selects it
  RA->>RA: fix(status=generating) over the whole failing set

  loop one cluster at a time
    Note over RA: context steps, one commit each: previous_tries, then the type's steps
    alt upstream (shared or cross-project)
      RA->>S3: GetObject code bundle (the changed ancestor's source)
    else independent
      RA->>GH: read the failing node's source (or the repo tarball for a python type:<br/>the ODCS contract contracts/{table}.odcs.yaml declaring the node)
    end
    loop drafts, up to the type's drafts
      RA->>LLM: one tool-forced call (propose_fix, propose_python_fix or propose_csv_fix)<br/>the first draft from the cleaned evidence, a later draft revises the<br/>draft before it with the findings of its pre-flight pass
      Note over RA: restore the draft, then every pre-flight check runs over a patched checkout<br/>a refused draft goes back to the model while drafts are left
    end
    Note over RA: a step that declines, or a last draft pre-flight still refuses, ends the cluster:<br/>a shared-upstream cluster re-queues each member as a cluster of its own,<br/>a cross-project cluster skips its members (a consumer-side fix could never ship)
  end

  Note over RA: cross-cluster checks, one commit each: every edit maps to a project,<br/>no path is edited twice, one manifest kind per project
  opt check approval on (AGENT_REMEDIATION_APPROVE_BEFORE_CHECK)
    Note over RA: ONE fix(status=awaiting_approval) with the drafts' edits, diffs and rationale,<br/>no release check. The try waits with no deadline, and no worker claims it
    UI->>RA: AnswerCheckApproval {id, answer, answered_by}<br/>(Run the check or Reject on the release page)
    Note over RA: the answer is recorded once on the fix row, the next drive acts on it
    alt Reject
      Note over RA: fix failed, each drafted node handed over with check_rejected,<br/>one remediation.handed_over:v1, remediation done, no release check runs
    end
  end
  loop the gate: one release check per edited project
    Note over RA: check_id = CheckID(release_id, project, round, try)<br/>= verify-{release}-{project}-r{round}-t{try}
    alt python project
      Note over RA: the bundle was packed by continuo-runtime pack with the package list of the rejected release's image<br/>(from the release's contracts.json.gz, or the project's odcs-bundle.json for a release with none)
      RA->>S3: PutObject {project}/{check_id}/odcs-bundle.json (packed bundle, kind `python`)
    else dbt project
      RA->>S3: PutObject {project}/{check_id}/source-overlay.tar.gz<br/>(proposed files, keyed relative to the project root)
    end
    RA->>RC: GET /releases/{original_id} (image tag and digest for the project)
    RA->>RC: POST /release-checks { check_id, project, image_tag, image_digest, kind,<br/>verifies_release_id=original_id, round, try,<br/>source_overlay_uri (dbt only) }
    RC-->>RA: 202 { check_id, status: "received" }
  end
  Note over RA: ONE fix(status=verifying) with resolved_node_ids, node_outcomes,<br/>release_checks[] (one {project, kind, check_id, phase, activated_at, error} per check)<br/>and file_edits[]. The try waits on the gate

  Note over RC: each fix's release check takes its own turn on the shared FIFO<br/>queue and runs the same legs a candidate release runs (Flow 11): compile<br/>(dbt only) → parse → seed_build (if needed) → validate. A dbt check's compile<br/>Job lays the overlay over the team project first. It never reads or writes<br/>the live release or a production pointer, and ends only passed or failed.
  Note over RC: at the check's terminal — of either kind — the same transaction<br/>that sets its status writes release_check.finished:v1 {check_id,<br/>check_kind="fix", outcome, project, candidate_schema,<br/>verifies_release_id, round, try, finished_at}
  RC->>R: publish release_check.finished:v1
  R->>EC: consume release_check.finished:v1 (group execution-controller-release-check-finished)
  Note over EC: drop the named candidate_schema whatever the outcome<br/>(a schema the validation-result teardown already dropped is a no-op)

  loop gate poller, every RELEASE_CHECK_POLL_INTERVAL
    RA->>RC: GET /release-checks/{check_id} — for EVERY release check of the try
    RC-->>RA: { status, activated_at, finished_at, per_node_results, ... }
    Note over RA: map status → phase — received: queued<br/>compiling/parsing/checking_tables/seed_building/validating: running<br/>passed: passed (terminal)<br/>failed: failed (terminal)<br/>record the phase onto release_checks[] whenever it changed
  end

  alt every release check's phase is passed
    Note over RA: the pull_request output: CAS verifying → proposed + enqueue fix.proposed:v1<br/>in one transaction, each waiting node's outcome becomes proposed<br/>nodes left to a human are handed over: one remediation.handed_over:v1
    RA->>RA: fix.proposed:v1 → the human review surface (Flow 12)
  else any release check's phase is failed
    Note over RA: the try fails, verify_error = the failed check(s)' per-node<br/>errors (every node in the check's failing_nodes starts with fail_reason — fail_detail,<br/>a validation node then from its S3 result, a parse node from its inline detail,<br/>a compile or seed_build node keeps the check's text), or for a failure that names<br/>no node "release check id failed: reason — detail"<br/>then try n+1 opens over the whole failing set (the failed try's edits are all<br/>discarded) and is shown the failed try among the earlier tries,<br/>until the flow's tries are spent
    RA->>RA: try n+1 (re-grouped over the same failing set)
  else a release check has been RUNNING longer than RELEASE_CHECK_TIMEOUT<br/>plus the machine timeout, measured from ITS OWN activated_at
    Note over RA: the try fails, verify_error = "release check timed out"<br/>(the budget belongs to each release check individually — one still queued, with no<br/>activated_at yet, is never charged however old the try is)
  end
```

**One remediation per trigger.**
The consumer only records the trigger as a remediation (`Accept`).
A worker then runs each cluster as committed steps, the gate poller settles the release checks of fixes, and the sweeper ends a remediation nobody can drive.
The same machinery hands each node a human must fix over without a model call, gives it a reason code, and writes one `remediation.handed_over:v1` when a remediation ends with such nodes (`components/agent-remediation.md`, "Remediations of committed steps").

**How a dbt fix is verified.**
A python project's fix packs its ODCS contracts into an `odcs-bundle.json`, which *is* the release artifact, so the fix's release check (manifest kind `python`) simply reads it.
A dbt project has no such artifact: the fix changes files inside a project that lives in a team image the release runs.
So the agent packs the proposed files into a deterministic `source-overlay.tar.gz`, keyed by each file's path within that project, and release-controller threads its URI onto `compile.requested:v1`.
Execution-controller then names the overlay as an input the worker stages into the pod's shared folder, adds an `overlay` init container (the s3-sidecar's `overlay_unpacker.py`, which lays it out with no storage keys) ahead of every team-image container of the compile Job and runs each of their commands through continuo-dbt, which copies the team project into a writable `/work` emptyDir, lays the proposed files over the copy, removes each path the overlay's reserved `.continuo/delete-paths` member lists (the old path of a file the fix moves), and runs dbt from there — so the manifest, both parse artifacts, and the compiled SQL the run validates all describe the proposed source.
The fix's compile keeps only its candidate parse cache (see `LegRecipe` in `components/execution-controller.md`).
The proposed files are never written into the image's own project directory, which means a team image needs no Dockerfile change to be verifiable: root-owned project files (what a plain `COPY` produces) work unchanged.

**One rejection, one pull request per owning project.**
The try's fix row carries `resolved_node_ids` (every failing node it addresses), `node_outcomes` (how it ended for each of them — a cluster that was skipped leaves its members skipped while the rest verify), `release_checks` (one release check per edited project), and `file_edits` with each edit's `target_node_id`.
The release page joins each fix to every node in `resolved_node_ids` and reads that node's own outcome.
The try's edits are bucketed by owning project (the same bucketing that drives one release check per project above); `pr_projects` names the sorted project groups, `[""]` for a fix whose edits all land in one project or attribute no owning project at all, and the Create PR route (Flow 12) opens one pull request per group — titled `fix N nodes` and suffixed with the project name for a split fix, on a branch agent-remediation names for the try and that project (`remediation/<release_id>/round<r>/try<t>/<project>`, or `remediation/<release_id>/round<r>/try<t>` for the single unsplit group) — rather than one pull request for the whole try.
Each per-project run assembles the OTHER edited projects' nodes unchanged (their fixes ship on separate PRs), so release-controller splits the nodes that differ from the live release into the run's own fix delta (scope) and the rejected release's validated-ok changes (context), and only the scope seeds the downstream validation closure (`release.FixBuildSets`): a sibling's still-unfixed failure is in the rejected release's `failing_nodes` and untouched, so it is built from production and measured by its own run; a shared changed ancestor the rejected release validated ok is rebuilt from the candidate when a rebuilt node reads it directly (repeated upward through such ancestors; one behind a table built from its production shape is not built) — so the fix is measured against the shape that release produced — but it never expands the closure down its other edges to that sibling; a node another release promoted since the rejection matches the live release and is never a seed (see `components/release-controller.md`).
Without the scope/context split each fix's release check would re-validate the other projects' unfixed failures — directly, or dragged in through a shared rebuilt ancestor — and no multi-project fix could pass; without the rebuild a fix would be measured against production's shape of an upstream the rejected release had already changed.

**The same flow from the parse stage.**
A `python-node` node rejected at the parse stage (`invalid_sql` or `unqualified_reference`, one of its declared reads' SQL) matches the `python-parse` type and enters this same contract-fix flow: the same `contract_file` and `image_packages` context steps, the same pre-flight checks and the same gate as the validation type, differing only in its evidence — the parser's `detail` from the trigger stands in for a runner log, and there is no code bundle to read, since the rejection precedes the parse that produces one — and in its prompt (the same `propose_python_fix` tool).
The fix's release check it submits is judged first by its own parse leg, which is what proves the read now parses and resolves.
A `python-csv` or `python-api` node rejected at the parse stage matches no type and is handed over with the code `no_type`, its only read being an S3 URI (or none) that the parser has nothing to reject in.

**The same flow for a python-csv node.**
A python-csv node carries `node_type=python-csv` instead, has no script at all, and rejects for a different reason — its declared `output_columns` name a column the CSV file's own header does not carry.
It matches the `csv-validation` type rather than `python-validation`, and the LLM call becomes `propose_csv_fix` with a prompt telling the model the CSV file is the source of truth (fix the contract to match it, not the other way round) and that there is no script whose reads must be preserved.
The context steps, the apply-then-package pre-flight check and the gate are the same as the python-node type's.
Only the evidence shown to the model and the read check differ, and the read check differs only for the failing node's own `csv` read: that key's uri may be corrected without refusing the fix, but every other read on every node the answer touches — including a python-node sibling's, in a directory the fix packages whole — is still held to the same "no read may be dropped" rule the python-node type applies everywhere.
See "Built-in types" in `docs/arch/components/agent-remediation.md` for the full delta.

**Why the loop cannot eat itself.**
A failed fix's release check never emits `release.rejected:v1` — its kind is fixed at `POST /release-checks`, never `POST /releases`, so it is never eligible for the candidate-only `release.rejected:v1` stream at all; its only announcement, whatever caused the failure, is `release_check.finished:v1` (see above), which the remediation classifier does not consume.
So a failed fix is never handed back to the classifier as though it were a new failure someone had shipped, and the retry chain the agent already drives through its own gate poller is the only one that ever acts on it.
Polling the runs it submitted is the agent's only path back from a verdict.

**Why nothing from a fix's release check reaches production.**
`concludeValidated` — the one function every "the candidate topology passed" path calls — branches on the check's kind exactly once: a candidate calls `promoteToProduction` and a fix calls `finishFix`, and no path can reach production by taking a different route.
A fix's release check transitions to `passed` and saves there, never reading or writing the live release or a production pointer and never emitting `release.promoted:v1`.
No `release.promoted:v1` means no Neo4j topology swap and no `:NodeVersion` written for the run's id, so an unapproved fix can never enter production history.
Shipping the fix stays a separate, human act: the verified fix goes to the same operator-gated Create PR surface as every other fix (Flow 12).

**Why try n+1 is better informed.**
A failed try keeps the diffs it applied (in the journal and as S3 artifacts) and the errors its release checks reported.
The `previous_tries` context step renders the last three earlier tries at a cluster's failure into every prompt, with the diffs, what pre-flight and the cross-cluster checks found and why the gate failed, so the model is told what has already been tried and rejected rather than re-proposing it.
The retry covers the same failing set as the try it follows, even when the rejection names only some of its nodes: the try is one set of edits, so the edits for the nodes that did pass were never offered to anyone and die with the failed try.
Retrying only the still-failing nodes would end in a pull request carrying their fixes alone, silently dropping ones an earlier try had already got right.
Which nodes failed is not lost — it is the try's recorded `verify_error`, which is exactly what the next try is shown.
The next try is opened by the worker from the remediation's stored trigger, so no message is replayed.

**The tries budget is per release, per round.**
The flow's `tries` (3 in `rejected-release`) counts the terminal tries for `(release_id, round)`, the round's hand-over row left out — three whole-release tries, not three tries per broken node.
A try is named by its round and its number in that round ("round 2, try 1"), the number restarting at 1 in each round.
Exhausting the budget records the round's hand-over row (try 0), one `handed_over` fix row covering the whole failing set, and calls no model.

### 11b. Remediation Retry Round (Try Again on a Rejected Release)

A rejected release is a dead end for remediation once every failed node's latest try has settled without an open PR — nothing generating, nothing verifying, nothing proposed and still awaiting review — and only a human can move it forward.
The release page surfaces a **Try again** button exactly in that state (it stays hidden while any try is in flight, since a retry then would only race it).
Clicking it does not require a new commit: it asks `release-controller` to run the release's own stored rejection back through the classifier once more, as round N+1.

```mermaid
sequenceDiagram
  participant OP as operator (browser)
  participant UI as ui
  participant RC as release-controller
  participant RA as agent-remediation (gRPC 50054)
  participant RM as remediation (classifier)

  OP->>UI: POST /api/releases/:id/retry-remediation ("Try again")
  UI->>RC: POST /releases/{id}/retry-remediation
  RC->>RC: load release FOR UPDATE

  alt release not found
    RC-->>UI: 404 { error: not_found }
  else status != rejected
    RC-->>UI: 409 { error: not_rejected }
  else reject_reason not healable<br/>(only compile_failed, invalid_sql, unqualified_reference, duplicate_table, seed_build_failed, validation_failed qualify)
    RC-->>UI: 409 { error: not_healable }
  else no stored rejection_payload (release predates the column)
    RC-->>UI: 409 { error: not_retryable }
  else round >= MaxRounds (3)
    RC-->>UI: 409 { error: rounds_exhausted }
  else
    RC->>RA: ListFixes({release_id})
    alt gRPC call itself fails
      RA-->>RC: error
      RC-->>UI: 502 { error: fix_reader_unavailable }
    else any node's latest try is generating/verifying/proposed,<br/>or its PR is opening/open/merged
      RA-->>RC: fixes
      RC-->>UI: 409 { error: fix_open, fix_id, pr_url }
    else every node's latest try is terminal and unclaimed
      RA-->>RC: fixes
      Note over RC: round = round + 1 (StartRound records<br/>a "round_started" transition, saves)
      Note over RC: payload = release_id, round=round and rejection, the stored<br/>rejection_payload unchanged, stored under the default tenant
      RC->>RM: publish round.requested:v1 { release_id, round=round,<br/>rejection } (enveloped, event_id = the outbox row id, a UUIDv5 of remediation-retry:<release_id>:<round>)
      RC-->>UI: 202 { release_id, round=round }
      UI-->>OP: status pill "rejected · round N", fix polling restarts

      Note over RM: newRoundRequestedHandler decodes the envelope (no tenant → dead-lettered) and passes<br/>rejection to classifyRejectionBody, the code that reads release.rejected:v1 (Flow 11),<br/>which classifies every per_node entry again under the envelope's tenant
      RM->>RM: classification_decision upsert keyed (source, release_id,<br/>round, node_id) — a fresh slot, independent of round 1's rows
      RM->>RA: heal.triggered:v1 { ...as Flow 11, round=round }<br/>(event_id derived with the suffix "|round|N" so it never collides with round 1's trigger)
      Note over RA: the tries budget and the try number start again for this round<br/>(the flow's tries counts the terminal tries of release_id and round,<br/>the round's hand-over row left out), so the round's first try is try 1
    end
  end
```

**Why the round bump is not a queue transition.**
Every other release state change in this doc is driven by an inbound stream message through the FIFO queue advance.
A retry is triggered by a human clicking a button, so `RetryRemediation` runs synchronously in the HTTP handler against a `FOR UPDATE`-locked release row and never touches the release's own `status` or the FIFO queue — `rejected` stays `rejected`; only `round` and the replayed rejection change.
Everything after the retry stream — classification, fix, a fix's release check, human PR review — is Flow 11 / 11a / 12 run again, with round N+1 threaded through the trigger.

**Why the check reads agent-remediation over gRPC, not remediation's own table.**
`classification_decision`'s round-scoped natural key only tells release-controller whether a node was *classified* again, not whether a fix from that classification is still being worked or already out for review — that state lives entirely in agent-remediation's `fix` table.
`RetryRemediation` reads it directly via `ListFixes` rather than inferring it from an event it would otherwise have to wait for, so the refusal is synchronous: the operator sees "a fix is already proposed" immediately, not after a round trip through two more components.

**What ends the loop.**
A round exhausts remediation the same way round 1 does: every failed node reaches a terminal, unclaimed outcome (`skipped`, `failed`, or `handed_over`, or a `proposed` fix nobody opened a PR for).
At that point the release is a dead end again and, below the cap, the button reappears for round N+2.
At `MaxRounds = 3` the button is replaced by a fixed message telling the operator to push a new commit instead — the round counter belongs to this one release's rejection and there is no route back to round 1 short of a fresh `POST /releases`.

### 11c. Public API Submit (CD Pipeline → ui → release-controller)

A deploy pipeline never talks to `release-controller` directly.
It calls `ui`'s public `/api/v1`, authenticating with the GitHub Actions OIDC token of its own workflow run instead of a stored secret.
`ui` turns that token into a set of projects the pipeline's repository may release, forwards the submission to `release-controller` with the provenance taken from the token, checks that the stored release is the one that was sent, and the pipeline polls the release until it reaches a terminal status.
The release then passes through the release check of Flow 11 unchanged.

```mermaid
sequenceDiagram
  participant CI as CD pipeline (GitHub Actions)
  participant GH as GitHub OIDC issuer
  participant UI as ui
  participant RC as release-controller

  CI->>GH: request an ID token (audience = the install's ciAuth.audience)
  GH-->>CI: RS256 JWT {iss, aud, repository_id, repository, sha, ref, ref_protected, workflow_ref, run_id, iat, exp}

  CI->>UI: POST /api/v1/releases {release_id, project, image_tag, bootstrap?, rebaseline?} + Authorization Bearer token
  Note over UI: bearerAuth — on /api the header is the only credential considered<br/>(the CI issuer is trusted only while the bindings hold at least one entry)
  UI->>GH: GET /.well-known/openid-configuration and jwks_uri (lazy on first use, then cached, refetched on an unknown kid)
  alt issuer unreachable, its discovery document or key set cannot be fetched, read or parsed, or the set has no usable RS256 key, a duplicated kid, or an RSA key under 2048 bits
    UI-->>CI: 503 auth_unavailable
  else header or token rejected
    Note over UI: not "Bearer <token>", untrusted iss, no published key for its kid, bad signature, wrong aud, non-RS256, expired, iat more than 60 s ahead, or exp minus iat above 1 hour<br/>audit bearer_rejected
    UI-->>CI: 401 invalid_token
  else token verified
    Note over UI: ci principal — resolve grants: every project with at least one binding whose<br/>repositoryId, ref, refProtected, environment and workflowRef (each one that is set) match the token's claims
    alt more than 30 submissions in the last minute for this repository
      Note over UI: audit release_submit outcome 429
      UI-->>CI: 429 rate_limited
    else body has an unknown field, a missing or mistyped required field, or a release_id outside ^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$
      Note over UI: audit release_submit outcome 400
      UI-->>CI: 400 bad_request
    else repository bound to no project, not bound to this project, or bootstrap:true without allowBootstrap
      Note over UI: audit release_submit outcome 403
      UI-->>CI: 403 forbidden or bootstrap_not_allowed
    else repo or commit_sha supplied and different from the token's repository and sha
      Note over UI: audit release_submit outcome 403
      UI-->>CI: 403 claim_mismatch
    else authorized
      Note over UI: repo ← token.repository, commit_sha ← token.sha (the caller's word is never used)
      UI->>RC: POST /releases {project, release_id, image_tag, bootstrap?, rebaseline?, repo, commit_sha}
      alt release-controller unreachable, or any status other than 202, 400, 409
        Note over UI: audit release_submit
        UI-->>CI: 503 upstream_unavailable
      else 400 (invalid input, rebaseline without bootstrap included)
        Note over UI: audit release_submit outcome 400
        UI-->>CI: 400 bad_request
      else 409 (the id names a fix's release check, or a candidate whose project, image tag for that project, manifest kind, bootstrap, rebaseline, repo or commit_sha differ from the submission)
        Note over UI: audit release_submit outcome 409
        UI-->>CI: 409 release_kind_conflict (a generic message for a CI principal, release-controller's message for a person)
      else 202 accepted (a new candidate, or an identical resubmit at any status)
        Note over UI: audit release_submit outcome 202
        UI-->>CI: 202 {release_id, status}
      end
    end
  end

  Note over RC: the release runs Flow 11 (compile, parse, validate, promote or reject)

  loop until terminal
    CI->>UI: GET /api/v1/releases/{release_id} (same bearer verification)
    alt more than 300 reads in the last minute for this repository (counted apart from submissions)
      Note over UI: audit release_read_limited outcome 429
      UI-->>CI: 429 rate_limited
    else
      UI->>RC: GET /releases/{release_id}
      alt the release's project is not one of the repository's grants
        UI-->>CI: 404 not_found (the same answer as a missing release)
      else
        UI-->>CI: 200 {release_id, project, status, terminal, bootstrap, rebaseline, repo, commit_sha, reject_reason, reject_detail, ui_url}
      end
    end
  end
```

**Why `ui` fills `repo` and `commit_sha` from the token.**
They are the release's immutable provenance, later used to read source from GitHub for remediation and to link the release to its commit.
A pipeline's claim about them is worth no more than any other client input, whereas the token's `repository` and `sha` were asserted by the issuer.
A body that supplies a different value is refused rather than silently overwritten.

**Why release-controller decides a reused `release_id`.**
The candidate `releasecheck.Check` owns the rule that one `release_id` names one release.
`ReceiveCandidate` loads any stored check inside its transaction; when there is none it inserts through the insert-only `ReleaseCheckRepository.Create` (`ON CONFLICT (check_id) DO NOTHING`), and when a concurrent first submission of the same id wins that insert it loads the winner instead of overwriting it.
The stored check is asked `MatchesSubmission`: the project, the image tag it holds for that project (activation keeps it when it fills in the other projects' tags), the manifest kind (an absent `kind` meaning `dbt`), the bootstrap flag, `repo` and `commit_sha` must all equal the submission's.
A match is an idempotent no-op answered 202; a mismatch is `ErrReleaseIDConflict`, answered 409.
Every caller of `POST /releases` gets the same answer, and `ui` only maps the 409 to `release_kind_conflict`, so a `202` always means this submission is the stored release.

**Why an unbound read is a 404.**
A repository may read only the releases of projects it is bound to.
Answering another project's release with 403 would confirm that the id exists and name the project it belongs to; answering 404, exactly as for a missing release, reveals neither.
A repository bound to no project at all is refused every route, `GET /api/v1/live-release` included, and with no bindings configured the CI issuer is not trusted at all.

**Why a viewer or operator human can use the same routes.**
A bearer ID token from the login issuer, or a session cookie, resolves to a `human` principal, and `authorize` allows an operator to submit for any project and a viewer to read only.
The submit and read rate limits apply to humans as well, keyed per user.

### 11d. An Ontology Release (Fill In and Check Every Project's Contracts)

The install's company ontology is released like a project, with the kind `ontology`, from a repository of its own.
It declares no node, so the release has no compile leg, no seed build and nothing to validate.
What it changes is how the contracts of the other projects are stored and whether they pass: topology-controller reads the ontology before any manifest, stores each contract of a project the ontology declares filled in from it, and checks every contract of the release against it.
The trace: `company-ontology` releases a new `ontology.yaml` that drops the property `Order.amount_eur`, which the contract `shop.py_orders` of the project `shop-py` binds a column to.
Both outcomes of the check are shown.

```mermaid
sequenceDiagram
  participant CI as CD pipeline (ontology repository)
  participant UI as ui
  participant RC as release-controller
  participant TC as topology-controller
  participant S3 as S3
  participant CT as catalog

  CI->>S3: PutObject company-ontology/<release_id>/ontology.yaml
  CI->>UI: POST /api/v1/releases {release_id, project: company-ontology, image_tag, kind: ontology}
  Note over UI: the checks of Flow 11c: token, body, the repository bound to the project
  UI->>RC: POST /releases
  alt ONTOLOGY_ENABLED is false
    RC-->>UI: 400 kind "ontology" is accepted only when the install's ontology switch is on
    UI-->>CI: 400 bad_request
  else another project is the install's ontology, or the project changes between kind ontology and a node kind
    Note over RC: ontology submissions take the release-queue lock before the check is loaded<br/>the production pointers and the checks not ended are read
    RC-->>UI: 409 with the whole text as the body
    UI-->>CI: 409 release_kind_conflict, the kind-change text as it is, the second-ontology text without the other project's name
  else accepted
    RC-->>UI: 202 {release_id, status: received}
    UI-->>CI: 202
    Note over RC: at activation the manifest set is the ontology's new key plus the production pointer of every project<br/>the kind has no compile leg, so the check goes from Received straight to Parsing
    RC->>TC: release.requested:v1 (manifest_keys, the ontology entry with kind ontology)
    TC->>S3: GetObject every manifest, ontology.yaml among them
    Note over TC: the ontology stage loads the file before any manifest is parsed
    alt the file is not UTF-8 text, does not load, has an error of its own, or has no release id in its key
      TC->>RC: release.parsed:v1 failed, invalid_artifact, naming company-ontology
    else loaded
      Note over TC: each manifest is parsed, each contract is stored filled in from the ontology (resolve)<br/>a contract of a project the ontology does not declare stays as written
      Note over TC: ontology_check.check runs the release rules over every stored contract<br/>progress is reported after each contract
      alt an error names a contract, here shop.py_orders
        Note over TC: one failed node per contract, kind invalid_contract, detail: ontology contract, then the message<br/>every failed node belongs to another project
        TC->>RC: release.parsed:v1 failed, invalid_contract, failed_nodes
        Note over RC: the release is Rejected and release.rejected:v1 is sent<br/>invalid_contract is not healable, so remediation proposes no fix<br/>production keeps the old ontology and the old production pointer
      else no error
        TC->>S3: PutObject the contract bundle (the ontology value names the ontology and lists the warnings and information) and the topology artifact
        TC->>RC: release.parsed:v1 ok
        Note over RC: no node changed, so the release promotes directly<br/>the ontology project gets a production pointer of kind ontology
        RC->>CT: release.promoted:v1 (contract bundle URI and SHA-256)
        CT->>S3: GetObject the contract bundle
        Note over CT: a contract version for each node whose stored contract changed<br/>each CONTRACT_PROMOTED edge records the ontology version, release id and SHA-256 of the file<br/>the live folder is rewritten, with absolute ontology links when ONTOLOGY_BASE_URL is set
      end
    end
  end
```

**Why an accepted release can still be refused.**
Intake reads the production pointers only, so a queued dbt release and a queued ontology release of one project both get a 202.
When the second of them comes up to run, the queue advance meets the pointer the first one wrote and rejects it `invalid_artifact` with the same kind-change text, requests no parse and writes no pointer.

**Why an ontology release can reject another project's node.**
Every release carries the production pointer of every project, the ontology's included, and topology-controller checks the contracts of the whole release.
A new ontology that removes a thing or a property therefore breaks the bindings that name it in projects that did not change.
The rejection names those nodes, each with the rule that found the problem, and production keeps the old ontology until a release passes.

**Why the switch off needs no special path.**
With `ONTOLOGY_ENABLED` false, release-controller refuses the kind and topology-controller never reads an ontology: each contract is stored with its ontology part taken away, so a release's contracts and hashes are the same with or without an ontology in it.

## 12. Human-Gated Create PR (Remediation Surface)

An operator reviews a fix in the Remediation tab and clicks **Create PR**.
ui reads the fix's `pr_projects` — the sorted owning-project groups its pull requests split into (`[""]` for an unsplit fix) — and repeats the claim / GitHub-create / record sequence once per group, independently: a group that already has a PR is skipped rather than retried, and a group that fails does not lose a group that already succeeded in the same request.
agent-remediation enforces single-winner idempotency per (fix, project).
The PR's eventual close is then mirrored back onto its (fix, project) row by a background reconciler, independent of ui.

```mermaid
sequenceDiagram
  participant OP as operator (browser)
  participant UI as ui
  participant RA as agent-remediation (gRPC 50054)
  participant EC as execution-controller (internal port 50058)
  participant GH as GitHub App API

  OP->>UI: POST /api/remediation/fixes/:id/pull-request (operator role required)
  UI->>RA: GetFix(id)
  alt not found
    RA-->>UI: NOT_FOUND
    UI-->>OP: 404
  else found
    RA-->>UI: { pr_projects: [...] } — [""] for an unsplit fix
    Note over UI: projects := sorted(pr_projects)

    loop each project in projects, independently
      UI->>RA: BeginPullRequest(id, project)
      Note over RA: CAS, scoped to this (fix, project) row:<br/>pr_state '' or 'failed' → 'opening' (guarded on source_resolved=true AND status='proposed')<br/>Stamps pr_claimed_at — RETURNING reads it back into the response<br/>Returns repo, commit_sha, branch (agent-remediation-computed, project-scoped), claimed_at, edits (this project's files only), approvers (the owners of this claim's fixed nodes)<br/>Returns FAILED_PRECONDITION + this project's existing pr_url if already opening/open<br/>Returns FAILED_PRECONDITION if source_resolved=false or status is not 'proposed'

      alt already opening or open for this project
        RA-->>UI: FAILED_PRECONDITION { pr_url }
        Note over UI: skip — this project already has a PR, report its URL, do not touch GitHub
      else source_resolved=false, or status is not 'proposed'
        RA-->>UI: FAILED_PRECONDITION
        Note over UI: record a per-project error, continue to the next project
      else claim granted
        RA-->>UI: { repo, commit_sha, branch, claimed_at, edits, resolved_node_ids, approvers, ... }

        alt edits list empty and no single-file fallback
          Note over UI: nothing to commit for this project — refuse rather than open an empty PR
          UI->>RA: FailPullRequest(id, claimed_at, project)
          Note over UI: record a per-project error, continue to the next project
        else edits usable (an edits-empty row falls back to its single-file fields)
          alt the read fails for any edit
            UI->>EC: ReadStoredFile(key of edit.content_uri) (any edit)
            EC-->>UI: error
            UI->>RA: FailPullRequest(id, claimed_at, project)
            Note over UI: record a per-project error, continue to the next project
          else all edits fetched
            loop each edit for this project
              UI->>EC: ReadStoredFile(key of edit.content_uri)
              EC-->>UI: corrected file content, in chunks
            end

            UI->>GH: mint installation token (App JWT → /installations/:id/access_tokens)
            UI->>GH: GET /repos/{repo}/git/ref/heads/main → main's head SHA
            opt commit_sha is not main's head
              UI->>GH: GET /repos/{repo}/git/commits/{commit_sha} (the release commit must exist)
              loop each edited path
                UI->>GH: GET /repos/{repo}/contents/{path}?ref=commit_sha and ?ref=main head → blob SHAs (404 = absent)
              end
            end
            alt a path differs between commit_sha and main's head
              UI->>RA: FailPullRequest(id, claimed_at, project)
              Note over UI: per-project error names each changed path, nothing is written to GitHub
            else every path is the same at both
            UI->>GH: POST /repos/{repo}/git/refs (branch off main's head, 422 "already exists" treated as idempotent)
            UI->>GH: GET /repos/{repo}/git/commits/{main head} → base tree SHA
            loop each edit
              UI->>GH: POST /repos/{repo}/git/blobs (base64 content)
            end
            UI->>GH: POST /repos/{repo}/git/trees (base_tree=main head's tree SHA, one entry per edit, mode 100644)
            UI->>GH: POST /repos/{repo}/git/commits (tree=new tree SHA, parents=[main head])
            Note over GH: every edited file for this project lands in this one commit
            UI->>GH: PATCH /repos/{repo}/git/refs/heads/{branch} (sha=new commit SHA, force=true)
            UI->>GH: POST /repos/{repo}/pulls (base=main, head=branch)
            Note over GH: 422 "PR already exists for head" → GET existing PR (its reviewers are not asked again)
            opt a new PR, and the claim names owners GitHub can be asked for
              UI->>GH: POST /repos/{repo}/pulls/{number}/requested_reviewers (owners as users and teams)
              Note over UI: a refusal is retried for each owner alone, then the body is rewritten<br/>with PATCH /repos/{repo}/pulls/{number} so refused owners read (review request refused).<br/>Each refusal is a warning, never a failure
            end

            alt GitHub step errors
              UI->>RA: FailPullRequest(id, claimed_at, project)
              Note over RA: CAS: pr_state 'opening' → 'failed' (retryable), scoped to this (fix, project) row<br/>released=false (not an error) if the claim already moved on —<br/>e.g. the opening sweep released it first on a slow file read or GitHub step
              Note over UI: record a per-project error, continue to the next project
            else GitHub step succeeds
              GH-->>UI: { pr_url, pr_number }
              UI->>RA: RecordPullRequest(id, pr_url, pr_number, opened_by=session.user_id, project)
              Note over RA: CAS: pr_state 'opening' → 'open' for this (fix, project) row (WHERE pr_state='opening')<br/>pr_opened_at = now(), pr_opened_by = user_id<br/>INSERT agent_remediation_outbox (fix.pr_opened:v1, pointer-only)<br/>a CAS miss (e.g. the opening sweep already recorded this same claim) is a silent no-op, not an error
              RA-->>UI: ok
              Note over UI: append { project, pr_url, pr_number } to the response's pull_requests
            end
            end
          end
        end
      end
    end

    Note over UI: every project attempted — pull_requests[] holds every success (opened or already-open),<br/>errors[] holds every per-project failure, warnings[] every refused reviewer request
    alt no project succeeded
      UI-->>OP: 502 { pull_requests: [], errors: [...], warnings: [] }
    else some but not all succeeded
      UI-->>OP: 207 { pull_requests: [...], errors: [...], warnings: [...] }
    else every project succeeded
      UI-->>OP: 200 { pull_requests: [...], errors: [], warnings: [...] }
    end
  end
```

> After a new pull request opens, ui asks the owners of the claim's fixed nodes (`BeginPullRequest.approvers`, each node's owner as agent-remediation's runner recorded it) to review it: an owner written `org/team` is a team reviewer when `org` owns the repository (another org's team is only listed), a GitHub login a user reviewer, and any other owner (an email address, say) is only listed under `### Owners` in the body.
> The App needs no permission beyond `pull-requests:write` for this, and a team can be asked only when it has access to the repository.
> When GitHub refuses the combined request, each owner is asked on its own and the body is rewritten to mark the refused ones.
> The pull request is open and recorded whatever GitHub answers, and each refusal comes back in `warnings`.

> ui checks for a configured GitHub App (`GITHUB_APP_ID`/`GITHUB_APP_PRIVATE_KEY`/`GITHUB_APP_INSTALLATION_ID`) before even calling `GetFix`, returning 503 if it is absent.
> The deterministic branch name and the GitHub-level "PR already exists for head" guard together make each project's slice of the flow safe to retry independently: a double-click or browser reload issues a second `BeginPullRequest` for that project, which — if the first already reached `opening`/`open` — short-circuits with the existing `pr_url` before touching GitHub again, without disturbing any other project's claim.
> `FailPullRequest` resets that one (fix, project) row's `pr_state` to `failed` so a subsequent click by the same or a different operator can retry just that project cleanly; it is a compare-and-set on the `claimed_at` its own `BeginPullRequest` call returned, not an unconditional write, so a claim this same request already lost — released by the opening sweep after the grace period elapsed while the file reads and GitHub round trips were still in flight, then re-claimed by someone else — is never reset out from under its new owner.
> `RecordPullRequest` carries the same guard on the way into `'open'`: its CAS only fires while that row is still `'opening'`, so if the opening sweep (Flow 12b) recovers and records the same PR first — recomputing the same deterministic branch and finding it on GitHub — this call's own attempt is a harmless no-op rather than a second write or a second outbox entry; ui still reports that project's PR link either way, since the PR itself was already created by the time this call runs.
> The `fix.pr_opened:v1` outbox event feeds catalog's case-base fixes consumer (see Flow 11's "Failure-precedent case base" above), which records the opened PR as a `:Fix` linked from its `:FailurePrecedent`.

### 12a. PR-Outcome Reconciler (Close-Loop Tail)

Independent of the operator-driven flow above, a background loop in agent-remediation polls GitHub for every fix whose `pr_state='open'` and mirrors the terminal outcome back onto the row.

```mermaid
sequenceDiagram
  participant RA as agent-remediation (reconciler)
  participant GH as GitHub Pulls API
  participant PG as agent-remediation Postgres

  loop every REMEDIATION_PR_POLL_INTERVAL (default 60s)
    RA->>PG: ListOpenPullRequests(limit=50) -- pr_state='open', oldest-opened first
    loop each open-PR row
      RA->>GH: GET /repos/{repo}/pulls/{number}
      alt PR still open
        GH-->>RA: state=open
        Note over RA: leave row untouched — retried next pass
      else PR closed
        GH-->>RA: state=closed, merged=<bool>, closed_at
        Note over RA: outcome = merged if merged=true else rejected
        RA->>PG: RecordOutcome(id, outcome, closed_at) -- 1 tx:<br/>CAS pr_state 'open' -> outcome<br/>INSERT agent_remediation_outbox (fix.pr_closed:v1, pointer-only)
        alt CAS hit (row was still 'open')
          Note over PG: pr_state=outcome, pr_closed_at=closed_at — outbox row committed
        else CAS miss (row already left 'open')
          Note over PG: no-op -- nothing written, no event emitted
        end
      end
    end
  end
```

> Per-row errors — a failed GitHub read or a failed `RecordOutcome` — are logged and skipped so one bad row never blocks the rest of the batch; that row is retried on the next pass.
> A PR reopened on GitHub after reaching `merged`/`rejected` is not tracked: the reconciler only lists `pr_state='open'` rows, so a terminal row is never re-examined.
> The outbox publisher drains the `fix.pr_closed:v1` row on its own loop, same as every other outbox entry; catalog's case-base provenance consumer (group `catalog-fix-pr-closed-provenance`) reads it to stamp the `:PullRequest`'s terminal state and, on a merged outcome, draw the `[:RESOLVED_BY]`/`[:EDITED]` provenance edges.

### 12b. Opening Sweep (Stranded-Claim Recovery)

`RecordPullRequest` in Flow 12 is explicitly best-effort: by the time it runs, the PR already exists on GitHub, so ui logs loudly and returns the PR link to the operator on failure rather than failing the request.
That leaves the claimed (fix, project) row stuck at `pr_state='opening'` in the `fix_pull_request` child table, with no `pr_url`, which the UI reads as "no PR yet" — inviting a duplicate.
Because the PR lifecycle is per (fix, project), a fix split across several owning projects can have several independently-stuck claims, one per project, each recovered or released on its own.
The same background reconciler that drives Flow 12a also sweeps these stuck claims, on the same tick.

```mermaid
sequenceDiagram
  participant RA as agent-remediation (reconciler)
  participant GH as GitHub Pulls API
  participant PG as agent-remediation Postgres

  loop every REMEDIATION_PR_POLL_INTERVAL (default 60s)
    RA->>PG: ListStuckOpening(limit=50, cursor) -- reads fix_pull_request child rows with pr_state='opening',<br/>(created_at, id, project) order (project breaks ties between one fix's several stuck children), resumes after cursor
    PG-->>RA: rows, next_cursor
    Note over RA: cursor := next_cursor (nil wraps to the start) -- advanced before any row below is handled
    loop each stuck-opening (fix, project) child row
      Note over RA: recompute branch_name = BuildBranch(release_id, round, try, project) --<br/>remediation/<release_id>/round<r>/try<t>/<project>, or remediation/<release_id>/round<r>/try<t> for the unsplit ("") group
      RA->>GH: GET /repos/{repo}/pulls?head={owner}:{branch_name}&state=all&per_page=1
      alt PR found
        GH-->>RA: [{ number, html_url, created_at }]
        RA->>PG: Record(id, project, pr_url, pr_number, opened_by="") -- 1 tx:<br/>CAS on the (id, project) child row: pr_state 'opening' -> 'open' (WHERE fix_id=id AND project=project AND pr_state='opening'), pr_opened_at=created_at, pr_claimed_at=NULL<br/>INSERT agent_remediation_outbox (fix.pr_opened:v1)
        alt CAS hit (row was still 'opening')
          Note over PG: gap closed -- UI now shows the recovered pr_url for this project
        else CAS miss (ui's own RecordPullRequest recorded this same claim first)
          Note over PG: no-op -- nothing written, no event emitted
        end
      else PR not found
        GH-->>RA: []
        alt pr_claimed_at is NULL
          Note over RA: unmeasurable claim age (the fix_stamp_pr_claimed_at trigger did not run -- schema corruption or a manual edit) — leave untouched
        else now - pr_claimed_at > REMEDIATION_PR_OPENING_GRACE_PERIOD
          RA->>PG: FailStuckOpeningPR(id, project, observed_pr_claimed_at) -- CAS on the (id, project) child row:<br/>pr_state 'opening' -> 'failed', pr_claimed_at=NULL<br/>WHERE fix_id=id AND project=project AND pr_state='opening' AND pr_claimed_at=observed_pr_claimed_at
          alt CAS hit
            PG-->>RA: true
            Note over PG: retryable: BeginPR's claim guard accepts '' or 'failed'
          else CAS miss (released and re-claimed since this row was listed)
            PG-->>RA: false
            Note over RA: leave the fresh claim untouched -- never overwrite a claim this pass did not observe
          end
        else within the grace period
          Note over RA: leave row untouched — retried next pass
        end
      end
    end
  end
```

> `BeginPullRequest` stamps `pr_claimed_at` with the wall-clock moment it claims the row (via the component's `Clock` port, not SQL `now()`) and reads the persisted value back into its response so the caller can present it to a later `FailPullRequest` call; a `BEFORE UPDATE` trigger (`fix_stamp_pr_claimed_at`) stamps it with `clock_timestamp()` instead whenever a row's `pr_state` is becoming `'opening'` and the column is still `NULL` — closing the gap for a claim taken by a binary that predates the column and cannot be taught to set it itself, so every claim carries a value regardless of writer version.
> The same trigger clears `pr_claimed_at` back to `NULL` on **every** transition out of `'opening'`, unconditionally, regardless of what value (if any) the transitioning statement itself wrote to the column — this is the database-boundary guarantee, not an application-layer convention each writer must remember: a binary that predates the column issues its `RecordPullRequest`/`FailPullRequest`-equivalent write without mentioning `pr_claimed_at` at all, and without this trigger clause the column would keep the exiting claim's stale value in place for the next claim to inherit.
> Combined with the fill-when-NULL clause, a row entering `'opening'` is therefore always guaranteed to find `pr_claimed_at NULL` beforehand, so a later re-claim of the same fix (`opening → failed → opening`) always ages from its own claim time, never an earlier one — regardless of which binary version performed either transition.
> The sweep compares `now - pr_claimed_at` directly against `REMEDIATION_PR_OPENING_GRACE_PERIOD`, read from a stored timestamp rather than tracked in memory: a claim taken moments before a pass runs is never raced out from under an operator, because its age is always far short of the grace period regardless of the reconciler's poll interval or how many passes have run.
> The release itself is a compare-and-set on the exact `pr_claimed_at` the caller observed or was itself given (`FailStuckOpeningPR`), not a blind `pr_state='opening'` write, and this applies to both callers of that CAS: the reconciler's opening sweep releasing a claim it read earlier in the same pass, and `FailPullRequest` releasing the exact claim its own `BeginPullRequest` call acquired.
> A claim released and re-claimed by a second reconciler instance, an operator's retry, or the opening sweep itself (if the S3/GitHub round trip in Flow 12 outlives the grace period) between the caller's own claim/observation and this point leaves the CAS a no-op (`released=false`, not an error), so the fresh claim is never clobbered — this is the fresh-claim invariant every write against an `'opening'` row must preserve, and a claim's age is never computed from an earlier claim's timestamp.
> `RecordPR` — the write both this sweep's `Record` step and ui's own `RecordPullRequest` call issue to resolve a claim into `'open'` — preserves the same invariant with a `WHERE pr_state='opening'` guard rather than a blind write: whichever of the two callers reaches the row first wins, and the other's call is a no-op, never a second write racing to overwrite the first with the same pr_url and pr_number.
> A row with `pr_claimed_at IS NULL` — unmeasurable regardless of cause — is left untouched rather than swept, since an unmeasurable claim can never safely be judged stale.
> A per-row GitHub error leaves the row untouched regardless of its age — an inconclusive read is not a confirmed miss — and does not block the rest of the batch.
> Because the cursor advances to the next page before any row in the current page is handled, a page of persistently unresolvable rows (a standing GitHub error, or a claim that never ages out) never keeps the rows behind it out of every pass: a page shorter than the limit wraps the cursor back to the start, so a full rotation through every stuck row repeats indefinitely instead of a single stuck prefix monopolizing every pass.

## 13. Catalog Backup and Restore

catalog backs up each tenant's graph at every slot of `CATALOG_BACKUP_SCHEDULE` (UTC), and `catalog-backup restore` returns a tenant's graph to one backup.
Both hold the tenant's backup lease, so no catalog write of the tenant lands meanwhile.

```mermaid
sequenceDiagram
  participant SCH as catalog backup scheduler
  participant CON as catalog consumer
  participant NEO as Neo4j
  participant S3 as S3

  Note over SCH: slot of CATALOG_BACKUP_SCHEDULE (UTC), for each tenant the graph lists
  SCH->>S3: open the multipart upload of tenants/{tenant}/backups/catalog/{UTC second}.jsonl.gz
  SCH->>NEO: Acquire the lease on (:Meta {tenant_id, key backup}), waiting for in-flight writes
  Note over SCH,NEO: lease held by another backup or a restore → skipped, upload aborted
  Note over SCH,NEO: a message between two batches of its code versions, or between its contract versions and its live-folder marker → asked again every 2 s until its last write, or 2 min after its last write
  CON->>NEO: Write for the tenant — the backup gate finds the lease held → ErrWritesPaused
  Note over CON: the consumer pauses and re-runs the message later, no dead letter
  loop every 30 s while the backup runs
    SCH->>NEO: Renew the lease (lost, or no record moved for 2 min → stop, release, abort)
  end
  SCH->>NEO: one read transaction — counts per label and type, then every node, then every relationship
  SCH->>S3: each record through the S3 backup store, which writes gzipped JSON lines in 8 MiB parts
  SCH->>NEO: confirm the lease is still held
  SCH->>S3: complete the upload
  SCH->>NEO: Release the lease
  CON->>NEO: Write lands, with its processed-message marker
  SCH->>S3: list the tenant's backups, delete all but the newest CATALOG_BACKUP_KEEP
```

A restore (`kubectl exec deploy/catalog -- catalog-backup restore <object key> --yes`) streams the object once to check the whole file with no lease and no write, takes the tenant's lease (kind `restore`), streams it again and compares the header before it wipes the tenant's graph (apart from the lease node), loads the nodes and then the relationships, runs the startup migration, confirms the lease and releases it.
A failure after the wipe leaves the graph partial (`ErrPartialRestore`); running the same restore again repairs it.
The consumer groups are not rewound, so what was written after the backup is lost; re-announcing the live release (`announce-topology --reannounce-live`) brings the live topology back.
Details in `docs/arch/components/catalog.md`, "Backup: the scheduled backup and the restore".

## 14. Seed Reload That Drops the Table (Postgres)

A seed's full refresh creates the seed's table again and rebuilds, in the same run, the continuo views below the seed; a plain load keeps the table on every warehouse and rebuilds nothing.
The trace: finance promotes a release that adds the column `source` to `analytics.seed_fx_rates_eur`, a seed set to `+full_refresh: true`, which two continuo views read: `analytics.fx_rates_current` over the seed and `analytics.fx_rates_latest_eur` over that view.
A view below the seed is rebuilt whatever its schedule: a dormant view, which belongs to no schedule, is rebuilt like the others, and a rerun or rebase of the run rebuilds it again if its rebuild did not finish.
The warehouse is Postgres (`WAREHOUSE_ENGINE=postgres`, family `schema_bound`).
The rules are in `components/run-controller.md`, "Seed reloads", and the notices in `components/release-controller.md`, "Seed reload notices".

```mermaid
sequenceDiagram
  participant TC as topology-controller
  participant RC as release-controller
  participant UI as ui
  participant ST as run-controller
  participant EC as execution-controller
  participant WH as warehouse (Postgres)

  Note over TC: 1. the seed's node carries materialized seed, full_refresh true, seed_columns and the new seed_columns_hash<br/>each view's node carries materialized view
  TC->>RC: release.parsed:v1 (topology artifact reference)
  Note over RC: 2. BuildNotices against the live release: the seed_columns_hash differs, so the columns changed<br/>+full_refresh: true makes the plain load drop the table, so the load is run and rebuilds both views<br/>store the notice (prediction reloads) and a report-mode dependents check for the seed
  RC->>EC: seed.build.requested:v1 (the seed with dependents_check, mode report)
  EC->>WH: 3. seed-build pod: dependents-check init container lists what reads the production table (report mode, the runner exits 0 by itself)
  EC->>WH: then dbt seed into the candidate schema through continuo-dbt's empty seed load: the new columns, no row
  EC->>RC: seed.build.completed:v1 (per_node dependents_check findings)
  Note over RC: ApplyFindings: no object outside continuo, the notice still predicts reloads
  UI->>RC: GET /releases/{id} returns notices, the release page shows one warning strip
  Note over RC: 4. validation checks the seed (its table holds no row, each CSV value fits its column's type)<br/>and builds both views against the new columns, the release is promoted
  RC->>ST: release.promoted:v1
  Note over ST: 5. the seed reconcile decides build, Planner.Seeds plans a promote_seed run<br/>withReloads: recorded and live seed_columns_hash differ, so the change is columns<br/>+full_refresh: true keeps the seed's task on run (reason: columns changed, +full_refresh: true re-creates the table on every load)<br/>ViewClosure adds fx_rates_current and fx_rates_latest_eur, each waiting for what it reads<br/>only the seed is ready: one task.dispatch:v1 with dependents_check mode check, allowed both views
  ST->>EC: task.dispatch:v1 (seed, operation run, plan_reason, dependents_check)
  Note over EC: 6. the seed's Job, which the tenant's worker creates (Flow 17): mask-setup, then stage-in (the parse cache), then the dependents-check init container, then the team container running the block's seed command
  EC->>WH: 7. dependents-check (check mode) lists every object that depends on the seed's table
  alt every dependant is in allowed or acknowledged
    Note over EC: the runner prints its block (checked, dependents all allowed) and exits 0
    EC->>WH: 8. dbt drops the table with cascade, creates it and loads it, in one transaction: both views are gone
    EC->>ST: 9. task.status.updated:v1 succeeded, with dependents_check findings
    Note over ST: one transaction: record the load with its seed_columns_hash in node_materializations<br/>open a view_outages row (missing) for both views, dispatch fx_rates_current
    ST->>EC: task.dispatch:v1 (fx_rates_current, reason rebuild: dropped by the load of analytics.seed_fx_rates_eur)
    EC->>WH: 10. dbt run creates fx_rates_current
    EC->>ST: task.status.updated:v1 succeeded
    Note over ST: close its outage (continuo_view_outage_seconds), dispatch fx_rates_latest_eur
    ST->>EC: task.dispatch:v1 (fx_rates_latest_eur, reason rebuild: dropped by the load of analytics.seed_fx_rates_eur, through analytics.fx_rates_current)
    EC->>WH: dbt run creates fx_rates_latest_eur
    EC->>ST: task.status.updated:v1 succeeded
    Note over ST: 11. close its outage, the run ends succeeded<br/>after the commit: continuo_seed_reloads_total action load, outcome loaded
    UI->>ST: ListRuns(release_id, kind promote_seed), the release page lists the run
  else an object continuo does not rebuild reads the seed
    Note over EC: the runner prints status error, reason unowned_dependents, and exits non-zero<br/>the init container fails, dbt never runs, nothing is dropped
    EC->>ST: task.status.updated:v1 failed, invalid / unowned_dependents, with the findings
    Note over ST: the seed fails (never retried), both views are skipped, the run ends failed<br/>continuo_seed_reloads_total action load, outcome stopped, continuo_seed_reload_stops_total reason unowned_dependents<br/>ListNodeTasks names the objects as blocking_objects for the operator's full refresh
  end
```

> On Trino and DuckDB (`late_binding`) the planner applies the same rule: the same load, the same rebuilds and a `check`-mode dependents check that stops the load on an object outside continuo nobody acknowledged; the views stay in place, so their outages open `stale`, and a materialized view below the seed is rebuilt with `full_refresh`.
> On Trino continuo-dbt's seed load macro replaces the table in one commit without dropping it; on DuckDB dbt drops the table and creates it again, which leaves its views in place.
> The objects an operator acknowledged survive that load, so once it has succeeded the same worker drops them with a one-shot `drop-dependents` Job (`VALIDATION_OP=drop_dependents`), a dependents drop written in the transaction that stores the load's exit record, the load's report waiting for its answer for 55 seconds at most, and what the drop did to each object rides on the seed's final report as the findings' `drops`; a load that fails drops nothing.
> With `+full_refresh` unset on Postgres, step 5 gives the seed's task `full_refresh` (reason `columns changed`), and step 6 runs the block's `seed_full_refresh` command, or fails the task `seed_full_refresh_undefined` before any container when the block has none.
> With `+full_refresh: false`, step 5 refuses the seed's task: it is stored failed `seed_full_refresh_disabled` with no dispatch and both views skipped.
> An operator's full refresh of that seed (`StartSingleNodeRun` with `operation=full_refresh`, or a rerun or rebase of one) is not refused: it overrides the setting for its run.
> The seed's task runs `run` with the mark `overrides_full_refresh_setting` and the reason `full refresh requested by an operator; +full_refresh: false is overridden for this run, so the table is dropped and created again`, and steps 6 to 11 run as above, except that the team container adds continuo's full refresh macro to a copy of the project before the block's `seed` command and checks dbt's run results after it.
>
> A dependents check that cannot reach the warehouse fails the attempt `infra` / `warehouse_unreachable`, which `run-controller` retries within the task's budget, nothing dropped.
> A load that fails on Postgres rolls back with its views intact, and a rebuild that fails leaves its view's outage open, so the view's node page shows "Missing in production since …" until a task of the view succeeds.
> A rebuild waits for its view's write lease like any writing task.
>
> Every run of a Python node whose mode is `replace` has steps 8 to 11 too, with no notice, no seed build and no dependents check before them: the runtime builds the node's table new, loads it and puts it in the place of the old one, which on Postgres is dropped with `cascade`, and the same run then creates the views below it again, each with its own project's image and login (reason `rebuild: dropped by the run of <node>`).

## 15. A Worker Connects to execution-controller

The worker registers once, keeps its identity in its identity Secret, and holds one mutual-TLS connection to execution-controller's worker port.
execution-controller records which instance holds the connection in the worker's lease.

```mermaid
sequenceDiagram
  participant W as worker
  participant K as Kubernetes API
  participant EC as execution-controller (instance ec-1)
  participant PG as Postgres continuo_execution

  W->>K: get identity Secret and registration Secret
  K-->>W: no key yet, token and ca.crt
  Note over W: makes its own ECDSA P-256 key
  W->>EC: Register(worker id, token, certificate request), no client certificate
  EC->>EC: check token (default tenant), id and request
  EC-->>W: Registered(certificate naming tenant and worker, valid 24 h)
  W->>K: update identity Secret (tls.key, tls.crt)
  W->>EC: Attempts stream with its certificate, Hello(id, version, protocols, recipes, Job capacity, done up to, clock offset from an earlier connection, sent at)
  EC->>EC: Judge: worker matches the certificate, a protocol execution-controller takes, same minor version or the one before
  EC->>PG: take the lease: epoch + 1, held_by_instance ec-1, valid_until now() + 45 s, renewed_at now(), from_address, version, protocol version, Job capacity, clock offset,<br/>and, when the worker had no working connection, add the offline spell that ends to worker_offline_spells
  PG-->>EC: epoch, done_up_to
  EC->>PG: read the database's clock: clock_timestamp(), a statement of its own
  EC-->>W: Welcome(epoch, done up to, the first Heartbeat)
  W->>EC: snapshot: Progress(snapshot) per attempt it holds, Exit of each sealed record not stored, then SnapshotDone (Flow 18)
  loop every 15 s, by the worker
    W->>EC: Heartbeat(sent at, running Jobs, Kubernetes answers)
    EC-->>W: Heartbeat, at once (sent at, and when the worker's last message left it and arrived here)
  end
  loop every 15 s, by execution-controller
    EC->>PG: renew every lease ec-1 holds, one statement (valid_until and renewed_at)
    EC->>PG: read the database's clock, a statement of its own
    EC-->>W: Heartbeat (the same times)
  end
  W->>EC: CheckResults(ready, clock offset), at the first offset it measures and when it moves by 1 s or more
  EC->>PG: write ready and clock_offset_seconds at the lease's epoch and instance
  Note over W,EC: 45 s without a message closes the stream on either side
  W--xEC: the stream closes (pod stopped, network)
  EC->>PG: release the lease at its epoch: held_by_instance and valid_until NULL, disconnected_since now(),<br/>and worker_disconnects + 1 for why it ended (worker_closed here)
  Note over W: connects again after 0.5 to 1 s, the step doubling to 60 s while connections fail
```

- A worker that shows a certificate the worker certificate authority did not sign, or an expired one, is refused at the TLS handshake or with `UNAUTHENTICATED`; it registers again before its next connection, keeping its key.
- A Hello execution-controller does not take is answered with a Welcome refusal (`protocol_unsupported` and `version_unsupported` name the version to upgrade to) and takes no lease; the worker logs it and waits longer before its next try.
  A worker that speaks none of the protocol versions execution-controller takes is refused `protocol_unsupported`: "Worker port" in `components/execution-controller.md` names them and what the older one lacks.
- A restarted worker pod finds its key and certificate in the identity Secret and connects without registering, taking the lease at the next epoch.
- Each heartbeat of execution-controller carries the times the worker measures its clock offset with: "Worker port" in `components/execution-controller.md` says when they go, and "Connection" in `components/worker.md`, step 5, how the worker measures.
- Once a third or less of its certificate's validity is left, the worker sends a certificate request on the control stream and keeps the certificate execution-controller answers with; an expired certificate makes it register again.
- Every 100 to 120 minutes, and when the instance shuts down (spread over a few seconds), execution-controller sends Leave; the worker closes the stream and connects again after the delay Leave names, perhaps to another instance.
- A connection counts one disconnect for why it ended (`missed_heartbeats`, `worker_closed`, `shutdown`, `connection_max_age`, `worker_removed`, `stopped_reading`, `replaced` or `error`; once Leave was sent, the Leave's reason), whether or not a newer connection took the lease since; only the older connection of a takeover, and a connection that ended before Welcome, count none.
  Every execution-controller instance exports these rows as the workers' metrics, and the ui's workers page reads them through the internal port.
- The worker reports the last result of each of its checks in Hello and whenever one changes; execution-controller stores them (`worker_connections.checks`), and a worker whose start-up checks have not all passed at once since it started refuses every Run `not_ready` (see "Start-up checks" in `components/worker.md`).
  A person's request from the workers page (`RunWorkerChecks`) is written to `worker_check_requests`, whose notification wakes every instance; the one that holds the worker's lease sends it `RunChecks`, now or at its next connection.
- A worker removed by a row in `worker_removals` loses its connection within moments, through the insert's notification, and its next connection, registration and renewal are refused `worker_removed`.

## 16. The Worker's Lease Moves to a Newer Connection

The newest connection of a worker wins.
An instance that still holds the older epoch learns at its next renewal that it lost the lease, and closes its connection.
When that connection still sends a message, two processes hold the worker's key, and the instance counts a takeover.

```mermaid
sequenceDiagram
  participant W1 as worker (older connection)
  participant A as execution-controller (instance ec-a)
  participant W2 as second process with the worker's key
  participant B as execution-controller (instance ec-b)
  participant PG as Postgres continuo_execution

  W1->>A: Attempts, Hello
  A->>PG: take the lease: epoch 5, held_by_instance ec-a
  A-->>W1: Welcome(epoch 5)
  W2->>B: Attempts, Hello
  B->>PG: take the lease: epoch 6, held_by_instance ec-b, from_address of W2
  B-->>W2: Welcome(epoch 6)
  A->>PG: renew every lease ec-a holds
  PG-->>A: the lease of epoch 5 was not renewed (taken)
  Note over A: stops sending heartbeats on the older connection<br/>and watches it for 20 s
  W1->>A: Heartbeat
  Note over A: a message arrived and the connection is still open<br/>at the end of the watch
  A->>PG: takeovers + 1, read held_by_instance, from_address, epoch
  Note over A: logs Worker taken over: from (W1) and new_from (W2)
  A--xW1: closes the older connection
  A->>PG: release at epoch 5 matches nothing, the lease stays with ec-b
```

- A worker that reconnects closes its old connection first, so the older connection ends by itself during the watch and no takeover is counted.
- An instance that froze and came back finds its lease gone at its first renewal; the messages it reads from the old connection end with the connection, so it counts no takeover either.
- The worker checks the epoch too: an intent or Welcome with an older epoch than it has seen, or an intent before Welcome, closes the connection that carried it.

## 17. A Task Through the Worker

execution-controller hands every attempt of a task to the tenant's worker (every one `model.DispatchProblem` accepts; see `components/worker.md`, "What it runs"); this flow follows a dbt task's.
The launch writes the decision and commits without calling the worker or Kubernetes; the worker creates the Job, stages its files through itself, follows it, and returns one exit record, which execution-controller stores and decides in one transaction.

```mermaid
sequenceDiagram
  participant EC1 as execution-controller (the launching instance)
  participant PG as Postgres continuo_execution
  participant EC2 as execution-controller (the instance holding the worker's lease)
  participant W as worker
  participant K as Kubernetes (the worker's cluster)
  participant J as the Job's pod
  participant S3 as object storage
  participant R as Redis

  Note over EC1,PG: launch (1 tx, row lock): the tenant's worker, the recipe (recipes.Builder.TaskRecipe, a dbt task's parse cache named as the optional input parse-cache),<br/>worker_intents: Run, no number, start_by, recipe, files (where parse-cache is stored), deployments reserved → starting, worker_id
  EC1->>PG: commit, then NOTIFY worker_intents (tenant/worker)
  PG-->>EC2: notification wakes the connections it holds
  Note over EC2,PG: 1 tx: lock the lease row at its epoch, number the unsent intents from last_intent
  EC2->>W: Intent(number, epoch, Run: attempt, start_by, recipe, and which attempt of which task it is)
  W->>K: create the Job (labels + continuo.dev/worker and continuo.dev/job-network, notes, the stage-in init container after mask-setup) or adopt the attempt's own Job of that name (same labels, same attempt)
  W->>EC2: Progress(attempt, accepted_intent, done_up_to, Job created)
  EC2->>PG: done_up_to rises, deployed_at set, Job created in the facts, queued report in the outbox
  K-->>W: watch: the pod has a machine
  W->>EC2: Progress(attempt, Job created, pod has a machine, the pod's and the machine's name)
  EC2->>PG: facts, queued report in the outbox
  J->>W: stage-in: GET /files/token (the parse-cache link, only for a pod of this Job, until its deadline)
  W->>EC2: Fetch(attempt, parse-cache, the version of its copy), one per cache key for all waiting pods
  EC2->>PG: the Run intent's files: where parse-cache is kept
  EC2->>S3: HeadObject (size, entity tag), then GetObject unless the worker's copy is current
  Note over EC2: the parse cache sits in the tenant's sealed folder: its plaintext size comes from its stored size,<br/>and its bytes are opened with the tenant's key as they are read (one whose size or first segment does not open: refused, a later segment: DATA_LOSS)
  EC2-->>W: FetchHeader(unchanged, absent, or version and plaintext size, with the stamp kept beside the file), then the plaintext in 1 MiB chunks
  W-->>J: the file, from its one copy per cache key, once it matches the stamp the worker made of it (else 422, and the parse cache is left out)
  Note over J: writes partial_parse.msgpack into the parse-cache folder, prints staged,<br/>then the recipe's other containers run, dbt reading the parse cache
  K-->>W: watch: the main container started
  W->>EC2: Progress(attempt, all of the above, running since)
  EC2->>PG: starting → running, running report in the outbox
  loop at most once a second while the command runs, and once after it ended (the last send)
    J->>W: mask's telemetry process: POST /v1/traces and /v1/metrics, with the pod token
    Note over W: keeps in memory what they add to the attempt
  end
  W->>EC2: Progress(attempt, all of the above, main container starts, the node's code starts)
  EC2->>PG: facts, running report in the outbox
  K-->>W: watch: the pod succeeded (a pod that failed: and the Job finished)
  W->>K: live read: Get the Job, List its pods (the copy may lag)
  Note over W: has written each container's log into the customer's bucket as it printed (customer_log)
  W->>K: read the main container's log and each init container's log
  opt the attempt failed
    W->>EC2: Deliver(attempt, the log with its row dumps cut)
    EC2->>S3: tenants/<tenant>/logs/task-executions/…/<deployment>.log (and the result block), sealed with the tenant's key
    EC2-->>W: FileStored(location)
  end
  W->>K: seal the exit record on the Job (annotation)
  W->>EC2: Exit(ending, containers with each init container's result block, the log's last lines with row dumps cut, location, customer_log, files: parse-cache staged, digest, once more the moments told and both names, when the node's runtime exited, and the numbers and the query list of its node telemetry)
  alt a late-binding seed load that succeeded, with objects an operator acknowledged
    Note over EC2,PG: 1 tx: exit_ending, exit_digest, facts, dependents check findings stored, the report held back<br/>+ the dependents drop's try (dependents_drop) and its Run intent to the same worker
    EC2-->>W: ExitStored(attempt, digest)
    EC2-->>W: Run(dependents drop: drop_dependents on the acknowledged objects)
    W->>EC2: Exit(drop, result block with what it did to each object)
    Note over EC2,PG: 1 tx: the drop ends, the load's drops from the block (or failed: why) → model.Classify → report, row done<br/>no answer within 55 s → overdue_drops_settler reports each object failed
  else every other attempt
    Note over EC2,PG: 1 tx: exit_ending, exit_digest, facts (parse_cache hydrated), dependents check findings → model.Classify → report with the numbers and the query list, row done (capacity released)
    EC2-->>W: ExitStored(attempt, digest)
  end
  EC2->>R: publish task.status.updated:v1
  W->>K: note the record stored, delete the Job after JOB_TTL_SECONDS
```

Step by step:

1. The launch, in the transaction that holds the row's lock, finds the tenant's worker, builds the attempt's recipe (`adapters/recipes.Builder.TaskRecipe`, which builds `pkg/recipe` types and reaches no cluster), a dbt task's `mask-setup` and `dependents-check` init containers included, every container with a secret role run under `mask`, a Python node's one `python-job` container with a python-csv node's storage keys named as single keys of the Job storage Secret, and, for a dbt task, the parse cache of its image as the optional input `parse-cache`, writes the Run intent with no number and with where that file is stored (`worker_intents.files`), and moves the row to `starting`.
   It commits whether or not the worker is connected, then notifies `worker_intents`.
2. Every instance wakes the connections it holds.
   The one holding the worker's lease numbers the worker's unsent intents in one transaction under the lease row's lock, at its epoch, and sends each with the epoch.
3. The worker acts on intents in number order.
   It creates the attempt's Job, or adopts the attempt's own Job of that name (the same labels, made for the same attempt), and reports the Run accepted with its "done up to", which execution-controller saves, and when the Job was created.
   For a recipe with inputs the Job's stage-in step, which in every recipe execution-controller writes runs right after `mask-setup`, reads each input from the worker's file port through a link only a pod of that Job may use; the worker asks execution-controller for it with `Fetch`, sharing one `Fetch` and one copy per cache key, so the pods of one release cause one download (see `components/worker.md`, "Staging").
   An optional input that is absent or cannot be read is left out, and dbt parses the project in full.
4. The worker follows the Job from the watch's copy, on each change and every 5 seconds, with no request to the API server, and reads it live before a step that cannot be undone.
   It tells when the pod got its machine, with the names of both, and when the main container started ("Attempts" in `components/worker.md`, step 4).
   From inside the pod `mask`'s telemetry process tells the worker, on its telemetry port, when `mask` started, when the node's code started, the container's CPU time and memory, and the node's queries; the worker passes the two moments on and keeps the rest for the exit record ("Telemetry port" in `components/worker.md`).
   execution-controller keeps each new thing it tells in the attempt's facts and writes one report of all it knows by then, `queued` until the main container's start and `running` from then on.
   A start error, or one of the Job's time limits that passed (the machine timeout, the start timeout, the deadline), once a live read shows it too, make the worker delete the Job and keep the word it judged.
5. While the containers print, the worker writes each one's full log into the customer's bucket, in one pass that also finds what the exit record carries of the log and writes its failed-log copy in the worker's file folder ("Logs" in `components/worker.md`); once the attempt ended, it delivers, for an attempt that failed, the failed-log copy of the main container's log with its long runs of printed rows cut, which execution-controller stores under the attempt's log key, hands each output the stage-out step gave it to execution-controller with `Deliver` (no task kind names an output), takes the result block each init container printed from the pass over its log and reads the stage-in step's log for what became of each input, seals the exit record on the Job, with what the attempt's node telemetry adds up to, and sends it.
6. execution-controller stores each exit record off the connection's loop, in a goroutine of its own.
   A late-binding seed load the record shows succeeded, whose dependents check names objects an operator acknowledged, has those objects dropped by a dependents drop the same worker runs: the record's transaction stores the record, writes the drop's try and its Run intent, and holds the load's report back until the drop's exit record arrives or 55 seconds pass (`model.Deployment.DependentsDropDue`, `workerreports.Service.SettleOverdueDrops`).
7. execution-controller stores the record and decides what it means in one transaction (`model.ExitRecord.Facts`, the parse cache `hydrated` when the record's `parse-cache` file is `staged` and `degraded` with why otherwise, the failure the main container's result block names, the dependents check findings and reason from the `dependents-check` init container's result block, then `model.Classify`), reports the attempt with the findings, its node telemetry and, after a dependents drop, what it did to each acknowledged object, frees its Job capacity, then answers ExitStored.
   The worker then hands the attempt to node telemetry export, which sends its spans to the tenant's address when one is set and holds nothing up ("Node telemetry export" in `components/worker.md`).
   It deletes the Job once `JOB_TTL_SECONDS` passed.

- A Run the worker refuses, or whose Job it cannot create (a refused recipe, a Job name that is another task's or attempt's, a Job Kubernetes refused three times), is answered by an exit record that carries the worker's "done up to".
  execution-controller saves the number with the record, in the same transaction; until then the worker's "done up to" stays below that Run, so a record never stored makes execution-controller send the Run again after a reconnect, and the worker answers it again.
- A Run is never sent again for an attempt that already has an exit record, and the worker skips an intent at or below the number it acted on.
- A cancel withdraws a Run with no number, and the attempt ends `stopped` at once; every other attempt of the run on the worker is stopped by the worker through a StopRun (Flow 19), and execution-controller makes no Kubernetes call for it.

## 18. A Worker Reconnects and Loses Nothing

Every connection of a worker, whether after a dropped connection, a restarted worker pod or a lease that moved to another instance, starts with the worker's snapshot.
The Jobs keep running in the worker's cluster meanwhile, and their progress and exit records catch up.

```mermaid
sequenceDiagram
  participant W as worker
  participant K as Kubernetes (the worker's cluster)
  participant EC as execution-controller (the instance that takes the lease)
  participant PG as Postgres continuo_execution

  Note over W,K: a new worker pod lists its Jobs by label and reads their notes: followed Jobs, judgements, sealed records
  W->>EC: Hello(done up to)
  EC->>PG: take the lease: epoch + 1
  EC-->>W: Welcome(epoch, saved done up to)
  W->>EC: Progress(attempt, accepted intent, snapshot, all the worker knows of it while it follows it) for every attempt it holds
  W->>EC: Exit(sealed record) for each one execution-controller has not stored
  W->>EC: SnapshotDone
  Note over EC,PG: 1 tx: hold the lease row at epoch and instance,<br/>lock the attempts the worker accepted that have no exit record,<br/>each one the snapshot did not list: fail job_missing (infra) and write a Stop intent
  EC->>PG: commit, then NOTIFY worker_intents (tenant/worker)
  Note over EC,W: only now does the instance that holds the lease send intents above the done up to
  EC->>W: Intent(Stop, attempt) of an attempt whose Job was lost
  W->>K: delete a Job of the attempt if one exists, wait until its pods are gone
  EC->>W: Intent(Run, retry attempt)
```

Step by step:

1. A worker pod that replaced an earlier one lists its Jobs by their labels and reads the notes on them (the intent, the judgement, the sealed exit record), follows the Jobs without a record again, and learns its "done up to" from Welcome.
   It missed when those Jobs were created, and when a pod that already has a machine got it, so it tells the times Kubernetes gives for these, in whole seconds; execution-controller keeps the moment the earlier pod told when it holds one.
   What the pods sent to the earlier pod's telemetry port is gone with it.
   The next send of a pod that still runs tells all of it again, the queries of the whole attempt in that send or the one after it, and an attempt whose last send came before, or while no worker ran, has none of these numbers in its exit record.
2. After Welcome the worker sends its snapshot: for each attempt it holds, in the order of the attempt ids, a Progress with `snapshot` set (the Run or the Claim it acted on and, while it follows the attempt, all it knows of it: when its Job was created, how much memory its main container may use, its pod, when the pod got a machine and which, and when its main container and its node's code started) and, when the attempt's record is sealed and execution-controller has not stored it, the Exit; then SnapshotDone.
   The snapshot is built in one critical section and sent before anything else, whatever its size.
3. execution-controller handles each Progress and Exit as it arrives.
   At SnapshotDone one transaction fails every attempt it holds as accepted, with no exit record, that the snapshot does not list: the Job was deleted while no worker watched it.
   The failure is `infra job_missing`, which run-controller retries, and the transaction writes a Stop of the attempt.
4. Only then does the instance that holds the lease send the intents above the worker's "done up to", in number order, never a Run for an attempt that has an answer.
   The Stop comes before the retry's Run: the worker deletes a Job of the attempt that exists after all and waits until its pods are gone, so the two attempts never run side by side.

- A Run that the worker never received, or whose acceptance was lost with the connection, is sent again: its attempt is not accepted at execution-controller, so the snapshot's end leaves it alone, and a Progress of the snapshot that names it records the acceptance.
- An instance whose lease a newer connection took judges nothing at SnapshotDone: the worker's newer connection sends its own snapshot.
- A repeated dispatch of an acknowledged attempt of the worker that execution-controller holds no record of is answered with a Claim (`TaskDispatchHandler.claim`): the worker reports the attempt (Progress, and its Exit when sealed), adopts the Job the Claim names when it holds no Job of its own for the attempt (Flow 21), or answers the ending `unknown_attempt`, which ends the attempt `infra attempt_lost`.
  A Claim creates no Job.

## 19. A Cancel Stops a Run's Attempts on the Worker

A run's tasks execute in the worker's cluster, which execution-controller does not read or write.
The cancel (Flow 6) stops them through the worker with one StopRun intent per worker, and the worker's exit records settle them.

```mermaid
sequenceDiagram
  participant R as Redis
  participant EC as execution-controller
  participant PG as Postgres continuo_execution
  participant W as worker
  participant K as Kubernetes (the worker's cluster)

  R->>EC: consume run.cancelled:v1 (execution-controller-run-cancelled)
  Note over EC,PG: T2, one transaction: fence the run, lock its open rows<br/>an attempt on the worker whose Run has no number: Run withdrawn (run_cancelled), row done, stopped report<br/>every other attempt on the worker: terminating, the stop recorded<br/>worker_intents: one stop_run per worker (run_id, attempts), no number<br/>a pending or reserved row: done, stopped report (no Run of it was written)<br/>a started row no worker holds: terminating, left for the claim pass (Flow 21)<br/>a named attempt with no row, of a tenant with a worker: rebuilt terminating on it, its start-by time model.RebuiltStartBy(now), and named too
  EC->>PG: commit, then NOTIFY worker_intents (tenant/worker)
  Note over EC,PG: the instance holding the worker's lease numbers the StopRun in order with the worker's other intents
  EC->>W: Intent(number, epoch, StopRun: run, attempts)
  Note over W: remember the run as stopped (24 h): a later Run of it is refused run_fenced
  W->>K: list the Jobs labelled run-id=run, judge each stopped and note it, then delete it (foreground)
  K-->>W: no pod of any of them can run
  W->>EC: Exit(ending stopped) for each stopped attempt, or its own result when its container ended first
  W->>EC: Exit(ending unknown_attempt, intent = the StopRun) for a named attempt it holds nothing of
  Note over EC,PG: 1 tx per record: worker_stop from the ending, model.Classify → stopped or its own result, report, row done
  EC-->>W: ExitStored
  EC->>R: publish task.status.updated:v1 (stopped)
```

Step by step:

1. In the cancel's transaction, an attempt on the worker whose Run intent has no number yet has the Run withdrawn (`withdrawn_because` `run_cancelled`), so it never reaches the worker, and it ends `stopped` and is reported at once.
2. Every other attempt of the run on the worker moves to `terminating` and is named in one `stop_run` row of `worker_intents` for its worker, written with no number.
   A repeated cancel adds the attempts it names while that row is unsent, and, once one was sent, writes nothing for attempts a sent StopRun named and a new StopRun naming only the attempts no sent StopRun named, since a sent StopRun does not change.
   execution-controller makes no Kubernetes call: the worker is the only part of continuo that talks to Kubernetes.
3. The instance holding the worker's lease numbers the StopRun in order with the worker's other intents and always sends it, whatever the state of its attempts, so a Run numbered before it is acted on before it.
4. The worker remembers the run as stopped for 24 hours, so a Run of it that reaches the worker later is refused with `refused` and `run_fenced` and creates no Job (a Run sent again for an attempt it follows or sealed is answered as before).
   It deletes every Job of the named attempts and every Job labelled with the run, then acts on no later intent until no pod of any of them can run again.
5. Each attempt is answered with its exit record.
   The ending `stopped`, `refused` with `run_fenced`, and `vanished` or `unknown_attempt` under a stop end the attempt `stopped`.
   An attempt whose container ended before the stop reached the worker keeps its own result, success or failure, since the worker sees the two in order in its own cluster: no clocks of two machines are compared.

- A `pending` or `reserved` row of the run ends `stopped` in the cancel's transaction and is reported at once: no Run of it was written, so no Job of it exists.
- A started row no worker holds, an attempt an execution-controller of an earlier version started itself, moves to `terminating` with the stop recorded and is named in no StopRun; the pass that claims such rows from the tenant's worker writes it a Claim and then a Stop (Flow 21), and the worker deletes the Job it adopted.
- An attempt the cancel names that has no row is rebuilt `terminating` on the tenant's worker (`model.NewStoppingOnWorker`: the stop recorded, the cancel's `timeout_seconds` as the task's timeout, `model.RebuiltStartBy`, the longest start timeout after the rebuild, as its start-by time) and named in the StopRun, so the worker's answer settles it, or the offline settle below once no pod of it can run; with no worker of the tenant it is stored `stopped` and reported at once.
- A worker that is offline when the cancel commits keeps its Jobs running until it returns.
  It receives the StopRun after its snapshot on the next connection, stops the Jobs, and its records settle the attempts.
- A worker that stays offline: every 30 seconds execution-controller settles each `terminating` attempt of a worker with no working connection once its start-by time plus its Job's deadline and 30 seconds has passed, since Kubernetes' Job deadline means no pod of it can run: the deadline its Run's recipe gave its Job (the machine timeout plus the start timeout plus the task's timeout), or, for a rebuilt row with no Run intent, the longest deadline its recipe can have carried (`ports.JobDeadlineBounds`).
  The attempt ends `stopped` with the error message `worker offline since <time>`, and a record the worker sends later is answered stored and changes nothing.
- execution-controller refuses a worker of an older protocol that ignores a StopRun (`protocol_unsupported`: see "Worker port" in `components/execution-controller.md`).

## 20. An Unanswered Run Fails Fast, and Its Retry Waits for the Stop

A Run execution-controller handed to the worker may never be answered: the worker is offline, its answer is lost with its connection, or continuo's control plane does not deliver the Run.
execution-controller fails such an attempt 30 seconds after the Run's start-by time, and the Stop it writes keeps the retry from running beside a Job the worker may have created.

```mermaid
sequenceDiagram
  participant RC as run-controller
  participant EC as execution-controller
  participant PG as Postgres continuo_execution
  participant W as worker
  participant K as Kubernetes (the worker's cluster)

  EC->>W: Intent(Run of attempt 0, start_by)
  W->>K: create attempt 0's Job
  Note over W,EC: the connection drops: the worker's accepted never arrives
  Note over EC,PG: every 5 s, unanswered_runs_settler: attempt 0 starting, not accepted, no exit record
  Note over EC,PG: start_by + 30 s, one transaction: model.UnansweredRun.Judge → worker_offline<br/>the Run had a number, so a Stop of attempt 0 is written (no number)<br/>attempt 0 failed infra worker_offline, row done
  EC->>RC: task.status.updated:v1 (failed, infra, worker_offline)
  RC->>EC: task.dispatch:v1 (attempt 1)
  Note over EC,PG: attempt 1 handed to the worker: its Run written after the Stop
  W->>EC: Hello, snapshot, SnapshotDone
  EC->>W: Intent(Stop of attempt 0), then Intent(Run of attempt 1)
  W->>K: delete attempt 0's Job, wait until no pod of it can run
  W->>K: create attempt 1's Job
```

Step by step:

1. Every 5 seconds execution-controller locks, each in a transaction of its own and with its Run intent, every attempt handed to a worker whose Run the worker has not answered (`starting`, no `deployed_at`, no exit record) once 30 seconds (`workerprotocol.UnansweredRunMargin`) have passed since its start-by time.
2. `model.UnansweredRun.Judge` reads the worker's lease row.
   It fails the attempt `control_plane_unavailable` when continuo's control plane kept the Run from the worker: the judgement came more than 30 seconds after the Run was due (execution-controller or Postgres was down then), an instance holds the worker's lease without having renewed it and it ran out no more than 105 seconds ago, or the worker was connected since before the start-by time and the Run was never sent.
   Otherwise the fault is on the worker's side (no connection at the start-by time, or a connected worker that did not answer the Run sent to it), and it fails `worker_offline`.
3. In the same transaction an unsent Run is withdrawn for that reason, so it is never sent.
   A sent Run gets a Stop of the attempt instead, since the worker may have created its Job before its answer was lost.
4. The attempt is reported failed (`infra`).
   run-controller retries it; a `control_plane_unavailable` retry uses none of the task's retry budget, and each retry waits for its own start-by time.
5. The worker acts on intents in number order.
   The Stop was written before the retry's Run, so it is numbered first: the worker deletes the old attempt's Job and waits until no pod of it can run before it creates the retry's Job.
   A Stop of an attempt that never got a Job finds nothing, and the retry simply runs.

- The worker never creates a Job after the Run's start-by time by its own clock (`start_by_passed`), and refuses every Run with `clock_off` (a Run sent again for an attempt it follows or sealed is answered as before) while its clock is more than 10 seconds off the database's, whose time execution-controller's heartbeats carry, the first in Welcome, and with `not_ready` while its customer paused it (named before the clock) or another of its checks keeps it from work.
  So the 30-second margin leaves at least 20 seconds for an answer to arrive, and the worker never starts a Job execution-controller has given up on.

## 21. An Upgrade Hands the Attempts an Earlier execution-controller Started to the Worker

An execution-controller of an earlier version created some Jobs itself, labelled `app=dbt-job` and without `continuo.dev/worker`.
execution-controller holds no Kubernetes access, so it hands each such attempt to the tenant's worker with a Claim that names the attempt's Job, and the worker adopts the Job and follows it to its end.

```mermaid
sequenceDiagram
  participant EC as execution-controller
  participant PG as Postgres continuo_execution
  participant W as worker
  participant K as Kubernetes (the worker's cluster)

  loop every 30 s, earlier_attempts_claimer
    Note over EC,PG: one tx per row: LockEarlierAttempt (the first started row, starting, running or terminating, with no worker_id, FOR UPDATE SKIP LOCKED)<br/>WorkerOf(tenant): none → the row is left for a later pass<br/>Deployment.ClaimOnWorker: worker_id set, deployed_at cleared, no start_by, status kept<br/>worker_intents: claim, and stop after it for a terminating row
    EC->>PG: commit, then NOTIFY worker_intents (tenant/worker)
  end
  Note over EC,PG: the instance holding the worker's lease numbers the Claim and lists it with the Job it names:<br/>model.AdoptableJobOf from the row (a task's attempt: its job_name, app=dbt-job, task-id, attempt<br/>a release check leg's node: its job_name, app=dbt-job, mode)
  EC->>W: Intent(number, epoch, Claim: attempt, adoptable_job)
  alt the worker holds a Job or a sealed record of the attempt
    W->>EC: Progress, and the Exit when sealed
  else a Job of that name with no continuo.dev/worker label, every named label and an active deadline
    W->>K: Get the Job, then one merge patch at its resourceVersion:<br/>continuo.dev/worker label, continuo-worker/attempt, intent = the Claim's number,<br/>start-timeout-seconds and deadline-seconds = activeDeadlineSeconds, stop-on-start-error, continuo-worker/adopted,<br/>ttlSecondsAfterFinished = the worker's own Jobs' (tried again from a fresh read on a conflict)
    W->>EC: Progress(attempt, accepted_intent = the Claim's number)
    EC->>PG: deployed_at set (MarkAccepted)
    Note over W,K: follows the Job like its own, its pods read live (they carry no worker label)
  else no such Job
    W->>EC: Exit(ending unknown_attempt, intent = the Claim's number)
  end
  W->>EC: Exit(the attempt's ending), settled as in Flow 17
  EC-->>W: ExitStored
```

Step by step:

1. Every 30 seconds (`earlier_attempts_claimer`, `workerreports.Service.ClaimEarlierAttempts`) execution-controller takes, one transaction each, every started deployment no worker holds: `DeploymentRepository.LockEarlierAttempt` locks the first row, by id, that is `starting`, `running` or `terminating` with no `worker_id`, whatever its mode, skipping a row another transaction holds, and reads the in-flight index, so once every such row is claimed a pass reads only the rows that hold Job capacity.
2. The row goes to its tenant's worker (`WorkerOf`); a tenant with no worker leaves it for a later pass.
   `Deployment.ClaimOnWorker` sets the worker, clears `deployed_at` and gives it the claim's moment as its start-by time, keeping its status and its Job capacity: the worker's snapshot cannot fail it `job_missing` until the worker's Progress records the adoption, the unanswered Run settler, which reads only rows with a Run intent, never judges it, and the offline settle counts its window from the claim, with the longest deadline its mode's recipe can have carried (`ports.JobDeadlineBounds`).
3. The same transaction writes a Claim of the attempt (`AddClaim`) and, for a `terminating` row, whose run was cancelled, a Stop after it (`AddStop`); every instance is told once it commits.
4. The instance holding the worker's lease numbers and sends the Claim, naming the Job the worker may adopt (`model.AdoptableJobOf`, which the intent sender computes from the row: nothing new is stored).
   A schema Job's or a dependents drop's try always ran on the worker, so its Claim names no Job.
5. The worker answers from a Job or record of its own for the attempt first.
   Otherwise it adopts the named Job (`ports.Jobs.Adopt`) only when it carries no `continuo.dev/worker` label, every label the Claim names and an active deadline: one merge patch, which the API server refuses when the Job changed since the worker read it, labels it with the worker's id and notes the attempt, the Claim's number as its intent, its active deadline as both its start timeout and its deadline, a stop on a start error, and `continuo-worker/adopted`, and gives it the time-to-live of the worker's own Jobs; a patch refused for a change since the read is tried again from a fresh read.
   It reports the attempt accepted, and execution-controller records `deployed_at`.
   The adopted Job's pods carry no worker label, so the worker reads them live rather than from its watch's copy.
6. The Stop that follows the Claim of a cancelled run's attempt makes the worker delete the Job it adopted and wait until no pod of it can run.
7. The worker follows the adopted Job to its end and sends its exit record, which settles the attempt as any attempt's: a task's attempt is reported on `task.status.updated:v1`, a release check leg's node settles its leg.
   A Job the worker cannot adopt (gone, without an active deadline, or labelled otherwise) is answered `unknown_attempt`, which ends the attempt `infra attempt_lost`, or `stopped` when a stop was asked for.

- While Kubernetes refuses the adoption or cannot list the worker's Jobs, the Claim stays pending: the worker's "done up to" stays below it, and the worker tries again at each check.
- execution-controller refuses a worker that speaks only an older protocol, whose Claim names no Job to adopt (`protocol_unsupported`, see "Worker port" in `components/execution-controller.md`), since such a worker would answer `unknown_attempt` while the Job's pod still runs.
- A launch an earlier execution-controller had in progress when it stopped, whose Job it created and never recorded, left its row `reserved` with no worker: the upgrade's migration `V13` makes that row `starting`, or `terminating` with the stop recorded when its run was cancelled, so step 1 claims it, and the worker adopts the Job, or answers `unknown_attempt` when that launch created none.

## 22. A Running Node's Output and Numbers Reach a Viewer

While a node runs, the worker sends what each of its containers prints, and a person on the node's page or in the run's view sees each line within a second.
The worker also sends the attempt's live numbers, about once a second, and the node's page shows the stage the attempt is in, its memory, its CPU time and its queries so far.
The run's page reads the live numbers of every running attempt of the run together, every 5 seconds.
Both pass through Redis keys that only viewers read; neither the full log in the customer's bucket, nor a failed attempt's failed-log copy, nor the attempt's exit record depends on them.

```mermaid
sequenceDiagram
  participant P as the attempt's pod (telemetry process)
  participant K as Kubernetes (the worker's cluster)
  participant W as worker
  participant EC as execution-controller (any instance)
  participant R as Redis
  participant PG as Postgres continuo_execution
  participant RC as run-controller
  participant UI as ui
  participant B as browser

  W->>K: follow the log of each started container of the recipe (pods/log, follow)
  W->>EC: Output(attempt, container, started at)
  EC->>PG: is the attempt the worker's? (deployments, no lock)
  EC->>R: take the start (Lua script)
  EC-->>W: OutputAnswer(stored up to, ended)
  loop as the container prints
    K-->>W: the next bytes of the log
    W->>EC: OutputChunk(offset, data), at most 16 KiB
    EC->>R: take the bytes past what the hash holds, keep the latest 2 MiB, expire in 1 h
  end
  W->>EC: OutputChunk(end: exit code, reason)
  P->>W: node telemetry (telemetry port), once a second
  W->>EC: Numbers(attempt)
  EC->>PG: is the attempt the worker's? (deployments, no lock)
  EC-->>W: NumbersAnswer
  loop after each send of the pod, at most once a second
    W->>EC: LiveNumbers(stage, memory now, waiting query, numbers so far, query list when it changed)
    EC->>R: put them in the place of the ones before, expire in 1 h (Lua script)
  end
  B->>UI: WebSocket /ws/attempt-output?task=…&attempt=…&after=<last cursor>
  UI->>EC: WatchOutput(task, attempt, after) on the internal port
  EC->>PG: the production attempt of (task, attempt), every 2 s with its worker's lease (no lock)
  EC->>R: XREAD after the cursor, waiting up to 1 s
  EC-->>UI: accepted, connection, container_started, printed, container_ended (each entry with its cursor)
  EC->>R: HMGET the live numbers, every 1 s while the attempt runs
  EC-->>UI: queries (when the list changed), then numbers (when there are newer ones)
  UI-->>B: JSON frames
  Note over EC: once the attempt's last report ended and its containers' ends are in (or 20 s passed), one more read
  EC-->>UI: ended(status), then the call ends
  UI-->>B: ended, then the socket closes
  loop every 5 s, while a run's page shows a run that goes on
    B->>UI: GET /api/runs/:id/live-numbers
    UI->>RC: ListTasks(run, status running), ListTasks(run, status stopping)
    UI->>EC: ListLiveNumbers(the current attempt of each task) on the internal port
    EC->>PG: the ids of these attempts, of the caller's tenant (no lock)
    EC->>R: HMGET the live numbers of each, in one round trip
    EC-->>UI: AttemptLiveNumbers, one per attempt that has some
    UI-->>B: the attempts with their live numbers
  end
```

Step by step:

1. The worker follows each container of the recipe that started, init or main, but its own stage steps, and opens one `Output` call per container on its connection (`components/worker.md`, "Live output").
2. execution-controller refuses an attempt that is not the worker's, takes the container's start into the live buffer and answers how many bytes of the container it holds, so a worker that opens a new call sends from there (`components/execution-controller.md`, "Worker port", Live output).
3. Each chunk goes into the buffer once, at its byte position; the buffer keeps an attempt's latest 2 MiB of printed bytes, for an hour after its last piece (`components/execution-controller.md`, "Live buffer").
4. A viewer's browser opens `/ws/attempt-output`, and the ui opens one `WatchOutput` call for it (`components/ui.md`, "WebSockets").
5. The watch sends what the buffer holds after the viewer's cursor, then each new entry, with the worker's acceptance and its connection, and, once the attempt ended, its status.
6. A viewer whose socket closes opens it again with the cursor of the last entry it took, so it neither misses nor repeats output.
7. The telemetry process in the attempt's pod sends its node telemetry to the worker every second, and after each send the worker sends the attempt's live numbers on one `Numbers` call per attempt: at most one message a second, always the newest numbers, and the query list only when it changed (`components/worker.md`, "Live numbers").
8. execution-controller keeps only the newest numbers of each attempt, for an hour after the last (`components/execution-controller.md`, "Live numbers").
9. The watch reads them every second while the attempt runs and sends the ones that are newer than the last it sent, so a viewer that comes late has all the numbers at once, and its page shows them in the attempt's Stages card (`components/ui.md`, "Where an attempt's time went").
10. The run's page opens no socket for the numbers: at each of its reads it asks for the ones of all the attempts of its run that run, and splits the runtime of each as the node's page does.
11. Once the attempt ended, both pages read the numbers the exit record sealed from run-controller instead, with the attempt.

- The worker reads a container's log only as fast as it sends it, and each `Output` call has its own flow control on the worker's connection, so a flood of output never holds back an intent.
- Any execution-controller instance takes a worker's output and live numbers and serves a watch and a run's live numbers, since every instance reads the same Postgres and Redis.
- An attempt whose pod sends no node telemetry has no live numbers, and its page shows its live output and the moments its worker told alone.
- The run's page reads its rows and its live numbers apart, so it goes on showing its rows while execution-controller does not answer.

## 23. Someone Opens a Succeeded Attempt's Log

A succeeded attempt's full log lies only in the customer's bucket, which only the worker reads.
Opening it asks the worker, through the execution-controller instance that holds its connection, and the log passes to the browser without being stored.
A succeeded node of a release check's leg opens the same way, by the id of its attempt (`attempt_id`), since it has no task of its own.

```mermaid
sequenceDiagram
  participant B as browser
  participant UI as ui
  participant EC1 as execution-controller (the instance the ui reached)
  participant R as Redis
  participant EC2 as execution-controller (the instance that holds the worker's connection)
  participant W as worker
  participant S as the customer's bucket

  B->>UI: GET /api/attempts/<task>/<attempt>/log, or /api/attempts/<attempt id>/log
  UI->>EC1: ReadLog(task, attempt, or attempt_id) on the internal port
  EC1->>EC1: the attempt's customer_log and its worker's lease (Postgres, no lock)
  EC1-->>UI: header(worker, up, location, complete)
  alt the worker is offline
    UI-->>B: 409, the worker is offline and the log lies at <location>
  else the worker is connected
    EC1->>R: XADD continuo:log-read:requests (read id, worker, attempt, location)
    R-->>EC2: the read (every instance reads the stream)
    EC2->>W: ReadLog(read id, attempt, location) on the control stream
    W->>S: read the log (from its log backup while the bucket lacks it)
    W->>EC2: Deliver(kind read_log, file read id, the log)
    loop each piece of 256 KiB, at most 8 untaken
      EC2->>R: XADD continuo:log-read:{read id}
      EC1->>R: XREAD, then XDEL what it took
      EC1-->>UI: data
      UI-->>B: the log, as it arrives
    end
  end
```

Step by step:

1. The ui's log link of an ended attempt with no `log_s3_key` opens `GET /api/attempts/<task>/<attempt>/log`, and the Log cell of a release check leg's node with no `dbt_log_uri` but an `attempt_id` opens `GET /api/attempts/<attempt id>/log`; each opens one `ReadLog` call, by the task and number or by the attempt's id (`components/ui.md`).
2. The instance the ui reached reads the attempt's `customer_log` and whether its worker's lease is held; with the worker offline it answers only the header, which the ui turns into a 409 that names where the log lies in the bucket.
3. Otherwise it asks every instance through the stream `continuo:log-read:requests`; the one that holds the worker's connection sends the worker `ReadLog` and takes the answer from that worker alone (`components/execution-controller.md`, "Reading a log from the customer's bucket").
4. The worker reads only a log under its own prefix of its own bucket and sends it on one `Deliver` of kind `read_log`, or the problem that keeps it from sending it (`components/worker.md`, "Logs").
5. The pieces pass through the read's own Redis stream, whose writer waits while 8 pieces are untaken, so the log moves as fast as the browser reads it; the stream expires two minutes after its last piece.
6. A worker that sends nothing for 30 seconds ends the read `DEADLINE_EXCEEDED` (504 in the ui), and a worker that cannot send the log ends it `ABORTED` with its text (502).

## 24. An Admin Erases Failed Logs

A failed-log copy is kept for good and can hold a person's data, such as an email address in a failing row.
Failed-log erasure removes the failed-log copies and the failure messages and failure lines taken from them: all of a tenant's, when the tenant leaves, or those of the attempts and failure precedents a deletion request names.
An admin starts it with the `continuo` command line, which calls the `FailedLogErasure` service of each component that holds that text, on the component's ordinary gRPC port.

```mermaid
sequenceDiagram
  participant A as admin (continuo erase)
  participant EC as execution-controller
  participant S as continuo's bucket
  participant C as catalog
  participant RC as release-controller
  participant AR as agent-remediation
  participant R as run-controller

  loop dry run, in order: EC, C, RC, AR, R
    A->>EC: Erase…(dry_run) and the same to C, RC, AR, R
    EC-->>A: the counts, or FAILED_PRECONDITION naming what still runs
  end
  A->>EC: Erase…(the tenant, the attempts or the precedents)
  loop each deployment, page by page
    EC->>S: delete the failed-log copy and the result block
    EC->>EC: blank the failure message, error message and log addresses of the row
  end
  EC-->>A: counts
  A->>C: Erase… : each failure precedent loses its failure line and log address, marked erased
  A->>RC: Erase… : each node's failure text and log addresses leave the release checks' results
  A->>AR: Erase… : the failure lines and hand-over messages leave the fixes, ended rounds are deleted
  A->>R: Erase… : each attempt's failure message and log addresses leave task_attempts
  R-->>A: counts
```

Step by step:

1. `continuo erase tenant <tenant>`, `continuo erase attempts <task>/<attempt>…` or `continuo erase precedents <release>/<node>…`, each with a `--reason`, first sends every call with `dry_run` set, so a refusal stops the command before anything is erased (`cli/AGENTS.md`).
2. A tenant's failed-log erasure is refused while one of the tenant's workers is connected, an attempt or leg node of the tenant has not ended, one of its runs has not ended, or one of its rounds of fixing a rejected release still runs; a named attempt that has not ended is refused the same way (`FAILED_PRECONDITION`, see `05-error-classification.md`, "Failed-log erasure").
3. The command then makes the real calls in the same order, execution-controller first, and stops at the first error; every call is idempotent, so running the command again finishes a failed-log erasure that stopped.
4. execution-controller deletes each failed-log copy and result block before it blanks the row that names them, and never holds a transaction across the deletes (`components/execution-controller.md`).
5. catalog keeps each erased failure precedent, with its error signature and its fix, marked erased (`components/catalog.md`).
6. Each component logs one line per failed-log erasure that changed something or that an error stopped once it had begun: the tenant, what was named, what it erased, the reason, the caller's user id and the error that stopped it; catalog's erasure is one write, so one an error stops changed nothing and logs no line.
7. The customer bucket is never touched: it holds the tenant's own copy of every full log, in its own cloud.

## Why These Diagrams Are Not Enough On Their Own

These diagrams show timing and ordering well, but they do not fully show:

- who owns durable state
- which component is the source of truth for a given field
- which Redis streams are durable integration boundaries vs local loops
- which side effects are retried through outbox tables
- which flows are optional or currently unconsumed

Use these diagrams together with the component dossiers.
