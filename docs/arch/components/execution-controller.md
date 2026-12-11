# execution-controller
One sentence per line, so git merges edits to different sentences.

## Purpose

`execution-controller` runs each attempt of a task `run-controller` dispatches as one Kubernetes Job, watches each Job and its pods until the attempt ends, and reports what Kubernetes did.
It never retries a task: `run-controller` decides every attempt.

It is responsible for:
- consuming the attempts `run-controller` dispatches (`task.dispatch:v1`) and the cancels of runs (`run.cancelled:v1`) from Redis
- fencing every run `run-controller` cancelled (`cancelled_runs`), so no gate starts work for it, and stopping each of its attempts: one that awaits its launch (pending or reserved) with neither a Job nor an unfinished pod ends at once, and one whose Job exists — a started one, or one awaiting its launch whose Job a launch created and lost before its commit — has the Job deleted and is reported `stopped` once no pod of it can run again; an attempt handed to the worker is stopped through the worker, with no Kubernetes call: a Run not yet sent is withdrawn and the attempt ends at once, and every other attempt of the run on the worker is named in one StopRun intent per worker
- accepting each `(task_id, attempt)` once, however often its dispatch is delivered: a repeated dispatch is answered with the attempt's last report, a dispatch older than an attempt it holds creates nothing, and a dispatch that cannot run is recorded failed at once
- durably recording deploy intent and per-node candidate state in one outbox-backed command queue
- building the pod of every Job it launches — a task's labelled with its task and attempt, each bounded by `activeDeadlineSeconds` — into the recipe the tenant's worker creates the Job from, and observing through a watch (shared informers) the Jobs it created itself (see "The worker's attempts")
- deciding how each attempt ended — succeeded, or failed with a recorded failure reason and class — from the worker's exit record, or, for a Job it created itself, once every pod of it is finished or gone, ending such an attempt that cannot start (a start error or the start timeout) by deleting its Job
- running the dependents check a seed's dispatch asks for, in an init container of the seed's pod before dbt, which in `check` mode stops a load that would break an object continuo does not rebuild; dropping, after a late-binding seed load succeeded, the objects outside continuo an operator acknowledged; and recording a dispatched full refresh whose dbt-commands block defines no command for it as failed before any Job is made (see "Dependents check")
- storing full pod logs, and (for validation jobs) a structured result block, in S3: the log and result block of an attempt the worker ran arrive from the worker, and the observer reads those of a Job execution-controller created itself
- reporting every production attempt on `task.status.updated:v1` — `queued` once accepted, `running` once its main container starts, `succeeded`, `failed` or, for an attempt of a cancelled run that did not end on its own first (a success, or a failure whose container finished before the stop request; for an attempt the worker ran, its exit record says which came first), `stopped` once no pod of it can run again — each report carrying every fact known of the attempt; `run-controller` alone plans a run and decides what follows a report
- handing every node of a release check's legs to the tenant's worker, as a recipe whose files the worker stages in and out, and settling the legs for `release-controller` from the worker's exit records: per-node validation results, and the aggregated `validation.result:v1`, `seed.build.completed:v1`, and `compile.completed:v1` decisions
- owning the candidate schema's lifecycle (`_candidate_<release>` create/drop) through schema Jobs the worker runs, each try a deployment of its own, so no part of this component ever holds a warehouse connection of its own
- handing every attempt of a task to the tenant's worker (`model.GoesToWorker`; "What it runs" in `components/worker.md` lists the attempts the worker runs) instead of creating its Job: the launch writes the attempt's recipe into a Run intent, the instance that holds the worker's lease numbers and sends it, and the worker's progress, log and exit record settle the attempt; the worker reads each input of the attempt's Job from execution-controller (`Fetch`) and hands it each output (`Deliver`), so only execution-controller knows where a file is stored (see "The worker's attempts")
- serving the worker port: registering workers and renewing their certificates, holding the connection of each worker that connects to this instance, keeping each worker's lease in `worker_connections`, moving it safely between instances, and cutting off a removed worker (see "Worker port")
- recording each worker's connection (its version, clock offset, renewals, disconnects by reason and offline spells), exporting it from the database on every instance, and serving it to the ui on the internal port (see "Internal port")

## Package Structure

Port ownership follows the repo-wide convention:

| Layer | Package | Contents |
|---|---|---|
| Domain repository ports | `execution-controller/domain/repository` | `DeploymentRepository` — the deploy command queue, including the attempt-keyed reads and writes of production rows (`AddAttempt`, `LoadByTaskAttempt`, which reports through a `found` flag, not an error, that the task has no row of the attempt, `HasAttemptAfter`, and `LockOpenOfRun`, the lock of every production row of a run that has not ended); `ValidationAggregateRepository` — the per-(release, leg) emission sentinel; `CancelledRunsRepository` — the run fence (`Insert`, `Exists`, `DeleteOlderThan`) and a run's hold, shared by its dispatches (`HoldRunForDispatch`) and exclusive for its fence (`HoldRunForFence`); `ObservedDeployments` — reads, outside any transaction, the deployments whose attempt the observer follows, and whether the attempt of a Job ended failed before any Job was deployed for it (`EndedUndeployed` by task and attempt, `NameEndedUndeployed` by Job name) |
| Domain deploy port | `execution-controller/domain/deploy` | `Deployer` — creates a Job from a `JobSpec`, on execution-controller's own Job path; `JobSpec` and `ValidationJobSpec`, which the recipes of a task's attempt and of a leg's node are built from; the errors of a dispatch that can never run (`ErrInvalidNodeType`, `ErrMalformedDispatch`, `ErrJobNameCollision`, each wrapping `pkg/events.ErrPermanent`) |
| Application / technical ports | `execution-controller/service/ports` | `CommandResolver` — dbt-dialect command resolution; `WorkerJobRecipes` — the recipe of a schema Job's or a dependents drop's try; `LogUploader` — uploads log/result content to object storage; `JobCache` — what the Job watch's cache holds of a Job and its pods, and the names of the cached Jobs that can still run a pod (`JobNames`); `JobLookup` — a live read of a Job and its pods, past the cache, used by the observer, the deploy dispatcher and the dispatch handler; `RunJobLookup` — a live read of every Job and pod of one run (`ObserveRun`: one LIST of the Jobs and one LIST of the pods by the run's `run-id` label, as a `model.RunObservation` by Job name), used by the run's fence; `JobTerminator` — deletes a Job with its pods; `PodLogReader` — reads an attempt's pod log; `ObservationQueue` — the work queue of Job names; `ObserverMetrics` — the awaiting-pod-stop gauge; `StopMetrics` — the counts of stopped attempts and of Jobs deleted for a fenced run or an undeployed row; `SchemaColumns` — reads which execution-database columns exist |
| UnitOfWork interface | `execution-controller/service/uow` | `UnitOfWork` — tx lifecycle plus `OutboxRepo`, `DeploymentsRepo`, `ValidationAggregateRepo`, `CancelledRunsRepo`, `MessageProcessingRepo`, and `AfterCommit`, which registers a function to run once the transaction has committed (a rollback or a failed commit discards it) |
| Concrete implementations | `execution-controller/adapters/postgres` | `PostgresUnitOfWork`, `DeploymentsRepository`, `ValidationAggregateRepository`, `CancelledRunsRepository`, `ObservedDeployments`, `SchemaColumns` |
| Concrete implementations | `execution-controller/adapters/k8s` | `K8sClient` (clientset bootstrap in `client.go`; Job creation in `jobs_create.go`; pod-log reads in `jobs_observe.go`); `Deployer` (implements `domain/deploy.Deployer`, and writes the recipes of tasks, `recipe.go`, and of schema Jobs and dependents drops, `worker_job_recipe.go`); `JobControl` (`job_control.go`: a foreground Job delete and pod-log reads) |
| Concrete implementations | `execution-controller/adapters/k8s/watch` | `Watch` (`ports.JobCache` over shared Job and pod informers, and `ports.JobLookup` reading the same Jobs and pods from the API) and `Queue` (`ports.ObservationQueue` over a client-go rate-limited work queue) |
| Concrete implementations | `execution-controller/adapters/s3` | `LogUploader` (`adapters/s3/log_uploader.go`, over the `objectstore.Writer` role); `FileStore` (`ports.FileStore`, `adapters/s3/file_store.go`, over the `objectstore.Stater`, `StreamReader` and `StreamWriter` roles: a file's version, its entity tag, and size, a streamed read and a streamed upload) |
| Concrete implementations | `execution-controller/adapters/metrics` | `Observer` (`ports.ObserverMetrics`: the `continuo_attempts_awaiting_pod_stop` gauge; `ports.StopMetrics`: the `continuo_attempts_stopped_total` and `continuo_fenced_jobs_deleted_total` counters) |
| Concrete implementations | `execution-controller/adapters/publisher` | `OutboxPublisher` |
| Concrete implementations | `execution-controller/adapters/commandcfg` | `CommandResolver` (`dbt-commands.yaml` loader) |
| Concrete implementations | `execution-controller/adapters/redis` | one binding + parser pair per consumed stream |
| Concrete implementations | `execution-controller/adapters/http` | the `/ready` / `/livez` / `/health` server |
| Domain | `execution-controller/domain/workerconn` | `Identity`, `ValidWorkerID`, `RunPlan` (a recipe and where each file it names is kept; `Check`) and `FilePlace` (an object-storage URI and whether the file is an output), `Hello`, `Refusal`, `Judge` (the protocol and version check of a Hello), `Taking`, `Lease`, `LeaseDuration`, `ErrWorkerRemoved`, `Loss` and `LostLease` (a lease lost to a newer connection or to a removal), `Holder`, `RemovedRefusal`, `ConnectionMaxAge`, `LeaveReconnectAfter`, `LeaveWindow`, `LeaveGrace`, `LeaveOffsets`, `TakeoverWatch`; for monitoring, `ClockOffset`, `CheckReport`, `DisconnectReason` (with `DisconnectReasons` and `DisconnectReasonOfLeave`), `OfflineSpellBounds`, `OfflineBucket`, `OfflineHistogram` and `Status` (a worker's connection as the database holds it, with `LeaseAge`) |
| Domain repository ports | `execution-controller/domain/repository` | `WorkerConnectionRepository` — the workers' leases (`Take`, `Renew`, `Release`, `Report`, `CountTakeover`), through `WorkerStatusReader` every worker's connection (`Statuses`), and through `WorkerRemovalRepository` the deny list (`Removed`) |
| Application / technical ports | `execution-controller/service/ports` | `RegistrationTokens` (which tenant a token registers for), `CertificateSigner` (signs a worker certificate; `ErrCertificateRequestInvalid`), `RemovalSignal` (wakes when a worker was removed) |
| Use case | `execution-controller/service/workerconn` | `Registrar` (checks the token, refuses a removed worker and signs the certificate, at registration and at renewal on the connection), `Sessions` (takes, renews and releases the leases this instance holds, tells a `Connection` when its lease was lost, counts a takeover, records the check results a worker reports, and keeps the database's clock for the heartbeats) |
| Concrete implementations | `execution-controller/adapters/pki` | `Authority` (the worker certificate authority, `ports.CertificateSigner`), `IdentityOf` (the worker a certificate names), `ServerTLS`, `StandingToken` (`ports.RegistrationTokens`), `LoadWorkerPort` (reads the worker PKI folder) |
| Concrete implementations | `execution-controller/adapters/workergrpc` | `Pacing` and `DefaultPacing` (heartbeat, silence, takeover watch, Leave window and grace, maximum age, accept limit), the limited listener, `Server`: `worker.v1.WorkerConnection` on the worker port, the interceptors that require a worker certificate on every call but `Register`, the control stream, `Deliver` and `Fetch`, and the encoding of each Run's recipe through `pkg/recipe/recipepb.ToProto`, the one mapping the worker decodes it with: `recipepb`'s test fills every field of `recipe.Recipe` by reflection and sends it over the wire, so a field the mapping forgets fails it |
| Concrete implementations | `execution-controller/adapters/postgres` | `WorkerConnectionRepository` over `worker_connections`, `worker_disconnects`, `worker_refusals` and `worker_offline_spells`; `WorkerRefusalRepository` over `worker_refusals` (`Count`, in the unit of work's transaction, `WorkerRefusalsRepo`); `WorkerIntentRepository` and `WorkerIntentSender` over `worker_intents` (`last_intent` numbers them); `IntentNotifier` (`ports.IntentNotifier`, the `worker_intents` channel) |
| Domain | `execution-controller/domain/model` | `GoesToWorker` (which attempts the worker runs), the worker assignment of a `Deployment` (`AssignToWorker`, `MarkAccepted`, `RecordExit`, `StopWithdrawn`, `AwaitsWorkerAcceptance`, `RunsOnWorker`, `NewStoppingOnWorker`, `NoPodRunsAfter`, `SettleStoppedWhileOffline`), `OfflineStop`, `ExitRecord` and `ContainerEnd` (the worker's exit record; `Facts`, which sets `AttemptFacts.WorkerStop`; `InitResultBlock`, the result block an init container printed), `ReadDependentsCheck` (what a dependents check's result block found and, in `check` mode, why it stopped the load), `ReasonOfEnding` (the failure reason each `worker_ending` word stands for), `FileEnd` (what became of one file of the recipe, a word of `worker_file_state`), `ParseCacheInput` (the id `parse-cache` a dbt task's recipe gives its parse cache), `LogKey` and `RunResultsKey` |
| Domain repository ports | `execution-controller/domain/repository` | `WorkerIntentRepository` (`WorkerOf`, `AddRun`, `AddStopRun`, `WithdrawUnsentRun`, `SaveDoneUpTo`, `RunFile`: where the Run intent of an attempt for a worker keeps one file); `DeploymentRepository.LoadForWorker` and `LockStopsOfOfflineWorkers` |
| Application / technical ports | `execution-controller/service/ports` | `RecipeBuilder` (`pkg/recipe`: `TaskRecipe`, the recipe of an attempt of a task, and `LegRecipe`, of a release check leg's node), `WorkerIntentSender` (`NumberAndList`: numbers a worker's unsent intents and lists the ones to send, in its own transaction), `IntentNotifier` (tells every instance a worker has a new intent), `IntentSignal` (wakes on that notification), `FileStore` (`Version`, `Open`, `Write`, `WriteFolder`: a worker's file at the place its Run intent keeps, with the stamp the worker made of it beside it; `ErrFileNotStored`) |
| Use case | `execution-controller/service/workerreports` | `Service`: takes the workers' progress, exit records and delivered logs (`Progress`, `Exit`, `StoreLog`) |
| Use case | `execution-controller/service/workerfiles` | `Service`: serves a worker the inputs (`Open`) and stores the outputs (`Store`) of its Jobs, each only of a Run intent written for that worker and in the direction its recipe names |
| Use case | `execution-controller/service/dependentsdrop` | `Result`: what a dependents drop did to each object, from the result block it printed; `CheckInterval` (5 seconds) |
| Use case | `execution-controller/service/workerjobs` | `Service`: writes each try of a schema Job (`CreateSchema`, `DropSchema`) or of a dependents drop (`Drop`) and hands it to the worker in the caller's transaction (`Launch` for a later try the dispatcher claimed), and decides how a schema Job's try ended (`Settle`: open the leg's gate, the next try, or fail the leg) |
| Concrete implementations | `execution-controller/adapters/internalgrpc` | `Server`: `execution.v1.WorkerQuery` on the internal port, reading through a `WorkerStatusSource` |
| Concrete implementations | `execution-controller/adapters/metrics` | `WorkerCollector`: the workers' series, read through a `WorkerStatusSource` at each scrape |
| Contract | `execution-controller/proto/execution/v1`, `execution-controller/api/execution/v1` | `execution.proto` (the internal port's `WorkerQuery`) and its Go code, generated by `generate_proto.sh`; the ui keeps a copy at `ui/proto/execution/v1/execution.proto`, which `make guards` holds to it |

`service/handlers` imports no `adapters/*` package; every collaborator is reached through a port owned by `domain/repository` or `service/ports`.
This is enforced by `TestServiceHandlersDoNotImportAdapters` in `pkg/streams/handler_imports_test.go`, whose `handlerDirs` also cover `service/deployer`, `service/outcomes`, `service/validation` and `service/observer`.
`service/deployer` holds the deploy dispatcher and the admission reconciler; `service/observer` holds the observer, which follows every created Job to its end; `service/reports` writes a production attempt's `task.status.updated:v1` report to the outbox and keeps it as the deployment's last report, for the dispatch handler, the dispatcher and the observer alike; `service/validation` holds the per-release gating-propagation and aggregate-emit gate shared by the dispatcher's at-dispatch failure path and `service/outcomes.Recorder` (which the observer calls to settle a node after dispatch); `service/artifacts` is the single home for the compile leg's S3 URI layout (manifest and parse-cache addresses).
One Kubernetes clientset serves every port: `K8sClient` implements `domain/deploy.Deployer` through the `adapters/k8s.Deployer` wrapper for the create side, `adapters/k8s.JobControl` implements `ports.JobTerminator` and `ports.PodLogReader`, and `adapters/k8s/watch.Watch` implements `ports.JobCache` and `ports.JobLookup`, building its informers and its live reads on the same clientset — each with its `var _ Port = (*impl)(nil)` assertion in its adapter package.

## Owned Storage (Postgres: `continuo_execution`)

| Table | Purpose |
|---|---|
| `message_processing` | Inbound dedup: keyed on `(message_id, stream_name)`, with a unique `(outbox_entry_id, stream_name)` index for the streams that dedup on a carried outbox id instead of the raw Redis message id |
| `execution_outbox` | Canonical transactional outbox — one row per pending Redis announcement; `pkg/outbox.Processor` drains it, on each commit notification and every 5 seconds, and performs the Redis XADD per row |
| `cancelled_runs` | The run fence, one row per run `run-controller` cancelled, written by the `run.cancelled:v1` handler. Every gate that starts work reads it: a dispatch of a fenced run creates no Job, the claim skips its rows, the launch re-checks it under the row lock, and the observer deletes a Job of the run that no row deploys. Rows are swept once older than the 30-day replay horizon |
| `deployments` | The deploy command queue, the admission ledger, the per-node candidate-leg state store and the record of what was observed of each attempt (`facts`). The rows in `reserved`, `starting`, `running` or `terminating` count against Job capacity; a `mode` column distinguishes `production` rows — one per attempt of a task `run-controller` dispatched on `task.dispatch:v1`, unique by `(task_id, attempt)`, each keeping the report last emitted for it — from `validation`/`seed_build`/`compile` rows (candidate-release legs, which carry `release_id`/`node_id` and a per-node terminal `outcome`) and from the tries of continuo's own Jobs, `schema_create`/`schema_drop` (a release check's candidate schema) and `dependents_drop` (see "The worker's attempts") |
| `admission_capacity` | One row per admission scope (`global` is the only scope). A dispatcher locks the row with `SELECT … FOR UPDATE` before it counts the Job capacity in use, so every replica's claim serialises on it and together they never hold more than `MAX_CONCURRENT_JOBS` of Job capacity. The row carries `scope` (PK) and `created_at` and is never updated |
| `validation_aggregates` | Per-(release, leg) emission sentinel; the settle path claims a row under the per-release advisory lock before emitting a leg's completion event, so two concurrent final nodes cannot both emit it |
| `worker_connections` | One row per worker, its lease: which execution-controller instance holds its connection, the epoch, until when the lease holds, what the worker reported, and how many takeovers it suffered (see "Worker port") |
| `worker_disconnects` | How many connections of each worker ended, by reason; the instance that held the connection adds one when it releases the lease (see "Worker port") |
| `worker_refusals` | How many attempts each worker refused (an exit record whose ending is `refused`), by the `worker_refusal` word of the rule; the transaction that first stores a refused exit record adds one (`workerreports.Service.Exit`), so a record sent again adds none |
| `worker_offline_spells` | How long each worker stayed without a working connection, per histogram bucket; the connection that takes the lease of an offline worker adds the spell that ends (see "Worker port") |
| `worker_intents` | What execution-controller asks a worker to do: the Run intent of an attempt handed to a worker, written with no number in the launch that assigns the attempt, the Stop intent of an attempt whose Job the worker's snapshot did not list, the Claim intent of an attempt whose record was rebuilt, and the StopRun intent a cancel writes for each worker that runs an attempt of the run; each numbered when sent, a Run withdrawn while it has none; a Run keeps where execution-controller keeps each file its recipe names (see "The worker's attempts") |
| `worker_removals` | The deny list: one row per removed worker. A removed worker is refused at its next registration, connection and certificate renewal, and its live connection is closed (see "Worker port") |

`message_processing` columns: `id`, `message_id`, `stream_name`, `state` (`processing`/`completed`/`acked`), `payload` (JSONB), `error`, `created_at`, `updated_at`, `outbox_entry_id`.
Unique on `(message_id, stream_name)`; a second unique index on `(outbox_entry_id, stream_name)` (partial, `WHERE outbox_entry_id IS NOT NULL`) backs the deterministic and outbox-entry-carried dedup strategies described under Inbound Interfaces below.
A binding inserts its row as `processing` and marks it `completed` before the handler's transaction commits.

`execution_outbox` columns: `id`, `message_processing_id` (nullable FK to `message_processing`), `aggregate_type`, `aggregate_id`, `event_type`, `payload` (JSONB), `stream_name`, `status` (`pending`/`scheduled`/`processed`/`failed`), `retry_count`, `max_retries` (written with 13, the publish budget, and never read), `created_at`, `processed_at`, `error_message`, `next_attempt_at` (nullable; `NULL` means due now — see `docs/arch/05-error-classification.md` §Outbox processor resilience).
Indexes: `idx_execution_outbox_claimable` (`created_at, id` where `status IN ('pending','scheduled')`, serving the relay's claim), `idx_execution_outbox_open_by_aggregate` (`aggregate_type, aggregate_id, created_at` on the same predicate, serving the older-sibling probe), `idx_execution_outbox_failed` (`created_at` where `status='failed'`), `idx_execution_outbox_aggregate` (`aggregate_type, aggregate_id`), and `idx_execution_outbox_message_processing_id` (`message_processing_id` where it is non-null, supporting the dedup retention reference probe and foreign-key check).
An `AFTER INSERT` trigger, `execution_outbox_notify`, sends a `pg_notify` on the channel `execution_outbox` at commit.

The component opens `continuo_execution` through `pkg/db.Connect` (`POSTGRES_DB` is required).
The pool allows 30 open and 5 idle connections; `DB_MAX_OPEN_CONNS` and `DB_MAX_IDLE_CONNS` override them (see `docs/arch/04-component-ownership.md`, "Postgres Connection Convention").
Connections live 30 minutes and idle ones 5 minutes.
`DB_SSLMODE` is honoured.
The outbox relay holds one more connection, a dedicated `LISTEN` on `execution_outbox`, and the deploy dispatcher holds another, a dedicated `LISTEN` on `deployments`; both sit outside the pool.

`cancelled_runs` columns: `run_id` (PK), `cancelled_at` (the database clock at the latest cancel of the run: a cancel of a run already fenced stamps it again, so the fence's age counts from the latest cancel).

`deployments` columns: `id` (of a production row, a function of its task and attempt number, `model.AttemptID`, so a row rebuilt for an attempt whose row was lost has the id the attempt's Job carries), `message_processing_id` (nullable FK, `ON DELETE SET NULL`: the provenance is cleared when the retention sweeper prunes the dedup row), `task_id`, `run_id`, `tenant_id` (`NOT NULL`, no default: the tenant of the `task.dispatch:v1` envelope a production row runs, or of the `run.cancelled:v1` envelope that created its stopped record; a release check leg's row holds the tenant of its leg request's envelope; every report and leg result written for the row is published under it.
The tenant lives in this column alone, never in `job_params`, and the repository reads it back into the row's command), `job_params` (JSONB; for a production row the dispatch's command: run (JSON key `run_id`), task, node, image, `secret_ref`, `operation`, `job_name`, `attempt`, `timeout_seconds`, `content_hash`, `dependents_check` and `overrides_full_refresh_setting` (omitted when false), so a Job created or adopted after a restart runs the same command), `status` (`pending`/`blocked`/`gated`/`reserved`/`starting`/`running`/`terminating`/`done`/`failed`/`skipped`; see "Deployment state machine"), `retry_count` and `max_retries` (default 3) — how many times the dispatcher has tried to create the row's Job, and how many tries it gets — `next_attempt_at`, `attempt` (generated column over `job_params ->> 'attempt'`; which attempt of its task a production row runs, as `run-controller` numbered it, NULL on a release leg's row), `last_report` (JSONB, nullable: the `task.status.updated:v1` payload last emitted for a production row's attempt, which a repeated dispatch of the attempt is answered with), `created_at`, `state_changed_at` (when the status last changed, by the database clock; the reconciler measures a reservation's staleness from it, and the observer a missing Job's grace), `job_name` (generated column over `job_params ->> 'job_name'`; the name of the Job the row creates.
A row carries the name from the moment it is written, so the name alone does not make a row the owner of the Job: the observer and the settle find the most recently created row of that name whose `deployed_at` is set, never a refused dispatch, an attempt whose creation failed or a row not launched yet), `deployed_at` (when the Job was created or adopted, set by the launch, by the dispatch handler's adoption of an existing Job, and by a stop that adopts the existing Job of a row awaiting its launch; `NULL` on a row that never got a Job: a refused or lost attempt, an attempt whose creation failed, a row not launched yet), `error_message`, `mode` (`production`/`validation`/`seed_build`/`compile`/`schema_create`/`schema_drop`/`dependents_drop`, default `production`), `release_id`, `node_id`, `outcome` (`ok`/`failed`/`skipped`/`stopped`, nullable; `stopped` is a production attempt of a cancelled run that did not end on its own first), `dbt_log_uri`, `outcome_at`, `run_results_uri` (S3 key of the structured validation result; `NULL` when the pod emitted no block), `failed_container` (the first pod container that terminated non-zero on a failed compile, one of the names `pkg/compileleg` declares — `overlay`, `extras-script`, `compile`, `compile-extras`, `parse-<ctx>`, `parse-<ctx>-rehearsal`, `parse-<ctx>-check`, `outputs`, the worker's `stage-in` and `stage-out` steps, and `upload` of a compile Job an earlier version created before the upgrade; `NULL` for successful outcomes, non-compile rows, and pre-attribution rows), `facts` (JSONB, nullable: everything the observer has seen of the row's attempt — see "Observer"; `NULL` until the first observation adds something).
Production rows leave the candidate-only columns `NULL`; a check constraint requires `release_id` and `node_id` whenever `mode` is neither `production` nor `dependents_drop`, since a drop belongs to a seed load, not to a release check.
A schema Job's or a dependents drop's try names itself as its `task_id` and `run_id`; a schema Job's row keeps its candidate schema in `node_id`, and a dependents drop's the seed's relation, with no `release_id`.
Validation, seed-build, and compile rows have no real task/run identity, so the `NOT NULL` `task_id`/`run_id` columns are filled with deterministic UUIDv5 values derived from an immutable namespace over `(release_id, node_id)`.
Indexes: `idx_deployments_message_processing_id` (`message_processing_id` where it is non-null, supporting the foreign-key delete action); `idx_deployments_due` (`next_attempt_at` where `status='pending'`); the unique index `uq_deployments_task_attempt` on `(task_id, attempt)` where `mode='production' AND attempt IS NOT NULL`, which holds a task to one row per attempt and serves every lookup of a task's rows; `idx_deployments_job_name` (`job_name`); `idx_deployments_in_flight` (`status, state_changed_at` where `status IN ('reserved','starting','running','terminating')`, scanned by every claim's count and by the reconciler); `idx_deployments_open_by_run` (`run_id` where `mode='production' AND status IN ('pending','reserved','starting','running','terminating')`, serving the fence's lock of a run's rows that have not ended); `idx_deployments_candidate_release` (`release_id, mode` where `mode IN ('validation','seed_build','compile')`); a unique index `uq_deployments_candidate_release_node_mode` on `(release_id, node_id, mode)` for the same predicate enforces one row per (release, node, mode); `idx_deployments_awaited_drops` (`created_at` where `mode='dependents_drop'` and the drop is `starting` or `running`) serves the overdue drops check.
`blocked` is non-terminal in the aggregate gate (the release cannot complete while any node lacks an `outcome`); `skipped` is a terminal non-`ok` outcome (a node that could not run because an upstream failed; its presence fails the release).

`worker_connections` columns: `tenant_id` and `worker_id` (the primary key, both from the worker's certificate), `held_by_instance` (the host name of the pod whose connection the worker holds, `NULL` while none does), `epoch` (raised by one each time a connection takes the lease), `connected_since`, `disconnected_since` (`NULL` while a connection holds the lease), `from_address` (the source address of the current or last connection), `valid_until` (by the database's clock; `NULL` exactly when `held_by_instance` is, a check constraint), `done_up_to`, `ready`, `failed_check`, `takeovers` (how many times a connection of the worker kept sending messages after a newer connection took its lease), `version` (the worker's release version from the Hello of its current or last connection, `NULL` for a build that is no release), `clock_offset_seconds` (the worker's clock minus the database's, as it last reported it, `NULL` until it reports one), `renewed_at` (when the lease was last taken or renewed; a release keeps it).
A partial index on `held_by_instance` serves the renewal.
`SELECT worker_id FROM worker_connections WHERE valid_until IS NULL OR valid_until < now()` lists every worker with no working connection: a `NULL` means the holder saw the connection close, a past time that the holder stopped renewing it.

`worker_connections` also holds `last_intent`, the highest intent number given to the worker, from which the instance holding its lease numbers the next intents under the row's lock, so numbers stay without gaps and keep rising after old intents are gone; the numbering starts from the higher of it and the number the connection sends above (the higher of the saved and the Hello's "done up to", then the highest it sent), so a database restored to an earlier point, whose counter is below what the worker acted on, never numbers an intent below that, which the worker would skip.
`deployments` also holds, for an attempt handed to a worker, `worker_id`, `start_by` (the latest time the worker may create its Job), and `exit_ending` and `exit_digest` (the ending word and the digest of the stored exit record); every other row keeps them `NULL`.

`worker_intents` columns: `id` (identity), `tenant_id`, `worker_id`, `number` (`NULL` until sent; unique per worker), `deployment_id` (FK to `deployments`, `ON DELETE CASCADE`; one `run`, one `stop` and one `claim` intent per attempt at most; `NULL` exactly for a `stop_run`), `kind` (`run`, `stop`, `claim` or `stop_run`), `run_id` (the run a `stop_run` ends) and `attempts` (`uuid[]`, the deployment ids a `stop_run` names), both set for a `stop_run` and `NULL` for every other kind (`worker_intents_stop_run_fields_check`; at most one unsent `stop_run` per worker and run, `uq_worker_intents_stop_run`), `start_by` and `recipe` (`pkg/recipe` JSON: containers, images, commands, environment values, Secret names, scratch folders, time limits; never a password), both set for a `run` and `NULL` for every other kind (a check constraint), `files` (JSONB, for a `run` whose recipe names files: `{"<id>": {"location": "s3://bucket/key", "output": true|false}}`, by the recipe's id for each file, which the recipe itself never places; `NULL` otherwise; the worker never receives it), `created_at`, `numbered_at`, `withdrawn_at`, `withdrawn_because` (a word of the `intent_withdrawal_reason` vocabulary: `run_cancelled`, `worker_offline`, `control_plane_unavailable` or `drop_overdue`).
An intent with a number is never withdrawn (a check constraint).

`worker_disconnects` columns: `tenant_id`, `worker_id`, `reason` (the primary key) and `total`.
`worker_refusals` columns: `tenant_id`, `worker_id`, `rule` (the primary key) and `total`.
`worker_offline_spells` columns: `tenant_id`, `worker_id`, `upper_bound` (the primary key; the bucket's bound in seconds, `Infinity` for the last) and `spells` and `seconds` (the spells that ended in the bucket and their summed length).

`worker_removals` columns: `tenant_id` and `worker_id` (the primary key), `removed_at`.
An operator removes a worker by inserting its row (`INSERT INTO worker_removals (tenant_id, worker_id) VALUES ('default', 'worker')`) and lets it in again by deleting the row.
A statement-level `AFTER INSERT` trigger notifies the channel `worker_removals` when the insert commits.

`validation_aggregates` columns: `release_id`, `mode` (`validation`/`seed_build`/`compile`, default `validation`), `aggregate_emitted_at`.
Primary key `(release_id, mode)`.
`ClaimEmission(release_id, mode)` does an `INSERT … ON CONFLICT DO NOTHING` so exactly one caller wins the right to emit the aggregate announcement for that leg.
`LockRelease(release_id, mode)` takes a transaction-scoped advisory lock (`pg_advisory_xact_lock(hashtext(release_id || ':' || mode))`) that serializes the whole count→claim→emit gate per `(release_id, mode)` pair, so the three legs of one release lock independently and concurrent last-node terminals cannot both no-op (lost emission) under READ COMMITTED.

## Inbound Interfaces

### Redis consumers

Every stream is consumed via `pkg/redis.StreamConsumer` with a per-stream parser + binding pair: `pkg/redis.StreamConsumer` → `adapters/redis/<stream>_binding.go` → `service/handlers/<stream>_handler.go` (or, for the four candidate-schema teardown streams, a binding that writes the drop through `redis.SchemaDrop`, which runs `handlers.SchemaTeardownHandler` in a transaction of its own).
The binding runs its dedup strategy and invokes the handler inside a single Unit-of-Work transaction.

Each consumer names itself `execution-controller` as the producer of its dead letters and runs its handler under a deadline: 60 seconds for every consumer, since no handler waits for a Job.
A message whose handler returns an `ErrPermanent`-wrapped error (a parse failure in a binding) is written to `consumer.dead_letter:v1` (`failure_kind=permanent`) and then acknowledged.
Any other non-permanent error leaves the message pending for the reclaim sweep, and the fifth failed delivery dead-letters it (`transient_exhausted`); a handler that runs out its deadline counts as a failed delivery.
An unreachable dependency pauses the consumer, which re-runs the same message with a 1 s doubling to 60 s backoff without counting a delivery: a refused or reset connection (to Postgres, S3 or the Kubernetes API server), a Postgres connection-class SQLSTATE, or an S3 5xx.
execution-controller registers no component-specific classifier, so a Kubernetes API 5xx response counts as a failed delivery like any other transient error.
See `docs/arch/05-error-classification.md`.

| Stream | Consumer group | Dedup strategy | Description |
|---|---|---|---|
| `task.dispatch:v1` | `execution-controller-task-dispatch` | Outbox-entry-carried (`DedupWithOutboxEntryID` on `(message_id, stream_name)`, falling back to the carried `outbox_entry_id`), then the attempt itself: each `(task_id, attempt)` is accepted once | One attempt of one task, written by `run-controller`'s outbox: attempt 0 of a task ready at the run's creation or once its last upstream succeeded, the next attempt of a task `run-controller` retries, or an attempt sent again because `run-controller` heard nothing of it (see "On `task.dispatch:v1`") |
| `run.cancelled:v1` | `execution-controller-run-cancelled` | Outbox-entry-carried (`DedupWithOutboxEntryID`), like `task.dispatch:v1`; each re-send of a cancel is a row of its own, so it is applied again | The cancel of a run, written by `run-controller` (this component is the stream's only consumer): fence the run, stop every attempt of it this component holds and every attempt the cancel names, and answer each with a `stopped` report once no pod of it can run again (see "On `run.cancelled:v1`") |
| `validation.requested:v1` | `execution-controller-validation-requested` | Deterministic: a release-derived `outbox_entry_id` override (not the inbound `msg.ID`), so a redelivery with a fresh Redis id still collides on the same key | Candidate-release validation request: enqueue one `mode=validation` deployment per node, under the tenant of the request's envelope |
| `validation.result:v1` (`kind=complete`) | `execution-controller-validation-result-teardown` | None — a drop under way is not written twice | The `kind=complete` message on this stream is both produced and consumed by this component; the teardown consumer writes the drop of the `_candidate_<release>` schema (`redis.SchemaDrop`, `workerjobs.Service.DropSchema`). `kind=node` messages are ignored by this consumer |
| `seed.build.requested:v1` | `execution-controller-seed-build-requested` | Deterministic (release-derived `outbox_entry_id` override) | Candidate seed-build request: enqueue one `mode=seed_build` deployment per new/changed dbt-seed node, under the tenant of the request's envelope |
| `compile.requested:v1` | `execution-controller-compile-requested` | Deterministic (release-derived `outbox_entry_id` override) | Compile request: enqueue exactly one `mode=compile` deployment for the changed project, under the tenant of the request's envelope |
| `release_check.finished:v1` | `execution-controller-release-check-finished` | None — idempotent teardown | Emitted by `release-controller` for every terminal decision of every release check, a candidate release's or a fix's alike. Writes the drop of the check's `candidate_schema`, handed to the worker of the tenant whose rows used it; a drop that cannot be written is returned, so the message is delivered again, and a drop the worker fails is tried again later |
| `release.promoted:v1` | `execution-controller-release-promoted` | None — idempotent teardown backstop | Idempotent backstop for the same `candidate_schema` teardown when the payload carries one. Reads only `release_id` and `candidate_schema` from the event envelope's payload; a topology announced without a release (re-announcement or `announce-topology`) names no candidate schema, so nothing is dropped. An entry without a readable envelope is logged and acknowledged, never dead-lettered. |
| `release.rejected:v1` | `execution-controller-release-rejected` | None — idempotent teardown backstop | Idempotent backstop for the same `candidate_schema` teardown when the payload carries one |

`task.dispatch:v1` carries the shared event envelope (`event_id`, `tenant_id`, `occurred_at`, `producer` `run-controller`, `schema_version` 1) beside a JSON `payload` of `run_id`, `task_id`, `attempt` (0-based, as `run-controller` numbered it), `known_status` (`run-controller`'s view of the attempt, a value of the `attempt_status` vocabulary: `dispatched` until execution-controller acknowledged it, then `queued` or `running`), `schedule_name`, `node_key`, `project_name`, `schema_name`, `table_name`, `node_type`, `operation` (the dbt verb to run — `""` default `run`, `test`, `build`, or `full_refresh`; selects the argv `CommandResolver.NodeCommand` builds for the node — for `run`, `test`, and `build` independently of `node_type`, and for `full_refresh` dispatching on `node_type` as well, since a model and a seed resolve different keys), `image_tag`, `image_digest` (omitted unless the run's release named the image's digest; one that is not `sha256:` and 64 lowercase hex digits makes the dispatch `invalid` / `malformed_dispatch`), `secret_ref` (empty except for a `python-api` node that names a Secret), `job_name` (the attempt's own Job name), `timeout_seconds` (how long the attempt's container may run once its Job has started its pod), `content_hash` (the node's content hash in the run's release, omitted when `run-controller` holds none), `plan_reason` (why `run-controller` chose the task's operation, omitted when empty; carried, not acted on) and `dependents_check` (the check a seed's pod runs against the warehouse before a load that creates the seed's table again, omitted on every other task: `mode` `check` or `report`, `engine_family` `schema_bound` or `late_binding`, `relation` the seed's `<schema>.<table>`, and the `allowed` and `acknowledged` relation lists; see "Dependents check") and `overrides_full_refresh_setting` (true on the load of a seed whose full refresh setting an operator's full refresh overrides, omitted when false; see "Full refresh, seed loads, and dependent views").
No retry budget travels: `run-controller` decides every retry.
`ParseTaskDispatch` (through `pkg/events.DecodeTaskDispatch`) refuses as a permanent parse error, dead-lettered, only an entry whose attempt cannot be named or whose reports could not be published — no envelope, an envelope that names no tenant, another `schema_version`, a `run_id` or `task_id` that is not a UUID, or a missing or negative `attempt`; every other field is handed to the handler as written, which records an attempt whose fields cannot run as failed (see "On `task.dispatch:v1`").
The dispatch becomes the deployment's command (`DeployTask`), which `deployments.job_params` keeps, so the attempt's `operation`, `secret_ref`, image, timeout, content hash, dependents check and `overrides_full_refresh_setting` reach its Job from the row.

`run.cancelled:v1` carries the same envelope (`producer` `run-controller`, `schema_version` 1) beside a JSON `payload` of `run_id`, `cancelled_by`, `reason` and `attempts`, a list of `{task_id, attempt, job_name}`: empty on the first send of a cancel, and naming the attempts `run-controller` asked to stop and has heard nothing of on each re-send (`pkg/events.RunCancelled`, pinned by `pkg/events/testdata/run_cancelled_v1.json` and `run_cancelled_v1_attempts.json`).
`ParseRunCancelled` (through `pkg/events.DecodeRunCancelled`) refuses as a permanent parse error, dead-lettered, an entry without an envelope, whose envelope names no tenant, of another `schema_version`, whose `run_id` is not a UUID, or naming an attempt without a valid task id, attempt number or `job_name`.

### Release check legs carry their tenant

Every leg request (`compile.requested:v1`, `seed.build.requested:v1`, `validation.requested:v1`) carries the shared event envelope (`producer` `release-controller`, `schema_version` 1, `pkg/events.ReleaseLegSchemaVersion`) beside the leg's JSON `payload`.
Its `tenant_id` is the tenant the leg runs for.
`legRequestBody` (`adapters/redis/leg_request_envelope.go`) reads it through `pkg/events.DecodeReleaseLeg`, which refuses an entry with no envelope, of another `schema_version`, whose envelope names no tenant or whose payload is not JSON; the binding wraps that refusal in `ErrPermanent`, so the request is dead-lettered and no deployment runs under a tenant of execution-controller's choosing.
The parsed request (`events.CompileRequested`, `SeedBuildRequested`, `ValidationRequested`) carries the tenant, the handlers copy it into each deployment's `command.ValidationDeployTask.TenantID`, and `Deployment.TenantID()` returns it, so the row's `tenant_id` column holds it.
When a leg's node settles, the per-node row (`validation.result:v1` `kind=node`, written by `validation.SettleNodeTerminal`, the skipped nodes' rows included) and the leg's combined result (`validation.result:v1` `kind=complete`, `seed.build.completed:v1` or `compile.completed:v1`, written by `emitAggregateIfComplete`) are stored with `outbox.WrapTenant` under the tenant of the settled deployment, which every node of the leg shares; the combined result takes the tenant of the leg's first settled node, and a gate that finds no settled node returns an error rather than publishing a result under no tenant.
The publisher renders each leg result with `pkg/events.ReleaseLegFields`: `event_id` the outbox row's id, `tenant_id` the row's tenant, `occurred_at` the row's `created_at`, `producer` `execution-controller`, `schema_version` 1, and the leg's body as `payload`, which release-controller reads.
A leg result row that stores no tenant renders as a permanent error.
The deduplication of a leg request stays keyed on its release (the release-derived `outbox_entry_id`), and the uniqueness of a leg's rows on `(release_id, node_id, mode)`.

A dispatch of a run that is fenced creates no Job.
`TaskDispatchHandler` reads the fence only for an attempt it holds no row of, and of whose task it holds no later attempt: a held row is answered with its last report whatever the fence says (see "On `task.dispatch:v1`").

`validation.requested:v1` carries every node for a release in one message: a flat JSON `payload` field beside the release check leg envelope (see "Release check legs carry their tenant").
Each node entry includes `upstream_node_ids` — the in-set upstreams (intra- and cross-project) that must complete before this node can be dispatched — `candidate_artifact_uri`, the `s3://` pointer to the object the node's validation Job stages (a dbt node's compiled SQL as its project's compile Job stored it, a python node's validation spec, empty for seeds), and `candidate_tables`, the `[schema, relation]` pairs of the node's upstream tables built in the candidate schema.
`release-controller` never lists an `unknown-external` node (a table that nodes read and no node builds): `ParseValidationRequested` refuses a message whose node has that type, as it refuses any malformed payload, as a permanent error that the binding wraps with `events.ErrPermanent`, so it is dead-lettered and no `deployments` row is written; `ParseSeedBuildRequested` refuses an `unknown-external` seed the same way.
A `seed.build.requested:v1` seed entry may carry `dependents_check` (the shape of `task.dispatch:v1`'s), present only on a seed whose release noticed a reload; the seed-build pod runs it in `report` mode (see "Dependents check").
The handler writes one `deployments` row per node: `blocked` if `upstream_node_ids` is non-empty, `pending` otherwise, and records `candidate_artifact_uri` and `candidate_tables` (omitted when empty) in the row's `job_params`, from which the node's recipe is written (`LegRecipe`); the table list travels `events.ValidationNode.CandidateTables` → `command.ValidationDeployTask` → `job_params` → `deploy.ValidationJobSpec` → `ValidationJobParams`.
The handler stores every node `gated` and, in the same transaction, the first try of the schema Job that creates the release's `_candidate_<release>` schema (`workerjobs.Service.CreateSchema`: the `VALIDATION_IMAGE` runner with the operator warehouse Secret via `envFrom`, running the `ensure_schema` op on `DBT_TARGET_SCHEMA`), handed to the tenant's worker; no transaction waits for it.
The try's exit record opens the gate (`validation.OpenSchemaGate`), so every validation Job — and every dbt seed Job, which may run when no validation node does — finds the schema already present; three failed tries end every node `skipped` and the leg's result says `candidate_schema_not_created` with the try's message (`validation.FailSchemaGate`).
The rows and the schema Job's first try are written in the handler's one transaction, so a request whose transaction fails writes neither and is delivered again, and a deduped redelivery writes neither twice.

A validation, seed-build, or compile Job's result never travels as a Redis message: once the attempt ends — the transaction that stores the worker's exit record (`workerreports.Service.settleLeg`), or, for a Job execution-controller created itself, the observer's settle — `service/outcomes.Recorder.Record` runs in the SAME transaction that records the attempt, passing the mode, the deployment row's `release_id`/`node_id`, the derived `outcome` (`ok`/`failed`), the log/run-results keys and, for compile, the failed container.
`Record` looks up the `(release_id, node_id, mode)` deployment, attaches the outcome via `RecordOutcome`, saves it, then settles the leg: for `mode=validation`, on `ok` any `blocked` downstream whose every in-set upstream is now `ok` transitions to `pending` (unblocked for dispatch), and on `failed` every transitively `blocked` downstream is marked `skipped` (terminal, non-`ok`); `mode=seed_build`/`mode=compile` have no in-leg gating to propagate.
`Record` then runs the leg's aggregate-emit gate.
An unknown `(release_id, node_id, mode)` (no matching row) is logged and ignored; a re-observed terminal Job whose deployment already carries an outcome is a no-op (no double-record, no duplicate aggregate).

### Kubernetes Job watch (shared informers on `app=dbt-job,!continuo.dev/worker`)

`adapters/k8s/watch.Watch` observes every Job execution-controller created itself, a task's or a leg's alike (see "The worker's attempts" for which Jobs those are), and each Job's pods, through a client-go shared informer factory scoped to `K8S_NAMESPACE` and to the label selector `app=dbt-job,!continuo.dev/worker` (`k8s.JobSelector`), which every such Job and its pod template carry.
A Job the worker created carries `continuo.dev/worker` and is the worker's to follow, so the watch never sees it or its pods.
The schema Jobs (`app=continuo-schema-op`) and the dependents drop (`app=continuo-dependents-drop`) are the worker's Jobs and are not watched.
One informer caches the Jobs and one the pods, with the pods indexed by the name of the Job that created them (the `batch.kubernetes.io/job-name` label, falling back to `job-name`).
Each object is trimmed before it enters the cache to what an observation reads — its name, namespace, UID, resource version, labels, annotations, creation and deletion timestamps and status — so the pod spec, which carries env values, is never held.

The cache trails the API, and the pod informer can deliver a pod after the Job informer delivered its Job, so `Watch.ObserveLive` (`ports.JobLookup`) reads one Job and its pods past the cache: a `GET` of the Job (absent when Kubernetes answers NotFound) and a `LIST` of the pods whose `batch.kubernetes.io/job-name` label names it, or whose `job-name` label does when the first finds none.
It builds the same observation the cache does and keeps none of what it read.
Three callers read it: the observer, before it settles an attempt and for the missing-Job rule; the deploy dispatcher, after the last creation try of a Job on execution-controller's own Job path fails without a sure answer, and when it launches an attempt of a fenced run (`stopFenced`); and the dispatch handler, before it refuses a full refresh the configuration no longer defines and for a dispatch of a fenced run it holds no record of.

Every add, update or delete of a Job or of one of its pods, including a deletion the informer learned of only as a tombstone, queues the Job's name on the observation queue (`watch.Queue`), a client-go rate-limited work queue: a name queued again before a worker takes it is held once, a name a worker holds is never handed to a second worker, and a name whose processing failed is queued again after a per-name backoff that grows with each failure.
The informers run no periodic resync of their own; the observer's resync from Postgres covers a missed event (see "Observer").

The informers start as soon as the Kubernetes client is built, so their caches fill while the rest of the component boots, and stop when the root context ends.
Nothing creates or observes a Job until both caches have listed every Job and pod once: until then a Job absent from the cache may only be not listed yet.
A cached Job counts as succeeded on a true `Complete` or `SuccessCriteriaMet` condition and as failed on a true `Failed` or `FailureTarget` condition (Kubernetes sets the latter two while the Job's pods may still be terminating), keeping the failure condition's reason; a pod's main container is its first container status, and its init containers are read too.

### HTTP (port 8084)

Three endpoints backed by the `pkg/liveness` registry, with readiness and liveness deliberately split:

- `GET /ready` — readiness.
  Fails (503) when any registered worker (stream consumers, outbox processor, deploy dispatcher, admission reconciler, observer, cancelled-runs sweeper) has exited with an error, any consumer read-loop heartbeat has gone stale, **or** any dependency probe (Redis, Postgres) fails.
  This component holds no warehouse connection, so there is no warehouse probe.
  A dependency outage pulls the pod out of the Service endpoints so no traffic is routed to it.
- `GET /livez` — liveness.
  Fails (503) **only** for worker/heartbeat failures — dependency probes are excluded, so a Redis/Postgres outage does not restart a pod whose consumers are already retrying through it, while a dead or wedged consumer goroutine does.
- `GET /health` — plain process-up probe (always 200); retained for manual use.

The Kubernetes `readinessProbe` points at `/ready` and the `livenessProbe` at `/livez` (`deploy/continuo/values.yaml`: `readinessPath: /ready`, `livenessPath: /livez`).

At startup the health server comes up before the first dependency connection, so `/livez` answers while the process waits for Postgres (`pkg/db.Connect`) and for Redis (`pkg/redis.WaitForRedis`: 1 s → 10 s backoff, 5-minute budget; a Redis error reply such as `WRONGPASS` exits at once; in `REDIS_ACL_MODE=perComponent` the permission fence runs next and stops the start when the login reaches keys outside its own, see `docs/arch/04-component-ownership.md`, "Credential Convention").
Before that wait, once Postgres is open, the component refuses to start on an execution database that lacks a column its code reads: `handlers.CheckSchema` looks the required columns (`service/handlers.RequiredColumns`: `deployments.facts`, `deployments.attempt`, `deployments.last_report`, `deployments.run_id`, `deployments.tenant_id`, `cancelled_runs.run_id`, `worker_connections.epoch`, `takeovers`, `version`, `clock_offset_seconds`, `renewed_at` and `last_intent`, `worker_intents.number` and `files`, `worker_removals.worker_id`, `worker_disconnects.reason`, `worker_refusals.rule`, `worker_offline_spells.upper_bound`, and `deployments.worker_id`, `start_by`, `exit_ending` and `exit_digest`) up in `information_schema` and, while one is missing, logs `Refusing to start: the execution database is not migrated`, naming it, and exits 1, so the pod restarts until the migration (the chart's `db-init-migrate` Job) has applied; `TestStartupChecksTheExecutionSchemaFirst` pins the check ahead of the Redis wait, the Kubernetes client and every consumer.
The deploy dispatcher, the observer and the consumers start only once the Job watch's caches have synced (`TestStartupWaitsForTheJobWatchBeforeItsWorkersStart`).
A `startup` gate (`liveness.Registry.AddStartupGate`) holds readiness at 503 until every consumer is running.

### Worker port (gRPC, port 50057)

execution-controller's one gRPC server, `worker.v1.WorkerConnection` (`pkg/proto/worker/v1`), on `WORKER_GRPC_PORT` (default 50057).
Its listener accepts at most 50 new TCP connections a second, in bursts of 50 (`DefaultPacing`); a connection over the limit waits in the listen queue, before its TLS handshake, so a burst of reconnects after an instance stops cannot overload the instances that remain.
It ends the mutual TLS itself (TLS 1.3, its own certificate from the worker PKI folder, a worker's certificate verified against the worker certificate authority when the worker shows one) and sets keepalive and message size limits explicitly (`pkg/workerprotocol`).
The worker PKI folder is `WORKER_PKI_DIR` (default `/etc/continuo/worker-pki`): `ca.crt` and `ca.key` (the worker certificate authority), `tls.crt` and `tls.key` (this component's certificate) and `token` (the standing registration token, which registers workers for the default tenant).
The chart mounts its worker PKI Secret there; a missing or unreadable file, an empty token, or a key that is not the certificate authority's stops the component at startup, before it connects to anything.
Every message holds its whole meaning in its own fields: a refusal is a `Refusal` message with a word of the `worker_connection_refusal` vocabulary.

- **`Register`** is the one call taken from a caller that shows no worker certificate; every other call without one is `UNAUTHENTICATED`.
  It checks the worker id (1 to 63 lowercase letters, digits or `-`), the token (compared in constant time), the deny list and the certificate request (its signature, and an ECDSA P-256 or Ed25519 key), and signs a 24-hour client certificate whose common name is the worker id and whose organization is the tenant, ignoring the request's own subject.
  A request it does not take is answered `token_refused`, `worker_id_invalid`, `worker_removed` or `certificate_request_invalid`.
- **`Attempts`** is the control stream.
  The tenant and the worker are the certificate's.
  The first message must be Hello (else `hello_expected`), naming the certificate's worker (else `worker_mismatch`) and listing protocol 9, the current version (else `protocol_unsupported`, and the worker is assigned no attempt).
  Protocol 9 (`pkg/workerprotocol.ProtocolVersion`) carries the Run, Stop, StopRun and Claim intents, recipes whose containers name single keys of Secrets and that name the files the worker stages with the stamp name of each and whether a Job runs a fix's code, Progress, Exit with each init container's result block and what became of each file, ExitStored, `Deliver` of the attempt's log (the main container's, or the failed init container's when the main container never started) and of each output with the stamps the worker made of it, `Fetch` with the stamp kept beside each input, and the worker's snapshot.
  A worker that speaks only an older version is refused, since it lacks part of that.
  Protocol 1 acts on no intent, and protocol 2 sends no snapshot.
  Protocol 3 ignores a StopRun, which would leave a cancelled run's Jobs running.
  Protocol 4 drops the result block of a seed's dependents check, which would lose its findings and the reason it stopped a load.
  Protocol 5 drops a recipe's secret keys, so a python-csv node would run without the keys to read its CSV.
  Protocol 6 drops a recipe's files, so a dbt task would run without its parse cache and an output would never be stored.
  Protocol 7 delivers no log of an attempt whose init container failed, so a release check's compile that failed in dbt would reach release-controller and remediation without dbt's error.
  Protocol 8 stamps no output and checks no input's stamp, so a file changed in storage would reach a container that holds the warehouse login.
  A release (`CONTINUO_VERSION`) takes a worker of its own minor version or the one before it, whatever the patch, and refuses an older, newer or unreleased one as `version_unsupported`; both refusals name the version to upgrade to.
  A build that is no release checks only the protocol.
  An accepted Hello takes the worker's lease (`Sessions.Open`) and is answered Welcome with the epoch and the saved "done up to"; a removed worker takes no lease and is refused `worker_removed`.
  A failure to take the lease ends the stream with `UNAVAILABLE`, so the worker connects again.
  After Welcome the server sends a heartbeat at once, ahead of every intent, so the worker knows how far its clock is off before it judges a Run's start-by time, and then every 15 seconds, each carrying the database's clock (its time at the last lease write, moved on by the local clock since), through a sender goroutine whose queue holds 8 messages, and closes the stream after 45 seconds without a message, or when the queue is full because the worker stopped reading.
  When the stream ends, for whatever reason, the lease is released.
- **Certificate renewal.**
  A worker sends a certificate request on the control stream before its certificate expires.
  The server answers a `Certificate` message: a new 24-hour certificate naming the tenant and the worker of the connection's certificate, whatever the request names, or a refusal (`worker_removed`, `certificate_request_invalid`).
  When reading the deny list or signing fails on execution-controller's own side, it logs the error and answers nothing, and the worker asks again after the silence limit.
  A request that arrives while the connection is watched for a takeover is not answered.
- **Leave.**
  Each connection gets a maximum age between 100 and 120 minutes, picked at random (`ConnectionMaxAge`).
  When it is reached the server sends Leave (reason `connection_max_age`, reconnect after 1 second), so connections spread over every instance again within about 2 hours of a deploy.
  At shutdown the server sends Leave (reason `shutdown`) to its connections in random order, spread evenly over a window of 5 seconds, or half the time the shutdown deadline leaves when that is shorter.
  A worker that has not closed the stream 5 seconds after Leave has it closed.
  The reasons are the `worker_leave_reason` vocabulary.
- **The lease.**
  `Take` raises the epoch, names this instance, records the source address and the worker's version, readiness and clock offset from Hello, clears `disconnected_since`, sets `renewed_at` and makes the lease valid for 45 seconds, all by the database's clock.
  When the worker had no working connection (its last one closed, or a lease nobody renewed ran out), the same statement adds the spell that ends now (since `disconnected_since`, or since `valid_until`) to `worker_offline_spells`, in the smallest bucket of `OfflineSpellBounds` (1 second to a day) not below it.
  The statement locks the worker's row, whatever its state, before it judges it offline and updates it, so of two connections that take an offline worker's lease at once the second waits, finds the lease held and records no spell, and one that takes the lease while a release has not committed waits, finds it released and records the spell.
  One statement each heartbeat interval renews every lease this instance holds (and moves `renewed_at` on), matching each row by tenant, worker, epoch and instance, so a lease a newer connection took is left alone.
  `Release` adds one to the worker's `worker_disconnects` row for why the connection ended (nothing for `NoDisconnect`: the older connection of a takeover, or one that ended before Welcome) and, under the same match, clears the holder and `valid_until` and writes `disconnected_since`, so a lease a newer connection took is left alone but the ended connection still counts.
  The renewal leaves out a removed worker's lease too, and returns every lease it did not renew with why (`LossTaken` or `LossRemoved`); `Sessions` tells that lease's connection.
  A worker that reconnects to the same instance before the instance saw its old stream close holds the newer lease, and the old stream learns at once that it lost it.
- **Moving the lease.**
  The newest connection wins: the instance that takes it raises the epoch, and an instance still holding the older epoch finds at its next renewal (at most 15 seconds later) that Postgres no longer renews its lease.
  That instance stops sending heartbeats on the old connection and watches it for 20 seconds (`TakeoverWatch`).
  The worker always closes its old connection before it opens a new one, so a connection that still sends a message in that time, and is still open at its end, belongs to a second process holding the worker's key: the instance counts a takeover (`takeovers` + 1 on the worker's row, `CountTakeover`) and logs, at error level, "Worker taken over" with the old connection's source address (`from`) and the newer one's (`new_from`, `new_instance`, `new_epoch`).
  Either way it then closes the old connection; one that ends by itself in the watch, as after a normal reconnect or when its messages were only waiting to be read, counts no takeover, and counts the disconnect of how it ended (`worker_closed` or `error`).
  One that sends nothing and stays open to the end of the watch broke unseen and counts `replaced`; the older connection of a takeover counts no disconnect.
- **Removal.**
  A row inserted in `worker_removals` notifies the channel `worker_removals` on commit.
  Every instance listens on it (`pkg/outbox.PostgresWaker`) and renews its leases at once; the renewal leaves out the removed worker, so the instance that holds its connection closes it within moments.
  The renewal every 15 seconds catches a lost notification.
  The worker's next connection, registration and certificate renewal are refused `worker_removed`.
  The notification carries no payload, so every instance renews all the leases it holds, one statement each; a removal is rare, and the renewal is the same statement each instance runs every 15 seconds anyway.
- **Disconnect reasons.**
  The control stream ends for `missed_heartbeats` (45 seconds without a message), `worker_closed` (the worker closed it), `shutdown` (the instance stops), `connection_max_age`, `worker_removed`, `stopped_reading` (the sender's queue is full), `replaced` (a newer connection of the worker took the lease and this one sent nothing more in the takeover watch: it broke unseen) or `error` (a failed receive or send).
  The older connection of a takeover counts no disconnect; every other ended connection counts one, whether or not the lease was still held.
  Once the instance sent Leave, the connection ends for the Leave's reason (`shutdown` or `connection_max_age`), whether the worker closes it or the leave grace runs out.
- **Check results.**
  After Welcome the worker sends a `CheckResults` message (readiness, first failed check, clock offset) whenever they change from what it last told the connection; the clock offset is set once it measured one, from Hello on when it measured one on an earlier connection.
  The server writes them to the worker's row (`Sessions.Report`), at the lease's epoch and instance, so one from a connection that lost the lease writes nothing; a failed write is logged and tried again at each heartbeat interval until it is stored, since the worker sends a report only once.
- **Intents.**
  Each connection past Welcome sends the worker its intents (`Sessions.Intents`, an `outbox` in the adapter), once it has handled the end of the worker's snapshot (see "Snapshot"): whenever the connection is woken and every heartbeat interval, it numbers the worker's unsent intents oldest first, in one transaction that locks the worker's lease row at the connection's epoch and instance (another instance, or an older epoch, numbers nothing), and lists every numbered intent above the highest it sent, starting from the higher of the saved "done up to" and the one Hello named: a Stop or a StopRun whatever the state of its attempts, a Run or a Claim only while its attempt still awaits its answer (a Run is never sent again for an attempt with an exit record, whatever lag the worker's "done up to" shows).
  It queues them in number order, each carrying the lease's epoch and the attempt (the deployment id), a Run also its start-by time and its recipe, a StopRun instead the run and the attempts it names, leaving 4 places of the stream's 32-message send queue to heartbeats and answers, and tries the rest again 100 ms later.
  Every transaction that writes an intent (a launch, a cancel, a dispatch's Claim, a schema Job's or a dependents drop's try, and a Stop that a snapshot's end, an unanswered Run or an overdue drop writes) notifies the channel `worker_intents` once it commits, naming the worker (`<tenant>/<worker>`); every instance listens on it (`pkg/outbox.PostgresWaker`, which carries no payload) and wakes every connection it holds (`Sessions.WakeAll`).
- **Snapshot.**
  After Welcome the worker sends, on every connection, one Progress with `snapshot` set for every attempt it holds (each of an attempt with a sealed exit record that execution-controller has not stored followed by that Exit), then SnapshotDone.
  The connection records the attempts the snapshot's Progress messages name, handles each message as any Progress or Exit, and sends no intent until SnapshotDone was handled.
  `workerreports.Service.SnapshotDone` then runs one transaction that holds the worker's lease row at the connection's epoch and instance (`WorkerIntentRepository.HoldLease`; a lease that moved on judges nothing and returns `ErrLeaseLost`, since the worker's newer connection sends its own snapshot) and locks the worker's attempts that it accepted (`deployed_at` set), that await their result (`starting`, `running`, `terminating`) and have no exit record (`DeploymentRepository.LockAcceptedOnWorker`).
  Each of them the snapshot does not list lost its Job while no worker watched it: `Deployment.LoseJob` records what the worker's `vanished` ending records, `Classify` makes it fail `infra job_missing` (stopped for an attempt asked to stop), the report and the end of the row free its Job capacity as an exit record's do, and a Stop intent of the attempt is written in the same transaction; the channel `worker_intents` is notified after the commit.
  An attempt the worker never accepted is left alone, since its Run is sent again.
  When the transaction fails for another reason, the connection closes (`error`), so the worker sends its snapshot again.
- **Progress, exit records, logs and files** (`service/workerreports`, `service/workerfiles`).
  A message names an attempt; one that is not an attempt of the worker of the connection (another tenant's, another worker's, or none execution-controller holds) changes nothing, and an exit record of one is answered stored.
  Progress saves the worker's "done up to" (it only rises; a snapshot's Progress also names the attempt as one the worker holds), records that the worker created or adopted the Job (`deployed_at`; execution-controller deletes no Job of the worker: the Job of an attempt asked to stop before then is stopped by the StopRun numbered after its Run), and, for the main container's start, moves a starting attempt to running and reports it `running`.
  An exit record is stored and decided in one transaction: what became of each file the recipe names (the parse cache staged records `parse_cache` `hydrated`, and absent, refused or failed records `degraded` with why), the "done up to" it carries (the record of a Run that got no Job), one more refusal of the worker for its rule when the record is `refused` (`worker_refusals`), its ending and digest, the facts it shows, the failure its result block names or else its last lines as the failure message, whether dbt found nothing to do, and the log's keys when the log was stored where the attempt's log goes; then `Classify`, the report (`succeeded`, `stopped` or `failed`) and the end of the row, which frees its Job capacity.
  After the commit the connection answers ExitStored.
  A record already stored, or of an attempt that already ended, is answered stored again.
  `Deliver` takes the attempt's log in chunks up to 128 MiB and stores it as the observer stores a log it reads: its text, the result block cut out, under `logs/task-executions/<project>/<schema>/<table>/<deployment id>.log`, and the block under `run-results/…/<deployment id>.json`, answering the log's location.
  `Deliver` of kind `output` (the recipe's id of the file on the first chunk) writes an output of the attempt as its chunks arrive (`service/workerfiles`, `ports.FileStore`, a streamed upload aborted when the call breaks), up to 1 GiB, to the place its Run intent keeps for it, answering that place.
  The chunks before the first that carries data carry the stamps the worker made of the output (`FileStamp`: one with no member for a plain file, one per member for an archive; at most `workerprotocol.StampChunkBytes` of names and stamps in each), so every stamp arrives before any member is stored; a delivery whose stamps take more than `workerprotocol.MaxStampBytes` (16 MiB), that sends a value that is no stamp (`workerprotocol.IsStamp`: 64 lowercase hex characters), or that sends a stamp after a byte of the file, is refused; each stamp is kept beside its object as the object's metadata `continuo-stamp` (`adapters/s3.FileStore`), written with the object and replaced with it, so a stamp always belongs to the bytes beside it and goes when they are written again or deleted; execution-controller cannot make or check a stamp, since only the worker holds the key; a member or a file the worker named no stamp for is stored with none.
  An output whose place is a folder (`workerconn.FilePlace.Folder`, `"folder": true` in `worker_intents.files`, a location that ends in `/`: a compile's `compiled-code`) is a tar archive whose members are stored each as an object of its own in that folder, under the member's name, up to 16 of one archive at once and each at most 64 MiB (`FileStore.WriteFolder`); a member is read only once a writer and its size of a 64 MiB budget, which every archive being stored shares, are free, so concurrent compiles hold at most 64 MiB of members in memory together.
  A member that is no regular file or whose name is no plain file name, an archive that cannot be read as one, an archive whose last member is followed by no end markers (the two zero blocks that end a tar archive), and data other than zero padding after the end markers refuse the output, and the members stored before it stay; a delivery that breaks while it is read is answered `UNAVAILABLE`, so the worker delivers it again.
  A file of another kind, a larger one, one of an attempt that is not the worker's, or an output the Run's recipe does not name or names as an input is refused with a message, and a store that fails is `UNAVAILABLE`.
  A refusal of `Deliver` or of `Fetch` is at most 4 KiB, then `...`, of valid UTF-8, cut at a character, so it always fits in a message, whatever it quotes; a refusal or log line the worker port writes itself quotes a name the worker sent by its first 128 bytes, and a refusal or error it logs from `service/workerfiles` is cut the same way as a refusal.
  `Fetch` serves the worker an input of one of its attempts by the recipe's id: a header (refused, for another worker's attempt, a file the recipe does not name or an output; absent, when no object is stored at its place; unchanged, when the object's version, its entity tag, is the one the worker names as the copy it keeps; else its version and size), which carries the stamp kept beside the object (its metadata `continuo-stamp`, empty when it has none), unchanged included, then its bytes in chunks of 1 MiB; a store that fails is `UNAVAILABLE`, and so is an object stored again, or given another stamp, between reading its version and opening it (`workerfiles.Service.Open`), so the worker never keeps a file under an older version or checks it against another's stamp, and asks again.
  A connection that lost the worker's lease takes no progress or record: the worker sends them again on its newer connection.
- **Logging.**
  It logs each registration, connection (tenant, worker, source address, instance, epoch, version, Job capacity, readiness), refusal, check results, certificate renewal, Leave, lost lease, takeover and disconnection; every line of a connection names its source address (`from`), when it opens and when it closes.

### The worker's attempts

execution-controller hands every Job it launches to the tenant's worker: a deployment of every mode (`model.WorkerModes`), an attempt of a task whenever `model.GoesToWorker` says so ("What it runs" in `components/worker.md` lists the attempts the worker runs).
Its own Job path (`Dispatcher.dispatchOne`, `CreateQueryJob`) takes no attempt a dispatch writes: the dispatch handler records an attempt of a node type no Job runs (`unknown-external`, or a type the `node_type` vocabulary does not declare) as failed `invalid_node_type` at once (`model.DispatchProblem`), so it never reaches the dispatcher, and execution-controller creates no Job itself.
Its Job watch and observer follow only the Jobs labelled `app=dbt-job` and not `continuo.dev/worker`, which an install upgraded from an earlier version may still hold.
The launch writes no Kubernetes call and waits for no worker, so it commits whether or not the worker is connected:

1. **Assignment** (`Dispatcher.assignToWorker`, in the launch's transaction, under the row's lock).
   The tenant's worker is its worker that is not removed, the one whose lease is held first, then the one connected last; a tenant with none is a creation failure tried again with the growing wait, failing `infra create_failed` once its tries are spent.
   The recipe comes from the Job code (`adapters/k8s.Deployer.TaskRecipe`): the pod `Deploy` would create (labels; the `continuo-dbt-setup` init container of a seed load that runs continuo-dbt and the `dependents-check` init container of a seed load with a dependents check; the `dbt-job` container, its command for the operation, environment, folders and profile) without the `hydrate-parse-cache` init container: in its place the recipe names the parse cache of the project's image as an optional input (`recipe.File`, id `parse-cache`, `model.ParseCacheInput`: the file name of the project's resolved partial-parse path, `partial_parse.msgpack`, in the `parse-cache` scratch folder, the dbt container's target folder, cache key `parse-cache/<project>/<image>`, stamp name `<project>/parse-cache/<image>/partial_parse.msgpack` of no release, `artifacts.ParseCacheProdStampName`, the name the compile leg's `parse-cache-prod` output is stamped under), which the worker stages once its stamp matches (see `components/worker.md`, "Staging"), so the pod holds no storage keys, and only the plan (`workerconn.RunPlan`) keeps where it is stored (`artifacts.ParseCacheProdURI`); with no `S3_BUCKET` the recipe names none and dbt parses the project in full; for a Python node its one `python-job` container (`buildPythonPodSpec`, see "Kubernetes API"); an environment value the pod reads from one key of a Secret (a python-csv node's `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, from the Job storage Secret) becomes a secret key of the recipe (`recipe.Container.SecretKeys`: the variable's name, the Secret's name and the key's name, never the value), which the worker writes into the Job as a `secretKeyRef` after the plain values, so Kubernetes hands the value to the container and neither execution-controller nor the worker reads it, and a plain value after one read from a Secret key, a value read from an optional key, from a ConfigMap or from anything else is a fault of the Job code (`errNotARecipe`, permanent); the recipe's one storage address is a python-csv node's `S3_ENDPOINT_URL`, the store it reads its own CSV source from; a recipe names no pull policy (the worker pulls an image only when the node lacks it, the same image for an image named by digest), so `VALIDATION_IMAGE_PULL_POLICY`, which sets the pull policy in the pod the Job code builds, reaches no Job the worker creates; `pkg/recipe/testdata` holds the golden recipe and execution-controller's Job of each kind of task ("What it runs" in `components/worker.md` names them), which `TestTheRecipeOfEachDbtTaskIsItsGoldenRecipe`, `TestTheRecipeOfEachPythonKindIsItsGoldenRecipe` and the worker's `TestTheJobOfEachGoldenRecipeIsExecutionControllersJob` compare; a dispatch the Job code refuses for good (a Python node's operation other than run or build, a Python node with no image, a `secret_ref` on a node type that allows none) fails as a Job Kubernetes would refuse, before any recipe (`invalid` / `malformed_dispatch`).
   The row moves to starting with `worker_id` and `start_by` (now plus `JOB_START_TIMEOUT_SECONDS`; it travels with the Run, the worker refuses a Run that reaches it later (`start_by_passed`, read as `worker_offline`), and execution-controller fails a Run no worker answers 30 seconds after it, see Failing an unanswered Run), its Run intent is written with no number, with where execution-controller keeps each file its recipe names (`worker_intents.files`; a plan whose recipe names a file with no place, or a place no file, fails the attempt as permanent), and the channel `worker_intents` is notified after the commit.
2. **Sending.**
   The instance that holds the worker's lease numbers and sends the intent (see "Worker port", Intents).
3. **Settling.**
   The worker's progress reports `running`; its exit record is turned into the facts the observer records (`model.ExitRecord.Facts`): every container's end, the parse cache's state from the record's files (the `parse-cache` input `staged` sets `parse_cache` `hydrated`; `absent` sets `degraded` with `no parse cache is stored for this image`; `refused`, a parse cache that does not match its stamp, and `failed` set `degraded` with the file's detail), and the failure reason its ending word stands for.
   A word the observer would decide outright is the reason, with the worker's own sentence (the record's platform text) as its message, never the `ContainerStatusUnknown` text Kubernetes writes on a container that never started once its Job is deleted (`image_pull_failed` → `image_pull`, `invalid_image`, `missing_config`, `image_user`, `create_failed` → `create_container`, `start_timeout`, `launch_failed` → `create_failed`, `name_taken` → `job_name_collision`, `refused` → `recipe_refused` (with `recipe_unsupported`, `image_without_digest`, `image_not_allowed`, `deadline_over_cap`, `folder_refused` or `stamp_mismatch`, the last a required input the worker refused because it does not match its stamp, though its Job ran its stage-in step) unless its refusal is `run_fenced`, `start_by_passed` (→ `worker_offline`) or `clock_off` (→ `worker_not_ready`, the worker's clock was more than 10 seconds off), `vanished` → `job_missing` and `unknown_attempt` → `attempt_lost` unless a stop was asked for); a word the observer reads off Kubernetes' words (`out_of_memory` → `oom_killed`, `evicted`, `deadline_exceeded`, `node_lost`) is read by `Classify` as those words are; `none` and `killed_by_signal` leave the reason to the exit code.
   A word execution-controller does not know is logged and leaves the reason to the exit code.
   A required input the worker's stage-in step did not stage fails the attempt at that step, its message naming each such input and why (a validation's node file that is not stored gives `candidate_object_missing: …`, saying to release the project again), and an output the worker did not store fails an attempt whose containers all succeeded at the worker's `stage-out` step, which is then its failed container, its message naming each such output and why.
   A main container that failed naming a full refresh, seed load macro or `seed_load_refused` reason on its termination message (continuo-dbt's refusal, the container's `message`) gives the attempt that reason, as the observer reads it, kept only for an attempt whose dispatch runs that step (`Deployment.Observe`).
   What the containers printed comes next (`workerreports.Service.printedFacts`): the failure the main container's result block names (a Python harness's `image_contract_mismatch` is the attempt's reason, `invalid`, never retried), else its last lines, as the message; and what the seed's dependents check found, from the result block the `dependents-check` init container's end carries (`model.ReadDependentsCheck`, which the observer uses on that container's log too), its reason and message winning when it stopped the load in `check` mode (`unowned_dependents`, `engine_mismatch`), its findings riding the report as `dependents_check`.
   A late-binding seed load the record shows succeeded, whose `check`-mode dependents check names `acknowledged` objects (`model.Deployment.DependentsDropDue`), has those objects dropped by a dependents drop the same worker runs: the storing transaction records the load's record, writes the drop's try and its Run intent (`workerjobs.Service.Drop`) and holds the load's report back; the drop's exit record records what it did to each object on the load (`Deployment.RecordDrops`) and settles it, every object `failed` with why when the drop names no object or could not be written, and a drop unanswered 55 seconds after it was written leaves every object `failed` (`SettleOverdueDrops`).
   The worker port stores each exit record in a goroutine of its own (`adapters/workergrpc`, `exits`), so a slow database keeps no heartbeat or other report of the worker's connection waiting; a record the worker sends again while its attempt's record is being stored is skipped, and once the stream ends an answer is dropped, the worker sending the record again on its next connection.
   The record also decides whether a stop ended the attempt (`AttemptFacts.WorkerStop`, stored as `worker_stop` in `facts`), since the worker sees its own stop and the attempt's own end in order in its own cluster and no clocks of two machines are compared: the ending `stopped`, `refused` with `run_fenced`, or, when a stop was asked for, `vanished`, `unknown_attempt` or `refused` with `start_by_passed` or `clock_off` set `stopped`, and the attempt ends stopped; any other ending sets `own_end`, and the attempt keeps its own success or failure even when execution-controller asked for the stop before the container's end by its own clock.
   An attempt on a Job execution-controller created itself is judged against the stop by the two times (`failedBeforeStop`).
4. **Stopping.**
   A cancel stops each attempt of the run on the worker with no Kubernetes call (`RunCancelledHandler.stopOnWorker`).
   A Run that has no number is withdrawn (`withdrawn_because` `run_cancelled`), and the attempt ends `stopped` and is reported at once, since no Job of it can exist.
   Every other attempt of the run on the worker moves to `terminating` (one already terminating stays so) and is named in the one StopRun the transaction writes for its worker (`AddStopRun`, with no number); the channel `worker_intents` is notified after the commit.
   The worker deletes the run's Jobs, waits until no pod of them can run, and answers each named attempt with its exit record, which settles it as in Settling.
   An attempt the cancel names that has no row and of which execution-controller's own cluster shows nothing is, when the tenant has a worker, rebuilt `terminating` on that worker (`model.NewStoppingOnWorker`: the stop requested, no start-by time) and named in the StopRun, so it is reported `stopped` only once the worker answers, never by the offline settle.
   The Stop intent a snapshot's end writes for an attempt whose Job the worker lost makes the worker delete a Job of the attempt that exists after all, and wait until its pods are gone, before it acts on the retry's Run; the exit record it then sends is answered stored and changes nothing, since the attempt already ended.
5. **Claiming.**
   A repeated dispatch of an acknowledged attempt with no record writes a record of it waiting for the worker (`model.NewClaimedDeployment`: `starting`, assigned to the tenant's worker, no start-by time) and a Claim intent in the transaction that handles the dispatch (see "On `task.dispatch:v1`").
   The worker's Progress (the Job it holds, accepted) and exit record settle the attempt as any attempt's; an exit record with the ending `unknown_attempt` ends it `infra attempt_lost`.
6. **Settling the stops of an offline worker.**
   Every 30 seconds (`offline_stops_settler`, `workerreports.Service.SettleStopsOfOfflineWorkers`) one transaction locks (`DeploymentRepository.LockStopsOfOfflineWorkers`, `FOR UPDATE SKIP LOCKED`) each `terminating` attempt of a worker that has a start-by time and no exit record and whose worker has no working connection (no lease holder, or `valid_until` passed).
   One whose start-by time plus the deadline its Run's recipe gave its Job (the start timeout plus the task's timeout, read from its Run intent) and 30 seconds (`workerprotocol.PodStopGrace`, the termination grace period the worker sets on every Job pod) lies in the past (`Deployment.NoPodRunsAfter`) can run no pod, since Kubernetes enforces the Job's deadline in the worker's cluster: it ends `stopped`, its `task.status.updated:v1` report carries the error message `worker offline since <RFC3339 time>` (the worker's `disconnected_since`, else its `valid_until`), its Job capacity is freed and it counts as stopped.
   The worker's exit record, should it come later, is answered stored and changes nothing.
   An attempt whose Run intent's recipe cannot be read is logged and not settled this way, since the deadline of its Job is unknown.
   The same pass finds each release check leg's node and each schema Job's or dependents drop's try (`starting` or `running`, `model.Mode.SettledWhileOffline`) of an offline worker past the same moment, and fails each, in a transaction of its own that locks it again only while it still awaits its exit record and its worker is still offline (`LockOfflineTry`), as `worker offline since <RFC3339 time>`, decided as any failed try (a schema Job tries again, a dependents drop marks its objects failed); a try that cannot be decided is logged and left for the next pass.
7. **Failing an unanswered Run.**
   Every 5 seconds (`unanswered_runs_settler`, `workerreports.Service.FailUnansweredRuns`, `model.UnansweredRunCheckInterval`) each attempt handed to a worker is failed in a transaction of its own that locks it with its Run intent (`DeploymentRepository.LockUnansweredRun`, `FOR UPDATE SKIP LOCKED`), so no instance numbers the Run meanwhile, when the worker has not answered its Run (`starting`, no `deployed_at`, no exit record) once 30 seconds (`workerprotocol.UnansweredRunMargin`) have passed since its start-by time, by the database's clock.
   Every attempt of a pass is judged at the database's time when the pass began: one that became due only during the pass waits for the next, and one that cannot be failed is logged and left for the next pass without holding up the others.
   A release check leg's node is judged the same way (`model.UnansweredRunModes`) and fails, settling its leg (`workerreports.Service.settleLeg`); a schema Job's try is judged the same way and decided as any failed try, tried again and reported to nobody; a dependents drop's unanswered Run is left out, since its seed load's 55-second overdue check (`SettleOverdueDrops`) alone ends it.
   The margin covers a Run that reaches the worker just before its start-by time and a worker clock up to 10 seconds off (the worker refuses every Run with `clock_off` beyond that, apart from a Run sent again for an attempt it follows or sealed, which starts no Job), so the worker never starts a Job execution-controller has given up on.
   `model.UnansweredRun.Judge` decides the reason from the worker's lease row: `control_plane_unavailable` when continuo's control plane kept the Run from the worker (the judgement came more than 30 seconds, six checks, after the Run was due, `model.UnansweredRunJudgedLate`, so execution-controller or Postgres was down then; an instance holds the worker's lease without having renewed it in time, and the lease ran out no more than `model.ReconnectWithin` (105 seconds: the silence limit and the worker's longest reconnect wait) ago, so the instance stopped without closing the connection and the worker may still be connecting to another; or the worker's connection has been open since before the start-by time and the Run has no number, so no instance sent it while it could), otherwise `worker_offline`, the fault being on the worker's side, with the message `worker offline since <RFC3339 time>` (`disconnected_since`, else `valid_until`, else the judgement for a worker that never connected), `the worker's connection opened at <connected_since>, after the Run's start-by time <start_by>`, or, for a connected worker that did not answer the Run sent to it, `the worker, connected since <connected_since>, did not answer the Run sent to it`.
   A `control_plane_unavailable` message reads `continuo could not deliver the Run in time; it runs again (…)`, naming which of the three it was.
   In the same transaction a Run with no number is withdrawn (`withdrawn_because` `worker_offline` or `control_plane_unavailable`, `model.WithdrawalReasonOf`), so it is never sent, and a Run with a number, which may have reached the worker and made it create the Job before its answer was lost, gets a Stop of the attempt (the channel `worker_intents` is notified after the commit).
   The worker acts on intents in number order, so it deletes that Job, and waits until no pod of it can run, before it acts on the Run of the retry, which is written later and numbered after the Stop.
   The attempt is reported failed (`infra`), which `run-controller` retries, `control_plane_unavailable` without using the task's retry budget, and its Job capacity is freed.

8. **A release check leg's node.**
   Each node of a validation, seed-build or compile leg goes to the tenant's worker in the launch's transaction (`Dispatcher.dispatchLeg`), its recipe from `LegRecipe` (see "Kubernetes API") and where each of its files is kept in its Run intent, with a start-by time `JOB_START_TIMEOUT_SECONDS` away; a tenant with no registered worker leaves the node `pending` with the growing wait and fails it once its tries are spent, and a request the recipe builder refuses for good fails the node at once (`FailLegBeforeStart`), settling its leg (`validation.SettleLegNodeTerminal`).
   Its exit record is decided as any attempt's (`model.ExitRecord.Facts`), then settles the node, `ok` when it succeeded and `failed` otherwise, with the keys of its log and result block and, for a compile, the first container that failed, and settles its leg in the same transaction (`workerreports.Service.settleLeg`, `outcomes.Recorder`); nothing is reported to `run-controller`.
   A required input the worker's stage-in step did not stage, or an output the worker did not store, fails the node as it fails any attempt (see Settling).
   A seed build's dependents check findings, printed by its `dependents-check` init container, are read from that container's end in the record and travel on `seed.build.completed:v1`.
   An unanswered Run (`FailUnansweredRuns`), a Job the worker's snapshot leaves out, and a worker that stays offline until no pod of the node can run (`SettleStopsOfOfflineWorkers`) fail the node and settle its leg the same way.
   A leg's node whose Job execution-controller created itself (a row with no `worker_id`) is followed by the observer and settled through `outcomes.Recorder`.

9. **A schema Job's or a dependents drop's try** (`service/workerjobs`, `model.WorkerJobModes`).
   Each try is a deployment of its own with a Job name of its own (see `WorkerJobRecipe` in "Kubernetes API"), so the worker never adopts an earlier try's Job, and it is written and handed to the tenant's worker in the transaction that decides it: a validation or seed-build request's schema create (`workerjobs.Service.CreateSchema`, `job_params.gates` naming the leg whose rows wait for it), a teardown's schema drop (`DropSchema`), a seed load's dependents drop (`Drop`, `job_params.drop_for`, see "Dependents check"), and a later try once the dispatcher claimed it (`Launch`).
   A tenant with no registered worker, and a try whose recipe cannot be written, count as a failed try; a recipe refused for good (`events.ErrPermanent`: no validation image or warehouse Secret, a schema that is no candidate schema) leaves no try to follow.
   A schema Job's try is settled by its exit record, a Job the worker's snapshot leaves out, an unanswered Run (`FailUnansweredRuns`) or a worker that stays offline (`SettleStopsOfOfflineWorkers`) (`workerjobs.Service.Settle`), reporting nothing to `run-controller`: a created schema opens its leg's gate (`validation.OpenSchemaGate`), and a failed try is followed by the next one, which waits `pending` until it is due and the dispatcher claims it; a dependents drop's try settles its seed load instead (see "Dependents check").
   A create is tried three times, 5 then 10 seconds apart; when the third fails, or its recipe is refused for good, every row of the leg ends `skipped` with the try's message, and the leg's result, after a validation leg's per-node rows, says `candidate_schema_not_created` with the message as `error_detail` (`validation.FailSchemaGate`).
   A drop is tried six times, a minute apart at first and each wait twice the last; when the sixth fails it is logged at error level, and the schema stays in the warehouse.
   A teardown hands the drop to the worker of the tenant whose rows used the schema (`DeploymentRepository.CandidateSchemaTenant`), unless a drop of that schema already waits or runs, which it checks and writes under the schema's transaction-scoped advisory lock (`DeploymentRepository.LockSchemaDrop`), so two teardowns at once write one drop; a release check of which this install holds no row that used a candidate schema drops nothing, and a teardown message whose drop cannot be written is delivered again.
   A schema Job's or a dependents drop's log is not kept: `Deliver` answers it with no location, since its exit record carries its last lines and its result block.

The observer and the admission reconciler leave every attempt assigned to a worker alone, one asked to stop included, and delete no Job of the worker: the resync lists only attempts with no `worker_id` (`ObservedDeployments.ListObservedJobNames`), and a name whose deployment runs on the worker is skipped (`GetByJobName` returns a deployed row of the name first, else the worker's).
The run's read of its Jobs (`watch.ObserveRun`) selects `run-id=<run>,!continuo.dev/worker`, and the live read of one Job (`watch.ObserveLive`) leaves out a Job and pods labelled `continuo.dev/worker`, so neither a cancel nor a dispatch handled without a record reads, adopts or deletes a Job of the worker; the worker stops its own Jobs through the StopRun.

### Internal port (gRPC, port 50058)

execution-controller's second gRPC server, `execution.v1.WorkerQuery` (`execution-controller/proto/execution/v1`), on `INTERNAL_GRPC_PORT` (default 50058; a value that is no port from 1 to 65535 stops the component at startup).
It is plain text inside the cluster, with explicit keepalive (ping after 2 minutes idle, 20-second timeout, clients may ping every 30 seconds) and a 4 MiB message limit (`adapters/internalgrpc`).
The chart sets the port from `execution.internalGrpcPort` (a value equal to `worker.port` or `metrics.port` fails the render), injected on execution-controller's pod beside the worker port, opens it on the pod and the Service as `internal`, gives the ui its address as `EXECUTION_CONTROLLER_GRPC_ADDR`, and admits only the ui to it with a NetworkPolicy; no worker reaches it.

- **`ListWorkers`** answers the connection of every worker that is not removed, from the database (`repository.WorkerStatusReader`), ordered by tenant and worker: connected (a holder and a lease still valid by the database's clock), connected and disconnected since, source address, version, clock offset (with whether it is known), the instance holding the connection, readiness and failed check, takeovers and `renewed_at`, with the database's time it was read at.
  Every instance answers the same.
  A failed read is `UNAVAILABLE`.

The ui reads it for its workers page (`GET /api/workers`).
It runs in a plain goroutine registered with the liveness registry as `internal_port`, so a port that stops serving on its own fails liveness, and its shutdown handler stops it, letting calls in flight finish until the shutdown deadline.

### Graceful shutdown

On SIGTERM/SIGINT the lifecycle manager runs an ordered sequence whose total duration is bounded by `SHUTDOWN_GRACE` (default 15s) for handlers that honor their context — a `Close()`-style handler that ignores `ctx` is not itself bounded by it: (1) stop intake by cancelling the root context so the 9 stream consumers, the outbox processor, the deploy dispatcher, the observer, the admission reconciler and the cancelled-runs sweeper stop reading new work and unwind their in-flight handler or batch — the handler's next database call fails against the cancelled context, its transaction rolls back, and the message is left un-ACKed for redelivery; the observer shuts its work queue down and waits for its workers, and the Job watch's informers stop with the context; (2) drain — wait on a WaitGroup for those tracked goroutines to return, capped at half the grace period; (3) close infra — run the registered shutdown handlers (health HTTP server, Postgres, Redis) against a fresh live context with its own deadline fixed at the moment `Shutdown` starts, while step 2 is capped independently at half the grace budget; together they leave infra teardown at least the other half of the budget, live, derived from `context.Background()`, never the just-cancelled root context.
The handlers run in the reverse order of their registration, so the internal port stops first, and the worker port's handler runs before the Postgres pool closes: it sends Leave to every control stream spread over its window, waits for the streams to end, each releasing its worker's lease, and stops the server; the worker lease renewal, a tracked goroutine, has already stopped in step 1.
`main` blocks on the lifecycle completion channel, so there is no fixed sleep.
The health server itself is not a tracked goroutine: it blocks in `ListenAndServe` until its own shutdown handler calls `Shutdown` in step 3, so tracking it would deadlock the drain against the very step that stops it.

### Metrics endpoint

`execution-controller` serves Prometheus metrics at `GET /metrics` on `METRICS_PORT` (default `9464`), a listener of its own that is bound during startup; the component refuses to start when the port is taken.
It emits `continuo_consumer_handler_duration_seconds`, `continuo_consumer_dead_letters_total`, `continuo_consumer_infra_pauses_total`, `continuo_consumer_lag` and `continuo_consumer_pending` for every consumer group it runs; `continuo_outbox_published_total`, `continuo_outbox_publish_failures_total`, `continuo_outbox_backlog`, `continuo_outbox_oldest_open_age_seconds` and `continuo_outbox_dead_letters` for `execution_outbox`; `go_sql_*` for its Postgres pool; and `continuo_attempts_awaiting_pod_stop`, the number of attempts the observer has seen wait more than 15 minutes for a pod to stop; `continuo_attempts_stopped_total`, the attempts reported `stopped` because their run was cancelled, each counted once the transaction that reported it has committed; and `continuo_fenced_jobs_deleted_total` (label `reason`: `fenced_run` or `ended_undeployed`), the Jobs the observer deleted because no row deploys them — plus the Go runtime and process collectors.
It also exports each worker's connection, read from the database at each scrape (`adapters/metrics.WorkerCollector`, a 5-second budget), so every instance exports the same values and a worker whose connection no instance holds shows as `0` on every one of them (a removed worker exports none): `continuo_worker_connected`, `continuo_worker_disconnects_total` (label `reason`, every reason exported, at 0 before its first), `continuo_worker_offline_seconds` (a histogram over `OfflineSpellBounds`), `continuo_worker_lease_age_seconds` (since `renewed_at`), `continuo_worker_takeovers_total`, `continuo_worker_clock_offset_seconds` (absent until the worker reports one) and `continuo_worker_refused_attempts_total` (label `rule`, every `worker_refusal` word exported, at 0 before its first refused Run), each labelled `tenant` and `worker`; a failed read leaves them out of the scrape and keeps the rest.
Every series also carries `component=<name>`.
Lag, pending and backlog are read at scrape time with a 2-second budget.
See `docs/arch/metrics.md` for the series, labels and chart values.

## Outbound Interfaces

### Redis producers (via outbox)

Every business decision writes one or more `execution_outbox` rows inside the same transaction as its triggering write; `pkg/outbox.Processor` then drains those rows via `OutboxPublisher`, which renders and XADDs each row — no Job-creation or Job-observation logic lives in the publisher.
The XADD goes to the prefixed key (`continuo:<stream>`) with `NOMKSTREAM`: it never creates the stream, and while the stream is missing (before `streams-init` has run, or after Redis lost its data) the publish fails with `stream <key> does not exist; the streams-init step creates it` and the outbox retries the row, dead-lettering it `transient_exhausted` after its 13 attempts (about 24 minutes).

| Stream | Trigger |
|---|---|
| `task.status.updated:v1` | One report per change of a production attempt, written by `service/reports` in the transaction that records the change and kept as the deployment's `last_report`: `queued` when the dispatch handler accepts the attempt (or rebuilds its record from its Job); `running` when the attempt's main container starts (the worker's Progress, or, on execution-controller's own Job path, the observer's first sight of it); `succeeded` or `failed`, with the failure's reason and class, once every pod of the attempt is finished or gone, or at once for an attempt that cannot run (a dispatch the handler refuses, `attempt_lost`, or a Job that could not be created); `stopped` for an attempt of a fenced run that did not end on its own first — at once for one with neither a Job nor an unfinished pod (the fence, a fenced dispatch or the launch), otherwise once every pod of it is finished or gone. The latest report is written again, unchanged, in answer to each repeated dispatch of the attempt and to each cancel that names it. Candidate modes, which carry no real task, are never reported here |
| `validation.result:v1` (`kind=complete`) | Per-release validation decision; emitted exactly once when every `mode=validation` node for a release is terminal, under the per-release aggregate gate. Payload is the decision only: `kind` (`"complete"`), `release_id`, `candidate_schema` (for teardown), `aggregate_status` (`ok` iff every node is `ok`, else `failed`), derived from the stored per-node outcomes directly, not from stream delivery order; when the candidate schema could not be created, `candidate_schema_not_created` (`true`) and `error_detail` (the schema Job's message) too |
| `validation.result:v1` (`kind=node`) | Per-node validation projection; emitted as each node settles, so `release-controller` can render per-node validation results live. One emit for the settled node itself, plus one for every downstream node the settle's failure propagation skips (status `"skipped"`, no URIs, no `duration_ms`). The settled node's row carries `duration_ms`: the whole milliseconds from the creation of the node's Job (`deployed_at`) to its recorded outcome (`outcome_at`), absent for a node that never started and for one whose outcome is stamped before its start. Each is an idempotent last-write projection keyed by `node_id` with its own generated `aggregate_id` |
| `seed.build.completed:v1` | Per-release seed-build aggregate; emitted exactly once when every `mode=seed_build` node for a release is terminal. Payload: `release_id`, `status` (`ok`/`failed`), `per_node` (each entry: `node_id`, `status`, optional `dbt_log_uri`, optional `run_results_uri`, optional `duration_ms`: the whole milliseconds from the creation of the node's Job to its recorded outcome, absent for a node that never started, optional `dependents_check`: the findings of the seed's report-mode dependents check, present only for a seed whose pod ran one), `candidate_schema`; when the candidate schema could not be created, `candidate_schema_not_created` (`true`) and `error_detail` (the schema Job's message) |
| `compile.completed:v1` | Compile aggregate; emitted exactly once when the compile node settles. Payload: `release_id`, `status` (`ok`/`failed`), `per_node` (each entry: `node_id`, `status`, optional `dbt_log_uri`, optional `run_results_uri`, optional `failed_container`, optional `duration_ms`: the whole milliseconds from the creation of the compile Job to its recorded outcome, absent for a node that never started), `candidate_schema` |
| `outbox.dead_letter:v1` | Written by `pkg/outbox.Processor` when a row has used its 13 publish attempts or fails permanently; an operational dead-letter queue, not a domain event |

A report row stores the tenant of its deployment beside its payload, the bare `pkg/events.TaskStatusReport` (`execution-controller/serialization.ReportFromDomain`), with aggregate `task` and the task id, so the reports of one task publish in the order they were written.
The tenant is the dispatch's, so every report of an attempt, a `stopped` one included, repeats the tenant of the dispatch it answers; a `stopped` report of an attempt this component never received a dispatch of carries the tenant of the `run.cancelled:v1` that named it.
A leg result row (`validation.result:v1` of either kind, `seed.build.completed:v1`, `compile.completed:v1`) stores its body beside the tenant of the leg's deployments the same way (see "Release check legs carry their tenant").
The publisher renders the entry when it publishes the row, as the shared event envelope — `event_id` (the outbox row's id), `tenant_id` (the row's tenant), `occurred_at` (the row's `created_at`), `producer` (`execution-controller`), `schema_version` (1) — beside a JSON `payload` of `run_id`, `task_id`, `attempt`, `job_name`, `status` (a value of the `attempt_status` vocabulary: `queued`, `running`, `succeeded`, `failed` or `stopped`; `model.Report` carries it as the contract's `AttemptStatus`) and every fact known of the attempt so far: `queued_at` (when the deployment row was created), `started_at` and `finished_at` (the main container's), `execution_seconds` (between the two), `exit_code`, `failure_reason` with the `failure_class` it is filed under (a failed report only), `error_message` (a failed report only), `log_s3_key`, `run_results_uri`, `parse_cache`, `parse_cache_reason` and `dependents_check` (the findings of a seed attempt's dependents check, with the `drops` of a late-binding load whose operator acknowledged objects, omitted when the attempt ran none; see "Dependents check"); an unknown fact is omitted.
A report is cumulative, so the final report holds the queue and start times even when the reports before it were lost.
The wire shapes are pinned by `pkg/events/testdata/task_status_updated_*.json`.

`operation` (the dbt verb the Job runs, e.g. `test`, `build`) and `secret_ref` are read from the deployment's durable `job_params`, never from Job metadata: each attempt's dispatch carries them from the run's release, and the `DeployTask` built from it keeps them on the row, so a retried `dbt test` stays a test and a `python-api` attempt keeps its Secret whichever attempt it is.

### Command resolution (`dbt-commands.yaml`)

Container commands for production runs, seed-build, compile Jobs, and the compile leg's parse-export/rehearsal containers are resolved through the `ports.CommandResolver` port rather than a hardcoded dbt invocation.
`adapters/commandcfg.Resolver` implements the port by loading an optional `dbt-commands.yaml` file at the path given by the `DBT_COMMANDS_CONFIG_PATH` environment variable.
The file covers eight **required** operations — `run`, `seed`, `snapshot`, `seed_build`, `test`, `build`, `compile`, `parse` — plus two **optional** operations: `full_refresh`, which rebuilds a dbt model from scratch, and `seed_full_refresh`, which rebuilds a dbt seed from scratch.
When a file is present, the `default` block is required and must define all eight required keys, and every `projects.<name>` override must define all eight too; a project never falls through to `default` or a built-in for a missing required key.
An incomplete or missing required key is a fatal boot error; `full_refresh` and `seed_full_refresh` are excluded from this completeness check (see below).
With no file, the built-in complete plain-dbt default is used for every project:

| Operation | Built-in command |
|---|---|
| `run` | `dbt run --select <node>` |
| `seed` | `dbt seed --select <node>` — the plain seed load every run that loads a seed with `operation=run` uses (cron and manual runs and the promote-seed run alike); what it does to the table depends on the warehouse and the seed's `+full_refresh` (see "Full refresh, seed loads, and dependent views") |
| `snapshot` | `dbt snapshot --select <node>` |
| `seed_build` | `dbt seed --select <node>` (schema routing relies on the `DBT_TARGET_SCHEMA` env var contract; non-destructive — the candidate schema is always fresh) |
| `test` | `dbt test --select <node>` |
| `build` | `dbt build --select <node>` — materializes and tests the node in one invocation |
| `full_refresh` | `dbt run --full-refresh --select <node>` — rebuilds a `dbt-model` from scratch; optional, resolved for a task whose operation is `full_refresh`: an operator's single-node full refresh, or the rebuild of a Trino materialized view below a reloaded seed |
| `seed_full_refresh` | `dbt seed --full-refresh --select <node>` — rebuilds a `dbt-seed` from scratch; optional, resolved for a seed task whose operation is `full_refresh`: an operator's single-node full refresh, or the load of a seed whose columns changed while it leaves `+full_refresh` unset; a distinct key from the plain `seed` |
| `compile` | `dbt compile --profiles-dir /project`, with `manifest_path` `/project/target/manifest.json`, whose directory is the project's target directory |
| `parse` | `dbt parse` — the parse-export/rehearsal leg the compile Job runs twice per context, in its `parse-<ctx>` and `parse-<ctx>-rehearsal` init containers; takes no placeholders |

`run`, `seed`, and `snapshot` are selected by the node's `node_type` when the query's `operation` is empty (the default).
`test` and `build` are selected by `operation` directly — `CommandResolver.NodeCommand(projectName, operation, nodeType, node)` resolves the `test`/`build` template regardless of `node_type` once `operation` requests it.
`parse` is selected only by the compile Job's parse-export initContainers, via `CommandResolver.ParseCommand(projectName)`.
`NodeCommand` fails every operation on an `unknown-external` node with `events.ErrPermanent`: no template runs it.

`operation=full_refresh` resolves differently by `node_type`: a `dbt-model` resolves the governing block's `full_refresh` key; a `dbt-seed` resolves the governing block's `seed_full_refresh` key — a separate, optional key from the plain `seed` key.
Any other node type (`dbt-snapshot`, `dbt-test`, a python node) is rejected: `NodeCommand` returns an error wrapping `pkg/events.ErrPermanent`, so the dispatcher fails the attempt as `invalid` / `malformed_dispatch` without another creation try, and `run-controller` does not retry an `invalid` failure — defense in depth behind `run-controller`'s own rejection (`runplan.ErrFullRefreshUnsupported`, answered as gRPC `InvalidArgument` by `StartSingleNodeRun`; `docs/arch/components/run-controller.md`), which stops such a request before any run exists.
The **governing block** for `full_refresh`/`seed_full_refresh` — like every other key — is the project's `projects.<name>` override when one exists, else `default`; resolution never falls through from an override to `default`, since the team's image may not carry the default's binary.
If the governing block defines no `full_refresh` key (target is a `dbt-model`) or no `seed_full_refresh` key (target is a `dbt-seed`), `TaskDispatchHandler` records the attempt failed when its dispatch arrives, before any Job is made, once neither the Job watch's cache nor a live read shows a Job or an unfinished pod of the attempt; a Job made while the block defined the key is adopted, and an unfinished pod waited for, first (`CommandResolver.FullRefreshBlock` names the governing block and whether it defines the key): `invalid` / `full_refresh_undefined` for a model and `invalid` / `seed_full_refresh_undefined` for a seed, with the message `dbt-commands <block> defines no <key> command`, where `<block>` is `default` or `projects.<name>`.
`NodeCommand` refuses the same case with an error wrapping `ErrPermanent`, a second check behind the first.
There is no silent downgrade to the plain `run`/`seed` command.

Templates support two placeholders: `{{ node }}` (the dbt `--select` target; required in `run`, `seed`, `snapshot`, `test`, `build`, `seed_build`, `full_refresh`, and `seed_full_refresh`) and `{{ target_schema }}` (the release's candidate schema; allowed only in `seed_build`).
`parse` and `compile.command` take no placeholders.
A `compile` override pairs its argv with an explicit `manifest_path` — the absolute, placeholder-free filesystem path where that team's tool writes `manifest.json` — and an optional `partial_parse_path`.
`CommandResolver.PartialParsePath(projectName)` resolves it: an explicit `compile.partial_parse_path` wins; otherwise it defaults to `manifest_path`'s directory + `/partial_parse.msgpack`.
When set explicitly, `partial_parse_path` must resolve to the same directory as `manifest_path`.

`DBT_COMMANDS_CONFIG_PATH` unset, or set to a path with no file present, yields the built-in commands for every operation.
A field this build does not recognize is logged as a warning (`unknown_fields`) and dropped, not a fatal error — the config is then re-decoded leniently and validated as usual.
A file that exists but otherwise fails to parse or fails validation (empty argv, an unrecognised `{{ ... }}` placeholder, a missing required placeholder, a relative/placeholder-bearing `compile.manifest_path`/`compile.partial_parse_path`, a `compile.partial_parse_path` outside `compile.manifest_path`'s directory, a `compile.command` argv that names `--target-path`, or a `parse` argv that names `--target-path`, `--partial-parse-file-path`, `--log-path`, `--log-level-file` or `--log-file-max-bytes` (as `--flag VALUE` or `--flag=VALUE`: the compile Job gives dbt its target path in `DBT_TARGET_PATH`, a scratch folder its other containers read, and the rehearsal's debug log in `DBT_LOG_PATH`, `DBT_LOG_LEVEL_FILE=debug` and `DBT_LOG_FILE_MAX_BYTES=0`, which the parse check reads, and a command-line option would win over them), a `run`/`seed`/`snapshot`/`test`/`build`/`seed_build`/`full_refresh`/`seed_full_refresh` argv whose parse-affecting flags (`--vars`, `--target`, `--profile`, `--profiles-dir`, `--project-dir`, `--no-partial-parse`) don't exactly match `parse`'s, a `run`/`seed`/`snapshot`/`test`/`build`/`seed_build`/`full_refresh`/`seed_full_refresh` argv whose `--vars`, `--target`, `--profile`, `--profiles-dir` or `--project-dir` differ from `compile`'s, or an incomplete block among the eight required keys) is a fatal boot error.
The compile check exists because every fingerprint is read from the manifest the compile step writes, so a run step that parses with other values runs code no fingerprint saw.
It ignores `--no-partial-parse`, and it treats `--profiles-dir /project` and `--project-dir /project` (the dbt image's working directory) like an absent flag, on either side; its error names such a flag as `the image default (/project)`.
Both checks read dbt's short alias `-t` (`-t VALUE`, or `-tVALUE`, where `-t=prod` names the target `=prod` as it does for dbt) as `--target`, the only short alias dbt defines among the five value flags.
`full_refresh` and `seed_full_refresh`, present or absent, are each validated the same way as any other template *when present* (non-empty argv, only recognised placeholders, `{{ node }}` required, parse-affecting flags consistent with `parse`) but neither counts toward a block's completeness, so an operator's existing `dbt-commands.yaml` written before these keys existed keeps booting unchanged after an upgrade.
At boot, the loader logs a warning naming every block — `default` and each `projects.<name>` override — that defines no `full_refresh` (full refresh of a dbt model is unavailable for the projects that block covers) and a second warning for every block that defines no `seed_full_refresh` (full refresh of a dbt seed is unavailable for the projects that block covers); a block can be missing either capability, both, or neither, independently of the other.
Resolution through `CommandResolver` applies only to a task's pod (production runs, including `test`, `build`, and `full_refresh`, in `CreateQueryJob` and `TaskRecipe`) and to the seed-build and compile legs' pods (`LegRecipe`); a validation always runs the `continuo-python-runtime-<engine>` image's `["continuo-runtime","validation-op"]` command regardless of any configured dialect.
The file is read once at process start, so changing the mounted file — e.g. a Helm ConfigMap update — takes effect only after this component's pod restarts.
Under Helm the file is the chart's `<fullname>-dbt-commands` ConfigMap (rendered from `deploy/continuo/files/dbt-commands.yaml`) mounted at `/etc/continuo`, and the pod template carries a `checksum/dbt-commands` annotation, the sha256 of that rendered ConfigMap, so a `helm upgrade` that changes the file rolls the pod.
When the volume names an operator-owned ConfigMap (`volumes[].configMap.name` set), the pod template carries no such digest; an edit to that ConfigMap takes effect after `kubectl rollout restart deployment/execution-controller`.

**Team-facing preconditions.**
The parse-export/rehearsal gate and the parse cache it feeds to the pods of dbt tasks both rely on dbt's own partial-parse discovery — no flags are injected into the team's argv.
Load-time validation catches the three preconditions a team dialect could otherwise violate silently — a `compile.partial_parse_path` outside `manifest_path`'s directory, a run-family argv whose parse-affecting flags diverge from `parse`'s, and a node op whose `--vars`, `--target`, `--profile`, `--profiles-dir` or `--project-dir` differ from the compile command's (`/project` for either directory flag counts as the image default).
One footgun remains unenforced because it is invisible to the config schema itself: **partial parsing must not be disabled** (`flags: partial_parse: false` in `dbt_project.yml`, or `--no-partial-parse` in every op's argv); a disabled project always fully re-parses regardless of any parse cache in its target folder, and the rehearsal gate detects this at release time and fails the release with `parse_rehearsal_failed` rather than silently shipping a useless cache.

**Full refresh, seed loads, and dependent views.**
The plain seed load — the `seed` key, resolved for a `dbt-seed` task whose operation is `run` — does what the warehouse and the seed's `+full_refresh` make it do.
On Postgres it truncates the table and inserts the rows, or, when the seed sets `+full_refresh: true`, drops the table with `cascade` and creates it again from the CSV.
On Trino every task that loads a seed runs with the seed load macro (see "Seed load macro on Trino" below): a load that is not a full refresh keeps the table and its column types, a full refresh creates it again with dbt's types, and neither drops it.
The `full_refresh` command (`dbt run --full-refresh`) for a `dbt-model` and the `seed_full_refresh` command (`dbt seed --full-refresh`) for a `dbt-seed` rebuild the relation from scratch.
On Postgres a drop takes every view selecting from the relation with it.
`run-controller` decides which operation each task carries and, for a seed load that creates its table again, plans the rebuild of the continuo views below the seed in the same run and gives the seed's dispatch a `dependents_check` (see "Dependents check" and `docs/arch/components/run-controller.md`, "Seed reloads"); execution-controller runs the command the task's operation names.
A model's full refresh rebuilds no view below the model: on Postgres those views stay dropped until their own models run again, which the UI warns the operator of before triggering it.
A node's own dbt `full_refresh: false` config (dbt's `should_full_refresh()` check) takes precedence over the CLI flag either the `full_refresh` or `seed_full_refresh` command passes: a model configured `full_refresh: false` is not rebuilt by the explicit full-refresh action.
For a seed, `run-controller` refuses, with `seed_full_refresh_disabled`, an automatic load of such a seed that only a full refresh could apply (a change of its columns), so no such dispatch reaches this component.
An operator's full refresh of such a seed overrides the setting instead: its dispatch carries operation `run` and `overrides_full_refresh_setting`, and the team container makes dbt drop and create the seed's table, as below.

**continuo-dbt** (`execution-controller/cmd/continuo-dbt`).
`continuo-dbt` is continuo's own program, in continuo's own `continuo-dbt` image and never in a team's (see "The setup step" below), and execution-controller runs it, as `/continuo-bin/continuo-dbt`, as the one plain command of these team containers, so none runs a shell and no pod spec carries a macro or a script (`adapters/k8s/continuo_dbt.go`); no container that carries the warehouse login runs a shell at all (`TestNoContainerThatCarriesTheWarehouseLoginRunsAShell` builds every Job kind, and `TestTheAdapterNamesNoShellProgram` fails any shell program the k8s adapter's code names): the team container of a load that overrides a seed's full refresh setting and that of every seed load on Trino (`seedMacrosCommand`, below), the team container of a fix's seed build (`overlayCommand`, see `LegRecipe`'s seed build), and every team-image container of a fix's compile Job (`overlayCommand`, see `LegRecipe`'s compile).
It is one static Go program (`CGO_ENABLED=0`, built for the team container's architecture) with the full refresh macro inside it, so it needs nothing from the team's image, Python included.
`continuo-dbt --workdir=DIR [--overlay=DIR [--delete-list=FILE]] [--full-refresh=RELATION] [--seed-load=trino] [--project-dir=DIR] -- COMMAND` (execution-controller writes every option as `--option=value`, so a value that starts with `-` stays a value; the program accepts no abbreviation of an option) copies the project directory (the image's working directory) to the same absolute path under the workdir, lays an overlay over the copy (a file the copy holds keeps its mode, setuid, setgid and sticky bits included, so an executable wrapper a fix edits stays runnable; a directory where the copy holds a symlink to a directory inside the copy is laid through the symlink, as dbt reads the project through it; a file where the copy holds a directory, or a directory where the copy holds a file or a symlink that leads outside the copy, stops it with exit 1 before COMMAND; once every file is in, each directory of the copy the overlay holds, the copy itself included, takes the mode and modification time of the overlay's directory, deepest first) and removes the paths a delete list names, adds the full refresh macro and the seed load macro, runs COMMAND in the copy with `PWD` naming the copy (a COMMAND named without a folder is found in `PATH` as the copy sees it, a relative folder of `PATH` read from the copy; passing SIGTERM and SIGINT on to it, and exiting 128 plus the signal's number when a signal ended it) and checks the result.
It exits with COMMAND's own status when COMMAND fails; with 3 and `<reason>: <message>` on the termination message when the macros step or its check refuses; with 2 and `continuo-dbt does not understand its arguments (<detail>)` there when it does not understand its arguments (the program and execution-controller ship at one version, so only a defect sends one); with 1 when the overlay or another step fails.
`execution-controller/cmd/continuo-dbt`'s Go tests, `dbt/tests/test_continuo_dbt.py` (a fake dbt) and `dbt/tests/test_full_refresh_macro.py` (a real dbt and Postgres) pin it, the two Python suites in the `dbt-compile-and-load` image, which copies the program from the `continuo-dbt` image, `tests/trino-seed-load` runs its seed load against a real Trino, and `adapters/k8s/continuo_dbt_test.go` and `seed_load_test.go` run the command execution-controller builds against the program.

**The setup step** (`withContinuoDbt`, `adapters/k8s/continuo_dbt.go`).
The `continuo-dbt` image (`execution-controller/Dockerfile.continuo-dbt`: the static binary at `/continuo-dbt` on `scratch`, run as uid 65532) is published like every continuo image and named to execution-controller by `CONTINUO_DBT_IMAGE`, which `config.Load` requires at boot (the chart sets it on the shared ConfigMap from `global.imageRegistry`, `global.imageRepositoryPrefix` and `global.imageTag`, so it reaches execution-controller whatever `components` list an install keeps; compose and the e2e manifest name `localhost:5001/continuo-dbt:latest`, the local registry kind pulls from).
Each pod whose team container runs the program gets the init container `continuo-dbt-setup` first: that image, `nonrootProfile` (uid 65532, a read-only root filesystem), no warehouse login, running `/continuo-dbt install /continuo-bin/continuo-dbt`, which copies the program, readable and runnable by every user, into the `continuo-bin` emptyDir.
Each container that runs it (the team container of a full refresh that overrides the setting or of a fix's seed build, and every team-image container of a fix's compile Job) mounts `continuo-bin` read-only at `/continuo-bin`.
A team's image holds only its own dbt, its project and a user named by number; a setup image that cannot be pulled ends the attempt with the ordinary start error (`image_pull`).

**Override of a seed's full refresh setting.**
`model.DispatchProblem` records a dispatch with `overrides_full_refresh_setting` on a node type other than `dbt-seed`, on a seed without a `dependents_check` (whose relation is the one the macro matches, and which every full refresh of a seed carries), or with an operation other than `run`, failed `invalid` / `malformed_dispatch` at once, before any Job.
For a seed, `buildPodSpec` resolves the block's ordinary `seed` command and runs it through continuo-dbt (`withSeedMacros`): the team container's command is `continuo-dbt --workdir=/work --full-refresh=<relation> [--project-dir=<dir>] -- <seed command>`, with the `/work` workdir emptyDir.
The team container gets `DBT_TARGET_PATH`, the copy's counterpart of the directory of the project's `partial_parse_path`, so dbt writes its run results where continuo-dbt reads them; a seed command that names its own `--target-path` or `--no-write-json` (continuo-dbt gives dbt `DBT_WRITE_JSON=true`), or a `--project-dir` that is absolute or climbs out of the working directory (`..`), is refused as permanent before any Job (`malformed_dispatch`, `seedCommandProjectDir`), and a relative `--project-dir` is passed on, so the macro goes into that folder of the copy.
The dependents check init container runs before the team container, as for any full refresh of a seed. continuo-dbt takes these steps, each only when the one before it succeeded:

1. **Copy.**
   The project directory is copied to the same absolute path under `/work`.
   The image's own project stays untouched.
2. **Macro.**
   It reads `macro-paths` from `dbt_project.yml` (`macros` when none is declared), as dbt reads the file (PyYAML's safe load): only that value is read, the last `macro-paths` key wins, and else the merge keys give it (a later `<<` wins over an earlier one, an earlier mapping of one `<<` list over a later one), through anchors and aliases; a plain word is a path only when YAML 1.1 reads it as a string (`08` and `1e3` are paths, `yes`, `on` and `1:30` are not).
   A macro path that is a symlink is followed, a symlink to a folder below it is a folder whatever its name and is not walked into, and a folder it cannot read is skipped.
   When a `.sql` file under those paths already defines, outside a Jinja comment, a macro named `should_full_refresh`, it stops before dbt runs with `seed_full_refresh_macro_conflict`.
   Otherwise it writes the full refresh macro as `continuo_full_refresh.sql` (with a `_<n>` suffix when the project already has a file of that name) into the first macro path, and removes any stale `run_results.json`.
3. **Load.**
   The seed command runs in the copy with `CONTINUO_FULL_REFRESH_RELATION` (the seed's `<schema>.<table>`, the dispatch's dependents check relation, lower case). dbt uses the project's `should_full_refresh` macro instead of its own.
   The macro answers true only when `model.resource_type == 'seed'` and `(model.schema ~ '.' ~ model.alias) | lower` equals that relation.
   For every other node it returns `dbt.should_full_refresh()`.
   So dbt drops the seed's table and creates it again.
4. **Check**, after a load dbt finished. continuo-dbt reads dbt's `run_results.json` in `DBT_TARGET_PATH`.
   It finds the seed's result by its relation: the result's `relation_name`, else the `schema` and `alias` of its node in the `manifest.json` beside the run results, since dbt states no `relation_name` for a seed.
   The result must report `adapter_response` code `CREATE`.
   Any other answer stops with `seed_full_refresh_kept_table`: dbt kept the table and only inserted the rows.
   A load dbt failed keeps dbt's exit status and names no reason.

execution-controller reads a failed main container's termination message (on the worker, the container's `message` in the exit record, `ExitRecord.Facts`; on its own Job path, `podFacts`; both through `namedReason` over `fullRefreshReasons`) and takes a full refresh reason as the attempt's failure reason, class `invalid`, which `run-controller` never retries.
A deployment keeps a full refresh reason only when its production dispatch overrides the setting (`Deployment.Observe`): no other container runs the step that names it. dbt drops and creates the table in its own transaction (on Postgres `drop table … cascade`), so a load that fails after the drop rolls back and keeps the old table and its views.
That failure carries no reason: it classifies as an ordinary `task` / `exit_code` failure, which `run-controller` retries within the task's budget.
The override needs no chart value or warehouse grant, and nothing of continuo's in the team's image: the `continuo-dbt-setup` init container brings the program.

**Seed load on Trino** (`withSeedMacros`, `adapters/k8s/continuo_dbt.go`).
A seed's load on a Trino install, a task marked `SeedLoadMacro`, runs its team container through continuo-dbt with `--seed-load=trino`, after the continuo-dbt setup step (`withContinuoDbt`): `/continuo-bin/continuo-dbt --workdir=/work --seed-load=trino [--full-refresh=<relation>] [--project-dir=<dir>] -- <seed command>` (`seedMacrosCommand`; `--full-refresh` only when the dispatch also overrides the seed's full refresh setting, so both macros go into one copy).
`seedCommandProjectDir` refuses the same seed commands as for the override (an absolute `--project-dir` or one through `..`, `--no-write-json`, its own `--target-path`), permanent before any Job (`malformed_dispatch`); a seed load needs no dependents check, since it names no relation. continuo-dbt takes the override's steps with these additions:

1. **Copy.**
   Before it copies anything, continuo-dbt refuses a workdir inside the image's working directory (a working directory of `/`, which would copy the copy into itself).
2. **Macros.**
   When the seed command names no `--project-dir`, dbt loads the project an image's `DBT_PROJECT_DIR` names: continuo-dbt resolves it against the working directory, points one inside it at its place in the copy (and adds the macros there), and stops before dbt at one that names no directory or one outside the working directory.
   It stops too at a `dbt_project.yml` it cannot read, and at a `macro-paths` entry written as Jinja (dbt renders it, so the macro would land where dbt never looks) or one that leaves the copy (resolved through symlinks).
   It stops with `seed_load_macro_conflict` when a `.sql` file under the macro paths defines, outside a Jinja comment, what the seed load macro defines (a `seed` materialization for `trino`, its arguments in any order, or one of its helper macros); a `seed` materialization for every adapter is no conflict, since dbt prefers the adapter's own.
   It writes the seed load macro (`trino_seed_load.sql`, embedded in the program) as `continuo_seed_load.sql` (with a `_<n>` suffix when the project already has a file of that name) into the first macro path, next to the full refresh macro when there is one.
3. **Load.**
   The seed command runs in the copy with `DBT_WRITE_JSON=true`; dbt uses the project's `seed` materialization for `trino`, the seed load macro, instead of dbt-trino's.
4. **Check**, after a load dbt finished: every seed result that succeeded must carry the macro's mark `(continuo seed load)` on its adapter message, else `seed_load_macro_unused`; run results it cannot read, or none, are refused the same way.
   Then, with `--full-refresh`, the override's `CREATE` check.
5. **Explain**, after a load dbt failed: continuo-dbt reads the same run results and names `seed_load_macro_unused` for a seed that succeeded without the mark, `seed_table_replace_unsupported` for a seed whose catalog's connector does not support replacing tables, and `seed_load_refused` for a seed whose error carries the macro's own refusal (`continuo seed load: …`, the text up to the end of its line, without dbt-trino's `", query_id=…)`).
   Any other failed load keeps dbt's exit status and names no reason.

A refusal of the copy or macros step (continuo-dbt's `unloadable`) is `seed_load_refused` (`asSeedLoadRefusal`) with either macro, since no retry clears it, and a plain exit 1 for a run that adds none.
execution-controller reads a failed main container's termination message the same way (`ExitRecord.Facts` on the worker, `podFacts` on its own Job path, `namedReason` over `seedLoadMacroReasons` and `loadRefusedReasons`) and takes one of the seed load reasons (`seedLoadMacroReasons`, `loadRefusedReasons`) as the attempt's failure reason, class `invalid`, which `run-controller` never retries; a deployment keeps `seed_load_refused` when its production task is marked `SeedLoadMacro` or overrides the full refresh setting, and the other three only when it is marked (`Deployment.Observe`), and a marked task's pod gets the continuo-dbt setup step (`withContinuoDbt`).

**Seed load macro on Trino** (`execution-controller/cmd/continuo-dbt/trino_seed_load.sql`, embedded in the program). dbt-trino loads a seed whose table exists by dropping the table and creating it again, outside a transaction, on every load (`trino__reset_csv_table`), so views on the seed read a missing table until they are rebuilt and readers find the table missing or empty during the load.
continuo does not pin a team's dbt-trino, so execution-controller replaces that load itself.
It reads `WAREHOUSE_ENGINE` at boot (`pkg/config.LoadWarehouse`; an unsupported engine stops it), and `pkg/warehouse.SeedLoadMacro` states for every supported engine whether its seed tasks get the seed load macro: `trino` yes, `postgres` and `duckdb` no, since dbt's own load keeps the table there (dbt-duckdb overrides only the row copy and keeps dbt's `reset_csv_table`).
A config test pins that table to `warehouse.Engines()`.
The task-dispatch handler marks every accepted command of a `dbt-seed` task whose operation loads the seed (`run`, `full_refresh`, `build`; not `test`) on such an install (`model.MarkSeedLoadMacro`); the mark is stored in `job_params` (`seed_load_macro`), so a Job created or adopted after a restart, or after the setting changed, loads the seed as the dispatch was accepted.
The pod of a marked task runs continuo-dbt with `--seed-load=trino` as above, which the setup step copies into the pod, so the team's image needs no change.

The macro is a `seed` materialization for the `trino` adapter in the project's own macros, which dbt prefers over the core one dbt-trino uses.
It builds the table's `WITH` clause itself from the seed's `properties`, with `file_format` as the format and `table_format` as the type when `properties` sets neither (`continuo_trino_seed_load_properties`), rather than through dbt-trino's `properties()`, whose arguments differ between dbt-trino versions.
It keeps dbt's own pre- and post-hooks, grants, docs, result code (`CREATE` for a full refresh, `INSERT` otherwise) and `should_full_refresh()`, and loads the table this way:

1. It reads the column types the load gives the table: the table's own columns and types (`information_schema.columns`, in the table's order) when the table exists and the load is not a full refresh, else the CSV's columns with the types dbt chooses (the seed's `column_types`, else dbt's inferred type for each CSV column).
   A load is a full refresh when `should_full_refresh()` says so; the result code is `CREATE`.
   A load that is not a full refresh and whose CSV's column names, as a set, are not the table's (a column added, removed or renamed) stops before it changes anything, since it cannot keep the table's columns, and `run-controller` plans a column change as a full refresh, which checks and rebuilds what reads the seed: a load that meets one anyway is one the plan took for a change of rows.
   On a seed set to `+full_refresh: false` such a load fails with a message saying so, before it changes anything.
   A change of `column_types` alone, or of the columns' order, is a load that keeps the table's columns and types until a full refresh.
2. It creates `<table>__continuo_load` beside the seed with `CREATE OR REPLACE TABLE`, one `varchar` column per CSV column, so a connector that cannot replace a table fails here, before anything changed, and inserts the CSV's values into it as text, in batches of dbt's batch size.
3. It replaces the seed's table in one statement: `CREATE OR REPLACE TABLE <seed> <the seed's WITH clause> AS SELECT <each column cast to its type> FROM <staging>`.
   On Iceberg this is one commit that keeps the table and its snapshot history: a reader sees the old rows or the new ones, never a missing or empty table, and a view on the seed, continuo's or not, keeps working while the columns stay the same.
   A value that is not a value of its column's type fails the cast and the statement, and the table keeps its rows, as `TRUNCATE` and `INSERT` do on Postgres.
4. It drops the staging table.
   A load that fails leaves it, and the next load replaces it.

The cast to a bounded `varchar(n)` or `char(n)` would cut a longer value, so such a column's cast is guarded (`IF(col IS NULL OR length(col) <= n, col, fail(…))`) and a longer value fails the statement; a decimal is rounded to its column's scale, as Postgres rounds it.
The materialization adds `(continuo seed load)` to the adapter message of its result (`INSERT 3 (continuo seed load)`), and continuo-dbt's check, after a load dbt finished, and its explain step, after one it failed, refuse with `seed_load_macro_unused` a seed result that succeeded without that mark: the seed command ran dbt on another copy of the project, so dbt-trino's own load ran and dropped the table.
A load that left no run results is refused the same way, since nothing can tell.
Every refusal the macro raises on purpose (an existing table whose columns `information_schema.columns` does not list, a table of the staging name without the mark, a column change on a load that is not a full refresh, a value too long for its column) is an error that starts `continuo seed load: `, which continuo-dbt's explain step names `seed_load_refused`, so the attempt is not retried.
A kept integer column takes its values through `decimal(38, 10)` and a kept `date` column through `timestamp(6)`, so a whole number written `3.0` or a date written with a time loads as Postgres takes it.
The staging table's comment, `continuo seed load: staging table of <schema>.<table>` (read from `system.metadata.table_comments`), marks it as continuo's: a load replaces a staging table an earlier load left, and stops, before it touches it, at a table of that name without the mark.

A full refresh therefore never drops the seed's table either; when its columns or types change, views that read the old columns turn stale: continuo rebuilds its own, the dependents check stops the load before it runs on any other that nobody acknowledged, and a dependents drop the worker runs drops the acknowledged ones once the load has succeeded.
An operator's full refresh of a `+full_refresh: false` seed on Trino gets both macros: the full refresh macro makes `should_full_refresh()` answer yes, the seed load macro then creates the table again with dbt's types, and the check finds `CREATE`.
`tests/trino-seed-load` runs continuo-dbt with dbt-trino 1.12.0 against Trino 476 with an Iceberg REST catalog and the memory catalog (whose connector cannot replace a table), the `trino-seed-load` profile of `docker-compose.yml` (`docker compose --profile trino-seed-load run --rm seed-load-tests`), in the `trino-seed-load` job of `ci-sharded.yml`.

**Example: finance project.**
A deployed `dbt-commands.yaml` can route the `finance` project through its own CLI wrapper, `customname-dbt`, baked into the finance dbt image at `/usr/local/bin/customname-dbt`.
Its block declares all required keys plus `full_refresh` and `seed_full_refresh`: `run: ["customname-dbt", "run-model", "{{ node }}"]`, `seed: ["customname-dbt", "reload-seed", "{{ node }}"]`, `snapshot: ["customname-dbt", "capture-snapshot", "{{ node }}"]`, `test: ["customname-dbt", "test-model", "{{ node }}"]`, `build: ["customname-dbt", "build-model", "{{ node }}"]`, `seed_build: ["customname-dbt", "load-seed", "{{ node }}"]`, `full_refresh: ["customname-dbt", "rebuild-model", "{{ node }}"]`, `seed_full_refresh: ["customname-dbt", "rebuild-seed", "{{ node }}"]`, `parse: ["customname-dbt", "parse-project"]`, and `compile: {command: ["customname-dbt", "compile-project"], manifest_path: "/project/target/manifest.json"}`.
Building a Job for a finance model run (node type `dbt-model`, table name `orders`) returns `["customname-dbt", "run-model", "orders"]`; a full refresh of that same node returns `["customname-dbt", "rebuild-model", "orders"]`; an ordinary seed load returns `["customname-dbt", "reload-seed", "<node>"]`, while a seed full refresh of the same node returns `["customname-dbt", "rebuild-seed", "<node>"]` — a distinct, destructive command from the ordinary load.
The resolver applies this substitution at Job-build time; domain events carry only intent (node type, table name, and operation), so the command dialect choice is decoupled from the event stream.

### Kubernetes API

The Job code below builds the pod of every Job execution-controller launches: the worker creates each Job from the recipe execution-controller writes of it (see "The worker's attempts"), and `CreateQueryJob` creates one on execution-controller's own Job path.
Every Job built by `CreateQueryJob` carries the finished-Job TTL as its `TTLSecondsAfterFinished`: `JOB_TTL_SECONDS`, from the chart's `execution.jobTTLMinutes`, 30 minutes by default (see "Clocks and limits").
Once a Job reaches a terminal state (Succeeded or Failed), Kubernetes deletes the Job and its pod that long after, so finished Job pods do not accumulate on the cluster.
The observer reads and uploads an attempt's pod log and results to S3 when the attempt ends, or as soon as a pod of it is being deleted or sits on a node that stopped reporting, so a running observer has the log long before the TTL elapses and the TTL only bounds how long a finished pod stays for debugging with kubectl.
A Job the TTL deletes before its log was uploaded — execution-controller down for longer than the TTL — settles by the missing-Job rule (see "A missing Job") without its pod log.

Every such Job also carries `activeDeadlineSeconds`: the start timeout (`JOB_START_TIMEOUT_SECONDS`) plus how long its container may run, because Kubernetes counts the deadline from the Job's start, which includes the wait for a node, image pulls and Secret mounts.
A task's Job takes its container's time from its dispatch's `timeout_seconds` (the node's declared timeout, else `run-controller`'s `TASK_TIMEOUT_SECONDS`); the recipe of a validation, seed-build or compile Job gives it `TASK_TIMEOUT_SECONDS`, which execution-controller reads itself (`pkg/config.LoadTaskTimeout`, 1 to 168 hours, default 24; the component refuses to start on any other value).
Past the deadline Kubernetes terminates the Job's pods and marks the Job failed with reason `DeadlineExceeded`, and the observer ends the attempt as `timeout` / `deadline_exceeded` once its pods are gone; `run-controller` does not retry a timeout.

execution-controller also observes the Jobs it created itself: the Job watch lists and watches the Jobs and pods labelled `app=dbt-job` in `K8S_NAMESPACE` (see "Kubernetes Job watch") and reads one Job and its pods live, past its cache ("Kubernetes Job watch" says when); `JobControl` reads pod logs (`K8sClient.GetPodLogs`: the first pod labelled with the Job's `job-name`, its main container's full log and tail, or the first failed init container's log when the main container wrote nothing), and deletes a Job with foreground propagation to end or stop an attempt, so the Job object stays until every pod of it is gone; deleting a Job that is already gone is not an error.

- `CreateQueryJob` — creates the K8s batch Job of one attempt of a task in the configured namespace, labelled `app=dbt-job`, `task-id` (the task) and `attempt` (the attempt's number) and `run-id` (the run), on the Job and its pod template alike.
  The label keys are the exported constants `LabelTaskID`, `LabelAttempt` and `LabelRunID` of `adapters/k8s`, which `adoptAttemptJob` and the Job watch's observation of a Job (`JobObservation.RunsAttempt`, and `JobRunID`, which the observer reads the run's fence by) read back, so the keys the Job is written with and the keys it is judged by cannot differ.
  It first reads any Job of the attempt's name (`adoptAttemptJob`): one labelled with the same `task-id` and `attempt` was created by an earlier launch of this attempt and counts as created; one labelled with another task or attempt is refused as `deploy.ErrJobNameCollision` (permanent), so an attempt never adopts another attempt's Job.
  A Job of the name that appears between that read and the create is read and judged the same way.
  It branches on node type to build the pod, and only the pod: Job name, labels, TTL, `BackoffLimit` (0) and `activeDeadlineSeconds` are constructed once below the branch, so both kinds route through the observer's production lifecycle by construction rather than by two code paths agreeing.
  `deploy.ErrInvalidNodeType` (a node type the vocabulary does not declare) and `deploy.ErrMalformedDispatch` (a dispatch without a positive timeout) are refused before any Kubernetes call.

  **python-family nodes** (`node_type.IsPython()` — `python-node`, `python-csv` and `python-api`, `buildPythonPodSpec`) get a single container named `python-job` running the release's `image_tag` **verbatim**, or, when the dispatch carries an `image_digest`, the repository that reference names with `@<image_digest>` (`pythonTeamImage`; a registry port is not mistaken for a tag) — a complete registry reference built from the engine-matched `continuo-python-runtime` base, never composed with the project name and never `DOCKERHUB_USERNAME`-prefixed.
  The container names its command, `continuo-runtime run` (`pythonRunCommand`), the runtime harness every image built on continuo-python-runtime holds, rather than relying on the image's own start command; the harness selects the node from the contract files baked inside it.
  The container env is four variables — the three the harness requires, `NODE_ID` (`<schema>.<table>`, the same identity that keys the topology entry), `TABLE_NAME` and `TARGET_SCHEMA` (the production schema), and `TASK_ATTEMPT`, the attempt of the task the pod runs, which the harness does not read — plus a fifth, `CONTENT_HASH`, after them, when the dispatch carries the node's content hash: the harness (`continuo-python-runtime` 0.12.0 or later) hashes the contract, script, imports and assets baked into the image and refuses to run when they do not hash to it, printing a result block whose `reason` is `image_contract_mismatch`.
  The env deliberately diverges from the dbt Job env, since the harness recognises no `SCHEMA`/`DBT_TARGET_SCHEMA` fallback.
  The warehouse connection arrives via `envFrom` of the same operator-owned Secret dbt Jobs attach.
  A `python-api` node whose task carries a `secret_ref` gets a second `envFrom` source: `envFrom = [api Secret, warehouse Secret]`, the api Secret first, so a warehouse key wins a duplicate name and the explicit `NODE_ID`/`TABLE_NAME`/`TARGET_SCHEMA` env beats both.
  `withAPISecret` re-validates with `model.ValidateNodeSecretRef`, which requires a node type whose generated `AllowsSecretRef()` is true (the `secret_ref: true` values of the `node_type` vocabulary in `pkg/streams/contract.yaml`; only `python-api` carries it) and a name matching the `continuo-api-*` pattern; a malformed name, or a `secret_ref` on any other node type, fails the attempt with `ErrPermanent` (reported `invalid` / `malformed_dispatch`) and no Job is created.
  The api Secret reference is not optional, so a Secret that does not exist leaves the pod in `CreateContainerConfigError`, a start error: the observer deletes the Job and fails the attempt as `missing_config` once the pod is gone.
  Validation Jobs never reference an api Secret: validation never runs the script.
  None of the dbt pod plumbing applies: no `hydrate-parse-cache` initContainer even when `S3_BUCKET` is set, no volumes, and — for `python-node` and `python-api` — no S3 credentials, since its contract files travel inside the image itself.
  A `python-csv` node is the one deliberate exception: its harness fetches the CSV source itself, so its container additionally gets the same four S3 credential env vars the validation pods use, last: `S3_ENDPOINT_URL` and `AWS_DEFAULT_REGION` as plain values, then `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` read from the keys `JOB_S3_ACCESS_KEY_ID_KEY` and `JOB_S3_SECRET_ACCESS_KEY_KEY` name of the Job storage Secret (`JOB_S3_SECRET_NAME`), which the recipe carries as secret keys (see "The worker's attempts").
  The container runs the `base` profile with a writable root filesystem (`baseProfileWritableRoot`): Kubernetes' Restricted settings, as the user the image names, which must be a number other than 0, since the code may write temporary files where it chooses (the python-csv harness does); `imagePullPolicy` is `IfNotPresent`.
  Only `operation=run` and `operation=build` are accepted, dispatching identically.
  The Job additionally carries a `runtime=python` label for operator selection; the `app=dbt-job` label, on the Job and its pod, marks every task and candidate-leg Job for the Job watch and for operator selection.
  See `deploy/python-image-contract.md`.

  **dbt node types** get a dbt pod (the worker runs it, its pod built from this code into a recipe, see "The worker's attempts"): container name `dbt-job`, image `<prefix>/<project>@<image_digest>` when the dispatch carries a digest and `<prefix>/<project>:<image_tag>` otherwise (`dbtTeamImage`, `adapters/k8s/team_image.go`, which the compile and seed-build Jobs' team containers use too), and the container command is `CommandResolver.NodeCommand(projectName, operation, nodeType, tableName)` — for the default `operation=run` the resolved `run`, `seed`, or `snapshot` argv for the node's type; for `operation=test` the resolved `test` argv; for `operation=build` the resolved `build` argv — both apply regardless of the node's type; for `operation=full_refresh` the resolved `full_refresh` argv for a `dbt-model`, or the resolved `seed_full_refresh` argv for a `dbt-seed` — any other node type is rejected by `NodeCommand` itself (defense in depth: `run-controller`'s single-node selector, `runplan.SingleNode`, already refuses to plan one).
  The container env is `TASK_ID`, `TASK_ATTEMPT` (the attempt's number), `SCHEDULE_ID`, `SCHEDULE_NAME`, `PROJECT_NAME`, `SCHEMA`, `TABLE_NAME` and `JOB_NAME`, with the warehouse Secret by `envFrom`.
  The container `imagePullPolicy` is `IfNotPresent`.
  The `dbt-job` container runs the `base` profile (Job pod security, below) with a read-only root filesystem and writes only into its two scratch folders (`withDbtScratch`): the `parse-cache` emptyDir, mounted at the directory of the project's resolved `partial_parse.msgpack` and named to dbt by `DBT_TARGET_PATH`, and the `dbt-logs` emptyDir at `/dbt-logs`, named by `DBT_LOG_PATH`; both variables win over the paths the image or `dbt_project.yml` sets.
  When the `S3_BUCKET` env var is set, the Job `Deploy` creates itself additionally gets a `hydrate-parse-cache` initContainer that pre-seeds that target folder with the project's prod-context partial-parse artifact before the team container starts; the recipe the worker follows names that artifact as an input instead, which the worker's stage-in step stages.
- `LegRecipe` — the recipe of the Job of one release check leg's node, which the worker follows, with where execution-controller keeps each file it names (`adapters/k8s/leg_recipe.go`; `TestTheRecipeOfEachLegIsItsGoldenRecipe` holds each kind to its golden recipe, which "What it runs" in `components/worker.md` names).
  The recipe's kind is `validation`, `seed_build` or `compile`, its start timeout `JOB_START_TIMEOUT_SECONDS` and its deadline that plus `TASK_TIMEOUT_SECONDS`, and its Job and pod carry `app=dbt-job`, `mode=<leg>`, the sanitised `release-id` and `node-id`, `project_name` and, for a node's validation or seed build, `schema_name` and a sanitised `table_name`, each a valid label value; the worker adds its own label, so execution-controller's Job watch never selects the Job.
  The worker stages every file the leg reads and writes (see "The worker's attempts"), so no container of a leg holds continuo's storage keys; the one container that holds storage keys is a `python-csv` node's validation runtime, which reads its own CSV source's header with the Job storage keys, by Secret and key, at the store `S3_ENDPOINT_URL` names.
  Each file a Job of the worker's cluster produces is named by its stamp name (`service/artifacts`: each path starts with the project): a compile stamps its `manifest` under `<project>/manifest.json`, its `compile-extras` under `<project>/compile-extras.json`, its `compiled-code` archive (`recipe.File.Archive`) member by member under `<project>/compiled/<member>`, its `parse-cache-candidate` under `<project>/partial_parse.candidate.msgpack`, all of the request's release, and its `parse-cache-prod` under the prod parse cache's name of no release; a seed build's `parse-cache` input names its release's candidate parse cache, and a dbt node's validation's `candidate` input (its compiled SQL) names the member of the place its `candidate_artifact_uri` gives, `s3://<bucket>/<project>/<release_id>/compiled/<member>`, under that project and release (`artifacts.CompiledSQLStampName`), the release whose compile stored it, which for a node of a project the release does not compile is the release that last compiled it, and a `candidate_artifact_uri` of another shape fails the leg, so the worker serves each input only once it matches what that compile stamped; a Python node's spec and a fix's overlay, which continuo's side writes, name none.
  A leg that lays a fix's code over the project (a compile or seed-build request that carries a `source_overlay_uri`) is marked as running a fix's code (`recipe.Job.Fix`), so the worker's stamp and shared-folder rules do not apply to it; the validations of a fix's release check carry no overlay, are not marked, and check the stamps of the SQL the fix's compile stamped.
  A request whose Job cannot run is refused before any recipe, permanently: a node type the vocabulary does not declare, an unknown validation op, a changed node with no compiled SQL, a team image with no tag, a manifest URI that does not end in `/manifest.json`, or an install with no `VALIDATION_IMAGE` or warehouse Secret.

  **Seed build** (`buildSeedBuildPodSpec`): the project's image runs the container command from `CommandResolver.SeedBuildCommand(projectName, tableName, candidateSchema)`, with `DBT_TARGET_SCHEMA=<CandidateSchema>` set unconditionally.
  Its `dbt-job` container writes only into the same two scratch folders as a production run (`withDbtScratch`); when `S3_BUCKET` is set, the recipe names the release's candidate-context partial-parse artifact, `s3://<bucket>/<project>/<release_id>/partial_parse.candidate.msgpack`, as the optional input `parse-cache` (cache key `parse-cache/<project>/candidate/<release>`, one copy on the worker for every seed build of the release), which the worker stages into that target folder before every container.
  When the triggering `seed.build.requested:v1` message carries a non-empty `source_overlay_uri`, the worker stages the overlay into the shared folder and an `overlay` initContainer lays it out, as in the compile Job (below), the pod gains a `/work` emptyDir, and the team container runs one plain command, `continuo-dbt --workdir=/work --overlay=/shared/overlay --delete-list=/shared/overlay-delete-paths -- <seed_build command>` (`overlayCommand`): continuo-dbt copies the project under `/work`, lays the overlay over the copy, removes each path the delete list names (a path the copy does not hold is skipped; a directory, an absolute path or one outside the project stops it with exit 1 before dbt), and runs the seed command there, with `DBT_TARGET_PATH` at the copy's target folder, which holds the staged parse cache.

  **Compile** (`buildCompilePodSpec`, `adapters/k8s/compile_job.go`): the pod is laid out from `CommandResolver.CompileCommand(projectName)` and `ParseCommand(projectName)`.
  Every container runs one plain command, never a shell.
  The pod has pod-level `seccompProfile: RuntimeDefault` and these `emptyDir` volumes: `shared` (`/shared`: a fix's overlay, the compile extras script and its output, the compiled code archive), `dbt-target` (`/dbt-target`, every dbt container's log folder), `compile-target` (`/compile-target`, the compile's target path) and, with a candidate schema, `parse-<ctx>-target` (`/parse-<ctx>-target`, each context's parse target path).
  Each dbt container gets its own target path in `DBT_TARGET_PATH`, the root of a scratch folder of its own, and its own log folder, `/dbt-target/<container>-log`, in `DBT_LOG_PATH`, so dbt writes its outputs straight there whatever the image's project sets, each output at the root of a folder the worker's stage-out step reads, and a `compile` or `parse` command that names where dbt writes is refused at boot (see the dbt commands above).
  The team-image containers run the `base` profile with a read-only root filesystem (dbt writes only into its scratch folders, the compile extras only into `/shared`), and the `s3-sidecar` containers the `nonroot` profile; dbt and the compile extras script create their files with the container runtime's umask (0022), so the sidecar containers and the worker's stage-out step can read them.
  The container names are declared in `pkg/compileleg`, which release-controller reads back from `failed_container`.
  The init containers run in this order:
  - `overlay`, only for a fix's release check (see "Source overlay" below);
  - `extras-script` (`s3-sidecar`): copies `/compile_extras.py` into `/shared`;
  - `compile` (team image, the warehouse Secret by `envFrom` of `VALIDATION_WAREHOUSE_SECRET`): runs the compile argv as it is, with `DBT_TARGET_PATH=/compile-target`.
    Without an overlay it mounts only `compile-target` and `dbt-target`, so it reads nothing another container wrote;
  - `compile-extras` (team image, no warehouse Secret): runs `python3 /shared/compile_extras.py --manifest /compile-target/manifest.json --project-dir <dir> --project <project> --release-id <release> --out /shared/compile-extras.json`, mounting `compile-target` read-only;
  - with a candidate schema, the parse-export leg, for `prod` and then `candidate` (see the gate below): `parse-<ctx>`, `parse-<ctx>-rehearsal` and `parse-<ctx>-check`.

  **Compile extras.**
  The script runs with the team image's own Python, the one that runs dbt, so it needs only the standard library and PyYAML (a dbt-core dependency).
  A team image with no `python3` on `PATH` cannot start the `compile-extras` container, which fails the compile leg.
  The project directory is the one the compile command compiled: the compile argv's own `--project-dir` (`--project-dir DIR` or `--project-dir=DIR`, the last one winning, as dbt reads it), else `.`.
  The `compile-extras` container starts where the `compile` container starts (the image's `WORKDIR`, `/project` in the dbt base image, or continuo-dbt's copy of it under an overlay), so a relative directory names the same project in both.
  For each seed the script records the SHA-256 of the file's bytes, its CSV header and its configured `column_types` (a seed of an installed package is read under `<project>/<packages-install-path>/<package>`, `dbt_packages` by default, and a missing file fails the script).
  It also records the `flags` block of `dbt_project.yml` and the installed versions of `dbt-core`, `dbt-adapters`, `dbt-common` and `dbt-<adapter>`, and makes its output readable by every user (mode 644).
  A failed script fails the `compile-extras` container, so the compile leg fails `compile_failed`; a compile command that wrote no manifest where `DBT_TARGET_PATH` says (a target path of its own, given through a wrapper) fails it first, with `there is no manifest at /compile-target/manifest.json: the compile command wrote it elsewhere or not at all`.

  **Outputs.**
  The main container (`outputs`) uses the continuo-owned `s3-sidecar` image, configured via `S3_SIDECAR_IMAGE`, holds no storage keys, mounts `compile-target` read-only and `shared`, and runs `python /compiled_code.py` with `COMPILE_MANIFEST_PATH=/compile-target/manifest.json` and `COMPILED_CODE_ARCHIVE=/shared/compiled-code.tar`.
  It writes each node's compiled code into that tar archive, one member per node named for its unique_id, `<unique_id>.sql` (`.py` for a Python model): the node's `compiled_code` in the manifest, the text dbt writes to the node's file under its target path's `compiled/` folder, sorted, with no time or owner of the pod, readable by every user; a node without compiled code (a seed) gets none, and a manifest it cannot read as JSON, or a node whose unique_id is empty or holds a `/` or a control character, fails it (exit 5) before the archive is written.
  The recipe names the leg's outputs, which the worker stages out once every container succeeded: `manifest` (`compile-target/manifest.json`, kept at the request's `manifest_s3_uri`), `compiled-code` (`shared/compiled-code.tar`, kept in the folder `compiled/` beside the manifest, `workerconn.FilePlace.Folder`), `compile-extras` (`shared/compile-extras.json`, beside the manifest) and, when the parse-export leg runs and the request names where, `parse-cache-prod` and `parse-cache-candidate` (`parse-<ctx>-target/partial_parse.msgpack`).
  A fix's compile stages out no `parse-cache-prod`, whatever place its request names (`keptProdParseCache`), though its parse containers still run for the rehearsal gate: dbt parses the fix's overlay, code no person has reviewed, and every dbt task of the image would read that parse cache with the warehouse login, trusting the stamp the worker made of it; its `parse-cache-candidate`, which only the fix's own release check reads, is kept as for any compile.
  execution-controller stores each member of the archive as an object of its own, `<project>/<release_id>/compiled/<unique_id>.sql` (see "The worker's attempts").

  **Source overlay of a fix's release check.**
  When `compile.requested:v1` carries a non-empty `source_overlay_uri` — set only for the release check of a proposed dbt fix — the recipe names the overlay as the required input `overlay`, which the worker stages into the shared folder as `/shared/overlay.tar.gz` (cache key `overlay/<project>/<release>`, one copy on the worker for the compile and every seed build of the release), and the pod gains one more initContainer, `overlay`, placed first after continuo-dbt's setup, running the `s3-sidecar` image's `python /overlay_unpacker.py` with `OVERLAY_ARCHIVE`, `OVERLAY_DEST` and `OVERLAY_DELETE_LIST` and no storage keys, to unpack the proposed source files into `/shared/overlay`.
  The unpacker fails the Job on every problem (missing config, an unreadable archive, an unsafe one), because a fix's release check exists only to judge a fix; an overlay that is not stored fails the worker's stage-in step first.
  Every team-image container (`compile`, `compile-extras`, the parse exports and rehearsals) then runs its command through continuo-dbt, `continuo-dbt --workdir=/work --overlay=/shared/overlay --delete-list=/shared/overlay-delete-paths -- <command>` (`overlayCommand`), in a `workdir-<container>` emptyDir of its own mounted at `/work`, with `shared` mounted read-only (read-write for `compile-extras`, which writes its output there): continuo-dbt copies the team image's project directory under `/work`, lays the overlay over the copy and removes the paths the fix removes, so the overlay is the project under test throughout the pod and a team image needs no Dockerfile change to be verifiable.
  dbt still writes into its scratch folders, outside the copy.
  A fix that moves a file carries a reserved archive member, `.continuo/delete-paths` (one project-relative path per line): the unpacker never unpacks it, validates each path as it does a member (absolute, escaping, or a path the overlay also writes, as a file or as a folder of one, fails the Job), and writes the list, in order and without repeats, to the file `OVERLAY_DELETE_LIST` names (`/shared/overlay-delete-paths`, outside the overlay tree, set on the `overlay` initContainer of both the compile and the seed-build Job); continuo-dbt skips a listed path the copy does not hold and stops (exit 1, before the command) on one it cannot remove.
  An overlay with no such member writes no list and removes nothing.
  A team image without continuo-dbt fails the compile at its `compile` container, and the leg reports the version to rebuild on as its `error_detail` (see "An image without continuo-dbt").

  **Parse-export/rehearsal gate.**
  When `compile.requested:v1` carries a non-empty `candidate_schema` — release-controller always sets it, so this is the normal case — each context adds three init containers; with an empty `candidate_schema` the leg is skipped.
  `parse-<ctx>` (team image, the warehouse Secret) runs the project's resolved `parse` argv as it is with `DBT_TARGET_PATH=/parse-<ctx>-target`, exporting dbt's parse cache there (`partial_parse.msgpack`, which dbt writes on every successful parse whatever the `partial_parse` flag says).
  `parse-<ctx>-rehearsal` runs the identical argv again into the same target path, reading that cache as a run pod would, with `DBT_LOG_PATH=/dbt-target/parse-<ctx>-rehearsal-log`, `DBT_LOG_LEVEL_FILE=debug` and `DBT_LOG_FILE_MAX_BYTES=0`, so dbt writes its whole debug log to one `dbt.log` there, with no rollover at 10 MB that would move the start of the log, and its markers, into `dbt.log.1`; the candidate context adds `DBT_TARGET_SCHEMA=<candidate schema>` to both.
  `parse-<ctx>-check` (`s3-sidecar`, `python /parse_rehearsal_check.py`, `parse-<ctx>-target` and `dbt-target` read-only, env `PARSE_CONTEXT`, `PARSE_CACHE_PATH`, `PARSE_REHEARSAL_LOG`) then fails the pod, before the worker stages out a cache the run pods could never use: exit 46 when dbt wrote no cache in its target path, or one the check (another user) cannot read, 47 when the rehearsal wrote no log, or one it cannot read (a parse command run under a umask stricter than 022), and otherwise on one of three markers of the log, empirically pinned against `dbt-core==1.12.0b1` (`dbt/tests/test_parse_rehearsal.py`): 43 for "Partial parsing not enabled" (partial parsing disabled in the project), 42 for "Unable to do partial parsing" (the project re-parses under run-pod conditions), 45 when "skipping partial parsing" (a clean hit) is absent too.
  Each failure logs what is wrong and the log's lines that mention partial parsing.
  Any non-zero init container exit fails the whole compile Job, and so does an output the worker did not store (the `stage-out` step is then the failed container); the exit record names the first container that failed (`failed_container`), and `release-controller` maps every container of the parse-export leg (`compileleg.IsParseContainer`) to reject reason `parse_rehearsal_failed` rather than `compile_failed`, and the steps that move the pod's files (`compileleg.IsFileStep`: `stage-in`, `stage-out`, `outputs`, and `upload`, the main container of a compile Job an earlier version created before the upgrade) to `artifact_upload_failed`.

  **Parse-cache hydration.**
  The dbt pod `CreateQueryJob` builds gets, when `S3_BUCKET` is set, a `hydrate-parse-cache` init container (`parseCacheInitContainer`, the name `pkg/parsecache` declares): the `s3-sidecar` image's `python /parse_cache_fetcher.py`, with `PARSE_CACHE_S3_URI` and `PARSE_CACHE_DEST=/parse-cache/partial_parse.msgpack`, writes the release-proven partial-parse artifact into the `parse-cache` emptyDir, the team container's target folder (`withDbtScratch`), which it mounts at the directory of the project's resolved `partial_parse.msgpack` path (`compile.partial_parse_path`, else the directory of `compile.manifest_path`) and names to dbt by `DBT_TARGET_PATH`, so dbt looks for it there.
  The fetcher never fails the Job: it writes `hydrated` on its termination message when it wrote the cache, and `degraded:<reason>` (exit 0) when it falls back to a full parse, which the observer records as the attempt's `parse_cache` and `parse_cache_reason`.
  It fetches the prod-context artifact keyed by `(project, image_tag)` at `s3://<bucket>/<project>/parse-cache/<image>/partial_parse.msgpack` of its image (its digest when the dispatch carries one, else its tag).
  The recipes the worker follows leave the init container out and name the parse cache as an input the worker stages instead: a task's the prod-context artifact, a seed build's the release's candidate-context artifact (see "The worker's attempts").
  Both artifacts are produced by the compile Job's parse-export/rehearsal gate above.

  **Validation** (`buildValidationPodSpec`): the pod's one container, `dbt-job`, runs `VALIDATION_IMAGE`, the external `continuo-python-runtime-<engine>` image (PostgreSQL, Trino and DuckDB).
  The release and node of the outcome a validation records come from the deployment row itself, so the outcome never depends on a label that sanitising could alter.
  The container's command is set explicitly to `["continuo-runtime","validation-op"]` on every node type.
  That command dispatches on `VALIDATION_OP`, a value of the contract's `validation_op` vocabulary (`model.ValidationOp`, which `buildValidationPodSpec` switches on): **`build_from_sql`** (default) — reads the node's compiled SQL from `CANDIDATE_SQL_PATH` (`/candidate/compiled.sql`), points each schema-qualified table that `CANDIDATE_TABLES` lists at the candidate schema (a name with no schema and the engine's own relations are never moved: on postgres `information_schema` and any `pg_` schema, on trino `information_schema` and the `system` catalog, on duckdb `information_schema`, `pg_catalog` and the `system` and `temp` catalogs; the query is printed again with the engine's sqlglot dialect), refuses anything but one read query with exit 2 before it connects (one statement, a query or VALUES, nothing that writes: a data-modifying CTE, `SELECT … INTO`, DDL), and runs `CREATE TABLE <candidate>.<table> AS (<sql>) WITH NO DATA`.
  **`build_from_columns`** — the python-node equivalent: reads a JSON validation spec from `CANDIDATE_SPEC_PATH` (`/candidate/spec.json`), points each declared read at the candidate schema the same way and bind-checks it with EXPLAIN, and creates the empty typed table directly from the spec's output columns.
  **`build_from_prod`** — builds an empty table shaped like an existing prod table; a prod table it cannot read (one that does not exist yet, such as that of a dormant node no run has built) fails the node like any failure, and its descendants are skipped.
  execution-controller reports only the outcome; release-controller reads the op it chose to tell a failed build from production from a code failure (`upstream_build_from_prod_failed`).
  **`check_binds`** — a changed-closure `dbt-test` node's compiled assertion query, read from `CANDIDATE_SQL_PATH` and pointed at the candidate schema like `build_from_sql`, EXPLAINed instead of creating anything.
  **The staged file** (`stagedValidationPodSpec`): for `build_from_sql`, `check_binds` and `build_from_columns` the recipe names the node's `candidate_artifact_uri` as the required input `candidate`, which the worker stages into the emptyDir `candidate` (mounted read-only at `/candidate` by the runtime container) as `compiled.sql` or `spec.json`; it names no cache key, since each node's file is read by its one pod.
  A file that is not stored fails the worker's stage-in step, and the node fails with `candidate_object_missing: the node's compiled SQL or validation spec is not stored where its release says; a dbt node's compiled SQL is stored by its project's compile Job, so release the project again` (`model.ExitRecord.Facts`).
  `build_from_prod` is single-container and names no file.
  No dbt runs in the validation path.
  The runner prints the same sentinel-framed structured validation-result block (`status`/`message`/`failures`/`unique_id`, and an optional machine-readable `reason`) as its last stdout, which execution-controller stores as `run_results_uri` when the worker delivers the log — a frozen cross-repo wire contract with `continuo-python-runtime` (see `pkg/validationresult`).
  The candidate schema already exists by the time any validation Job runs (created by the schema Job that holds the leg behind its gate); the runner still calls `ensure_schema` as a second line of defense.
  Env vars set on every validation container: `DBT_TARGET_SCHEMA` (= candidate schema), `TABLE_NAME` (the node's `relation_name` from `validation.requested:v1` when set, else its `table_name`, so every op builds or checks the relation dbt writes, while the seed-build Job and production tasks keep `dbt --select <table_name>`), `RELEASE_ID`, `NODE_ID`, `PROJECT_NAME`, `SCHEMA`, `JOB_NAME`, `VALIDATION_OP`, `PROD_SCHEMA`.
  The warehouse connection arrives via `envFrom` of the Secret named by `VALIDATION_WAREHOUSE_SECRET`.
  The runtime container of a staged op gets its file's path (`CANDIDATE_SQL_PATH` or `CANDIDATE_SPEC_PATH`) and `CANDIDATE_TABLES` (a JSON array of `[schema, relation]` pairs, `[]` when empty) and no storage keys; only a `python-csv` node's runtime container keeps them, after every plain value, to read its CSV file's header.
  The chart's floor and default `validation.imageTag` is continuo-python-runtime v0.18.0, the first runner that reads a staged file and points its upstream tables at the candidate schema.
- `WorkerJobRecipe` — the recipes of the candidate schema's lifecycle and of the dependents drop, which the worker runs (`adapters/k8s/worker_job_recipe.go`).
  A schema Job runs the same `VALIDATION_IMAGE` under the same explicit command, with the warehouse Secret via `envFrom`, but with only `DBT_TARGET_SCHEMA` + `VALIDATION_OP` (`ensure_schema`/`drop_schema`) and no table, S3, or staged file — it runs one DDL statement through the engine adapter and exits.
  This component holds no warehouse connection of its own; the engine image owns the dialect.
  **The candidate schema guard** holds on both sides: `candidateSchemaNameRe` (`^_candidate_[a-zA-Z0-9_]+$`) refuses any other name before a recipe is written, permanently, and the engine image (continuo-python-runtime 0.17.0 and later, the chart's default `v0.18.0`) applies the same rule to every op that takes `DBT_TARGET_SCHEMA` (`ensure_schema`, `drop_schema` and the validation ops `build_from_sql`, `build_from_prod`, `build_from_columns`, `check_binds`), refusing any other name with exit 2 before it connects.
  So, with an engine image of 0.17.0 or later, neither a schema Job nor a validation Job can drop or build in a production schema such as `analytics`; `candidateSchemaNameRe` does not see the validation Jobs, whose `DBT_TARGET_SCHEMA` only the engine image checks.
  The runtime's `drop_dependents` takes no candidate schema: it drops only an object its request names and the warehouse lists as reading the seed.
  Each try of a schema Job is a deployment of its own (mode `schema_create` or `schema_drop`) with a Job name of its own (`ensure-schema-<schema>-<8 characters of its id>` / `drop-schema-…`), one container `schema-job`, labelled `app=continuo-schema-op` (never `app=dbt-job` or `mode=validation`, so the Job watch never sees it; the chart's NetworkPolicy lets these pods reach the bundled warehouse by that label), with a start timeout of `JOB_START_TIMEOUT_SECONDS` and a deadline five minutes longer, so a hung DDL pod is ended by Kubernetes and its try fails.
  The worker must create a try's Job within a minute of execution-controller writing its Run (`model.SchemaJobStartWithin`), so a worker that does not answer fails the try 30 seconds after that.
  The dependents drop's recipe is one container `drop-dependents` running `VALIDATION_OP=drop_dependents`, `PROD_SCHEMA`, `TABLE_NAME`, `DROP_DEPENDENTS_OBJECTS` (a JSON array of `<schema>.<name>`), `NODE_ID` and the warehouse Secret, labelled `app=continuo-dependents-drop`, with a start timeout of 20 seconds and a deadline of 30, so even a drop that runs to its deadline answers within the 55 seconds its seed load's report waits, unless a worker whose clock runs slow creates the Job late (`workerprotocol.ClockOffsetLimit`), when its late answer changes nothing.
  No stream consumer waits for one of these Jobs, so every consumer runs with the ordinary 60s handler budget, a 3-minute heartbeat budget and a derived reclaim gate of 2 minutes.

Engine adapter authors use `continuo_engine_contract.testing.conformance` from the external `continuo-python-runtime` repository.
Every adapter runs `StartupConformance`: behind a loopback port that refuses connections for 3 s and then forwards to the real engine, `from_env` must return an adapter that answers `SELECT 1`, since a Job pod's first connections are refused until the cluster's NetworkPolicy engine has admitted the pod.
It takes `warehouse_address` and `adapter_from_env` fixtures.
The opt-in table-introspection, append and upsert capabilities have their own classes, which take connected `adapter` and temporary `schema` fixtures.
The published contract wheel includes this test support; its pytest and PyArrow dependencies are declared in the optional `continuo-engine-contract[testing]` extra.
Runtime contract imports do not import the testing modules.

### Dependents check

A seed's full refresh creates the seed's table again, which on a schema-bound warehouse drops every object that reads the table and on a late-binding one can leave those objects stale.
`run-controller` therefore sends such a load's dispatch with a `dependents_check`, in `check` mode on every warehouse, and the seed-build leg's request may carry one per seed (see `docs/arch/components/run-controller.md`, "Seed reloads", and `docs/arch/components/release-controller.md`).
execution-controller runs it in the seed's own pod, so the gap between the check and dbt's drop stays short.

**Checking the dispatch.**
`model.DispatchProblem` records an attempt failed `invalid` / `malformed_dispatch` at once, before any Job, when its `dependents_check` is on a node type other than `dbt-seed`, names a mode other than `check` or `report`, an `engine_family` that is not `schema_bound` or `late_binding`, or a `relation` that does not split on its first dot into a schema and a table.

**The init container** (`dependentsCheckInitContainer`, `adapters/k8s/dependents_check.go`).
The dbt pod builder (`dbtPodSpec`) appends it to a production seed pod after every other init container (after `continuo-dbt-setup`, and after `hydrate-parse-cache` on execution-controller's own Job path; the recipe the worker follows has no `hydrate-parse-cache`, the worker's `stage-in` step running first instead), so it runs last before the team's dbt container.
It is named `dependents-check`, runs `VALIDATION_IMAGE` under the validation runner's command (`continuo-runtime validation-op`) with the warehouse Secret (`VALIDATION_WAREHOUSE_SECRET`) through `envFrom`, and gets the env `VALIDATION_OP=dependents_check`, `DEPENDENTS_CHECK_MODE` (`check` or `report`), `DEPENDENTS_CHECK_ENGINE_FAMILY`, `PROD_SCHEMA` and `TABLE_NAME` (the relation split on its first dot), `DEPENDENTS_CHECK_ALLOWED` and `DEPENDENTS_CHECK_ACKNOWLEDGED` (JSON arrays, `[]` when empty) and `NODE_ID` (the lowercased `<schema>.<table>`).
A missing `VALIDATION_IMAGE` or warehouse Secret, or a relation that does not split, refuses to build the Job with an error wrapping `events.ErrPermanent`, so the attempt fails `invalid` / `malformed_dispatch`.
The runner lists every object that depends on the seed's table (on Postgres from the system catalogs, recursively; on Trino by scanning `information_schema.views`, and on DuckDB `duckdb_views()`, following views through views), marks each one `allowed` when it is in `allowed` or `acknowledged`, and prints one result block with `op` `dependents_check`, `drop_semantics` (the adapter's family), `completeness` (`exact` or `best_effort`), `checked` and `dependents` (each `schema`, `name`, `kind`, `owner`, `depth`, `allowed`).
The warehouse Secret's role must be able to read the system catalogs and, on Trino and DuckDB, the views that read the seed, or the dependents check reports the warehouse unreachable; on Trino and DuckDB it must also be able to drop the views an operator acknowledges, or each such drop fails with the warehouse's error.

- **`check` mode** (every production full refresh of a seed): the runner's exit code is the container's.
  A dependant outside the allowed set stops the load with status `error` and reason `unowned_dependents`; an adapter whose drop family differs from `DEPENDENTS_CHECK_ENGINE_FAMILY` stops it with `engine_mismatch`; a warehouse it cannot connect to fails it with `warehouse_unreachable`.
  A stop fails the init container, so the pod never reaches dbt and the table is left as it was.
  execution-controller maps the block's reason (`model.ReasonFromResultBlock`) to the attempt's failure: `invalid` / `unowned_dependents` and `invalid` / `engine_mismatch`, which `run-controller` never retries, and `infra` / `warehouse_unreachable`, which it retries within the task's budget.
- **`report` mode** (a seed-build leg; `run-controller` plans `check` for every production full refresh of a seed): the container runs the runner as its one plain command too.
  The runner (continuo-python-runtime 0.17.0 and later; the chart refuses to render an older `validation.imageTag`) exits 0 in report mode by itself, so only a failure below its own code (a crash before it starts, an out-of-memory kill) fails the container, and with it the load.
  Its block is recorded and never decides a reason.

**Findings.**
A production attempt and a seed-build leg's node run on the worker, whose exit record carries the `dependents-check` container's result block on that container's end; the worker reports read it there (`workerreports.Service.printedFacts`, `model.ReadDependentsCheck`).
For a Job execution-controller created itself, a production attempt's or a seed-build leg's (see "The worker's attempts"), the observer reads the `dependents-check` container's log separately from the main log (see "The log") with the same `model.ReadDependentsCheck`.
Either way execution-controller keeps the findings as the attempt's `DependentsCheck` fact (`deployments.facts`; the first findings recorded stay).
The final report of the attempt carries them as `dependents_check` on `task.status.updated:v1`.

**The dependents drop** (`model.Deployment.DependentsDropDue`, `service/workerjobs`, `service/dependentsdrop`, `adapters/k8s/worker_job_recipe.go`).
A late-binding warehouse leaves the objects that read a seed's table in place when a full refresh creates the table again, where a schema-bound warehouse's cascade drops them inside the load.
So once a production attempt the worker ran, whose dispatch carries a `check`-mode dependents check on `late_binding` with `acknowledged` objects, has succeeded, and its findings hold no drops yet, the transaction that stores its exit record writes the dependents drop's try (mode `dependents_drop`, `job_params.drop_for` naming the attempt, with the seed's `schema` and `table` and the acknowledged `objects`, lowercased `<schema>.<name>`) with its Run intent to the same worker, whose start-by time is 15 seconds away (`model.DependentsDropStartWithin`, so a worker whose clock runs fast by as much as `workerprotocol.ClockOffsetLimit` allows, 10 seconds, still finds the Run in time), and keeps the attempt's report back.
The drop's recipe is one container `drop-dependents` running `VALIDATION_IMAGE` with `VALIDATION_OP=drop_dependents`, `PROD_SCHEMA` and `TABLE_NAME` (the seed's relation), `DROP_DEPENDENTS_OBJECTS` (the objects, a JSON array), `NODE_ID` and the warehouse Secret, its Job named `drop-dependents-<schema>-<table>-` and the first 8 hex characters of the try's id and labelled `app=continuo-dependents-drop`, with a start timeout of 20 seconds and a deadline of 30.
The runner lists the seed's dependents once and drops each requested object it still lists, deepest first, and skips any other, so it never drops an object it cannot tie to the seed.
Its block (`op` `drop_dependents`) names the objects `dropped`, `skipped` and `failed` (with each failure's first line); a block whose `reason` is `drop_failed` still names the others.
The drop's exit record ends the drop and settles the attempt with one outcome per object from that block (`dependentsdrop.Result`, `Deployment.RecordDrops`), read even when the drop's Job failed: `dropped`, `skipped` or `failed` with its `error`.
A drop whose block names no object (it failed, printed no drop block, or tried no object because the warehouse was unreached or its listing failed), or that could not be written, records every acknowledged object `failed` with why, logged at WARN; one still unanswered 55 seconds after it was written is given up on by `workerreports.Service.SettleOverdueDrops` (every 5 seconds), its unsent Run withdrawn (`drop_overdue`) or a Stop of it written, each object `failed` with `the dependents drop did not answer within 55s`.
A drop never fails the attempt, whose load succeeded.
A load that failed drops nothing, as a failed load's transaction rolls a schema-bound warehouse's cascade back.

**The seed-build leg.**
A `seed.build.requested:v1` seed entry with a `dependents_check` gets the same init container in its seed-build pod (`buildSeedBuildPodSpec`), always in `report` mode whatever the request names, so the leg's result never depends on it; it checks the seed's production relation.
Its findings are recorded on the row and sent on the seed's `per_node` entry of `seed.build.completed:v1` as `dependents_check`.
No drop runs for a seed-build leg.

### K8s client configuration

**Job pod security** (`jobPodSpec`, `restrictedSecurityContext` and the profiles, `adapters/k8s/jobs_create.go`).
Every pod spec the adapter builds, whether the worker creates its Job from a recipe or execution-controller creates it itself, starts from `jobPodSpec`: `restartPolicy: Never`, `serviceAccountName` the Job ServiceAccount `JOB_SERVICE_ACCOUNT` (which `config.Load` requires; the chart's `execution.jobServiceAccount`, default `continuo-job`, compose and `tests/e2e/k8s/job-service-account.yaml` create it with no Role or RoleBinding and `automountServiceAccountToken: false`), `automountServiceAccountToken: false`, and the pod-level `runAsNonRoot` and `seccompProfile: RuntimeDefault`.
No Job pod therefore holds a Kubernetes token.
Every container carries Kubernetes' Restricted settings itself (`restrictedSecurityContext`: `capabilities: drop: [ALL]`, `allowPrivilegeEscalation: false`, `seccompProfile: RuntimeDefault`, `runAsNonRoot`) through one of two profiles, and sets no `workingDir`, so it starts in the folder its image names:

- `nonroot` (`nonrootProfile`), every container of continuo's own images (the validation runtime, s3-sidecar, continuo-dbt): uid 65532 and a read-only root filesystem, since each writes only into the pod's emptyDirs and its termination message.
- `base`, every container of a team's image: the user the image names, never one continuo forces, which must be a number other than 0.
  `baseProfile` adds a read-only root filesystem, for a container that has a scratch folder for every place it writes: each dbt container (its target in `DBT_TARGET_PATH` and its log in `DBT_LOG_PATH`, both emptyDirs) and the compile extras (which write only into `/shared`).
  `baseProfileWritableRoot` keeps it writable for a Python node's container, whose code writes where it chooses.
  Because a command-line option wins over those variables, a dbt-commands node command (`run`, `seed`, `snapshot`, `test`, `build`, `full_refresh`, `seed_full_refresh`, `seed_build`) that names `--target-path` or `--log-path`, or `--partial-parse-file-path` (dbt would read another parse cache than the one in its target folder), stops execution-controller at boot, as a `compile` command that names `--target-path` or `--log-path` does, and as a `compile.manifest_path` directly under `/` or a folder the dbt container mounts itself does (`commandcfg.ReservedTargetDirs`: `/tmp`, `/dbt-logs`, `/work`, `/continuo-bin`, `/shared`; `TestEveryFolderTheDbtContainerMountsIsRefusedAsAManifestDirectory` pins it to the mounts of every Job pod), since the target folder's emptyDir is mounted at that directory and Kubernetes refuses two volumes at one path.

Every container with a read-only root filesystem, of either profile, gets a `/tmp` of its own (`withTmps`, which each pod builder calls last: the emptyDir `tmp-<container>`, which no other container mounts), for a library that writes a temporary file.
The kubelet checks `runAsNonRoot` against the image's user when it creates the container: an image whose user is a name (it cannot check a name is not root) or root (user 0, or no `USER`) waits on `CreateContainerConfigError`, and the observer fails the attempt `start` `image_user` (see start errors below).
Tests hold the rules for every Job kind (`jobPodSpecKinds`): `TestEveryJobPodMeetsTheRestrictedPodSecurityStandard` runs each pod spec through Kubernetes' own Pod Security evaluator (`k8s.io/pod-security-admission/policy`) at the Restricted level, others check the ServiceAccount and token, each container's settings and profile, the dbt containers' scratch folders, each read-only container's own `/tmp` and that no container names an environment variable twice, and AST guards fail a `corev1.PodSpec` built outside `jobPodSpec`, a `corev1.SecurityContext` built outside `restrictedSecurityContext` and any `WorkingDir` in the adapter's code.

`NewK8sClient` uses `KUBECONFIG` when set (local / docker-compose).
If `KUBECONFIG` is not set it falls back to `rest.InClusterConfig()` for pod deployments with a ServiceAccount.
Either way it hands the clientset to `NewK8sClientFor`, which builds the `K8sClient` over any `kubernetes.Interface` with the finished-Job TTL (`config.JobTTL`, from `JOB_TTL_SECONDS`) in whole seconds, the `TTLSecondsAfterFinished` of every Job `CreateQueryJob` creates (see "The worker's attempts" for which Jobs those are).

### S3

Two upload keys per attempt, each independently soft-failing to an empty key so S3 unavailability never changes an attempt's recorded outcome:
- `logs/task-executions/{artifact_path}/{execution_id}.log` — the full pod log with any structured-result sentinel block stripped.
  `artifact_path` addresses which Job produced the object: a Job that ran a node is addressed by that node, `{project_name}/{schema_name}/{table_name}`; the compile Job runs no node and carries neither schema nor table, so it is addressed by its project and leg, `{project_name}/compile` — addressing it as a node would leave both segments empty, which MinIO rejects as an invalid object name while AWS S3 accepts it, losing the compile log (including a *failed* compile's log) only on installs backed by the bundled MinIO.
- `run-results/task-executions/{artifact_path}/{execution_id}.json` — the structured sentinel-framed result block, uploaded only when the pod printed one (validation pods and python-family production containers always print one; dbt containers never do).

More keys address the compile leg's dbt artifacts, built by `service/artifacts` so the compile handler and the k8s adapter never drift apart, which execution-controller writes from the outputs the worker stages out (each member of the compiled code archive as `s3://<bucket>/<project>/<release_id>/compiled/<unique_id>.sql`, `.py` for a Python model): `s3://<bucket>/<project>/<release_id>/manifest.json` (the release's compiled manifest, fetched later by `topology-controller`), `s3://<bucket>/<project>/<release_id>/compile-extras.json` beside it (the compile extras, also read by `topology-controller`) and the parse-cache artifacts — `s3://<bucket>/<project>/parse-cache/<image>/partial_parse.msgpack` (prod context, keyed by project + image: `<image>` is the image's digest with `-` for `:` (`sha256-<hex>`) when the release named one, so two images that share a tag never share a cache, else its tag) and `s3://<bucket>/<project>/<release_id>/partial_parse.candidate.msgpack` (candidate context, a sibling of that release's manifest).
Each of these objects carries, as its metadata `continuo-stamp`, the stamp the worker made of it when it staged it out, which `Fetch` hands back to the worker beside the file.

Uploads run for every attempt whose pod started a container, succeeded as well as failed: the pod is garbage-collected at the Job's TTL, so an unuploaded log reduces a finished run to timings with no evidence.
The observer reads the log and uploads both objects outside any transaction, under a 20-second budget, before the transaction that records the attempt; an attempt whose log key is already recorded is not uploaded again.
`{execution_id}` is the deployment's id, so every attempt of a task has keys of its own; the attempt's reports carry the keys as `log_s3_key` and `run_results_uri`.
Operators should set an S3 lifecycle policy on the `logs/` prefix — volume scales with topology width × run frequency.

Uploads go through the `pkg/objectstore` client `main` builds: static credentials when `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` are both set, the AWS SDK's default credential chain otherwise.
execution-controller refuses to start when the default chain cannot be loaded.

The Job pods it creates or writes a recipe of run under the Job ServiceAccount `JOB_SERVICE_ACCOUNT` (Job pod security, above), and get the S3 key pair by reference, never as values (`s3CredEnvVars`); the only containers that reach S3 themselves are the `hydrate-parse-cache` init container of a task's Job execution-controller creates itself and a `python-csv` node's run and validation container, which read their own CSV source, since the worker stages every other file: with `JOB_S3_SECRET_NAME` set, every container that reaches S3 gets `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` as `secretKeyRef`s to that Secret's keys `JOB_S3_ACCESS_KEY_ID_KEY` and `JOB_S3_SECRET_ACCESS_KEY_KEY` (default `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`), beside `S3_ENDPOINT_URL` and `AWS_DEFAULT_REGION`; with it unset they get no key and the SDK's default chain applies.
execution-controller refuses to start when it holds static S3 keys (as variables or `_FILE` files) and `JOB_S3_SECRET_NAME` is unset.
The chart sets the three from `execution.jobS3Secret`, by default the chart's own S3 Secret; the e2e harness applies `tests/e2e/k8s/job-s3-secret.yaml` (`continuo-job-s3`).

## Processing Logic

### On `task.dispatch:v1`

`TaskDispatchHandler` runs exactly one attempt per `(task_id, attempt)`, however often its dispatch is delivered: `run-controller` sends an attempt again whenever it heard nothing of it within its window, and the relay can republish a row.
One transaction:

```
1. Dedup check via pkg/messageprocessing against message_processing
   (message_id, stream_name, and the carried outbox_entry_id)
   → if already present: commit the empty transaction and ACK
2. Read what is held of the attempt: its production row, locked
   (LoadByTaskAttempt over uq_deployments_task_attempt); when there is none,
   whether a later attempt of the task has a row (HasAttemptAfter)
3. Neither held: take the run's hold shared (HoldRunForDispatch, its own
   statement), then read the fence (cancelled_runs)
   → fenced: answer the dispatch without a Job (model.DecideFenced, see the
     second table below), mark the dedup row completed and commit
4. Read whether the command can run (model.DispatchProblem), whether the
   dbt-commands configuration refuses it (a full_refresh whose block defines
   no command for it, TaskDispatchHandler.fullRefreshProblem), and whether the
   Job watch's cache holds a Job of the dispatched name labelled with this task
   and attempt, or a pod of it that has not finished
5. Decide (model.DecideDispatch), first match wins — see the table below.
   A decision to refuse the attempt for the configuration is taken again
   from a live read of the Job and its pods past the cache
   (JobLookup.ObserveLive): a Job of the attempt found there is adopted, a
   pod of it that has not finished is waited for, and a read that fails ends
   the handler with the error, so nothing is written and the message is
   delivered again. An attempt that would be reported lost reads no Job: it
   is claimed from the tenant's worker instead (see "The worker's attempts")
6. Write what the decision says: a new row with its first report, or the held
   row's last report again; the report goes to execution_outbox and is kept as
   the row's last_report
7. Mark the dedup row completed and commit
```

| Held | Decision | What is written |
|---|---|---|
| a row of this attempt | answer with its last report (`ResendReport`) | the row's `last_report` written to the outbox again (an attempt with none yet is reported `queued`); nothing else changes, so a repeated dispatch never creates a second attempt |
| no row of it, but a row of a later attempt of the task | ignore (`IgnoreOlder`) | nothing: `run-controller` has moved past this attempt |
| a command that cannot run | refuse (`RefuseInvalid`) | a row created `failed` with its outcome recorded and a `failed` report: `invalid` / `invalid_node_type` for a node type the vocabulary does not declare or for `unknown-external`, which is never run (`model.DispatchProblem`), `invalid` / `malformed_dispatch` for a `known_status` that is not `dispatched`, `queued` or `running`, a `job_name` that is not a Kubernetes name of 1 to 63 characters, an empty `image_tag`, a `timeout_seconds` below 1, a malformed `dependents_check` (see "Dependents check"), `overrides_full_refresh_setting` on a node that is not a `dbt-seed`, or an unknown `operation` |
| a Job of the name labelled with this task and attempt, but no row | adopt the Job (`AdoptJob`) | the row rebuilt from the dispatch as `starting` (it holds Job capacity; the observer follows the Job to its end), and a `queued` report; logged at WARN |
| nothing, `known_status` is `dispatched`, and the configuration does not refuse the command | create the attempt (`CreateAttempt`) | a `pending` row for the dispatcher to launch, stored with the dispatch's tenant, and a `queued` report |
| nothing, `known_status` is `queued` or `running` or the configuration refuses the command, no Job of the attempt, but a pod of it that has not finished (its Job was deleted without its pods) | wait for the pod (`AwaitUnfinishedPod`) | nothing, logged at ERROR: the pod may still write its table, and `run-controller` asks again |
| nothing, `known_status` is `dispatched`, the configuration refuses the command, and neither the cache nor a live read of the API shows a Job or an unfinished pod of the attempt | refuse (`RefuseInvalid`) | a row created `failed` with its outcome recorded and a `failed` report: `invalid` / `seed_full_refresh_undefined` or `invalid` / `full_refresh_undefined` for a `full_refresh` of a seed or a model whose governing dbt-commands block defines no `seed_full_refresh` or `full_refresh` command (`TaskDispatchHandler.fullRefreshProblem`) |
| nothing, `known_status` is `queued` or `running`, and the tenant has a worker | claim it (`ReportLost`, answered by `TaskDispatchHandler.claim`) | a row created `starting` and assigned to the tenant's worker (`model.NewClaimedDeployment`), holding Job capacity, a `queued` report, and a Claim intent of the attempt for that worker, all in the one transaction; the channel `worker_intents` is notified after the commit. The worker answers with the attempt's progress and exit record, or with the ending `unknown_attempt`, which ends it `infra` / `attempt_lost`. No Job is read from Kubernetes |
| nothing, `known_status` is `queued` or `running`, and the tenant has no worker | report it lost (`ReportLost`, answered by `TaskDispatchHandler.reportLost`) | a row created `failed` and a `failed` report, `infra` / `attempt_lost`: `run-controller` knows the attempt as acknowledged, yet neither its record nor its Job exists, and no worker of the tenant could hold it; logged at ERROR. No Job is read from Kubernetes |

The two refusals sit at different steps.
A problem of the command itself can never have produced a Job, so it refuses the dispatch before any Job or pod is looked at.
A refusal of the dbt-commands configuration depends on the file the process loaded, which can change between the creation of a Job and a later dispatch of the same attempt (one whose record was lost): it only stops a Job from being created, so a Job of the attempt is adopted and an unfinished pod of it waited for first, and `run-controller` never releases the node's write lease while a pod made under the earlier configuration may still write.
An acknowledged attempt the configuration refuses, with nothing of it in the cache, is claimed from the tenant's worker like any other.

A dispatch of a fenced run that holds no row of its attempt, nor of a later attempt of its task, creates no Job.
`model.DecideFenced` decides from whether a Job of the attempt exists (the cache, then a live read) and whether a pod of it has not finished:

| Found | Decision | What is written |
|---|---|---|
| a Job labelled with this task and attempt | stop it (`StopAdopted`) | the row rebuilt from the dispatch and moved to `terminating` with the stop recorded, and a `queued` report; the observer deletes the Job and reports the attempt `stopped` once its pods are gone |
| no Job, but a pod of the attempt that has not finished | wait for the pod (`AwaitFencedPod`) | nothing, logged at ERROR; the cancel `run-controller` sends again names the attempt |
| neither | store it stopped (`StoreStopped`) | a row created `done` with the outcome `stopped`, never deployed, and a `stopped` report |

The run's hold makes the fence and a dispatch of the same run meet.
A dispatch that may store an attempt takes the run's advisory lock shared, as a statement of its own, before it reads the fence; the fence takes the same lock exclusive before it inserts the fence row and locks the run's rows.
Under READ COMMITTED each statement reads what was committed when it starts, so a fence waits for every dispatch of the run in progress and then sees and stops the rows they stored, and a dispatch that comes during a fence waits for it and then sees the fence.
The lock is `pg_advisory_xact_lock[_shared]` on two keys, a fixed lock space and `hashtext` of the run id; two runs whose hashes collide only serialise each other.

Only a dispatch `run-controller` still knows as `dispatched` creates an attempt, so an acknowledged attempt is never run a second time because of a question.
A new row is inserted with `AddAttempt` (`INSERT … ON CONFLICT (task_id, attempt) … DO NOTHING`); when another replica's delivery of the same attempt stored its row first, the handler answers with that row's report instead.
A refused or lost attempt is a `failed` row with its outcome recorded, so a later dispatch of it finds the row by `(task_id, attempt)` and is answered with the same report.
Such a row carries the dispatch's `job_name` but never created a Job (its `deployed_at` stays `NULL`), so it is never taken for the owner of that name's Job: the observer's lookups by Job name skip it.

### On `run.cancelled:v1`

`RunCancelledHandler` fences the run and stops its work.
`run-controller` sends a cancel once with no attempt named, in the transaction that cancels the run, and again, naming the attempts it asked to stop and has heard nothing of, for as long as those attempts stay unanswered.
One transaction:

```
1. Dedup check on the carried outbox_entry_id (DedupWithOutboxEntryID)
   → if already present: commit the empty transaction and ACK
2. Take the run's hold exclusive (HoldRunForFence, its own statement): wait
   for every dispatch of the run that may be storing an attempt
3. Insert the fence: INSERT INTO cancelled_runs … ON CONFLICT (run_id)
   DO UPDATE SET cancelled_at = now()
4. Lock every production row of the run that has not ended (LockOpenOfRun:
   pending, reserved, starting, running or terminating, FOR UPDATE over
   idx_deployments_open_by_run), waiting for a row a launch holds, and stop
   each:
   - assigned to the worker (stopOnWorker, no Kubernetes call):
     - its Run intent has no number → the Run withdrawn (withdrawn_because
       run_cancelled), the row done, outcome stopped, and a stopped report
     - otherwise → terminating (one already terminating stays so), the stop
       recorded, and the attempt named in its worker's StopRun
   - pending or reserved (no Job recorded) → its attempt's Job is looked for
     in the run's read of the API and model.DecideFenced decides
     (Deployment.StopBeforeLaunch):
     - a Job of the attempt (a launch created it and was lost before its
       commit) → adopted: terminating, deployed_at set, the stop recorded;
       its Job is deleted after the commit
     - no Job, but a pod of the attempt that has not finished → nothing
       written, logged at ERROR; run-controller's next cancel stops it
     - neither → done, outcome stopped, the stop recorded, and a stopped
       report
   - starting or running (Deployment.Stop) → terminating, the stop recorded;
     its Job is deleted after the commit
   - terminating → keeps the reason it was ended for and gains the stop
5. For each attempt the cancel names that step 4 did not stop:
   - a row of it that has ended → its last report written again
   - no row, but a Job of the attempt in the run's read of the API → the row
     rebuilt (under the cancel's tenant) and moved to terminating with the stop recorded; its Job is
     deleted after the commit
   - no row, no Job, but a pod of the attempt that has not finished →
     nothing written, logged at ERROR; run-controller's next cancel names it again
   - neither, and the tenant has a worker → the row rebuilt terminating on
     that worker (model.NewStoppingOnWorker: the stop recorded, no start_by)
     and named in the worker's StopRun; only the worker's answer settles it
   - neither, and no worker → a row created done, outcome stopped, and a
     stopped report, both under the cancel's tenant
6. Write one StopRun per worker that runs an attempt of the run (AddStopRun:
   the run and the attempts, no number; a repeated cancel adds attempts to
   the unsent row; once one was sent, it writes nothing for attempts a sent
   row named and a new row naming only the others)
7. Mark the dedup row completed and commit; then notify the channel
   worker_intents naming each such worker, and delete, with foreground
   propagation, the Job of every row execution-controller runs itself that
   moved to terminating
```

The run's read of the API (`RunJobLookup.ObserveRun`) is taken once per cancel, the first time a row or a named attempt needs it, and only after `LockOpenOfRun` returned: a launch that held a row has committed or rolled back by then, and no launch can create a Job of a locked row after it, so the read shows every Job of a waiting row's attempt.
It selects `run-id=<run>,!continuo.dev/worker`, so it never reads a Job of the worker, and costs two LISTs whatever the number of rows, which keeps the fence within its handler's time limit for a run with many waiting rows.
A Job whose deletion fails is logged and left to the observer, which deletes the Job of a `terminating` row again whenever it observes it.
Each such row's attempt is reported `stopped`, or with what it reached first, by the observer once its pods are gone (see "Observer"); an attempt named in a StopRun is settled by the worker's exit record, or, while its worker stays offline, once no pod of it can run (see "The worker's attempts").
A launch that holds a reserved row when the fence arrives is waited for: the fence then finds the row `starting` and stops its Job.
The handler's stops are counted in `continuo_attempts_stopped_total` once the transaction commits.

Every other gate reads the fence:

| Gate | A fenced run |
|---|---|
| `TaskDispatchHandler` | a held row is answered with its last report; otherwise no Job is created (see "On `task.dispatch:v1`") |
| The claim (`reserveNextQuery`) | a production row of a fenced run is never due, so no Job capacity is taken for it |
| The launch (`Dispatcher.launch`) | re-reads the fence under the row lock; a fenced reserved row creates no Job, and a live read of its attempt's Job decides (`model.DecideFenced`): a Job that exists is adopted, the row moves to `terminating` and the Job is deleted once the launch commits (`DispatcherConfig.Terminator`; the observer deletes it again if that fails); with neither a Job nor an unfinished pod the row ends `done`, outcome `stopped`, with a `stopped` report; an unfinished pod without its Job leaves the row reserved, logged at ERROR, for the fence of `run-controller`'s next cancel; a read that fails fails the launch |
| The observer | deletes a live Job of a fenced run that no row deploys (`reapUnowned`); settles each stopped attempt and reports it `stopped` once its pods are gone |

A warehouse statement a deleted pod sent may outlive the pod: the fence and the Job deletion stop the pod, not the statement.

The cancelled-runs sweeper deletes the fences older than the 30-day replay horizon (`pkg/domain/model.ReplayHorizon`) every hour.
Every cancel of a run stamps its fence again, so a run `run-controller` still sends cancels for keeps its fence.

### Deployment state machine

A `deployments` row moves through the states below.
Exactly `reserved`, `starting`, `running` and `terminating` hold Job capacity; a row in any other state holds none.
`domain/model/status.go` declares the states, the in-flight set and the allowed moves, and `TestExecutionSchemaMatchesContract` pins the migration's `CHECK` constraint and the in-flight index to them.

| State | Meaning | Holds Job capacity |
|---|---|---|
| `pending` | Accepted and waiting for Job capacity; due once `next_attempt_at` has passed | no |
| `blocked` | A candidate node whose in-set upstreams have not all settled `ok` | no |
| `gated` | A release check leg's row waiting for its candidate schema: once the schema Job created it, the row queues as it would have without the gate (`blocked` with in-set upstreams, else `pending`), and when the create's tries are spent it ends `skipped` | no |
| `reserved` | A claim took Job capacity for the row; the launch has not handed it to the worker yet (or, on execution-controller's own Job path, recorded its Job) | yes |
| `starting` | Handed to the worker, which may create the Job until the row's start-by time (`deployed_at` is set once it accepts the Run), or, on execution-controller's own Job path, the Job exists; its main container has not been seen to start | yes |
| `running` | The Job's main container started, as the worker's Progress reports or, on execution-controller's own Job path, the observer sees | yes |
| `terminating` | A stop is under way: a cancel's StopRun asks the worker to stop the attempt, or execution-controller ended an attempt on its own Job path itself — a start error, the start timeout, or the stop of a fenced run — and deleted the Job; the row keeps its Job capacity until every pod of the attempt is gone | yes |
| `done` | The attempt ended, its `outcome` is recorded and its Job capacity is free; a pending or reserved row of a fenced run whose attempt has neither a Job nor an unfinished pod ends here with the outcome `stopped`, without a Job | no |
| `failed` | The row never got a Job: a dispatch that cannot run or an acknowledged attempt with no row of a tenant with no worker (both recorded at once by the dispatch handler), a permanent deploy error (a Job of another task or attempt holding the name, however it was found, included), every creation try spent (for a production attempt on execution-controller's own Job path, with a live read of the API finding no Job of it), or a `job_params` document that cannot be read | no |
| `skipped` | A candidate node that did not run because an in-set upstream failed | no |

```mermaid
stateDiagram-v2
  [*] --> pending: task.dispatch:v1 attempt accepted<br/>(or a candidate node with no in-set upstream)
  [*] --> starting: task.dispatch:v1 attempt whose Job exists<br/>without a row (the Job is adopted)
  [*] --> terminating: an attempt of a fenced run whose Job exists<br/>without a row (adopted to be stopped)
  [*] --> done: an attempt of a fenced run with neither row nor Job<br/>(outcome stopped)
  [*] --> failed: task.dispatch:v1 that cannot run,<br/>or an acknowledged attempt that is lost
  [*] --> blocked: candidate node with in-set upstreams
  [*] --> gated: a leg row held for its candidate schema
  gated --> pending: the candidate schema exists<br/>(no in-set upstream)
  gated --> blocked: the candidate schema exists<br/>(in-set upstreams)
  gated --> skipped: the candidate schema could not be created
  blocked --> pending: every in-set upstream settled ok
  blocked --> skipped: an in-set upstream failed
  pending --> reserved: a claim takes Job capacity
  pending --> done: the fence stops it, with neither a Job<br/>nor an unfinished pod of its attempt (outcome stopped)
  pending --> terminating: the fence stops it, and a Job of its attempt<br/>no launch recorded exists (adopted, then deleted)
  reserved --> done: the fence or the launch stops it, with neither<br/>a Job nor an unfinished pod of its attempt (outcome stopped)
  reserved --> terminating: the fence or the launch stops it, and a Job<br/>of its attempt no launch recorded exists (adopted, then deleted)
  reserved --> starting: handed to the worker, or, on the own Job path<br/>of execution-controller, the Job was created<br/>(a Job of the same task and attempt counts as created,<br/>one found by the live read after the last creation try failed included)
  reserved --> pending: transient deploy error with creation tries left<br/>or a reservation older than 2 min
  reserved --> failed: permanent deploy error,<br/>creation tries spent<br/>(on the own Job path, a production attempt: and no Job found by a live read),<br/>or job_params not deployable
  starting --> running: the main container starts<br/>(the worker reports it, or the observer sees it)
  starting --> terminating: a start error, the start timeout<br/>or the fence (execution-controller deletes the Job),<br/>or a cancel sends the worker a StopRun
  starting --> done: the attempt ended before it was seen running
  running --> terminating: execution-controller deletes the Job,<br/>or a cancel sends the worker a StopRun
  running --> done: the attempt ended
  terminating --> done: every pod of the attempt is gone
  done --> [*]
  failed --> [*]
  skipped --> [*]
```

A candidate row that fails at dispatch records `outcome=failed` together with `failed`, so the per-release gate counts it as settled.
`done` is the only state the observer moves a started row to; it sets the `outcome` (`ok`, `failed` or, for a production attempt asked to stop that did not end on its own first, `stopped`) in the same transaction, which, for a production attempt, also writes its final report.
Only a production row is ever stopped (`Deployment.Stop` and `Deployment.StopBeforeLaunch` refuse a release leg's).
`Deployment.Stop` refuses a pending or reserved row, which records no Job although a launch lost before its commit may have created one; `Deployment.StopBeforeLaunch` stops such a row from a look for its attempt's Job.

### Deploy dispatcher (claim, then launch)

`deployer.Dispatcher` (worker `deploy_dispatcher`) admits deployments to Job capacity.
Two phases run back to back, each in its own transaction scope:

```
Claim (ONE transaction)
  1. SELECT … FOR UPDATE on the admission_capacity row of scope 'global'
     (every replica's claim serialises on this lock)
  2. in_flight = count of deployments in reserved | starting | running | terminating
     headroom  = min(MAX_CONCURRENT_JOBS - in_flight, 50)
     if headroom <= 0: commit and stop (pending rows wait for Job capacity)
  3. Pick the next `headroom` due rows (status='pending' AND next_attempt_at <= NOW(),
     never a production row of a run in cancelled_runs) in fair order and mark
     them reserved
  4. Commit — the lock is released before any Job is created

Launch (ONE transaction PER reserved row)
  a. Lock the row (FOR UPDATE SKIP LOCKED, still reserved); skip it if it is gone.
     A production row whose run is in cancelled_runs, read under the row lock,
     creates no Job; a live read of its attempt's Job decides
     (model.DecideFenced, Deployment.StopBeforeLaunch):
     - a Job of the attempt exists → reserved → terminating, deployed_at
       set, the stop recorded; the Job is deleted once the launch commits
     - neither a Job nor an unfinished pod → reserved → done, outcome
       stopped, with a stopped report, counted in
       continuo_attempts_stopped_total once the launch commits
     - an unfinished pod without its Job → nothing saved, logged at ERROR
     - the read fails → the launch fails, and the row stays reserved
  b. Route on mode:
     - production, an attempt model.GoesToWorker accepts: hand it to the
       worker (see "The worker's attempts"): its Run intent written,
       reserved → starting, no Kubernetes call
     - validation, seed_build, compile: hand the leg's node to the tenant's
       worker (dispatchLeg): its recipe (LegRecipe) and file places go into a
       Run intent, reserved → starting, no Kubernetes call; a tenant with no
       registered worker is a transient error, a recipe refused for good a
       permanent one
     - schema_create, schema_drop: hand a schema Job's later try to the
       tenant's worker (workerjobs.Service.Launch), reserved → starting, no
       Kubernetes call; a try that cannot be handed over fails, and the
       schema Job decides what follows (a first try, and a dependents drop,
       are handed over in the transaction that writes them)
     - production that model.GoesToWorker leaves out: CreateQueryJob, on
       execution-controller's own Job path
     A task Job of the name labelled with the same task and attempt counts as
     created; one of another task or attempt is a permanent error
     (job_name_collision).
  c. On success on execution-controller's own Job path: reserved → starting
     (deployed_at records the creation time, from which the start timeout
     counts). The launch writes no outbox row: the Job
     watch sees the new Job and its pod, and the observer takes the attempt from
     there (a running report for a production attempt when its main container
     starts, then the final report)
  d. On transient error with creation tries left (the row's retry_count below its
     max_retries, 3): reserved → pending with exponential backoff (base 5s, cap 2m)
     via next_attempt_at; its capacity is free
  e. On a transient error on the last try (no creation try left), production on
     execution-controller's own Job path only:
     Kubernetes may have created the Job although its answer was lost, so a live
     read of the API (JobLookup.ObserveLive) decides before the attempt is reported
     failed:
     - the read fails: nothing is saved and nothing is reported; the launch returns
       the error, the row stays reserved, and the reconciler returns it to pending
       once it has been reserved for 2 minutes, to be tried again
     - a Job of this task and attempt exists: it counts as created (reserved →
       starting, deployed_at set, no report), as in c
     - a Job of another task or attempt exists: the failure becomes permanent,
       invalid / job_name_collision, and is handled as in f
     - no Job exists: the failure stands, infra / create_failed, handled as in f
  f. On permanent error (errors.Is ErrPermanent), every creation try spent (for a
     production attempt on execution-controller's own Job path, confirmed by e),
     or job_params that cannot be read:
     - production: record the failure reason on the row's facts and write the
       attempt's failed report — invalid / job_name_collision, invalid /
       invalid_node_type, invalid / malformed_dispatch (any other permanent error,
       or unreadable job_params), or infra / create_failed (no registered worker on every
       try, or, on execution-controller's own Job path, Kubernetes refused the Job
       on every try and a live read found none); the report's error message is cut to
       ERROR_MESSAGE_MAX_LENGTH; reserved → failed. run-controller decides whether the task runs
       again: it retries create_failed (class infra) while the task has retries
       left, and fails the task at once on an invalid one
     - candidate mode: record the node's outcome=failed (FailLegBeforeStart)
       and run the per-release gating-propagation + aggregate-emit gate
       (validation.SettleLegNodeTerminal), so a node that fails at dispatch —
       never reaching the worker at all — still skips its blocked descendants
       and lets the release's leg complete
```

A claim that fills a whole batch repeats immediately, so a burst of due rows drains without waiting for the next wake.

**Fair order.**
Rows are ranked in two lanes: `production` rows, and candidate rows (`validation`, `seed_build`, `compile`).
Within the production lane the runs (grouped by `run_id`) take turns, one row each, earliest due first; within the candidate lane the releases (grouped by `release_id`) take turns the same way.
The two lanes then alternate, so neither a long production backlog nor a large release starves the other lane, and one large run or release cannot starve the other runs or releases of its lane.

**The cap.**
`MAX_CONCURRENT_JOBS` (default 50, set by the chart's `execution.maxConcurrentJobs`) bounds the rows in `reserved`, `starting`, `running` and `terminating`.
The count reads `deployments`, not Kubernetes, so it holds across every execution-controller replica and is exact the moment a claim commits.
The component and the chart both refuse a value below 1.
A schema Job's or a dependents drop's first try is reserved and handed to the worker in the transaction that writes it, without waiting for a claim, and holds Job capacity until it ends; a schema Job's later try waits `pending` for a claim like any row.

**Wake.**
A trigger on `deployments` sends `pg_notify` on the channel `deployments` when work may be admitted: on insert, when a row becomes `pending`, and when a row leaves `reserved`/`starting`/`running`/`terminating` (capacity is freed).
The dispatcher's dedicated `LISTEN` connection, one per pod and outside the pool, turns each notification into a wake signal.
A 5 s tick remains as the fallback for retries that come due (`next_attempt_at` passing sends no notification) and for a notification lost while the listener reconnected.

A candidate row is claimed only once `pending` (unblocked); `blocked` rows (with unresolved in-set upstreams) remain in place until `outcomes.Recorder` transitions them to `pending` once their upstreams settle.
The claim never selects `blocked` rows.

### Admission reconciler (every 60 seconds)

`deployer.Reconciler` (worker `admission_reconciler`) returns to the queue the reservations a launcher left unfinished: each pass moves every row `reserved` for more than 2 minutes back to `pending`.
The dispatcher that claimed such a row either died before launching it, or saw the last creation try of a production attempt fail and could not read the Job to learn whether it exists — that launch saved nothing, so the row stayed `reserved`.
The next claim re-admits it in fair order; a Job the earlier launch already created is found again by name at launch.
A reservation a live launcher holds is skipped.

The reconciler never starts work, never reads Kubernetes and never reports a result: the worker's exit record or the settles of "The worker's attempts" end each attempt the worker runs, and the observer each attempt whose Job execution-controller created itself, including one that vanished (see "Observer").

### Observer

`service/observer.Observer` (worker `observer`) follows every attempt whose Job execution-controller created itself to its end, a task's or a leg's alike (see "The worker's attempts" for which Jobs those are).
The Job watch queues a Job's name whenever the Job or one of its pods changes; eight workers take names off the queue, and the queue never hands one name to two workers at once.
Once at start and then every 60 seconds, a resync queues the Job of every started deployment execution-controller runs itself — `starting`, `running` or `terminating`, with no `worker_id` (`ObservedDeployments.ListObservedJobNames`) — and every Job the cache holds that can still run a pod (`JobCache.JobNames`: no deletion timestamp and no true `Complete` or `Failed` condition), each name once, so no attempt waits on a watch event that was missed and a Job no row deploys is judged again.

Processing one name runs under a 2-minute deadline, which holds a log read and its uploads, one transaction and a few Kubernetes calls:

```
1. The watch's caches have not synced → queue the name again after 1 s
2. Read the newest deployments row that owns the Job of that name (its
   deployed_at is set), else the newest attempt assigned to the worker,
   unlocked
   → none: judge the Job as one no row deploys (see "A Job no row deploys")
   → one that awaits no result: nothing to do
   → one whose attempt the worker runs: nothing to do (the worker follows,
     stops and reports it, and execution-controller deletes no Job of it)
3. Read what the cache holds of the Job and its pods; take the first branch that applies:
   a. row terminating            → delete the Job again if it is present and not being
                                   deleted; settle once the attempt has ended, else record
   b. Job absent from the cache  → the missing-Job rule
   c. the attempt has ended      → settle
   d. a container waits on a start error → end the attempt
   e. no container has started and the main container was never seen started:
        start timeout reached    → end the attempt
        otherwise                → queue the name for when it expires, then record
   f. otherwise                  → record
```

A name whose processing fails is queued again after a backoff that grows with each failure; a name processed without error has its backoff reset.

**When an attempt has ended.**
No pod of the Job can run again — every pod the cache holds is in phase `Succeeded` or `Failed`, or none is left — and the Job accounts for it: it finished (a true `Complete`, `SuccessCriteriaMet`, `Failed` or `FailureTarget` condition), is being deleted, or is gone.
A Job that holds no pod and has not finished is still creating one.
A deletion timestamp alone does not finish a pod, so an attempt whose pod is still terminating has not ended.
The cache can show an attempt ended while the API still holds a pod of it the pod watch has not delivered, so the observer settles an attempt the cache shows ended only once a live read of its Job and pods (`JobLookup.ObserveLive`) shows it ended too; until then it records what that read shows and checks the attempt again 5 seconds later.
The settle records the facts of both the cache and the live read.

**Record.**
One transaction locks the row (`FOR UPDATE`, the newest row that owns the Job of that name, whose `deployed_at` is set), adds what the observation shows to the attempt's facts and saves the row when anything was new.
A `starting` row whose main container has started moves to `running` in that transaction and, for a production attempt, writes its `running` report (`task.status.updated:v1`, with its queue and start times) to the outbox and keeps it as the row's last report: an attempt is reported running when its main container starts, once.
An attempt that ends before it was seen running goes from `starting` straight to `done` and is never reported running; its final report carries everything seen of it.

**Start errors and the start timeout.**
A pod whose init or main container waits on a condition Kubernetes never resolves by itself cannot start: `ErrImagePull` or `ImagePullBackOff` (failure reason `image_pull`), `InvalidImageName` (`invalid_image`), `CreateContainerConfigError`, a missing Secret or ConfigMap (`missing_config`), or the kubelet's refusal under `runAsNonRoot` of an image whose user is a name or root (`image_user`, its message a sentence naming the container and the user and saying to name the user by number, before Kubernetes' own words), or `CreateContainerError` (`create_container`).
The start timeout (`JOB_START_TIMEOUT_SECONDS`, default 15 minutes) bounds how long the Job's pod may take, counted from the Job's creation (`deployed_at`), to start any container, init or main; its clock stops when any container of the pod starts, so the work a container does once it runs never counts.
Either way the observer ends the attempt itself: one transaction records the failure reason with its message (Kubernetes' waiting reason and message; for the start timeout, `JobObservation.StartTimeoutMessage`: `no container of the pod had started <timeout> after the Job was created`, or, for a Job Kubernetes created no pod for, `<timeout> after the Job was created, the Job had no pod: a missing Job ServiceAccount, a ResourceQuota or an admission policy keeps Kubernetes from creating one`) and moves the row to `terminating`, which keeps its Job capacity; the Job is then deleted with foreground propagation, so the Job object stays until every pod of it is gone, and a WARN log names the Job and the reason.

**Terminating.**
A `terminating` row waits for its attempt's pods.
While its Job is present without a deletion timestamp the observer deletes it again; once the attempt has ended it settles it: as failed with the reason already recorded for an attempt the observer ended itself, and, for an attempt of a fenced run, as `model.Classify` decides: `stopped`, unless it ended on its own first.
A release leg whose pod never starts is settled the same way, so its release is still decided.

**A Job no row deploys.**
A Job whose name no row that created or adopted a Job owns, present and not being deleted, is deleted (foreground) when its `run-id` label names a fenced run (reason `fenced_run`), or when the row of the attempt its `task-id` and `attempt` labels name ended `failed` without ever deploying a Job, so Kubernetes created the Job after the create call reported failure (reason `ended_undeployed`; a Job with neither label, a release leg's, is judged by the newest row of its name, and a Job whose labels cannot be read is left alone).
Each deletion is logged at WARN and counted in `continuo_fenced_jobs_deleted_total{reason}`.
Any other such Job is left alone: a dispatch of its attempt adopts it, or the launch creating it records it.

**A missing Job.**
The cache trails the API, so a Job absent from it counts as missing only once the row has held its current state for 2 minutes (`state_changed_at`, by the database clock) and a live read finds no Job; until then the name is queued for when the 2 minutes are up, and a Job the live read finds is checked again 2 minutes later.
While the live read lists a pod of the missing Job that has not finished, what it shows is recorded and the attempt waits for that pod.
Once every pod it lists has finished, or none is left, the attempt settles from what was seen of it, those pods included: from the facts when they show an exit code or the Job's success, otherwise as failed with `job_missing`.
The settle transaction decides this on the locked row, after adding what the cache and the live read show, so a fact any replica recorded counts (`the Job is gone from Kubernetes and nothing seen of the attempt shows how it ended`).

**A pod that does not stop.**
A pod that has not finished but carries a deletion timestamp, or sits on a node that stopped reporting (phase `Unknown`), may still be running its container, so its attempt waits for it.
Its log is read at once, when a container of it has started and no log is recorded yet, because the pod may vanish; the moment the pod was first seen so is kept in the facts (`awaiting_stop_since`).
After 15 minutes the attempt is counted in `continuo_attempts_awaiting_pod_stop` and every pod still unfinished is logged at ERROR with the remedy: when its node is lost, force-delete the pod (`kubectl delete pod --force --grace-period=0` in the Job namespace), and the attempt then ends as `node_lost`.
Until the 15 minutes are up the name is queued for when they are.
An attempt leaves the gauge once it settles or no pod of it awaits its stop.

**The log.**
When an attempt with a started container ends, or one of its pods awaits its stop, and no log key is recorded yet, the observer reads the pod log (the full log and its last `LOG_TAIL_LINES` lines, each read separately) and uploads it outside any transaction, under a 20-second budget, before the transaction that records it.
A read or upload that fails is logged and leaves the facts it would have added empty; it never holds the attempt back.
The structured result block (a validation pod prints one) is cut out of the full log and uploaded as the run results; when the full log holds none, the block is looked for in the tail, for its message only.
A python-family container also logs the failure it reports on stderr, so the stored log names it with the block cut out.
An attempt the worker ran has its log stored from what the worker delivers, under the same keys (`workerreports.Service.StoreLog`), and its result block read from its exit record the same way (`model.ResultBlockFailure`).
A block whose status is not `success` supplies the failure message, and its `reason` the failure reason when it names one this component knows (`image_contract_mismatch`, `model.ReasonFromResultBlock`); otherwise the tail supplies the message, truncated to `ERROR_MESSAGE_MAX_LENGTH` with a `...[truncated]` suffix.
A tail containing dbt's `Nothing to do` marks the attempt as having matched no node.
A production attempt or seed-build leg whose command carries a dependents check also has the `dependents-check` container's own log read (`PodLogReader.GetContainerLog`) and its block parsed (`validationresult.ParseWarehouseRead`, op `dependents_check`); its findings become the attempt's `DependentsCheck` fact, and, for a production attempt whose dispatch asked for `check` mode and whose block did not succeed, the block's reason and message become the attempt's failure reason and message.
The dbt container's result is read only from the pod's main log, never from the dependents check's.
A dependents check log that cannot be read, or holds no dependents check block, adds nothing and leaves the attempt to the usual classification.
The object keys are described under "S3".

**Settle.**
One transaction locks the row, adds the final facts, classifies the attempt (see "How an attempt ended" below) — a failed verdict records its reason, with the message `the pod was gone before its main container terminated` for a `node_lost` that nothing else explained — and writes the attempt's result:

| Mode | Settle writes |
|---|---|
| `production` | `outcome` (`ok`/`failed`/`stopped`), moving the row to `done`, which frees its capacity; then the attempt's final report (`succeeded`; `stopped`, counted in `continuo_attempts_stopped_total` once the transaction commits; or `failed` with its reason, class and error message — each carrying every fact seen of the attempt — Job name, queue, start and finish times, duration, exit code, log and run-results keys, parse-cache state), kept as the row's `last_report`. What follows a failure is `run-controller`'s decision: execution-controller queues no next attempt |
| `validation` / `seed_build` / `compile` | the facts, then `outcomes.Recorder.Record` with the row's release and node, the outcome, the log and run-results keys and, for compile, the failed container; `Record` records the outcome (`done`, capacity freed) and settles the leg |

The facts, the outcome and the report commit together, so an attempt's result is never reported without being recorded, and a recorded result is reported again only in answer to a repeated dispatch, unchanged.
A row that no longer awaits its result once its lock is taken — another worker or replica settled it — is left as it is, and no Kubernetes or log I/O runs inside the transaction.
Every replica runs the watch and the observer over every Job; the row lock decides which one settles an attempt.

**Job names.**
Each attempt's Job name arrives on its dispatch; `run-controller` builds it with `domain.ComputeJobName(project, schema, table, run id, attempt)`, which appends `-r<attempt>` to every attempt after the first and clamps the sanitised `{project}-{schema}-{table}` prefix so the 8-character run-id suffix and the attempt suffix always fit whole within 63 characters.
The prefix has room for 54 characters at attempt 0, 51 at attempts 1–9 and 50 at 10–99.
A prefix longer than its room keeps its first 47 characters (44 at attempts 1–9, 43 at 10–99) and ends with `-` and the first 6 hex characters of the full prefix's SHA-256, at every attempt, so two nodes of one run whose prefixes the cut would make equal keep distinct Job names: the versions of one dbt model (`<name>.v1`, `<name>.v2`) differ only at the end of the table name and can run in one run.
A prefix that fits is not cut and carries no hash.
Two attempts never share a Job: a Job of the name labelled with another task or attempt fails the attempt at launch as `invalid` / `job_name_collision` rather than being adopted.

**Cancelled run.**
A production attempt of a fenced run that execution-controller runs itself is followed and reported like any other: its row moves to `running` when its main container starts, and the stop the fence recorded (`stop_requested_at` in its facts) decides its ending — `stopped`, unless it succeeded, or failed before the stop was requested (reported as that failure, with its class and reason), or the observer had already ended it for a reason of its own (a start error or the start timeout), which stands.
The observer reports it `stopped` only once every pod of it is finished or gone, so `run-controller` never takes an attempt as stopped while a pod of it can still write its table.

**Attempt facts (`deployments.facts`).**
Everything the observer has seen of a row's attempt is kept on the row as JSONB, `NULL` until the first observation adds something: `started_at` and `finished_at` (the main container's start and end, or the end of the init container that failed in its place), `exit_code` (the main container's, or the first non-zero init container's when the main container never ran), `failed_container` (the first init or main container that exited non-zero), `termination_reason` (the main container's, e.g. `OOMKilled`), `pod_reason` (e.g. `Evicted`), `job_succeeded` (for an attempt the worker ran, the exit record's, false when the worker sent the record once the pod succeeded, before the Job's `Complete` condition), `job_failure_reason` (the reason of the Job's failure condition, e.g. `DeadlineExceeded`), `message` (a container's termination or waiting message, or the pod's status message), `nothing_to_do`, `log_s3_key`, `run_results_uri`, `log_message`, `parse_cache` and `parse_cache_reason` (from the `hydrate-parse-cache` init container's termination message on execution-controller's own Job path, and from the `parse-cache` file of the exit record for an attempt the worker ran), `awaiting_stop_since`, `stop_requested_at` (when the attempt was asked to stop because its run was cancelled; the first request stands), `worker_stop` (for an attempt the worker ran, what its exit record says of a stop: `stopped` when the stop ended it, `own_end` when it reached its own end first; absent otherwise), and once decided `failure_reason` with its `failure_class`.
Observations only add: a fact once known is never replaced, so a fact seen before the pod that showed it disappeared survives it, and the first reason decided stands.
`failure_class` is written from `failure_reason` and not read back; a column that does not decode is logged and read as no facts.

**How an attempt ended (`model.Classify`).**
A reason decided before classification, by the observer or from the worker's exit record — a start error, the start timeout, a missing Job, the `image_contract_mismatch` a python harness named in its result block, the `unowned_dependents`, `engine_mismatch` or `warehouse_unreachable` a check-mode dependents check named in its block, or the `seed_full_refresh_macro_conflict` or `seed_full_refresh_kept_table` a failed main container named on its termination message — stands.
Otherwise an attempt asked to stop (`stop_requested_at` set) is `stopped` unless the facts show it succeeded, or show a failure that ended it before the stop request, which is classified as below and reported as that failure; a `stopped` report carries no failure reason or class.
Whether a failure came first is read from `finished_at`, a Kubernetes container timestamp kept to the whole second on the node's clock, against `stop_requested_at`, execution-controller's clock, compared by second: a finish in an earlier second than the request's is the attempt's own failure; one in the request's own second is the stop's doing only when it is a plain exit code 143 (SIGTERM, which the Job's deletion sends) or 137 (SIGKILL, after the grace period), and the attempt's own failure otherwise; a later finish, or none recorded (the pods were gone first), is the stop's doing.
Otherwise the facts are read in this order: the Job's failure reason `DeadlineExceeded` → `deadline_exceeded`; the main container's termination reason `OOMKilled` → `oom_killed`; the pod's reason `Evicted` → `evicted`; an exit code 0 with no failed container → success, unless the log tail showed dbt's `Nothing to do` → `dbt_nothing_to_do`; any other exit code → `exit_code`; no exit code but the Job reported success → success; otherwise the pods are gone without the main container having terminated → `node_lost`.
Each reason is filed under a `failure_class` of the contract's vocabulary (see `docs/arch/05-error-classification.md`, "execution-controller: how an attempt ended"); the observer logs both on its `Attempt ended` line and the failed report carries both, and the class is what `run-controller` decides a retry by.
A failed attempt's error message is the log's (`log_message`), else Kubernetes' (`message`, truncated to `ERROR_MESSAGE_MAX_LENGTH`).
The message of an attempt whose Job could not be created is cut to the same length with the same `...[truncated]` mark (`reports.TruncateMessage`, which the dispatcher and the observer share).

**Clocks and limits.**

| Setting | Value | Source |
|---|---|---|
| Start timeout | 15 minutes by default; 1 to 120 minutes | `JOB_START_TIMEOUT_SECONDS` on the shared ConfigMap, from the chart's `execution.startTimeoutMinutes` (the render fails outside 1–120). The component accepts whole seconds from 60 to 7200 and fails its startup validation on any other value; the number of seconds is compared with that range before it becomes a duration, so a value too large for a duration is refused rather than wrapped into the range. docker-compose sets 180 seconds and the e2e manifest 60 |
| Finished-Job TTL (`ttlSecondsAfterFinished`) | 30 minutes by default; 1 minute to 7 days | `JOB_TTL_SECONDS` on the shared ConfigMap, from the chart's `execution.jobTTLMinutes` (the render fails outside 1–10080). The worker reads it too, for the Jobs it creates (see `components/worker.md`, "Attempts"); a Job `CreateQueryJob` creates carries it as its `ttlSecondsAfterFinished`. The component accepts whole seconds from 60 to 604800 and fails its startup validation on any other value, comparing the number of seconds with that range before it becomes a duration. docker-compose and the e2e manifest set 1800 seconds. `TestJobTTLRangeAndDefaultMatchTheChart` holds the chart's schema bounds, its default and the render helper's default and bounds to the component's |
| Kubernetes client rate limit | 50 requests per second, burst 100 by default; QPS 1 to 1000, burst 1 to 2000, the burst at least the QPS | `K8S_CLIENT_QPS` and `K8S_CLIENT_BURST` on the shared ConfigMap, from the chart's `execution.kubeClientQPS` and `execution.kubeClientBurst` (the render fails outside the ranges or with a burst below the QPS). They set `QPS` and `Burst` on the one `rest.Config` execution-controller's own Kubernetes calls go through (its Job watch, its live reads, its pod and log reads and its Job deletes), while the worker creates and follows every Job with its own client; a request beyond the limit waits in the client. The component fails its startup validation on a value outside the ranges. docker-compose and the e2e manifest set the chart defaults |
| Job deadline (`activeDeadlineSeconds`) | the start timeout plus the container's time: the dispatch's `timeout_seconds` for a task Job, the task timeout for a release leg | `timeout_seconds` arrives on each `task.dispatch:v1`; the task timeout is `TASK_TIMEOUT_SECONDS` on the shared ConfigMap, from the chart's `runs.taskTimeoutHours` (default 24 hours, 1–168; the render fails outside it), which docker-compose and the e2e manifest set to 86400 seconds. The component fails its startup validation on a value outside 3600–604800 seconds, comparing the number of seconds with that range before it becomes a duration |
| Missing-Job grace | 2 minutes | fixed |
| Pod-stop alert | 15 minutes | fixed |
| Workers | 8 | fixed |
| Resync | at start, then every 60 seconds | fixed |
| Processing of one name | 2 minutes | fixed |
| Dependents drop | 55 seconds from the moment the drop's try is written until its seed load reports every object failed (`model.DependentsDropWait`); the worker creates the drop's Job by its start-by time, 15 seconds away, and the Job's deadline is 30, so even a drop that runs to its deadline answers within that wait, 10 seconds left for the worker to read its log and send its exit record, unless a worker whose clock runs slow creates the Job late; a later answer changes nothing | fixed |
| Log read and uploads | 20 seconds | fixed |
| Log tail | 50 lines | `LOG_TAIL_LINES` |
| Error message length | 4096 bytes | `ERROR_MESSAGE_MAX_LENGTH` |

The component has no task-retry setting: it runs exactly the attempts `run-controller` dispatches, one Job each, and never retries a task.
The only repeated try is the dispatcher's, of creating one attempt's Job (up to `deployments.max_retries`, 3, under backoff), which never runs the attempt twice.

### Per-release aggregate gate

The aggregate gate is mode-parametrized.
Each mode has its own helper invoked from the same two call sites (the dispatcher's at-dispatch failure path and `outcomes.Recorder`'s post-dispatch settle), both running inside their own transaction:

- `EmitValidationAggregateIfComplete` handles `mode=validation` and emits the `kind=complete` message on `validation.result:v1`.
- `EmitSeedBuildAggregateIfComplete` handles `mode=seed_build` and emits `seed.build.completed:v1`.
- The compile equivalent handles `mode=compile` and emits `compile.completed:v1`.

Each helper first takes a per-`(release_id, mode)` transaction advisory lock (`LockRelease(release_id, mode)` → `pg_advisory_xact_lock(hashtext(release_id || ':' || mode))`) so the whole count→claim→emit sequence is serialized for that leg; the three legs of one release lock independently.
The second caller for any leg blocks until the first commits and then evaluates against its committed state.
This closes the lost-emission window where the dispatcher's at-dispatch failure path and `outcomes.Recorder`'s settle (or two replicas) bring the last two nodes terminal in overlapping transactions and, under READ COMMITTED, each reads the other as still pending and both no-op — hanging the release.

Under the lock the gate is a no-op while `PendingValidationCount(release_id, mode) > 0` (a row is unsettled until its `outcome` is recorded, whatever its status).
Once every node for the leg is terminal (`outcome` is `ok`, `failed`, or `skipped`) the gate claims the `validation_aggregates` sentinel via `ClaimEmission(release_id, mode)`; the single winner reads the per-node results to compute the aggregate status, builds the decision payload, and writes one outbox row whose `aggregate_id` is a deterministic UUIDv5 over an immutable namespace and `release:<release_id>:<mode>`, so any re-emission deduplicates downstream.
For the seed-build and compile legs each `per_node` entry carries the node's `duration_ms` (the time from the creation of its Job to its recorded outcome) when its Job was created and its outcome is not stamped before that start.
For the validation leg the payload is the decision only (no per-node array); each node's content, its `duration_ms` included, was already streamed as it settled via the `kind=node` messages on the same stream.
The advisory lock guarantees exactly-once (never zero); the sentinel guarantees exactly-once (never double).
Losers return without emitting.

### Outbox processor (woken on commit, 5 s fallback poll, batch of 100, per-aggregate FIFO)

`pkg/outbox.Processor` drains `execution_outbox` when a writing transaction commits (the `execution_outbox_notify` trigger notifies the relay's dedicated `LISTEN` connection) and every 5 seconds as a fallback for retries that come due.
It claims up to 100 due rows per batch in `(created_at, id)` order and calls `OutboxPublisher.Publish` per entry.
Rows sharing an aggregate publish in creation order, so a task's reports (aggregate `task`, the task id) reach `run-controller` in the order they were written without a separate lock: this publisher is not a `BatchPublisher`, so a row that fails stops the younger rows of its aggregate in the batch, which stay `pending` and publish once it publishes on a retry or is dead-lettered.
The claim, the withholding rules and the wake-up are described in `docs/arch/05-error-classification.md`, "Outbox processor resilience".

```
For each due execution_outbox entry, in claim order:
  1. Render the row's fields (Render): a task_status_report row as the shared
     envelope — event_id the row's id, occurred_at its created_at, producer
     execution-controller — beside its report payload; every other row from its
     typed payload
  2. XADD (NOMKSTREAM) to the prefixed key of the row's stream_name, with outbox_entry_id
  3. MarkProcessed (one UPDATE for the batch's published rows)

On publish failure:
  - fewer than 13 attempts used: ScheduleRetry with backoff (1 s doubling to 5 min)
  - 13 attempts used, or a permanent error: MarkFailed and write an outbox.dead_letter:v1 row
```

## Background Loops

| Loop | Description |
|---|---|
| Redis consumers (9 streams) | One tracked goroutine per stream, registered with the liveness registry as `task_dispatch`, `run_cancelled`, `validation_requested`, `seed_build_requested`, `compile_requested`, `validation_result_teardown`, `release_check_finished_teardown`, `release_promoted_teardown`, `release_rejected_teardown`; each carries a heartbeat probe |
| Deploy dispatcher (`deployer.Dispatcher`, worker `deploy_dispatcher`) | Wakes on the `deployments` notification channel and every 5 seconds as a fallback; claims free Job capacity (capped by `MAX_CONCURRENT_JOBS`, up to 50 rows per claim) in one transaction, then launches each reserved row in its own transaction: hands it to the tenant's worker (its Run intent written), or, on execution-controller's own Job path, creates the K8s Job, and moves the row to `starting` |
| Job watch (`adapters/k8s/watch.Watch`) | Shared informers on the Jobs and pods labelled `app=dbt-job` and not `continuo.dev/worker` in `K8S_NAMESPACE` (the Jobs execution-controller created itself); every change queues the Job's name for the observer. Started right after the Kubernetes client is built; the deploy dispatcher, the observer and the consumers start once its caches have synced. It runs inside client-go and is not a registered worker |
| Observer (`service/observer.Observer`, worker `observer`) | Eight workers over the observation queue; resyncs at start and every 60 seconds (queues every started deployment with no `worker_id` and every cached Job that can still run a pod); records each attempt, ends one that cannot start, settles it once every pod of it is finished or gone, and deletes a Job no row deploys of a fenced run or of a row that ended undeployed (see "Observer") |
| Admission reconciler (`deployer.Reconciler`, worker `admission_reconciler`) | Every 60 seconds: returns reservations older than 2 minutes to `pending`; never starts work, reads Kubernetes or reports a result |
| Outbox processor (`pkg/outbox.Processor`, worker `outbox_processor`) | Drains `execution_outbox` on each commit notification and every 5 seconds; publishes up to 100 entries per batch via `OutboxPublisher`, in creation order per aggregate |
| Cancelled-runs sweeper (`worker cancelled_runs_sweeper`) | Every hour (fixed); deletes the `cancelled_runs` rows whose `cancelled_at` is older than the 30-day replay horizon (`pkg/domain/model.ReplayHorizon`), by the database clock |
| Offline stops settler (worker `offline_stops_settler`) | Every 30 seconds (fixed); in one transaction settles `stopped` each attempt of a worker asked to stop that has no exit record, whose worker has no working connection, once no pod of it can run, then fails each node or try of such a worker whose mode `model.Mode.SettledWhileOffline` names, in a transaction of its own (`workerreports.Service.SettleStopsOfOfflineWorkers`, see "The worker's attempts") |
| Unanswered Run settler (worker `unanswered_runs_settler`) | Every 5 seconds (fixed, `model.UnansweredRunCheckInterval`); fails, each in a transaction of its own, every attempt, node or try of a mode `model.UnansweredRunModes` names (every mode but the dependents drop) whose Run its worker has not answered 30 seconds after its start-by time, `worker_offline` or `control_plane_unavailable`, withdrawing an unsent Run or writing a Stop of a sent one (`workerreports.Service.FailUnansweredRuns`, see "The worker's attempts") |
| Overdue drops settler (worker `overdue_drops_settler`) | Every 5 seconds (fixed, `dependentsdrop.CheckInterval`); gives up, in one transaction, on every dependents drop still unanswered 55 seconds (`model.DependentsDropWait`) after it was written: its unsent Run withdrawn (`drop_overdue`), else a Stop of it written, the drop ended `stopped`, and its seed load reports each object `failed`; a late answer is answered stored, is not kept and changes nothing (`workerreports.Service.SettleOverdueDrops`, see "Dependents check") |
| Retention sweeper (`pkg/retention.Sweeper`) | Every `RETENTION_SWEEP_INTERVAL_MINUTES` (default 60), using DB-clock cutoffs: deletes `execution_outbox` rows with `status='processed'` older than `RETENTION_DAYS` (default 7) and `message_processing` rows, whatever their state, older than the longer of `RETENTION_DAYS` and the 30-day replay horizon, skipping a dedup row an `execution_outbox` row still references; each delete is a bounded `LIMIT` loop |

The retention sweeper runs as a tracked `ApplicationLifecycle.Go` worker.
Root-context cancellation stops it, and shutdown drains it before closing Postgres.

## Reliability Patterns

- **Dedup rows complete and age out**: every dedup binding marks its row `completed` in the handler's transaction; the retention sweeper deletes rows past the replay horizon in any state, and a `deployments` row naming a pruned row keeps `NULL`.
- **Inbound dedup, three strategies**: standard `(message_id, stream_name)` for streams that carry no upstream identity of their own; outbox-entry-carried (`DedupWithOutboxEntryID`) for streams whose payload rides a producer's `outbox_entry_id`, so a row republished with a fresh Redis message id still deduplicates; deterministic release-derived keys for `validation.requested:v1`/`seed.build.requested:v1`/`compile.requested:v1`, which carry every node for a release in one message and so cannot dedup on the message id alone.
  The four candidate-schema teardown streams skip dedup because their effect (`DropCandidateSchema`) is naturally idempotent.
- **Canonical outbox**: every business decision writes its outbox row(s) inside the same transaction as the domain write that triggered them; `pkg/outbox.Processor` publishes each row independently, in creation order within an aggregate.
- **One attempt per dispatch**: each `(task_id, attempt)` has at most one production row (`uq_deployments_task_attempt`), so a republished dispatch, a question from `run-controller`'s attempt reconcile, or two replicas receiving the same attempt never create a second Job; a repeated dispatch is answered with the attempt's stored last report, and only a dispatch `run-controller` still knows as `dispatched` creates an attempt.
- **Only its own Job is adopted**: an existing Job of the dispatched name counts as the attempt's only when its `task-id` and `attempt` labels match; another task's or attempt's Job fails the attempt `job_name_collision`.
- **No retries here**: execution-controller never decides that a task runs again; a failed attempt is reported with its class and reason, and `run-controller` dispatches the next attempt when it retries.
- **One settle per attempt**: the observer settles an attempt in one transaction that locks its row and first re-checks that it still awaits its result, so workers and replicas — every replica observes every Job — record and report each attempt once; the work queue never hands one Job name to two workers of a process.
- **Run fence**: a `cancelled_runs` row, read at every gate that starts work — the dispatch, the claim, the launch under its row lock, and the observer for a Job no row deploys — keeps any attempt of a cancelled run from starting.
  The fence stops every attempt of the run it holds and every attempt the cancel names, and each is reported `stopped` only once no pod of it can run again (or with the success or failure it reached first).
  The run's advisory hold, shared by its dispatches and exclusive for its fence, makes a dispatch in progress and the fence meet.
  Fences are swept after the 30-day replay horizon, counted from the latest cancel.
- **Stops are counted after commit**: `continuo_attempts_stopped_total` counts each attempt reported `stopped` through `UnitOfWork.AfterCommit` (the launch after its own commit), so a rolled-back transaction or a redelivered message counts nothing twice.
- **Reclaim window above the handler timeout**: `pkg/redis` derives each consumer's pending-entry reclaim gate as its handler timeout plus one minute, following the timeout `startConsumer` sets after construction — 2 minutes for every consumer, all of which run under 60s.
  A message the consumer has in hand, including one waiting behind a slow handler in its batch, never reaches the gate, because the consumer re-claims those every 5 s, so a peer replica's periodic sweep does not take it.
  Another replica takes over a message left pending by a crashed, stopped or stuck consumer only once it has been idle for the gate.
- **Start errors and the start timeout**: a pod whose init or main container waits on a condition Kubernetes never resolves on its own (`ErrImagePull`, `ImagePullBackOff`, `InvalidImageName`, `CreateContainerConfigError`, among them an image whose user is a name or root, `CreateContainerError`), or that has started no container within the start timeout, has its Job deleted and its attempt failed once its pods are gone, instead of hanging a run or a release; its row holds its Job capacity as `terminating` until then, so a task's next attempt never runs beside the pod it replaces.
- **dbt no-op detection**: an attempt whose main container exits 0 with dbt's "Nothing to do" in its log tail fails as `dbt_nothing_to_do`, so a selector that matches nothing is not silently reported as a successful run.
- **Init-container log fallback**: when the main container never started because a preceding init container failed (e.g. the compile Job's `compile` init container), `GetPodLogs` falls back to that init container's logs so the error message still reaches the attempt's facts and its recorded error message instead of being silently swallowed.
- **Concurrency cap**: the claim transaction locks the `admission_capacity` row, counts the `deployments` rows in `reserved`/`starting`/`running`/`terminating` and reserves at most `MAX_CONCURRENT_JOBS` minus that count; rows beyond the cap stay `pending` until capacity is freed, which wakes the dispatcher.
  The count is exact across replicas because every claim serialises on the lock.
  A value below 1 fails the component's startup validation.
- **Capacity lifecycle**: Job capacity is taken at the claim and freed only when the row leaves the in-flight states: on `done` (the attempt's result recorded, from the worker's exit record or a settle of "The worker's attempts", or by the observer once every pod of a Job execution-controller created itself is finished or gone), on a transient or permanent deploy failure, or when a stale reservation returns to `pending`; a `terminating` row keeps its capacity until its pods are gone.
  A crashed dispatcher leaves a reservation the reconciler returns, a missed watch event is caught by the observer's resync, and a vanished Job is reported `job_missing` after its grace, so no capacity leaks for longer than a few minutes — except one held by a pod that does not stop, which raises `continuo_attempts_awaiting_pod_stop` after 15 minutes.
- **Missing only on evidence**: a Job absent from the watch's cache counts as missing only after the caches have synced, the row has held its state for 2 minutes and a live read finds no Job; until then an absence is the cache trailing the API.
- **Ended only on a live read**: an attempt is settled only once a read of the API, past the watch's cache, shows every pod of it finished or gone, so a pod the pod watch has not delivered yet never lets an attempt settle while it runs.
- **Failed only on a live read**: a production attempt whose last creation try on execution-controller's own Job path failed without a sure answer is reported `create_failed` only once a read of the API finds no Job of it, and a dispatched full refresh the configuration refuses is refused only once the cache and a read of the API both show neither a Job of it nor a pod of it that has not finished.
  A Job of the attempt that read finds is adopted instead, an unfinished pod is waited for, and a read that fails reports nothing, so the attempt is tried again or the dispatch is answered when it is delivered again.
  An acknowledged attempt with no record is reported `attempt_lost` only once the tenant's worker says it holds nothing of it, or at once when the tenant has no worker.
- **Only the owner of a Job is followed**: the observer and the settle find the row of a Job name among the rows that created or adopted a Job (`deployed_at` set), so a refused dispatch, an attempt whose creation failed or a row not launched yet that carries the same name never stands for another attempt's Job.
- **Watch before work**: the deploy dispatcher, the observer and the consumers start only after the Job watch's caches have synced (`TestStartupWaitsForTheJobWatchBeforeItsWorkersStart`).
- **Startup schema check**: the component exits at startup while the execution database lacks a column its code reads (`service/handlers.RequiredColumns`, see "HTTP"), before it waits for Redis, builds a Kubernetes client or starts a consumer (`TestStartupChecksTheExecutionSchemaFirst`).
- **K8s idempotency**: Job names are deterministic, and a Job of the name counts as created: on execution-controller's own Job path one of the attempt's own task and attempt, and on the worker one that carries every label of the attempt's recipe, which the worker adopts (see `components/worker.md`, "Attempts"), so a launch that crashed after its Job was created but before it committed, or a reservation re-admitted after a crash, re-attempts safely.
- **Dispatcher backoff**: transient K8s failures return the row to `pending` with `next_attempt_at` pushed by exponential backoff (base 5s, cap 2 min).
- **Terminal failure propagation**: on `ErrPermanent` or the last creation try (on execution-controller's own Job path, a production attempt's only once a live read of the API finds no Job of it), the dispatcher writes the attempt's `failed` report (production) or records the node's outcome and runs the aggregate gate (candidate modes) before marking the row `failed` — ensuring `run-controller` and `release-controller` always learn of the terminal outcome.
- **Every Job has a deadline**: a task or release-leg Job carries `activeDeadlineSeconds` (the start timeout plus its container's time), so no Job runs without bound; an attempt past it fails `timeout` / `deadline_exceeded`.
- **Uniform outbox publisher**: `OutboxPublisher` renders each row and XADDs it; no Job-creation or Job-observation logic runs in the publisher.
- **No `run-controller` gRPC dependency**: this component does not call `run-controller` gRPC; everything `run-controller` learns of an attempt arrives as a `task.status.updated:v1` report.
- **S3 soft-fail**: the log and result block are read and uploaded outside any transaction, under a 20-second budget; a failure does not hold back the attempt's result, and the report is written with an empty log key.
- **Job GC backstop**: the worker deletes each Job it created once `JOB_TTL_SECONDS` passed after its exit record is stored (see `components/worker.md`, "Attempts"), and every Job built by `CreateQueryJob` carries `TTLSecondsAfterFinished` `JOB_TTL_SECONDS` (30 minutes by default, see "Kubernetes API"), so a finished Job and its pod stay long enough to inspect a failed pod directly (`kubectl describe`/`kubectl logs`) but bounded, instead of one-shot Job pods accumulating on the cluster indefinitely.
