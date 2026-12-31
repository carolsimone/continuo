# run-controller
One sentence per line, so git merges edits to different sentences.

## Purpose

`run-controller` is the single source of truth for orchestration state:

- run lifecycle (`runs`)
- task lifecycle (`tasks`)
- task attempts (`task_attempts`), one row per attempt of every task
- what each attempt keeps of its node telemetry (`attempt_telemetry`), from which its stages, where its time went, are worked out when it is read (see "The stages of an attempt")
- the query list of each attempt (`attempt_queries`): the queries its node's runtime sent, never their text, kept for a number of days the install sets (see "The query list of an attempt")
- the crons of its schedules (`schedules`); a schedule is a schedule name, the first dbt tag of the live release's models
- promoted topologies (`topology_releases`, `topology_nodes`, `topology_edges`) and the pointer to the live release (`live_release`)
- the version of each node last loaded into the warehouse (`node_materializations`)
- the write lease on each node a task is writing (`node_leases`)
- the views that a seed's load, or the run of a Python node that replaces its table, dropped or left stale, until a task of each succeeds (`view_outages`; see "Seed reloads" and "Views below a Python node that replaces its table")

`run-controller` exposes reads and user-initiated commands through gRPC (`run.v1.RunService`) to ui, the `continuo` CLI and agent-chat (through the CLI); every command that starts or cancels a run is idempotent per request id (see "Idempotent commands").
`run-controller` plans every run itself, in the transaction that creates it, and decides every attempt of every task: it adds each attempt to `task_attempts` and sends it on `task.dispatch:v1` in the transaction that decides it.
A task that writes its node holds that node's write lease from the transaction that dispatches its attempt 0 until the transaction that ends it, so two runs never write one node at once; a ready task whose node another task holds waits, undispatched, until the lease waker grants it the node (see "Node write leases").
execution-controller hands each dispatched attempt to the tenant's worker, which runs it as one Kubernetes Job, never retries one, and reports it on `task.status.updated:v1`.
The transaction that records a report dispatches the tasks a success makes ready that take their nodes' write leases, dispatches the next attempt of a failure whose class is retried while the task has retries left, skips the tasks a final failure blocks, releases the lease of a task it ends and finalizes the run once every task has ended.
The attempt reconcile asks execution-controller about every attempt nothing was heard of within its window and fails a run left with nothing in flight as `stalled` (see "Attempt reconcile").
A cancel of a run with attempts in flight moves it to `cancelling` and sends `run.cancelled:v1`; the run ends `cancelled` once every attempt it asked to stop has been reported (see "Cancellation").
No other component writes to these tables directly.

## Owned Storage

| Table | Purpose |
|---|---|
| `runs` | One row per schedule run, keyed `(tenant_id, run_id)`; owns status (`pending`, `running`, `cancelling`, `succeeded`, `failed`, `cancelled`, `skipped`; CHECK constraint); a run is planned once its `planned_at` is set; includes `total_task_count` and `terminal_task_count` columns, and `failure_reason` for a run that failed without a failed task |
| `tasks` | One row per task within a run, keyed `(tenant_id, task_id)`; its status (`pending`, `dispatched`, `queued`, `running`, `stopping`, `succeeded`, `failed`, `cancelled`, `skipped`; CHECK constraint), `attempt` the number of the task's current attempt and `max_retries` its retry budget, and, while a pending task waits for a node's write lease, `wait_reason` and `lease_wait_since` |
| `task_attempts` | One row per attempt of a task, keyed `(tenant_id, task_id, attempt)`, written by `run-controller` in the transaction that dispatches the attempt: the attempt's Kubernetes Job name, status, failure class and reason, times, exit code, error message, log key, run-results key, parse-cache state and when `run-controller` next asks about it. Deleted with its task (`ON DELETE CASCADE`). |
| `attempt_telemetry` | What an attempt keeps of its node telemetry beside the times of its `task_attempts` row: one row per attempt `run-controller` dispatched, keyed `(tenant_id, task_id, attempt)`, written with the attempt's row: when its task was ready, when its Job was created, when its pod got a machine, the names of the pod and the machine, the moments its pod told, what its main container used and how much memory it could use, how the time of its runtime splits up, its queries added up per kind, and when its query list was stored. An attempt 0 that a refusal stores has none. Deleted with its attempt (`ON DELETE CASCADE`). |
| `attempt_queries` | The query list of each attempt: one row per query, keyed `(tenant_id, task_id, attempt, list_index)`, written in the transaction that records the attempt's end and never changed. The retention sweeper deletes a list whole once it is older than `NODE_TELEMETRY_QUERY_LIST_DAYS`, and a list goes with its `attempt_telemetry` row (`ON DELETE CASCADE`). |
| `schedules` | One row per schedule that has a cron, keyed `(tenant_id, name)`, where `name` is the schedule name (the `schedule_name` of the live release's models that carry it, and of the runs it fires): `cron` (five fields or a descriptor such as `@daily`), `timezone` (the IANA zone the cron is read in), `description` (empty when none was given), `paused`, `next_fire_at` (the instant of the next slot; NULL while paused or when the cron fires no more), `version` (1 when the row is created, raised by each operator edit; a fire leaves it; a `CHECK` keeps it at 1 or more), `updated_by` and `updated_at` (the latest edit). A schedule with no row runs only when someone starts it, and a new install has none. A statement-level `AFTER INSERT OR UPDATE OR DELETE` trigger, `schedules_changed`, sends `pg_notify('schedules')`, delivered when its transaction commits, which wakes the cron loop. Written by the schedule commands and by each fire of the cron loop (see "Schedules and the cron loop"). |
| `topology_releases` | One row per `(tenant_id, release_id)` `run-controller` has loaded from the release's topology artifact: the highest `promotion_seq` the release was announced under, the artifact's `topology_uri` and `topology_sha256`, `loaded_at`, and `bootstrap` (`boolean` NOT NULL DEFAULT false: the promotion's `bootstrap`, true for a release promoted without validation; the seed reload rules flag a column change of such a release `unvalidated`) |
| `topology_nodes` | The release's nodes other than dbt tests, keyed `(tenant_id, release_id, node_key)` where `node_key` is the lowercased `<schema>.<table>`. Carries `unique_id`, `project_name`, `schema_name`, `table_name`, `node_type`, `test_count` (NULL when unknown), `content_hash`, `seed_columns_hash` (a dbt seed's column fingerprint from the topology artifact, `''` when the artifact carries none and on every other node), `materialized` (`text` NOT NULL DEFAULT `''`: the node's dbt materialization from the artifact, such as `seed`, `view`, `materialized_view`, `table`, `incremental` or `ephemeral`; `''` on a node that carries none), `full_refresh` (`boolean` NULL: a dbt seed's `+full_refresh` setting, NULL when the seed leaves it unset and on every other node), `resolved_relation_id` (`text` NOT NULL DEFAULT `''`: the relation the node writes, `<schema>.<name>` with an alias applied, `''` when it is the node's own key), `mode_type` (`text` NOT NULL DEFAULT `''`: how a Python node writes its table, `replace`, `append` or `upsert`, from the artifact; `''` on a dbt node and when the artifact names none), `image_tag`, `image_digest` (`text` NOT NULL DEFAULT `''`: the digest of the image, from the artifact, `''` when the release named none; every dispatch of a task of the node carries it), `secret_ref`, `schedule_name`, `timeout_seconds` (`integer` NULL, the task timeout the node's domain team declared in this release, NULL when it declared none) and `memory_bytes` and `cpu_millicores` (`bigint` NULL, the memory and the CPU the node asks for its Jobs in this release, NULL for one it does not ask for, each above 0 by a check constraint). A versioned dbt model is one row per version: its `table_name` is `<name>.v<version>`, so its `node_key` is `<schema>.<name>.v<version>`. An `unknown-external` node (a table that nodes read and no node builds) is stored like any other: `node_type` `unknown-external`, `node_key` `<schema>.<table>`, an empty `project_name`, `content_hash`, `image_tag` and `schedule_name` and `test_count` 0, with an edge in `topology_edges` from it to each of its readers. A dormant node (a node of a type a release builds with an empty `schedule_name`, `topology.Node.IsDormant`) is stored like any node of its type, with `schedule_name` `''`. Written once with its release and never changed, so a run keeps the timeouts and the asked memory and CPU of the release it runs on. `idx_topology_nodes_schedule` on `(tenant_id, release_id, schedule_name)` serves the read of one schedule's nodes in a release. |
| `topology_edges` | One row per `(upstream_key, downstream_key)` pair of a release's nodes; both ends belong to the same release |
| `live_release` | One row per tenant naming the release `run-controller` treats as live and the `promotion_seq` it was applied under. It moves only to a higher `promotion_seq`. Its foreign key to `topology_releases` has no cascade, so the live release cannot be deleted |
| `node_materializations` | One row per `(tenant_id, node_key)`: the version last loaded into the warehouse (`content_hash`, `seed_columns_hash` (the column fingerprint of that version, `''` when it was recorded without one), `image_tag`, `release_id`, `run_id`, `task_id`, `materialized_at`, and `source`, which is `build` or `adopted` and NULL until a version is recorded) and the latest build request the seed reconcile made for the node (`attempt_content_hash`, `attempt_run_id`, `attempted_at`) |
| `node_leases` | The write lease on a node: one row per `(tenant_id, node_key)`, where `node_key` is the lowercased `<schema>.<table>`, naming the task that holds it (`task_id`, UNIQUE, a foreign key to `tasks` that includes the tenant, with `ON DELETE CASCADE`, so a task holds at most one lease and a swept task takes its lease with it), the task's run (`run_id`) and when it took the lease (`acquired_at`). Deleting the row releases the node. A statement-level `AFTER DELETE` trigger, `node_leases_released`, sends `pg_notify('node_leases')` when its statement has deleted at least one row. |
| `view_outages` | One row per view that a seed's load, or the run of a Python node that replaces its table, dropped or left stale, keyed `(tenant_id, node_key)`: `state` (CHECK `IN ('missing','stale')`: `missing` on a schema-bound warehouse, where the cascade that dropped the old table dropped the view, `stale` on a late-binding one, where the view stayed in place), `since` (when the transaction that recorded that task's success ran, on the component clock), `seed_key` (the seed or the Python node whose task did it) and `run_id` (that task's run). Written by `AttemptReportHandler` in the transaction that records the task's success, one row per rebuild task of the run (a task with a `rebuild_seed_key`) that names the node or that the node reaches over the run's release's edges through view, materialized view and ephemeral nodes (an open row keeps its `since` and takes the new state, node and run); deleted in the transaction that records the next success of any writing task at the node, and, when the live release moves, for every node the new live release does not hold (see "Seed reloads"). |
| `command_requests` | One row per command call that started or cancelled a run, keyed `(tenant_id, request_id)`: the `command` (`start_run`, `start_rerun`, `start_rebase`, `start_single_node_run` or `cancel_active_run`), its `fingerprint` (the hex SHA-256 of the command name and its parsed parameters, NUL-separated), the `run_id` it created or cancelled and `created_at`. Its foreign key `(tenant_id, run_id)` references `runs` with `ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED`, so a record goes with its run and a record may be written before the run row within one transaction. Indexes on `created_at` (the retention sweep) and `(tenant_id, run_id)`. Written by `commands.Once` in the transaction of the command it records (see "Idempotent commands"). |
| `run_controller_outbox` | Canonical transactional outbox — one row per Redis publish intent, its payload stored with the tenant of the run it belongs to (see "Redis producers (via transactional outbox)"); `pkg/outbox.Processor` publishes each row to its `stream_name`, waking on commit and polling as a fallback |
| `message_processing` | Inbound dedup: one row per consumed Redis message ID, scoped by `stream_name`; tracks state (`processing` / `completed` / `acked`) |

### Tenants

Every row of the run tables belongs to one tenant, and `tenant_id` leads every primary key, unique index and composite foreign key of `runs`, `tasks`, `task_attempts`, `attempt_telemetry`, `attempt_queries`, `node_leases`, `schedules` and `command_requests`: a run is `(tenant_id, run_id)`, a task `(tenant_id, task_id)` and an attempt `(tenant_id, task_id, attempt)`.
The foreign keys that tie a task to its run, an attempt or a node lease to its task, what an attempt keeps of its node telemetry to the attempt, and its query list to that, include the tenant, so the database refuses a row whose tenant differs from its parent's.
The column has no default: an insert names its tenant.
A schedule has at most one active run per tenant, and the queue of tasks waiting for a node's write lease is kept per tenant.
Task ids (`TaskIDFor(tenant, run, node)`) and a promote-seed run's id (`seeds.RunID(tenant, release_id, n)`) are derived from the tenant, so one release id promoted under two tenants plans two runs.

A run carries its tenant (`Run.TenantID()`), and everything done for the run is done under it.
The tenant is chosen once, where work enters `run-controller`, and the data carries it from there:

| Entry | Tenant |
|---|---|
| gRPC request | the tenant the identity interceptor (`pkg/identity`) places on the request context (`identity.TenantFromContext`), which is `default`; a request whose context carries no tenant is refused with `INTERNAL` before anything is read or written |
| Cron fire | the tenant of the schedule's row in `schedules` |
| `release.promoted:v1` | the event envelope's `tenant_id` |
| `task.status.updated:v1` | the report envelope's `tenant_id`: the report finds its run by that tenant and its run id, so a report whose envelope names another tenant than the run's finds no run and is dead-lettered |

The background loops (the cron loop, attempt reconcile, lease waker, seed reconcile, topology and query list retention and the startup settle) read the rows of every tenant, each row naming its tenant, and act on each row under that row's tenant.
The seed reconcile makes one pass per `live_release` row.

### Postgres connection

`run-controller` opens `continuo_run_controller`, the database `db/migration/run_controller/` migrates, through `pkg/db.Connect` (`POSTGRES_DB` is required).
The pool allows 20 open and 10 idle connections; `DB_MAX_OPEN_CONNS` and `DB_MAX_IDLE_CONNS` override them (see `docs/arch/04-component-ownership.md`, "Postgres Connection Convention").
Connections live 30 minutes and idle ones 5 minutes.
`DB_SSLMODE` is honoured.
`DB_POOL_SIZE` and `DB_MAX_OVERFLOW` are not read; when either is set, `run-controller` logs a warning at startup naming `DB_MAX_OPEN_CONNS` and `DB_MAX_IDLE_CONNS`.
The outbox relay holds one more connection, a dedicated `LISTEN` on `run_controller_outbox`, the lease waker another, a dedicated `LISTEN` on `node_leases`, and the cron loop a third, a dedicated `LISTEN` on `schedules`, all outside the pool, so a pod holds at most 23.
`LISTEN` needs a session-mode connection; behind a transaction-mode pooler the relay publishes on its 5-second poll, freed node leases are granted on the lease waker's 60-second pass and the attempt reconcile's pass, and the cron loop sees a schedule edit on its next pass, at most 60 seconds later.

### Object storage

`run-controller` reads one kind of object: the topology artifact each `release.promoted:v1` names.
Its startup validation requires `S3_ENDPOINT_URL`, `S3_BUCKET` and `AWS_DEFAULT_REGION` and reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` when they are set (see `docs/arch/04-component-ownership.md`, "Object Storage Convention").
`main` builds the shared `pkg/objectstore` client and exits when it cannot be built.
The `TopologyArtifactReader` adapter in `run-controller/adapters/s3` implements the application port of the same name and depends only on the `Reader` role.

### Aggregate boundaries

Two domain aggregates own the write-side logic for the run tables and `schedules`; the topology tables and `node_materializations` are written through repositories of their own (see "Promoted topologies and the live release" and "Seed Reconcile"):

- **`run.Run`** (`run-controller/domain/aggregate/run`) — owns `runs`, its associated `tasks` rows and those tasks' `task_attempts`, `attempt_telemetry` and `attempt_queries` rows (read and written through the `TaskCollection` port: `LoadAttemptState`, `LoadAttempt`, `SaveAttempt`, `FailureReasons`, `AddAttempts`, for a cancel `BeginStop` and `RequestStops`, and for the node write leases `TakeLeases`, `WaitForLeases`, `ReleaseLease` and `TakeLeaseForWaiter`; `UnitOfWork.TaskCollection(tenantID)` binds the collection to the tenant whose leases it takes).
  Every run, task and attempt transition, the decision whether a failed attempt is followed by another, the finalization check and the `terminal_task_count`/`total_task_count` bookkeeping are encapsulated in `Run.Start`, `Run.RecordAttemptReport`, `Run.GrantLease`, `Run.FailStalled`, `Run.Cancel` and `Run.MarkDispatchTerminal`.
  The application layer loads and persists `Run` through the `repository.RunRepository` port (`run-controller/domain/repository`), implemented by `postgres.RunRepository`; every method names the tenant it reads or writes, and a loaded `Run` is saved under its own tenant.
  A run's tasks are inserted with one `COPY` (`TaskCollection.BulkCreate`), so a run of any size is one round trip; a task already stored fails the copy.
  `Run.Start` stores the tasks a `runplan.Plan` chose, reading each node from the release graph the plan was made from: task ids are `TaskIDFor(tenant, run, node)` (UUIDv5, one task per run and node), each pending task gets the install's retry budget (`run.TaskDefaults.MaxRetries`) as `max_retries`, inherited tasks are stored `succeeded` and never dispatched, and each ready task is then dispatched.
  On a run that writes its nodes (every operation but `test`) a ready task first claims its node's write lease (`run.LeaseClaim`, through `TaskCollection.TakeLeases`), and one that gets none stays `pending`, waiting for it, with no attempt and no dispatch (see "Node write leases").
  Every other ready task is made `dispatched`, stamped `dispatched_at`, gets its attempt 0 in `task_attempts` and is recorded as a `TaskDispatched` event, which the outbox publisher writes as one `task.dispatch:v1` row (aggregate `scheduler`, aggregate id the run id).
  `Run.GrantLease` gives a waiting task its lease and dispatches it the same way.
  The run records `planned_at` and its counters, and a plan with nothing pending finalizes `succeeded` at once.
  `run.TaskGraph` (port in `run-controller/domain/aggregate/run`, adapter `postgres.TaskGraph`, bound to a tenant) reads, over the run's own release and counting an edge only between two tasks of the run, a success's ready candidates (the pending, undispatched downstream tasks, each with its node, its Job name and the statuses of all its upstream tasks; `ReadyCandidate.Ready()` is true when every in-run upstream `succeeded`), a final failure's pending descendants (a recursive `UNION` walk through pending, undispatched tasks only, so each node is expanded once however many paths reach it, and a succeeded task ends the walk) and one node of a release (`Node`, read for the next attempt of a retried task).
  Every entry point that creates a run calls `Start` through `run-controller/service/runstart` (see "Run creation"), and `Run.RecordAttemptReport` reads `TaskGraph` (see "Attempt reports and finalization").
  A run's schedule name is at most `run.MaxScheduleNameChars` (50) characters, counted as characters rather than bytes, which is the width of `runs.schedule_name` (`varchar(50)`; `TestRunsSchema_ScheduleNameHoldsTheLongestNameARunCarries` in `run-controller/adapters/postgres` reads the column's `character_maximum_length` and pins the two together): every run constructor checks its name with `run.ValidateScheduleName`, which refuses an empty name (`run.ErrScheduleNameRequired`) and a longer one (`run.ErrScheduleNameTooLong`, message `schedule_name must be at most 50 characters long, not <n>`), and the schedule commands and `StartRun` check a name with the same function.
- **`schedule.Schedule`** (`run-controller/domain/schedule`) — owns one row of `schedules`, identified by `(tenant, name)`.
  It reads its cron only through the `schedule.Expression` port (`Next(after)`: the first fire strictly after an instant, in whole seconds, or the zero time when the cron fires no more), so it knows no cron syntax and no timezone database.
  `New` (a name's first cron) and `Replace` (an edit) apply an operator's edit made at `now` by `by`: they set the cron, timezone, description and paused flag, raise the version by one (to 1 for `New`), stamp `updated_by` and `updated_at`, and count the next fire from `now`, with none while the schedule is paused.
  `ReplaceUnreadable` applies an edit over a stored row whose cron or timezone does not parse, keeping only the row's identity and version, at the stored version plus one.
  `New` and `ReplaceUnreadable` return an error (`ErrTenantRequired`, `ErrNameRequired`, `ErrExpressionRequired`) for a schedule with no tenant, no name or no expression.
  `Rehydrate` restores a stored row; a paused row has no next fire whatever it stores.
  `Due(now)` returns the latest slot at or before `now` of the slots a walk with `Next` from the stored next fire reaches, and how many earlier slots that fire leaves unfired, counted up to 1000 (a schedule that missed more reports 1000).
  An `@every` interval's expression is a `schedule.Interval`: it reports its `Period`, and every fire its `Next` returns is followed by one a period later, while its fire after an instant that is not one of its fires counts from that instant.
  So `Due` counts an interval's slots from the stored next fire (its second slot is `Next` of the stored one, and every later slot a whole number of periods after that), in a few calls of `Next`, and the slot it fires lies on the interval.
  Every other expression fires at the same instants whatever instant `Next` starts from, so `Due` walks its slots one by one up to 1000 and, past that, finds the latest slot by halving the span; either way a pass costs about a thousand calls of `Next` at most, however long `run-controller` was down.
  `Fired(slot)` moves the next fire to the first slot after `slot` and leaves the version, author and edit time as the operator left them, so a fire never makes an operator's `expected_version` stale; a paused schedule keeps no next fire.

The topology tables are modelled by the `topology` package (`run-controller/domain/topology`: `NewRelease` builds a release's nodes and edges, `DecidePointer` decides what a promotion does to the live-release pointer) and persisted through `repository.TopologyRepository`.
`node_materializations` is modelled by the `seeds` package (`run-controller/domain/seeds`: `Decide` and `Plan` pick the seeds to build, `Adoptions` picks the seeds recorded as already loaded, `RunID` numbers a release's promote-seed runs) and persisted through `repository.MaterializationRepository`.
Both repositories are implemented in `run-controller/adapters/postgres` and reached through the unit of work.

Schedules are stored through `repository.ScheduleRepository` (`run-controller/domain/repository`, adapter `postgres.ScheduleRepository`, reached through `UnitOfWork.Schedules()` and, for the schedule commands, built on the autocommit pool):

| Method | What it does |
|---|---|
| `Get` | The tenant's row of a name; a row whose stored cron or timezone does not parse is a `*schedule.StoredCronInvalidError` (`schedule.ErrStoredCronInvalid` to `errors.Is`) carrying the row's version |
| `Exists` | Whether the tenant has a row of the name, parsed or not (one `SELECT EXISTS`) |
| `LoadForUpdate` | The write path's read: `Get` inside the open transaction with `FOR UPDATE`, which waits for a transaction that holds the row and then reads it as that transaction left it; outside a transaction it is an error |
| `ListWithUnreadable` | The tenant's rows in one read, ordered by name in byte order (`COLLATE "C"`), each parsed once: the schedules whose stored cron and timezone parse, and apart from them, in the same order, the names of the rows that do not (an empty list when none). It logs nothing for the rows it sets apart |
| `Save(s, expectedVersion)` | Stores the schedule as it stands, its version, author and edit time included, only while the stored row is at `expectedVersion`: with a version above 0 an `UPDATE … WHERE version = $n`, and with 0 an insert only, `INSERT … ON CONFLICT (tenant_id, name) DO NOTHING`. A save that matches no row writes nothing and is `schedule.ErrStaleVersion`, so of two saves that read the same row, or the same absence of one, one writes and the other is stale, and a row's stored version never repeats or goes back while the row exists; a deleted row created again starts at version 1. `Save` reads no stored cron, so a save at the version of an unparsable row repairs it |
| `Delete` | Deletes the tenant's row of a name, parsed or not |
| `ListDue(now, limit)` | Up to `limit` rows of any tenant that are not paused and whose `next_fire_at` is at or before `now` (`WHERE next_fire_at <= $1 AND NOT paused`, so a paused row written with a `next_fire_at` takes no place in a pass), ordered by `next_fire_at`, tenant and name, with `FOR UPDATE SKIP LOCKED`: a row another transaction holds at that moment, such as one a fire has locked, is left out rather than waited for. Outside a transaction it keeps no lock once it returns; inside one, the rows it returns stay locked until the transaction ends. A row whose stored cron or timezone does not parse is left out and takes no place of `limit`, however many such rows are due and however early their next fires: a row's expression depends on its cron and timezone alone, so `ListDue` first reads the distinct `(cron, timezone)` pairs of the due rows without a lock and parses each once, and the locked select leaves out (`NOT EXISTS … unnest`) every row of a pair the parser refuses, which is then neither locked nor returned. Each call logs the first 10 such rows at ERROR, oldest next fire first, with their tenant, name, cron, timezone and the parser's reason, and the others in one ERROR line that counts them (`more`, `left_out`). A row an out-of-band write changes between the two reads to a cron that does not parse is logged and left out of the result like any other |
| `EarliestFireAfter(after)` | The earliest `next_fire_at` of any tenant's row that is not paused strictly after `after` (`WHERE next_fire_at > $1 AND NOT paused`), whether or not the row's cron parses; `after` is truncated to the microsecond the column stores, so the bound is exact |
| `Count` | The rows of every tenant by state, each counted once: unparsable (the stored cron or timezone does not parse, paused or not), else paused, else scheduled (not paused) |

`repository.LiveScheduleModels` (adapter `postgres.LiveScheduleModelRepository`; the unit of work serves one bound to its transaction as `UnitOfWork.LiveScheduleModels()`) counts the models of a tenant's live release by schedule name: `CountByScheduleName` (each name the live release carries, with its count) and `CountOf` (one name's count, served by `idx_topology_nodes_schedule`).
Every node of the live release with a non-empty `schedule_name` counts, whatever its node type, and a tenant with no live release has none.
`policy.SchedulePolicy` (`run-controller/domain/policy`) holds the two rules on which names exist, over narrow interfaces of those ports: `EnsureScheduleKnown` (a run of a name needs a model of the live release that carries it or a row of it; `run.ErrScheduleNotFound` otherwise) and `EnsureNameCarried` (a name's first cron needs a model of the live release that carries it; `schedule.ErrUnknownName` otherwise).

The cron parser is the `ports.CronParser` port (`run-controller/service/ports`), a required argument of `postgres.NewPostgresUnitOfWork` (a unit of work built with a nil one refuses to load a schedule), implemented by `run-controller/adapters/cron` over robfig/cron's standard parser and lnquy/cron's descriptor, which no other package imports.
`Parse(cron, timezone)` reads five fields or a descriptor such as `@daily` in an IANA zone and refuses a `CRON_TZ=` or `TZ=` prefix (the zone is a field of its own), an empty, `Local` or unknown zone, a cron that no date satisfies, and an `@every` interval under one minute, with a message fit to show the operator.
`Describe(cron)` puts the cron in English words on a 24-hour clock ("At 01:00"), and an `@every` interval as "Every" and its hours, minutes and seconds with each that is zero left out ("Every 1h", "Every 1h30m"); it can refuse a cron `Parse` accepts (a day-of-week step of `*/9`), and its callers then show no words.
A cron that fires in every hour of the day (`0 * * * *`, `*/15 * * * *`, `@hourly`) and an `@every` interval recur on elapsed time: across a clock change the repeated hour fires twice and the skipped hour not at all.
Every other cron names the hours it fires in and fires at wall-clock times, once per local day across a clock change: at the first of the two instants a repeated time names, and, for a time the change skips, at the first instant after the gap.
`main` builds one parser and exits when it cannot; the unit of work and the schedule repository rebuild each stored row's expression with it.
The zone database is the one the image carries.

The attempt reconcile reads and writes `task_attempts` through `repository.AttemptRepository` (`run-controller/domain/repository`, adapter `postgres.AttemptRepository`, reached through `UnitOfWork.Attempts()`): the attempts due to be asked about (`DueAttempts`), the runs that stalled (`StalledRuns`, across every tenant), the cancelling runs with a stop due to be sent again (`DueStops`, across every tenant) and the count of cancelling runs, overdue ones apart (`CountCancelling`), and, inside a transaction, the lock of one attempt with what a question about it carries (`LockQuestion`), the lock of a cancelling run's unanswered stops with what its cancel carries (`LockStops`) and the record of either (`MarkQuestioned`).
A stalled run is checked through `Run.FailStalled`, which grants its waiting tasks their free nodes or ends the run.
See "Attempt reconcile".

The lease waker reads and deletes `node_leases` through `repository.LeaseRepository` (`run-controller/domain/repository`, adapter `postgres.LeaseRepository`, reached through `UnitOfWork.Leases()`): across every tenant, the oldest waiter of each free node whose run is `running`, among the waiters of the node's own tenant (`Grantable`; the stall check's `TaskCollection.GrantableWaits` picks a node's next waiter with the same ordering), the deletion of the leases whose holder task has ended (`RepairEnded`) and the count of tasks waiting for a lease (`CountWaiters`).
A grant itself is made by `Run.GrantLease`.
See "Lease waker".

Old query lists are deleted through `repository.QueryListRepository` (`run-controller/domain/repository`, adapter `postgres.QueryListRepository`, reached through `UnitOfWork.QueryLists()`): the lists stored before an instant, across every tenant (`DeleteStoredBefore`).
The same adapter reads the query list of one attempt for display, with the attempt's status and node telemetry (`repository.QueryListReader`).
See "The query list of an attempt".

Row carrier structs for Postgres (`RunRow`, `TaskRow` and the task-attempt row) live in `run-controller/adapters/postgres` — they are infrastructure types used for scanning database rows, not domain objects.

### Run planning

`run-controller/domain/topology.Graph` is an immutable slice of one release: some of its nodes and the edges whose both ends are among them.
Its `Descendants` and `Ancestors` walks expand each node once with a visited set, and every list it returns is sorted.
`repository.TopologyRepository.ScheduleGraph` loads the graph a schedule's run reads (the schedule's nodes through `idx_topology_nodes_schedule`, the edges into them through `idx_topology_edges_downstream`, and the `dbt-seed` nodes those edges name outside the schedule) and `Graph` loads the nodes of a key set and the edges among them.

`run-controller/domain/runplan` is the pure package that chooses a new run's tasks from such a graph.
A `Selector` per kind of run returns a `Plan`: every task of the run, which of them are inherited from a source run and from which root task, and which pending tasks are ready when the run is created (those with no pending upstream in the graph, so inherited upstreams never hold a task back).
`WholeSchedule` plans a schedule's `run` or `build` along its edges and its `test` as a flat fan-out over the nodes with a positive data-test count; `SingleNode` plans one node of a project; `Seeds` plans the seed reconcile's set; `Rerun` re-executes a source run's unsucceeded tasks and their descendants among the source's tasks; `Rebase` restarts a source run from its failure on the live schedule graph: its seed is the source's unsucceeded tasks whose node that graph still holds and the nodes the source never ran, and it executes the seed, every descendant of it and, with `IncludeChangedUpstream`, every changed ancestor of what it executes together with that ancestor's descendants, repeated until no changed ancestor is left out.
A node is changed when the source run ran it, the release its source task's result was built on (`SourceTask.BuiltOn`: the source run's release for a task the source run executed, the release of the root task's run for an inherited one) and the live graph both hold it, and its `content_hash`, `node_type`, `secret_ref` or upstream nodes differ between that release restricted to the source run's nodes (`SourceGraphs[BuiltOn]`) and the live release.
Upstream nodes are compared within each graph's own nodes, and on the live release those are the schedule's nodes and the nodes the source run held beyond its schedule (`LiveUpstreams`), so a node whose upstream left the schedule counts as changed and a node that reads a view of another schedule the source rebuilt does not.
A success the source inherited is therefore compared with the release that built it: when the source is itself a rebase on the live release that inherited a node from a run on an earlier release, a fix promoted between the two is still a change; its `image_tag`, test count, unique id and project are not compared, because a project release moves the image of every node it owns.
`Rebase.Preview` returns the same plan with each executed task counted under its first reason (failed or skipped, new, changed upstream, downstream), the inherited count, and the changed upstream nodes the option adds, each with the number of nodes below it in the live graph, listed whether or not the option is set; `Rebase.Select` returns `Preview`'s plan, so a preview and the run it describes cannot disagree.
An `unknown-external` node is never a task.
`WholeSchedule` and `Rebase` read past one in the graph they are given (`withoutExternal` drops the node and its edges, so what reads it does not wait for it, and an edge from it changes no node's upstreams), though a schedule's run graph (`TopologyRepository.ScheduleGraph`, the schedule's nodes and the dbt-seed upstreams they read) holds none, since an unknown-external node has no schedule and is no seed.
A dormant node is in no schedule's run graph either, so `WholeSchedule` and `Rebase` never select one and a rerun of a schedule's run holds none of its own.
A rebuild is the one exception: a run whose task creates the table of a seed or of a Python node again also holds each dormant view or materialized view below that node, as a rebuild, and a rerun or rebase executes that rebuild again if it did not finish (see "Seed reloads" and "Views below a Python node that replaces its table").
`SingleNode` selects a dormant node like any node, and `Rerun` of that single-node run runs it again.
A selection that names nodes by key refuses an unknown-external one with `ErrExternalNode`: `SingleNode` before it compares the node's project, `Seeds`, and `Rerun` when an unknown-external node is among the tasks it would execute.
A selection that cannot make a valid run is refused with a typed error (`ErrEmptySelection`, `ErrNoTests`, `ErrTargetNotFound`, `ErrFullRefreshUnsupported`, `ErrExternalNode`, `ErrRerunOfTestUnsupported`, `ErrInvalidNodeType`, `ErrNothingToRerun`) before anything is written.
The package imports no storage and no run aggregate.

### Run creation

Every run is created, planned and dispatched in one Postgres transaction.
`runstart.Planner` (`run-controller/service/runstart`, a value that holds the install's task defaults, its warehouse engine and that engine's drop family, and the seed reload metrics and logger) has one selection method per entry point, each reading the slice of a release its `runplan` selector needs, of the tenant the entry point chose or of the source run's tenant:

| Entry point | Use case | Planner method | Release the run names | Graph read |
|---|---|---|---|---|
| Cron fire (kind `cron`), `StartRun` (kind `manual`) | `StartRunHandler` | `Schedule` → `runplan.WholeSchedule` | the live release | `ScheduleGraph` of the schedule |
| `StartRerun` | `StartRerunHandler` | `Rerun` → `runplan.Rerun` | the source run's release | `Graph` of the source run's task keys |
| `StartRebase` | `StartRebaseHandler` | `Rebase` → `runplan.Rebase` | the live release | `TaskCollection.RunReleasesOf` of the source's inherited tasks' root tasks, `Graph` of the source run's task keys in each release a source task was built on, `ScheduleGraph` of the source run's schedule, and `Graph` of that schedule's nodes with the views the source run rebuilt beyond it, when it rebuilt any |
| `PreviewRebase` (creates no run) | `runreads.RebasePreviewer` | `Rebase` → `runplan.Rebase.Preview`, in a transaction rolled back | the live release | as `StartRebase` |
| `StartSingleNodeRun` | `StartSingleNodeRunHandler` | `SingleNode` → `runplan.SingleNode` | the live release, or the source run's in `release_of_run` mode | `Graph` of the one node |
| `PreviewSingleNodeRun` (creates no run) | `handlers.SingleNodeRunPreviewer` | `StartSingleNodeRunHandler.Select` → `SingleNode`, in a transaction rolled back | as `StartSingleNodeRun` | as `StartSingleNodeRun` |
| Seed reconcile pass | `seedreconcile.Reconciler` | `Seeds` → `runplan.Seeds` | the live release | `Graph` of the seeds to build |

Every method except a `test` selection then plans what follows from the tables the selection creates again (`Planner.withReloads`): the load of a seed that creates its table again, and the run of a Python node that replaces its table, bring the views below the node into the same run, whatever their schedule (a dormant view included), and a seed load no command can apply is refused.
The graph of such a selection is read again over its nodes and those views.
See "Seed reloads".

A planner method that reads the live release takes the topology advisory lock first (`Planner.LiveStamp`), so the release a new run names can be neither replaced as live nor pruned before the run commits.
`StartRebase` and `PreviewRebase` both select through `Planner.Rebase` → `runplan.Rebase.Preview` (`Select` returns that preview's plan), so a preview and the rebase it confirms select alike on the same release.
A preview takes the same lock: it waits for, and while it selects holds off, promotions, seed reconcile passes, pruning and run creation.
The use case then saves the new run row, and `Planner.Start` calls `Run.Start` with the planner's `run.TaskDefaults` (task rows by one `COPY`, each with the install's retry budget; inherited tasks stored `succeeded`; on a run that writes its nodes each ready task claims its node's write lease, and one that gets none stays `pending` and waits for it; each other ready task made `dispatched` and stamped `dispatched_at`, and its attempt 0 added to `task_attempts` by one `INSERT … SELECT FROM unnest` with its first check due 5 minutes after its dispatch, both on run-controller's clock), saves the run again with `planned_at` set, and appends its events to `run_controller_outbox`: one `task.dispatch:v1` row per task dispatched, carrying the timeout the node's tasks get (its declared `timeout_seconds` in the run's release, else the install's task timeout) and the memory and the CPU the node asks for in that release.
A rerun or rebase source and a `release_of_run` source must name a release, and each of their tasks a `node_key`; otherwise the planner refuses with `runstart.ErrSourceHasNoRelease`.

**Refusals.**
A selection that cannot make a valid run is refused before anything is written.
A run-creating RPC rolls its transaction back, creates no run, stores no `command_requests` record, and answers the code `Server.commandError` (`run-controller/internal/grpc/runservice/commands.go`) maps the refusal to:

| Refusal | gRPC code |
|---|---|
| `runplan.ErrTargetNotFound` (the node is not in the release, or another project owns it; a single-node run with no release live) | `NOT_FOUND` |
| `runplan.ErrFullRefreshUnsupported` (a full refresh of a node type that cannot be rebuilt from scratch) | `INVALID_ARGUMENT` |
| `runplan.ErrExternalNode` (a single-node run, a rerun or a seed selection would execute a node of type `unknown-external`) | `INVALID_ARGUMENT` |
| `runplan.ErrSeedFullRefreshDisabled` (a single-node run of a seed whose task the seed reload rules refuse with `seed_full_refresh_disabled`: on every warehouse, a load of changed columns of a seed set to `+full_refresh: false` that is not an operator's full refresh, which overrides the setting instead) | `INVALID_ARGUMENT` |
| `runplan.ErrAcknowledgementNotAllowed` (`acknowledged_dependents` on a single-node run that is not a `full_refresh` of a `dbt-seed`) | `INVALID_ARGUMENT` |
| `runplan.ErrEmptySelection` (a schedule with no node in the live release, or no release live), `runplan.ErrNoTests`, `runplan.ErrRerunOfTestUnsupported`, `runplan.ErrInvalidNodeType`, `runplan.ErrNothingToRerun`, `runstart.ErrSourceHasNoRelease` | `FAILED_PRECONDITION` |

`StartRebase` and `PreviewRebase` map their errors through the same `commandError`, which adds to the plan refusals: a source run that does not exist is `NOT_FOUND` ("source run not found"); a source that is not `failed` or `cancelled` (`run.ErrSourceMustBeTerminallyFailedOrCancelled`), one with nothing to rebase (`run.ErrNothingToRebase`) and, for `StartRebase` only, a schedule with an active run (`run.ErrScheduleHasActiveRun`) are `FAILED_PRECONDITION` with the error's text; and a live release other than the one the caller previewed (`runstart.ErrLiveReleaseMoved`) is `FAILED_PRECONDITION` with exactly the message `the live release changed; preview again`, which ui compares.

Two schedule outcomes are recorded as runs instead.
A whole-schedule `test` whose schedule has no node with a positive data-test count (`ErrNoTests`) creates a run finished `skipped`, for a cron fire and a `StartRun` alike.
A cron fire whose selection is refused with `ErrEmptySelection` or `ErrInvalidNodeType` creates a run finished `failed` (`Run.MarkDispatchTerminal`), with `runs.failure_reason` `empty_selection` or `invalid_node_type` and the refusal logged at WARN.
Any other error, such as a Postgres outage, answers `INTERNAL`.
ui maps `NOT_FOUND`, `INVALID_ARGUMENT`, `FAILED_PRECONDITION`, `ALREADY_EXISTS` and `ABORTED` to HTTP 404, 400, 409, 409 and 503 (with `Retry-After: 1`).

### Startup schema check

Right after it opens Postgres, and before it waits for Redis, settles runs or starts a consumer, `main` calls `handlers.CheckSchema` (`run-controller/service/handlers/schema_check.go`) with a `ports.SchemaColumns` adapter that reads `information_schema` for the connection's schema (`postgres.NewSchemaColumns`).
The check requires the columns `task_attempts.attempt`, `tasks.attempt`, `topology_nodes.timeout_seconds`, `topology_nodes.memory_bytes`, `topology_nodes.cpu_millicores`, `runs.failure_reason`, `task_attempts.stop_requested_at`, `node_leases.node_key`, `tasks.wait_reason`, `tasks.lease_wait_since`, `runs.tenant_id`, `tasks.tenant_id`, `task_attempts.tenant_id`, `command_requests.request_id`, every column of `schedules` (`tenant_id`, `name`, `cron`, `timezone`, `description`, `paused`, `next_fire_at`, `version`, `updated_by`, `updated_at`), `runs.scheduled_for`, `topology_nodes.seed_columns_hash`, `node_materializations.seed_columns_hash`, the seed reload columns (`topology_nodes.materialized`, `topology_nodes.full_refresh`, `topology_nodes.resolved_relation_id`, `topology_nodes.mode_type`, `topology_releases.bootstrap`, `tasks.plan_reason`, `tasks.dependents_check`, `tasks.rebuild_seed_key`, `tasks.overrides_full_refresh_setting`, `task_attempts.dependents_check_findings`), the timeout each attempt stores at its dispatch (`task_attempts.timeout_seconds`), every column of `view_outages` (`tenant_id`, `node_key`, `state`, `since`, `seed_key`, `run_id`), what `attempt_telemetry` holds of an attempt (`task_ready_at`, `job_created_at`, `pod_has_machine_at`, `pod_name`, `machine_name`, `memory_limit_bytes`) and `attempt_queries.list_index`, which stands for that table and for the columns of `attempt_telemetry` its migration adds, to exist.
When any is missing, `run-controller` logs which and exits non-zero, so the pod restarts until the run-controller database migration (the chart's `db-init-migrate` Job) has applied them; a failure to read the schema also exits.

### Task defaults

Two install settings shape every task `run-controller` plans.
`main` reads them at startup into `run.TaskDefaults`, which the run planner, the attempt report handler, the seed reconcile and the attempt reconcile all receive:

| Setting | Default | Range | Effect |
|---|---|---|---|
| `TASK_MAX_RETRIES` | 2 | 0–10 | The retry budget `Run.Start` stamps on each pending task as `tasks.max_retries` when its run is created: how many attempts a task gets after its first. 0 fails a task on its first failure. A `control_plane_unavailable` failure uses none of it. |
| `TASK_TIMEOUT_SECONDS` | 86400 (24 h) | 3600–604800 (1–168 h) | The timeout a dispatch carries for a task whose node declares none in the run's release (`topology_nodes.timeout_seconds` NULL); `ListNodes` reports it as such a node's `timeout_seconds`. |

A third install setting, `WAREHOUSE_ENGINE` (the shared ConfigMap's key, rendered from the chart's `validation.engine`; unset means `postgres`), names the warehouse engine.
`pkg/config.LoadWarehouse` maps it through `pkg/warehouse.FamilyOf` to its drop family, `schema_bound` for `postgres` and `late_binding` for `trino` and `duckdb`, and `run-controller` refuses to start on an engine with no family.
The planner applies the seed reload rules of that family and names the engine (`warehouse.DisplayName`, such as `Trino` or `DuckDB`) in the reasons it writes, and `AttemptReportHandler` opens each view outage in the state the family leaves a view in (see "Seed reloads").

Both task settings are keys of the shared ConfigMap, rendered from the chart's `runs.taskMaxRetries` and `runs.taskTimeoutHours` (the render fails outside the ranges) and mirrored in `docker-compose.yml`.
`run-controller` refuses to start on a value that is not a whole number in its range (`pkg/config.LoadTaskTimeout` reads the timeout, which execution-controller reads too).
A dispatch's `timeout_seconds` is how long the attempt's container may run once its Job has started its pod; execution-controller turns it into the deadline of the Job's pod.
It is decided once, at the attempt's first dispatch, and stored with the attempt (`task_attempts.timeout_seconds`), so every later message about the attempt, a question of the attempt reconcile or a cancel sent again, carries the timeout its Job was given, whatever the node or `TASK_TIMEOUT_SECONDS` says by then.

### Startup settle

Before the retention sweeper and any consumer start, `main` calls `runsettle.Settle` (`run-controller/service/runsettle`).
It lists every active run (`pending`, `running` or `cancelling`) of any tenant whose `planned_at` is NULL (`RunRepository.ListUnplannedActive`, each with its tenant) and cancels each one, under its own tenant, in a transaction of its own through `Run.Cancel`, re-checking under the row lock that the run is still active and unplanned; a run that is already `cancelling` is left as it is.
A run whose tasks `run-controller` did not plan carries no `dispatched_at` on its tasks, so no attempt report could dispatch or skip them, and no open attempt in `task_attempts`, so the cancel ends each of its unended tasks `cancelled` and the run `cancelled` at once.
The cancel is recorded as `cancelled_by` = `identity.SystemUserID` with the reason `the run's tasks were not planned by run-controller, so it cannot continue`, and writes `run.cancelled:v1`, so execution-controller fences the run and stops its attempts through the worker.
`run-controller` exits when the settle fails, and logs how many runs it cancelled.

### Promoted topologies and the live release

`run-controller` keeps its own copy of every promoted release's topology, so it can decide what to build without asking catalog.
`release.promoted:v1` carries a reference to the release's topology artifact in S3 (see `docs/arch/01-topology.md`, "Topology Artifact"), never the topology.
`ReleasePromotedHandler` turns it into rows in three steps:

1. **Load the artifact, before the transaction opens.**
   `TopologyArtifactReader.Load` reads the object named by `topology_uri` through the `pkg/objectstore` `Reader` role, refusing an object over 64 MiB, checks the SHA-256 of the stored bytes against `topology_sha256`, and decodes it; a node's `timeout_seconds`, `memory_bytes` or `cpu_millicores` of 0 or absent becomes NULL in the stored row.
   It keeps the 8 most recently read documents, keyed by URI and checksum, so a redelivered or redriven promotion is not read twice.
   Reading first means no Postgres transaction or connection waits on S3.
   The artifact's `release_id` must equal the event's.
   A node's stored timeout is what every dispatch of a task at the node carries as `timeout_seconds` (see "Task defaults"), and `ListNodes` reports it.
   A node's stored memory and CPU (`TaskNode.Asked`) are what every dispatch of a task at the node carries as `memory_bytes` and `cpu_millicores`, whatever the operation, so a retry, a full refresh and a question of the attempt reconcile name the same size.
2. **Store the release once.**
   In the message's transaction the handler first takes the topology advisory lock (`pg_advisory_xact_lock`, one key taken by every transaction that moves the live release, plans seeds or prunes topologies, released when the transaction ends).
   `topology.NewRelease` drops dbt tests, which are checked during validation and never run in production, and keeps an edge only between two non-test nodes of the release; an `unknown-external` node is no test, so it is kept with the edges from it to its readers.
   `SaveRelease` inserts the `topology_releases` row, with the promotion's `bootstrap`; only a new row loads its nodes and edges (each node with its `materialized`, `full_refresh` and `resolved_relation_id` from the artifact), with one `COPY` per table, and then runs `SELECT analyze_topology()` in the same transaction (a `SECURITY DEFINER` function owned by the migration login that runs `ANALYZE topology_nodes, topology_edges`: the component's own login owns no table, and Postgres skips an `ANALYZE` by a non-owner with only a warning), so the planner's statistics hold the new release once it commits (until they do, the planner estimates the release at one row and can choose the wrong index for the run-planning and status-path queries).
   A release that is already stored is not written again: it must carry the same checksum, and a higher `promotion_seq` raises the stored one.
3. **Move the live-release pointer.**
   `topology.DecidePointer` compares the promotion with `live_release`.
   Delivery order is not promotion order, so only a higher `promotion_seq` (or no live release at all) moves the pointer.
   A redelivery of the live promotion changes nothing.
   An older promotion leaves the pointer and keeps its release stored as history.
   Another release under the live `promotion_seq` is logged at error level and leaves the pointer.
   When the pointer moves, the `node_materializations` and `view_outages` rows of nodes the new live release does not have are deleted, and the seed reconcile runs (see "Seed Reconcile").

Failures classify as follows.
A malformed event (no envelope, unknown `schema_version`, no `release_id`, a `promotion_seq` below 1, no URI or checksum, no `tenant_id`), an artifact that fails its checksum, does not decode, exceeds the size limit or is addressed by a malformed URI, an artifact of another release, a release whose nodes share a `node_key`, and a stored release announced with another checksum are permanent: the consumer dead-letters the message.
A missing object is a plain error: the message is retried and dead-lettered on its fifth delivery, so an object that is merely late is still found.
Any other read error keeps its cause, so an S3 connection error or 5xx pauses the consumer instead of spending a delivery.
See `docs/arch/05-error-classification.md`.

### New columns on `runs`

| Column | Type | Purpose |
|---|---|---|
| `total_task_count` | `integer` | Set by `Run.Start` in the transaction that creates the run; total number of tasks in the run |
| `terminal_task_count` | `integer` | Set by `Run.Start` to the number of inherited tasks, then incremented by the finalization state machine each time a task reaches a terminal state, and by the number of tasks a final failure skips |
| `last_progress_at` | `timestamptz` NULL | The run's progress clock. The `Run` aggregate stamps it when a derived, single-node or promote-seed run is created, when `Run.Start` plans the run, and on every move of a task an attempt report makes: queued, running, succeeded, failed, cancelled, or dispatched again at its next attempt — when a cancel makes the run `cancelling`, and when the lease waker grants a waiting task its node; not on a report that changes no status, a report of an older attempt, or a replay. A cron or manual run whose selection was refused finishes without it. The attempt reconcile ends an active run whose clock is more than 5 minutes old and that has no task in flight (see "Attempt reconcile"). |
| `failure_reason` | `varchar(32)` NULL, CHECK `IN ('stalled','empty_selection','invalid_node_type')` | Why a run failed when no task of it failed: `stalled` (the attempt reconcile found it with nothing in flight and no progress for 5 minutes), `empty_selection` or `invalid_node_type` (a cron fire whose selection was refused). NULL for every other run, a run that failed because a task failed included. Written with the run's terminal status; the CHECK list is tied to `run.RunFailureReasons()` by a schema test. |
| `kind` | `character varying(20)` NOT NULL DEFAULT `'cron'` | Run discriminator. CHECK constraint allows: `cron`, `manual`, `rerun`, `rebase`, `single_node_run`, `promote_seed`. Set when the row is inserted and immutable thereafter — `rerun` and `rebase` rows are minted as fresh rows, never by mutating an existing one. |
| `source_run_id` | `uuid` NULL | Points at the parent run. NULL for `cron` and `manual`. Populated for `rerun`, `rebase`, and stale-mode `single_node_run`. Not a foreign key — orphans are fine. |
| `release_id` | `text` NULL | The release the run runs on. Every kind of run names one when a release is live at creation: `cron`, `manual`, `rebase` and `single_node_run` (including a `single_node_run` that releases a past run: it takes the source run's) name the live release; a `rerun` names its source run's release; a `promote_seed` run names the live release it was planned against. NULL when no release exists to name. The release is read inside the transaction that creates the run, and the run's tasks are chosen from it. The run's graph, its tasks' content hashes and its drift are all read from this release. A succeeded task of a run `run-controller` planned on a release, with any operation other than `test`, records the version it loaded (see "Seed Reconcile"). The topology retention sweep keeps every release any run names. |
| `promotion_seq` | `bigint` NULL | The promotion seq `release_id`'s release was live under when the run was created, or the source run's for a run that replays another run's release. NULL exactly when `release_id` is NULL. Drift is a run's `promotion_seq` below the live one. |
| `scheduled_for` | `timestamptz` NULL | The slot of the schedule a cron run was fired for: the instant the schedule's cron named, not the time the run was created. Set by the cron loop on a `cron` run only (`Run.SetScheduledFor` refuses any other kind with `run.ErrNotACronRun`); NULL for every other run. `uq_runs_scheduled_for` allows one run per slot. |
| `planned_at` | `timestamptz` NULL | The instant `run-controller` chose and stored the run's tasks from its release (`Run.Start`). NULL on a cron run whose selection was refused, which has no tasks, and on a run whose tasks `run-controller` did not plan; the startup settle cancels an active run with no `planned_at`, and `Run.RecordAttemptReport` dispatches no ready task and skips no blocked task on one. |
| `initiated_by` | `text` NOT NULL DEFAULT `'system'` | The user who initiated the run, or the `system` sentinel for cron / platform-initiated runs. Stamped at row creation from the gRPC `x-continuo-user-id` metadata header (see "User provenance" below); immutable thereafter. `text` (not a fixed width) because an OIDC `issuer-host\|sub` identifier can exceed 255 characters. |
| `operation` | `varchar(16)` NOT NULL DEFAULT `'run'`, CHECK `IN ('run','test','build','full_refresh')` | The dbt verb this run applies to its nodes — `run` (model), `test`, `build`, or `full_refresh` (rebuild one model or seed from scratch). Stamped at creation from the request that started it (`StartRun`/`StartSingleNodeRun`; a cron fire stamps `run`, a rerun and a rebase take the source run's) and immutable thereafter. `full_refresh` is single-node only: `StartRun` rejects it with `INVALID_ARGUMENT` before a row is ever written, so a schedule run is never stamped with it. `ListNodes`/`ListNodeTasks` filter the node list on this dimension (denormalized onto `tasks.operation` when `Run.Start` stores the tasks — see below); `ListNodes` folds `full_refresh` rows into the `run` dimension, while `ListNodeTasks` keeps each row's own operation. |

### New columns on `tasks`

| Column | Type | Purpose |
|---|---|---|
| `attempt` | `integer` NOT NULL | The number of the task's current attempt, 0-based; the last attempt allowed is `max_retries`. It moves only when `run-controller` dispatches the task's next attempt; a report moves the task only when it names this attempt (see "Attempt reports and finalization"). |
| `image_tag` | `character varying(255)` NOT NULL DEFAULT `''` | Per-task audit of the image the task runs. Pinned when `Run.Start` stores the task, from the node's `image_tag` in the run's release; never mutated. |
| `inherited_from_task_id` | `uuid` NULL | Pointer for an inherited task of a rerun or rebase. `NULL` = a task this run executes. Non-NULL = a task carried forward, stored `succeeded`, from a succeeded task of the source run; it is never dispatched in this run. **Resolve-to-root semantics:** the value always points to the ROOT executed `task_id` — chain depth is bounded at 1, including rebase-of-rebase (`runplan` resolves a source task that was itself inherited to the task it inherited from). Not a foreign key — the referenced row may eventually be sweep-deleted; orphan inherits are tolerated by readers. |
| `node_key` | `text` NULL | The lowercased `<schema>.<table>` of the task's node, the key of `topology_nodes`; set when the task row is created, for a task of a run that names a release, and NULL otherwise. A partial unique index `uq_tasks_run_node` on `(tenant_id, run_id, node_key) WHERE node_key IS NOT NULL` holds a run to at most one task per node, and the partial index `idx_tasks_node_key_created` on `(tenant_id, node_key, created_at DESC) WHERE node_key IS NOT NULL` serves the read of a node's newest run or full_refresh task in a tenant (`lastRunsQuery`, the last run of a dormant node on the schedule graph), one probe per node. Its migration is a plain `CREATE INDEX`, which blocks writes to `tasks` while it builds. |
| `dispatched_at` | `timestamptz` NULL | The instant the task's first attempt was dispatched (its `task.dispatch:v1` row written to `run_controller_outbox`), so a task is dispatched at most once: `TaskCollection.MarkDispatched` stamps it, moving the task from `pending` to `dispatched` and ending its wait for a node lease, when `Run.Start` dispatches a task ready at creation, when a success makes a task ready and when the lease waker grants a waiting task its node. It is attempt 0's `dispatched_at` too. NULL on a task not yet dispatched, one waiting for a node lease included, and on an inherited task, which is never dispatched. |
| `wait_reason` | `varchar(16)` NULL, CHECK `IN ('node_lease')` | What a pending task waits for besides its upstream tasks: `node_lease` while another task holds the write lease on its node, or an older task waits for it. Set by `TaskCollection.WaitForLeases` on a ready task that cannot take its node's lease; cleared when the task is dispatched, skipped or cancelled. NULL when the task waits for nothing. The CHECK list is tied to `run.WaitReasons()` by a schema test. |
| `lease_wait_since` | `timestamptz` NULL | When the task began to wait for its node's lease: the moment it was ready, on `run-controller`'s clock; it keeps that time for as long as it waits, which orders the waiters of a node oldest first (two waits that two replicas began closer together than their clocks differ can be in the other order). NULL when the task is not waiting: its dispatch clears it and keeps the time on attempt 0 (`attempt_telemetry.task_ready_at`). The partial index `idx_tasks_lease_waiters` on `(tenant_id, node_key, lease_wait_since) WHERE wait_reason = 'node_lease'` serves the lease waker's read of the waiters. |
| `operation` | `varchar(16)` NOT NULL DEFAULT `'run'`, CHECK `IN ('run','test','build','full_refresh')` | The dbt verb this task ran — `run` (model), `test`, `build`, or `full_refresh`. Stamped when `Run.Start` stores the task: the owning run's `runs.operation`, unless the plan gives the task an operation of its own (a seed reload can: a seed's `full_refresh` in a `run` run, a view's `run` in a `full_refresh` run, a Trino materialized view's `full_refresh`; see "Seed reloads"); immutable thereafter. Every dispatch of the task carries it. Every `ListNodes`/`ListNodeTasks` query filters on this column, so a node's model-run stats and test-run stats never blend; `ListNodes` treats `full_refresh` as part of the `run` dimension (a full refresh materializes the node just as a run does), while `ListNodeTasks` reports each row's own value. |
| `plan_reason` | `text` NOT NULL DEFAULT `''` | Why the planner gave the task its operation or added it to the run, such as a seed's load reason (`columns changed; +full_refresh: true re-creates the table on every load`) or the node a view is rebuilt after (`rebuild: dropped by the load of analytics.seed_fx_rates_eur`, `rebuild: dropped by the run of ml.scores`); `''` for an ordinary task. Every dispatch of the task carries it, and a refused task's attempt 0 carries it as its error message. |
| `dependents_check` | `jsonb` NULL | The check a seed's pod runs against the warehouse before a load that creates its table again (`mode`, `engine_family`, `relation`, `allowed`, `acknowledged`, the shape of `task.dispatch:v1`'s `dependents_check`). Stored when the run is planned and read by every dispatch of the task, its first, each retry, each question of the attempt reconcile and a lease grant, so no dispatch of such a load goes out without it. NULL on every other task. |
| `rebuild_seed_key` | `text` NOT NULL DEFAULT `''` | The `node_key` of the seed, or of the Python node that replaces its table, whose task drops (or leaves stale) the relation this task rebuilds; `''` on every other task. A view below two such nodes is one task naming the first in key order. |
| `overrides_full_refresh_setting` | `boolean` NOT NULL DEFAULT `false` | True on the task of a seed whose load creates its table again although its `+full_refresh: false` keeps the table on every other load: an operator's full refresh, on every warehouse (see "Seed reloads"). Stored when the run is planned and read by every dispatch of the task, its first, each retry, each question of the attempt reconcile and a lease grant, so every dispatch carries it as `task.dispatch:v1`'s `overrides_full_refresh_setting`. False on every other task. |

`tasks` has no index on `status` alone.
Every query that filters it by status also names the run (`run_id`) or the task (`task_id`), which `uq_tasks_run_node`, `idx_tasks_run_id` and the primary key serve; pending tasks are a small share of the table, so an index on `status` would look selective for `status = 'pending'` and the planner would read every pending task of every run.

### Columns of `task_attempts`

Each attempt of a task is one dispatch and one Kubernetes Job.
`task_attempts` holds one row per attempt, keyed `(tenant_id, task_id, attempt)` with `attempt` 0-based and the last attempt allowed being the task's `max_retries`.
`run-controller` writes an attempt's row, `dispatched` and due for its first check, in the transaction that dispatches the attempt (`TaskCollection.AddAttempts`, one `INSERT … SELECT FROM unnest` for every attempt the transaction dispatches), so every attempt execution-controller can report has a row.
The foreign key to `tasks` cascades, so a swept task takes its attempts with it.

| Column | Type | Purpose |
|---|---|---|
| `tenant_id`, `task_id`, `attempt` | `text`, `uuid`, `integer` (CHECK `>= 0`) | The primary key. |
| `job_name` | `varchar(63)` NOT NULL | The attempt's Kubernetes Job: the task's Job name for attempt 0, `<prefix>-r<attempt>` for a later attempt (`domain.ComputeJobName` over the task's project, schema, table, run id and attempt). |
| `status` | `varchar(16)` NOT NULL, CHECK `IN ('dispatched','queued','running','succeeded','failed','stopped')` | The attempt's status: the six values of the contract's `attempt_status` vocabulary, which the two task streams carry. `stopped` is an attempt of a cancelled run that execution-controller stopped, recorded from its `stopped` report. It ranks `dispatched` < `queued` < `running` < any final status (`succeeded`, `failed`, `stopped`), and only ever moves up that order. |
| `stop_requested_at` | `timestamptz` NULL | When `run-controller` asked execution-controller to stop the attempt because its run was cancelled (`TaskCollection.RequestStops`), at the cancel's time on run-controller's clock; NULL until then. An attempt with it set is never asked about with a dispatch: the cancel's re-send stands in for the question. |
| `failure_class`, `failure_reason` | `varchar(32)` NULL | Why the attempt failed, as its failed report names them: a `failure_reason` of the contract's vocabulary and the `failure_class` it is filed under. NULL on an attempt that did not fail. |
| `dispatched_at` | `timestamptz` NOT NULL | When `run-controller` dispatched the attempt, on its own clock (`Attempt.DispatchedAt`): the task's `dispatched_at` for attempt 0, the time of the report that failed the attempt before it for a retry, and the time of the refusal for the attempt 0 a refusal stores, which is never dispatched. The column has no default, so a row written without it is refused. |
| `queued_at`, `started_at`, `finished_at` | `timestamptz` NULL | Stored as execution-controller reported them, and nothing is decided from them: when it accepted the attempt, and when the main container started and ended, the kubelet's own times. When the main container never started, `finished_at` is its own end when it could not start (`StartError`), else the end of the init container that failed in its place. A time Kubernetes did not give is `NULL`, and `execution_seconds` is `NULL` without both `started_at` and `finished_at`. The `task.status.updated:v1` payload in `streams.md` says which clock each is on. |
| `execution_seconds`, `exit_code`, `error_message` | `numeric(10,3)`, `integer`, `text` NULL | The attempt's measured duration, the container's exit code and its error message, as reported. |
| `log_s3_key` | `varchar(500)` NULL | S3 key of continuo's copy of a failed attempt's log, its long runs of printed rows cut by the worker; NULL for an attempt the worker did not count as failed, whose full log lies only in the customer's bucket. |
| `run_results_uri` | `varchar(500)` NULL | S3 key of the structured result block the pod printed as its last stdout line, stored with continuo's copy of a failed attempt's log and NULL for every other attempt. Python-family containers (`python-node`, `python-csv`) always print one — its message carries a deterministic error class (`ContractError` / `ReadError` / `ScriptError` / `ConformError` / `LoadError`) — while dbt containers never do, so the column is NULL for every dbt attempt. |
| `parse_cache` | `varchar(16)` NULL | Whether the Job's team container ran with the hydrated partial-parse cache: `hydrated` / `degraded` / `unknown`. NULL for an attempt that staged no parse cache (e.g. `S3_BUCKET` unset). Taken verbatim from the report's `parse_cache`, which execution-controller derives from the `parse-cache` file of the worker's exit record (`hydrated` once staged, `degraded` with why otherwise). |
| `parse_cache_reason` | `text` NULL | The degrade reason, set only when `parse_cache='degraded'` (e.g. an S3 fetch failure). |
| `dependents_check_findings` | `jsonb` NULL | What the attempt's dependents check found in the warehouse, as the report's `dependents_check` carries it: `drop_semantics`, `completeness`, `checked`, `dependents` (each `schema`, `name`, `kind`, `owner`, `depth`, `allowed`) and, on a late-binding warehouse whose operator acknowledged objects, `drops` (each acknowledged object's `schema`, `name`, `kind`, `outcome` `dropped`, `skipped` or `failed`, and a failure's `error`). NULL on an attempt that reported none. |
| `last_report_at` | `timestamptz` NULL | `run-controller`'s time of the latest save of the attempt (`TaskCollection.SaveAttempt`: each report it records, and the refusal that stores an attempt); it never moves backwards. An attempt that has ended is never saved again, so on it this is when `run-controller` recorded its end. NULL on an attempt that was only dispatched. |
| `timeout_seconds` | `bigint` NULL | How long the attempt's container may run, in seconds, decided at its dispatch (its node's declared timeout in the run's release, else `TASK_TIMEOUT_SECONDS`) and written with the row (`addAttempts`); every question and every cancel sent again carries it. NULL when the attempt stores none, as a refused attempt, which is never dispatched. |
| `next_check_at`, `checks_sent` | `timestamptz` NULL, `integer` NOT NULL DEFAULT 0 | When `run-controller` next asks execution-controller about the attempt, and how often it has asked. `next_check_at` is set 5 minutes after the attempt's dispatch; each report that moves the attempt or its facts without ending it moves it to that status's window (30 minutes for `queued` or `running`); each question moves it to the next window and adds one to `checks_sent` (see "Attempt reconcile"). The stop request of a cancel restarts `checks_sent` at 0 and sets `next_check_at` 5 minutes after the cancel; each re-send of the cancel that names the attempt moves it to the next stop window (10, 20, 40, then every 60 minutes) and adds one to `checks_sent`, and a report of a stopping task's attempt that does not end it leaves `next_check_at` on that schedule. A final status sets it to NULL. The partial index `idx_task_attempts_due` on `next_check_at` covers rows whose status is `dispatched`, `queued` or `running`. |

Every time `run-controller` writes on an attempt (`dispatched_at`, `last_report_at`, `next_check_at`, `stop_requested_at`) is its own clock's (`ports.Clock`), passed in by the code that writes it, and the attempt reconcile compares `next_check_at` only with its own clock's time (see "Attempt reconcile"): the database's clock decides nothing.
Two replicas whose clocks differ ask about an attempt at most that difference early or late.

### Columns of `attempt_telemetry`

| Column | Type | Purpose |
|---|---|---|
| `tenant_id`, `task_id`, `attempt` | `text`, `uuid`, `integer` | The primary key, and the foreign key to the attempt's `task_attempts` row. |
| `task_ready_at` | `timestamptz` NULL | When the attempt's task was ready to be dispatched, on `run-controller`'s clock: when it began to wait for its node's write lease (`tasks.lease_wait_since`), or its dispatch when the lease was free. Written with the row and never changed. NULL when there was no lease to wait for: on a task that takes none, such as a test, and on every attempt after a task's first. |
| `job_created_at`, `pod_has_machine_at` | `timestamptz` NULL | When the attempt's Job was created and when its pod got a machine, in continuo's server time, as execution-controller reported them. NULL until a report tells them. |
| `pod_name`, `machine_name` | `text` NULL | The attempt's pod and the machine it runs on. NULL until a report tells them. |
| `main_container_started_at`, `code_started_at`, `runtime_exited_at` | `timestamptz` NULL | When the attempt's main container started, when the node's runtime handed over to the node's code and when the runtime exited, as the attempt's pod told them, in continuo's server time. NULL until a report tells them, and for good when the pod did not. `task_attempts.started_at` and `finished_at` are the first and the end of the main container as Kubernetes tells them, in whole seconds. |
| `runtime_start_seconds`, `warehouse_time_seconds`, `runtime_work_seconds` | `double precision` NULL | How the time of the node's runtime splits up, as the pod worked it out on its own clock. All three are NULL when nobody told the split ("no breakdown"), and `runtime_work_seconds` alone is NULL when the node's code never started. |
| `cpu_time_seconds`, `memory_peak_bytes` | `double precision`, `bigint` NULL | The CPU time the main container used and the most memory it used at once. NULL when it was not measured. |
| `memory_limit_bytes` | `bigint` NULL | How much memory the main container of this attempt could use, as execution-controller reported it with the creation of the attempt's Job. Each attempt has the limit of its own Job, so two attempts of one task can have different ones. NULL until a report tells it, and for good when none does. |
| `query_totals` | `jsonb` NULL | The attempt's queries that ended, as its pod told them, added up per kind: a list of `kind`, `count`, `time_seconds` and, when the warehouse reported any, `rows`. NULL when there are none. It stays when the attempt's query list is deleted. |
| `query_list_stored_at` | `timestamptz` NULL | When `run-controller` stored the attempt's query list, on its own clock, with the attempt's end. The age of the list counts from here. NULL when the attempt has no list. |
| `query_list_deleted` | `boolean` NOT NULL DEFAULT false | True once the retention sweeper deleted the list. The partial index `idx_attempt_telemetry_query_list_age` on `query_list_stored_at` covers the rows whose list is there. |

The statement that inserts attempts (`TaskCollection.AddAttempts`) inserts these rows too, and the statement that saves an attempt (`SaveAttempt`) writes one only when the report told something new of it.
Each moment, each name and the memory limit stay as the first report that told them (`AttemptTelemetry.with` in `run-controller/domain/aggregate/run`), and the pod's name, its machine and since when it has it are always of one pod: the first one told with a machine.
The split, the numbers of the main container and the totals come with the report of the attempt's end (`node_telemetry`, see "Consumes: `task.status.updated:v1`").
A report the attempt does not take, because it ranks lower or the attempt has ended, adds nothing here: each report carries everything known of the attempt when it was written, so a late one tells nothing the attempt does not hold.
No run, task or attempt is decided from this table: it is read to show people where an attempt's time went, and to find the query lists that are old enough to delete.

### Columns of `attempt_queries`

One row per query of an attempt's query list: its queries that ended, as its pod told them, or at most the 300 slowest when they are more than the report of its end lists.

| Column | Type | Purpose |
|---|---|---|
| `tenant_id`, `task_id`, `attempt`, `list_index` | `text`, `uuid`, `integer`, `integer` | The primary key; the first three are the foreign key to the attempt's `attempt_telemetry` row. `list_index` is the query's place in the list, from 1, in the order the queries were sent. |
| `position` | `bigint` NOT NULL | The query's place among all the queries of the attempt, from 1, as the pod told it. It has gaps when the list holds only the slowest queries. A pod can tell one place twice, so it is no key. |
| `kind` | `text` NOT NULL | The query's first SQL keyword, such as `SELECT`, or `OTHER`: a value `pkg/nodetelemetry/spans.yaml` lists for `db.operation.name`. |
| `table_name` | `text` NULL | The table the query is about. NULL when the node's runtime does not name one. |
| `sent_after_seconds`, `time_seconds` | `double precision` NOT NULL | How long after the start of the main container the query was sent, and how long the runtime then waited for the answer. |
| `row_count` | `bigint` NULL | The rows the warehouse reported. NULL when it reported none. |
| `before_code_start`, `failed` | `boolean` NOT NULL | Whether the query was sent before the node's code started, and whether it failed or still waited for its answer when the node's runtime exited. |

No column holds a query's text.
`SaveAttempt` stores the list of the report that ends the attempt with one statement (`storeQueryList` in `run-controller/adapters/postgres/query_list_repository.go`), whatever the number of queries, and an attempt that was given a list keeps that one.
The primary key keeps the rows of one list together, so a read or a delete of a list touches no other.
The component's database login may only read and write rows, so there are no partitions to drop: an old list is deleted row by row, found through `attempt_telemetry` (see "Redis producers (via transactional outbox)").

### `runs` indexes for schedule_name access

| Index | Definition | Purpose |
|---|---|---|
| `uq_runs_active_per_schedule` | UNIQUE `(tenant_id, schedule_name) WHERE status IN ('pending','running','cancelling')` | Partial unique index enforcing one active run per schedule and tenant. The DB-level backstop for the activation check-then-act race; a violating insert (SQLSTATE 23505) is mapped to `run.ErrScheduleHasActiveRun`. |
| `idx_runs_schedule_name_created` | `(tenant_id, schedule_name, created_at DESC)` | Serves the active-run lookups (`HasActiveRun`, `GetActiveRun`) and the `DISTINCT ON (schedule_name) … ORDER BY schedule_name, created_at DESC` last-run scan behind `ListSchedules`. |
| `uq_runs_scheduled_for` | UNIQUE `(tenant_id, schedule_name, scheduled_for) WHERE scheduled_for IS NOT NULL` | At most one run per schedule slot within a tenant, so a fire made twice — by two passes, two replicas or a restart — creates one run. The insert of a cron run names it in `ON CONFLICT … DO NOTHING`, so a slot that already has its run inserts nothing (`run.ErrSlotTaken`) and the transaction stays usable. |
| `idx_runs_release_id` | `(release_id) WHERE release_id IS NOT NULL` | Serves the count of a release's `promote_seed` runs that numbers the next run id, and the topology retention sweep's check for a run that names a release. |

### Run kind values

The `runs.kind` enum discriminates run semantics:

- `cron` — a cron fire.
- `manual` — a manual run: a `StartRun` call.
- `rerun` — re-execute the source run's non-SUCCEEDED tasks + their descendants on the source run's release (`runplan.Rerun`); the source's other tasks are inherited.
  `StartRerun` mints a new `runs` row on the source's schedule (`kind='rerun'`, `source_run_id=<source>`).
  The source row is left at its terminal `FAILED`/`CANCELLED` status as an immutable historical record.
- `rebase` — restart the source run from its failure on the live release's graph of the schedule (`runplan.Rebase`): re-execute the source run's non-SUCCEEDED tasks still in that graph, the nodes the source never ran, every descendant of those and, with `include_changed_upstream`, every changed node upstream of them (a changed `content_hash`, `node_type`, `secret_ref` or upstream set; `image_tag` alone is not a change) with its descendants; the source's other succeeded tasks are inherited.
  `PreviewRebase` reports that selection without creating a run.
  `StartRebase` mints a new `runs` row on the source's schedule (`kind='rebase'`, `source_run_id=<source>`).
- `single_node_run` — exactly one task, on the live release, or on a past run's release in `release_of_run` mode.
- `promote_seed` — loads the dbt seeds of the live release into the production schema, one task per seed.
  The seed reconcile creates it with `initiated_by='system'` and `release_id` set to the live release (see "Seed Reconcile").

### User provenance

Every run records the user who initiated it.
The authenticated identity originates
at the HTTP edge (`ui`, the OIDC relying party) as the stable
`issuer-host|sub` user id and is carried into `run-controller` as the gRPC metadata header
`x-continuo-user-id` (the single canonical key, defined in `pkg/identity`).
A unary
server interceptor (`identity.UnaryServerInterceptor`) extracts the header at the
gRPC boundary and places an `identity.Identity` value on the request context; the
gRPC handlers read it via `identity.FromContext` and pass it into the
application/use-case layer, which stamps it onto the `run.Run` aggregate at creation
(`NewPendingRun` / `NewDerivedRun` / `NewSingleNodeRun`).
It persists to
`runs.initiated_by`.

When no authenticated user is present — the cron loop, which calls `StartRunHandler.HandleCronFire` in process, internal
callers, or any client that does not set the header — the identity resolves to the
`system` sentinel, so every row carries a non-null initiator.
The cancel path
(`CancelRun` / `CancelActiveRun`) records the same authenticated identity into
`cancelled_by`: when the metadata header names a real user it is authoritative;
otherwise the request's `cancelled_by` field is used (so an internal caller's
self-supplied label is preserved), and with neither the `system` sentinel is
recorded.

The `run.cancelled:v1` event carries `cancelled_by`, defaulting to the
`system` sentinel when no actor was recorded.

## Inbound Interfaces

### gRPC — `run.v1.RunService` (port 50051)

`run-controller` serves one gRPC service, `run.v1.RunService` (`run-controller/proto/run/v1/run.proto`), the only service registered on port 50051.
It serves the reads and the user-initiated commands; the cron loop calls the same start use case in process.
Each request acts for the tenant the identity interceptor placed on its context (see "Tenants"), and every handler reads and writes only that tenant's rows: a run of another tenant is a run that does not exist (`GetRun` and `ListAttemptQueries` answer `NOT_FOUND`; `ListTasks`, `ListRunAttempts` and `GetRunGraph` return nothing).
Every other internal write arrives through a Redis consumer or the attempt reconcile.
Under the chart's NetworkPolicies the port admits `agent-chat` (whose CLI subprocess calls it) and `ui` only; no other component calls `run-controller` over gRPC.

The handlers in `run-controller/internal/grpc/runservice` are thin: they take the tenant from `identity.TenantFromContext` (a request with none is `INTERNAL`), validate the request and delegate.
The reads are `run-controller/service/runreads` (`RunDetails`, `Attempts`, `QueryLists`, `Nodes`, `ScheduleGraphs`, `ScheduleTimes`, `RebasePreviewer`) over read ports in `run-controller/domain/repository`; the commands are `RunCommands` in `run-controller/service/handlers`; the schedule commands and `ListSchedules` are `schedules.Service` (`run-controller/service/schedules`), reached through the port-typed `runservice.Schedules` interface.
Statuses, run kinds and operations travel as lowercase strings of the contract's `run_status`, `task_status` and `operation` vocabularies (see `docs/arch/streams.md`, "Vocabularies"), not as enums; the `status` filter of `ListTasks` is a `task_status` value and an unknown one is `INVALID_ARGUMENT`.

| Group | Methods |
|---|---|
| Commands that start a run (take a `request_id`) | `StartRun`, `StartRerun`, `StartRebase`, `StartSingleNodeRun` |
| Commands that cancel | `CancelRun` (by run id), `CancelActiveRun` (by schedule name, takes a `request_id`) |
| Schedule commands (take no `request_id`) | `UpsertSchedule`, `DeleteSchedule`, `PreviewSchedule` |
| Run and task reads | `GetRun`, `ListRuns`, `ListActiveRunDrifts`, `ListTasks`, `ListRunAttempts`, `ListAttemptQueries`, `GetRunGraph`, `PreviewRebase`, `PreviewSingleNodeRun` |
| Node reads | `ListNodeTasks`, `ListNodes`, `ListNodeNames`, `ListNodeProjects` |
| Schedule reads | `ListSchedules`, `GetScheduleGraph`, `GetSchedulePerformance`, `ListScheduleTopologies` |

#### Idempotent commands

`StartRun`, `StartRerun`, `StartRebase`, `StartSingleNodeRun` and `CancelActiveRun` require a UUID `request_id`; an empty or malformed one is `INVALID_ARGUMENT`.
`RunCommands` runs each through `commands.Once` (`run-controller/service/commands/once.go`), which runs the command and its `command_requests` record in one transaction:

1. `Once` first looks the record up under `(tenant_id, request_id)`.
   A record with the same fingerprint is a repeat: it returns the stored run and writes nothing.
   A record with another fingerprint is `ALREADY_EXISTS` ("request_id reused with different parameters").
2. With no record it opens a transaction, runs the command and commits the command's writes and the record together.
   A command that creates a run mints the run's id up front and claims the record before it acts, so two concurrent identical calls serialise on the `(tenant_id, request_id)` key: the loser waits for the winner's transaction and, when the winner commits, finds its record and replays the winner's run.
   `CancelActiveRun` finds its run inside the transaction and claims the record under that run, after it cancelled it; a claim lost to a concurrent call rolls the transaction back and replays that call's record.
3. After five lost claims `Once` returns `commands.ErrClaimContended`, which the RPC answers `ABORTED`: callers resend the command with the same id.
4. A refused call stores nothing, so its id may be sent again.
   A cancel of a schedule with no active run acts on no run, stores nothing and is `FAILED_PRECONDITION`; the same id may cancel a run the schedule starts later.

The fingerprint is the hex SHA-256 of the command name and the parsed parameters, each followed by a NUL byte, with defaults applied; the initiator is never part of it.
Its parts are, for `StartRun`, the schedule and the operation (empty means `run`); for `StartRerun`, the source run; for `StartRebase`, the source run, `include_changed_upstream` and `expected_release_id`; for `StartSingleNodeRun`, `project.schema.table`, `metadata_source`, the source run (empty when none) and the operation; for `CancelActiveRun`, the schedule.
A `CancelActiveRun` retry answers with the run its first call cancelled even when the schedule has a newer active run.
`CancelRun` takes no request id: cancelling a run that is already `cancelling` or `cancelled` succeeds and writes nothing.
A record is kept for the 30-day replay horizon (see "Redis producers (via transactional outbox)").

Each call is counted in `continuo_command_requests_total{command, outcome}` (see `docs/arch/metrics.md`).

#### Starting a run

| Method | Schedule check | Active-run check | Outbox write |
|---|---|---|---|
| `StartRun` | Yes: a name longer than 50 characters is `INVALID_ARGUMENT` before any schedule or the topology is read, then, under the topology lock, `NOT_FOUND` when no model of the live release carries the name and it has no row in `schedules` | Yes (`FAILED_PRECONDITION` if active) | Yes — `StartRunHandler.StartInTransaction` creates, plans and dispatches the run (kind `manual`) inside `commands.Once`'s transaction (see "Run creation"). A refused selection creates no run and answers the refusal's code. Accepts an optional `operation` (`""` \| `"run"` \| `"test"` \| `"build"`, default `run`), stamped on the run and on every task and carried on each `task.dispatch:v1` dispatch. `operation=test` plans a flat fan-out over the schedule's nodes with a positive data-test count, each dispatching `dbt test` independently; a schedule with none ends `skipped` with no task. `operation=build` runs the whole-schedule dependency order (cascade-skip on failure) exactly like a plain run, except every node runs `dbt build --select <node>` (materializes and tests it) instead of `dbt run`/`seed`/`snapshot`. `operation=full_refresh` is rejected with `INVALID_ARGUMENT` before the schedule and active-run checks or any write: a full refresh targets exactly one node, never a whole schedule — the caller must use `StartSingleNodeRun` instead. |
| `StartRerun` | — | Yes | Yes — mints a new `runs` row (`kind='rerun'`, `source_run_id=src`) on the source's schedule, plans it on the source's release and dispatches its ready tasks, in one transaction. Same eligibility as `StartRebase`: source `failed` or `cancelled`, at least one task that did not succeed, no active run on `schedule_name`. Backed by `StartRerunHandler` (`run-controller/service/handlers/start_rerun.go`). Returns `run_id` and `schedule_name`. |
| `StartSingleNodeRun` | — | — (the run holds no schedule) | Yes — creates and plans a one-task run for a single node and dispatches its task, in one transaction, unless another task holds the node's write lease, in which case the task waits `pending` (see "Node write leases"). See `StartSingleNodeRun` below. |
| `StartRebase` | — | Yes | Yes — see `StartRebase` below. |

`StartInTransaction` first checks the name with `run.ValidateScheduleName`, before it reads anything: a name longer than 50 characters, the longest a run carries, is `run.ErrScheduleNameTooLong` (`INVALID_ARGUMENT`, with the message `schedule_name must be at most 50 characters long, not <n>`) whether or not a model of the live release carries it, so a dbt tag that long is listed by `ListSchedules` but can be neither started by hand nor given a cron.
It then takes the topology lock, so the live release whose models it counts is the one the run is created on, and checks the name with `SchedulePolicy.EnsureScheduleKnown` (plain reads in the command's transaction: `LiveScheduleModels.CountOf`, then `ScheduleRepository.Exists`) and the active run with `EnsureNoActiveRun`.
A name that a model of the live release carries is startable; a name only its row knows passes the check and is refused by the selection (`runplan.ErrEmptySelection`, `FAILED_PRECONDITION`), with no run.

The cron loop starts a run of kind `cron` through the same `StartRunHandler`, with `StartRunHandler.HandleCronFire` inside the fire's own transaction and with no request id (see "Schedules and the cron loop").
The schedule's row authorises the fire, so it counts no models.
A schedule with an active run is `OutcomeSkippedActive` and writes no run; a refused selection records a finished run (`OutcomeRunRefused`, with its failure reason); a slot that already has its run writes nothing (`OutcomeSlotTaken`); and a run another caller starts between the active-run check and the insert ends the fire's transaction, which rolls back and leaves the slot to a later pass.
Where a cron fire skips a schedule with an active run or records a refused selection, `StartRun` answers `FAILED_PRECONDITION` and creates no run.

> **One active run per schedule (TOCTOU backstop)**: the "at most one active run per schedule_name" invariant is enforced by the partial unique index `uq_runs_active_per_schedule ON runs (tenant_id, schedule_name) WHERE status IN ('pending','running','cancelling')`, so a run that is cancelling still holds its schedule.
> The start handlers (`StartRun`, `StartRerun`, `StartRebase`) keep a friendly pre-check (`HasActiveRun`) for the fast path, but the index is the source of truth: two concurrent starts under different request ids can both pass the pre-check, and the loser's `INSERT` fails with SQLSTATE 23505, which the repository maps to `run.ErrScheduleHasActiveRun` — so a manual loser gets `FAILED_PRECONDITION`, as on the check-first path, and a cron fire that loses rolls back and leaves its slot due, which a later pass fires again (consuming it as `skipped_active` while that run is still active).

#### Cancelling a run

| Method | Description |
|---|---|
| `CancelRun` | Cancels a run by UUID through `CancelRunHandler.CancelInTransaction` and `Run.Cancel` (see "Cancellation"), writing one `run.cancelled:v1` row; records the authenticated user (metadata header, else request `cancelled_by`) into `cancelled_by`. Answers with the run: `cancelling` while attempts of it are stopping and `cancelled` when nothing was in flight. A run that is already `cancelling` is answered as it is, with nothing written, keeping the first cancel's time, author and reason. `FAILED_PRECONDITION` when the run already ended `succeeded`, `failed` or `skipped`; `NOT_FOUND` for an unknown id |
| `CancelActiveRun` | Looks up the schedule's active run (`pending`, `running` or `cancelling`; `FAILED_PRECONDITION` when there is none) and cancels it as `CancelRun` does, inside `commands.Once`; answers with its `run_id` |

#### `StartSingleNodeRun`

Request fields: `request_id`, `project_name`, `schema_name`, `table_name`, `metadata_source` (`latest` / `release_of_run`), `source_run_id` (UUID string; required when `metadata_source=release_of_run`), `operation` (optional: `""` \| `"run"` \| `"test"` \| `"build"` \| `"full_refresh"`, default `run`), `acknowledged_dependents` (field 8, optional: the `<schema>.<name>` of each warehouse object outside continuo that an operator lets a seed's full refresh drop; trimmed, lowercased, de-duplicated and sorted by `seedreload.NormalizeObjects`; part of the request's fingerprint, as `ack=<names joined by ",">`, only when it names any, so a request id sent without it keeps its fingerprint).
Response fields: `run_id` (UUID of the new `runs` row), `schedule_name` (synthesised as `"single-node-run-<8 random hex chars>"`).
A dormant node, which any run whose task creates the table of a seed or of a Python node again includes only to rebuild it as a view or materialized view below that node, is a target like any node, and a `StartRerun` of its single-node run runs it again.

Error contract:
- `INVALID_ARGUMENT` — missing required fields, `metadata_source` unknown, `source_run_id` given with `latest` or missing with `release_of_run` or malformed, `operation` unparseable, a full refresh of a node type other than `dbt-model` and `dbt-seed` (`runplan.ErrFullRefreshUnsupported`), or a key that names an `unknown-external` node (`runplan.ErrExternalNode`; an unknown-external node has no project, so a request with an empty `project_name` is refused as a missing field first), a seed whose task the seed reload rules refuse with `seed_full_refresh_disabled` (a `run` or `build` that must load changed columns of a schema-bound seed set to `+full_refresh: false`; `runplan.ErrSeedFullRefreshDisabled`, its message starting `seed_full_refresh_disabled:`), or `acknowledged_dependents` on a run that is not a `full_refresh` of a `dbt-seed` (`runplan.ErrAcknowledgementNotAllowed`)
- `NOT_FOUND` — the target node is not in the release the run reads or another project owns it, or no release is live (`runplan.ErrTargetNotFound`); in `release_of_run` mode, the source run does not exist or holds no task at the node
- `FAILED_PRECONDITION` — the source run is not terminal, names no release (`runstart.ErrSourceHasNoRelease`), a `test` of a node without data tests (`runplan.ErrNoTests`), or a node type the vocabulary does not declare (`runplan.ErrInvalidNodeType`)
- `ALREADY_EXISTS` — the `request_id` was used with other parameters

`operation=test` of a node without a known, positive data-test count is refused.
`operation=build` has no equivalent gate — a node with zero tests is still built (`dbt build --select <node>`).
`operation=full_refresh` rebuilds the node from scratch — the project's `full_refresh` command for a `dbt-model` or its `seed_full_refresh` command for a `dbt-seed` (a distinct, optional command from the plain `seed` command); it is accepted with either `metadata_source`, and `StartRun` is the one that rejects it, since only a single-node run can target it.
A full refresh of a seed is an operator's request for one under the seed reload rules: the run also rebuilds the views below the seed, the seed's own task runs `full_refresh` only where the flag is what creates the table again (a seed that leaves `+full_refresh` unset) and `run` otherwise, a seed set to `+full_refresh: false` runs `run` with the setting overridden for the run, and its dependents check lets the load go ahead past the acknowledged objects besides the views the run rebuilds, which are gone after the load (see "Seed reloads").
A `run` or `build` of a seed is a load under the same rules, and a `test` loads nothing.
A refused trigger writes nothing.

On success: a new `runs` row is inserted with `kind='single_node_run'`, its task is stored; when the task takes its node's write lease (every operation but `test` claims one, and gets it when no other task holds the node or waits for it) it is made `dispatched` with its attempt 0 and its `task.dispatch:v1` dispatch is written to `run_controller_outbox`, and otherwise it stays `pending` with `wait_reason` `node_lease` and no attempt until the lease waker grants it the node — all in one transaction.

The synthesised `schedule_name` is neither the schedule tag of a model of the live release nor a row of `schedules`, so `ListSchedules` does not list it and a `StartRun` of that name is `NOT_FOUND`.

#### `StartRebase`

Request fields: `request_id`; `source_run_id` (UUID string of the failed/cancelled source run); `include_changed_upstream` (bool — also re-execute every changed node upstream of what the rebase re-executes, with its descendants); `expected_release_id` (the live release the caller previewed with `PreviewRebase`; `""` skips the check).

Response fields: `run_id` (UUID of the newly minted `runs` row), `schedule_name` (the source run's schedule name — rebase always lands on the same schedule).

Error contract:
- `INVALID_ARGUMENT` — `source_run_id` missing or malformed
- `NOT_FOUND` — source run does not exist
- `FAILED_PRECONDITION` — source run is not terminal, or is terminal in a state other than `failed` / `cancelled`, or already has zero tasks that did not succeed (nothing to rebase), or its schedule has an active run; the source is a `test` run (`runplan.ErrRerunOfTestUnsupported`) or names no release (`runstart.ErrSourceHasNoRelease`); the rebase on the live release has nothing to execute (`runplan.ErrNothingToRerun`), or no release is live (`runplan.ErrEmptySelection`); or `expected_release_id` is non-empty and names a release other than the live one (`runstart.ErrLiveReleaseMoved`, message exactly `the live release changed; preview again`)
- `ALREADY_EXISTS` — the `request_id` was used with other parameters

The handler checks the source's eligibility and the schedule's active run first; inside the transaction `Planner.Rebase` reads the live release under the topology lock and compares it with `expected_release_id` before it reads anything else, then reads the source's tasks, the release each inherited task's result was built on (`TaskCollection.RunReleasesOf`: the release of the run of its root task, through the transaction; a root task that is gone or whose run names no release falls back to the source's release), each release a source task was built on restricted to the source run's nodes (`Graph`, once per release) and the schedule's graph on the live release (`ScheduleGraph`), widens that graph with every rebuild of the source that did not succeed and, when the source ran it, the seed or the Python node it rebuilds after (`withOwedRebuilds`: such a view is often in no schedule, and that node's task already dropped it), reads the live release once more with the nodes the source held beyond its schedule, such as the views it rebuilt, when that graph lacks one (`liveUpstreams`: the upstream nodes of each node are compared there, and nothing is selected from it), selects with `runplan.Rebase`, and applies the seed reload rules to the seeds the rebase loads.

On success: a new `runs` row is inserted with `kind='rebase'`, `source_run_id=<src>`, `schedule_name=<src.schedule_name>`, `release_id`/`promotion_seq` of the live release and `operation` of the source, its tasks are planned on the live release's graph of the schedule (`runplan.Rebase`), and attempt 0 and a `task.dispatch:v1` row of each ready task that takes its node's write lease are written (a ready task whose node is held waits `pending`) — all in one transaction.
The source `runs` row is **not** mutated; it remains at its terminal status forever as the historical record.

#### `PreviewRebase`

Request fields: `source_run_id` (UUID string of the failed/cancelled source run); `include_changed_upstream` (as `StartRebase`).
It takes no `request_id`.

Response fields: `release_id` and `promotion_seq` (the live release previewed — a caller sends `release_id` back as `StartRebaseRequest.expected_release_id`); `total_nodes` (tasks of the rebase, re-executed plus inherited); `will_run` (tasks it re-executes, the sum of the four counts that follow); `failed_or_skipped` (source tasks that did not succeed); `new_nodes` (live schedule nodes the source never ran); `changed_upstream` (changed upstream nodes it re-executes, 0 without `include_changed_upstream`); `downstream` (every other re-executed task); `inherited` (source successes carried over); `changed_nodes` (every changed upstream node the option adds, listed whether or not it is set, ordered by project, schema and table: `project_name`, `schema_name`, `table_name`, `downstream` — the number of nodes below it in the live schedule — and `last_success_seconds`, the `execution_seconds` of its latest successful attempt, 0 when it has none).

Error contract: as `StartRebase`, except that an active run on the schedule does not refuse a preview and no release is compared.

The counts describe the plan the rebase would create, seed reloads included: each rebuild task the seed reload rules add is counted under `downstream`, and `inherited` counts the tasks that plan carries over (`runplan.Preview.Replan`).

`runreads.RebasePreviewer` (`run-controller/service/runreads/rebase_preview.go`) serves it: it reads the source run, checks `Run.CanBeRebaseSource`, begins a transaction, runs `Planner.Rebase` without an expected release (under the topology lock, as every live-release read), rolls the transaction back, and reads each changed node's last successful duration with `RunReadRepository.LastSuccessDurations` — one query over `task_attempts` for the latest succeeded attempt with a positive `execution_seconds` of a succeeded, non-test task of each node (an inherited task has no attempt, so it never answers).
Maintenance mode does not refuse it: it creates no run.

#### `PreviewSingleNodeRun`

Request fields: `project_name`, `schema_name`, `table_name`, `metadata_source`, `source_run_id`, `operation` and `acknowledged_dependents`, each as `StartSingleNodeRun`.
It takes no `request_id`.

Response fields: `release_id` and `promotion_seq` (the release the run would name; empty when no release is live); `operation` (the run's); `tasks` (`PlannedTask`, sorted by `<schema>.<table>`: `project_name`, `schema_name`, `table_name`, `node_type`, `operation` — the task's own, else the run's —, `plan_reason`, `rebuild_seed_key`, `overrides_full_refresh_setting` and `dependents_check_mode`, `check` on a seed load that creates its table again); `refresh_on_schedule` (`ScheduledNode`, sorted by `node_key`: each node right below a seed whose load creates its table again that no task rebuilds or runs, never a dbt test, with its `schedule_name`, empty for a dormant node, and its `materialized`, from `runstart.Selection.RefreshOnSchedule`); `drop_semantics` (the warehouse family of the first task's dependents check, `schema_bound` or `late_binding`, empty when no seed's load creates its table again); `drops_seed_table_first` (beside it, the opposite of the `SeedLoadMacro` of that seed's load plan, `runstart.Selection.SeedLoadMacro`: true when the load drops the seed's table before it creates it again, on Postgres and DuckDB, and false when the seed load macro replaces it in one commit, on Trino, or when no seed's load creates its table again; a reader takes a `late_binding` load with it false as one that replaces the table, which is also how it reads an older run-controller that never sets the field); `refusal` (`code`, the canonical gRPC name, and `message`), set when `StartSingleNodeRun` would refuse the request, with no task.

Error contract: a request `StartSingleNodeRun` refuses before it plans (`singleNodeInput`: the identity triple, the metadata source, the source run id, the operation) is `INVALID_ARGUMENT`.
Every refusal `commandError` maps to `NOT_FOUND`, `INVALID_ARGUMENT` or `FAILED_PRECONDITION` once the request parses is answered in `refusal` with that code and the start's message; any other failure is `INTERNAL`.

`handlers.SingleNodeRunPreviewer` (`run-controller/service/handlers/preview_single_node_run.go`) serves it: it begins a transaction, runs `StartSingleNodeRunHandler.Select`, the selection `HandleInTransaction` makes before it writes (the source run's checks in `release_of_run` mode, then `Planner.SingleNode`, under the topology lock on the live release), and rolls the transaction back, so it writes no run, task, outbox row or command record.
Maintenance mode does not refuse it: it creates no run.

#### Run and task reads

| Method | Description |
|---|---|
| `GetRun` | One run (`Run`: `run_id`, `schedule_name`, `kind`, `operation`, `status`, `failure_reason`, `release_id`, `promotion_seq`, `initiated_by`, the creation, start, completion and last-progress times, and `cancelled_at`, `cancelled_by`, `cancellation_reason` from the cancel on). `NOT_FOUND` for an unknown run or one of another tenant |
| `ListRuns` | With `schedule_name`, a schedule's completed runs; with `release_id` (field 4), every run of any status that names the release, optionally only those of one `kind` (field 5: `cron`, `manual`, `rerun`, `rebase`, `single_node_run` or `promote_seed`; empty keeps every kind; `RunReadRepository.ListReleaseRuns`). Newest first (`RunSummary`: `run_id`, `schedule_name`, `status` (a `run_status` value), `created_at` and `completed_at` (UTC, to the millisecond, as the stages of the run's attempts are; `completed_at` is empty while the run is active), `failure_reason` — `stalled`, `empty_selection` or `invalid_node_type` for a run that failed without a failed task, empty otherwise — `kind` (field 7) and `release_id` (field 8, empty when the run names none)), with `total_count` of every run the filter matches. `page_size` is clamped to `[1, 200]`, `0` meaning 50; a negative `page_offset` is 0. Naming both or neither of `schedule_name` and `release_id` is `INVALID_ARGUMENT` (`exactly one of schedule_name and release_id is required`), and so is a `kind` that is not a run kind, whichever list is asked for. ui reads a release's `promote_seed` runs this way |
| `ListActiveRunDrifts` | `latest_promotion_seq` and, for each schedule, its newest active (`pending`, `running` or `cancelling`) run with that run's `promotion_seq` (0 when it names no release) |
| `ListTasks` | A page of a run's tasks, newest first, optionally only those in one `task_status`. A `page_size` of 0 or less means 50, with no upper bound; a `page_offset` of 0 or less is 0; `total_count` counts every task the filter matches. A run that does not exist or belongs to another tenant returns no task |
| `ListRunAttempts` | The attempts of a run's tasks, or of one task when `task_id` is set, ordered by `task_id` then `attempt`. `page_size` is clamped to `[1, 200]`, default 50 when unset; negatives in `page_offset` are treated as 0; `total_count` counts every attempt the filter matches. Per attempt: `task_id`, `project_name` (field 18, the project of the attempt's task), `attempt`, `job_name`, `status`, `failure_class`, `failure_reason`, `exit_code` (0 when unknown, so a 0 is a clean exit only on a `succeeded` attempt), `dispatched_at`, `queued_at`, `started_at`, `finished_at`, `execution_seconds` (0 until recorded), `error_message`, `log_s3_key`, `run_results_uri`, `telemetry` (field 17, an `AttemptTelemetry`: where the attempt's time went, where its pod ran, what its main container used and its queries added up, unset on an attempt that was refused; see "The stages of an attempt") and `dependents_check` (field 16, a `DependentsCheckFindings` read from `task_attempts.dependents_check_findings`: `drop_semantics`, `completeness`, `checked`, `dependents` (`DependentObject`: `schema`, `name`, `kind`, `owner`, `depth`, `allowed`) and `drops` (field 6, `DependentDrop`: `schema`, `name`, `kind`, `outcome`, `error`; field 5 is reserved), unset on an attempt that ran no dependents check); an unreported fact is unset or empty. An empty or malformed `run_id`, or a malformed `task_id`, is `INVALID_ARGUMENT` |
| `ListAttemptQueries` | The query list of one attempt, and its queries added up per kind; see "The query list of an attempt" |
| `GetRunGraph` | See below |

`GetRunGraph(run_id)` returns the run's tasks (`project_name`, `schema_name`, `table_name`, `task_id`, the task's `status`, the node's `schedule_name` and `node_type` in the run's release, and, for a task that waits for its node's write lease, `wait_reason`, `waiting_on_run_id` and `waiting_since`, fields 8, 9 and 10, then the task's own `operation` (field 11, `run` for the empty operation) and `plan_reason` (field 12)), the edges among them (`from_node_id` the dependent, `to_node_id` its dependency, ids `project.schema.table`), `run_promotion_seq` (the run's `promotion_seq`) and `latest_promotion_seq` (the live one).
Nodes and edges are read from the release the run names (`topology_nodes`, `topology_edges`), not from the live release, so a run's graph does not change when a later release is promoted.
A run's tasks are chosen from the release it names, so the graph node metadata (`schedule_name`, `node_type`) and `ListNodeTasks`' content hash and node type describe what the run executed.
The graph holds tasks only, so it never holds an `unknown-external` node, which has no task.
A run that names no release returns its tasks with no edges and `run_promotion_seq` 0; an unknown run, or one of another tenant, returns no nodes.
A consumer reads `run_promotion_seq` 0 as "drift unknown".
An empty or malformed `run_id` is `INVALID_ARGUMENT`.

`ListTasks` carries each task's `attempt` (field 9 of `Task`) and `max_retries`, its own `operation` (field 16: `run`, `test`, `build` or `full_refresh`, which a seed reload can make differ from the run's) and its `plan_reason` (field 17, empty for an ordinary task).
The `task_status` vocabulary a task's status and the `ListTasks` filter use names every task status: `pending`, `dispatched` (an attempt was sent to execution-controller, which has not acknowledged it), `queued` (execution-controller accepted the attempt, which waits for Job capacity), `running`, `stopping` (a stop was requested of the task's attempt, which has not answered it), `succeeded`, `failed`, `cancelled` and `skipped`.
A `Task` carries `cancelled_at` and `cancelled_by` only while its status is `cancelled`, so a task that was stopping and then succeeded or failed shows no cancel.
The `run_status` vocabulary names every run status, `cancelling` (a cancel was requested; the run waits for its attempts to stop) included; the run's own `cancelled_at` and `cancelled_by` are set from the cancel on, while it is cancelling too.

**Waiting for a node's lease.**
A pending task that waits for its node's write lease is read with `wait_reason` `node_lease` and `waiting_since`, the time it began to wait, wherever a task is read: `Task` (`ListTasks`; fields 13, 14 and 15, `waiting_since` a `Timestamp`), `NodeTask` (`ListNodeTasks`; fields 19, 20 and 21, `waiting_since` an RFC3339 string) and `RunGraphNode` (`GetRunGraph`; fields 8, 9 and 10, `waiting_since` an RFC3339 string).
`waiting_on_run_id` names the run whose task holds the lease on the node.
It is read from `node_leases` when the task is read, in the tenant the read is built for, and never stored on the task, so it is empty while the node is free and the lease waker's grant is on its way.
The three fields are empty on every task that waits for nothing, a dispatched task included.

#### The stages of an attempt

`ListRunAttempts` and `ListNodeTasks` return with each attempt where its time went: its stages, one after the other, each named after the system that spent it.
`GetSchedulePerformance` returns them added up per system ("Schedule reads" below).
`run-controller/domain/stages` works them out for all three, so every reader of `RunService` gets the same numbers.
The worker works out the stages too, for node telemetry export ("Node telemetry export" in `worker.md`, which says what it does with a moment nobody told).
While every moment is known the two tell the same times, which the attempts of `pkg/nodetelemetry/testdata/attempt_stages.json` hold them to: a test of each side reads them.
`service/runreads` calls it on each of these reads, over the times of `task_attempts` and `attempt_telemetry`; no stage is stored.
While an attempt runs, `run-controller` is not told how the time of its runtime splits up: the node's page and the run's page take that from the live numbers of the attempt's pod ("Where an attempt's time went" in `ui.md`).

| Stage | It starts when | It ends when |
|---|---|---|
| `continuo_lease_wait` | the task was ready (`attempt_telemetry.task_ready_at`) | the attempt was dispatched |
| `continuo_wait` | the attempt was dispatched (`task_attempts.dispatched_at`) | its Job was created |
| `kubernetes_wait` | its Job was created (`attempt_telemetry.job_created_at`) | its pod got a machine |
| `kubernetes_start` | its pod got a machine (`attempt_telemetry.pod_has_machine_at`) | its main container started |
| `runtime_start` | its main container started (`attempt_telemetry.main_container_started_at`, else `task_attempts.started_at`) | the node's code started; the queries sent before that do not count |
| `warehouse_time` | a query was sent | its answer was back; every query the pod told of counts, dbt's own included, and time that several share counts once |
| `runtime_work` | the node's code started | the node's runtime exited; the queries sent in between do not count |
| `runtime` | its main container started | the node's runtime exited |
| `continuo_end` | the node's runtime exited (`attempt_telemetry.runtime_exited_at`, else the end of the main container, `task_attempts.finished_at`) | `run-controller` recorded its end (`task_attempts.last_report_at`) |

The root `GLOSSARY.md` defines every stage but `runtime`, which stands in the place of runtime start, warehouse time and runtime work while the attempt goes on, and on an attempt that ended when nobody told how the time of its runtime splits up ("no breakdown").
The split comes with the report of the attempt's end (`attempt_telemetry.runtime_start_seconds`, `warehouse_time_seconds` and `runtime_work_seconds`).
The pod worked it out on its own clock, so each of the three stages is as long as the pod told, and they are listed one after the other, though the queries lie inside the other two.
The moments the pod told come before the ones Kubernetes tells, which are in whole seconds.
`mask`, which runs the runtime, can end up to 2 seconds after it ("The telemetry process" in `components/execution-controller.md`): that time counts as `continuo_end`, or as `runtime` when the pod did not tell when the runtime exited.

Each stage has a `state`, a value of the `attempt_stage_state` vocabulary, and a length in `milliseconds`:
- **`ended`** — it is over, and its length is known.
  A length of 0 is a stage that took no time.
- **`current`** — the attempt is in it now, and the length is the time spent in it so far.
- **`unknown`** — `run-controller` was not told when it started, when it ended or whether the attempt got to it.
  Its length is 0 on the wire and says nothing, so a reader shows it as unknown.

The rules (`stages.Of`):
- A stage lasts from the moment that starts it to the moment that starts the next one, and it is `unknown` when one of the two was not told.
- The stage after the last moment known is the one the attempt is in, or the one it ended in, which lasts until its end was recorded.
  A stage the attempt did not reach is not listed: an attempt whose image could not be pulled ends in `kubernetes_start`.
- An attempt whose end nobody saw can have got further than the last moment known, so every stage after that moment is `unknown`, up to `continuo_end`.
  It is an attempt whose main container ran and of whose end no time was told: its start or the split of its runtime was told, or it succeeded, as an attempt does whose Job completed and whose pod was gone before the worker saw it.
  An attempt whose Job ran past its deadline is one too when the worker did not see the end before Kubernetes deleted the pod, as when it restarted in between: it then tells the start of the main container and no end.
  It is also an attempt that failed `node_lost`, `job_missing` or `attempt_lost` with no end of its main container told: that container can have run.
  Its `whole_milliseconds` is known, because `run-controller` recorded its end.
  In every other attempt that ended, a main container with no start told counts as one that never started, so the stage after the last moment known lasts until the end was recorded.
  That is wrong when the container ran and `run-controller` was not told so: in a stopped attempt that execution-controller settled while the worker was offline, in an attempt that failed `worker_offline` or `control_plane_unavailable` although its Run had reached the worker, or in one whose main container started and whose Job then ran past its deadline, both while the worker was down.
- `runtime_work` is not listed when the pod told that the node's code never started.
- The split of a container that was killed stops before the container's end.
  The time it does not cover counts as `runtime_work`, or as `runtime_start` when the node's code had not started.
- When the split was told and nobody saw the end, only a `runtime_start` that was over by the pod's last words is known, and the stages after it are `unknown`.
- The split can end after the end that was told, which Kubernetes tells in whole seconds and the pod on a clock that can drift from continuo's.
  Then the runtime exited when its split ends.
- Only a task's first attempt can have `continuo_lease_wait`.
  It is 0 when the node's write lease was free, and it is not listed on a task that takes no lease, such as a test.
- The moments come from several clocks, and the kubelet's are in whole seconds, so one can lie before the moment ahead of it.
  Such a moment counts as the one ahead of it, so no stage is below zero.
  Every moment counts in whole milliseconds, so the stages add up to `whole_milliseconds` exactly when none is `unknown`.
- `whole_milliseconds` runs from the first moment known of the attempt to its recorded end, or to now while it goes on.
  `run-controller` stamps these moments itself, and one that others tell later than the recorded end, or than now, counts as that end or as now.
  So nothing the worker, Kubernetes or the pod tells can make an attempt longer.
- A `finished_at` counts only when the pod did not tell when the runtime exited, and when the main container has a start and does not end before it.
  With no start it is the end of an init step, or of a main container that could not start, which is part of `kubernetes_start`; before the start, as when the clock of the pod's machine was set back between the two, it does not say when the container ended.
- An attempt with no `attempt_telemetry` row has an `unknown` `continuo_lease_wait` when it is a task's first, and `unknown` stages up to the start of its main container.
- An attempt 0 that a refusal stored was never dispatched and has no `telemetry`.

For example, this first attempt waited 1.5 seconds for its node's write lease:

| Moment | Time | Stage that starts there | Length |
|---|---|---|---|
| its task was ready | `09:00:00.000` | `continuo_lease_wait` | 1500 ms |
| dispatched | `09:00:01.500` | `continuo_wait` | 120 ms |
| its Job was created | `09:00:01.620` | `kubernetes_wait` | 400 ms |
| its pod got a machine | `09:00:02.020` | `kubernetes_start` | 2980 ms |
| its main container started | `09:00:05.000` | `runtime_start` | 3100 ms |
| its split puts the queries here | `09:00:08.100` | `warehouse_time` | 35600 ms |
| its split puts the work here | `09:00:43.700` | `runtime_work` | 3300 ms |
| its runtime exited | `09:00:47.000` | `continuo_end` | 1300 ms |
| its end was recorded | `09:00:48.300` | — | whole 48300 ms |

With no split told, the three stages in the middle would be one, `runtime`, of 42000 ms.
Had its main container started at `09:00:02`, 20 ms before the pod got its machine, `kubernetes_start` would be 0 and `runtime_start` would count from `09:00:02.020`.

Beside the stages `AttemptTelemetry` carries:
- the moments the attempt itself does not hold: `task_ready_at`, `job_created_at`, `pod_has_machine_at`, `main_container_started_at`, `code_started_at`, `runtime_exited_at` and `end_recorded_at`
- `pod_name` and `machine_name`
- what the main container used: `cpu_time_milliseconds` and `memory_peak_bytes`, both `optional`, so a number that was not measured is unset and never 0
- how much memory that container could use: `memory_limit_bytes`, `optional` too, set from the creation of the attempt's Job on, also while the attempt goes on, and unset when nobody told it; a node's medians have none
- `query_totals`, the attempt's queries that ended, as its pod told them, added up, one entry per kind: `kind`, `count`, `milliseconds` and `rows`, which is unset when the warehouse reported none

One that is not known is unset or empty.

#### The query list of an attempt

`ListAttemptQueries` returns which queries the runtime of one attempt sent to the warehouse.
It takes `task_id` and `attempt`, the attempt's number from 0, and answers with:

| Field | What it holds |
|---|---|
| `state` | What became of the list, a value of the `query_list_state` vocabulary (below) |
| `queries` | The list, in the order the queries were sent: of each query its `position` among all of the attempt's, its `kind`, its `table` (empty when the runtime does not name one), `sent_after_milliseconds` from the start of the main container, `milliseconds`, `rows` (unset when the warehouse reported none), `before_code_start` and `failed`. Never its text. Empty in every state but `listed` |
| `total_count` | How many queries `totals` counts. When they are more than the queries listed, those are the slowest |
| `totals` | The same `query_totals` the attempt's `telemetry` carries |

The list and the totals hold the queries that ended, as the attempt's pod told them.
"The telemetry process" in `components/execution-controller.md` says what they have of a query that never ended, and "Telemetry port" in `components/worker.md` what they have when the main container was killed at once, such as for its memory.

| `state` | What it says |
|---|---|
| `not_ended` | The attempt goes on; its list comes with its end |
| `no_breakdown` | The attempt ended and nobody told how the time of its runtime splits up, so nothing is known of its queries. An attempt that never got to its runtime is one too |
| `listed` | `queries` holds the list. It is empty when the split was told and no query: the attempt sent none, or ended before it told of one |
| `lost` | The attempt sent queries, which `totals` counts, and no report brought its list: a restart of the worker may have lost some of them, or the only report of the end that arrived was an answer told again, which leaves the list out |
| `deleted` | `run-controller` deleted the list because it was older than `NODE_TELEMETRY_QUERY_LIST_DAYS`; `totals` stays |

`runreads.QueryLists` (`run-controller/service/runreads/query_lists.go`) works the state out over one read of the attempt and its list (`repository.QueryListReader`), made with one statement, so the state and the list are of the same moment.

Error contract:
- `INVALID_ARGUMENT` — an empty or malformed `task_id`, or an `attempt` below 0
- `NOT_FOUND` — the tenant has no such attempt; another tenant's attempt is one it does not have

#### Node reads

##### `ListNodeTasks`

Request fields: `project_name`, `schema_name`, `table_name`, `limit` (capped server-side at 50; passing 0 or a value greater than 50 yields 50), `operation` (`""` \| `"run"` \| `"test"` \| `"build"` \| `"full_refresh"`, default `run`; any other value is `INVALID_ARGUMENT`).

Response: an ordered list of `NodeTask` rows, most recent first (`runs.created_at DESC`), scoped to the requested `operation` — a node's `run`-operation history and `test`-operation history are always disjoint slices, never blended, except that requesting `operation=run` (or the default) also matches `full_refresh` tasks, since a full refresh materializes the node just as a run does; each returned row still carries its own `operation` value (`run` or `full_refresh`), so the caller can tell them apart.
Tasks whose runs were created at the same moment keep one order, by `task_id`.
Each row is one task with `tasks.operation = <operation>` (or, for `operation=run`, `tasks.operation IN ('run','full_refresh')`), and carries:

- run-level: `run_id` (= `runs.run_id`), `schedule_name`, `kind` (`cron` | `manual` | `rerun` | `rebase` | `single_node_run` | `promote_seed`), `run_status` (the run's `runs.status`, active statuses included)
- task-level: `task_id`, `task_status`, `attempt` (the number of the task's current attempt, 0-based), `image_tag`, `operation` (`run` | `test` | `build` | `full_refresh`), `plan_reason` (field 25, the task's `tasks.plan_reason`: why the planner added the task or chose its operation, such as `rebuild: dropped by the load of analytics.seed_users`; empty for an ordinary task), `content_hash` and `node_type` (field 24) (the node's content hash and type in the run's release, read from `topology_nodes` through `runs.release_id` and the task's `node_key`; both empty when the run names no release or its release lacks the node), and, while the task waits for its node's write lease, `wait_reason` (`node_lease`), `waiting_on_run_id` (the run whose task holds the lease) and `waiting_since` (RFC3339), fields 19, 20 and 21, each empty otherwise
- attempt-level, from the task's latest attempt: `started_at`, `completed_at` (the attempt's `finished_at`), `error_message`, `log_s3_key`, `run_results_uri`, `failure_class`, `failure_reason` — empty/null when the task has no attempt yet (e.g. a task still in `pending`) or the attempt has not reported the fact; `run_results_uri` is additionally empty for any attempt whose container printed no structured result block (every dbt attempt), and `failure_class` and `failure_reason` are empty unless the latest attempt failed
- `blocking_objects` (field 22): on a task whose latest attempt failed `unowned_dependents`, the lowercased `<schema>.<name>` of each dependant its dependents check found and did not allow, in the findings' order; empty otherwise.
  ui's full-refresh dialog offers them to be acknowledged
- `attempts` (field 23): every attempt of the task, in attempt order, each a `TaskAttempt` as `ListRunAttempts` returns it, with what its node telemetry tells (`telemetry`: where its time went, where its pod ran, what its main container used and its queries added up per kind); empty when the task has no attempt.
  `limit` counts tasks, not attempts

Besides the rows, the response carries `outage` (field 2, a `ViewOutage`): the node's open row in `view_outages` (`state` `missing` or `stale`, `since` RFC3339, `seed_node_id` the seed or the Python node whose task did it, lowercased `schema.table`, and `run_id` that task's run), read by `runreads.Nodes.ViewOutage` under the request's tenant, whatever the requested `operation`; unset when the node has none.

It also carries `medians` (field 3, a `NodeMedians`): what the node's last succeeded runs took and used, so that a reader sees whether a number is a usual one.
`runreads.mediansOf` works them out on each read, from the rows the read returns, and nothing is stored or decided from them:
- They are of the newest 10 of the node's last 50 tasks of the requested `operation` whose latest attempt succeeded, each with the numbers of that attempt, so the time of a failed try is in none of them.
  `runs` says how many there are, 0 when none succeeded.
  `limit` cuts the tasks that are returned and never the medians: the read always takes 50.
- There is one for each stage a run has a time for (`stages`), one of the whole time, one of the main container's CPU time and one of its memory peak.
- A number the attempt does not have takes no place in its median, neither as zero: a stage that is `unknown` or that the attempt did not have, a whole time with an unknown `continuo_lease_wait` or with no recorded end, and a CPU time or a memory peak nobody measured.
  So each median (`Median`) says how many `runs` it is of beside its `value`, and it is unset when no run has the number.
- The median of an even count is the mean of the two in the middle, rounded half up to a whole millisecond or byte.

They are not the `median_duration_sec` of `ListNodes`, which is of the time of the main container alone, over every succeeded task of the last 50.

All timestamps are RFC3339 strings; empty string indicates the field is not yet populated.

Implementation: `postgres.NodeRunRepository.List` reads the history in one SQL statement, so a task and its attempts are of the same moment.
A CTE picks the node's newest tasks of the requested `operation`, `limit` of them; the statement then joins to those tasks alone their `task_attempts` and `attempt_telemetry` rows, both by primary key, their node in the run's release and the lease a waiting task waits for.
It returns one row per attempt, and one for a task with no attempt; the repository gathers the rows into one `NodeRun` per task, and the task's attempt-level facts are those of its last attempt.

Error contract:
- `INVALID_ARGUMENT` — any of `project_name`, `schema_name`, `table_name` missing, or an unknown `operation`

##### `ListNodes`

Request fields: `search` (case-insensitive **exact** match on `table_name`; `""` = no filter — not a substring match despite matching against a single coordinate), `project_name` (exact match; `""` = all projects), `limit` (page size, default 50, clamped to `[1, 200]`), `offset` (page offset, default 0, negative treated as 0), `operation` (`""` \| `"run"` \| `"test"` \| `"build"` \| `"full_refresh"`, default `run`; any other value is `INVALID_ARGUMENT`), `dormant_only` (field 6; true keeps only the dormant nodes).

Response: `nodes` — one `NodeSummary` per node of the tenant's live release whose type a release builds (`model.BuiltNodeTypes`, so never an `unknown-external` node, under either of its type names, nor a dbt test) and that matches the filters; `total_count` — the full match count before paging.
A node the live release does not hold is not listed, whatever runs it had, and a tenant with no live release gets an empty list.
Two nodes of the release that share a project, schema and table make one row, with the type and schedule of the first node key and the larger declared timeout.
The `test` operation lists only the nodes with a known, positive data-test count.
Stats cover each node's most recent 50 tasks under the requested `operation` (the query filters `tasks.operation`), so the Nodes catalog keeps a node's model-run health and test-run health apart: the same node has its model stats under `operation=run` and its test stats under `operation=test`.
A node with no task under the operation is listed with `task_count` 0, an empty `last_status` and `last_run_at`, `success_rate_pct`, `median_duration_sec` and `p95_duration_sec` -1 and `flaky_rate_pct` 0.
Rows are ordered by `last_run_at DESC`, the nodes with no task last, with `(project_name, schema_name, table_name)` tiebreakers.
Requesting `operation=run` (or the default) additionally folds in `full_refresh` tasks — a full refresh materializes the node just as a run does, so the catalog keeps one `run`-dimension row per node rather than splitting a second row out for it; every folded-in row reports `operation='run'` in the response, matching the requested filter.
`ListNodeTasks` is where a full-refresh task's own operation is visible.

Each `NodeSummary` carries `project_name`, `schema_name`, `table_name`, `task_count` (field 4: the tasks in the stats window, at most 50), `success_rate_pct` (-1 when no terminal tasks in the window), `median_duration_sec`/`p95_duration_sec` (-1 when unmeasurable), `flaky_rate_pct`, `last_status`, `last_run_at` (the creation time of the run of the node's newest task under the operation, `full_refresh` folded into `run` (`listedOperation`); empty when it has none; under `run` it is the last run the schedule graph shows for a dormant node), `operation` (echoing the requested filter), `timeout_seconds` (proto field 12; the task timeout the node's tasks get: the timeout the **live** release declares for the node — when several nodes of the live release share a project, schema and table, the largest declared value — else the install's task timeout, `TASK_TIMEOUT_SECONDS`) `timeout_declared` (field 13; true when the live release declares the node's timeout, false when `timeout_seconds` is the install default), `node_type` (field 14; the node's type in the live release) and `dormant` (field 15; `model.IsDormant` of that type and the node's schedule: true for a node continuo builds that belongs to no schedule.
A run started by hand executes it, and any run whose task creates the table of a seed or of a Python node again includes it only to rebuild it, as a view or materialized view below that node).
The repository returns the declared timeout as it is stored, NULL when the live release declares none, and `runreads.Nodes.ListNodes` (`run-controller/service/runreads/nodes.go`) resolves both fields from it with `run.EffectiveTimeout`, the function `run.TaskTimeout` applies to a node when a dispatch's `timeout_seconds` is chosen, so the catalog and the dispatches agree on a node's timeout; a declared timeout equal to the install default is still `timeout_declared` true.
`last_status` is the newest task's status, so it can be `dispatched` or `queued` while a task waits and `skipped` for a task a failure blocked (the proto comment lists `succeeded|failed|running|stopping|queued|dispatched|cancelled|skipped|pending`).
`flaky_rate_pct` is the share of the window's tasks whose `tasks.attempt` is above 0, that is, tasks that needed a retry.
`median_duration_sec` and `p95_duration_sec` are the median and the 95th percentile of the window's durations (`PERCENTILE_CONT`, rounded to whole seconds), so one very slow run does not move the median.
Each duration comes from one task's succeeded attempt (`finished_at - started_at`); a task with no succeeded attempt contributes none.

Implementation: `postgres.NodeRunRepository.ListNodes` runs one statement (`listNodesQuery`), so the page and the total come from one snapshot of one live release.
`nodes` reads the live release's `topology_nodes` of the built types (`builtNodeTypeNames`) and applies every filter before any task is read; `dormant_only` keeps the rows `dormantNodeCondition` keeps (an empty `schedule_name` and a type of `dormantNodeTypeNames`, the types `model.IsDormant` calls dormant), the condition `ListScheduleTopologies` counts with, so the filter, each row's `dormant` and the dormant count agree.
Every read of `tasks` keeps the operation through `listedOperation`, the fragment `GetScheduleGraph`'s last runs use too.
`last_runs` finds each node's newest task under the operation: with a search, which names one table, it probes that table's tasks through `idx_tasks_node_identity`; without one, it reads the tenant's tasks (of the requested project, when one is given) once and groups them.
`page` orders and slices the nodes, and `ranked` → `windowed` → `agg` compute the stats of the page's nodes only, over each node's most recent 50 tasks, a duration coming from each task's latest succeeded attempt (one primary-key probe of `task_attempts` per task).
The total is joined to the page, so an empty page (offset past the end, or no match) still returns one row, which carries the total and no node.

Error contract: an empty or non-matching filter set yields an empty `nodes` list with `total_count = 0`, not an error; an unknown `operation` is `INVALID_ARGUMENT`.

| Method | Description |
|---|---|
| `ListNodeNames` | Distinct table names of the nodes `ListNodes` lists: the live release's `topology_nodes` of the built types (`builtNodeTypeNames`), a dormant node that never ran included, never a node the live release does not hold, whatever runs it had; optionally filtered by project; in byte order (`COLLATE "C"`). Powers the Nodes-tab search autocomplete. |
| `ListNodeProjects` | Distinct project names of the same nodes, a project whose nodes never ran included, in byte order (`COLLATE "C"`), no filter. Powers the Nodes-tab and Remediation-tab project filters. |

#### Schedule reads

`ListSchedules` is served by `schedules.Service.List`, `GetScheduleGraph` and `ListScheduleTopologies` by `runreads.ScheduleGraphs`, and `GetSchedulePerformance` by `runreads.ScheduleTimes`.

- `ListSchedules` returns one `ScheduleSummary` per schedule name of the tenant that the live release carries (a model's `topology_nodes.schedule_name`, counted by `LiveScheduleModels.CountByScheduleName`) or that has a row in `schedules`, ordered by `schedule_name` in byte order.
  Each carries `schedule_name`; the row's `cron`, `timezone`, `description`, `paused`, `next_fire_at` (unset while paused or when the cron fires no more), `version`, `updated_by` and `updated_at`; `model_count`, the models of the live release with the name (0 for a row whose models are gone: such a schedule, while not paused, records a failed run at each fire until a release brings its models back, it is paused, or its cron is removed); `cron_words`, the cron in English (empty when `CronParser.Describe` cannot read it); `has_active_run` (a `pending`, `running` or `cancelling` run holds the schedule); and the last run: `last_run_id`, `last_run_status` (a `run_status` value) and `last_run_at`, empty or unset when the schedule never ran.
  A name with no row has an empty `cron`, `paused` false, `version` 0 and no `next_fire_at` or `updated_at`.
  A row whose stored cron or timezone does not parse (`ScheduleRepository.ListStoredCronInvalid`, such as one whose zone the image's timezone database lacks) is listed with no cron, whether or not the live release carries its name: it fires nothing, `UpsertSchedule` saves a new cron over it and `DeleteSchedule` removes it.
  The list makes four plain reads (the model counts, the rows, the unparsable names and `LastRunReader.GetLastRunPerSchedule`) in no transaction.
  A name no model carries and no row names, such as a single-node run's synthesised name, is not listed.
  A tag of the live release longer than 50 characters is listed like any other, though `StartRun` and `UpsertSchedule` refuse it (`INVALID_ARGUMENT`), since no run can carry it.
- `GetScheduleGraph(schedule_name)` and `ListScheduleTopologies` read the live release's nodes and edges from `run-controller`'s own topology tables (`postgres.ScheduleGraphRepository`, `run-controller/adapters/postgres/schedule_graph_repository.go`); catalog serves neither.
  Each read starts from the tenant's `live_release`.
  The graph is the schedule's nodes (through `idx_topology_nodes_schedule`), the edges into them, and the one-hop upstream nodes outside the schedule those edges name (of other schedules, dormant or unknown-external), whatever their type, plus the live `promotion_seq`.
  An edge is `from_node_id` the dependent `to_node_id` its dependency, ids `project.schema.table`; an `unknown-external` node a schedule's node reads is therefore returned with `node_type` `unknown-external`, an empty `project_name` and `schedule_name`, and the id `.schema.table` (the empty project followed by the schema and table, so it starts with a dot).
  Each node carries `project_name`, `schema_name`, `table_name`, `node_type`, its own `schedule_name`, `dormant` (field 6; `topology.Node.IsDormant`, true for a node of a type a release builds whose `schedule_name` is empty, so a dormant node a schedule's node reads is returned with `dormant` true) and `last_run_at` (field 7; for a dormant node, the creation time of the run of its newest `run` or `full_refresh` task in the tenant, RFC 3339, the last run `ListNodes` reports under `operation=run`; a `test` or `build` task is no run of it; empty for a dormant node with no such task and for every other node).
  The last runs come from one `lastRunsQuery` over the dormant nodes' keys, which keeps the tasks through `listedOperation` bound to `run`, one probe of `idx_tasks_node_key_created` per key, and a graph with no dormant node runs none.
  A schedule the live release does not hold returns no node, and a tenant with no live release gets an empty graph with `promotion_seq` 0 (consumers read 0 as unknown).
  An empty `schedule_name` is `INVALID_ARGUMENT`.
- `ListScheduleTopologies` returns one row per schedule of the live release: its `node_count` (nodes with an empty `schedule_name` are not counted, so an `unknown-external` or a dormant node adds neither a schedule nor a model to any count) and `last_updated_at`, the live release's `topology_releases.loaded_at`, the time `run-controller` loaded it; and, once for the response, `dormant_node_count` (field 2), the live release's nodes `dormantNodeCondition` keeps: an empty `schedule_name` and a type of `dormantNodeTypeNames`, the types `model.IsDormant` calls dormant, the condition the `dormant_only` filter of `ListNodes` uses too.
  One statement (`summariesQuery`) reads the schedules and the count, so both are of the same release; a live release whose every node is dormant returns no schedule and its count.
  It is empty, with a count of 0, when no release is live.
- `GetSchedulePerformance(schedule_name, runs)` tells how long the schedule takes when it runs to its end, and where that time goes.
  It is of the last times the schedule got to its end, the newest first.
  `runs` is of how many: 0 or less means 14 (`DefaultPerformanceRuns`), and more than 30 means 30 (`MaxPerformanceRuns`).
  - A task counts for the schedule when its node's `schedule_name` in the run's release is the schedule of the run, or when its node is a dbt seed, which the schedule's nodes read.
    Every other task builds a node outside the schedule, such as a view below a table the run created again ("Seed reloads" and "Views below a Python node that replaces its table" below), and is in no number of the answer.
    When the run's release is not stored, nothing says which schedule a node belongs to, and every task of the run counts.
    The rule reads the node's schedule and not `tasks.rebuild_seed_key`, because a task that a rerun inherits does not keep that key.
  - The schedule got to its end in a completed run of operation `run` in which at least one task counts and every task that counts is `succeeded`, one the run inherited included.
    So the run itself can be `failed`, at a view outside the schedule.
    A run that only tests, or that builds, does other work with the same nodes and is left out.
  - `runs` holds one entry (`TimedRun`) for each time the schedule got to its end: `run`, the run in which it did (`RunSummary`), and `earlier_runs`, the runs that one continues, the oldest first.
    A rerun and a rebase continue the run `runs.source_run_id` names, so the read goes back from run to run until one came from none, or from one that is not stored.
    A failed or cancelled run and the reruns and rebases that finished it are therefore one entry, and one that nobody finished is in none.
    Of two reruns of one run, only the one in which the schedule got to its end is in the entry.
    A rerun or a rebase that continues a run in which the schedule had already got to its end, straight or through others, has no entry.
  - `node_time` (`NodeTime`) is the time of every attempt of every task that counts, over `run` and `earlier_runs`, added up (`whole_milliseconds`) and split by system, each stage counted for the system it is named after (`stages.Split`).
    The time of a `runtime` stage, which nobody split between the runtime and the warehouse, stands apart in `no_breakdown_milliseconds`, and the time that went to stages of unknown length in `unknown_milliseconds`.
    A system (`SystemTime`) with no stage of known length has no `milliseconds`, and `unknown` says that a stage of its has no known length; an unknown `runtime` stage makes both the runtime and the warehouse unknown.
    `whole_incomplete` says that the whole leaves out a time nobody recorded: a `continuo_lease_wait` or the end of an attempt.
    `node_time` is unset when no attempt that counts was dispatched.
  - `length_milliseconds` is how long the schedule took: of each run of the entry, the time from its creation to the end of its last attempt that counts, added up.
    The time between two runs is not in it, and neither is a node outside the schedule that is built last.
    The time a node of the schedule waits for a node outside it, such as a view it reads, is in it.
  - `nodes` holds each node that has a task that counts in one of these runs (`NodeSystemMedians`), the one with the longest median whole time first, the ones with none last, and then by name.
    Its medians are of the entries in which an attempt of it succeeded (`runs` says in how many), each with the times of the newest attempt that did: the whole time, each system, and the runtime and the warehouse together where nobody told the split.
    So a node that failed in the first run of an entry and succeeded in the rerun has one time in it, the one that succeeded.
    A time the attempt does not have, a system with a stage of unknown length included, takes no place in its median, and each median says how many entries it is of, as in `ListNodeTasks`.
    `node_type` is the node's type in the newest of the runs it has a task in, empty when that run's release is not stored.
  - Two SQL statements read the entries (`postgres.TimedRunReadRepository`): the first their runs, and the second the tasks that count of these runs, with every attempt of theirs, so the medians are of the runs returned.
    The first looks at the completed runs of the schedule from the newest one back until it has as many entries as asked for, so a failed run in between costs the look at its tasks and takes no place.
    The second looks the attempts up in the order of their key and leaves the order of the rows to `run-controller`, which takes them in while Postgres looks the next ones up.
    `run-controller` adds the times up on each read and stores none.
  - A schedule that never got to its end returns no run and no node, and an empty `schedule_name` is `INVALID_ARGUMENT`.
  - The ui adds up the attempts of the run page itself (`splitTime`): `run-controller/domain/stages/testdata/time_split.json` holds cases of attempts and their split, and a test of each side reads them, so the two add up the same way.

#### Schedule commands

`UpsertSchedule`, `DeleteSchedule` and `PreviewSchedule` change, or preview, the cron of a schedule; which models a schedule runs comes from their dbt tag.
They take no `request_id`, act for the request's tenant, and record the caller's identity (`identity.FromContext`, the system sentinel when the call carries none) as `updated_by`.
`schedules.Service` serves them:

- **`UpsertSchedule`** (`schedule_name`, `cron`, `timezone`, `description`, `paused`, `expected_version`).
  Before it reads anything it refuses a name `run.ValidateScheduleName` refuses, the check every run constructor makes: an empty name, or one longer than 50 characters (`run.MaxScheduleNameChars`, counted in characters as `runs.schedule_name`, a `varchar(50)`, counts them), since no run of the schedule could carry it (the refusal also matches `run.ErrScheduleNameTooLong`).
  It refuses as well a negative `expected_version`, and a cron (trimmed first) or zone `CronParser.Parse` refuses.
  It then reads the row (`Get`; a row whose stored cron does not parse counts as found, at its version), refuses an `expected_version` above 0 that is not the version of the row it read (a missing row is at version 0), checks a name with no row with `SchedulePolicy.EnsureNameCarried`, builds the edit (`schedule.New` for a first cron, `Replace` over a stored row, `ReplaceUnreadable` over an unparsable one) and saves it at the version it read (`Save(s, storedVersion)`, 0 when there was no row).
  With `expected_version` 0 the last write wins: a save that finds the row moved on (another edit saved first, or another create won the insert) reads the row again and saves over it, up to three tries in all (`lastWriteWinsTries`), and then fails stale.
  With a version above 0 a stale save fails at once.
  The answer is the schedule as saved and its next three fires (none while paused).
  A name that has a row is edited, paused, resumed or removed whatever the live release holds.
- **`DeleteSchedule`** (`schedule_name`) deletes the row, after which the schedule runs only when someone starts it.
  A name with no row succeeds, and a run of the schedule in progress goes on.
- **`PreviewSchedule`** (`cron`, `timezone`) parses as `UpsertSchedule` does and answers with the cron in words (empty when `Describe` cannot read it) and its next three fires from now, writing nothing.

The component runs each statement on the autocommit pool, opens no transaction and takes no topology lock, so it cannot deadlock with a fire, which locks the schedule row and then the topology: a save of a row a fire holds waits for that fire to commit, and since a fire leaves the version, the save then finds the version it read.
One mapping, `Server.scheduleError` (`run-controller/internal/grpc/runservice/schedules.go`), serves all three:

| Error | gRPC code |
|---|---|
| `schedules.ErrInvalid` (an empty name or one longer than 50 characters, a negative `expected_version`, a cron or zone the parser refuses) | `INVALID_ARGUMENT`, with the refusal's own message (`schedule_name must be at most 50 characters long, not <n>` for a long name, the parser's for a cron or zone) |
| `schedule.ErrUnknownName` (a first cron for a name no model of the live release carries) | `NOT_FOUND` |
| `schedule.ErrStaleVersion` (an `expected_version` the row is not at, or three lost last-write-wins tries) | `ABORTED`, message `schedule was changed by another edit` |
| anything else | `INTERNAL`, logged |

Maintenance mode refuses `UpsertSchedule` and `DeleteSchedule`, and not `PreviewSchedule` (see "Maintenance mode").

#### Command errors

One mapping, `Server.commandError` (`run-controller/internal/grpc/runservice/commands.go`), serves every command and `PreviewRebase`:

| Error | gRPC code |
|---|---|
| `commandrequest.ErrReused` | `ALREADY_EXISTS` ("request_id reused with different parameters") |
| `commands.ErrClaimContended` | `ABORTED`: the claim of the request id was lost to concurrent calls that kept rolling back; the caller resends with the same id |
| `commands.ErrWrongRun` | `INTERNAL`: a defect in `run-controller`; nothing the command wrote was kept |
| `runstart.ErrLiveReleaseMoved` | `FAILED_PRECONDITION`, message exactly `the live release changed; preview again` |
| `repository.ErrRunNotFound` | `NOT_FOUND` "source run not found" |
| `run.ErrTaskNotFound`, `run.ErrScheduleNotFound` (no model of the live release carries the schedule name and it has no row in `schedules`), `runplan.ErrTargetNotFound` | `NOT_FOUND` |
| `runplan.ErrFullRefreshUnsupported`, `runplan.ErrExternalNode`, `runplan.ErrSeedFullRefreshDisabled`, `runplan.ErrAcknowledgementNotAllowed`, `run.ErrScheduleNameTooLong` (a `StartRun` of a name longer than 50 characters, the longest a run carries) | `INVALID_ARGUMENT`, with the error's message |
| `run.ErrScheduleHasActiveRun`, `run.ErrAlreadyTerminal`, `run.ErrSourceMustBeTerminallyFailedOrCancelled`, `run.ErrNothingToRerun`, `run.ErrNothingToRebase`, the plan refusals above, `runstart.ErrSourceHasNoRelease`, `svchandlers.ErrSourceRunNotTerminal`, `svchandlers.ErrNoActiveRun` | `FAILED_PRECONDITION` |
| anything else | `INTERNAL`, logged |

`RunCommands` calls `StartRerunHandler.HandleInTransaction`, `StartRebaseHandler.HandleInTransaction`, `StartSingleNodeRunHandler.HandleInTransaction` and `StartRunHandler.StartInTransaction` inside `commands.Once`'s transaction.
Rerun and rebase share one body, `derivedRunCreation.createInTransaction` (`run-controller/service/handlers/derived_run_creation.go`): the four-step eligibility check (source exists, source terminal, source has at least one task that did not succeed, no active run on `schedule_name`), then the selection and the write (new `runs` row, its tasks and its dispatches).
Each supplies the kind, the eligibility predicate and the selection: `Planner.Rerun` for a rerun, and `Planner.Rebase` with the request's `include_changed_upstream` and `expected_release_id` (`runstart.RebaseOptions`) for a rebase.
The refusals the planner raises are mapped as in "Run creation".

### Maintenance mode

`MAINTENANCE_ENABLED` is read once at startup from the shared ConfigMap; `run-controller` refuses to start unless the value is exactly `true` or `false` (see `docs/arch/04-component-ownership.md`, "Maintenance Mode Convention").
While it is `true`, no new run starts:

- The cron loop consumes each slot that comes due with no run (`continuo_cron_fires_total{outcome="skipped_maintenance"}`) and moves the schedule's next fire on.
  A consumed slot is not caught up later: the schedule next runs at its next slot after maintenance is off.
- The four run-starting methods, `StartRun`, `StartRerun`, `StartRebase` and `StartSingleNodeRun`, and the two schedule edits, `UpsertSchedule` and `DeleteSchedule`, answer gRPC `UNAVAILABLE` with the message `continuo is in maintenance mode: new work is not accepted until it is turned off` and the trailer `continuo-maintenance: true` (`MaintenanceGatedMethods`, `run-controller/internal/grpc/server.go`).
- The seed reconcile starts no `promote_seed` run: its 60-second loop does not run and a promotion's own pass is skipped.
  A promotion is still stored and still moves the live-release pointer, and the seeds adopted on a first promotion are still recorded.
- `CancelRun`, `CancelActiveRun` and every read, `PreviewRebase`, `PreviewSingleNodeRun` and `PreviewSchedule` included, are not refused, so an operator can still stop a run and inspect state.
  Runs already started continue to their terminal status: their ready tasks and the next attempts of their retried failures are still dispatched, the lease waker still grants a freed node to its waiter, and the attempt reconcile, which also sends the cancels of cancelling runs again, keeps running.

### HTTP server (port 8082)

| Route | Method | Description |
|---|---|---|
| `/health` | GET | Process-up probe; always 200 while the process can serve HTTP |
| `/ready` | GET | Readiness probe backed by the liveness registry |
| `/livez` | GET | Liveness probe backed by the liveness registry |

Port 8082 serves health checks only; the commands that start a run are served over gRPC on 50051.
Kubernetes points `readinessProbe` at `/ready` and `livenessProbe` at `/livez`.
A `startupProbe` also checks `/ready`, every second for up to 6 minutes, with no readiness delay after it, so the pod turns Ready as soon as it can serve; the 6 minutes outlast each of the 5-minute waits, for Postgres and for Redis, described below, because running out of them restarts the container.

At startup the health server comes up before the first dependency connection, so `/livez` answers while the process waits for Postgres (`pkg/db.Connect`) and for Redis (`pkg/redis.WaitForRedis`: 1 s → 10 s backoff, 5-minute budget; a Redis error reply such as `WRONGPASS` exits at once; in `REDIS_ACL_MODE=perComponent` the permission fence runs next and stops the start when the login reaches keys outside its own, see `docs/arch/04-component-ownership.md`, "Credential Convention").
A `startup` gate (`liveness.Registry.AddStartupGate`) holds readiness at 503 until the cron loop, consumers and gRPC server are running.

`/ready` returns 200 only when every registered background worker (each Redis
stream consumer plus the outbox processor) is live and the cached dependency
probes pass — Redis/Postgres (5s TTL); otherwise 503.
A consumer goroutine that
returns a non-nil error (a genuine exit, distinct from the clean `nil` return on
context cancel) marks itself unhealthy in the registry, flipping `/ready` to 503
so Kubernetes stops routing to the degraded pod.

`/livez` returns 200 only when every registered worker is live and its
heartbeat is fresh — it deliberately excludes the dependency probes `/ready`
checks, so a transient Redis/Postgres outage does not restart a pod whose
consumers are already retrying against it.
A 503 from `/livez` is what
actually restarts the pod.
Each Redis stream consumer registers both a worker
(flips on a genuine, non-nil exit) and a heartbeat probe — `Healthy(3 *
time.Minute)`, cached with a 10s TTL — so a consumer whose read loop is
wedged but has not exited also trips liveness.
The outbox processor registers
both as well — a worker plus an `outbox_processor_heartbeat` probe,
`Healthy(60 * time.Second)` against a 5 s fallback poll tick — so a wedged outbox
loop trips liveness within a minute, while an idle-but-live one never does.

Readiness and liveness are therefore a deliberate split: a dependency outage
stops traffic without restarting the pod (its consumers keep retrying), while
a dead or wedged consumer restarts the pod regardless of dependency health.

### Graceful shutdown

On SIGTERM/SIGINT the lifecycle manager runs an ordered sequence whose total
duration is bounded by `SHUTDOWN_GRACE` (default 15s) for handlers that honor
their context — a `Close()`-style handler that ignores `ctx` is not itself
bounded by it: (1) stop intake by cancelling the root context so consumers
and the outbox processor stop reading new work and unwind their in-flight
handler — the handler's next database call fails against the cancelled
context, its transaction rolls back, and the message is left un-ACKed for
redelivery; (2) drain — wait on a WaitGroup for those tracked goroutines to
return, capped at half the grace period; (3) close infra — run the
registered shutdown handlers (gRPC/HTTP servers, the schedules listener,
Postgres, Redis) against a fresh live context with its own deadline fixed at the
moment `Shutdown` starts, while step 2 is capped independently at half the
grace budget; together they leave infra teardown at least the other half of
the budget, live, derived from `context.Background()`, never the
just-cancelled root context.
`main` blocks
on the lifecycle completion channel, so there is no fixed sleep.
The cron
loop is one of the tracked goroutines: step 1 cancels its context, so a fire
in progress rolls back rather than being waited for, and its slot fires once,
late, on a later pass (another replica's, or the next start's).

**StartRerun preconditions (enforced atomically):**
1. Source run must exist
2. Source run must be terminal (`FAILED` or `CANCELLED`)
3. Source run must have at least one non-SUCCEEDED task
4. No active run on `schedule_name`

On success: a new `runs` row is inserted with `kind='rerun'`, `source_run_id=<src>`, `schedule_name=<src.schedule_name>`, `release_id=<src.release_id>`, `promotion_seq=<src.promotion_seq>` and `operation` of the source.
The source row is left untouched — it stays at its terminal status as the immutable historical record.
In the same transaction `runplan.Rerun` plans the new run over the source's tasks in the source's release: every non-SUCCEEDED task + its descendants among the source's tasks is stored `pending`, every other task is stored `succeeded` and inherited (`inherited_from_task_id`), and each pending task with no pending upstream claims its node's write lease and, when it gets it, is made `dispatched` with its attempt 0 and one `task.dispatch:v1` row; one whose node is held waits `pending`.
A source that is a `test` run (`runplan.ErrRerunOfTestUnsupported`) or names no release (`runstart.ErrSourceHasNoRelease`) is refused with `FAILED_PRECONDITION` and nothing is written.

### Redis consumers

Every consumed stream follows the same three-layer path:

1. **Adapter** (`run-controller/adapters/redis/`): a `pkg/redis.StreamConsumer` reads the stream and delegates each `goredis.XMessage` to a per-stream binding (`*_binding.go`).
   The binding calls a per-stream parser (`*_parser.go`) to turn the raw `XMessage` into a typed `events.<Event>` struct from `run-controller/domain/events`.
   Parser failures (malformed payload, missing required field, bad UUID, unknown enum value) are wrapped with `pkg/events.ErrPermanent`; `pkg/redis.StreamConsumer` writes an `ErrPermanent`-wrapped failure to `consumer.dead_letter:v1` (producer `run-controller`, `failure_kind=permanent`) and acknowledges the message only after that write succeeded, so it leaves the pending list immediately without being lost.
   Every run-controller consumer runs its handler under the default 30 s deadline, except `release.promoted:v1`, which allows 5 minutes because one message reads an artifact from S3 and then loads a whole topology in one transaction.
   A plain handler error is retried once inline after 100 ms; if both attempts fail the message stays in the PEL and the periodic reclaim sweep redelivers it, until a failure on its fifth delivery dead-letters it (`failure_kind=transient_exhausted`).
   The sweep takes only entries idle for the reclaim gate, which `pkg/redis` derives from the handler deadline as the deadline plus one minute: 90 s, or 6 minutes for `release.promoted:v1`.
   A message the consumer has in hand (the unsettled messages of its current read batch) never reaches it, because the consumer re-claims those every 5 s; another replica takes over a message left pending by a crashed, stopped or stuck consumer only after that idle time.
   An unreachable dependency (a refused or reset Postgres connection, a Postgres connection-class SQLSTATE, an S3 connection error or 5xx while reading a topology artifact) is not a failed delivery: the consumer pauses with a 1 s doubling to 60 s backoff and runs the same message again once the dependency answers.
   See `docs/arch/05-error-classification.md`.
2. **Dedup + transaction** (in the binding): a binding that needs input from outside the database (`release.promoted:v1` reads its topology artifact from S3) first completes the parsed event through its handler's `Load` step, before any transaction opens.
   The binding then obtains a `run-controller/service/uow.UnitOfWork`, calls `Begin`, then runs `pkg/messageprocessing.DedupWithOutboxEntryID` against run-controller's `message_processing` table, keyed on `(message_id, stream_name)` and on the carried `outbox_entry_id`.
   A duplicate commits the empty txn and returns nil (consumer ACKs).
   A miss inserts a `processing` row and continues into the handler under the same tx.
3. **Handler** (`run-controller/service/handlers/`): pure orchestration over `uow.UnitOfWork` — no `sqlx`, no `goredis`, no JSON parsing, and no `run-controller/adapters/*` import.
   The handler reads/writes through the aggregate-level ports exposed by the UnitOfWork (`Run() repository.RunRepository`, `Schedules() repository.ScheduleRepository`, `LiveScheduleModels() repository.LiveScheduleModels`, `Outbox() ports.OutboxPublisher`, `Clock() ports.Clock`, `Topology() repository.TopologyRepository`, `Materializations() repository.MaterializationRepository`, `TaskCollection(tenantID) run.TaskCollection`, `TaskGraph(tenantID) run.TaskGraph`, `Attempts() repository.AttemptRepository`, `Leases() repository.LeaseRepository`).
   These ports live in `run-controller/domain/repository` (collection-like aggregate ports) and `run-controller/service/ports` (`Clock`, `OutboxPublisher`, `TopologyArtifactReader`); concrete implementations live in `run-controller/adapters/postgres`.
   On success the binding marks the `message_processing` row `completed`, the outbox-and-state writes commit together, and the consumer ACKs.

| Stream | Consumer group | Handler |
|---|---|---|
| `task.status.updated:v1` | `run-controller-task-status-updated` | `AttemptReportHandler` — applies execution-controller's report of one attempt through `Run.RecordAttemptReport`: the attempt by rank, then the task, the dispatch of the tasks a success makes ready, the next attempt of a retried failure, the skip of the tasks a final failure blocks and the run's finalization (see "Attempt reports and finalization"); when the report makes a task of a run `run-controller` planned on a release, with an operation other than `test`, succeeded, it also records the version the task loaded in `node_materializations` (see "Seed Reconcile"); and when the report ends a task of such a run, it closes or opens view outages and counts a seed reload's end (see "Seed reloads"). A report for a run `run-controller` never created, for a task the run it names does not hold (no task has that id, or another run holds it), or for an attempt `run-controller` never dispatched, is permanent and dead-lettered at once; a report for a run that has ended is acknowledged and changes nothing |
| `release.promoted:v1` | `run-controller-release-promoted` | `ReleasePromotedHandler` — stores the promoted release's topology (`topology_releases`, `topology_nodes`, `topology_edges`) once, moves `live_release` only to a higher `promotion_seq`, and runs the seed reconcile when the pointer moved (see "Promoted topologies and the live release" and "Seed Reconcile"). The binding reads the topology artifact from S3 before it opens the transaction. The transaction takes the topology advisory lock first, so it never interleaves with another promotion, a seed reconcile pass or a topology prune. |

Transient handler errors (e.g. a database error) intentionally return plain errors.
The consumer retries them inline once, after 100 ms; only if that retry fails too does the message stay pending for the periodic reclaim sweep.
A `task.status.updated:v1` report that can never be applied is not transient: a run's row and tasks are stored in the transaction that creates it, before any task is dispatched, and each attempt's row in the transaction that dispatches it, so a report for a run with no row under its envelope's tenant (the run's lock returns `postgres.ErrNotFound`), for a task the run it names does not hold (`run.ErrTaskNotHeld`, which covers a task another run holds) or for an attempt the task has no row of (`run.ErrAttemptNotIssued`) never becomes valid.
The binding (`permanentWhenNeverValid`) wraps all three with `pkg/events.ErrPermanent`, and the consumer dead-letters the message on its first delivery.

### Metrics endpoint

`run-controller` serves Prometheus metrics at `GET /metrics` on `METRICS_PORT` (default `9464`), a listener of its own that is bound during startup; the component refuses to start when the port is taken.
It emits `continuo_consumer_handler_duration_seconds`, `continuo_consumer_dead_letters_total`, `continuo_consumer_infra_pauses_total`, `continuo_consumer_lag` and `continuo_consumer_pending` for every consumer group it runs; `continuo_outbox_published_total`, `continuo_outbox_publish_failures_total`, `continuo_outbox_backlog`, `continuo_outbox_oldest_open_age_seconds` and `continuo_outbox_dead_letters` for `run_controller_outbox`; `continuo_runs_stalled_total`, the runs the attempt reconcile ended by its stall rule, which only a defect in `run-controller` causes; `continuo_runs_cancelling` and `continuo_runs_cancelling_overdue`, gauges of the runs that are `cancelling` and of those cancelled more than 15 minutes ago that still wait for attempts to stop, set on every attempt reconcile pass; `continuo_run_cancel_seconds`, a histogram (buckets 1 s to 1 h) of the time from a run's cancel to the report that ends it `cancelled`; `continuo_node_lease_waiters`, a gauge of the tasks waiting for a node's write lease, set on every lease waker pass; `continuo_node_lease_wait_seconds`, a histogram (buckets 1 s to 4 h) of how long a task waited before the waker, or the attempt reconcile's stall check, granted it its lease; `continuo_node_leases_repaired_total`, the leases the waker deleted because their task had ended without releasing them, which only a defect in `run-controller` causes; `continuo_command_requests_total{command,outcome}`, the calls of the commands that name a request id, by `created`, `replayed`, `conflict` or `no_run`; `continuo_cron_fires_total{outcome}`, the cron loop's fires by `started`, `skipped_active`, `skipped_maintenance`, `empty_selection`, `invalid_node_type`, `missed` and `failed`: every outcome but `failed` is counted once the fire's transaction has committed, and `failed` is counted by the pass for a fire that returned an error (a planner error, a failure to insert the run or the fire's 30 s bound), outside any committed transaction, unless the loop's own context has ended; `continuo_schedules{state}`, a gauge of the `schedules` rows of every tenant by state, `scheduled` (not paused), `paused` and `unparsable` (the stored cron or timezone does not parse, paused or not), each row in one, set at the end of every cron loop pass; `continuo_seed_reloads_total{action,outcome}`, the seed loads that create the seed's table again (a seed task with a dependents check) that ended and the seed loads the planner refused, by `action` (`load`, or `full_refresh` when the seed's task applied a full refresh or overrides the seed's full refresh setting) and `outcome` (`loaded`, `stopped`, `refused`, `failed`), every pair exported at 0 from boot; `continuo_seed_reload_stops_total{reason}`, the tasks of a seed reload, a seed's load or a view's rebuild, that a seed rule stopped before they changed the warehouse, by `unowned_dependents`, `engine_mismatch`, `seed_full_refresh_disabled`, `seed_full_refresh_undefined`, `full_refresh_undefined` or `seed_full_refresh_macro_conflict`, each exported at 0 from boot; `continuo_view_outage_seconds`, a histogram (buckets 5 s to 24 h) of how long a view a seed load dropped or left stale stayed so until a task of it succeeded; `continuo_views_missing{state}`, a gauge of the open `view_outages` rows of every tenant by `missing` and `stale`, read at scrape time under a 2-second budget (a failed read exports no sample and logs at WARN); and `go_sql_*` for its Postgres pool, plus the Go runtime and process collectors.
Every series also carries `component=<name>`.
Lag, pending and backlog are read at scrape time with a 2-second budget.
See `docs/arch/metrics.md` for the series, labels and chart values.

### gRPC — `run.v1.FailedLogErasure` (port 50051, beside `run.v1.RunService`)

Failed-log erasure, which an admin starts with `continuo erase` (flow 24 of `03-sequence-flows.md`; its errors in `05-error-classification.md`, "Failed-log erasure").
`EraseTenant` sets `error_message`, `log_s3_key` and `run_results_uri` of every attempt of the caller's tenant to NULL, in batches of at most 500 attempts a transaction, and is refused with `FAILED_PRECONDITION`, naming the runs, while a run of the tenant has not ended.
`EraseAttempts` does the same for each named attempt (`<task id>/<attempt>`, the attempt counted from 0), skips one the tenant does not hold, and is refused while a named attempt has not ended.
`message_processing.payload` keeps its copy of each consumed `task.status.updated:v1` until the retention sweeper deletes it; the failed-log erasure leaves it alone.
A call with `dry_run` set makes the same checks, counts and changes nothing; a second call counts 0; each call that changed something, or that an error stopped once it had begun, logs one `failed-log erasure` line with `tenant_id`, `named`, `failed_log_copies`, `failure_messages`, `failure_lines`, `reason`, the caller's `user_id` and, when an error stopped it, `stopped_by`.

## Outbound Interfaces

### Redis producers (via transactional outbox)

All Redis publishes go through `run_controller_outbox` → background `pkg/outbox.Processor`.
The outbox entry and the state mutation are committed in the same transaction, guaranteeing at-least-once delivery.

Every row `run-controller` writes is stored with the tenant of its run: the stored payload is `{"tenant_id": …, "payload": …}` (`pkg/outbox.WrapTenant` when the row is written, `UnwrapTenant` when it is rendered), and the relay renders the envelope's `tenant_id` from it.
A row that names no tenant is refused when it is written, and one found without a tenant when it is rendered is a permanent failure: it is dead-lettered at once.

The processor wakes when a transaction that wrote `run_controller_outbox` rows commits: an `AFTER INSERT` trigger, `run_controller_outbox_notify`, sends a `pg_notify` on the channel `run_controller_outbox`, and the relay's dedicated listener connection turns it into a wake signal.
A fallback poll every 5 seconds publishes rows whose retry came due (an `UPDATE`, which sends no notification) and recovers a notification lost while the listener reconnected.
Each wake or tick drains the table: it claims up to 100 due rows per batch (`FOR UPDATE SKIP LOCKED`, in `(created_at, id)` order) and runs batch after batch for as long as a batch settles rows (publishes them, reschedules them for a retry or dead-letters them), so a burst of thousands of pending rows clears within seconds.
Within one batch it pipelines all XADDs over a single Redis connection (`OutboxPublisher.PublishBatch`) and flips the whole successful subset to `processed` in one `UPDATE … WHERE id = ANY(...)`; only the failed subset takes per-row retry/fail handling, and a row is published at most 13 times before it is dead-lettered.
Every XADD goes to the prefixed key (`continuo:<stream>`) with `NOMKSTREAM` and never creates the stream: while the stream is missing, before `streams-init` has run or after Redis lost its data, the publish fails with `stream <key> does not exist; the streams-init step creates it` and the row follows the retry curve (about 24 minutes over its 13 attempts) before it is dead-lettered `transient_exhausted`.
Per-aggregate FIFO holds because the claim leaves out rows queued behind an older open row of their aggregate and the pipeline issues XADDs in the claim order over one connection; a younger row sent in the same pipeline as an older row that failed can reach its stream before the older row's retry.
The claim, the withholding rules and the wake-up are described in `docs/arch/05-error-classification.md`, "Outbox processor resilience".

A row that is dead-lettered produces an `outbox.dead_letter:v1` entry in the same transaction that marks it `failed`.
The entry carries the fields the row would have published (`original_fields`, rendered by `run-controller`'s `OutboxPublisher.Render`, which implements `pkg/outbox.Renderer`), its creation time (`original_created_at`) and the outbox table (`run_controller_outbox`), so `dead-letter-controller` can store the dead letter and republish those fields on a redrive.
A row whose payload `Render` cannot decode produces an entry with an empty `original_fields`; that dead letter is stored but not redrivable.
See `docs/arch/streams.md`, "Dead-letter streams and redrive".

`OutboxPublisher.Append` writes all the rows of a transaction with one multi-row `INSERT` per 1,000 rows (`pkg/outbox.CreateAll`), stamping `created_at` in event order; the insert trigger fires once per statement, so the relay wakes once.

Each XADD appends without a length cap; `dead-letter-controller`'s trim loop bounds stream length, keeping every entry until each contract consumer group has acknowledged it and quarantining entries a lagging group still needs once they pass the retention cap (see `docs/arch/streams.md`, "Stream trimming").

A retention sweeper (`pkg/retention.Sweeper`, default hourly, `RETENTION_SWEEP_INTERVAL_MINUTES`) prunes five otherwise-unbounded tables on one timer.
The first three use DB-clock cutoffs:
- `run_controller_outbox` rows with `status='processed'` older than the retention window (`RETENTION_DAYS`, default 7).
- `message_processing` dedup rows, whatever their state, older than the longer of that window and the 30-day replay horizon (`model.ReplayHorizon`), so a dead letter redriven inside the horizon is still deduplicated.
  The state does not matter because the row's insert commits with the handler's writes: a committed row is a handled message.
  A row a `run_controller_outbox` row still references is kept until that outbox row is pruned.
- `command_requests` rows of any tenant older than the longer of that window and the 30-day replay horizon (`MinRetention: model.ReplayHorizon`), deleted by `commands.Pruner`, so a command retried inside the horizon is still answered from its record; a record also goes with its run through the foreign key's cascade.
- `topology_releases` rows of any tenant loaded more than the retention window (`RETENTION_DAYS`) ago that are not their tenant's live release and that no run of the tenant names in `runs.release_id`, finished runs included; their `topology_nodes` and `topology_edges` rows go with them through the foreign keys' cascade.
  The cutoff comes from the component clock.
  The sweep runs in a transaction of its own that takes the topology advisory lock, so it never interleaves with a promotion moving the live release or with a seed reconcile pass, and one statement deletes every eligible release.
  `node_materializations` rows belong to a node rather than to a release and are not pruned.
- `attempt_queries` rows of any tenant whose list was stored more than `NODE_TELEMETRY_QUERY_LIST_DAYS` ago, whatever `RETENTION_DAYS` is, deleted by `querylistretention.Pruner` (`run-controller/service/querylistretention`).
  The cutoff comes from the component clock, which stamped `attempt_telemetry.query_list_stored_at`.
  One statement deletes up to 1,000 lists, each whole and the oldest first, and marks their attempts (`query_list_deleted`); it reads the lists to delete in `idx_attempt_telemetry_query_list_age` and touches no list it keeps.
  The attempt keeps everything else, `query_totals` included.
  The report that brought a list is a consumed message, kept in `message_processing` as said above, so a value below 30 leaves that copy of the list there for at least 30 days.
The outbox, dedup and query list deletes are each bounded by a per-statement `LIMIT` loop to keep lock footprints small.
All knobs have safe defaults, so no configuration is required.
`NODE_TELEMETRY_QUERY_LIST_DAYS` (default 90) is a key of the shared ConfigMap, rendered from the chart's `nodeTelemetry.queryListDays` and mirrored in `docker-compose.yml`: a whole number of days from 1 to 36500 (100 years).
`run-controller` refuses to start on any other value.

Each outbox row `run-controller` writes:

| Domain event | `event_type` | `aggregate_type` / `aggregate_id` | Stream | Written by |
|---|---|---|---|---|
| `TaskDispatched` | `task.dispatch:v1` | `scheduler` / the run id | `task.dispatch:v1` | `Run.Start`, for attempt 0 of each task ready when the run is created that takes its node's lease; `Run.RecordAttemptReport`, for attempt 0 of each task a success makes ready that takes its node's lease and for the next attempt of a retried failure; `Run.GrantLease` (the lease waker), for attempt 0 of a waiting task it grants its node; the attempt reconcile (`Question.Dispatch`), for each attempt it asks about |
| `RunCancelled` | `run.cancelled:v1` | `scheduler` / the run id | `run.cancelled:v1` | `Run.Cancel` (`CancelRun`, `CancelActiveRun`, the startup settle), naming no attempt; the attempt reconcile (`StopQuestion.Cancel`), naming the attempts asked to stop that have not answered |
| — | `outbox_dead_letter` (`pkg/outbox.DeadLetterEventType`) | — | `outbox.dead_letter:v1` | `pkg/outbox.Processor`, when a row spends its retry budget |

`RunFinalized` and `RunDispatchTerminal` write no row: a run's terminal status is its `runs` row, with its `failure_reason` when it failed without a failed task, and the refusal that ended a refused cron run is logged at WARN.
Every dispatch and every cancel of a run shares the run as its aggregate, so the relay publishes them in the order they were written: every dispatch written before a cancel reaches Redis before it.

#### `task.dispatch:v1`

Emitted on: the transaction that creates a run (attempt 0 of each task ready at creation that takes its node's write lease); each `task.status.updated:v1` transaction that makes a task succeeded (attempt 0 of each task it makes ready that takes its node's write lease) or fails an attempt whose class is retried while its task has retries left (the next attempt); each lease waker grant (attempt 0 of the task it grants its node); and each question of the attempt reconcile (the attempt asked about, sent again with its known status).
Consumed by `execution-controller` (group `execution-controller-task-dispatch`), which accepts each `(task_id, attempt)` once, hands it to the tenant's worker, which runs it as one Kubernetes Job, and answers a repeated dispatch with the attempt's latest report.

The row stores the tenant of its run beside the payload, which is the bare `pkg/events.TaskDispatch`; `run-controller`'s relay renders the entry when it publishes the row (`OutboxPublisher.Render` through `pkg/events.TaskDispatchFields`), as the shared event envelope — `event_id` (the outbox row's id, so a republished row repeats it), `tenant_id` (the row's tenant), `occurred_at` (the row's `created_at`), `producer` (`run-controller`) and `schema_version` (1) — beside a JSON `payload` of:
- `run_id`, `schedule_name` — the run
- `task_id`, `attempt` — the task (`TaskIDFor(tenant, run, node)`) and which attempt of it, 0-based
- `known_status` — `run-controller`'s view of the attempt when it wrote the entry, a value of the `attempt_status` vocabulary: `dispatched` on the first send and on every question before execution-controller acknowledged the attempt, `queued` or `running` on a question about an acknowledged one
- `node_key`, `project_name`, `schema_name`, `table_name`, `node_type`, `image_tag`, `secret_ref` — the node as the run's release holds it (`secret_ref` is the `continuo-api-*` Secret a `python-api` node's pod receives, empty otherwise)
- `content_hash` — the node's content hash in the run's release, omitted when the release holds none; a python node's pod receives it as `CONTENT_HASH` and its harness refuses an image that does not hash to it (`invalid` / `image_contract_mismatch`, never retried)
- `operation` — the task's dbt verb (`tasks.operation`: the run's, unless the plan gave the task its own)
- `plan_reason` — the task's `tasks.plan_reason`, omitted when empty
- `dependents_check` — the check a seed's pod runs before a load that creates its table again, omitted on every other task: `mode` (`check`), `engine_family` (`schema_bound` or `late_binding`), `relation` (the seed's `<schema>.<table>`), `allowed` (the relations of the views the run rebuilds after the load) and `acknowledged` (the objects an operator named), each list `[]` when empty, never `null`.
  Every dispatch of the task carries the spec its row stores (`run.DispatchSpec`)
- `overrides_full_refresh_setting` — `true` on the load of a seed whose `+full_refresh: false` an operator's full refresh overrides for the run (`tasks.overrides_full_refresh_setting`, part of `run.DispatchSpec`), omitted when false; execution-controller then makes dbt drop and create the seed's table
- `release_id` — the release the run runs on (`runs.release_id`)
- `task_ready_at` — when the attempt's task was ready to be dispatched (`attempt_telemetry.task_ready_at`), omitted when the attempt has no continuo lease wait
- `dispatched_at` — when the attempt was dispatched (`task_attempts.dispatched_at`); this, `task_ready_at` and `release_id` reach the worker in the attempt's Run intent, for its node telemetry, and a question repeats the stored ones
- `job_name` — the attempt's Kubernetes Job name (`domain.ComputeJobName`: the task's name for attempt 0, with `-r<attempt>` for a later attempt)
- `timeout_seconds` — how long the attempt's container may run once its Job has started its pod: the node's declared timeout in the run's release, else `TASK_TIMEOUT_SECONDS`
- `memory_bytes`, `cpu_millicores` — the memory, in bytes, and the CPU, in thousandths of a core, the node asks for its Jobs in the run's release; each left out when the node asks for none
- `memory_kills` — how many attempts of the task before this one ended `oom_killed`, left out when none did; the worker doubles the memory of the attempt's Job once for each ("After a memory kill" in `components/worker.md`), and a question repeats the number of the first dispatch

No retry budget travels: `run-controller` decides every retry.
The wire shape is pinned by `pkg/events/testdata/task_dispatch_v1.json`, a seed's load with its dependents check by `task_dispatch_v1_dependents_check.json`, a load that overrides the seed's full refresh setting by `task_dispatch_v1_overrides_full_refresh_setting.json`, and a dispatch that tells when its task was ready by `task_dispatch_v1_node_telemetry.json`.

#### `run.cancelled:v1`

Emitted on: every cancel of a run (see "Cancellation"), and again by the attempt reconcile for each stop window in which attempts the cancel asked to stop have not answered (see "Attempt reconcile").
Consumed by `execution-controller` (group `execution-controller-run-cancelled`), which fences the run so no gate starts work for it, stops every attempt of the run it holds and every attempt the cancel names, and answers each with a `stopped` report once no pod of it can run again.

The row stores the tenant of its run beside the payload, which is the bare `pkg/events.RunCancelled`; the relay renders the shared event envelope (`event_id` the row's id, `tenant_id` the row's tenant, `occurred_at` the row's `created_at`, `producer` `run-controller`, `schema_version` 1) when it publishes the row (`OutboxPublisher.Render` through `pkg/events.RunCancelledFields`), beside a JSON `payload` of:
- `run_id` — the run
- `cancelled_by` — the cancelling user, or `system`
- `reason` — the cancellation reason
- `attempts` — `{task_id, attempt, job_name, timeout_seconds}` of each attempt to stop: empty on the cancel's first send, the unanswered stop-requested attempts on a re-send; `timeout_seconds` is the timeout the attempt stored at its dispatch (`task_attempts.timeout_seconds`), left out for an attempt that stores none, from which execution-controller tells when no pod of an attempt it holds no record of can still run

The wire shapes are pinned by `pkg/events/testdata/run_cancelled_v1.json` and `run_cancelled_v1_attempts.json`.
A payload the publisher cannot decode is a permanent publish error.

## Attempt reports and finalization

Every attempt, task and run transition after planning is owned by the `run.Run` aggregate.
`AttemptReportHandler` (built in `main` with the install's `run.TaskDefaults`) applies one `task.status.updated:v1` report in the message's transaction: it loads the `Run` through the `repository.RunRepository` port under the report envelope's tenant (`LoadRunForUpdate(tenant, run_id)`, the run row `FOR UPDATE`, so the reports of one run apply one at a time), calls `Run.RecordAttemptReport` with the unit of work's `TaskCollection(tenantID)` and `TaskGraph(tenantID)` of the run's tenant, persists the result via `SaveRun`, and appends the dispatches it returns to `run_controller_outbox` under the report's dedup row.
A report is cumulative: it carries every fact execution-controller knows of the attempt so far, so the last one stands for all before it, and a lost report costs nothing once a later one arrives.

`Run.RecordAttemptReport` takes these steps, in this order:

1. **A run that has ended changes nothing.**
   The report is acknowledged and nothing is written: every attempt of such a run has ended, since a run ends only once no task of it is in flight.
   A `cancelling` run has not ended, so its reports apply.
2. **The task.**
   `TaskCollection.LoadAttemptState` reads the task under a `FOR UPDATE` row lock: its status, its current attempt, its `max_retries`, its node key, Job name and node, and its dispatch time, with the run that holds it.
   A task the run does not hold — no task has the report's id, or another run holds it — is `run.ErrTaskNotHeld`, returned before the attempt is read and without writing anything, which the binding dead-letters.
   A report whose `run_id` names one run and whose `task_id` names another run's task therefore never moves that task or its attempts.
3. **The attempt.**
   `TaskCollection.LoadAttempt` reads the attempt the report names under a lock taken after the task's (the lock order is always the run row, the task row, the attempt row).
   An attempt with no row is `run.ErrAttemptNotIssued`, which the binding dead-letters: `run-controller` writes an attempt's row in the transaction that dispatches it, so such a report never becomes valid.
4. **A stop that was never requested.**
   A `stopped` report of an attempt that is still open but is not the current attempt of a `stopping` task is `run.ErrStopNotRequested`, returned before anything is written, which the binding dead-letters like a report of an attempt never issued.
   A `stopped` report of an attempt that has ended changes nothing.
5. **Rank** (`Attempt.Apply`).
   An attempt's status ranks `dispatched` (0) < `queued` (1) < `running` (2) < any final status (3: `succeeded`, `failed`, `stopped`).
   A report that ranks higher moves the attempt's status; one of equal rank on an attempt that has not ended — the usual answer to a question about a long attempt — moves only its facts and its next check; a report of lower rank, and any report for an attempt that has ended, changes nothing.
   An applied report copies every fact it carries (Job name, queue, start and finish times, duration, exit code, failure class and reason, error message, log and run-results keys, parse cache), adds what it tells first of the attempt's node telemetry (when the Job was created, the memory limit of its main container, when the pod got a machine, and the names of the pod and the machine), keeps a stored fact the report omits, moves `next_check_at` to the window of the attempt's status (for the current attempt of a `stopping` task it leaves `next_check_at` on the stop's schedule), and is saved (`SaveAttempt`).
6. **The task moves** only when the attempt's status changed and the report names the task's current attempt; a report of an older attempt updates that attempt's row alone.
   By the attempt's new status:
   - **`queued` or `running`** — the task becomes `queued` or `running`.
   - **`succeeded`** — the task becomes `succeeded` and counts terminal (`terminal_task_count` + 1).
     On a run whose `planned_at` is set, `TaskGraph.ReadyCandidates` reads the run's pending, undispatched tasks that read the task directly over the run's release edges, each with its node, its Job name and the statuses of its in-run upstream tasks; the candidates whose every upstream `succeeded` (`ReadyCandidate.Ready()`) are ready.
     On a run that writes its nodes each ready task claims its node's write lease (`TakeLeases`, in node-key order), and one that gets none stays `pending` and waits for it (`WaitForLeases`).
     The other ready tasks are made `dispatched` by `TaskCollection.MarkDispatched`, and each task it changed gets its attempt 0 (`AddAttempts`, one statement for all of them) and a `TaskDispatched` (one `task.dispatch:v1` row), in key order.
   - **`failed`, retried** — the reason's class (`FailureReason.Class()`) is one `run.Retryable` accepts — `task`, `resource`, `infra` or `start` — and the task's failed attempts, the failing one included, read through `TaskCollection.FailureReasons`, number no more than its `max_retries`, counting none that failed `control_plane_unavailable` (`run.UsesRetryBudget`, `run.RetriesUsed`): an outage on continuo's control plane kept the attempt from the worker, so its retry uses none of the budget, and each such retry waits for its own start-by time, so even a long outage never retries in a tight loop.
     `TaskGraph.Node` reads the task's node from the run's release, the next attempt is added `dispatched` under its own Job name (`ComputeJobName` at attempt n+1) and due for its first check 5 minutes later, the task becomes `dispatched` at that attempt, and a `TaskDispatched` of it is recorded with the timeout the run's release gives the node and with how many of those failed attempts ended `oom_killed` (`run.MemoryKills`), so an attempt after a memory kill gets twice the memory.
     `oom_killed_at_maximum` is of class `invalid`: its Job had the most memory a Job of the project can get, so the task fails.
     The task never shows `failed` while it has an attempt to come, nothing below it is skipped, and it keeps its node's write lease.
   - **`failed`, final** — any other failure: class `timeout` (it would take as long again) or `invalid` (the dispatch can never run, or its Job can get no more memory), or a retried class with the budget spent.
     The task becomes `failed` and counts terminal.
     On a run whose `planned_at` is set, `TaskGraph.PendingDescendants` walks the run's release edges down from the task through pending, undispatched tasks only, `TaskCollection.MarkSkipped` sets them `skipped`, and the number it changed is added to `terminal_task_count`.

   A report of the current attempt of a `stopping` task (its run is `cancelling`) ends the task with what really happened, and starts nothing:
   - **`queued` or `running`** — only the attempt's facts move; the task stays `stopping`.
   - **`stopped`** — the task becomes `cancelled` and counts terminal.
   - **`succeeded`** — the task becomes `succeeded` and counts terminal; the version it loaded is recorded as for any success (see "Seed Reconcile"), and no task below it is dispatched.
   - **`failed`** — the task becomes `failed` and counts terminal, whatever the class: a `cancelling` run retries nothing and skips nothing.

   Every move of a task stamps the run's progress clock (`last_progress_at`).

   The report that ends a task (`succeeded`, a final `failed` or `stopped`, or for a `stopping` task the success or failure it reached) releases the task's write lease (`TaskCollection.ReleaseLease`) in the same transaction.
   The release comes after the transaction has dispatched the tasks a success makes ready and skipped the tasks a failure blocks, so the transaction takes every lease it needs before it deletes one.
   A retried failure keeps the lease, and so does a `stopping` task until its report ends it.
7. **Finalization.**
   After a task ends, the run finalizes when `terminal_task_count == total_task_count`: a `cancelling` run becomes `cancelled`; a `running` run becomes `failed` when any task is `failed` or `cancelled` (`TaskCollection.HasFailed`), `succeeded` otherwise — a run succeeds only when every task succeeded or was skipped.
   It is recorded as a `RunFinalized` event, which writes no outbox row.
   Because a final failure skips everything it blocks in its own transaction, a run with a failure finishes as soon as nothing else can run.
   When a report ends a run `cancelled`, `AttemptReportHandler` observes the time from the run's `cancelled_at` to then in `continuo_run_cancel_seconds`, registered through `UnitOfWork.AfterCommit`, so only a committed transaction counts.

A task becomes final exactly once: its final attempt can no longer move, and a retried failure leaves the task `dispatched` rather than `failed`, so each task fills one slot of `terminal_task_count` and nothing ever un-fills one.
`MarkDispatched` and `MarkSkipped` both update only rows with `status = 'pending' AND dispatched_at IS NULL`, so a redelivered success, or two upstream successes in a row, dispatches a task once, and a skip never touches a dispatched task; both end the task's wait for a node lease.
A run with no `planned_at` dispatches no ready task and skips nothing.
The retry and its failure commit together: the failed attempt's row, the next attempt's row, the task at its next attempt and the dispatch are one transaction.

For example, with `max_retries` 2 (the default):

| Report | Task before | What the transaction writes |
|---|---|---|
| attempt 0 `queued` | `dispatched`, attempt 0 | attempt 0 `queued`, next check in 30 minutes; task `queued` |
| attempt 0 `failed`, `task` / `exit_code` | `running`, attempt 0 | attempt 0 `failed` with its class, reason and facts; attempt 1 added `dispatched`, Job `<prefix>-<run id[:8]>-r1`; task `dispatched`, attempt 1; one `task.dispatch:v1` (attempt 1) |
| attempt 1 `failed`, `timeout` / `deadline_exceeded` | `running`, attempt 1 | attempt 1 `failed`; task `failed`; its pending descendants `skipped`; the run finalizes once every task has ended |
| attempt 2 `failed`, `start` / `image_pull` | `queued`, attempt 2 | attempt 2 `failed`; task `failed` (budget spent); its pending descendants `skipped` |
| attempt 0 `running`, after attempt 0 `succeeded` | `succeeded`, attempt 0 | nothing: attempt 0 has ended |

`succeeded`, `failed`, `cancelled` and `skipped` are the terminal task statuses; `pending`, `dispatched`, `queued`, `running` and `stopping` are not.
A cancelled task is never overwritten: the task write leaves a `cancelled` row as it is.
`TaskStatus.IsInFlight` (`dispatched`, `queued`, `running`, `stopping`; `run.InFlightTaskStatuses()`) and `RunStatus.IsActive` (`pending`, `running`, `cancelling`; `run.ActiveRunStatuses()`) name the two sets, and the repositories bind them as parameters rather than repeating them in SQL.

`repository.RunRepository.SaveRun` (implemented by `postgres.RunRepositoryAdapter`) writes the updated `runs` row; the handler then appends the emitted events to `run_controller_outbox` through `ports.OutboxPublisher.Append` — all within the same Postgres transaction opened by the binding's `UnitOfWork`.

`SaveRun` collects every dirty column reported by the aggregate's change set (`status`, `total_task_count`, `terminal_task_count`, `started_at`, `completed_at` with `failure_reason` when the run has one, `last_progress_at`, and `planned_at`) into a single parameterised `UPDATE runs SET … WHERE run_id = $n` issued by `UpdateRunRowTx`.
Because the run row is already held under `SELECT … FOR UPDATE` by `LoadRunForUpdate`, this is one round-trip per save.
The column list is a fixed allowlist driven by the change-set flags; values are always bound as parameters.
A cancel writes its status through a statement of its own first, the guarded `CancelTx` (see "Cancellation"), which persists the authoritative cancellation instant `Run.Cancel` produced (`ports.Clock.Now()` at the gRPC handler) verbatim, so the value the gRPC response reports equals the stored row — one timestamp per logical event.

`started_at` is stamped by `Run.Start`, which moves the run to `running` in the transaction that creates it, and persisted on that save.
A cron run whose selection was refused finishes without tasks and never enters `running`, so its `started_at` stays NULL while `completed_at` is set — the `valid_timestamps` CHECK tolerates a NULL `started_at`.

Every time of a `runs` row is `run-controller`'s clock's (`ports.Clock`): `created_at` when the aggregate is created, `started_at` and `planned_at` at `Run.Start`, `completed_at` when the run ends (`UpdateRunRowTx` and `CancelTx` write the aggregate's `CompletedAt`), and the database's clock stamps none; `created_at` has no default, so a row written without it is refused.
Two replicas read two clocks, so the aggregate keeps the order the `valid_timestamps` CHECK holds (`created_at <= started_at <= completed_at`) whatever their skew: a run starts at its creation when the clock that starts it reads a time before it (`Run.startTime`), and a run ends at its start when the clock that ends it, by a report, a stall or a cancel, reads a time before it (`Run.endTime`).

### A plan with nothing to execute

`Run.Start` stores inherited tasks at `succeeded` and counts them as terminal at once; execution-controller never sees them.
When a plan has no pending task, `Run.Start` finalizes the run `succeeded` in the transaction that creates it, and dispatches nothing.

A task the plan refused (`PlannedTask.Refusal`, set by the seed reload rules) never starts a container either: `Run.Start` stores it `failed`, with an attempt 0 stored `failed` in its refusal's class (`invalid`), naming the refusal as its `failure_reason` and the task's plan reason as its `error_message`, finished at once and never dispatched, and records a `run.TaskRefused` event, which writes no outbox row.
Every pending task reached from it over the release's edges through tasks the run would execute is stored `skipped`.
Refused and skipped tasks count terminal at once, and a plan whose every executable task was refused or skipped finalizes the run `failed` in the transaction that creates it.
Once that transaction commits, `Planner.Start` counts each refusal (`continuo_seed_reloads_total{outcome="refused"}` and `continuo_seed_reload_stops_total`) and logs it at WARN.

### Cancellation

A cancel stops a run's work and ends the run only once that work has stopped.
`Run.Cancel` (called by `CancelRunHandler.CancelInTransaction` for `CancelRun` and `CancelActiveRun`, and by the startup settle, under the run row lock `LoadRunForUpdate` takes) runs in one transaction:

1. It refuses a run that has ended (`ErrAlreadyTerminal`, which the RPCs answer `FailedPrecondition`) and a run that is already `cancelling` (`ErrAlreadyCancelling`, which the RPCs answer with the run as it is, writing and sending nothing), before it touches a task.
2. `TaskCollection.BeginStop` (one `UPDATE … RETURNING`) stamps every task that has not ended with `cancelled_by` and the cancel's instant as `cancelled_at`, and moves it: a `dispatched`, `queued` or `running` task whose current attempt is open (`dispatched`, `queued` or `running` in `task_attempts`) becomes `stopping`; every other one — a `pending` task, or a task in flight with no open current attempt — becomes `cancelled` and counts terminal, since no attempt of it could answer a stop.
   A task that `succeeded`, `failed`, was `skipped` or was `cancelled` keeps its status.
   A pending task stops waiting for a node lease (`wait_reason` and `lease_wait_since` are cleared), and `BeginStop` releases the write lease of each task it cancels; a `stopping` task keeps its lease until the report that ends it.
3. When a task became `stopping`, `TaskCollection.RequestStops` asks the current attempt of each one to stop at the cancel's time on `run-controller`'s clock: it stamps `stop_requested_at` with that time, restarts `checks_sent` at 0 and sets `next_check_at` 5 minutes after it (`run.NextStopCheckAfter(0)`).
   A stopping task with no attempt to ask fails the cancel with `ErrStopUnanswerable`, so the transaction rolls back rather than leave a run no report would end.
4. The run records `cancelled_at`, `cancelled_by` and `cancellation_reason`, with the single `ports.Clock.Now()` instant the handler passed in, and a `RunCancelled` event naming no attempt.
5. With a task `stopping`, the run becomes `cancelling`: `completed_at` stays NULL and the progress clock is stamped.
   With nothing in flight, the run becomes `cancelled` at once, `completed_at` at the cancel's time or, when that is before the run's start, at its start (`Run.endTime`), and records `RunFinalized{Outcome: cancelled}`.

`SaveRun` persists the cancel through the guarded `CancelTx` statement (`WHERE status` is not one of the four terminal statuses — `succeeded`, `failed`, `cancelled`, `skipped` — mapped to `ErrAlreadyTerminal`), which writes `status` (`cancelling` or `cancelled`, refusing any other), `cancelled_at`, `cancelled_by`, `cancellation_reason` and, for `cancelled` only, `completed_at`, the run's end time, which a cancelled run must carry and a cancelling run must not, so the values the gRPC response reports equal the stored row.
The cancel's other columns (the terminal count, the progress clock) follow in the consolidated `UpdateRunRowTx`.

| Event | Stream | Consumer effect |
|---|---|---|
| `RunCancelled` | `run.cancelled:v1` | execution-controller fences the run and stops its attempts, reporting each `stopped` once no pod of it can run again |
| `RunFinalized{Outcome: cancelled}` (a cancel with nothing in flight) | — | none: the run's terminal status is its `runs` row |

The outbox write commits atomically with the `runs`, `tasks` and `task_attempts` writes; none can partially appear.

**A cancelling run** is active and starts nothing:
- It holds its schedule: the active-run index and every active-run read (`HasActiveRun`, `GetActiveRun`, `ListSchedules`' `has_active_run`, `ListActiveRunDrifts`, `ListUnplannedActive`) cover `cancelling`, so no cron fire, manual run, rerun or rebase starts another run on the schedule until it has ended, and it cannot itself be the source of a rerun or a rebase, which must be `failed` or `cancelled`.
  A build request it holds in `node_materializations` is kept like that of any active run.
- Its reports dispatch no ready task, retry no failure and skip no pending task (see "Attempt reports and finalization").
  Its stop-requested attempts are never asked about with a dispatch: the attempt reconcile sends the cancel again instead (see "Attempt reconcile").
- It ends `cancelled` on the report that ends its last task, `completed_at` stamped then; or, should it be left with no task in flight and no progress for 5 minutes, by the attempt reconcile's stall rule.

## Node write leases

Two runs never write one node at once.
The write lease on a node is a row of `node_leases` keyed `(tenant_id, node_key)`: a node has at most one holder and a task holds at most one lease.
A task holds its node's lease from the transaction that dispatches its attempt 0 until the transaction that ends the task.

**Who takes a lease.**
A run writes its nodes unless its operation is `test`: runs of `run`, `build` and `full_refresh`, and a `promote_seed` run, which names no operation, claim leases, and the tasks of a `test` run are dispatched without one.
A task claims its lease where `Run.dispatch` dispatches it for the first time: in the transaction that creates its run, in the report transaction of the upstream success that makes it ready, or in a lease grant.

**Taking and waiting.**
`TaskCollection.TakeLeases` inserts, in one statement and in node-key order, the lease of each ready task whose node no task holds and no other pending task waits for (`INSERT … ON CONFLICT (tenant_id, node_key) DO NOTHING`), and returns the tasks that hold their node's lease afterwards.
The node-key order keeps two transactions that take overlapping nodes from waiting on each other in a cycle, and a node that another pending task waits for is left to that waiter, so a task that becomes ready never goes ahead of an older waiter.
Every other ready task stays `pending`, with no attempt and no dispatch: `TaskCollection.WaitForLeases` sets its `wait_reason` to `node_lease` and its `lease_wait_since` to the time it was ready, `run-controller`'s time of the transaction, and a task that already waits keeps its time, and with it its place in its node's queue.
A waiting task belongs to a `running` run like any pending task: the run stays `running`, holds its schedule and finalizes once the task has ended.

**Granting.**
A waiting task ends its wait only by being dispatched, skipped (the final failure of an upstream task, or the end of a stalled run) or cancelled, each of which clears `wait_reason` and `lease_wait_since`.
The lease waker dispatches it once its node is free (see "Lease waker"), and the attempt reconcile grants it in the same way, under the run's lock, before it would fail the run as stalled (see "Attempt reconcile").
`Run.GrantLease`, in the transaction that locked the run, reads the task under its row lock, takes the lease for it as the waiter being served (`TaskCollection.TakeLeaseForWaiter`, which does not look at the node's other waiters), makes it `dispatched`, adds its attempt 0, which keeps when the wait began (`attempt_telemetry.task_ready_at`), records a `TaskDispatched` with the timeout the run's release gives the node and stamps the run's progress clock.
It acts only on a `running` run and only while the task is still `pending`, undispatched and waiting, and leaves everything as it is when another task took the node first.

**Holding.**
A retried failure keeps the lease: the next attempt is added without taking one.
A `stopping` task keeps its lease until the report that ends it.

**Releasing.**
A lease is released in the transaction that ends its task, and nowhere else.
`Run.RecordAttemptReport` deletes it (`TaskCollection.ReleaseLease`) when a report ends the task `succeeded`, `failed` or `cancelled`, after the transaction has taken the leases of the tasks the report dispatches, and `TaskCollection.BeginStop` deletes the leases of the tasks a cancel ends at once.
The foreign key from `node_leases.task_id` cascades, so a swept task takes its lease with it.
A statement that deletes at least one lease makes the trigger `node_leases_released` send a notification on the channel `node_leases`, delivered when its transaction commits; a delete that releases nothing sends none.

For example, a cron run `7c1e…` writes `raw.orders`, and a single-node run `b24f…` of the same node is created while it runs:

| Step | `node_leases` row of `raw.orders` | the `raw.orders` task of `b24f…` |
|---|---|---|
| `7c1e…` dispatches its task | held by the task of `7c1e…`, `run_id` `7c1e…` | — |
| `StartSingleNodeRun` plans `b24f…` | unchanged | `pending`, `wait_reason` `node_lease`, `lease_wait_since` set, no attempt; reads show `waiting_on_run_id` `7c1e…` |
| the report that ends the `7c1e…` task | deleted; `node_leases` notified at the commit | unchanged |
| a lease waker pass | held by the task of `b24f…`, `run_id` `b24f…` | `dispatched`, `wait_reason` and `lease_wait_since` cleared, attempt 0 `dispatched` with the cleared time as its `task_ready_at`, one `task.dispatch:v1` |

## Attempt reconcile

`run-controller/service/attemptreconcile.Loop` runs one pass at startup and then every 60 seconds, in a goroutine the lifecycle manager tracks, so shutdown waits for a pass in progress.
It is how `run-controller` learns of an attempt whose reports were lost, and the backstop for a run nothing can move any more.
A pass asks about the quiet attempts, runs a pass of the lease waker, checks the stalled runs (each either granted the free node a waiting task is next in line for, or ended), sends again the cancel of each cancelling run whose stops are unanswered, and sets the cancelling gauges.
Each scan reads the rows of every tenant and names each attempt or run with its tenant.
Each question, each stalled run and each re-sent cancel is handled in a transaction of its own, under the tenant of its attempt or run; a failure of one is joined into the pass's error and logged, and the next pass runs on schedule.
Two passes at once cost at most a repeated question or cancel, which execution-controller answers twice.

**Asking about quiet attempts.**
`AttemptRepository.DueAttempts` reads, through `idx_task_attempts_due`, up to 500 attempts that are `dispatched`, `queued` or `running`, that were not asked to stop (`stop_requested_at` NULL), whose `next_check_at` is at or before the pass's time on `run-controller`'s clock, whose run is `pending` or `running` and whose node the run's release holds for the tenant, the longest due first; the rest wait for the next pass.
It lists exactly the attempts `LockQuestion` can lock, so an attempt that could never be asked about cannot hold the head of the order.
For each attempt:

1. `LockQuestion` locks the attempt row (`FOR UPDATE SKIP LOCKED`), re-checks that it is still open, due and of an active run, and reads its task, its run with its release, its node in that release, its stored timeout, the moments its task was ready (`attempt_telemetry`) and it was dispatched, and how many attempts of the task before it ended `oom_killed`.
   An attempt another transaction holds, or that no longer qualifies, is skipped.
2. `Question.Dispatch` builds the attempt's `TaskDispatched` again — the same attempt, Job name, node, release, two moments, number of memory kills and timeout, the stored one (an attempt that stores none takes its node's, else `TASK_TIMEOUT_SECONDS`) — with `known_status` the attempt's status as `run-controller` knows it, and the window before the next question.
3. `MarkQuestioned` adds one to `checks_sent` and moves `next_check_at` that window past the question's time on `run-controller`'s clock, and the dispatch is appended to `run_controller_outbox`; the pass logs `Asked about a quiet attempt`.

The windows (`run.NextCheckAfter`):

| Attempt status | First question | Later questions |
|---|---|---|
| `dispatched` (execution-controller has not acknowledged it) | 5 minutes after the dispatch | at gaps of 10, 20, 40 and 60 minutes, then every 60 minutes |
| `queued` or `running` (acknowledged) | 30 minutes after the latest report the attempt took | every 30 minutes |

execution-controller answers a question with the attempt's latest report, which moves nothing but the attempt's facts and its next check, so a long-running attempt is asked about every 30 minutes for as long as it runs.
It creates an attempt from a question only when it holds no record of it and `run-controller` still knows it as `dispatched`, and an acknowledged attempt it holds neither a record nor a Job of is claimed from the tenant's worker, and reported failed with `infra` / `attempt_lost` when the worker holds nothing of it, which `run-controller` retries like any `infra` failure.

**Ending stalled runs.**
First the pass runs one pass of the lease waker (see "Lease waker"), the common-case path by which a node released since the waker's last pass is granted to its waiter before the scan looks at it; a failed waker pass is logged and the scan still runs.
`AttemptRepository.StalledRuns` then reads up to 100 active (`pending`, `running` or `cancelling`) runs that have no work in flight and whose progress clock (`last_progress_at`) is more than 5 minutes (`run.StallAfter`) before the pass's time on `run-controller`'s clock, the oldest first.
A run has work in flight when a task of it is `dispatched`, `queued`, `running` or `stopping`, or a `pending` task of it waits for a node lease (`wait_reason` `node_lease`) and either the lease's holder task is itself `dispatched`, `queued`, `running` or `stopping` (the waiting task waits on that holder's attempt, which is asked about) or an older waiter of the same node, whose run is `running`, is queued ahead of it (the node's next grant serves that waiter first).
A waiter is older when its `lease_wait_since` is earlier or, for waits that began together, its task id is lower: the order in which the waker grants.
A waiter whose run is not `running` queues no one.
The lease queue is per tenant: only a lease or an older waiter on the waiting task's node in the run's own tenant counts.
Each run is checked in a transaction of its own: `LoadRunForUpdate`, then `Run.FailStalled`, which re-checks under the lock that the run is active and has not moved for 5 minutes, and then does one of two things:

1. **Grants.**
   A `running` run's waiting tasks that are next in line for a free node are served first: `TaskCollection.GrantableWaits` reads, in node-key order, each waiting task of the run that is the oldest waiter (the waker's order, among waiters whose run is `running`) of a node no task holds, and `Run.GrantLease` takes the lease for it and dispatches it, exactly as the waker does.
   A run granted any task is not stalled: the transaction saves it with its dispatches and, once it has committed, the pass observes each wait in `continuo_node_lease_wait_seconds` and logs `Granted a node lease to the task next in line for it, under the lock of a run idle for five minutes`.
2. **Ends.**
   A run granted nothing that still has nothing in flight (`TaskCollection.HasInFlight`, the condition above) is ended.
   A `cancelling` run ends `cancelled`, with no failure reason, since its cancel asked for nothing more; any other run has its pending, undispatched tasks set `skipped` (counted terminal), records `failure_reason` `stalled` and finalizes `failed`.

A grant that returns an error rolls the check back (`run.ErrGrantFailed`).
The pass tries the check once more at once, in a new transaction, since a transient error rarely repeats.
When the grant fails again, the pass checks the run without the grant step (`Run.FailStalledWithoutGrants`), which ends a run that has nothing in flight and has not moved for 10 minutes (`run.StallAfterFailedGrant`, twice the stall threshold) as step 2 does, so a waiting task whose grant keeps failing leaves its node's queue to the next waiter.
That run is logged at ERROR with the grant error (`Failed a stalled run whose waiting task could not be granted its node's lease, which a defect in run-controller causes`).
A run idle for less than 10 minutes is left as it is, and the pass returns the grant error, which is joined into the pass's error and logged; the next pass grants again.

Every legitimate wait has a clock of its own — an attempt in flight is asked about, a task that becomes ready is dispatched in the transaction that readies it or, when its node is held or an older task waits for it, waits for a grant by the lease waker or, failing that, by this check, and a task waiting behind a holder in flight or an older waiter waits on that holder's attempt or on the grant that serves the waiter ahead of it — so only a defect in `run-controller` leaves a run so.
A lease wait therefore ends its run only when no grant serves it: its node is held by a task that ended without releasing it, the run's release holds no such node for the tenant, or its grant keeps failing.
Each run the rule ends, a cancelling one included, counts in `continuo_runs_stalled_total` and is logged at ERROR once the transaction that ended it has committed, so a failed commit counts and logs nothing.
The scan covers the runs of every tenant, since `runs` has no tenant column, while the questions of the pass are the tenant's alone.
The 5 and 10 minutes are fixed, not operator settings.

**Sending a cancel again.**
A cancel's first `run.cancelled:v1` names no attempt.
While attempts it asked to stop stay unanswered, the pass sends it again: `AttemptRepository.DueStops` reads up to 100 `cancelling` runs, of every tenant, with an open stop-requested attempt whose `next_check_at` is at or before the pass's time on `run-controller`'s clock, the longest due first.
For each run, in a transaction of its own:

1. `LockStops` locks every open stop-requested attempt of the run (`FOR UPDATE SKIP LOCKED`), re-checks that the run is `cancelling` and that one of them is due, and reads the run's `cancelled_by`, `cancellation_reason` and `cancelled_at`, and each attempt's stored timeout (`task_attempts.timeout_seconds`, `StopTarget.Timeout`).
   A run none of whose attempts it can lock, or none of whose locked attempts is due, is skipped.
2. `MarkQuestioned` moves each of those attempts to its next stop window (`run.NextStopCheckAfter`) and adds one to its `checks_sent`.
3. `StopQuestion.Cancel` builds the run's `RunCancelled` again, naming every one of those attempts with its Job name and its stored timeout, and it is appended to `run_controller_outbox`.
   The pass logs `Sent the cancel again` with the attempts, at ERROR (`A cancelling run is still waiting for attempts to stop`) once the cancel is more than 15 minutes old (`attemptreconcile.CancelOverdueAfter`).

The stop windows (`run.NextStopCheckAfter`), whatever status the attempt last reported:

| Send | When |
|---|---|
| first re-send | 5 minutes after the cancel asked the attempt to stop |
| later re-sends | at gaps of 10, 20, 40 and 60 minutes, then every 60 minutes |

execution-controller answers a named attempt it holds the ended record of with its latest report, stops one whose record it holds, asks the tenant's worker to stop one it holds no record of (reporting it once the worker's exit record answers), and stores and reports `stopped` at once one it holds no record of when the tenant has no worker, so a lost dispatch, a lost cancel and a lost `stopped` report each heal by the next re-send.
At the end of every pass, `AttemptRepository.CountCancelling` counts the `cancelling` runs of every tenant and those whose `cancelled_at` is more than 15 minutes before the pass's time on `run-controller`'s clock, and sets `continuo_runs_cancelling` and `continuo_runs_cancelling_overdue`.
The 15 minutes and the windows are fixed, not operator settings.

## Lease waker

`run-controller/service/leasewaker.Waker` grants a freed node to the task that has waited longest for it.
It serves every tenant, each node lease and each waiting queue being its own tenant's, in a goroutine the lifecycle manager tracks, and runs a pass at startup, on every notification on the `node_leases` channel, every 60 seconds and at the start of each stall scan of the attempt reconcile (see "Attempt reconcile").
The pass is the common-case path for a freed node; the attempt reconcile's stall check grants a node the pass has not reached itself, under the run's lock, so a run waiting for a node is not failed while a grant can serve it.
The notifications reach it through a dedicated `LISTEN` connection (`pkg/outbox.NewPostgresWaker`, opened from the same DSN and outside the pool) that a shutdown handler closes; signals that arrive while a pass is pending merge into one, and a listener that reconnected signals once, since notifications sent while it was down are lost.
`LISTEN` needs a session-mode connection: behind a transaction-mode pooler no notification arrives, and freed nodes are granted on the 60-second pass and the attempt reconcile's.
The waker runs in maintenance mode too.

A pass:

1. `LeaseRepository.RepairEnded` deletes each lease, of any tenant, whose holder task has ended (`succeeded`, `failed`, `cancelled` or `skipped`) without releasing it.
   Each one it deletes is counted in `continuo_node_leases_repaired_total` and logged at ERROR, because only a defect in `run-controller` leaves one.
2. `LeaseRepository.Grantable` reads, for each node of each tenant that no task of the tenant holds, its oldest waiter (the earliest `lease_wait_since`, then the lowest task id) among the tenant's waiters whose run is `running`, the longest waiting first, up to 200 (`leasewaker.GrantLimit`); the rest wait for the next pass.
   A waiter belongs to the tenant whose topology holds its node in its run's release.
3. Each waiter is granted, under its own tenant, in a transaction of its own: `LoadRunForUpdate`, `Run.GrantLease`, `SaveRun`, and the `task.dispatch:v1` row appended to `run_controller_outbox`.
   Two passes at once grant a node once: the second finds the task dispatched, or the node held, under the run's lock.
   After the commit the pass observes how long the task waited in `continuo_node_lease_wait_seconds` and logs `Granted a node lease to the task that waited longest for it`.
   The stall check's grants (see "Attempt reconcile") observe the same histogram.
4. `LeaseRepository.CountWaiters` counts the pending tasks of every tenant that wait for a lease and sets `continuo_node_lease_waiters`.

A failed repair or grant is joined into the pass's error and logged, and does not stop the pass; the next notification or tick runs another.

## What It Reads

- All owned tables for every gRPC read/write
- `schedules`: the due rows and the earliest next fire on every cron loop pass, a schedule's row under its lock in each fire, a name's row in the manual-run check (`Exists`), and the tenant's rows in the schedule commands and `ListSchedules`
- the per-schedule counts of `topology_nodes.schedule_name` in the tenant's live release, in the manual-run check (`CountOf`), a first cron's check (`CountOf`) and `ListSchedules` (`CountByScheduleName`)
- `task.status.updated:v1`, `release.promoted:v1` payloads from Redis
- The topology artifact each `release.promoted:v1` names, from S3 (`GetObject`, SHA-256 verified)
- `topology_nodes` and `topology_edges` of the release a new run names, when it plans the run, and of a run's release when a report makes tasks ready, retries a task or skips the tasks a failure blocks, and when the attempt reconcile asks about an attempt
- `topology_nodes` and `node_materializations` when it plans seeds and records loaded versions
- `command_requests`: the record of a request id, before a command acts
- `node_leases`: the lease on a ready task's node when the task is dispatched, the oldest waiter of each free node when the lease waker or the stall check grants, the holder of the node a pending task waits for when the task is read and when the stall rule runs

## What It Writes

- `runs` — on the creation and planning of every run (cron, with its slot in `scheduled_for`; `StartRun`, `StartRerun`, `StartRebase`, `StartSingleNodeRun`, seed reconcile), status transitions, finalization (with `failure_reason` for a run that failed without a failed task), cancellation (`cancelling`, or `cancelled` at once), the startup settle and the end of a stalled run
- `tasks` — every task of a run with one `COPY` when the run is created; status `dispatched` and `dispatched_at` when a task is first dispatched; `wait_reason` and `lease_wait_since` when a ready task cannot take its node's lease, cleared when the task is dispatched, skipped or cancelled; status and `attempt` on each `task.status.updated:v1` report that moves the task and on the dispatch of its next attempt; `skipped` on the tasks a final failure blocks and the pending tasks of a stalled run; `stopping` or `cancelled`, with `cancelled_by` and `cancelled_at`, on a cancel; `cancelled`, `succeeded` or `failed` on the report that ends a stopping task
- `task_attempts` — each attempt's row, `dispatched`, in the transaction that dispatches it; the reported attempt's status (only moving up its rank) and facts on `task.status.updated:v1`; `checks_sent` and `next_check_at` on each question of the attempt reconcile; `stop_requested_at`, `checks_sent` and `next_check_at` when a cancel asks the attempt to stop, and `checks_sent` and `next_check_at` on each re-send of the cancel
- `attempt_telemetry` — each dispatched attempt's row, with when its task was ready, in the statement that inserts the attempt; when its Job was created, how much memory its main container may use, when its pod got a machine, the names of the two and the moments the pod told on the `task.status.updated:v1` report that tells them first; the split of its runtime, its CPU time, its memory peak and the totals of its queries on the report of its end; `query_list_deleted` when the retention sweeper deletes its query list
- `attempt_queries` — the query list of an attempt, on the `task.status.updated:v1` report of its end; deleted by the retention sweeper once it is older than `NODE_TELEMETRY_QUERY_LIST_DAYS`
- `schedules` — a row created, replaced (a new cron, timezone, description or paused flag, at the next version) or deleted by `UpsertSchedule` and `DeleteSchedule`; `next_fire_at` moved on by each fire of the cron loop, which leaves the version, `updated_by` and `updated_at`
- `topology_releases`, `topology_nodes`, `topology_edges` — on `release.promoted:v1` consumption, once per release; old releases are deleted by the retention sweep
- `live_release` — on `release.promoted:v1` consumption, moved only to a higher `promotion_seq`
- `node_materializations` — seeds adopted on the first promotion or on a rebaseline promotion, build requests written by a seed reconcile pass, loaded versions written when a success is applied to a task of a run `run-controller` planned on a release with an operation other than `test`; rows of nodes the new live release lacks are deleted when the pointer moves, except a row whose build request names a run still active (`pending`, `running` or `cancelling`) — that row is the only record of a load in flight and is kept so a release reintroducing the node before the run ends finds it rather than starting a second build
- `node_leases` — a row for each task dispatched for the first time on a run that writes its nodes, in the transaction that dispatches it (run creation, the report of an upstream success, a lease grant); the row is deleted in the transaction that ends the task or cancels it, and by the lease waker's repair of a lease whose task ended without releasing it
- `command_requests` — one row in the transaction of each first call of a command that names a request id and acted on a run (see "Idempotent commands"); deleted by the retention sweeper once it is older than the replay horizon, and with its run
- `run_controller_outbox` — atomically with every run creation, every report that makes tasks ready or retries a task, every lease grant and every question of the attempt reconcile (`task.dispatch:v1`), and every cancel and re-send of a cancel (`run.cancelled:v1`)
- `message_processing` — one row per consumed Redis message ID; written by the binding inside the same transaction as the handler's state mutation and marked `completed` before that transaction commits

## Seed reloads

The seed reload rule is the same on every warehouse.
A plain load keeps the seed's table and its column types: on Postgres and DuckDB dbt truncates it and inserts the rows, and on Trino continuo-dbt's seed load macro replaces its rows in one commit.
A full refresh creates the table again and may change its column types.
On a schema-bound warehouse (Postgres) dbt drops the table with `cascade`, which drops every view and materialized view that reads it, in any schema and whoever owns them; on a late-binding warehouse the views stay and may answer wrongly until they are created again, whether the seed load macro replaces the table in one commit (Trino) or dbt drops it and creates it again (DuckDB).
Every run whose load of a seed is a full refresh therefore plans, in the same run, the rebuild of the continuo views below the seed, whatever their schedule (a dormant view included), and stops before the load when the warehouse holds an object continuo cannot rebuild and no operator acknowledged.
The rules live in `pkg/seedreload`, a pure package that release-controller also uses for its release notices, so a notice and a run apply the same rules.

**Which runs.**
`Planner.withReloads` runs after the selector of every run kind (cron and `StartRun` runs, which load the seeds their schedule's nodes read, promote-seed runs, single-node runs, reruns and rebases) except a `test` run, which loads nothing.
It plans each seed task the run executes (an inherited seed task is not loaded again).
A planner with no valid warehouse family refuses such a run with `runstart.ErrNoWarehouseFamily`.
For each seed it reads the column fingerprint the seed's table last loaded (`MaterializationRepository.LoadedSeedColumns`, `node_materializations.seed_columns_hash`), whether the run's release skipped validation (`TopologyRepository.IsBootstrapRelease`, `topology_releases.bootstrap`), and the views below the seeds (`TopologyRepository.ViewClosure`: the seeds, every node reached from them through nodes whose `materialized` is `view`, `materialized_view` or `ephemeral`, and the edges among them; a single-node run, which `PreviewSingleNodeRun` shows, also reads the nodes right below those, where the walk stops (`TopologyRepository.NodesBelow`), so `pkg/seedreload` names each of them but a dbt test in the load plan's `RefreshOnSchedule`; the selection keeps every load plan in `runstart.Selection.SeedReloads`), then, when the selection does not hold all of that closure, reads the run's graph again over both, so a node of the selection that reads a rebuilt view waits for the rebuild.
The seed load plans of a single-node run read that graph together with the nodes `NodesBelow` names; the run's graph never holds them.

**What a load does** (`seedreload.PlanSeed`, `planLoad`).
The request names the seed (its `materialized`, `full_refresh`, schedule and relation), the warehouse family and engine, the change (`seedreload.ChangeOf`: `columns` when the recorded and the live `seed_columns_hash` are both set and differ, `rows` otherwise) and the trigger: `full_refresh` (an operator's request) when the run's operation is `full_refresh`, which only a single-node run and a rerun or rebase of one carry, and `load` otherwise.

| `+full_refresh` | Rows changed (a load) | Columns changed (a load) | An operator's full refresh |
|---|---|---|---|
| `true` | `run`, creates the table again: `+full_refresh: true re-creates the table on every load` | `run`, creates it again: `columns changed; +full_refresh: true re-creates the table on every load` | `run`, creates it again: `full refresh requested by an operator; +full_refresh: true re-creates the table on every load` |
| unset | `run`, keeps the table, no reason | `full_refresh`, creates it again: `columns changed` | `full_refresh`, creates it again: `full refresh requested by an operator` |
| `false` | `run`, keeps the table, no reason | refused `seed_full_refresh_disabled`: `columns changed; +full_refresh: false keeps the table, so no command can apply the change` | `run`, creates it again, overrides the setting: `full refresh requested by an operator; +full_refresh: false is overridden for this run, so the table is dropped and created again` (where every seed load runs the seed load macro, on Trino, `…, so the table is created again`) |

Every warehouse plans the same load (`seedreload.Load`: the operation, whether it creates the table again, the refusal and the override); only the override's reason names how the engine creates the table again.
The seed's task gets `full_refresh` only where the flag is what creates the table again; where `+full_refresh: true` already does, the task keeps `run`, and the views below it are rebuilt all the same.

On Trino the load itself never drops the table: execution-controller loads every seed with its seed load macro, which replaces the table in one commit, keeps its column types on a load that is not a full refresh, and creates it again with dbt's types on a full refresh (see "Seed load macro on Trino" in `docs/arch/components/execution-controller.md`).
The macro fails a load that is not a full refresh and whose CSV columns are not the table's (`seed_load_refused`), before it changes the table: the plan took that load for a change of rows (the column fingerprint it recorded was missing, or the table changed outside continuo), so it planned no dependents check and no rebuild, and an operator's full refresh applies the change.

**An operator overrides `+full_refresh: false`.**
On every warehouse an operator's full refresh of a seed set to `+full_refresh: false` overrides the setting for its run (`seedreload.Load.OverridesFullRefreshSetting`).
The team set the flag to keep the table on every automatic load.
An operator who asks for a full refresh asks for the table to be created again.
The seed's task runs `run` (the plain `seed` command), stored as the task's own operation, since the run's is `full_refresh`, and carries the mark `overrides_full_refresh_setting` (`tasks.overrides_full_refresh_setting`, part of `run.DispatchSpec`).
Every dispatch of the task carries the mark: attempt 0, a retry, a lease grant and a question of the attempt reconcile.
execution-controller then adds its full refresh macro to a copy of the project, so dbt creates the table again: on Postgres and DuckDB it drops and creates it, and on Trino the seed load macro replaces it with dbt's types (see "Full refresh, seed loads, and dependent views" in `docs/arch/components/execution-controller.md`).
The load is a full refresh like any other: the run rebuilds the continuo views and materialized views below the seed, the seed's dependents check runs in `check` mode, a success opens a `view_outages` row for each rebuild, and each rebuild's success closes its row.
An automatic load never overrides the setting: a cron, `StartRun` or promote-seed run, or a single-node `run` or `build`, that must load changed columns of such a seed is refused `seed_full_refresh_disabled`.
An operator's full refresh of a seed whose columns also changed keeps the operator's reason.
A column change in a release that skipped validation (`bootstrap`) ends its reason with `; unvalidated: its release skipped validation`.

**What the run rebuilds** (`seedreload.walk`).
Only a load that creates the table again, and is not refused, rebuilds.
The walk goes down from the seed: a `view` or `materialized_view` node is a rebuild, whatever its schedule, and the walk goes on below it; an `ephemeral` node gets no task and the walk passes through it; any other node (a table, an incremental model, a snapshot, a Python node) stops the walk and is listed as refreshing on its own schedule.
A dormant view or materialized view (a node continuo builds that belongs to no schedule, `model.IsDormant`) is rebuilt like any other, so any run whose load of the seed creates the table again rebuilds it: a cron or `StartRun` run, a promote-seed run, a single-node run, a rerun or a rebase.
On every warehouse every load of a `+full_refresh: true` seed creates the table again, and so does an operator's full refresh, whatever the setting.
A load that changes the seed's columns creates it again too, unless the seed sets `+full_refresh: false`, which refuses that load.
A rebuild applies the release's current definition of the view, so the first such load creates a dormant view that never ran.
A dormant table below the seed is a boundary like any table, which refreshes only when run by hand, and a view below that table is not reached.
The rebuilds are ordered by Kahn's algorithm over the edges among them, the smallest key first, so each view waits for the seed and for the views it reads.
A view's rebuild runs `run`, and so does a materialized view's on a schema-bound warehouse, where the cascade dropped it; on a late-binding warehouse a materialized view's rebuild runs `full_refresh`, since a plain run only refreshes it under its old definition.
Each rebuild's reason is `rebuild: dropped by the load of <seed>` (schema-bound) or `rebuild: may be stale on <engine> after the load of <seed>` (late-binding, the engine's `warehouse.DisplayName`), followed by `, through <view>` when an upstream of it is itself a rebuild.

**How it merges into the plan** (`runplan.ApplyReloads`).
The reloads apply in seed-key order.
A seed's task takes the load's reason, dependents check and refusal, and the load's operation when the run's operation does not already apply it: a `build` run covers `run`, so it keeps building (loading and testing) a reloaded seed and its views and stamps only a needed `full_refresh`.
Each rebuild becomes a pending task (one the plan inherited becomes pending again) with its own operation under the same rule, its reason and `rebuild_seed_key`; the first reload that names a view sets these, so a view below two loaded seeds is one task that waits for both.
The plan's ready list is every pending task with no pending upstream in the graph, except a refused task and every task below one.
A rebuild task takes its view's write lease and runs at the view's image in the run's release like any other writing task, whichever schedule or project the view belongs to.

**The dependents check a seed's task carries** (`seedreload.Plan.DependentsCheck`).
A load that creates the table again and is not refused carries a dependents check, stored on the task (`tasks.dependents_check`) and sent on every dispatch of it: `check` mode on every warehouse; `engine_family` the warehouse's family; `relation` the seed's relation; `allowed` the relations of the views the run rebuilds; `acknowledged` the objects an operator named in the `StartSingleNodeRun` request.
execution-controller runs it in the seed's pod before dbt.
In `check` mode a dependant outside `allowed` and `acknowledged` stops the load before dbt runs with `unowned_dependents`, a validation image whose adapter declares another drop family stops it with `engine_mismatch`, and a warehouse the dependents check cannot reach fails the attempt `infra` / `warehouse_unreachable`, which is retried within the task's budget.
An acknowledged object is gone once the load has succeeded on every warehouse: Postgres's `cascade` drops it with the table, and on a late-binding warehouse, which leaves it in place, execution-controller drops it after the load and reports what it did to each object as the findings' `drops`; a load that fails drops nothing.
Each attempt's findings are stored on its `task_attempts` row.
See `docs/arch/components/execution-controller.md`.

**Refusals.**
A refused seed task never starts a container: the run stores it `failed` with an `invalid` attempt 0 and skips everything below it (see "A plan with nothing to execute").
A single-node run whose target's planned task is refused with `seed_full_refresh_disabled` (a `run` or `build` that must load changed columns of a seed set to `+full_refresh: false`; an operator's full refresh is never refused for the setting) is refused instead: `StartSingleNodeRun` answers `INVALID_ARGUMENT` and creates no run.
A cron or `StartRun` run, a promote-seed run, a rerun and a rebase create their run, with the seed's task failed.
execution-controller refuses a dispatched `full_refresh` whose project's dbt-commands block defines no command for it (`seed_full_refresh_undefined`, `full_refresh_undefined`), also before any container starts.

**Reruns and rebases.**
A rerun or a rebase of a `full_refresh` run plans its seed as an operator's full refresh again, so the task of a seed set to `+full_refresh: false` carries the mark `overrides_full_refresh_setting` again.
The new run keeps the operation, reason and seed of each source rebuild it executes again, a dormant view's included, while that seed's task is carried over as succeeded (`runplan.carryRebuilds`): the seed's load already dropped the relation and the new run does not load the seed again.
A rebuild whose seed the new run loads again is planned by that load.
A rebase also brings in every rebuild of the source that did not succeed, and the seed it rebuilds after when the source ran it, though they are in no schedule (`withOwedRebuilds`).
A rebuild of another schedule's view that succeeded is a task of the rebase only when the rebase creates the table above it again, which rebuilds the view as in any run.
The rebase finds the view in the live release too, so a node that reads it does not count as changed for it and does not run again for it when the rebase includes changed upstream nodes (`liveUpstreams`).
A rebuild carried over keeps the source's operation even when the live release changed the view's materialization.

**After the seed loads.**
When a report makes a seed load that carries a dependents check `succeeded`, `AttemptReportHandler` opens, in the same transaction, one `view_outages` row naming the seed for each rebuild task of the run (a task with a `rebuild_seed_key`) that names the seed or that the seed reaches over the run's release's `topology_edges` through view, materialized view and ephemeral nodes, the nodes the seed's load drops or may leave stale: `missing` on a schema-bound warehouse, `stale` on a late-binding one, since the transaction's time (`OutageStateFor`, `OpenForRebuilds`).
A view below two loaded seeds is one task naming the first seed in key order, so the walk opens its row whichever seed loads first, and the row stays open when the other seed then fails.
The next success of any writing task at a node deletes the node's row (`Close`) and, once the transaction commits, observes how long the outage lasted in `continuo_view_outage_seconds`.
A view whose rebuild fails keeps its row, which `ListNodeTasks` returns as `outage`, until a later task of it succeeds, the next scheduled run of its schedule included.

**Counting and logging.**
When a report ends a task of a seed reload (a seed load that carries a dependents check, or a rebuild), succeeded or failed for good, the handler counts, once the transaction commits: a seed load's end in `continuo_seed_reloads_total{action,outcome}` (`action` `full_refresh` when the task applied one or overrides the seed's full refresh setting, else `load`; `outcome` `loaded` on success, `stopped` for `unowned_dependents`, `engine_mismatch` or `seed_full_refresh_macro_conflict`, `refused` for `seed_full_refresh_disabled`, `seed_full_refresh_undefined` or `full_refresh_undefined`, `failed` otherwise, `seed_full_refresh_kept_table` included), and a task that one of those six reasons ended in `continuo_seed_reload_stops_total{reason}`, logged at WARN with the tenant, release, run, node and the outside objects its dependents check found.
A task the planner refused is counted and logged by `Planner.Start` instead, as a seed load ended `refused`.
A seed load that keeps its table carries no dependents check and is not counted.

## Views below a Python node that replaces its table

A Python node whose mode is `replace` builds its table new on every run and puts it in the place of the old one, which needs `continuo-python-runtime` 0.26.0 or later in the project's image.
On a schema-bound warehouse (Postgres) the old table is dropped with `cascade`, which drops every view and materialized view that reads it, in any schema and whoever owns them.
On a late-binding warehouse the views stay, and may answer wrongly or fail until they are created again: a Trino view fails when a column it reads changed its type.
Every run that executes such a node therefore rebuilds the continuo views below it in the same run, by the rule of a seed's load that creates its table again ("Seed reloads"): the same walk, order and operations, whatever the view's schedule or project, a dormant view included.
A rebuild runs with its own project's image and warehouse login.

**Which nodes.**
The mode is `topology_nodes.mode_type`, which the topology artifact carries, and `model.ModeType.ReplacesTable` is true for the mode `replace` alone.
A node in the mode `append` or `upsert` keeps its table, and a node with no stored mode is taken as one that keeps it, so neither rebuilds a view.

**Which runs.**
`Planner.withReloads` finds, in the selection of every run kind but a `test` run, the seed tasks and the tasks of such Python nodes that the run executes (`writersToPlan`), and reads the views below all of them with one `ViewClosure`.
A node the run inherits is not executed, so it rebuilds nothing.
`seedreload.RebuildsBelow` names the rebuilds of each Python node, and `runplan.ApplyReloads` merges them into the plan together with those of the seeds, in key order.
The Python node's own task keeps its operation and has no plan reason and no dependents check: nothing stops its run when an object continuo does not build reads the table.
On Postgres such an object is dropped with the table, and the node's log names it with its owner.

**What a rebuild carries.**
Its reason is `rebuild: dropped by the run of <node>` (schema-bound) or `rebuild: may be stale on <engine> after the run of <node>` (late-binding), followed by `, through <view>` when an upstream of it is itself a rebuild.
`rebuild_seed_key` names the Python node.
A view below several seeds and Python nodes of the run is one task that names the first of them in key order and waits for all.
A rerun or a rebase executes again each rebuild its source did not finish, with the source's operation and reason, while the node's task is carried over as succeeded (`runplan.carryRebuilds`), and a rebase brings such a view in though no schedule holds it (`withOwedRebuilds`).
A node that reads a view of another schedule the source rebuilt does not count as changed for it (`liveUpstreams`).

**After the node's run.**
When a report makes the node's task `succeeded`, `AttemptReportHandler` opens the `view_outages` rows of the views the run rebuilds after it, as after a seed's load, with the node in `seed_key`.
The next success of a task at a view closes its row.
Between the two the view is missing on Postgres: as long as its rebuild waits and runs, or, when the rebuild fails or is skipped because another node the view reads failed, until a later run builds the view.

## Seed Reconcile

The seed reconcile (`run-controller/service/seedreconcile`) loads into the warehouse the dbt seeds of each tenant's live release whose content the warehouse does not hold.
No event names the seeds to build: a pass compares what the live release wants with what `run-controller` recorded as loaded, so a seed is built whenever the two differ, whichever promotion or failed run led there.

**When a pass runs.**
A pass reconciles one tenant.
It runs inside every `release.promoted:v1` transaction in which the live-release pointer moved, for the promotion's tenant, after the pointer step and under the topology lock the handler holds, so what the pass writes commits with the promotion; and every 60 seconds, once for each `live_release` row (each tenant with a live release), each in a transaction of its own that takes the same lock first and reads its tenant's live release again under it.
A failed periodic pass is logged and does not stop the passes of the other tenants.
A redelivered, older or conflicting promotion leaves the pointer where it was and runs no pass.
The next periodic pass runs on schedule.
While maintenance mode is on, no pass runs and no run is created.

**What a pass decides.**
For each dbt-seed node of the live release, `seeds.Decide` compares the node's `content_hash` with the node's `node_materializations` row.
The rules apply in this order:

| Rule | Decision |
|---|---|
| The node carries no `content_hash` | skip: there is nothing to compare |
| The recorded `content_hash` equals the node's | nothing: the warehouse holds the content |
| The row's latest build request is for a run that is `pending` or `running` | wait: at most one build of a seed runs at a time |
| The latest build request was for this `content_hash` and its run ended `failed`, `cancelled` or `skipped` | no retry: the seed waits for its content to change or for an operator to rerun the run |
| Anything else, including a node with no row | build |

Only `content_hash` is compared; the `seed_columns_hash` stored with each load is not.
The image is not compared either: it changes on every release of a seed's project, so comparing it would reload every seed on every release.
For example, with live release `r42`:

| `node_key` | live `content_hash` | recorded `content_hash` | latest build request | decision |
|---|---|---|---|---|
| `raw.countries` | `aa` | `aa` | none | nothing |
| `raw.currencies` | `bb` | `b0` | run `running` | wait |
| `raw.regions` | `cc` | `c0` | run `failed`, for `cc` | no retry |
| `raw.zones` | `dd` | no row | none | build |

**What a pass writes.**
The seeds that decide `build` form one `promote_seed` run on the live release, planned by `runstart.Planner.Seeds` (`runplan.Seeds`, every seed ready at creation) from the live release's nodes, so each task carries its live `node_type` and `image_tag`; the seed reload rules then add, for each seed whose load creates its table again, the views below it, each waiting for the seed and the views it reads, and refuse a seed no command can load (see "Seed reloads").
In the pass's transaction `run-controller` writes the run row (`kind='promote_seed'`, `release_id` and `promotion_seq` of the live release, `schedule_name` of `promote-seed-` and the first eight hex digits of the run id), one build request per seed (`attempt_content_hash`, `attempt_run_id` and `attempted_at` on its `node_materializations` row), the run's tasks with attempt 0 of each ready one, and one `task.dispatch:v1` row per ready task in `run_controller_outbox`.
The run id is `seeds.RunID(tenant, release_id, n)`: the UUIDv5 of the tenant followed by `schedule:<release_id>`, with `#<n>` appended from the second run on, where `n` is one more than the number of `promote_seed` runs that already name the release.
An id another run already holds moves the pass to the next number, for up to 8 tries.

**A rebaseline promotion.**
A `release.promoted:v1` with `rebaseline` set (always with `bootstrap`) is a bootstrap release that records the fingerprints of the code production already runs, so every node's `content_hash` differs from the recorded one while no table needs to change.
When its pointer moves, `run-controller` records every dbt seed of the release that has a `content_hash` as loaded at that hash and its `seed_columns_hash`, with `source='adopted'` and no run, in the promotion's transaction and before the pass runs (`seeds.RebaselineAdoptions`).
The pass that follows finds each seed loaded at its live hash and starts no `promote_seed` run.
It logs one INFO line with the count adopted.
When the rebaseline is also the install's first promotion, no seed was ever loaded, so it logs a WARNING instead (`tenant_id`, `release_id`, `adopted`): those seed tables are not built until their content changes.
Adoption is recorded in maintenance mode too.

**The first promotion.**
The first promotion `run-controller` applies (no release was live before it), when it is not a rebaseline, records seeds as already loaded, with `source='adopted'` and no run, before the pass runs, because a seed the release did not change was already loaded by an earlier release.
A bootstrap release adopts nothing.
Any other release adopts every seed whose `unique_id` is not in `changed_node_ids`, and every seed when the release's first `promote_seed` run already exists.
A seed without a `content_hash` is never adopted.
Adoption is recorded in maintenance mode too, since it starts no work.

**Recording what loaded.**
When a report makes a task of a run `run-controller` planned (`planned_at` set) on a release `succeeded`, with any operation other than `test` (a test reads the table and loads nothing), `AttemptReportHandler` records the node's `content_hash` and `seed_columns_hash` in that release as the loaded version (`TopologyRepository.LoadedNode`): `source='build'`, with the image the task ran and the run and task ids.
The record is written only when the report actually made the task succeeded: a replayed success, a success of an older attempt, or a success for a run already terminal records nothing, so a version the warehouse may not hold is never recorded.
A success of a `stopping` task of a cancelling run — its container finished before the stop reached it — records the version it loaded like any other.
A task whose row is gone, or whose node the release lacks or holds without a `content_hash`, also records nothing.
This recorded version is what the next pass compares against.

## Background Loops

| Loop | Description |
|---|---|
| Startup settle (`runsettle.Settle`) | Runs once, before the retention sweeper and the consumers start: cancels every active run of any tenant whose `planned_at` is NULL (see "Startup settle"). `run-controller` exits when it fails. |
| Cron loop (`cronloop.Loop`) | Fires the due schedules of every tenant from their `schedules` rows: one pass at startup, then a pass when the earliest next fire after the last pass comes, on every `schedules` notification and at least every 60 seconds (`cronLoopTick`). Each pass fires up to 100 due schedules (`cronloop.DueLimit`), each in a transaction of its own bounded by 30 seconds (`cronloop.FireTimeout`), and sets the `continuo_schedules` gauge (see "Schedules and the cron loop"). Its goroutine is tracked by the lifecycle manager, and a shutdown handler closes its `LISTEN` connection. In maintenance mode it consumes each due slot with no run. |
| Outbox processor (`pkg/outbox.Processor`) | Drains `run_controller_outbox` on each commit notification and every 5 seconds; publishes each row to its `stream_name` via `run-controller/adapters/publisher.OutboxPublisher` |
| `pkg/redis.StreamConsumer` (one per stream) | Reads each consumed stream and delegates to the matching binding in `run-controller/adapters/redis/`. One instance per stream: `task.status.updated:v1`, `release.promoted:v1`. Each handler runs under the default 30 s deadline except `release.promoted:v1`, which allows 5 minutes, and the reclaim gate is 90 s, or 6 minutes for `release.promoted:v1` (the deadline plus one minute, derived inside `pkg/redis`). Includes a periodic reclaim ticker that re-delivers messages whose handler returned a non-`ErrPermanent` error; a message that fails on its fifth delivery, or at once with an `ErrPermanent` error, is dead-lettered to `consumer.dead_letter:v1` before it is acknowledged. |
| Seed reconcile loop (`seedreconcile.Reconciler.Loop`) | Every 60 seconds runs one seed reconcile pass for each tenant with a live release, each under the topology advisory lock (see "Seed Reconcile"). Its goroutine is tracked by the lifecycle manager, so shutdown waits for a pass in progress. The loop does not start while maintenance mode is on. |
| Attempt reconcile loop (`attemptreconcile.Loop`) | Runs one pass at startup and every 60 seconds, over the rows of every tenant: asks execution-controller about each due attempt by dispatching it again with its known status, runs a lease waker pass, checks each stalled run (granting a waiting task its free node, or ending the run), sends again the cancel of each cancelling run whose stops are unanswered, and sets the cancelling gauges (see "Attempt reconcile"). Its goroutine is tracked by the lifecycle manager. It runs in maintenance mode too, since it starts no new work. |
| Lease waker (`leasewaker.Waker`) | Runs one pass at startup, on every `node_leases` notification, every 60 seconds and before each stall scan of the attempt reconcile: deletes the leases of tasks that ended without releasing them, then grants each free node of each tenant to its oldest waiter and dispatches that task (see "Lease waker"). Its goroutine is tracked by the lifecycle manager, and a shutdown handler closes its `LISTEN` connection. It runs in maintenance mode too. |
| Retention sweeper (`pkg/retention.Sweeper`) | Prunes processed `run_controller_outbox` rows, `message_processing` rows, old `command_requests` rows, old `topology_releases` rows and the old query lists of attempts (`attempt_queries`) on one timer (see "Redis producers (via transactional outbox)") |
| gRPC server | Serves `run.v1.RunService` on port 50051 |
| HTTP server | Serves health endpoint on port 8082 |

### Schedules and the cron loop

A schedule is a schedule name: the models of the live release whose first dbt tag names it (`topology_nodes.schedule_name`) are what its runs execute.
A dbt model or snapshot with no tag is a dormant node, stored with an empty `schedule_name`: it belongs to no schedule, so no cron fire or manual run executes it, except to rebuild it: any run whose task creates the table of a seed or of a Python node again rebuilds a dormant view or materialized view below that node (see "Seed reloads" and "Views below a Python node that replaces its table").
Its cron, when it has one, is its row in `schedules`, and says only when the schedule runs on its own; a schedule with no row runs only when someone starts it.
No file, chart value or environment variable declares a schedule: crons are set through the schedule commands, from the ui (Edit cron, Add cron) or the CLI (`continuo schedule set-cron`, `remove-cron`, `pause`, `resume`), and a new install has none.
A schedule name is at most 50 characters (`run.MaxScheduleNameChars`), the longest a run carries: `UpsertSchedule` and `StartRun` refuse a longer one with `INVALID_ARGUMENT`, so only a row written outside the schedule commands can hold one, and its fire fails (see "A pass").

**The loop.**
`cronloop.Loop` (`run-controller/service/cronloop`) fires the schedules of every tenant.
`Run` reads the clock, runs `Pass(ctx, now)`, and then sleeps until the earliest next fire strictly after that `now` (`ScheduleRepository.EarliestFireAfter`): not at all when that fire has already come, at most `cronLoopTick` (60 s), and the tick when there is none or the read fails.
A notification on the `schedules` channel (the table's statement trigger, heard on a dedicated `LISTEN` connection, `pkg/outbox.NewPostgresWaker`) wakes it sooner, so an edit takes effect at once.
A schedule a pass left due — one past `DueLimit`, one another transaction held, one whose fire failed or ran out of time, or one whose stored cron does not parse — has a next fire at or before that pass's `now`, so it does not count toward the sleep and is tried again by the pass a notification or the tick brings: such a row neither delays the other schedules nor makes the loop spin.
An unparsable row takes none of a pass's `DueLimit` places, so however many of them are due the pass fires the rows that parse, and each pass logs the first 10 unparsable due rows by name and the rest by count.
A pass that fired `DueLimit` schedules is followed by another at once, because each fire it committed notified the channel.
A next fire that comes due while a pass runs brings at most one more pass.

**A pass.**
`Pass` reads up to `DueLimit` (100) due rows of every tenant whose stored cron parses with `ListDue` on the autocommit pool, so it holds no lock and leaves out a row another pass's fire holds, then fires each one in turn under its row's tenant, each bounded by `FireTimeout` (30 s), and ends with `Count`, which sets `continuo_schedules`.
A fire that fails or runs out of time does not stop the others, and `Pass` returns every failure joined, which `Run` logs at ERROR; the schedule is then left alone for a backoff of `FailureBackoffBase` (one minute), counted from the instant the failed fire ended and doubled by each further failure up to `FailureBackoffMax` (fifteen minutes), which an operator's edit (a new version of the row) or a fire that succeeds ends.
The loop holds the backoffs in memory, so each replica keeps its own and a restart forgets them.
A schedule a pass did not read, one past the pass's places or one another replica's fire held, keeps its history; an entry is dropped only once the schedule has not been tried for `FailureBackoffMax` after its wait ended.
A schedule in its backoff is read with the due rows but skipped, and the read asks for one more row for each such schedule, so it takes none of the pass's 100 places; a fire still going at 30 s (one waiting for the topology lock while a promotion holds it, for instance) has rolled back, keeps its slot due and is named in the pass's error.
The fire of a row whose name is longer than 50 characters fails the same way at every pass that tries it: `run.NewPendingRun` refuses the name (`run.ErrScheduleNameTooLong`), so no run is written and the slot stays due until the row is removed; the backoff keeps such a row from being tried at every pass (`DeleteSchedule`).
Each such fire counts `continuo_cron_fires_total{outcome="failed"}` once in the pass, unless the loop's own context has ended: a fire the shutdown cut short is not a failed fire.
A row `ListDue` left out because its stored cron does not parse is not a fire and counts nothing.

**A fire**, in one transaction:

1. `LoadForUpdate` locks the schedule's row.
   A row that is gone is left alone.
2. `Schedule.Due(now)` reads the latest due slot again under the lock.
   A schedule that is not due under the lock (another pass fired the slot, or an edit moved the next fire) is left alone.
3. In maintenance mode the slot is consumed with no run (`skipped_maintenance`).
   Otherwise `StartRunHandler.HandleCronFire` starts the run of the slot: `EnsureNoActiveRun` first (an active run of the schedule is `skipped_active`, and no run is written), then `Planner.Schedule` under the topology lock and the run's insert: kind `cron`, initiated by `system`, operation `run`, on the tenant's live release, stamped with the slot in `scheduled_for`.
   The insert names `uq_runs_scheduled_for` in `ON CONFLICT … DO NOTHING`, so a slot that already has its run writes nothing, counts no outcome and is logged, and the transaction goes on.
   A refused selection records the run `failed`, with `failure_reason` `empty_selection` (the live release gives the schedule nothing to run, as for a row whose models are gone) or `invalid_node_type`, counted under that outcome.
   A run another caller starts between the active-run check and the insert ends the transaction: the fire rolls back, logs it at INFO, and its slot stays due for a later pass.
4. `Schedule.Fired(slot)` moves the next fire to the first slot after the one fired, and `Save` stores it at the row's own version, which always matches under the row lock and which a fire leaves unchanged.
5. Commit.
   Once the transaction has committed, the fire counts its outcome in `continuo_cron_fires_total` and the older slots it left unfired as `missed` (one call adding their number, at most 1000 per fire), and logs both, so a fire that rolled back counts none of them: the pass counts it `failed` instead, or nothing for the rollback of a run another caller started at that moment.

Only the latest due slot fires.
A schedule whose slots came due while `run-controller` was down fires the latest of them once, late, at the next pass, and the older ones are counted and logged with the first one missed.
Because the slot index allows one run per slot, two passes, two replicas or a restart fire a slot once.
A fire takes the schedule row's lock and then the topology lock; a manual run takes the topology lock and reads `schedules` without a row lock, and the schedule commands take no topology lock, so no two paths take the two locks in opposite orders.

For example, `daily` (`0 1 * * *`, `Europe/Paris`) has `next_fire_at` 2026-10-26 00:00 UTC, and `run-controller` is down from 25 October until 10:00 UTC on 28 October:

| Step | `schedules` row of `daily` | `runs` and metrics |
|---|---|---|
| the first pass after the start (`now` 2026-10-28 10:00 UTC) | locked; `Due` → slot 2026-10-28 00:00 UTC, 2 slots skipped (26 and 27 October) | — |
| `HandleCronFire` | — | one run, kind `cron`, `scheduled_for` 2026-10-28 00:00 UTC |
| `Fired`, `Save`, commit | `next_fire_at` 2026-10-29 00:00 UTC; `version`, `updated_by` and `updated_at` unchanged | — |
| after the commit | — | `continuo_cron_fires_total{outcome="started"}` +1, `{outcome="missed"}` +2; the missed slots logged from 2026-10-26 00:00 UTC |

The `run-controller` Deployment rolls with strategy `Recreate`.
Every `run-controller` pod consumes `task.status.updated:v1` through one consumer group and dispatches, in the report's transaction, the tasks a success makes ready and the next attempt of a retried failure; a pod of another release consuming the same group could record a report without dispatching what follows it, so the old pod stops before the new one consumes.
`scripts/install-test/assert-recreate.py` holds the chart to it.
From the moment the old pod stops until the new one is Ready the Service has no endpoint and every RPC fails with `UNAVAILABLE`.
Waiting for Postgres rather than exiting, and the `startupProbe`, keep that gap short, `scripts/install-test/assert-run-controller-fast-ready.py` holds the chart to it, and the ui's schedule page retries its reads through it.

## Activation Paths

The cron fire and `StartRun` share one write path through `StartRunHandler`: the cron loop calls `HandleCronFire` inside the fire's transaction, which already holds the schedule's row lock, and `StartRun` calls `StartInTransaction` inside the transaction of `commands.Once`, which claimed the request id first.

```
Cron fire (kind cron)                          StartRun (kind manual, request_id)
    → cronloop.Pass: ListDue (no lock)           → RunCommands.StartRun → commands.Once:
    → fireWithin (30 s) · UnitOfWork.Begin           Find (replay or ErrReused) · Begin · Claim(request_id, run id)
    → Schedules().LoadForUpdate (row lock)        → StartRunHandler.StartInTransaction
                                                  → run.ValidateScheduleName (InvalidArgument: over 50 characters)
    → Schedule.Due(now) (not due → nothing)       → LockTopology
    → maintenance → skipped_maintenance           → SchedulePolicy.EnsureScheduleKnown
    → StartRunHandler.HandleCronFire                  (NotFound: no model of the live release, no row)
    → SchedulePolicy.EnsureNoActiveRun (cron: skipped_active, manual: FailedPrecondition)
    → Planner.Schedule: LockTopology, LivePointer, ScheduleGraph, runplan.WholeSchedule
        refused, manual (not ErrNoTests)   → Rollback, no record stored; RPC answers commandError's code
        refused, cron or ErrNoTests         → SaveRun(new run), MarkDispatchTerminal (failed with failure_reason / skipped)
        planned                              → SaveRun(new run; a cron run carries scheduled_for, and a slot that
                                               already has its run inserts nothing: OutcomeSlotTaken), Planner.Start:
                                               Run.Start (COPY tasks; each ready task takes its node's write lease or waits for it,
                                               the others dispatched with dispatched_at, attempt 0 of each added to task_attempts),
                                               SaveRun (planned_at), Outbox().Append (task.dispatch:v1 per task dispatched)
    → cron only: Schedule.Fired(slot), Schedules().Save(s, s.Version())
    → UnitOfWork.Commit (the run and its dispatches, with the schedule's next fire or the command_requests record)
    → pkg/outbox.Processor publishes task.dispatch:v1
```

## Redis Behavior

### Consumes: `task.status.updated:v1`

Published by: `execution-controller`, one report per change of an attempt it runs (`queued` once it accepts the attempt, `running` once the main container starts, each again when the worker tells something new of the attempt, then `succeeded`, `failed` or, for an attempt of a cancelled run that did not succeed first, `stopped` once no pod of the attempt can run again), and the attempt's latest report again in answer to each repeated dispatch and each cancel that names it; consumer group `run-controller-task-status-updated`.

Payload: the shared event envelope (`event_id` is execution-controller's outbox row id, `producer` is `execution-controller`, `schema_version` 1) beside a JSON `payload` of `run_id`, `task_id`, `attempt`, `job_name`, `status` (`queued`, `running`, `succeeded`, `failed` or `stopped`) and every fact known of the attempt so far: `queued_at`, `started_at`, `finished_at`, `job_created_at`, `pod_has_machine_at`, `pod_name`, `machine_name`, `memory_limit_bytes` (when the attempt's Job was created, when its pod got a machine, the names of both and how much memory its main container may use, stored in `attempt_telemetry`), `execution_seconds`, `exit_code`, `failure_class` and `failure_reason` (a failed report only), `error_message`, `log_s3_key`, `run_results_uri`, `parse_cache`, `parse_cache_reason`, `dependents_check` (what a seed load's dependents check found in the warehouse, omitted on a report of an attempt that ran none; stored in `task_attempts.dependents_check_findings`), and what comes from inside the attempt's pod: `main_container_started_at`, `code_started_at`, `runtime_exited_at` and, on the report of the end, `node_telemetry` (`streams.md` says what each means).
The three moments and the numbers of `node_telemetry` are stored in `attempt_telemetry`, and its query list in `attempt_queries`.
`ParseTaskStatusReport` (through `pkg/events.DecodeTaskStatusReport`) refuses, as a permanent parse error, an entry without an envelope or with another `schema_version`, a `run_id` or `task_id` that is not a UUID, a missing or negative `attempt`, a `status` other than `queued`, `running`, `succeeded`, `failed` or `stopped` (`dispatched`, which only `run-controller` sends, included), a failed report without a declared `failure_reason` or whose `failure_class` is not that reason's class, and any other report, a `stopped` one included, that names a failure.
A fact the report leaves empty is not reported, so the attempt keeps what it holds.

Effects, in the message's transaction (`AttemptReportHandler`, `Run.RecordAttemptReport`):
1. Move the attempt by rank and copy the report's facts onto its `task_attempts` and `attempt_telemetry` rows, and, on the report of its end, its query list into `attempt_queries` (see "Attempt reports and finalization")
2. When the report moves the task's current attempt: make the task `queued`, `running` or `succeeded`, or, for a `stopping` task, leave it `stopping` on `queued` or `running` and end it `cancelled`, `succeeded` or `failed` on `stopped`, a success or a failure, dispatching, retrying and skipping nothing; on a success of a running run, dispatch the tasks it makes ready that take their nodes' write leases (`MarkDispatched`, attempt 0 and one `task.dispatch:v1` row each; one whose node is held waits `pending`); on a failure, dispatch the next attempt when the class is retried and the task has retries left, else fail the task and skip the pending, undispatched tasks below it (`MarkSkipped`, added to `terminal_task_count`); release the write lease of a task the report ends
3. Finalize the run once every task has ended: a `cancelling` run `cancelled`, a `running` one `succeeded` or `failed`
4. If the report made the task `succeeded` and the run was planned by `run-controller` on a release with an operation other than `test`: record the node's `content_hash` and `seed_columns_hash` in that release as the version last loaded into the warehouse (`node_materializations`, `source='build'`) (see "Seed Reconcile"), close the node's view outage, and, for a seed load that carries a dependents check or a Python node that replaces its table, open an outage for each view the run rebuilds after it (see "Seed reloads" and "Views below a Python node that replaces its table")
5. If the report ended a task of such a run, succeeded or failed for good, and the task is a seed load or a rebuild: count the seed load's end and any stop by a seed rule, once the transaction commits (see "Seed reloads")

A report for a run `run-controller` never created under the tenant its envelope names (`postgres.ErrNotFound` from the run's lock, which a run of another tenant also returns), for a task the run it names does not hold (`run.ErrTaskNotHeld`, including a task another run holds) or for an attempt `run-controller` never dispatched (`run.ErrAttemptNotIssued`) is permanent: the consumer dead-letters it to `consumer.dead_letter:v1` on its first delivery.
A report for a run that has ended is acknowledged and changes nothing.

Dedup against `message_processing` is performed by the binding before the handler runs, on the message id and the carried `outbox_entry_id`, so a republished report row is handled once; a repeated report with a new id is harmless, since it ranks no higher than the attempt.

### Consumes: `release.promoted:v1`

Published by: `release-controller` (consumer group `run-controller-release-promoted`; `catalog` and `execution-controller` read the stream on groups of their own)

Payload: the event envelope (`tenant_id` is required and names the tenant the release belongs to) and `{release_id, promotion_seq, topology_uri, topology_sha256, changed_node_ids, bootstrap, rebaseline, ...}`.
It carries a reference to the release's topology artifact, never the topology.

Effects:
1. Before any transaction opens, read the artifact at `topology_uri` and verify it against `topology_sha256` (`ReleasePromotedHandler.Load`).
2. In one transaction, under the topology advisory lock: store the release once in `topology_releases`, `topology_nodes` and `topology_edges`; move `live_release` only when `promotion_seq` is higher than the live one; when it moved, delete the `node_materializations` and `view_outages` rows of nodes the new live release lacks, adopt every seed of the release when `rebaseline` is set (see "A rebaseline promotion"), and run a seed reconcile pass.

Dedup against `message_processing` is performed by the binding, scoped by the stream name because `run-controller` has one consumer group on this stream.
See "Promoted topologies and the live release" for the pointer outcomes and the failure classes, and "Seed Reconcile" for the pass.

## gRPC Callers

| Component | Methods used |
|---|---|
| `ui` | `ListSchedules`, `GetScheduleGraph`, `GetSchedulePerformance`, `ListScheduleTopologies`, `ListRuns`, `StartRun`, `GetRun`, `ListTasks`, `ListRunAttempts`, `ListAttemptQueries`, `GetRunGraph`, `StartRerun`, `PreviewRebase`, `StartRebase`, `CancelRun`, `ListNodes`, `ListNodeNames`, `ListNodeProjects`, `ListNodeTasks`, `StartSingleNodeRun`, `PreviewSingleNodeRun`, `UpsertSchedule`, `DeleteSchedule`, `PreviewSchedule` |
| `continuo CLI` | `ListSchedules`, `GetScheduleGraph`, `GetRun`, `ListRuns`, `GetRunGraph`, `ListRunAttempts`, `ListAttemptQueries`, `ListTasks`, `CancelRun`, `StartRerun`, `PreviewRebase`, `StartRebase`, `StartRun`, `CancelActiveRun`, `ListNodes`, `ListNodeTasks`, `StartSingleNodeRun`, `PreviewSingleNodeRun`, `UpsertSchedule`, `DeleteSchedule`, `PreviewSchedule` |
| `tests/e2e` | `StartRun`, `StartRerun`, `StartRebase`, `PreviewRebase`, `CancelRun`, `CancelActiveRun`, `StartSingleNodeRun`, `GetRun`, `ListRuns`, `ListTasks`, `ListRunAttempts`, `ListAttemptQueries`, `ListNodes`, `ListNodeTasks`, `GetRunGraph`, `ListActiveRunDrifts`, `ListSchedules`, `ListScheduleTopologies`, `UpsertSchedule`, `DeleteSchedule`, `PreviewSchedule` |

No backend component calls `run-controller` over gRPC, and `run-controller` calls no external gRPC services.

## Reliability Patterns

- **Transactional outbox**: every Redis publish is backed by a `run_controller_outbox` row committed in the same transaction as the state mutation — no partial writes
- **Inbound dedup**: `message_processing` keyed by `(message_id, stream_name)` and the carried `outbox_entry_id`; `pkg/messageprocessing.DedupWithOutboxEntryID` INSERTs IF NOT EXISTS inside the handler transaction.
  Duplicates short-circuit before the handler runs and the binding ACKs.
  A successful handler's dedup row is marked `completed` before the same transaction commits.
- **Run creation atomicity**: the new `runs` row, its `tasks` rows, attempt 0 of its ready tasks and their `task.dispatch:v1` rows are one SQL transaction, so a run exists only planned and dispatched, and a refused manual run leaves nothing; a rerun or rebase source row is read for eligibility checks but never mutated
- **One run per schedule slot**: a fire locks the schedule's row, starts the run of its slot stamped with it (`runs.scheduled_for`, unique per tenant, schedule and slot through `uq_runs_scheduled_for`) and moves the next fire in one transaction, so two passes, two replicas or a restart fire a slot once, and a slot whose run already exists is consumed with nothing written; a fire that rolls back or runs out of time keeps its slot for a later pass
- **Schedule edits never lose a version**: a save writes only at the version of the row it read (an insert only, when it read none), so a row's version never repeats or goes back while the row exists (a cron removed and set again starts a new row at version 1), an edit with an `expected_version` never overwrites one it did not see while the row it read exists (an `expected_version` read before the cron was removed can match the row created again, which restarts at version 1), and a fire, which keeps the version, never makes an operator's edit stale
- **Command idempotency**: a command that starts or cancels a run (`StartRun`, `StartRerun`, `StartRebase`, `StartSingleNodeRun`, `CancelActiveRun`) and its `command_requests` record commit in one transaction, so a repeat of the request id replays the first call's run and writes nothing, and a call that rolled back leaves no record
- **Report atomicity**: the reported attempt's row, the task's status, the dispatch of the tasks it makes ready, the next attempt of a retried failure with its dispatch, the skip of the tasks a final failure blocks, the `terminal_task_count` change and the finalization check are one SQL transaction
- **Dispatch at most once**: a task becomes ready only by the update that stamps its `dispatched_at` while it is `pending` and undispatched, and each attempt's row is written once, by the transaction that dispatches it; a repeated dispatch of an attempt (a republished row, or a question of the attempt reconcile) never makes execution-controller run it twice, since it accepts each `(task_id, attempt)` once
- **Two runs never write one node at once**: a task that writes its node takes the node's write lease in the transaction that first dispatches it and releases it in the transaction that ends it, so a ready task whose node is held waits `pending` instead of running beside the holder; a freed node goes to its oldest waiter through the lease waker or, when the waker has not reached it, through the attempt reconcile's stall check under the run's lock, and a lease whose task ended without releasing it is deleted and counted in `continuo_node_leases_repaired_total`
- **No attempt is lost silently**: every open attempt carries a next check, so an attempt whose reports were lost is asked about, and a run left with nothing in flight fails as `stalled` (a waiting task next in line for a free node is granted it first) instead of waiting forever
- **A cancel ends a run only once its work has stopped**: a run with attempts in flight stays `cancelling`, holding its schedule and starting nothing, until each of those attempts is reported `stopped` (or with the success or failure it reached first); each unanswered stop is named on a re-sent `run.cancelled:v1` until it answers, and `continuo_runs_cancelling_overdue` counts a cancel still waiting after 15 minutes
- **Error classification**: parse failures inside bindings are wrapped with `pkg/events.ErrPermanent`; `pkg/redis.StreamConsumer` dead-letters `ErrPermanent`-wrapped errors to `consumer.dead_letter:v1` and then acknowledges them, so malformed payloads do not loop in the PEL and are not lost.
  Plain errors stay pending and are reclaimed by the consumer's periodic ticker (`reclaimInterval`) until the fifth delivery dead-letters them.
  Unreachable-dependency errors pause the consumer without counting a delivery.

## Source-of-Truth Notes

- Run and task status are owned exclusively by `run-controller` — no other component updates these rows directly
- Internal pipeline writes reach `run-controller` via Redis events (`task.status.updated:v1`, `release.promoted:v1`)
- gRPC writes serve user-initiated commands (`StartRun`, `StartRerun`, `StartRebase`, `StartSingleNodeRun`, `CancelRun`, `CancelActiveRun`, `UpsertSchedule`, `DeleteSchedule`); the five that name a request id run once per id, and a schedule edit is guarded by the schedule's version instead
- `run-controller` alone decides whether a task runs again: execution-controller runs exactly the attempts `run-controller` dispatches and never retries one
- `run-controller` chooses every run's tasks from the release the run names, whatever its kind, and every attempt of every task of every kind of run is dispatched on the same `task.dispatch:v1` stream — there is no separate dispatch stream per run kind
- `topology_releases`, `topology_nodes`, `topology_edges` and `live_release` are `run-controller`'s own record of which topology each promoted release held and which release is live; every run is planned from them, and the seed reconcile decides from them and from `node_materializations`
- `node_leases` is `run-controller`'s own record of which task is writing each node; it is written only by the transactions that dispatch, end or cancel tasks, by the lease waker and by the stall check's grant
- The schedule names a tenant has are the schedule tags of its live release's models and the names of its `schedules` rows; `ListSchedules` lists their union, so a schedule appears as soon as a promoted release carries its tag or it is given a cron
- `schedules` is the only record of when a schedule runs on its own: every cron fire reads it, under the row's lock, and moves its `next_fire_at`; `runs.scheduled_for` records which slot each cron run was fired for
