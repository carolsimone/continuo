# continuo

continuo runs a data platform's dbt and Python nodes on schedules, checks every code change in a candidate release before it reaches production, and proposes fixes when a release fails.

This glossary holds the words more than one component uses. A word only one component uses is in that component's `GLOSSARY.md` (see `GLOSSARY-MAP.md`).

## Language

### Nodes and schedules

**Node**:
One table, view or other object continuo builds or reads, together with the code that builds it: a dbt model, seed or snapshot, or a Python node.
_Avoid_: model (a model is one kind of dbt node), asset, job, step

**Topology**:
The nodes of a release and the edges between them, without their code.
_Avoid_: DAG, lineage

**Upstream**:
The nodes a node reads, directly or through other nodes.
_Avoid_: parent, dependency, above

**Downstream**:
The nodes that read a node, directly or through other nodes.
_Avoid_: child, dependent, below

**Project**:
The code a team releases as one unit. Its kind is dbt (a dbt project of nodes), Python (a package of Python nodes, one data contract each) or ontology (the company's ontology file, with no nodes; an install has at most one). One repository can hold several projects.
_Avoid_: service, repo, team repo, job

**Runtime**:
What builds a node from its code: dbt for a dbt node, continuo's Python runtime for a Python node.
_Avoid_: engine (the warehouse's kind: Postgres, Trino or DuckDB), framework

**dbt base image**:
The image the e2e project images build on, from `dbt/base`. It runs as a user named by number. continuo does not publish it: a team builds its own dbt image on any base.
_Avoid_: dbt-base (alone), runtime image, team base

**Full refresh macro**:
The dbt macro continuo-dbt adds, for one task, to a copy of a seed's project, so that dbt creates the seed's table again when the task overrides the seed's full refresh setting: on Postgres and DuckDB dbt drops the table, on Trino the seed load macro replaces it.
_Avoid_: overlay, patch, hook

**Seed load macro**:
The dbt seed materialization continuo-dbt adds, for every task that loads a seed on Trino, to a copy of the seed's project, so the load replaces the seed's table in one commit and never drops it.
_Avoid_: Trino patch, seed hack, replace hook

**Empty seed load**:
What continuo-dbt adds to a copy of a seed's project for a release check's seed build alone, so the team's own dbt creates the seed's table in the candidate schema with the types a production load gives it and inserts no row: on Postgres and DuckDB a `load_csv_rows` macro of the engine that inserts nothing, on Trino the seed load macro with no rows.
_Avoid_: dry seed load, `dbt seed --empty` (dbt's own option, which types columns differently)

**Empty run**:
A release check's build of a changed dbt model or snapshot: the project's own dbt runs the project's own command on the node's compiled SQL, which returns no row there, so the node's table in the candidate schema gets production's columns, types and sizes and no row, and no hook and no grant runs.
_Avoid_: dry run, `dbt run --empty` (dbt's own option, which still runs hooks)

**Seed check**:
A changed seed's validation Job in a release check: it confirms that the seed's candidate table, which the empty seed load created, holds no row, and checks each value of the seed's CSV against its column's type, writing nothing.
_Avoid_: seed validation, CSV lint

**continuo-dbt**:
continuo's own program, in continuo's `continuo-dbt` image, that runs one dbt command of a project's image in a copy of its project, as the container's one plain command: it lays a fix's overlay over the copy, or adds the full refresh macro, the seed load macro or the empty seed load, or prepares an empty run, and checks dbt's run results. The `mask-setup` init container copies it into the pod, beside `mask`, so a project's image holds none of it.
_Avoid_: helper, wrapper, entrypoint script

**Relation**:
The name a node's table has in the warehouse, as schema and table: `analytics.orders`.
_Avoid_: table key, fully qualified name

**Seed**:
A node whose data is a CSV file in the project, loaded as a table.
_Avoid_: static table, lookup load

**Unknown-external node**:
A table that nodes read but no node builds. continuo never builds, checks or runs it.
_Avoid_: ingested node, source, external table

**Dormant node**:
A node continuo builds that belongs to no schedule, so only a run started by hand executes it.
_Avoid_: orphan node, unscheduled model, inactive node

**Criticality**:
How much a node matters to the business: regulatory, core or secondary.
_Avoid_: priority, tier, severity

**Owner**:
The team that answers for a node and reviews the fixes proposed for it.
_Avoid_: maintainer, domain team

**Schedule**:
A named set of nodes that run together, with an optional cron that starts a run of it.
_Avoid_: DAG, pipeline, job, tag

**Data contract**:
The published description of what a node's table holds: its columns, types, keys and owner, in the Open Data Contract Standard.
_Avoid_: contract (alone), schema file, table spec

**Enforced dbt contract**:
A dbt model's setting that makes dbt refuse SQL whose columns or types differ from the ones the model's YAML declares, and create the table with the declared types.
_Avoid_: model contract, contract (alone)

**Ontology**:
The company's one file naming the things its data is about and which team owns each, which data contracts can bind their tables to.
_Avoid_: taxonomy, business glossary

**Binding**:
A data contract's statement of which ontology thing its table holds, and which columns hold which of the thing's facts.
_Avoid_: mapping, link, annotation

**Ontology switch**:
The install setting that turns the ontology on. With it off, an ontology project is ignored and bindings are not checked against anything.
_Avoid_: ontology flag, ontology mode

### Releases and runs

**Release**:
One version of the platform's nodes, their code and the edges between them. Every run executes on exactly one release.
_Avoid_: snapshot, topology version

**Candidate release**:
A release still in its release check. It becomes the live release only if the release check passes.
_Avoid_: blue/green, staging release, pending release

**Release check**:
The checks a release's code passes through before it can reach production: parse, build and validate. A fix passes through the same release check before it becomes a pull request.
_Avoid_: pipeline run, release pipeline, verification run, validation run

**Release check warning**:
What a release check found about a node that may fail a later run and does not stop the release, such as a column of an enforced dbt contract that can be too small for the model's SQL. The release goes live with it.
_Avoid_: notice (a seed reload notice is another thing), soft failure, alert

**Live release**:
The release production is on now. A new run uses it unless it repeats an earlier run's release.
_Avoid_: latest snapshot, current topology, current prod

**Promotion**:
The moment a candidate release becomes the live release.
_Avoid_: deploy, go-live, publish

**Rejection**:
The end of a candidate release that failed its release check. It never becomes live, and its failures can be fixed.
_Avoid_: failed release, rollback

**Reject reason**:
Why a candidate release was rejected, from a fixed list. A healable reason is one a change to the release's code can fix, so continuo tries; any other goes straight to a person.
_Avoid_: failure reason, error code

**Run**:
One execution of a set of nodes on one release, started by a schedule, by hand, or from an earlier run that failed.
_Avoid_: DAG run, scheduler

**Task**:
The work one run does at one node.
_Avoid_: job, step, node run

**Attempt**:
One try at a task. A task that fails for a reason worth retrying gets another attempt.
_Avoid_: retry, job, execution

**Operation**:
What a task does at its node: run it, test it, build it (run then test), or full-refresh it.
_Avoid_: command, mode, action

**Full refresh**:
The operation that rebuilds a node's table from nothing instead of adding to it. For a seed it creates the table again: on Postgres and DuckDB it drops and reloads it, on Trino the seed load macro replaces it. An operator's full refresh of a seed creates the table again even when the seed's full refresh setting is false.
_Avoid_: rebuild, reset, reload

**Full refresh setting**:
A seed's `+full_refresh` value in its dbt project. When it is false, a seed reload keeps the table, and only an operator's full refresh creates it again, for that one run.
_Avoid_: full refresh flag, full refresh config

**Task timeout**:
How long one attempt at a node may run, set by the node's owning team.
_Avoid_: job timeout, max duration

**Dispatch**:
Handing one attempt of a task to the component that runs it.
_Avoid_: send, enqueue, schedule

**Failure class**:
Why an attempt failed, in the words that decide whether it is tried again: the task's own code, resources, infrastructure, a pod that never started, a timeout, or a failure that no retry can pass.
_Avoid_: error type, failure kind

**Seed reload**:
The load of a seed whose content changed. A plain load keeps the seed's table on every warehouse. A full refresh creates it again: on Postgres that takes away every view built on it, and on Trino and DuckDB it can leave them stale, so the same run rebuilds them.
_Avoid_: seed refresh, seed promotion

**Dependents check**:
The check, before a full refresh creates a seed's table again, that lists every object in the warehouse reading that table. On every warehouse it stops the load when an object continuo does not rebuild would break, unless an operator has acknowledged that object. An acknowledged object is gone after the load: Postgres drops it with the table, and on Trino and DuckDB continuo drops it once the load has succeeded.
_Avoid_: seed preflight, preflight, pre-flight

**Rerun**:
A new run that executes again the nodes a failed or cancelled run did not finish, and everything downstream of them, on that run's own release.
_Avoid_: rerun failed, rerun on this snapshot, retry

**Rebase**:
A new run that restarts a failed or cancelled run from its failure on the live release, also running the nodes the live release added downstream of it.
_Avoid_: rerun on latest snapshot, rerun failed (latest snapshot)

**Single-node run**:
A run of one node, started by hand.
_Avoid_: node trigger, ad-hoc run

### Changing a table in production

**Production table**:
The table of a node that runs write and read now.
_Avoid_: prod table, v1, old table (before the swap)

**Incremental table**:
A table whose old rows stay when a run adds new ones, so its old columns and types stay too: a dbt incremental model, a dbt snapshot, or a Python node that appends or upserts.
_Avoid_: kept table, stateful table

**Backfill**:
Filling a new version of a node's table with all its rows beside the production table, up to the swap. Runs use the production table until then. A dbt snapshot never gets one.
_Avoid_: reload, migration, rebuild

**Backfill table**:
The new version of the table while a backfill fills it.
_Avoid_: v2 table, shadow table, staging table

**Slice**:
One part of a backfill that is filled on its own, such as one month or one account. It has attempts, like a task.
_Avoid_: chunk, partition, batch (dbt's word for the time range of a microbatch model)

**Catch-up**:
The load, near the end of a backfill, of the rows that arrived or changed while it ran.
_Avoid_: delta load, replay, sync

**Swap**:
The last step of a backfill: the backfill table takes the name of the production table, the views that read it are created again, and the node's new code goes live.
_Avoid_: cutover, rename, switch

**Waiting node**:
A node of a release that passed its release check and is not live yet, because its table, or one it reads, is still in a backfill. It keeps its earlier code and image until the swap.
_Avoid_: pending node, blocked node

### Fixing a rejected release

**Heal trigger**:
The request to fix a rejected release, naming every failing node to work on.
_Avoid_: remediation request, heal event

**Round**:
One turn of fixing a rejected release. The first rejection starts round 1, and every "Try again" on the release starts the next round.
_Avoid_: remediation round number, retry

**Unfixable node**:
A failing node no change to the release's code can fix, such as one that failed for an infrastructure reason. It is handed over without a model ever seeing it.
_Avoid_: dropped node, skipped node

**Failure line**:
The one line of a failure that says what failed. A failure precedent keeps it, and a heal trigger and a hand-over carry it.
_Avoid_: key error line, error excerpt, error line, log excerpt

**Error signature**:
A failure's error with the parts that change from one release to the next taken out, so the same failure reads the same at every node and in every release.
_Avoid_: error fingerprint, error hash

**Fix**:
A change to a rejected release's code that continuo proposes and that has passed a release check, offered to the owner as a pull request.
_Avoid_: proposal, patch, heal

**Overlay**:
The files a fix changes, laid over the release's code so the release check builds the code as the fix would leave it.
_Avoid_: patch, diff, source override

**Hand-over**:
A failure continuo leaves to a person, with the reason it could not fix it.
_Avoid_: escalation, give-up

### Running attempts on a worker

**Worker connection**:
The one long-lived, encrypted connection a worker opens to execution-controller. Intents travel down it, and progress, live output, live numbers, files and exit records travel up.
_Avoid_: line, tunnel, channel, session

**Offline worker**:
A worker that has no working connection now.
_Avoid_: disconnected worker, down worker, lost worker

**Worker's lease**:
The record of which execution-controller instance holds a worker's connection, and until when.
_Avoid_: lease (alone: the write lease and the backup lease are other things), owner record, lock

**Epoch**:
The number on a worker's lease that goes up each time another execution-controller instance takes it. An instance that holds an older number may no longer act for that worker.
_Avoid_: generation, term, lease version

**Registration token**:
The token a worker shows the first time it connects, to get the certificate that names its tenant.
_Avoid_: API key, join token, enrolment key

**Pod token**:
A short-lived token that Kubernetes writes into the main container of a task's Job. It names the pod, and the cluster signs it for continuo's worker alone, so the Kubernetes API refuses it.
_Avoid_: token (alone), Kubernetes token (a token for the Kubernetes API), ServiceAccount token, Job token

**Start-up check**:
One of the checks a worker runs before it takes work, such as whether it can reach the warehouse. Until every check passes, the worker is not ready.
_Avoid_: health check, readiness probe, pre-flight (agent-remediation's checks of a draft)

**Check Job**:
A short Job a worker runs for one of its start-up checks, built from its own settings, never from a recipe: it pulls continuo's images, signs in to the warehouse with a project's login, or tries what a Job pod may and may not reach. It is deleted once read, and no attempt runs in it.
_Avoid_: probe Job (a view probe is another Job), test Job, attempt

**Adopted Job**:
A Job the worker takes over for an attempt instead of creating a second one: one of the attempt's name that already carries every label of its recipe, or the Job an execution-controller of an earlier version created for the attempt, which a Claim names.
_Avoid_: reclaimed Job, orphan Job

**Recipe**:
The description of one Job that execution-controller writes and a worker follows: its containers, files, secret roles and time limits. It never holds a secret.
_Avoid_: pod spec, job spec, template, manifest

**Image digest**:
The content hash that names one exact version of an image. A tag can be moved to other content; a digest cannot.
_Avoid_: image hash, image ID, image tag

**Secret role**:
The name a recipe gives a secret it needs, such as `warehouse` or `warehouse_verify`. The worker turns it into the name of one of the tenant's own secrets, the one its settings give the recipe's project, and refuses a role the project does not map: there is no default login.
_Avoid_: secret name, credential, secret ref

**Intent**:
A numbered instruction from execution-controller to a worker: run an attempt, stop an attempt, stop a run, or report on an attempt. An intent that was never sent can be withdrawn.
_Avoid_: command, order, request, message

**Done up to N**:
The highest intent number a worker has acted on. It has acted on every intent below it too.
_Avoid_: offset, cursor, watermark, ack

**Start-by time**:
The latest moment a worker may start an attempt. After it, the worker refuses the attempt.
_Avoid_: deadline (the latest moment a Job may still be running), expiry, start timeout

**Refusal**:
A worker's answer that it will not run a recipe, naming the rule the recipe breaks or why the worker cannot take work now.
_Avoid_: rejection (the end of a candidate release that failed), denial, error

**Exit record**:
The one report a worker sends when an attempt has ended, saying in plain words how it ended. The worker seals it first: writes it once and never changes it.
_Avoid_: result, final status, outcome

**Stamp**:
A short code a worker computes from a file that the worker itself, or a container with a secret role, wrote in its cluster. It uses a key only the worker holds. It covers the file's bytes, the worker's tenant and the file's stamp name. If anyone changes the file, the stamp no longer matches.
_Avoid_: seal (an exit record is sealed), signature, checksum, hash

**Stamp name**:
What a stamp covers besides a file's bytes and the tenant: the release the file belongs to and its path. The recipe of the Job that produces the file and the recipe of each Job that reads it name the same stamp name. A file of no release, such as the parse cache of an image, has only a path.
_Avoid_: stamp (the code itself), file id (the recipe's own name for a file), storage key

**Live output**:
The lines a running attempt's containers print, shown to users as they are printed.
_Avoid_: live log, log stream, tail

**Live numbers**:
What a running attempt does now, told about every second and shown to users while it runs: the stage it is in and how long each took so far, its memory, its CPU time and its queries. continuo keeps only the newest ones. The final numbers come with the exit record.
_Avoid_: fast numbers, live metrics, live stats

**Masking**:
Replacing each secret value in the lines a Job prints, inside the Job's own pod, before a line leaves it. continuo's `mask` program does it: every container that receives a secret runs its command under `mask`, which reads the values of that container's secrets, its pod token and the extra patterns the tenant's worker settings give, and writes each match as `[MASKED]`. continuo-dbt masks its termination message the same way, since that message leaves the pod without passing through `mask`. The worker refuses a recipe that runs a container with a secret role outside `mask`.
_Avoid_: redaction (the markers continuo puts over credentials and email addresses in text it already holds), scrubbing, sanitising

**Customer bucket**:
A tenant's own object storage, in its own cloud, where its worker keeps every full log.
_Avoid_: log bucket, tenant bucket

**Full log**:
Everything one container of an attempt prints, masked, which the worker keeps in the customer bucket.
_Avoid_: bucket copy, customer's copy, full-log copy

**Failed-log copy**:
continuo's own copy of the full log of a failed attempt, or of a failed node of a release check's leg, masked and with its row dumps cut, kept so remediation can learn from it.
_Avoid_: error log, log excerpt (say failure line for the one line a failure precedent keeps), debug log

**Failure message**:
The text kept with a failed attempt that says why it failed, longer than its failure line.
_Avoid_: error message, error text

**Failed-log erasure**:
The permanent removal of failed-log copies and of the failure messages and failure lines taken from them, for a whole tenant or for named attempts and failure precedents, at an admin's request.
_Avoid_: erasure, purge, wipe, delete path

**Row dump**:
A long run of same-shaped lines in a log, such as the rows of a table a test printed.
_Avoid_: table dump, row output

**Machine**:
A computer of a cluster, on which Kubernetes runs pods. Kubernetes calls it a node.
_Avoid_: node (a node is what continuo builds; the failure reason `node_lost` keeps Kubernetes's word), host, server

**Job size**:
The CPU and memory a Job gets: what Kubernetes reserves for it on a machine, and the most memory it may use. It depends on what the Job runs, such as dbt, a Python node or a release check's compile, and a team can ask for more for one of its nodes.
_Avoid_: resources (alone), resource class, pod size, Job capacity (how many Jobs may run at once)

**Size group**:
The kind of work a Job does, which decides its Job size: a dbt task, a compile, a Python task by its node type, or a release check's validation.
_Avoid_: resource class, Job type, Job class

**Maximum Job size**:
The most CPU and memory a team may ask for one of its nodes, set by an admin for each project. A release that asks for more is rejected, and a task killed for its memory gets no more than that on its next attempt.
_Avoid_: quota, cap, resource limit, memory limit (the most memory one Job may use)

### Where a task's time goes

**Stage**:
One part of a task's time, from the moment the task is ready until continuo has recorded the end of its last attempt, named after the system that spends it: continuo, Kubernetes, the node's runtime or the warehouse. Each attempt has its own stages, and each moment belongs to exactly one stage.
_Avoid_: phase (a pod's state in Kubernetes), step (a container of a Job's pod, such as the `stage-in` step)

**continuo lease wait**:
The stage before a task's first attempt in which the task is ready but waits for its node's write lease: another run's task holds it, and the tasks that have waited longer get it first. A task that writes nothing, such as a test, never has one.
_Avoid_: lease wait (alone: run-controller's word for the task that waits), lock wait (a lock in the warehouse is the warehouse's own)

**continuo wait**:
The stage from an attempt's dispatch until the worker has created its Job, any wait for Job capacity included.
_Avoid_: dispatch wait, queue time (the status `queued` lasts into the Kubernetes stages), hand-off (a hand-over is a failure left to a person)

**Kubernetes wait**:
The stage from the creation of an attempt's Job until Kubernetes has given its pod a machine.
_Avoid_: placement, scheduling (a schedule is continuo's), Kubernetes queue

**Kubernetes start**:
The stage from the moment an attempt's pod has a machine until its main container starts: the pod's image downloads and its init steps, continuo's own included.
_Avoid_: startup (a start-up check is the worker's own check), pod startup, boot

**Runtime start**:
The stage from the start of an attempt's main container until the node's code starts, outside its queries: dbt reads the project, or the Python runtime reads the data contract and loads the script. The node's code starts when dbt takes the node, just before it turns the node's template into SQL, or when the Python runtime runs the script. A query the runtime sends before the node's code starts, such as dbt listing the warehouse's schemas and tables, is warehouse time. It is named after the node's runtime: dbt start or Python start.
_Avoid_: preparation, setup (`mask-setup` is an init step), compile (a Python node compiles nothing)

**Warehouse time**:
The stage in which an attempt waits for the warehouse, before or after the node's code starts: from sending each query until its answer is back, as the node's runtime measures it. Time in which several queries wait counts once. The runtime's own queries count too, such as dbt's before the model starts.
_Avoid_: query time, execution time (execution is avoided for an attempt), SQL time

**Runtime work**:
The stage, after the runtime start, in which the node's runtime works inside the pod outside its queries: dbt turning the node's template into SQL and working between its queries, or a Python node's script computing and the Python runtime checking its result. It is named after the node's runtime: dbt work or Python work.
_Avoid_: local work, compute time (the warehouse computes too), run time (a run covers many nodes)

**continuo end**:
The stage from the moment the node's runtime exits until continuo has recorded the attempt's end: continuo sends the attempt's last node telemetry, the worker seals and sends its exit record, and continuo's components record it. The next attempt, or the downstream tasks, are dispatched only once it is over.
_Avoid_: wrap-up, teardown, reporting time

**Node time**:
The time of every attempt of every node of a run, added up. Nodes run in parallel, so it can be longer than the run.
_Avoid_: total time, run time, compute time

**Schedule performance**:
How long a schedule takes each time it gets to its end, over its own nodes and the seeds they read. A schedule gets to its end when all of these have succeeded, in one run or in a failed run and the reruns and rebases that finished it. The ui calls each such time a complete run. A node outside the schedule that a run builds, such as a view it builds again, does not count.
_Avoid_: run performance (a run does more than its schedule), schedule duration

**Node telemetry**:
What continuo learns about a node's attempt while it runs: the time of each of its stages, its queries' kinds, tables, times and rows, and its pod's CPU and memory. Part of it comes from inside the pod, and the worker adds what it sees in Kubernetes. It is the tenant's data.
_Avoid_: node metrics (continuo's metrics are continuo telemetry), attempt metrics, node trace

**Query list**:
The queries one attempt sent to the warehouse, one entry per query: its kind (its first SQL keyword), its table when known, when it was sent, its time and its rows, and never its text. When the attempt sent many, it holds only the slowest, at most 300. The last queries of an attempt that was killed or stopped can be missing. continuo deletes it after 90 days, or the number of days an admin sets, and keeps the rest of the attempt's node telemetry.
_Avoid_: query log, query history, SQL log

**Node telemetry export**:
The worker's copy of node telemetry, sent as OpenTelemetry spans to an address the tenant sets, so that the tenant's own tools receive it. It is off until the tenant sets the address.
_Avoid_: copy 2, telemetry forwarding

**Telemetry process**:
The second process of continuo's `mask` program, beside the node's command in the attempt's pod. It sends the node telemetry that comes from inside the pod to the worker's telemetry port, and whatever happens to it, the node runs on.
_Avoid_: sidecar (a container of its own), telemetry agent, collector

**Telemetry folder**:
The folder in an attempt's pod into which the node's runtime writes the file the telemetry process reads: dbt's log, or the spans of the Python runtime.
_Avoid_: log folder, telemetry directory, spool

### Operating continuo

**Component**:
One of continuo's own programs, such as run-controller or catalog.
_Avoid_: service, microservice

**continuo telemetry**:
What continuo's own components report about their own work: their metrics, their logs and their traces. Each component's goes to the tools of whoever runs that component.
_Avoid_: system metrics, internal telemetry, usage data (what some products send to their makers)

**Worker**:
The component that runs each attempt's Job in its own cluster and reports how the attempt ended. It is the only part of continuo that talks to Kubernetes, and it runs beside execution-controller, in a customer's cluster or in continuo's own.
_Avoid_: runner (the code in agent-remediation that drives a remediation), agent, executor

**Operator**:
A signed-in person whose ui role lets them act on runs, releases and fixes, not only read them.
_Avoid_: admin, user

**Admin**:
A person with access to the cluster that runs continuo's components, outside the ui and its roles.
_Avoid_: operator, superuser, cluster admin

**Control plane**:
continuo's own components and their data, which decide what runs. One control plane serves many tenants; workers and their Jobs are the execution side.
_Avoid_: backend, our side, platform

**Server time**:
The time by the clock of execution-controller's database. The worker tells the moments it sees of an attempt in it: it measures how far its own clock is off that one and takes the difference off.
_Avoid_: continuo time, UTC (a time zone, not a clock)

**Tenant**:
One organisation whose nodes, runs and releases continuo keeps apart from every other organisation's.
_Avoid_: workspace, account, org

**Tenant's folder**:
The folder `tenants/<tenant>/` of continuo's bucket, which holds every file continuo keeps of one tenant: its topologies, contract bundles and backups, and its sealed folders (failed-log copies, run results, project files, seed check files and Python validation specs).
_Avoid_: tenant bucket, customer bucket (the tenant's own storage), tenant prefix

**Sealed file**:
A file in one of a tenant's sealed folders, encrypted with a key derived from that tenant's key and from the key it is stored at. It opens only with its own tenant's key, at its own key, whole and unchanged.
_Avoid_: encrypted object, ciphertext; sealed record (an exit record is sealed in another sense: written once and never changed)

**Install key**:
The one secret of an install that every tenant's key, and so every sealed file's key, is derived from. The chart generates it once and keeps it, and only the components that read or write sealed files hold it. A lost install key loses every sealed file.
_Avoid_: master key, encryption key, tenant key (the key derived from it for one tenant)

**Alert**:
One thing about one node that its owner should look at: an error, a warning or information. It closes by itself when its cause is gone.
_Avoid_: notification, incident, issue

**Maintenance mode**:
A state in which continuo starts no run and accepts no schedule change.
_Avoid_: freeze, read-only mode

**Dead letter**:
A message no component could process, kept until an operator sends it again.
_Avoid_: poison message, failed event

**Replay horizon**:
How long a message may still be sent again: 30 days. Components keep what they need to recognise a repeated message at least that long.
_Avoid_: retention window, dedup window
