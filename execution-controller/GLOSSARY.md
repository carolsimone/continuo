# execution-controller

execution-controller runs each attempt, and each leg of a release check, as a Kubernetes Job of the project's image, and reports how it went. It never decides whether an attempt is tried again. The shared words (attempt, task, dispatch, failure class, task timeout, overlay, dependents check, and the words for running attempts on a worker) are in the root `GLOSSARY.md`.

## Language

### Running an attempt

**Image contract**:
The agreement between an install and a project's image: the install names the image and the command for each operation, and the image must run them as described, against the warehouse and schema it is given.
_Avoid_: image requirements, image spec


**Job**:
The Kubernetes Job that runs one attempt, or one leg of a release check, from the project's image. Outside execution-controller, say the attempt.
_Avoid_: deployment, workload, container

**Start timeout**:
How long an attempt's Job may take to start its container before the attempt fails.
_Avoid_: boot timeout, pending timeout

**Deadline**:
The latest moment an attempt's Job may still be running: its start timeout plus its task timeout.
_Avoid_: hard timeout, TTL

**Adopted Job**:
A Job already running for an attempt, found after a restart or a repeated dispatch, that execution-controller takes over instead of starting a second one.
_Avoid_: reclaimed Job, orphan Job

**Lost attempt**:
An attempt run-controller knows was taken in, of which execution-controller holds neither a record nor a Job. It is reported failed so run-controller can try again.
_Avoid_: missing attempt, ghost attempt

### Stopping work

**Fence**:
execution-controller's record that a run was cancelled. While it stands, nothing of that run starts, and any Job of it found later is removed.
_Avoid_: tombstone, cancel flag, block list

### Loading a seed

**Full refresh macro**:
The dbt macro execution-controller adds, for one task, to a copy of a seed's project, so that dbt creates the seed's table again when the task overrides the seed's full refresh setting: on Postgres dbt drops the table, on Trino the seed load macro replaces it.
_Avoid_: overlay, patch, hook

**Seed load macro**:
The dbt seed materialization execution-controller adds, for every task that loads a seed on Trino, to a copy of the seed's project, so the load replaces the seed's table in one commit and never drops it.
_Avoid_: Trino patch, seed hack, replace hook

### After a seed reload

**View probe**:
A short check, after a seed reload in a warehouse that keeps views across a table's drop, that asks each view outside continuo whether it still answers.
_Avoid_: health check, view test

### Workers

**Takeover**:
A newer connection taking a worker's lease while the older connection still sends heartbeats, which shows that two processes hold the worker's key.
_Avoid_: reconnect (a reconnect closes the old connection first), hijack, split brain

### Capacity

**Job capacity**:
How many Jobs may run at once across the install. An attempt beyond it waits until a Job ends.
_Avoid_: slot, execution slot, concurrency limit
