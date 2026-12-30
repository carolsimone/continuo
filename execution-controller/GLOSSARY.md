# execution-controller

execution-controller hands each attempt, and each node of a release check's legs, to the tenant's worker as the recipe of one Job of the project's image, and reports how it went. It never touches Kubernetes itself, and never decides whether an attempt is tried again. The shared words (attempt, task, dispatch, failure class, task timeout, overlay, dependents check, and the words for running attempts on a worker, adopted Job among them) are in the root `GLOSSARY.md`.

## Language

### Running an attempt

**Image contract**:
The agreement between an install and a project's image: the install names the image and the command for each operation, and the image must run them as described, against the warehouse and schema it is given.
_Avoid_: image requirements, image spec


**Job**:
The Kubernetes Job that runs one attempt, or one node of a release check's leg, from the project's image, which the worker creates from its recipe. Outside execution-controller, say the attempt.
_Avoid_: deployment, workload, container

**Job ServiceAccount**:
The Kubernetes ServiceAccount every Job's pod runs under. It holds no permission, and no Job's pod mounts its token for the Kubernetes API.
_Avoid_: job identity, runner account

**Security profile**:
The settings a Job's container runs with beside Kubernetes' Restricted ones: `nonroot` for continuo's own images (user 65532, a read-only root filesystem), `base` for a team's image (the user the image names, a number other than 0, and a read-only root filesystem when every place it writes has a scratch folder).
_Avoid_: security level, hardening mode

**Scratch folder**:
An empty folder of a Job's pod, gone when the pod ends, where a container writes while its root filesystem stays read-only. A dbt container gets one for its target and one for its log, and every container with a read-only root filesystem one at `/tmp`.
_Avoid_: temp folder, tmp volume

**Start timeout**:
How long an attempt's Job may take, once its pod has a machine, to start its container before the attempt fails.
_Avoid_: boot timeout, pending timeout

**Machine timeout**:
How long an attempt's Job may wait for a machine with room for it before the attempt fails.
_Avoid_: scheduling timeout, queue timeout, start timeout (how long the Job may take to start its container)

**Deadline**:
The latest moment an attempt's Job may still be running: its start timeout plus its task timeout after its pod got a machine.
_Avoid_: hard timeout, TTL

**Lost attempt**:
An attempt run-controller knows was taken in, of which execution-controller holds no record and the tenant's worker holds nothing. It is reported failed so run-controller can try again.
_Avoid_: missing attempt, ghost attempt

### Stopping work

**Fence**:
execution-controller's record that a run was cancelled. While it stands, nothing of that run starts, and every attempt of it is stopped through the worker.
_Avoid_: tombstone, cancel flag, block list

### Release check legs

**Schema Job**:
continuo's own Job that creates a release check's candidate schema before its leg's nodes run, or drops it once the check no longer needs it. The worker runs each try of it like an attempt.
_Avoid_: schema op, pre-create, schema-op Job

**Schema gate**:
What holds a release check leg's nodes back until the schema Job has created their candidate schema. A created schema opens it; a schema that could not be created after three tries, or whose schema Job the worker refused or got no machine in time, fails the leg.
_Avoid_: schema barrier, schema lock

### After a seed reload

**Dependents drop**:
The short Job, after a seed's full refresh succeeded on a warehouse that keeps views across a table's re-creation, that drops the objects outside continuo an operator acknowledged, as Postgres's cascade drops them inside the load.
The worker runs it, and the seed load's report waits for its answer for 55 seconds at most.
_Avoid_: cleanup, cascade

### Workers

**Takeover**:
A newer connection taking a worker's lease while the older connection still sends heartbeats, which shows that two processes hold the worker's key.
_Avoid_: reconnect (a reconnect closes the old connection first), hijack, split brain

### Capacity

**Job capacity**:
How many Jobs may run at once. Each tenant has its own: the smaller of its Job share and the Job capacity its worker offers in Hello. The install has one too, `MAX_CONCURRENT_JOBS`, which bounds every tenant together. An attempt beyond either waits until a Job ends, and the tenants are served in turn, so one busy tenant never starves another.
_Avoid_: slot, execution slot, concurrency limit

**Job share**:
The Job capacity a tenant is given by its own setting (`execution.tenantJobShares`). A tenant with none set gets the install's Job capacity.
It bounds Jobs, not bytes: a tenant's file and output bytes are its Tenant quota.
_Avoid_: plan limit, Job quota

**Tenant quota**:
How much a tenant's worker may move through execution-controller's worker port: its file streams (fetches and deliveries) open at once, its file bytes a second, and the bytes a second of its containers' live output and its attempts' live numbers together (`execution.tenantQuotas`). Each tenant has its own, from the install's defaults or its own setting. A tenant over its quota waits; it is never refused, and no other tenant waits for it.
_Avoid_: rate limit, throttle, bandwidth cap
