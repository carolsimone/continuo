# Topology
One sentence per line, so git merges edits to different sentences.

## Static System View

```mermaid
flowchart LR
  subgraph External
    CD[CD pipeline<br/>GitHub Actions]
    BR[Browser]
    OTR[the tenant's OpenTelemetry receiver]
  end

  subgraph ControlPlane
    ST[run-controller]
    CAT[catalog]
    EC[execution-controller]
    MC[topology-controller]
    RC[release-controller]
    UI[ui]
    AR[agent-chat]
    REM[remediation]
    REMA[agent-remediation]
    DLC[dead-letter-controller]
    EGP[egress-proxy]
  end

  subgraph ExecutionSide
    WK[worker]
    WJ[the pods of the worker's Jobs]
  end

  subgraph Storage
    STDB[(Postgres: continuo_run_controller)]
    GRDB[(Neo4j: graph)]
    ECPG[(Postgres: deployments/admission_capacity/execution_outbox/message_processing/cancelled_runs/validation_aggregates/worker_connections/worker_removals/worker_disconnects/worker_refusals/worker_offline_spells/worker_intents)]
    AGPG[(Postgres: continuo_agent_chat)]
    REMPG[(Postgres: continuo_remediation)]
    REMAGPG[(Postgres: continuo_agent_remediation)]
    DLPG[(Postgres: continuo_dead_letter)]
    S3[(S3/MinIO)]
    K8S[(Kubernetes API)]
    R[(Redis)]
    LLM[(LLM provider HTTPS)]
    GH[(GitHub HTTPS)]
  end

  ST --> STDB
  CAT --> GRDB
  EC --> ECPG
  AR --> AGPG
  REM --> REMPG
  REMA --> REMAGPG
  DLC --> DLPG

  ST <--> R
  CAT <--> R
  EC <--> R
  MC <--> R
  RC <--> R
  UI --> R
  REM <--> R
  REMA <--> R
  DLC <--> R

  CD -->|"HTTPS /api/v1, bearer OIDC token"| UI
  BR -->|"HTTPS, session cookie"| UI
  UI -->|"HTTP :8088"| RC
  REMA -->|"HTTP :8088"| RC
  UI --> ST
  UI --> CAT
  UI --> AR
  AR -->|"gRPC :50055 via the continuo CLI"| DLC
  AR -->|"gRPC :50056 via the continuo CLI"| RC
  UI --> REMA
  UI --> GH
  UI -->|"gRPC :50058, internal port"| EC

  EC --> S3
  WK -->|"gRPC :50057, mutual TLS"| EC
  WK -->|"its two Secrets, its Jobs, their pods and logs"| K8S
  WK -.->|"OpenTelemetry spans over HTTP, when the tenant set an address"| OTR
  WJ -->|"HTTP :8099, file port, stage-in and stage-out"| WK
  WJ -->|"HTTP :8101, telemetry port, telemetry process"| WK
  CAT --> S3
  ST --> S3
  MC --> S3
  RC --> S3
  AR -.-> S3
  AR -->|"HTTP/HTTPS via proxy in docker-compose"| EGP
 AR --> LLM
  REM --> S3
  REMA --> S3
  REMA -->|"HTTP/HTTPS via proxy in docker-compose"| EGP
 EGP -->|"allowlisted host:port only"| LLM
 EGP -->|"allowlisted host:port only"| GH
 REMA --> LLM
  REMA -.-> GH
  REMA --> CAT
```

## Redis Topology

The diagram names streams by their contract names.
In Redis every stream lives at `continuo:<stream>`, and the `streams-init` step (the dead-letter-controller image's `/streams-init`, run as a Helm hook or Job and a one-shot compose service before the components roll) creates each stream and consumer group.
Consumers wait for their group, and producers append with `NOMKSTREAM`, so no component creates one (`docs/arch/streams.md`, "Redis keys and stream creation").

```mermaid
flowchart TD
  RR[release.requested:v1]
  MLC[release.parsed:v1]
  RP[release.promoted:v1]
  RREJ[release.rejected:v1]
  REMRETRY[round.requested:v1]
  REMREQ[heal.triggered:v1]
  REMPROP[fix.proposed:v1]
  REMHO[remediation.handed_over:v1]
  PROPENED[fix.pr_opened:v1]
  PRCLOSED[fix.pr_closed:v1]
  TD[task.dispatch:v1]
  TSU[task.status.updated:v1]
  CDL[consumer.dead_letter:v1]
  ODL[outbox.dead_letter:v1]

  RC[release-controller] --> RR
  RR --> MC[topology-controller]
  MC --> MLC
  MLC --> RC
  RC --> RP
  RC --> RREJ
  RREJ --> REM[remediation]
  RC --> REMRETRY
  REMRETRY --> REM
  REM --> REMREQ
  REMREQ --> REMA[agent-remediation]
  REMREQ --> CAT[catalog]
  REMA --> REMPROP
  REMA --> REMHO
  REMA --> PROPENED
  REMA --> PRCLOSED
  PROPENED --> CAT
  PRCLOSED --> CAT
  RP --> CAT
  RP --> ST[run-controller]

  ST --> TD
  TD --> EC[execution-controller]
  RP --> EC

  EC --> TSU
  TSU --> ST

  ALLC[every stream consumer] --> CDL
  ALLO[every outbox processor] --> ODL
  CDL --> DLC[dead-letter-controller]
  ODL --> DLC
  DLC -->|"redrive: XADD to the original stream"| ANY[the stream that failed]

  RC_EV[run.cancelled:v1]
  ST --> RC_EV
  RC_EV --> EC
```

## Ownership Boundaries

| Domain concern | Owning component | Primary store |
|---|---|---|
| Run/task/task-attempt truth | `run-controller` | Postgres |
| Run planning (which tasks a new run holds and which start first), every attempt of every task and the retry decision by failure class, downstream dispatch on success, the write lease on each node a task is writing and the grant of a freed node to its oldest waiter, cascade-skip on final failure, the questions about quiet attempts, the cancel of a run (cancelling until its attempts have stopped, and the re-sends of its cancel), run finalization and the failure of a stalled run | `run-controller` | Postgres (`runs`, `tasks`, `task_attempts`, `attempt_telemetry`, `attempt_queries`, `node_leases`, `command_requests`, `run_controller_outbox`), planned over the run's release in `topology_nodes`/`topology_edges` |
| Run reads (run graph, run list, active-run drift, node task history) and schedule reads (schedule list, schedule graph, topology tiles of the live release) | `run-controller` | Postgres |
| Dependency topology (live graph, retired nodes kept with their history), per tenant | `catalog` | Neo4j |
| Promoted topologies, the live-release pointer and the version of each node last loaded into the warehouse | `run-controller` | Postgres (`topology_releases`, `topology_nodes`, `topology_edges`, `live_release`, `node_materializations`) |
| Node code-version history (what each node ran, and how it changed) and the failure-precedent case base | `catalog` | Neo4j (`NodeVersion`/`CodeUnitVersion` chains, sourced from S3 `code-bundles/<release_id>/bundle.json`; `FailurePrecedent`, `ErrorSignature`, `Fix`, `PullRequest`) |
| Processed-message markers of catalog's consumer groups, and each tenant's backup lease | `catalog` | Neo4j (`ProcessedMessage`, `Meta {key:'backup'}`) |
| Backups of each tenant's catalog graph | `catalog` | S3 (`tenants/<tenant>/backups/catalog/<UTC time>.jsonl.gz`) |
| Schedules (the schedule names of the live release, and each schedule's cron, paused flag and next fire) and the cron fires | `run-controller` | Postgres (`topology_nodes.schedule_name` of the live release, `schedules`, `runs.scheduled_for`) |
| Deployment intents (one per attempt `run-controller` dispatches), Job capacity admission, the handing of each attempt to the tenant's worker and the decision of how it ended, the stop of a cancelled run's attempts, the report of each attempt | `execution-controller` | Postgres (`deployments`, `admission_capacity`, `execution_outbox`, `message_processing`, `validation_aggregates`) |
| Run fence (the runs `run-controller` cancelled, which no gate starts work for) | `execution-controller` | Postgres (`cancelled_runs`) |
| The live output of the running attempts: what each container prints, as the worker sends it, an attempt's latest 2 MiB for an hour after its last piece | `execution-controller` | Redis (`continuo:attempt-output:{<attempt>}`, a stream and a hash per attempt) |
| The live numbers of the running attempts: the stage each is in, its memory and CPU time, and its queries so far, as the worker sends them, only the newest ones, for an hour after the last | `execution-controller` | Redis (`continuo:attempt-output:{<attempt>}:numbers`, a hash per attempt) |
| The full log of every container a worker's Jobs run, already masked, as the container prints it | `worker` (written and read only by the worker) | the customer's bucket (`WORKER_LOG_BUCKET`, `<prefix>/<job>/<attempt>/<container>.log`), a log backup in the worker's file folder until the bucket holds it |
| continuo's copy of a failed attempt's log, its long runs of printed rows cut to 5 rows, and its result block | `execution-controller` | S3 (`tenants/<tenant>/logs/task-executions/`, `tenants/<tenant>/run-results/task-executions/`), sealed with the tenant's key |
| A log someone reads from the customer's bucket, while it passes between execution-controller instances | `execution-controller` | Redis (`continuo:log-read:`, streams that expire two minutes after their last piece) |
| Workers' leases and connections (which instance holds each worker's connection, its version, clock offset and renewals, its disconnects by reason, the attempts it refused by rule and its offline spells), the deny list of removed workers, and the intents each worker is sent | `execution-controller` | Postgres (`worker_connections`, `worker_disconnects`, `worker_refusals`, `worker_offline_spells`, `worker_removals`, `worker_intents`) |
| The Jobs of the attempts a worker runs (see `components/worker.md`, "What it runs"): creating each from its recipe, following it, and its sealed exit record until execution-controller stores it | `worker` | Kubernetes (Jobs labelled `continuo.dev/worker`, their annotations) |
| The files a worker's Jobs read and write: staging them into and out of each pod through the worker's file port, one copy of each input that never changes in its file folder, and each output until execution-controller stored it | `worker` (where each file is stored: `execution-controller`, in the Run intent's `files`) | the worker's file folder (`WORKER_FILE_DIR`, an emptyDir); file port 8099 |
| Candidate manifest/contract parsing, the unknown-external node of each table no node builds, and S3 upload | `topology-controller` | Redis + S3 (`tenants/<tenant>/candidate-sql/<release_id>/candidate_<unique_id>.json` per python node, its validation spec (a dbt node and an unknown-external node have none: a dbt node's validation reads the compiled SQL its project's compile Job stored); `code-bundles/<release_id>/bundle.json` per release; `tenants/default/topologies/<release_id>/topology.json.gz` per release; `tenants/default/topologies/<release_id>/contracts.json.gz`, the contract bundle, written once per release that parses ok) |
| UI/API facade, public `/api/v1` release API, caller authentication and authorization (login sessions, bearer-token verification, CI bindings) | `ui` | Redis (plain `continuo:uisession:` keys, `AUTH_MODE=oidc`); CI bindings are read from a config file rendered from Helm values; gRPC reads/writes to `run-controller` and reads from `catalog`; HTTP to `release-controller`; no object storage (every stored file through execution-controller's `ReadStoredFile`) |
| LLM agent conversations and tool execution | `agent-chat` | Postgres `continuo_agent_chat` (`threads`, `messages`, `pending_actions`) |
| Live promotion seq of the Neo4j topology | `catalog` | Neo4j (each tenant's `:Meta {key:'current_release'}`) |
| Contract history (stored contracts, promotion edges, current-contract pointers) and the live contracts folder | `catalog` | Neo4j (`:ContractVersion`, `:CONTRACT_PROMOTED`, `:CURRENT_CONTRACT`, each tenant's `:Meta {key:'contracts-live'}`) + S3 (`tenants/<tenant>/contracts/live/<unique_id>.odcs.yaml` and `_index.json`) |
| Promotion seq allocation, the live release's topology reference | `release-controller` | Postgres (`promotion_sequence`, `live_release`) + S3 topology artifacts |
| Failed-node triage and remediation triggers | `remediation` | Postgres `continuo_remediation` (`classification_decision`, `remediation_outbox`, `message_processing`) |
| Fixes for healable dbt failures | `agent-remediation` | Postgres `continuo_agent_remediation` (`fix`, `agent_remediation_outbox`, `message_processing`) |
| Stored dead letters (stream consumers, outbox relays, stream-trim quarantine), their redrive history and the redrive outbox | `dead-letter-controller` | Postgres `continuo_dead_letter` (`dead_letters`, `dead_letter_outbox`); gRPC `DeadLetterService` on port 50055, health on 8096, metrics on 9464 |
| Outbound allowlist for the two LLM agents: host-and-port admission, address classification, tunnel and forwarded-request accounting | `egress-proxy` | none (reads one allowlist YAML file); HTTP proxy on port 3128 |

## Key Architectural Rules

- `run-controller` owns task, attempt and run status; other components change it only through `run-controller`'s gRPC commands or the events `run-controller` consumes (execution-controller's attempt reports among them).
- `run-controller` plans every run in the transaction that creates it — cron fires, `StartRun`, `StartRerun`, `StartRebase`, `StartSingleNodeRun` and the seed reconcile all go through `run-controller/service/runstart.Planner` — over the run's release as stored in its own Postgres tables, and in that transaction takes the write lease on the node of each ready task (a task whose node another task holds waits `pending`), adds attempt 0 of each ready task that holds its lease to `task_attempts` and writes one `task.dispatch:v1` per such task to `run_controller_outbox`.
  Each `task.status.updated:v1` report it records, in one transaction, moves the attempt by rank and then dispatches the tasks a success makes ready that take their nodes' write leases, dispatches the next attempt of a failure whose class is retried (`task`, `resource`, `infra`, `start`) while the task has retries left, or fails the task and skips its pending descendants, releases the lease of a task it ends and finalizes the run once every task has ended.
  A lease waker grants a freed node to the task that has waited longest for it, on every release of a lease, every 60 seconds and before each stall scan, and the stall check grants such a node itself under the run's lock.
  Every 60 seconds it asks execution-controller about each attempt it has heard nothing of, by sending its dispatch again, and fails a run left with nothing in flight and no progress for 5 minutes as `stalled` (a task waiting behind a holder in flight, or behind an older waiter of a running run, counts as in flight, and a waiting task next in line for a free node is granted it before its run is failed).
  A trigger whose selection is refused fails its RPC and creates no run.
  An `unknown-external` node (a table that nodes read and no node builds, stored in `topology_nodes` like any node) is never a task: a whole-schedule run and a rebase read past it, and a single-node run or a rerun that would execute one is refused with `INVALID_ARGUMENT`.
  A dormant node (a node continuo builds that belongs to no schedule, see "Dormant nodes" under "Topology Artifact") is in no schedule: a cron fire, a `StartRun`, and a rerun or rebase of a schedule's run never include it, except to rebuild a dormant view or materialized view below a seed or a Python node.
  A run whose task creates the table of that seed or of that Python node again rebuilds it, and a rerun or rebase of that run rebuilds it again if the rebuild did not finish.
  Otherwise only a run started by hand executes it: `StartSingleNodeRun` runs it.
  The commands that start or cancel a run (`StartRun`, `StartRerun`, `StartRebase`, `StartSingleNodeRun`, `CancelActiveRun`) are idempotent per tenant and request id: `run-controller` records each first call in `command_requests`, in the transaction of the command, and answers a repeat with the run the first call started or cancelled.
- `run-controller` fires the crons.
  A schedule is a schedule name, the first dbt tag of the live release's models; its cron, when it has one, is its row in `schedules`, which an operator sets, pauses or removes from the ui or the CLI (`UpsertSchedule`, `DeleteSchedule`).
  The cron loop fires each schedule's latest due slot once, in a transaction that locks the row, starts the slot's run (`runs.scheduled_for`, one run per slot) and moves the next fire on; a schedule with no cron runs only when someone starts it.
  A dbt model or snapshot with an owner and no tag belongs to no schedule: it is a dormant node, and no cron fires it for its own sake (a cron run whose task creates the table of a seed or of a Python node again still rebuilds a dormant view below that node).
- `execution-controller` runs exactly one attempt per dispatch, whatever the number of deliveries, by handing it to the tenant's worker, which runs it as one Kubernetes Job whose wait for a machine, start and run time are each bounded, and never retries a task.
- `execution-controller` holds no Kubernetes access: it creates, watches, reads and deletes no Job, pod or pod log, its module requires no Kubernetes package (`TestExecutionControllerRequiresNoKubernetesModule` in `pkg/deploycheck`), and its pod mounts no Kubernetes token; the worker is the only part of continuo that talks to Kubernetes.
- The pods of a worker's Jobs read and write continuo's files only through the worker (staging): a recipe names each file by an id, `execution-controller` alone keeps where it is stored (`worker_intents.files`), and the worker reads an input from it with `Fetch` and hands it an output with `Deliver`, so no such pod holds continuo's storage keys, apart from a python-csv node's keys to read its own CSV source (see `components/worker.md`, "Staging").
- A succeeded attempt's log never leaves the customer's cluster except while someone reads it: the worker writes every full log into the customer's bucket, hands continuo only a failed attempt's log with its long runs of printed rows cut, and sends a log from the bucket when someone opens one continuo keeps no copy of (`ReadLog`), which execution-controller passes to the ui and stores nowhere.
- Every tenant's files sit in its folder of continuo's bucket, `tenants/<tenant>/`, and the files of its sealed folders are sealed with a key of that tenant's own: `logs/` (failed-log copies), `run-results/`, `projects/` (each project's manifests, compile extras, compiled code, parse caches and source overlays), `seed-checks/` and `candidate-sql/` (`pkg/tenantfiles`).
  A sealed file is a continuo sealed object v1, AES-256-GCM in segments of 64 KiB, under a file key derived with HKDF-SHA256 from the tenant's key, a random salt and the object's key, the tenant's key itself derived from the install key and the tenant, so a read of the bucket alone yields the content of none of these files, one tenant's key opens none of another's files, and a file moved to another key does not open (see `04-component-ownership.md`, "Object Storage Convention").
  Only execution-controller, remediation, agent-remediation and topology-controller hold the install key (`OBJECT_ENCRYPTION_KEY`), and each refuses to start without it; the ui holds no key and no S3 client, and reads every stored file through execution-controller's `ReadStoredFile`.
  A team's own uploads (a Python project's `odcs-bundle.json`, the ontology file, at `<project>/<release_id>/`), a tenant's topology artifacts, contract bundles, live contracts and backups, the code bundles and agent-remediation's own artifacts are kept as they are.
  The install key has no rotation, and a lost install key loses every sealed file.
- A secret value a container of a worker's Job prints never leaves the pod: every container that carries a secret role runs its command under continuo's `mask` program, which reads the values of the Secrets the worker mounts read-only under `/continuo/secrets` and the pod token and masks them, and the worker's extra patterns, as `[MASKED]` in each line, and the worker refuses a recipe that runs such a container outside `mask` (`mask_missing`; see "Masking" in `components/worker.md`).
- A container of a worker's Job that reads a Secret runs only code from its own image, from a file the worker stamped, or from continuo's own images: the worker stamps each file a Job of its cluster stages out that it, or a container with a Secret, wrote, with a key that never leaves it (it refuses a recipe that asks it to stamp a file a container without a Secret writes, `stamp_refused`), `execution-controller` keeps each stamp beside its file, and the worker serves such a container a file only once its stamp matches, apart from a Job that runs a fix's code (see `components/worker.md`, "Stamps").
- `catalog` owns the node topology, the code-version graph, the contract history and the failure-precedent case base in Neo4j, every node under its tenant (`tenant_id`); it keeps no Postgres, recording the messages each of its consumer groups processed as markers in the Neo4j transaction that writes their data.
  It serves node, code-version, contract and precedent reads, and writes each tenant's live contracts folder to S3.
  The schedule graph and the topology tiles are served by `run-controller` from its own copy of the live release.
  It takes no part in running a run and calls no `run-controller` RPC.
  It backs up each tenant's graph to S3 on a schedule (`catalog.backup.*`), and its `catalog-backup` command takes, lists and restores backups.
- `release.promoted:v1` carries a reference to the promoted topology (the artifact's URI and SHA-256) and a `promotion_seq`, never the nodes.
  `catalog` fetches and verifies the artifact, and reconciles the tenant's Neo4j topology against it only when the `promotion_seq` is higher than the tenant's live one, by retiring the `Node`s the release does not carry: a retired node stays, with its versions, failures and fix PRs, and loses only its outgoing `DEPENDS_ON`.
  A promotion that arrives late, or twice, leaves the live topology alone.
  `run-controller` reads the same artifact on its own consumer group (`run-controller-release-promoted`), stores the release's nodes and edges in Postgres once, and moves its own live-release pointer under the same rule, only for a higher `promotion_seq`.
  An `unknown-external` node travels in the artifact like any node: `catalog` stores it as a `Node` of type `unknown-external` with an empty project and draws a `DEPENDS_ON` edge from each reader to it, retires it when no node of a later release reads the table, and turns it in place into the node that later builds the table.
  A dormant node travels like any node: `catalog` and `run-controller` store it with an empty schedule name, and `catalog` moves the same `Node` to its schedule when a later release tags it.
- `catalog` also records code-version history behind that topology, on a separate consumer group of the same event: it reads the release's code-bundle document and topology artifact from S3 and writes a `NodeVersion` wherever the bundle's `content_hash` differs from the node's current recorded version, creating inactive a node the swap has not written yet.
  Nothing on the run path reads that history, and neither group waits for the other: the topology swap never waits on the code bundle, and the version group orders its `CURRENT` pointer by `promotion_seq`, whatever order the two groups run in.
- `catalog` records contract history on a third consumer group of the same event (`catalog-release-contracts`): it reads the release's contract bundle from S3, verified against the promotion's SHA-256, writes a `ContractVersion` and a `CONTRACT_PROMOTED` edge wherever a node's contract hash differs from its current one and moves its `CURRENT_CONTRACT` pointer, only while no newer promotion reached the node, then rewrites the tenant's live contracts folder in S3 for external catalogs, under a live-folder lease of its own that it does not take while a backup or a restore holds the tenant's lease.
  A node has a current contract only while it is live and its contract watermark is not below the live folder's, so a node the newest recorded promotion left out has none.
  Each `CONTRACT_PROMOTED` edge records the ontology the promotion's contracts were resolved against, and with `ONTOLOGY_BASE_URL` set the live folder's files and `GetNodeDataContract` publish each `continuo-ontology:` link as an absolute address.
  It waits for neither of the other two groups.
- The dedicated Flyway migration image artifact runs the `db/migration/<database>` trees sequentially for the seven Flyway-migrated component databases: `continuo_run_controller`, `continuo_execution`, `continuo_release`, `continuo_agent_chat`, `continuo_remediation`, `continuo_agent_remediation` and `continuo_dead_letter` (`db/migrate-all.sh` holds the list).
  `catalog` and `egress-proxy` keep no Postgres database.
  The image signs in as the migration login, which owns every continuo database; each Postgres-backed component signs in as its own login (`continuo_run_controller`, `continuo_execution_controller`, `continuo_release_controller`, `continuo_remediation`, `continuo_agent_remediation`, `continuo_agent_chat`, `continuo_dead_letter_controller`), which the image lets connect to its own database only and grants read and write on its tables, and it fails the deploy when a login is missing or holds any other right (see `docs/arch/04-component-ownership.md`, "Bootstrap Migration Image").
- Redis carries orchestration events between components.
  Every key lives under the prefix `continuo:`, and only the `streams-init` step creates streams and consumer groups.
  Redis requires authentication in all environments.
  In `REDIS_ACL_MODE=perComponent` (the chart's default `credentials.redis.mode`, and docker-compose) each component signs in as its own ACL login (`REDIS_USERNAME`, `continuo_<component>`; `streams-init` as `continuo_redis_migrate`) whose rule, generated from `pkg/streams/contract.yaml`, limits it to its own keys and commands, and every component refuses to start unless Redis refuses its login a key outside them; in `REDIS_ACL_MODE=shared` every component signs in with one password (see `docs/arch/04-component-ownership.md`, "Credential Convention"). docker-compose starts Redis from `compose/redis-users.acl`, where each login's password is `local-<login>` and the default user keeps the password `continuo` for the test suites and the e2e harness.
  The Go components that load Redis settings through `pkg/config` (agent-chat only when `REDIS_ADDR` is set) and topology-controller refuse to start without `REDIS_PASSWORD` (or `REDIS_PASSWORD_FILE`); ui signs in to its session store without a password when neither is set.
  Each new Redis connection signs in with the password read at that moment (see `docs/arch/04-component-ownership.md`, "Credential Convention").
- The controller components use local Postgres outbox and dedup tables to make messaging between components reliable; `catalog`, which keeps no Postgres, records its processed messages as markers in Neo4j.
- The repo ships two Helm charts: `deploy/continuo`, a self-contained OSS install chart, and `deploy/continuo-worker`, which installs the worker alone in a customer's cluster, connecting out to a control plane elsewhere (`components/worker.md`, "The chart of the worker alone").
  Both render the worker's objects from the library chart `continuo-lib`, which `deploy/continuo` carries unpacked in `charts/continuo-lib` and `deploy/continuo-worker` links to.
  A single `helm install` brings up every backend component plus, optionally, bundled quickstart datastores (Postgres, Redis, Neo4j, MinIO, Dex) with auto-generated, lookup-guarded passwords — or points at external datastores via `external*`/`existingSecret` values instead.
  Its db-init step idempotently creates the seven component databases and, with the bundled Postgres only, the dbt warehouse (`validation.warehouseDatabase`, default `continuo_dbt`, the one database no Flyway migration directory owns), which the migrate container hands to the warehouse login `continuo_warehouse`; with an external Postgres the warehouse, its logins and their Secrets are the company's, and `worker.secretRoles` maps each project to its own.
  Every chart-rendered workload runs hardened (non-root, dropped Linux capabilities, `seccompProfile: RuntimeDefault`, resource requests and limits) behind default-deny NetworkPolicies, with ingress class/annotations and storage class fully values-driven.
  Each `components` entry renders a Deployment (`replicas`, one when omitted; an explicit `0` keeps every resource and runs no pod), a Service exposing whichever of `httpPort` and `grpcPort` it sets (no Service when it sets neither), a ServiceAccount named after the component (with the entry's `serviceAccount.annotations` and the install's `imagePullSecrets`), and the RBAC it requests; `enabled: false` omits all of them.
  A published chart names every continuo image (each image of `scripts/release/continuo-images.txt`, and the validation runtime image of each supported engine at the default `validation.imageTag`) as `<image>:<tag>@sha256:…`, from the record `files/image-digests.yaml` that `release.yml` writes before it packages the chart (`scripts/release/pin-image-digests.sh`) and checks before it pushes it (`scripts/release/check-chart-digests.sh`); the helper `continuo.pinnedImage` appends a digest only to the tag it was recorded for and only with a registry, so a `global.imageTag` or `validation.imageTag` override, an empty `global.imageRegistry` (images side-loaded onto the nodes, which have no registry digest), and an install from a checkout, whose record is empty, name images by tag; the worker runs no image named by tag alone (`image_without_digest`), so such an install records the digests first (`pin-image-digests.sh`, as dev's deploy does) and names a `validation.imageTag` override with its digest.
  The chart also creates the Job ServiceAccount (`execution.jobServiceAccount`, default `continuo-job`, with its `annotations` and `imagePullSecrets`, else the install's), with no Role or RoleBinding and `automountServiceAccountToken: false`, and names it on the shared ConfigMap as `JOB_SERVICE_ACCOUNT`, which the worker reads: every Job pod, which the worker creates from its recipe, runs under it, mounts no token for the Kubernetes API, and runs every container under Kubernetes' Restricted settings.
  The chart can install the worker's admission policy, a cluster-wide ValidatingAdmissionPolicy and its binding named `<fullname>-worker-jobs.<namespace>`, so Kubernetes itself refuses a Job created in the release's namespace, by the worker or anyone else, that breaks the worker's rules; when the chart installs it, and which Jobs it leaves out, is in "Admission policy" in `components/worker.md`.
  Two Deployments roll with strategy `Recreate`, so the pod of the previous release stops before the new one starts, and every other one uses the default rolling update: `run-controller`, because two pods of different releases must not consume the task status group together, and `agent-remediation`, because the startup sweep of the fix rows that are in flight and have no remediation must see every row the old pod wrote (`scripts/install-test/assert-recreate.py` holds the chart to both).
  The chart hands each component its credentials as environment variables or, with `credentials.delivery: file`, as read-only files under `/var/run/secrets/continuo` named by `<VAR>_FILE`; `credentials.files` points a component at files a company's secret manager writes, placed by the entry's `podAnnotations` and volumes of any type.
  Its readiness and liveness probes follow the ports: an HTTP GET on `httpPort` (`readinessPath`, `livenessPath`, `probePath`, then `/health`), else a TCP connect to `grpcPort`, since no component registers the gRPC health component and the Go images carry no Python, else a Python process check, which only an image with Python passes.
  A configuration change reaches a running component through its pod template: every component's pod template carries `checksum/config`, the digest of the shared ConfigMap it reads through `envFrom`, and each component that reads a mounted chart ConfigMap only at startup also carries that ConfigMap's digest (`checksum/dbt-commands` on execution-controller, `checksum/project-repos` and `checksum/agent-remediation-files` on agent-remediation, `checksum/ci-auth` on ui), so `helm upgrade` rolls exactly the pods whose configuration changed.
  A component may mount several chart ConfigMaps, one entry each in the template's per-component list: agent-remediation mounts `<fullname>-project-repos` through its `project-repos` volume and `<fullname>-agent-remediation-files`, the install's own remediation files (`agentRemediation.files`), through its `remediation-files` volume at `/etc/continuo-remediation-files`.
  A `configMap` volume with an empty name mounts the chart ConfigMap of the volume's own name, else the component's first one, and each chart-managed ConfigMap adds its own digest; the `remediation-files` volume mounts the files' ConfigMap only while it is mounted at the folder agent-remediation reads them from, and the component's first one anywhere else.
  The ui re-reads its mounted `cancel-config.json` on every request, so that ConfigMap carries no digest.
  A volume pointed at an operator-owned ConfigMap is not hashed; an edit to it reaches the component after `kubectl rollout restart`.
  While `agentRemediation.files` is set, the render fails unless agent-remediation's `remediation-files` volume mounts the chart's ConfigMap of the files through an empty `configMap.name` (the form that carries the digest), with no `subPath`, at the folder its `AGENT_REMEDIATION_FILES_DIR` names, so the files never miss the pod and a changed file rolls it.
  On `v<major>.<minor>.<patch>` git tags the chart is published to `oci://ghcr.io/carolsimone/charts/continuo`, and the chart of the worker alone to `oci://ghcr.io/carolsimone/charts/continuo-worker` (chart `version` = the tag without `v`, `appVersion` = the tag, the same for both) after the published images are retagged from the release commit's `:<git-sha>` to the release tag and a kind-based install test (bundled + BYO modes) passes.
  The Hetzner install (dev) runs this same chart in BYO mode, pointing `external*`/`existingSecret` values at a manually-managed infrastructure stack (`Postgres`, `Redis`, `Neo4j`) provisioned from the private `continuo-infra` repo.
  It is deployed from that repository too: after the images of a push to `main` are published, the `deploy` job of `.github/workflows/deploy.yml` mints a token for the `continuo-infra` GitHub App, starts `continuo-infra`'s `deploy` workflow (`workflow_dispatch`, input `commit` = the pushed commit's sha), finds the run it started (created after the dispatch, titled `deploy <sha>`) and waits for it (`gh run watch --exit-status`, 45 minutes at most).
  That workflow holds dev's cluster access and values and runs the `helm upgrade` of the application chart with `global.imageTag` set to the commit; the continuo repository holds no credential for dev's host, and the job's result is the deploy's result.
  Local docker-compose runs the migrations as the superuser `continuo_svc` (password `continuo`) through one `migrations` service (the migrate image); `db/init-databases.sh` creates the eight databases and every component login and the warehouse login `continuo_warehouse`, each with the password `local-<login>`, and each component signs in to Postgres and Redis as its own login.
- The warehouse of the local stack and of the e2e suite is the database `continuo_dbt` of the compose Postgres.
  `WAREHOUSE_ENGINE=trino` or `WAREHOUSE_ENGINE=duckdb` before `scripts/setup.sh` sets the stack up on Trino over Iceberg (the compose service `seed-load-trino`) or on DuckDB over a DuckLake (its catalog is the database `e2e_lake` of the compose Postgres, its files are in MinIO) instead, and `scripts/lib/warehouse-engine.sh` writes the engine into `.env` for docker-compose and every later script, and for Trino, which has no login, the one address it is published on: the docker bridge's gateway, port 28080.
  There only the projects `tests/e2e/k8s/warehouse-projects` marks `every-engine` get warehouse Secrets, since the SQL of the others is Postgres's.
- In local development and e2e, the worker's Jobs run in a kind cluster that pulls every image a Job runs from a local registry, the container `continuo-registry` (`scripts/lib/registry.sh`) on the `kind` Docker network: the host pushes to `localhost:5001`, and each node's containerd sends `localhost:5001` to the container (`/etc/containerd/certs.d/localhost:5001/hosts.toml`; a node whose containerd reads no hosts folder by default, as containerd 2.1 does, gets the CRI plugin's `config_path` set to that folder and restarts containerd once).
  `tests/e2e/deploy-worker.sh` stops when `tests/e2e/.image-digests` names no image.
  The registry is published on the host at `127.0.0.1:5001`.
  `scripts/setup.sh` starts the registry empty and `tests/e2e/provision-k8s-test-env.sh` keeps it; both push the dbt project images, continuo's Job images (`continuo-dbt`, `s3-sidecar`, `continuo-worker`, whose image the stage steps and start-up checks of the worker's Jobs run, each under the name continuo publishes it at, `localhost:5001/ghcr.io/carolsimone/continuo-<name>:latest`, as the validation image is under its published name, where the chart `continuo-worker` names them) and the python fixture images (under a tag of their content), and record each image by tag and by digest, as the registry reports it, in `tests/e2e/.image-digests`.
  Both also write the digest of continuo's four Job images into the developer's `.env` (`S3_SIDECAR_IMAGE_BY_DIGEST`, `CONTINUO_DBT_IMAGE_BY_DIGEST`, `VALIDATION_IMAGE_BY_DIGEST`, `WORKER_IMAGE_BY_DIGEST`, by `registry_compose_env`), the keys `docker-compose.yml` names those images by.
  execution-controller names them in its recipes through `DOCKERHUB_USERNAME=localhost:5001` (the chart's `global.teamImagePrefix`) and `localhost:5001/…` image settings.
  The worker's Jobs pull an image only when the node lacks it (`IfNotPresent`), so both scripts pull every image they pushed onto each node again (`registry_pull_on_cluster`), and a Job runs the image the registry holds now.
  The worker of the tenant `default` runs in kind as a Deployment of its own image, which is loaded into the node with `kind load` (its Jobs run the registry's copy, by digest); the worker of the second tenant runs as the chart `continuo-worker` installs it, from the registry's copy, by digest; both reach execution-controller through the forward proxy `worker-proxy`, which tunnels their connections unopened.
  Both send the spans of their attempts to the docker-compose service `stub-otlp`, which plays the tenant's OpenTelemetry receiver and keeps what it got for the tests to read.
  execution-controller and `worker-proxy` run as docker-compose containers: each runs its production process as the container's main process, as every component of the e2e stack does, and a pod in kind reaches the proxy and MinIO at the Docker bridge's gateway (`DOCKER_BRIDGE_IP`).
- `topology-controller` parses each project's candidate dbt manifest or Python `odcs-bundle.json` (selected by that entry's `kind`; an entry of kind `ontology`, the install's company ontology, declares no node and is read only to fill in and check the contracts of the projects it declares, and only with the install's ontology switch on: an error of that check rejects the release `invalid_contract` naming the contract's node; each ODCS contract of a bundle is checked, and the contract of each dbt model, seed and snapshot is generated and checked, with the pinned `continuo-contracts` library, and every invalid one, a seed whose declared columns and CSV header differ among them, is named in one `invalid_contract` rejection), with the `compile-extras.json` the compile Job wrote beside a dbt manifest when there is one, keeps a dbt model or snapshot of the release's own dbt project that has an owner and no tag as a dormant node with an empty schedule (a dbt node with no owner, tagged `local_stub`, or of an installed dbt package and untagged is left out; a seed of the project with no tag takes the schedule `seed`), computes each dbt node's `content_hash` (its source, shared code, hashed config and compiled SQL; a python node's from the producer CI's source and shared parts and its own code projection), resolves cross-project dependencies through the relation each node writes, uploads each python node's validation spec — its declared read queries exactly as written, its output columns and config — to S3 (`tenants/<tenant>/candidate-sql/<release_id>/candidate_<unique_id>.json`; it writes no SQL for a dbt node, whose topology entry names instead its `manifest_unique_id` and `manifest_release_id`, so release-controller finds the node's compiled SQL where its project's compile Job stored it), and uploads one code-bundle contract document per release (`code-bundles/<release_id>/bundle.json`), one contract bundle per release (`tenants/default/topologies/<release_id>/contracts.json.gz`, the stored form and hash of every dbt and Python contract, written once) and one topology artifact per release (see "Topology Artifact" below; the contract bundle's `ontology` value is `null` with the ontology switch off and otherwise names the ontology the release used and lists its warning and information findings), which also holds one `unknown-external` node for each table a node reads and no node builds (such a node has no validation spec and no code-bundle entry), then emits `release.parsed:v1` carrying the artifact's URI and SHA-256, the bundle's `code_bundle_uri`, the contract bundle's URI and SHA-256, the `continuo-contracts` version, the milliseconds of the parse and of its contract stages and the contract count by family.
  An S3 upload failure — of a python node's validation spec, the code bundle, the contract bundle or the topology artifact — is fatal for that candidate load: a connection error or 5xx pauses the consumer and retries, any other upload error publishes a `failed` result of kind `internal`.
  It does not orchestrate execution.
- `agent-chat` serves gRPC `AgentChat` (bidirectional streaming, port 50053) and health (port 8091).
  It is cluster-internal; browsers reach it only through `ui`'s `/ws/chat` WebSocket relay.
  It runs an LLM tool-use loop against an operator-configured provider (Anthropic, OpenAI, or any OpenAI-compatible endpoint) over HTTPS.
  Tools are derived from the bundled `continuo` CLI self-description and executed by spawning that binary via direct argv exec (no shell).
  The CLI subprocess reaches `run-controller`, `catalog`, `dead-letter-controller` and `release-controller` exclusively through their public gRPC interfaces (ports 50051, 50052, 50055 and 50056); agent-chat never imports or connects to any component internals.
  Mutating tools are gated behind a human confirmation step before execution.
  Conversations are persisted in the `continuo_agent_chat` Postgres database and optionally archived to S3.
  Chat uses no Redis Streams; when `REDIS_ADDR` is set, agent-chat holds a single Redis connection used only for a shared per-user rate limiter (global across replicas).
  Per-instance load is also bounded by a concurrent-session cap.
- `dead-letter-controller` consumes `consumer.dead_letter:v1` and `outbox.dead_letter:v1` (one consumer group each) and stores every entry in `continuo_dead_letter` (`dead_letters`), deduplicated by a key built from the source message.
  It serves gRPC `DeadLetterService` (`ListDeadLetters`, `GetDeadLetter`, `RedriveDeadLetters`, port 50055), which the `continuo dlq` commands call; `agent-chat` reaches it only through that CLI subprocess (`CONTINUO_DEAD_LETTER_ADDR`).
  A redrive republishes the stored fields through the component's own outbox (`dead_letter_outbox`) to the stream that failed, addressed to the consumer group that failed.
  A dead letter stays redrivable for 30 days after its original message was produced, while the streams contract still declares its stream, does not retire it and, for a consumer dead letter, still has its group read it; an hourly expirer deletes it after the 30 days.
  The component's two dead-letter consumers run without dead-lettering, so a store failure leaves the entry pending instead of dead-lettering onto its own stream.
  Its `streams-init` command creates every stream and consumer group of the release.
  It also runs the stream trim loop, the only thing that bounds Redis stream length: every 5 minutes, under a Postgres advisory lock, it trims each contract stream up to the oldest entry any of the stream's contract consumer groups still needs, stores entries older than the 72-hour retention cap that a lagging group still needs as `trimmed` dead letters (`quarantine` source) before trimming them, and deletes the Redis keys of the contract's retired streams.
  Details in `docs/arch/components/dead-letter-controller.md`.
- `release-controller` serves, besides its internal HTTP API on 8088, the read-only gRPC `release.v1.ReleaseQuery` (`GetReleaseNotices` and `GetReleaseWarnings`, port 50056): a candidate release's seed reload notices and its release check warnings, which the `continuo release notices` and `continuo release warnings` commands read, and on the same port `release.v1.FailedLogErasure`, which the `continuo erase` command calls; `agent-chat` reaches it only through that CLI subprocess (`CONTINUO_RELEASE_CONTROLLER_ADDR`), and the chart's NetworkPolicy admits agent-chat alone to the port.
  It accepts the release kind `ontology` for one project of the install, only while `ONTOLOGY_ENABLED` is `true`: such a release has no compile leg and no node, and the ontology project's production pointer rides in the manifest set of every other release.
- A seed's full refresh (a load of a seed set to `+full_refresh: true`, a load that changes the columns of a seed that leaves it unset, or an operator's full refresh whatever the setting, which overrides a `+full_refresh: false` for its run) creates the seed's table again, on Postgres and DuckDB by dropping it and on Trino with continuo-dbt's seed load macro, which replaces it in one commit, and rebuilds, in the same run, the continuo views and materialized views below the seed; a plain load keeps the table on every warehouse; `run-controller` plans it with `pkg/seedreload` from the warehouse family `WAREHOUSE_ENGINE` names, and on every warehouse the seed's pod stops the load before dbt runs when an object continuo does not rebuild reads the seed and no operator acknowledged it, an acknowledged object being gone after the load (Postgres's cascade drops it, and on Trino and DuckDB execution-controller drops it once the load has succeeded).
  `release-controller` predicts each such reload on the release as a notice, with the same package.
  Details in `docs/arch/components/run-controller.md`, "Seed reloads".
- `egress-proxy` is a forward proxy with no storage and no Redis.
  It admits a `CONNECT` tunnel or an absolute-form plain-HTTP request only to a host name and port on its allowlist, resolves the name once, refuses loopback, unspecified, link-local and cloud-metadata addresses always and private ones unless the entry allows them, and connects only to the addresses it checked.
  The docker-compose stack and the Helm chart route `agent-chat` and `agent-remediation` through it with `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY`.
  The chart renders the allowlist from `llm.*`, `GITHUB_BASE_URL`, `s3.endpointUrl` and `egress.*`, and deploys the proxy and sets the variables only while that allowlist is not empty (an install whose every destination is an IP address has none: those addresses are direct destinations).
  With `networkPolicy.enabled` the chart adds egress NetworkPolicies: the agents may reach cluster DNS, the pods of the release namespace, the other-namespace in-cluster addresses they are given (one namespace and port per address), an external Postgres or Redis on its configured port, and direct destinations (`egress.directDestinations` and every IP address they are given); the proxy may reach public addresses on its allowlisted ports and private ones only on the ports of entries that allow them; only the two agents may connect to its proxy port.
  With `networkPolicy.enabled` the chart also adds the Job network policy: the pods of the worker's Jobs and check Jobs may reach only cluster DNS, the worker's file port and telemetry port, the bundled Postgres and `networkPolicy.jobs.destinations`, never the Kubernetes API server or a cloud metadata address, and the worker's network policy check proves the cluster enforces it (`deploy/JOB-NETWORK.md`).
  See `docs/arch/components/egress-proxy.md`.
- `ui` relays browser chat over the `/ws/chat` WebSocket (operator-only, feature-flagged by `CHAT_BRIDGE_ENABLED`) onto a bidirectional gRPC `AgentChat.Chat` stream to `agent-chat`, forwarding the authenticated user identity.
  The browser-to-ui leg is WebSocket (JSON frames); the ui-to-agent-chat leg is gRPC bidi streaming.
- Topology enters production exclusively through releases: a deploy pipeline calls `ui`'s public `POST /api/v1/releases`, `ui` forwards the submission to `release-controller`'s `POST /releases`, and `release-controller` emits `release.requested:v1`, `topology-controller` parses each candidate dbt manifest or Python bundle, uploads each python node's validation spec to S3, builds and uploads one code-bundle document per release, writes the release's topology artifact, and publishes `release.parsed:v1` with the artifact's `topology_uri` and `topology_sha256` and a `code_bundle_uri` (no node list); `release-controller` derives each node's candidate artifact URI, a python node's spec key from the release id, unique id and node type and a dbt node's compiled SQL key from its project, `manifest_release_id` and `manifest_unique_id`; after validation `release-controller` takes the next `promotion_seq`, points the live release at the release's topology artifact and promotes via `release.promoted:v1`, carrying the artifact reference, the release's `code_bundle_uri`, a `bootstrap` flag and a `rebaseline` flag (a bootstrap release that re-baselines fingerprints: `run-controller` records every live seed as loaded at the release's hash instead of reloading it).
  Python validation specs and code-bundle documents are both retained for 30 days by native S3 lifecycle rules on their respective `tenants/<tenant>/candidate-sql/` and `code-bundles/` prefixes.
  `release-controller`'s retention job also deletes the `tenants/<tenant>/candidate-sql/<release_id>/` and `code-bundles/<release_id>/` prefixes when pruning expired releases, ahead of the lifecycle backstop.
  It also deletes the topology artifact (`tenants/default/topologies/<release_id>/topology.json.gz`) of every pruned run that was never promoted; a promoted release keeps its artifact.
- `ui` is read-only apart from the endpoints that start and cancel runs (`StartRun`, `StartRerun`, `StartRebase`, `StartSingleNodeRun`, `CancelRun`) and the cron edits (`UpsertSchedule`, `DeleteSchedule`), which it issues as gRPC calls to `run-controller` (the four that start a run carry a request id the browser mints, one per user action; a cron edit carries the version it read instead), and the release writes it forwards to `release-controller` over HTTP (`POST /releases` for a release submission, `POST /releases/{id}/retry-remediation`).
  It is the system's only HTTP edge: public ingress terminates at `ui` alone, and every other component is cluster-internal.
  It authenticates browser users via OIDC (OpenID Connect) and CD pipelines via bearer tokens (a GitHub Actions OIDC token verified against the configured CI issuer and mapped to the projects its repository is bound to; see `docs/arch/components/ui.md`); its only Redis use is the `continuo:uisession:` login-session keyspace (plain keys in `AUTH_MODE=oidc`) — it produces and consumes no Redis Streams.
- `run.cancelled:v1` is published by `run-controller` via the outbox processor and consumed by `execution-controller` (group `execution-controller-run-cancelled`).
  The payload carries `run_id`, `cancelled_by` — the user who cancelled the run, or the `system` sentinel for a platform-initiated cancel (`run-controller`'s startup cancel of a run whose tasks it did not plan) — `reason`, and `attempts`: empty on the cancel's first send, and on each re-send from `run-controller`'s attempt reconcile the attempts it asked to stop that have not answered.
  `execution-controller` fences the run in its `cancelled_runs` table, which every gate that starts work reads, stops every attempt of the run (a row with no Job ends at once; a Job is deleted), and reports each attempt `stopped` once no pod of it can run again; `run-controller` keeps the run `cancelling`, holding its schedule, until the last such report ends it `cancelled`.
  Fences are swept after the 30-day replay horizon, counted from the latest cancel.

## Topology Artifact

The resolved candidate topology of a release is one immutable object in S3, not a Redis payload.
Events carry its URI and SHA-256.

| Property | Value |
|---|---|
| Key | `tenants/default/topologies/<release_id>/topology.json.gz` in the configured bucket |
| Document | `{"schema_version": 1, "tenant_id": "default", "release_id": "<id>", "nodes": [...]}` |
| Node fields | `unique_id`, `schema_name`, `table_name`, `resolved_relation_id`, `project_name`, `node_type`, `test_count`, `content_hash`, `image_tag`, `image_digest` (the digest of the image `image_tag` names, when the release named one; omitted when empty), `original_file_path`, `upstream_unique_ids` (always a list), `schedule`, `secret_ref` (omitted when empty), `timeout_seconds` (the node's declared task timeout in seconds; omitted when the node declares none), `memory_bytes` and `cpu_millicores` (the memory, in bytes, and the CPU, in thousandths of a core, the node asks for its Jobs; each omitted when it asks for none), `relation_name` (the relation the node's build writes, in its declared spelling, when it differs from `table_name`: an alias, or a versioned model's `<name>_v<version>`; omitted otherwise) and `seed_columns_hash` (a dbt seed's column fingerprint, `"sha256:"` and the SHA-256 of the canonical JSON of its CSV header and column types; omitted when its project's compile wrote no extras for it, and on every other node), `materialized` (a dbt node's resolved `config.materialized`, such as `seed`, `view`, `materialized_view`, `table`, `incremental`, `snapshot` or `ephemeral`; omitted when the node has none, a Python node included), `mode_type` (how a Python node writes its table, a value of the vocabulary `mode_type`: `replace`, `append` or `upsert`; omitted on every other node), `full_refresh` (a dbt seed's `+full_refresh` config when it is a boolean, `true` or `false`; omitted when the seed leaves it unset and on every other node) and `seed_columns` (a dbt seed's CSV header in file order, each column `{"name", "type"}` with the type from its `column_types`, `""` where dbt infers it; omitted when its project's compile wrote no header for it, and on every other node), `manifest_unique_id` (a dbt node's unique_id in its project's dbt manifest, such as `model.shop.orders`; a dbt test's equals its `unique_id`; omitted on every other node) and `manifest_release_id` (the release whose compile Job wrote the manifest the node was read from: the release itself for its own project, an earlier release for a project read from production; taken from the manifest's S3 key; omitted on every other node). `run-controller` stores `materialized`, `mode_type` and `full_refresh` with each node, and `release-controller` reads `materialized`, `full_refresh` and `seed_columns` for its seed reload notices. dbt-test nodes are included. A versioned dbt model is one node per version, with `table_name` `<name>.v<version>`. `relation_name` and `seed_columns_hash` are outside the topology artifact's read set. |
| Unknown-external nodes | One node of `node_type` `unknown-external` (runtime `external`: nothing in continuo builds it) for each table that a node reads and no node builds. Its `unique_id` and `resolved_relation_id` are `<schema>.<table>`, lower-case; its `schema_name` and `table_name` are that schema and table, lower-case; `project_name`, `schedule`, `content_hash`, `image_tag` and `original_file_path` are empty, `test_count` is 0 and `upstream_unique_ids` is empty. Each node that reads the table lists its `unique_id` in its own `upstream_unique_ids`. A table the release builds under its declared or its resolved name, a system relation of the install's warehouse engine, a function, a reference to a CTE that is in scope where the name is used (an unqualified name of a CTE defined earlier in the same `WITH` list, or in a `WITH` clause of the query or of a query that contains it, any CTE of a `WITH RECURSIVE` list counting as defined), and a table only a dbt test reads never produce one; an unqualified name that matches a CTE only outside its scope is an unqualified table, which fails the release `unqualified_reference`. The table a dormant node writes is built, so it never produces one, while the table of a dbt node left out for having no owner does. |
| Dormant nodes | A dbt model or snapshot that has an owner and no tag is a node like any other with an empty `schedule`: it keeps its project, `content_hash`, `image_tag`, `original_file_path`, `manifest_unique_id`, `manifest_release_id` and code-bundle entry. "Dormant" is never stored: `model.IsDormant` (Go, `pkg/domain/model`) and `is_dormant` (`topology-controller/domain/dormant.py`) decide it from a node whose type a release builds (runtime `dbt` or `python`, other than `dbt-test`) and whose `schedule` is empty, and the shared fixture `pkg/domain/model/testdata/dormant_cases.json` (copied to `topology-controller/tests/fixtures/`) pins the two to each other. A python node always has a schedule, since its contract requires one, and a seed with no tag takes the schedule `seed`. |
| Canonical JSON | Nodes sorted by `unique_id`; object keys sorted; each node's upstreams sorted; `secret_ref`, `image_digest`, `relation_name`, `seed_columns_hash`, `materialized` and `mode_type` omitted when empty, `seed_columns` when it holds no column, `full_refresh` when unset, `manifest_unique_id` and `manifest_release_id` when empty and `timeout_seconds`, `memory_bytes` and `cpu_millicores` when not above 0; compact separators; UTF-8 without escaping; no trailing newline |
| Compression | gzip with header mtime 0 and no file name, so equal documents produce equal bytes |
| Checksum | SHA-256 of the stored (gzipped) bytes, lowercase hex |

The Go writer (`pkg/topologyartifact`) and the Python writer (`topology-controller/service/topology_artifact.py`) render the same shared fixture byte for byte.

`topology-controller` writes the artifact on every candidate resolve, after the python validation specs, the code bundle and the contract bundle and before it announces the result; it joins each node's `image_tag` from the `image_tags` map on `release.requested:v1`, and its `image_digest` from the `image_digests` map when the map names the node's project.
`release-controller` also writes an artifact itself for the `announce-topology` command.
A redelivered `release.requested:v1` rewrites identical bytes under the same key.

`release-controller` reads the artifact through a verifying, caching store: it fetches the object, compares the SHA-256 with the reference recorded on the run, then gunzips and decodes it.
The decoded topology is cached per release, which is safe because an artifact never changes.
The run row stores only the reference (`candidate_topology_uri`, `candidate_topology_sha256`, `candidate_node_count`), never the nodes.

Promotion reuses the artifact: the live release stores the promoted release's reference (`topology_uri`, `topology_sha256`, `node_count`) and `promotion_seq`, and `release.promoted:v1` carries that same reference.
`catalog` and `run-controller` each read it through a verifying store of their own (`TopologyArtifactReader`) that keeps the 8 most recently read documents; catalog's serves its topology and versions consumer groups from one fetch.
No component copies the nodes into Redis or stores the document in a database column; `run-controller` writes each promoted release's nodes and edges as rows of its own tables.

Retention: `release-controller`'s prune deletes the artifact of a run that was never promoted together with its `tenants/<tenant>/candidate-sql/` and `code-bundles/` prefixes.
A promoted release keeps its artifact.

## Topology Versioning

### Promotion Seq

`release-controller` numbers every announcement of a topology with a `promotion_seq`: a strictly increasing `BIGINT` taken from its single-row `promotion_sequence` table in the transaction that records the announcement.
A candidate's promotion takes one, and so does each re-announcement of the live release and each `announce-topology` command, so a seq identifies one announcement and is never reused.
`release.promoted:v1` carries it.

Every consumer keeps the highest seq it applied and ignores a lower one.
In `catalog` the live seq is committed in the same Neo4j transaction as the topology swap it numbers, on:

- The tenant's `:Meta {key:'current_release'}` Neo4j node — `release_id`, `promotion_seq` and `updated_at` of the live topology; the swap write-locks it and compares seqs under that lock.
- Each `Node` of the release in Neo4j (`image_tag`, `node_type`, `release_id` properties).

`run-controller` records the `promotion_seq` its live release was applied under (`live_release`), from `release.promoted:v1`, and moves that pointer only to a higher one.
The schedule names a tenant has are the schedule tags of that live release's models, so a promotion changes them in the same transaction that moves the pointer.

`run-controller` stamps each run with the release it runs on and that release's `promotion_seq` (`runs.release_id`, `runs.promotion_seq`).
The gRPC drift fields carry these seqs: `GetScheduleGraph`'s `promotion_seq` and `latest_promotion_seq` from `run-controller`'s live release, and `run_promotion_seq` from the run (`GetRunGraph`, `ListActiveRunDrifts`); the UI's drift badge `source N releases behind latest` (`source 1 release behind latest` when N is 1) shows the difference between the live seq and the one a run was created under.

### Run Isolation (Lazy Switch)

A run reads only the release it was stamped with at creation.
When a newer `release.promoted:v1` is applied mid-run:

1. `run-controller`'s promotion transaction stores the new release's nodes and edges as rows of their own (`topology_releases`, `topology_nodes`, `topology_edges`, keyed by `release_id`) and moves `live_release` to it; the rows of the in-flight run's release are not touched.
2. The in-flight run keeps its `runs.release_id` and `promotion_seq` — they are **not** updated.
3. Every attempt the in-flight run dispatches later — attempt 0 of a task on the success of its last upstream, the next attempt of a retried task, or an attempt sent again by the attempt reconcile — reads its node, `image_tag`, `image_digest` and timeout included, from the run's own release (`TaskGraph.ReadyCandidates`, `TaskGraph.Node` and `AttemptRepository.LockQuestion` are keyed by the run's `release_id`), not from the live one.
4. The next run created reads the new live release.

This guarantees that every K8s Pod in a run uses the exact image of the release the run was started on: its digest when the release named one, else its tag.

### Content-Addressed Image Tags

Image tags reach the topology through the release path.
Each team's CI sends its own project's image tag in the single-project submission (`POST /api/v1/releases` on `ui`, forwarded as `POST /releases` to `release-controller`); `release-controller` records it and, when the release activates, assembles the full per-project tag map from the changed project's tag plus every other project's production pointer.
`topology-controller` joins each node's `image_tag` from the `image_tags` map on `release.requested:v1` into the topology artifact.
The promoted artifact therefore carries the tags: `run-controller` stores each node's tag in `topology_nodes`, from which every `task.dispatch:v1` dispatch takes it, and catalog stamps them onto every `:Node` of the release.

`execution-controller` reads `image_tag` from the `task.dispatch:v1` payload and refuses an attempt whose tag is empty: it records the attempt failed as `invalid` / `malformed_dispatch` without creating a Job, and `run-controller` does not retry it.
There is no fallback to `"latest"`.

### Images by digest

A project's CI sends its image's digest with the release, beside the tag (`image_digest`, `sha256:` followed by 64 lowercase hex digits; `release-controller` answers any other value with HTTP 400).
`release-controller` answers a release of a `dbt` or `python` project without one with HTTP 400 naming the project (`release.Image.RequireDigest`), and a fix's release check without one the same way, so every release check it accepts names its changed project's image by digest; a release of kind `ontology` runs no Job and needs none.
A stored release check or production pointer may still hold a tag alone, with no digest.
The digest travels wherever the tag does, and the two always travel together: `release-controller` holds each project's image as one value (`release.Image{Tag, Digest}`) on the release check (`image_tags`, `image_digests`), on the production pointer and in the set it assembles at activation; a fix's release check that assembles the rejected release's project from that release's candidate takes its image whole, so production's digest never names the candidate's tag.
`release.requested:v1` carries `image_digests`, and `topology-controller` joins each project's digest onto its nodes as `image_digest` in the artifact, a key it leaves out when empty (so a release without digests writes the same bytes as before).
`run-controller` stores it in `topology_nodes.image_digest` and every `task.dispatch:v1` of the node carries it.
`execution-controller` then names the image by digest: a dbt project's `<DOCKERHUB_USERNAME>/<project>@sha256:…` in tasks, compiles, seed builds and empty runs, and a Python node's repository of its `image_tag` reference with `@sha256:…`.
A node without a digest (one of a stored release that names none) runs its image by tag.
A dispatch whose `image_digest` is not a digest is refused as `invalid` / `malformed_dispatch`, before any Job.

The dispatch also carries the node's `content_hash` in the run's release.
A python node's pod, in the Job the tenant's worker creates, receives it as `CONTENT_HASH`, and the python harness hashes the contract, script, imports and assets baked into the image and refuses to run on a mismatch, naming `image_contract_mismatch` in its result block, which the worker's exit record carries.
`execution-controller` reports the attempt failed as `invalid` / `image_contract_mismatch`, and `run-controller` does not retry it: the image is not the code the release promoted.
