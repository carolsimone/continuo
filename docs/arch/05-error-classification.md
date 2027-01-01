# Error Classification
One sentence per line, so git merges edits to different sentences.

> **Status:** load-bearing — describes the contract by which components
> distinguish permanent (non-retryable), infrastructure (a dependency is
> unreachable) and transient failures, and what a stream consumer does with a
> message in each case.

## `pkg/events.ErrPermanent`

Single sentinel `var ErrPermanent = errors.New("permanent: retry will not help")`
in `pkg/events/errors.go`.
Handlers wrap it via
`fmt.Errorf("%w: <reason>", events.ErrPermanent)` when input is
deterministically bad — validation failures, structurally corrupt data,
schema mismatches.
Consumers and outbox processors recognise it via
`errors.Is`.

The wrap chain is preserved through `errors.Join` (verified by
`pkg/events/errors_test.go::TestErrPermanent_RecognisedInsideJoinedError`),
so handlers can aggregate a transient I/O error with a permanent
validation error and the recogniser still classifies the result as
permanent.

## Who emits it

| Site | When | Wrapping idiom |
|---|---|---|
| `execution-controller/adapters/recipes/task.go` (`dbtTaskPod`, `pythonTaskPod`; `compile.go` and `leg.go` for a compile's and a seed build's) | `image_tag` missing from the params a recipe is built from (the dispatch handler refuses such a task's dispatch first, as `malformed_dispatch`) | `fmt.Errorf("%w: image_tag missing from job params for project %s", events.ErrPermanent, params.ProjectName)` — the dispatcher fails the attempt `malformed_dispatch`, or the leg's node |
| `execution-controller/adapters/recipes/task.go` (`checkedTaskParams`, called by `Builder.TaskRecipe`) | a node type the vocabulary does not declare (`deploy.ErrInvalidNodeType`), or a dispatch without a positive timeout (`deploy.ErrMalformedDispatch`) | `fmt.Errorf("%w: %w: %w", events.ErrPermanent, deploy.ErrInvalidNodeType, err)` and `errors.Join(deploy.ErrMalformedDispatch, events.ErrPermanent)` — the dispatcher fails the attempt with the matching failure reason (`invalid_node_type`, `malformed_dispatch`) |
| `execution-controller/adapters/redis/validation_requested_parser.go` (`ParseValidationRequested`) and `seed_build_requested_parser.go` (`ParseSeedBuildRequested`) | an entry that is malformed (a missing field, an empty node list, an unexpected mode) or that lists a node or seed of type `unknown-external`, a table no node builds | every parse error of these two parsers is wrapped by the binding with `events.ErrPermanent` — dead-lettered |
| `execution-controller/adapters/redis/table_check_requested_parser.go` (`ParseTableCheckRequested`) | a `table.check.requested:v1` entry with no envelope or tenant (`legRequestBody`), a payload that is not JSON, no `release_id`, no project, a project with no name or no table, a table with no schema or name, or an `outbox_entry_id` that is not a UUID | the binding wraps every parse error with `events.ErrPermanent` — dead-lettered, and no `deployments` row is written |
| `execution-controller/adapters/recipes/leg.go` (`tableCheckPod`) | a table check row that names no table | `fmt.Errorf("%w: the table check of project %s names no table", events.ErrPermanent, p.ProjectName)` — the dispatcher fails the row before any Job (`FailLegBeforeStart`) and settles the table check |
| `execution-controller/adapters/commandcfg/resolver.go` (`Resolver.NodeCommand`) | a command asked for a node of type `unknown-external`, which no operation runs | `fmt.Errorf("%w: %w: node type %q has no command", events.ErrPermanent, deploy.ErrInvalidNodeType, nt)` — the dispatcher fails the attempt `invalid_node_type` |
| `execution-controller/adapters/redis/run_cancelled_parser.go` (`ParseRunCancelled`) | a `run.cancelled:v1` entry `pkg/events.DecodeRunCancelled` refuses: no envelope, an envelope that names no tenant (the `stopped` reports it answers with are published under it), another `schema_version`, a `run_id` that is not a UUID, or a named attempt without a UUID `task_id`, a non-negative `attempt` or a `job_name` | `fmt.Errorf("%w: decode run cancel …", pkgevents.ErrPermanent, …)` — dead-lettered |
| `execution-controller/adapters/redis/task_dispatch_parser.go` (`ParseTaskDispatch`) | a `task.dispatch:v1` entry whose attempt cannot be named or whose reports could not be published: no envelope, an envelope that names no tenant (every report of the attempt is published under it), another `schema_version`, a `run_id` or `task_id` that is not a UUID, a missing or negative `attempt` (`pkg/events.DecodeTaskDispatch`) | `fmt.Errorf("%w: decode task dispatch …", pkgevents.ErrPermanent, …)` — dead-lettered; every other field is judged by the handler, which records an attempt that cannot run as failed rather than dead-lettering it |
| `run-controller/adapters/redis/*_binding.go` and `catalog/adapters/redis/*_parser.go` / `*_binding.go` (each parser/binding) | per-stream parser returns a parse/validation failure (malformed payload, missing required field, bad UUID, unknown enum value, cross-field rule violation); in catalog also a message without a tenant: a `release.promoted:v1` envelope with no `tenant_id` (`ParseReleasePromoted`), a `heal.triggered:v1` entry that does not decode or whose envelope names no `tenant_id` (`ParseHealTriggered`), or a `fix.pr_opened:v1` or `fix.pr_closed:v1` entry with no `tenant_id` field (`tenantField`, before the payload is decoded), each refused before the handler runs so nothing is written under no tenant | the parser returns `fmt.Errorf("%w: <reason>", events.ErrPermanent, …)` and the binding propagates it (logs ERROR + returns the error) so the consumer writes the message as a dead letter and then acknowledges it |
| `run-controller/adapters/publisher/outbox_publisher.go` (`Render`) | a `task.dispatch:v1` row whose payload does not decode as `pkg/events.TaskDispatch`, or a `run.cancelled:v1` row whose payload does not decode as `pkg/events.RunCancelled`, or either names no tenant in its stored payload (`pkg/outbox.UnwrapTenant`), or either cannot be rendered under the envelope; for every other row, the generic `json.Unmarshal(entry.Payload, &fields)` into a `map[string]interface{}` fails on malformed JSON — no unknown-event_type detection | `fmt.Errorf("%w: unmarshal %s: %v", pkgevents.ErrPermanent, streams.TaskDispatchV1, err)`, `fmt.Errorf("%w: unmarshal payload for stream %s: %v", pkgevents.ErrPermanent, entry.StreamName, err)` |
| `execution-controller` outbox publisher (`adapters/publisher/outbox_publisher.go`, `Publish`) | decode a typed event out of `entry.Payload` per `event_type`; a `json.Unmarshal` failure against a *known* `event_type`, or a `task_status_report` or `max_job_size_told` row that names no tenant in its stored payload, is deterministic — the row can never succeed no matter how many times it is retried | `fmt.Errorf("%w: unmarshal <event>: %v", events.ErrPermanent, err)` |
| `execution-controller` outbox publisher (`adapters/publisher/outbox_publisher.go`, `Publish`) | the type-switch's `default:` case — an `event_type` the publisher does not recognise — is **not** wrapped in `ErrPermanent`. During a rolling deployment an old replica can dequeue a row for an `event_type` only a newer (already-deployed) replica knows how to publish; treating it as permanent would dead-letter a row that a peer replica can handle moments later. The row is retried through its normal backoff budget instead | `fmt.Errorf("<component> publisher: unknown event_type %q (retryable — a newer replica may handle it during a rolling upgrade)", entry.EventType)` |
| All 6 outbox publishers' `Publish`, dead-letter branch | `pkgoutbox.DeadLetterValues` fails to decode a dead-letter row's own JSON payload — the publisher's own construction, so a decode failure is a bug, not an infra blip | `fmt.Errorf("%w: dead-letter values: %v", events.ErrPermanent, err)` |
| `release-controller/adapters/redis/*_binding.go` (`release_parsed`, `validation_result`, `seed_build_completed`, `compile_completed`, `table_check_completed`, `max_job_size_told`), `remediation/adapters/redis/release_rejected_binding.go` (`release.rejected:v1`), `remediation/adapters/redis/round_requested_binding.go` (`round.requested:v1`), `agent-remediation/adapters/redis/heal_triggered_binding.go` (`heal.triggered:v1`) | the message has no `payload` field, its payload or envelope does not decode, an enveloped entry names no tenant (`round.requested:v1`, `worker.max_job_size.told:v1`), or (`validation.result:v1`) its `kind` is unknown | `fmt.Errorf("%w: <stream> decode: %v", events.ErrPermanent, err)` — the consumer dead-letters the message |
| `topology-controller/adapters/redis/release_requested_binding.py` (`parse_release_requested`) | a `release.requested:v1` payload that is missing, not UTF-8, not JSON, not an object, or whose `release_id` or `manifest_keys` entries have the wrong shape | `raise PermanentMessageError(...)` (declared in `topology-controller/service/errors.py`), the Python counterpart of `ErrPermanent` |
| `release-controller` handlers that load a run's topology artifact after intake (changed-set diff, per-node validation results, seed build, promotion) | `permanentOnCorruptTopology` (`release-controller/adapters/redis/topology_errors.go`): the artifact fails its checksum, decode or size check although intake already verified it | `fmt.Errorf("%w: %w", events.ErrPermanent, err)` — the consumer dead-letters the message; every other load error (an unreachable store) is returned unchanged |
| `run-controller` `ParseTaskStatusReport` (`run-controller/adapters/redis/task_status_report_parser.go`) | a `task.status.updated:v1` entry `pkg/events.DecodeTaskStatusReport` refuses, or an envelope without a `tenant_id`: no envelope, another `schema_version`, a `run_id` or `task_id` that is not a UUID, a missing or negative `attempt`, an unknown `status`, a failed report without a declared `failure_reason` or whose `failure_class` is not that reason's class, or another report that names a failure | `fmt.Errorf("%w: decode task status report …", pkgevents.ErrPermanent, …)` — dead-lettered |
| `run-controller` `NewTaskStatusReportBinding` (`run-controller/adapters/redis/task_status_report_binding.go`, `permanentWhenNeverValid`) | a `task.status.updated:v1` report names a run `run-controller` never created under the tenant of the report's envelope (the run's lock returns `postgres.ErrNotFound`, which a run of another tenant returns too), a task the run it names does not hold (`run.ErrTaskNotHeld`, which covers a task another run holds) or an attempt the task has no row of (`run.ErrAttemptNotIssued`), or is a `stopped` report of an open attempt `run-controller` never asked to stop (`run.ErrStopNotRequested`: not the current attempt of a `stopping` task). A run's row and tasks are stored, under the run's tenant, in the transaction that creates it, each attempt's row in the transaction that dispatches it, and each stop request in the transaction that cancels the run, so no redelivery can ever make the report valid | `fmt.Errorf("%w: %w", pkgevents.ErrPermanent, err)` — the consumer dead-letters the message at once, on its first delivery |
| `catalog` `ReleasePromotedContractsHandler` (`service/handlers`) | the contract bundle a `release.promoted:v1` names is refused by the reader (`ports.ErrContractBundleInvalid`: a URI that names no object, an object over 64 MiB, a checksum mismatch, a document that does not decode, an unsupported `schema_version`, no `tenant_id`, a contract with an empty hash or a document id other than its key), or belongs to another tenant or another release than the event | `fmt.Errorf("%w: contract bundle %s: ...", events.ErrPermanent, uri, ...)`, logged at Error — the consumer dead-letters the message; a missing object (`ports.ErrContractBundleNotFound`) or an unreachable store is returned unchanged and retried |
| `catalog` `ReleasePromotedHandler` and `ReleasePromotedVersionsHandler` (`service/handlers`) | the topology artifact a `release.promoted:v1` names fails its checksum, decode or size check (`ports.ErrTopologyArtifactCorrupt`), or belongs to a different release than the event; the versions handler also dead-letters a code bundle that is malformed or disagrees with the artifact | `fmt.Errorf("%w: topology artifact %s: %v", events.ErrPermanent, uri, err)` — the consumer dead-letters the message; a missing object (`ports.ErrTopologyArtifactNotFound`) or an unreachable store is returned unchanged and retried |
| `run-controller` `ReleasePromotedHandler` (`service/handlers`) | the topology artifact a `release.promoted:v1` names fails its checksum, decode or size check, is addressed by a URI that is not an object reference (`ports.ErrTopologyArtifactCorrupt`), or belongs to a different release than the event; a release whose nodes share a `node_key` (`topology.ErrDuplicateNodeKey`); a stored release announced with another checksum (`repository.ErrReleaseChecksumConflict`) | `fmt.Errorf("%w: release %s: %w", events.ErrPermanent, releaseID, err)` — the consumer dead-letters the message; a missing object (`ports.ErrTopologyArtifactNotFound`) is returned unchanged and retried, and an unreachable store pauses the consumer |
| `release-controller` outbox publisher (`adapters/redis/outbox_publisher.go`, `Render`) | a `release.promoted:v1` row whose stored payload does not decode — the row is release-controller's own construction, so a decode failure is a bug, not an infra blip | `fmt.Errorf("%w: release.promoted payload: %v", events.ErrPermanent, err)` |

Add new emitters to this table as they land.

## Who recognises it

| Site | Behaviour on `errors.Is(err, events.ErrPermanent)` |
|---|---|
| `pkg/redis/streamconsumer.go` (`processOne` for a message read for the first time, `settleReclaimed` for a reclaimed one) | `Classify` returns `ClassPermanent`: the consumer writes the message to `consumer.dead_letter:v1` (`failure_kind=permanent`) and acknowledges it only once that write succeeded, on first delivery and on reclaim alike. A permanent error never pauses the consumer and is never retried. Used by every Go component's Redis ingest path; **Stream consumer resilience** below describes the other two error classes, the pause, the delivery limit and the shutdown rule. |
| `topology-controller/adapters/redis/consumer.py` (`Consumer._dispatch`) | `classify` returns `ErrorClass.PERMANENT` for a `PermanentMessageError`, the Python counterpart of `ErrPermanent`: the consumer writes the dead letter, then ACKs. See **Python consumer** below. |
| `execution-controller/service/deployer/dispatcher.go` (`failCreation` for a task's attempt, `failLeg` for a release check leg's node) | a recipe the builder refuses for good, or a plan whose recipe names a file it keeps nowhere: fail the attempt without another try. A task's attempt records its failure reason (`creationFailureReason`: `invalid_node_type`, else `malformed_dispatch`, class `invalid`), writes its `failed` report on `task.status.updated:v1` (`reportCreationFailure`) and moves the reserved `deployments` row to `failed`, freeing its capacity; a leg's node records `outcome=failed` and settles its leg (`validation.SettleLegNodeTerminal`). A transient cause, a tenant with no registered worker, instead returns the row to `pending` under backoff, and the last try fails a task's attempt `infra` / `create_failed`. `run-controller` retries an `infra` failure while the task has retries left and never an `invalid` one |
| `pkg/outbox.Processor` (`processBatchOnce`) | a publish error matching `ErrPermanent` is terminal on attempt #1 — zero retries. Any other error is treated as transient and rescheduled with backoff instead. See **Outbox processor resilience** below. |

## Stream consumer resilience

`pkg/redis.StreamConsumer` (`pkg/redis/streamconsumer.go`, with the classifier in `pkg/redis/errclass.go`) decides what happens to a message from the class of the error its handler returns.
It never drops a message: a message it gives up on is written to `consumer.dead_letter:v1` first (see `docs/arch/streams.md`), and a message it cannot decide about stays pending.

### Handler error classes

`pkg/redis.Classify(err, extra ...InfraClassifier)` maps a handler error to one of three `ErrorClass` values.
`ErrPermanent` is checked first, so a handler that gives up explicitly is never retried, whatever else is in the error chain.

| Class | Members | Consumer behaviour |
|---|---|---|
| `ClassPermanent` | any error wrapping `events.ErrPermanent` | dead-letter at once (`failure_kind=permanent`), then ACK |
| `ClassInfrastructure` | a dependency is unreachable (list below) | pause and run the same message again; the delivery is not counted |
| `ClassTransient` | every other error, including a handler panic (recovered into a plain error) and `context.DeadlineExceeded` | counted; the message stays pending and is dead-lettered (`failure_kind=transient_exhausted`) when its fifth delivery fails |

An error is `ClassInfrastructure` when it is, or wraps:

- a Postgres error (any error exposing `SQLState()`) whose SQLSTATE is in class `08` (connection exception), `53` (insufficient resources) or `57` (operator intervention) other than `57014`.
  Any other SQLSTATE is not infrastructure.
- a `*net.OpError`, a `*net.DNSError` or `driver.ErrBadConn`;
- one of the socket errnos `ECONNREFUSED`, `ECONNRESET`, `ECONNABORTED`, `EPIPE`, `ETIMEDOUT`, `EHOSTUNREACH`, `ENETUNREACH`;
- an error exposing `HTTPStatusCode()` of 500 or more, which covers the AWS SDK's response errors and so an S3 5xx;
- a Redis error reply beginning `LOADING `, `BUSY `, `MASTERDOWN `, `TRYAGAIN `, `CLUSTERDOWN ` or `ERR max number of clients reached`;
- anything a function registered with `WithInfraClassifier` accepts.
  catalog registers `neo4jinfra.IsUnavailable` (`catalog/adapters/neo4j/unavailable.go`) on every consumer: a `neo4j.ConnectivityError`, the server code `Neo.TransientError.General.DatabaseUnavailable`, a `neo4j.TransactionExecutionLimit` whose retried errors include either, and `uow.ErrWritesPaused` — the write found the tenant's backup lease held by a backup or a restore, so the consumer pauses and re-runs the message once the lease ends, writes no dead letter and counts no delivery.

`57014` (`query_canceled`) is counted, not infrastructure: a handler's own deadline cancels its queries with it, and reading it as an outage would pause a slow handler forever.
The classifier matches concrete error types and never the `net.Error` interface, because `context.DeadlineExceeded` implements that interface too.

### Handler deadline

Every handler invocation runs under a context deadline: `DefaultHandlerTimeout` (30 s) unless `WithHandlerTimeout` or `SetHandlerTimeout` sets another.
A handler that returns an error after its own deadline ended the call, while the component's context is still live, counts as `ClassTransient` whatever error the cut-off produced (a Postgres `57014`, a dial still waiting, `context.DeadlineExceeded`) unless the error wraps `ErrPermanent`.
A message no handler can finish in time is therefore dead-lettered on its fifth delivery instead of pausing its stream forever.
The consumer logs `Handler exceeded its timeout` for each such call.

### Delivery paths and the delivery limit

- **First delivery (`processOne`).**
  The handler runs; a transient error is retried once after 100 ms (`readPathSchedule`).
  If both attempts fail the message stays pending for the reclaim sweep.
  A permanent error is dead-lettered at once with `delivery_count` 1.
- **Reclaim (`reclaimPending`, `settleReclaimed`).**
  Once at start and then every 2 minutes (`reclaimInterval`), `XAUTOCLAIM` takes the entries that have been idle for at least the reclaim gate (`reclaimGate`), 100 per page.
  Each message runs the handler once (`reclaimSchedule`) and is settled before the next one starts: ACKed on success, dead-lettered on a permanent error or on a transient one whose delivery count has reached `maxDeliveries`, otherwise left pending.
  A message that keeps failing is retried at the larger of the sweep interval and the reclaim gate, since a sweep takes only entries idle at least that long.
  Acknowledging each message as it settles means a pause on one message never keeps another's finished work in the pending list.
  The consumer holds the page's unsettled messages while it works through them (see **Messages in hand**).
- **Delivery count.**
  The consumer reads the pending entry's counter: the first read is delivery 1 and each reclaim adds one.
  `maxDeliveries` is 5, so a message whose handler keeps failing transiently is dead-lettered on the sweep that makes its fifth delivery.
  Infrastructure pauses never add to the counter.
  A counter Redis cannot return reads as 0, which never dead-letters a transient failure.

**Messages in hand.**
A consumer has in hand the unsettled messages of the read batch it is processing and of the reclaim page it is settling.
A message is in hand from the moment it is read or claimed until it settles: acknowledged, dead-lettered and then acknowledged, or left pending for the sweep.
For the duration of each batch or page one holder goroutine re-claims exactly the messages still in hand with `XCLAIM … JUSTID` at min-idle 0 every `pauseSlice` (5 s).
`JUSTID` restarts each entry's idle time without counting a delivery, so a message in hand never reaches the reclaim gate, whether it is running, paused on an outage, being retried inline, or waiting behind slower siblings in its batch, worker lanes or page, and a peer replica's sweep does not take it.
A message the consumer has left pending for the sweep is no longer in hand: it keeps aging until the sweep takes it, however many other messages are in hand.
The holder is best-effort: a failed re-claim is logged and the next tick tries again, and `XCLAIM` skips an id that is no longer pending, so an acknowledged entry is never re-created.
A holder stops with its batch or page, and with the component's context, so a message still in hand at shutdown stays pending and ages.

**Reclaim gate.**
`pkg/redis` owns the gate, so no component computes one.
`reclaimGate` is the handler timeout the consumer runs with plus one minute (`reclaimMargin`), unless `WithReclaimMinIdle` set it explicitly; an explicit value, 0 included, wins.
Only pkg/redis tests set one, to exercise the reclaim path inside a single process; the holder protects messages in hand only from a gate longer than `pauseSlice`.
It is evaluated at each sweep, so a handler timeout set after construction (`SetHandlerTimeout`) moves the gate with it, and a consumer given a longer timeout needs no gate of its own.
The gate is how long a message nobody holds waits before a sweep takes it: a message left pending by a crashed, stopped or stuck consumer is taken over by another replica only once it has been idle for the handler timeout plus one minute (90 s for a consumer on the default 30 s timeout), and a message this consumer left pending after a transient failure is retried by its own sweep after the same idle time.
The gate sits a minute above the handler timeout so that, should a re-claim fail, a handler invocation that starts on a freshly delivered message still ends before a peer's sweep may take that message.

### Infrastructure pause

On `ClassInfrastructure` the consumer waits, then runs the same message again, for as long as the dependency stays unreachable.
The n-th wait is 1 s doubled n-1 times and capped at 60 s (`infraBackoff`); `Infrastructure error — pausing consumer` is logged with the pause number and delay.
The wait is cut into 5 s slices (`pauseSlice`), and each slice advances the liveness heartbeat, so a long outage never reads as a wedged loop.
The pause holds nothing itself: the paused message and the rest of its read batch, worker lanes or reclaim page are in hand, so the holder keeps all of them below the reclaim gate for as long as the pause lasts (see **Messages in hand**).

The pause ends when the handler stops returning an infrastructure error: success ACKs the message; any other class follows its own rule.

### Dead letter before ACK

`deadLetterAndAck` builds the entry with `events.ConsumerDeadLetterFields`, appends it to `continuo:consumer.dead_letter:v1` with no length cap and `NOMKSTREAM` (a missing stream is an error, so the write is retried until `streams-init` has created it), and acknowledges the original only after that `XADD` succeeded.

- **A failed write.**
  The message stays pending and the consumer pauses with the same capped backoff and slicing as above, then retries the write.
  The handler is never run again for a dead-letter write.
- **After the write.**
  One `ERROR` line is logged per dead letter: `Message dead-lettered — ACKing to drop from PEL` (`logDeadLettered`), carrying `stream`, `group`, `message_id`, `failure_kind`, `deliveries`, `dead_letter_event_id` and `error`.
- **A failed ACK.**
  The message stays pending.
  The dead letter is already written, and writing it again for the same message repeats the deterministic `event_id`.

### Shutdown

When the component's context ends while a message is being handled, paused on, or dead-lettered, the message stays pending: it is neither dead-lettered nor acknowledged, including a permanent error returned during shutdown, since a shutdown is not a verdict on the message.
The holder stops with the context, so the message ages in the pending list and a reclaim sweep takes it once it has been idle for the reclaim gate.
Once an outcome is decided the rest runs on a context detached from shutdown and bounded by the handler timeout (`settleContext`): a handler that returned success is ACKed, and a dead letter that was written is ACKed and announced to the drop handler, even when shutdown began in between.
A message is therefore never handled or dead-lettered twice because of a shutdown.

### Component name, liveness budget and per-component configuration

- **`SetComponent`.**
  Every consumer is told the component it runs in (`SetComponent(config.ComponentName)`); the name is the `producer` of each dead letter it writes, and `Start` returns an error when it is unset.
  topology-controller's `Consumer` refuses an empty `component_name` the same way: its constructor raises `ValueError`.
  `TestMainsThatRunConsumersNameTheirComponent` (`pkg/streams/consumer_component_name_test.go`) walks every component's `main.go` and fails when one that runs stream consumers never makes the call, and `TestDeadLetterProducersMatchTheComponentNames` (`pkg/streams/dead_letter_producers_test.go`) fails when the components' name constants and the `producers` of `consumer.dead_letter:v1` in `contract.yaml` are not the same set.
- **`HeartbeatBudget`.**
  `consumer.HeartbeatBudget()` is the handler timeout plus 2 minutes.
  Each component passes it to `Healthy` as the staleness bound of its worker liveness probe.
  The heartbeat advances once per read-loop iteration, once per handler attempt and once per pause slice, so in-flight work and pauses stay inside the budget while a wedged goroutine does not.
  The holder never advances the heartbeat.
  A handler that ignores its deadline keeps its message, and the unsettled rest of its batch or page, in hand; liveness is what recovers them: the probe fails once the heartbeat is older than the budget, the pod restarts, the holder stops with it, and a peer's sweep takes the messages once they have been idle for the reclaim gate.
- **Per-component settings.**
  The reclaim gate of every Go consumer is derived from its handler deadline (the deadline plus one minute); topology-controller's is fixed.

| Component | Handler deadline | Reclaim idle gate | Infrastructure classifier |
|---|---|---|---|
| `run-controller` | 30 s on every consumer except `release_promoted`, which allows 5 min (one message reads an S3 artifact, then loads a whole topology in one transaction) | 90 s; 6 min on `release_promoted` | shared classes only |
| `catalog` | 5 min on `release_promoted`, `release_promoted_versions` and `release_promoted_contracts` (one message covers a whole release); 30 s on `heal_triggered_failure_precedents`, `fix_pr_opened_fixes` and `fix_pr_closed_provenance` | 6 min on the 5-minute consumers; 90 s on the others | `neo4jinfra.IsUnavailable` on every consumer (Neo4j unreachable or unavailable, and `uow.ErrWritesPaused`) |
| `execution-controller` | 60 s on every consumer: no handler waits for a Job (a schema Job is a try the worker runs) | 2 min | shared classes only |
| `release-controller` | 60 s | 2 min | shared classes only |
| `remediation` | 60 s | 2 min | shared classes only |
| `agent-remediation` | 5 min | 6 min | shared classes only |
| `topology-controller` | none (see below) | 60 s (fixed) | Python classes (see below) |

### Startup wait for the consumer group

A consumer never creates its consumer group: the `streams-init` step does (see `docs/arch/components/dead-letter-controller.md`, "streams-init").
`Start` polls `XINFO GROUPS` on `continuo:<stream>` until the group exists, so a process that starts before `streams-init` has run, or during a Redis outage, does not die at once.
The wait is bounded by `StartupPolicy` (5 minutes, the delay starting at 1 s and doubling up to 10 s) and advances the liveness heartbeat on every poll, so a consumer waiting through an outage reads as alive.
When the budget is spent `Start` returns an error that names the key and the `streams-init` step (`consumer group "<group>" on "continuo:<stream>" does not exist; the streams-init step creates it`, or `could not confirm consumer group ...` when the last poll failed), which the caller records via `liveness.Registry.WorkerExited`, so it surfaces on the readiness endpoint and is logged loudly instead of waiting forever behind a green health check.

The error is classified.
A **permanent** error — a Redis reply-error code of `WRONGTYPE` (the stream key exists as a non-stream type) or `unknown command` / `unknown subcommand` (the server does not implement `XINFO`) — ends the wait at once.
Everything else is polled again: every network/connection error and every transient server state (connection refused, i/o timeout, `LOADING`, `CLUSTERDOWN`), and the auth-class codes `WRONGPASS` / `NOAUTH` / `NOPERM` (which can be a password-rotation or ACL-propagation race, so restarting the fleet on them is wrong).
Classification uses `goredis.HasErrorPrefix` against the RESP reply-error code, so a wrapped error or a non-Redis error whose text merely contains a token is never misclassified.

A group that disappears while the consumer runs ends it: a read that answers `NOGROUP` makes `Start` return an error (`Consumer group no longer exists`), and no loop recreates the group.

### Python consumer

`topology-controller/adapters/redis/consumer.py` (`Consumer`) follows the same contract for `release.requested:v1`, with its classifier in `adapters/redis/error_class.py`, the message parser in `adapters/redis/release_requested_binding.py` and the dead-letter entry builder in `adapters/redis/dead_letter.py`.
`Consumer` takes the component name as a required `component_name` argument (`topology-controller`), the producer of its dead letters, and raises `ValueError` when it is empty, as the Go consumers' `Start` refuses to run without `SetComponent`.

- **Classes.**
  `PermanentMessageError` (a `ValueError` subclass declared in `topology-controller/service/errors.py`, raised by `parse_release_requested`) is permanent: a payload that is missing, not UTF-8, not JSON, not an object, or whose `release_id` / `manifest_keys` entries have the wrong shape.
  Infrastructure is `redis.exceptions.ConnectionError` and `TimeoutError`, botocore's `EndpointConnectionError`, `ConnectTimeoutError`, `ReadTimeoutError`, `ConnectionClosedError`, `IncompleteReadError` (a response body that ended before its `Content-Length`) and `ResponseStreamingError` (a connection that broke while the body was being read), the built-in `ConnectionError`, `TimeoutError` and `socket.gaierror`, and a botocore `ClientError` whose HTTP status is 500 or more.
  A bare `OSError` is not infrastructure, so a failed local file write stays transient.
  A transfer-retry wrapper takes the class of the failure it carries in `last_exception`: boto3's `RetriesExceededError`, which `download_file` raises once the transfer's own retries are spent, and s3transfer's `RetriesExceededError` beneath it.
  An S3 connection that keeps dropping during a manifest download, so that the body arrives truncated, is therefore infrastructure, while a download that keeps failing with a 404 is transient.
  A wrapper around a wrapper is opened repeatedly, up to 8 deep; a wrapper that carries no exception stays transient; and only these wrappers are opened, so the `__cause__` and `__context__` of any other exception are not followed.
  Everything else is transient.
- **Group wait and keys.**
  `start()` never creates the group: it polls `XINFO GROUPS` on `continuo:release.requested:v1` for up to 5 minutes (1 s delay doubling to 10 s, the heartbeat advancing on each poll) and raises an error naming the key and the `streams-init` step when the group does not appear; `main()` records it and exits 1, so the pod restarts.
  The consumer reads and settles messages (ACK, claim) on that key only.
  A `NOGROUP` reply during the loop ends `start()` with the same exit.
  The dead-letter write is an `XADD ... NOMKSTREAM` to `continuo:consumer.dead_letter:v1`; a missing stream raises `MissingStreamError`, which `classify` files as infrastructure (as for the candidate publisher's append): the consumer pauses and runs the message again until `streams-init` has created the stream.
- **Delivery and pause.**
  The consumer reads the pending entry's `times_delivered`.
  A transient error on delivery 5 or later is dead-lettered (`transient_exhausted`); an earlier one leaves the message pending for the next `XAUTOCLAIM` pass (60 s idle gate, run on every loop pass).
  An infrastructure error pauses with the same 1 s doubling to 60 s backoff, in 5 s slices that each refresh `last_heartbeat` and re-claim the messages in hand with one `XCLAIM … JUSTID` at min-idle 0, and runs the same message again without counting a delivery.
  A failing dead-letter write pauses the same way.
  The messages in hand are those of the batch being dispatched (`XREADGROUP`, up to 10 messages) or the page being dispatched (`XAUTOCLAIM`, up to 10 messages) that have not settled: the message paused on and the siblings still waiting for their turn.
  A message that settled — acknowledged, dead-lettered and then acknowledged, or left pending because a transient failure was not yet on its fifth delivery or because its `XACK` failed — is out of hand, so a message left pending keeps aging toward the 60 s gate however often later messages pause.
  The set is empty again when the batch or page ends, also when it ends on an exception.
  The hold runs only while the consumer is paused; there is no holder thread, so a handler that is running is not held.
- **Dead letter.**
  The entry carries the same fields and the same decoded payload as the Go entry: `tests/fixtures/consumer_dead_letter_v1.json` is pinned to `pkg/events/testdata/consumer_dead_letter_v1.json` by `TestSharedFixtures_PythonCopiesAreIdentical` (`pkg/streams/shared_fixtures_test.go`, in the whole-repository guard suite), and each suite compares the entry it builds with the fixture as decoded JSON, not as bytes.
  The encodings differ in detail: Go's `json.Marshal` escapes `<`, `>` and `&` in the payload and Python's does not, and the Python `error` text also carries the exception type.
  The write is retried with backoff while it fails, never re-running the handler, and the ACK follows it.
  The same `Message dead-lettered — ACKing to drop from PEL` line is logged once per dead letter.
- **ACK failure.**
  A failed `XACK` is logged and leaves the message pending for the reclaim sweep; it never aborts the batch the message came from.
- **Shutdown.**
  A stop signal does not interrupt the message in progress, so its outcome is a verdict and it settles as at any other time.
  A permanent error is therefore dead-lettered, where a Go consumer leaves the message pending.
  A message that waits out an infrastructure error or a failing dead-letter write stays pending, and so does one still in progress after 15 s (`docs/arch/components/topology-controller.md`, "Stop").
- **No handler deadline.**
  A Python thread cannot be interrupted safely, so the consumer sets none.
  The `last_heartbeat` liveness probe on `/health` and `/ready` is the backstop against a handler that never returns.
  The candidate handler refreshes the heartbeat (`Consumer.refresh_heartbeat`) after each manifest's parse and each node of its resolve and build loops, so a long release stays inside the 60 s staleness bound and a node that hangs does not.
  The two stretches that call nothing (from the start through the first manifest's parse, every manifest's download included, and from the last node's build through the code bundle, the topology artifact and the publish) must each end within that bound.

## Topology artifact failures

A candidate release's topology travels as an S3 artifact (see `docs/arch/01-topology.md`), so both ends of `release.parsed:v1`, and the consumers of `release.promoted:v1` that read the promoted artifact, classify object-store failures.

| Where | Condition | Class | Outcome |
|---|---|---|---|
| `topology-controller`, any upload of the candidate handler (candidate objects, code bundle, contract bundle, topology artifact), and the read of the contract bundle key that comes before its write | S3 connection error or 5xx | infrastructure | the consumer pauses and runs the same message again; the release is not rejected |
| `topology-controller`, same uploads | any other upload error, and any answer to the contract bundle read other than a 404 (a 403 among them) | — | a `failed` result with `failure_kind=internal` is published |
| `topology-controller`, contract bundle write | an object already at the key (an earlier parse of the release wrote it), or a conditional put (`If-None-Match: *`) the store refused with `412 PreconditionFailed` or `409 ConditionalRequestConflict` because another writer stored, or is storing, the object | — | no error: the stored object is kept and its reference published, so a redelivery or a concurrent parse on another replica never changes the bytes an event already names; a `409` whose object is not readable yet is put again after a short wait, and one still unsettled after five puts (`ConditionalRequestConflict`) is classified infrastructure: the consumer pauses and runs the same message again, whose read of the key finds the other writer's object |
| `topology-controller`, read of the `compile-extras.json` beside a dbt manifest | 404 (`NoSuchKey`, `NotFound`) or 403 (`AccessDenied`, `Forbidden`) | — | the manifest is parsed without extras; INFO for a 404, WARNING for a 403 |
| `topology-controller`, same read | any other S3 error | as a manifest download | the error propagates and the message is not ACKed: a connection error or 5xx pauses the consumer, anything else is retried and dead-lettered on its fifth delivery |
| `topology-controller`, a dbt manifest or its compile extras, both in the folder of the tenant's projects | the downloaded file does not open with the tenant's key (changed, cut off, sealed under another key, or stored there in plain text; `UnreadableStoredFileError`) | — | a `failed` result with `failure_kind=internal` is published and the message is ACKed, since every redelivery meets the same object |
| `topology-controller`, parse | extras that do not parse, speak another version, hold a wrong shape or name another project; a hash input the hashing refuses; a manifest of a kind this build cannot parse (the kind `python` is one, `<project>: unknown manifest kind 'python'`); a Python bundle that cannot be read as a whole (`InvalidOdcsBundleError`: not the JSON of `bundle_version` 1, an unknown or missing key, another project, two entries with one path, a producer `continuo-contracts` that is not `X.Y.Z` or is newer than the install's, two contracts of one bundle with one id); a dbt manifest the contracts library cannot read as a whole (`InvalidNodeSettingError`: a `metadata.project_name` that is not text or a test whose links to its nodes are not lists of text, which `dbt.manifest_project` and `dbt.tests_by_node` refuse; a kept node or a test with no `fqn`, and a test whose `fqn` is not a list of text; a node, test or on-run hook that is not an object, or whose `raw_code`, `compiled_code` or `database` is not text, whose `depends_on` is not an object, or whose `depends_on.macros` or `.nodes` is not a list of text; a `nodes` that is null, and a macro, function or unit test entry that is not an object; text UTF-8 cannot encode in a seed's compile extras) | — | a `failed` result with `failure_kind=invalid_artifact` is published, with no failed node; a bundle's detail is `<project>: <message>`, and a dbt manifest's is `<manifest path>: InvalidNodeSettingError('<message>')`, the message starting with the node's or the test's id, `manifest` or the manifest's path |
| `topology-controller`, parse and resolve | a dbt model, seed or snapshot whose contract the library cannot generate (a field `dbt.skip_reason` or `dbt.generate` cannot read) or that fails its checks, whose contract `id` is not its unique id (a capital `Σ` can lower differently in the joined id), a seed whose declared columns and CSV header differ, and a dbt node whose compiled SQL names a table, or whose declared reads name one, that cannot be listed as `<schema>.<table>`; a Python contract that fails strict YAML, the ODCS schema or continuo's rules, that the library cannot turn into a node, whose `id` is not the unique id of that node (a non-ASCII capital in the id), or whose read queries name a table it cannot list as `<schema>.<table>` | — | collected as a failed node of kind `invalid_contract` (each issue counted in `continuo_topology_contract_failures_total`); once every node is resolved, one `failed` result names every failed node, with `failure_kind` the highest-precedence kind of the set (`invalid_sql`, `unqualified_reference`, `invalid_contract`); release-controller rejects it `invalid_contract`, which is not healable |
| `topology-controller`, ontology (the `ontology` stage, with `ONTOLOGY_ENABLED` true) | the release's `ontology.yaml` is not UTF-8 text, the library cannot load it, its own `ontology` rule finds an error in it, or its key names no release id; or a release carries two manifests of kind `ontology` (with the switch off too) | — | a `failed` result with `failure_kind=invalid_artifact`, no failed node, the detail led by the ontology project (each rule error of the file counted in `continuo_topology_contract_failures_total` under stage `ontology`, reason `ontology`) |
| `topology-controller`, ontology (a missing `ontology.yaml` object, any other S3 error of its download) | the object a `manifest_keys` entry of kind `ontology` names | as a manifest download | the error propagates and the message is not ACKed, as for a manifest: a connection error or 5xx pauses the consumer, anything else is retried and dead-lettered on its fifth delivery |
| `topology-controller`, ontology (the check of the stored contracts, once every node resolved) | an error of a rule of `RELEASE_RULES`: a binding that names a thing or a property the ontology does not have, a copy with no column for a key part, a read without a grant, a cycle of copies, and the others | — | each error is counted under stage `ontology` with its rule as the reason; an error that names a contract fails that contract's node as `invalid_contract` (`ontology <rule>: <message>`, the errors of a node joined), so the release is rejected `invalid_contract`, which is not healable, and the failed nodes belong to the projects whose binding the ontology breaks; an error that names no contract is `invalid_artifact` led by the ontology project with no failed node; a finding that names a contract the release does not hold is `internal`. A warning or an information finding never rejects the release |
| `topology-controller`, publish | a failure whose detail, or a failed node's id, project, file path or detail, holds text UTF-8 cannot encode | — | a `failed` result with `failure_kind=invalid_artifact`, no failed node and the detail `release <release id>: the failure holds text UTF-8 cannot encode (<the first such text, ascii-escaped and cut at 500 characters>)`, so the event can be encoded and the release is never retried |
| `release-controller`, `POST /releases` and `POST /release-checks` (the kind `ontology`) | the switch is off, a fix's release check names the kind, another project already has it, or a project changes between it and a node kind | domain | `400` for the first two and `409` (`ErrOntologyProjectConflict`) for the last two, each with its exact text as the whole body (see `components/release-controller.md`, "The ontology kind") |
| `topology-controller`, stored form | the library refuses to store or hash a contract that passed every check (a defect) | — | logged at Error, counted under stage `normalise` or `hash`, and a `failed` result with `failure_kind=internal` is published |
| `topology-controller`, dbt parse | the contracts library fails where the manifest does not explain it (`ContractGenerationError`, a defect): a call raises an error the library does not raise for a malformed node, a generated contract cannot be checked, or its run facts hold a value the topology cannot take | — | logged at Error with its traceback, and a `failed` result with `failure_kind=internal` is published, with no failed node; the detail is `<project or path>: <message>` |
| `topology-controller` | `release.requested:v1` carries no `image_tags` | — | a `failed` result with `failure_kind=internal`, the detail naming the missing field |
| `release-controller`, intake of `release.parsed:v1` | artifact missing, or its bytes fail the checksum, decode or size check | domain | the release is rejected with `internal_error` |
| `release-controller`, queue advance (a release check becomes the next to run) | the check's kind is on the other side of the line between `ontology` and the node kinds than the production pointer of its component | domain | the candidate is rejected `invalid_artifact` (not healable) with the kind-change text as its detail, a fix's release check fails with the same reason and no release event, no parse is requested, neither a production pointer nor the live release is written, and the queue advance goes on to the next run |
| `release-controller`, queue advance and parse result (a run of the kind `ontology` is met while `ONTOLOGY_ENABLED` is off) | the run was accepted while the switch was on and is queued or parsing when it is turned off | domain | the candidate is rejected `invalid_artifact` (not healable) with the intake refusal text (`ErrOntologyDisabled`) as its detail, before anything is assembled or any parse result is read, so an unchecked ontology never becomes production's; nothing is written to the live release or a production pointer, and the queue advance goes on to the next run |
| `release-controller`, any load | S3 connection error or 5xx | infrastructure | the consumer pauses and retries |
| `release-controller`, a later load of an artifact verified at intake | checksum mismatch (or an artifact that no longer decodes) | permanent | the message wraps `events.ErrPermanent` and is dead-lettered |
| `run-controller`, load of the artifact a `release.promoted:v1` names (before its transaction opens) | artifact missing | transient | the message is retried and dead-lettered on its fifth delivery (`failure_kind=transient_exhausted`) |
| `run-controller`, same load | checksum mismatch, an object over the size limit, a document that does not decode, a URI that is not an object reference, or an artifact of another release | permanent | the message wraps `events.ErrPermanent` and is dead-lettered |
| `run-controller`, same load | S3 connection error or 5xx | infrastructure | the consumer pauses and runs the same message again |

The topology store reports an absent object and a mismatched object as distinct errors, and passes every other error through unchanged, so the shared classifier reads a connection error or an S3 5xx as infrastructure.

## Outbox processor resilience

`pkg/outbox.Processor` (`processBatchOnce`) splits a publish failure it
receives from `Publisher.Publish` into two classes and handles each
differently:

- **Permanent** (`errors.Is(err, events.ErrPermanent)`) — the payload is
  deterministically bad for a *known* `event_type` (an undecodable JSON
  payload, or an out-of-range numeric field on an otherwise well-formed
  payload); retrying can never succeed.
  The row goes terminal on attempt #1 —
  `retry_count` is left untouched, since bumping it would misrepresent a
  single dead-on-arrival row as a row that was actually retried.
- **Transient** (everything else — Redis `XADD`/connection errors, timeouts,
  and an `event_type` the publisher's type-switch does not recognise) —
  treated as recoverable.
  An unrecognised `event_type` is deliberately
  transient rather than permanent: during a rolling deployment an old replica
  can dequeue a row for an `event_type` only a newer (already-deployed)
  replica knows how to publish, so dead-lettering it on attempt #1 would
  discard a row a peer replica could have handled moments later.
  The row is
  rescheduled via `ScheduleRetry`, which bumps `retry_count`, stamps
  `next_attempt_at = clock_timestamp() + backoff(attempt)`, records the error,
  and moves the row to the `scheduled` status.
  `clock_timestamp()` (the
  statement wall-clock) is used rather than `NOW()` (fixed at transaction
  start) so a batch whose publish attempts outlast the first backoff interval
  still schedules a real delay instead of a deadline already in the past.
  A
  backed-off row goes terminal only once `retry_count + 1 >= MaxAttempts`.

**One retry budget.**
Every outbox row of every component is published at most
`MaxAttempts` (13) times.
The `max_retries` column of an outbox table is
written with 13 and never read: the processor applies `MaxAttempts` directly.

**Due-gate, scheduled status, and backoff curve.**
The claim selects rows with
`status IN ('pending', 'scheduled')` that are due —
`next_attempt_at IS NULL OR next_attempt_at <= clock_timestamp()`.
A fresh
`pending` row (never attempted, `next_attempt_at` NULL) is always eligible; a
transiently-failed `scheduled` row becomes eligible only once its backoff
elapses.
The distinct `scheduled` status keeps a backed-off row out of any
reader that selects only `status = 'pending'`, so a replica without the
due-gate cannot reclaim the row and retry it before its backoff elapses.
The
delay is capped exponential growth — `base * 2^(attempt-1)` clamped to a
maximum — defaulting to a 1-second base and a 5-minute cap, so the twelve
waits between the thirteen attempts are 1 s, 2 s, 4 s, ... 256 s, then 5
minutes three times: about 24 minutes in total, long enough to ride out a
real Redis outage or restart without manual intervention before the row goes
terminal.
A publisher appends with `XADD ... NOMKSTREAM` to the prefixed key, never creating the stream: while the stream is missing (before `streams-init` has run, or after Redis lost its data) the append fails with `stream <key> does not exist; the streams-init step creates it` (`pkg/redis.MissingStreamError`), which is a transient error, so the row follows this retry curve and, if the stream stays missing for all thirteen attempts, is dead-lettered `transient_exhausted`.
A retry is an `UPDATE`, which sends no notification, so a row whose
retry came due publishes at the next wake or fallback poll after its deadline.

**Per-aggregate FIFO.**
Every outbox table publishes the rows of one aggregate
— the lane `(aggregate_type, aggregate_id)` — in creation order.
Rows are
ordered by `(created_at, id)`.

- **Ordering clock.**
  `Create` stamps `created_at` itself, from a per-process
  clock that is strictly increasing at microsecond precision (the precision
  Postgres stores); a caller cannot set it.
  The rows one process writes
  therefore keep their creation order in `created_at`.
  Rows of one aggregate
  written by two processes (replicas, a rolling update) or across a backward
  clock step can publish out of order by up to the difference between the
  clocks.
- **Claim.**
  `GetPendingBatch` runs in the batch transaction.
  Its first query
  takes up to `BatchSize` due rows in `(created_at, id)` order through the
  partial index `idx_<table>_claimable` with `FOR UPDATE SKIP LOCKED`, and
  leaves out every row that has an older sibling — one that comes first in
  `(created_at, id)` order, so of two rows with the same `created_at` the
  lower id is the older — which is `scheduled` and not yet due, so a long queue behind one retrying row cannot fill the batch and
  hold up other aggregates.
  The probe for that sibling uses
  `idx_<table>_open_by_aggregate`.
- **Withholding.**
  A second query in the same transaction finds each claimed
  row whose aggregate still has an older open row (`pending` or `scheduled`)
  outside the batch — a row another relay holds, or one whose retry came due
  after the claim read it — and withholds that row together with every
  younger row of its aggregate in the batch.
  Withheld rows are left
  untouched; the transaction's end releases them.
- **Refill.**
  When a claim fills its page but withholding leaves the batch
  short of `BatchSize`, `GetPendingBatch` claims again for the remaining room,
  so rows held up behind another relay cannot fill the batch and keep it from
  rows it may publish.
  A later claim leaves out the rows the transaction
  already claimed (`SKIP LOCKED` skips only rows other transactions lock) and
  every aggregate it withheld, whose younger rows are neither returned nor
  locked; both are filters on the same in-order scan of
  `idx_<table>_claimable`.
  Its rows go through the same withholding check,
  with every row claimed so far counting as inside the batch, and the kept
  rows are appended in claim order.
  A later claim returns no row older than a
  row of its aggregate an earlier claim kept, since such a row was then held
  by another relay (which withheld its aggregate) or waiting out a retry
  (which kept its younger rows out of the claim), so the rows of one aggregate
  stay in `(created_at, id)` order.
  A batch runs at most 10 claims
  (`maxClaimRounds`).
  A batch whose claims keep no row publishes nothing,
  which ends the drain; the relay claims again at its next wake or tick.
- **Publish.**
  The rows of one aggregate inside a batch publish together, in
  order.
  On the one-row-at-a-time path (publishers that do not implement
  `BatchPublisher`, such as execution-controller's), a row that fails holds
  back the younger rows of its aggregate in the same batch: they are not
  sent, stay `pending` and untouched, and publish once the failed row
  publishes on a retry or is dead-lettered.
  On the pipelined path (`BatchPublisher`: run-controller, which
  sends a whole batch in one Redis round trip) a pipeline cannot stop part
  way, so a younger row sent in the same pipeline as a failed elder may reach
  its stream before the elder's retry.
- **Drain.**
  A drain runs batches back to back for as long as a batch
  settles rows — publishes them, reschedules them for a retry, or
  dead-letters them — because each settled row moves the queue on: a
  published or dead-lettered row can unblock the younger rows of its
  aggregate, and a rescheduled row leaves the claim, with the younger rows of
  its aggregate, until its retry is due, so the next batch reaches the rows
  queued behind them.
  Rescheduling sends no notification, so a batch of
  failures does not leave deliverable rows behind it waiting for the fallback
  tick.
  Withheld rows and rows held back behind a failed elder are not
  settled.
  The drain stops at the first batch that settles nothing, such as
  one that claims nothing or withholds every row it claims.
- **Batch atomicity.**
  The successful rows of a batch are marked `processed`
  in one `MarkProcessedBatch` UPDATE.
  A failed `MarkProcessedBatch`, like a
  failed terminal write (dead-letter INSERT or `MarkFailed`), rolls the whole
  batch back: its rows are republished on a later drain and consumers
  deduplicate by `event_id`.

**Wake-up and fallback poll.**
Each outbox table has a statement-level `AFTER
INSERT` trigger, `<table>_notify`, that calls `pg_notify('<table>', '')`.
Postgres delivers the notification when the inserting transaction commits,
once per transaction however many rows it inserted.
Each relay holds one
dedicated `pq.Listener` connection per pod, outside the connection pool, on
the channel named after its table; its `PostgresWaker` turns each notification
into a wake signal whose channel holds at most one pending signal, so signals
that arrive while one is pending merge.
A relay drains on start, on each wake,
and on each fallback tick of 5 seconds (`pkg/outbox.FallbackTick`).
The tick exists because a retry
coming due is an `UPDATE` and sends no notification, and because
notifications sent while the listener was disconnected are lost: after a
reconnect the waker signals once.
A `LISTEN` connection whose network dies without a word is noticed within about 10 seconds (see `docs/arch/04-component-ownership.md`, "Postgres Connection Convention", "Dead connections") and re-established.
A listener that hears nothing for 90 seconds
also pings its connection.
The listener retries a
lost or refused connection with a backoff of 1 s doubling to 5 s, the fallback
tick, so wake-ups resume within about 5 seconds of Postgres answering again.
At boot the listener waits, logging each failed attempt, until Postgres
accepts the `LISTEN`; a shutdown signal during that wait stops the component
without waiting for Postgres.
Closing the listener waits for a connection
attempt or ping in progress, so shutdown stops waiting for it at the shutdown
deadline (`run-controller`, `execution-controller`) or after 5 seconds
(`release-controller`, `remediation`, `agent-remediation`).

`LISTEN` needs a session-mode connection.
Behind a transaction-mode pooler it
does not work, and the relays publish on the 5 s poll alone.
Commits that
queue a notification serialise briefly on Postgres's notify lock.
`run-controller`'s
lease waker listens the same way, through a `PostgresWaker` on the
`node_leases` channel, and falls back to its 60 s pass (see
`docs/arch/components/run-controller.md`, "Lease waker"), and so does its cron loop, on
the `schedules` channel, which then sees a schedule edit on its next pass, at
most 60 s later (see `docs/arch/components/run-controller.md`, "Schedules and the cron loop").

**Mandatory durable dead-letter.**
Every terminal outcome — permanent, or
transient with the retry budget exhausted — writes a dead-letter row in the
same transaction that marks the original row `failed`, so the signal is
durable even if the process crashes immediately afterward.
The dead-letter
row is itself an ordinary outbox row targeting the single canonical stream
`outbox.dead_letter:v1` (`streams.OutboxDeadLetterV1`), so it publishes
through the same processor loop as any other row — immediately if Redis is
reachable, or once Redis heals.
Its payload (`pkgoutbox.DeadLetterPayload`)
carries `original_event_type`, `original_stream`, `original_aggregate_id`,
`failure_kind` (`permanent` or `transient_exhausted`), `error`, `attempts`,
and `failed_outbox_id`.
A loop guard — the dead-letter row's
`aggregate_type`/`event_type` are set to the sentinel `outbox_dead_letter` —
stops a dead-letter row from ever being dead-lettered itself.
An optional
`TerminalFailureHook`, on a component that wires one, still fires as a
best-effort additional side effect alongside the mandatory dead-letter write;
it is not the delivery mechanism.

**Operational, not domain.**
`outbox.dead_letter:v1` is an
infrastructure/operational signal — "this outbox row could not be
delivered" — distinct from a domain `<event>.failed:v1` compensation event,
which represents a business-meaningful terminal outcome (e.g. a task that
failed on its last allowed attempt).
`dead-letter-controller` stores it.
Its
consumer-side counterpart is `consumer.dead_letter:v1`, which holds the stream
messages a consumer gave up on (see **Stream consumer resilience**).
Producers are every
outbox-owning component's `pkg/outbox.Processor`: `run-controller`,
`execution-controller`, `release-controller`, `remediation`,
`agent-remediation`.

**Dead-letter backlog visibility.**
A wedged-loop heartbeat (see **Stream
consumer resilience** above) cannot see a *live* processor that is simply
failing every row it publishes (e.g. a bad payload or a permanently
misconfigured downstream) — each row still goes terminal (`'failed'`) and the
loop keeps ticking.
`pkgoutbox.Processor` exposes `DeadLetterBacklog(ctx)`,
which counts rows with `status = 'failed'` (the terminal state; the
dead-letter row it wrote alongside each one stays `'pending'` until it
publishes, and is not counted).
This is deliberately **not** wired into any
component's readiness or liveness probe: all replicas of a component share the
same outbox table, so gating pod health on the backlog would take the whole
Service out of rotation over a single stuck row — a data/ops condition that
needs a human to redrive, not a pod restart or an endpoint pull.
`DeadLetterBacklog` — backed by the repository's `CountTerminal` — is the API a
redrive or alerting reader of the backlog calls.
Visibility is the durable
`outbox.dead_letter:v1` event plus a structured `ERROR`
log (`"Outbox entry dead-lettered"`, with `failure_kind`, `entry_id`,
`original_event_type`, `original_stream`, `attempts`, `error`) emitted at the
moment a row goes terminal.

## When NOT to use it

- **Transient errors** (a handler bug that fails intermittently, a downstream
  rejection that clears).
  Return the error unwrapped: the message stays
  pending and is retried once inline on its first delivery (100 ms), then once
  per reclaim sweep, until its fifth delivery fails and it is dead-lettered
  with `failure_kind=transient_exhausted`.
- **An unreachable dependency** (connection refused, a Postgres connection-class
  error, a Neo4j `ServiceUnavailable`, an S3 5xx).
  Return it unwrapped too.
  Wrapping it in `ErrPermanent` would dead-letter a message that succeeds as
  soon as the dependency answers; left alone, the consumer classifies it as
  infrastructure and pauses without counting a delivery.
- **Errors where the cause is unknown.**
  Wrap only when you're sure
  retry will never succeed.
- **Programmer errors** (panics, nil pointer derefs).
  Let the runtime
  handle those — wrapping with a sentinel hides the stack trace.

## run-controller: run-creating refusals

`run-controller` plans a run in the transaction that creates it (`run-controller/service/runstart.Planner` over the selectors in `run-controller/domain/runplan`).
A selection that cannot make a valid run is a refusal: a `runplan` sentinel error that the selector wraps with the node or value that caused it, or a `runstart` sentinel the planner returns before it selects (`ErrSourceHasNoRelease`, `ErrLiveReleaseMoved`).
This is a run-outcome classification, distinct from the `ErrPermanent` sentinel above, which governs message-consumer routing.

| Refusal | Raised when | gRPC code |
|---|---|---|
| `runplan.ErrTargetNotFound` | a node the run names is not in the release, or not in the project the run names | `NotFound` |
| `runplan.ErrFullRefreshUnsupported` | a `full_refresh` names a node whose type cannot be rebuilt from scratch (neither `dbt-model` nor `dbt-seed`: `model.NodeType.SupportsFullRefresh`) | `InvalidArgument` |
| `runplan.ErrExternalNode` | a single-node run, a rerun or a seed selection would execute a node of type `unknown-external`, a table that nodes read and no node builds (a whole-schedule run and a rebase leave such a node out and never raise it) | `InvalidArgument` |
| `runplan.ErrSeedFullRefreshDisabled` | a single-node run names a seed whose planned task the seed reload rules refuse with `seed_full_refresh_disabled`: on every warehouse, a `run` or `build` that must load changed columns of a seed set to `+full_refresh: false`. An operator's full refresh of such a seed is not refused: it overrides the setting for its run. Its message starts `seed_full_refresh_disabled:` | `InvalidArgument` |
| `runplan.ErrAcknowledgementNotAllowed` | `acknowledged_dependents` on a single-node run that is not a `full_refresh` of a `dbt-seed` | `InvalidArgument` |
| `runplan.ErrEmptySelection` | the selection holds no node, for example a schedule with no node in the live release | `FailedPrecondition` |
| `runplan.ErrNoTests` | a `test` run selects no node with a known, positive data-test count | `FailedPrecondition` |
| `runplan.ErrRerunOfTestUnsupported` | a rerun or rebase's source run is a test run, whose tasks say nothing about the tests it selected | `FailedPrecondition` |
| `runplan.ErrInvalidNodeType` | a node the run would execute has a `node_type` the vocabulary does not declare | `FailedPrecondition` |
| `runplan.ErrNothingToRerun` | a rerun or rebase would execute no task | `FailedPrecondition` |
| `runstart.ErrSourceHasNoRelease` | a rerun or rebase's source run names no release, so there is no graph to plan against | `FailedPrecondition` |
| `runstart.ErrLiveReleaseMoved` | a rebase's `expected_release_id` is not empty and names a release other than the live one: the caller previewed a selection the rebase would no longer make | `FailedPrecondition`, message exactly `the live release changed; preview again` |

**Manual runs.**
`StartRun`, `StartRerun`, `StartRebase`, `StartSingleNodeRun` and `PreviewRebase` map a refusal through one function, `Server.commandError` (`run-controller/internal/grpc/runservice/commands.go`), which also maps a missing source run to `NotFound`, a source that cannot be rebased or a schedule with an active run (`StartRebase` only) to `FailedPrecondition`, `ErrLiveReleaseMoved` to `FailedPrecondition` with its exact text, which the ui compares to answer HTTP 409 `release_moved`, and a schedule name longer than 50 characters (`run.ErrScheduleNameTooLong`) to `InvalidArgument` with the message `schedule_name must be at most 50 characters long, not <n>`.
`run.MaxScheduleNameChars` (50, the width of `runs.schedule_name`, which a schema test pins to it) is the longest schedule name a run carries: every run constructor refuses a longer one through `run.ValidateScheduleName`, and `StartRunHandler` checks a trigger's name with it before it reads anything, so a `StartRun` of such a name is `InvalidArgument` whether or not the live release carries it.
The RPC's transaction rolls back, so no run exists and nothing is dispatched.
One refusal is benign: a whole-schedule `test` run (`StartRun`) whose nodes carry no data tests (`ErrNoTests`) is recorded and finished `skipped` instead, and the RPC succeeds.
A request id reused with other parameters answers `AlreadyExists`, and a claim of a request id lost to concurrent calls that kept rolling back answers `Aborted` (safe to resend with the same id); neither writes anything.
Any other error, a Postgres outage included, answers `Internal`.
The ui maps `NotFound`, `InvalidArgument`, `FailedPrecondition`, `AlreadyExists` and `Aborted` to HTTP 404, 400, 409, 409 and 503 (`sendGrpcError` adds `Retry-After: 1` to the 503, so the browser's retry sends the same request id).

**Cron fires.**
A cron fire has no caller to refuse, so `StartRunHandler.HandleCronFire` records the run, stamped with its slot, and finishes it without tasks (`Run.MarkDispatchTerminal`) as `failed` with `failure_reason` `empty_selection` (`ErrEmptySelection`) or `invalid_node_type` (`ErrInvalidNodeType`), logging the refusal at WARN with the run id and counting it under the same `continuo_cron_fires_total` outcome.
A fire whose slot already has its run (`run.ErrSlotTaken`, from the insert's `ON CONFLICT` on `uq_runs_scheduled_for`) writes nothing, counts no outcome and still moves the schedule's next fire.
A fire that fails otherwise — a planner error, a Postgres error on the run's insert, or its 30-second bound — rolls back and keeps its slot due, and the schedule is not tried again until its backoff has passed (one minute from the end of the failed fire, doubled by each failure up to fifteen; an operator's edit or a successful fire ends it); the pass counts it under `continuo_cron_fires_total{outcome="failed"}` (nothing when the loop's own context has ended), returns its error with the others of the pass, which the loop logs at ERROR, and fires the other schedules, and a later pass fires the slot.
A row whose schedule name is longer than 50 characters, the longest a run carries, fails this way at every pass that tries it, until the row is removed: `run.NewPendingRun` refuses the name (`run.ErrScheduleNameTooLong`), so no run is written.
`UpsertSchedule` never stores such a name, so only a row written outside the schedule commands holds one.
A run another caller started between the fire's active-run check and its insert (`run.ErrScheduleHasActiveRun`) is not a failure: the fire rolls back, is logged at INFO and counts nothing, and a later pass consumes the slot as `skipped_active` or, once that run has ended, starts the slot's run.

**Schedule commands.**
`UpsertSchedule`, `DeleteSchedule` and `PreviewSchedule` map their errors through one function, `Server.scheduleError` (`run-controller/internal/grpc/runservice/schedules.go`): `schedules.ErrInvalid` (a name `run.ValidateScheduleName` refuses: an empty one, or one longer than 50 characters, the longest a run carries, which also matches `run.ErrScheduleNameTooLong`; a negative `expected_version`; or a cron or timezone `CronParser.Parse` refuses) is `InvalidArgument` with the refusal's own message, `schedule_name must be at most 50 characters long, not <n>` for a long name and the parser's for a cron or zone; `schedule.ErrUnknownName` (a first cron for a name no model of the live release carries) is `NotFound`; `schedule.ErrStaleVersion` (an `expected_version` above 0 the schedule is not at, or an `expected_version` 0 edit overtaken by other saves three times in a row) is `Aborted`, message `schedule was changed by another edit`; anything else is logged and `Internal`.
The ui maps them to HTTP 400, 404, 409 `stale_version` and 500, and the CLI to `usage`, `not_found`, `conflict` and `internal`.

**Refused tasks.**
A seed task the seed reload rules refuse in any other run (a cron or `StartRun` run, a promote-seed run, a rerun or a rebase: a seed set to `+full_refresh: false` whose columns changed and that no operator's full refresh asked for) does not refuse the run.
`Run.Start` creates the run with that task stored `failed` and an attempt 0 failed `invalid` / `seed_full_refresh_disabled`, whose error message is the task's plan reason; no container starts, every pending task below it is stored `skipped`, and a run with nothing else to execute finalizes `failed` at once.
Like any `invalid` failure it is never retried.
`continuo_seed_reloads_total{outcome="refused"}` and `continuo_seed_reload_stops_total{reason="seed_full_refresh_disabled"}` count it, and it is logged at WARN once the run commits.

A node whose project, schema or table cannot name a Kubernetes Job (`domain.ComputeJobName`) is an error, not a refusal: the planning transaction rolls back, so no run exists, and a request for a manual run answers `Internal`.

## execution-controller: how an attempt ended

execution-controller decides how each attempt ended from the worker's exit record, which the worker seals once no pod of the attempt can run again (see `components/worker.md`, "Attempts"), or, for an attempt whose record never comes, from the settle that ends it (the snapshot's end, an unanswered Run, a worker that stays offline).
This is an attempt-outcome classification, distinct from the `ErrPermanent` sentinel above, which governs message routing.
Its values come from two vocabularies of `pkg/streams/contract.yaml`: `failure_reason` (`model.FailureReason`), why an attempt failed, and `failure_class` (`model.FailureClass`), the kind of failure each reason is filed under (`FailureReason.Class()`).
The transaction that stores the record keeps the decided reason and its class in the row's attempt facts (`deployments.facts`: `failure_reason`, `failure_class`) and carries both on the attempt's `failed` report (`task.status.updated:v1`), which `run-controller` refuses as a permanent parse error when the class is not the reason's.
`run-controller` stores both on the attempt's `task_attempts` row and decides by the class whether the task runs again (`run.Retryable`):

| `failure_class` | Retried by `run-controller` while the task has retries left | Why |
|---|---|---|
| `task` | yes | the task's own failure can pass on the next try |
| `resource` | yes | the next attempt gets twice the memory after a memory kill, and an eviction can pass on the next try |
| `infra` | yes | an attempt the platform lost can pass on the next try |
| `start` | yes | a pod that could not start its containers can start on the next try |
| `timeout` | no | it would take as long again |
| `invalid` | no | the dispatch can never produce its result, or its Job can get no more memory |

A task's retries are its `max_retries`, stamped from `TASK_MAX_RETRIES` (default 2) when its run is created; a retry is dispatched in the transaction that records the failure, under the next attempt's own Job name.
It carries how many of the task's attempts before it ended `oom_killed` (`memory_kills`), and the worker doubles the memory of its Job once for each of them, up to the maximum Job size of the project (see "After a memory kill" in `components/worker.md`), so an attempt after any other failure, a kill of one of continuo's own steps (`step_oom_killed`) included, gets as much memory as the one before it.
The attempts after a memory kill use the same retries as any other, so with the default a node of 1Gi reaches at most 4Gi.
A task of the next run counts its own attempts alone, so it starts with the normal size again.
execution-controller never retries a task.

A reason decided before classification stands: one an ending word of the worker stands for outright (a start error, the machine timeout, the start timeout, a vanished Job, see "An attempt the worker runs" below), one execution-controller decided when it ended an attempt with no record (`job_missing` at the snapshot's end, `stopped` instead for an attempt asked to stop), a reason the main container named in its result block (`image_contract_mismatch`, which a Python node's harness prints), a check-mode dependents check's reason named in the block its `dependents-check` init container printed (`unowned_dependents`, `engine_mismatch`, `warehouse_unreachable`, read from the record by `model.ReadDependentsCheck` and mapped through `model.ReasonFromResultBlock`), or a reason a failed main container named on its termination message (`seed_full_refresh_macro_conflict`, `seed_full_refresh_kept_table`, and on Trino `seed_load_macro_conflict`, `seed_table_replace_unsupported`, `seed_load_macro_unused`, `seed_load_refused`; `model.ExitRecord.Facts` reads the container's message through `namedReason`).
Otherwise an attempt the worker's exit record says a stop ended (`worker_stop` `stopped` in its facts, see below) ends `stopped`: `stopped` is an `attempt_status`, not a failure, so its report carries no `failure_reason` or `failure_class`, and `run-controller` never retries it — the task becomes `cancelled`.
An attempt whose container ended before the stop reached the worker (`worker_stop` `own_end`) keeps its own result: a failure is classified by the table below and reported `failed` with its own reason and class, and the task becomes `failed`, never retried.
The worker sees its own stop and the attempt's own end in order in its own cluster, so no clocks of two machines are compared.
An attempt of a fenced run that awaits its launch is recorded `stopped` at once, by the fence, the dispatch handler or the launch, since no Run of it was written and so no Job of it exists.
Otherwise `model.Classify` (`execution-controller/domain/model/classify.go`) reads the attempt's facts in this order, and the first that matches decides: the reason the worker's ending word stands for when the worker read it off Kubernetes' words (`ending_reason`: `oom_killed`, `oom_killed_at_maximum`, `step_oom_killed`, `evicted`, `deadline_exceeded`, `node_lost`); the main container's termination reason `OOMKilled`; an exit code 0 with no container failing (a success, or `dbt_nothing_to_do` when the log's last lines show dbt's `Nothing to do`); any other exit code (`exit_code`); no exit code but the Job reported success (a success); else `node_lost`.
Facts an execution-controller of an earlier version stored for an attempt whose Job it followed itself may carry `pod_reason`, `job_failure_reason` and `awaiting_stop_since`: they are read with those keys left out, and a `failure_reason` stored beside them stands.

| `failure_reason` | `failure_class` | Decided when |
|---|---|---|
| `image_pull` | `start` | a container, init or main, waits on `ErrImagePull` or `ImagePullBackOff`; the worker ends the attempt itself (`image_pull_failed`) |
| `invalid_image` | `start` | a container waits on `InvalidImageName`; the worker ends the attempt itself (`invalid_image`) |
| `missing_config` | `start` | a container waits on `CreateContainerConfigError` (a Secret or ConfigMap the pod reads is missing); the worker ends the attempt itself (`missing_config`) |
| `image_user` | `start` | a container waits on `CreateContainerConfigError` because the kubelet refuses its image under `runAsNonRoot`: the image names its user by name (`container has runAsNonRoot and image has non-numeric user (<user>)`), which the kubelet cannot check is not root, or runs as root (`container has runAsNonRoot and image will run as root`, user 0 or no `USER`). The worker ends the attempt itself (`image_user`), and the message is its sentence naming the container and the user and saying to name the user by number, followed by Kubernetes' reason and message. A team's image must name its user by number, a number other than 0 |
| `create_container` | `start` | a container waits on `CreateContainerError`; the worker ends the attempt itself (`create_failed`) |
| `image_contract_mismatch` | `invalid` | a python node's container printed a non-`success` result block whose `reason` is `image_contract_mismatch`: the harness hashed the contract, script, imports and assets baked into its image and they do not hash to the `CONTENT_HASH` its dispatch carried, so the image is not the code the release promoted. Its class is `invalid`, so `run-controller` never retries it, since another attempt would run the same image. The `remediation` component reads only `release.rejected:v1` and never sees this reason |
| `unowned_dependents` | `invalid` | a seed's check-mode dependents check (every warehouse, before a full refresh) found an object reading the seed's table that is neither a view the run rebuilds nor an object an operator acknowledged: its block names the reason, the `dependents-check` init container fails, and the pod never reaches dbt, so the table is left as it was. The tasks below the seed are skipped. Never retried; an operator runs the seed's full refresh naming the objects (`acknowledged_dependents`), or removes them and runs the seed again |
| `engine_mismatch` | `invalid` | a seed's check-mode dependents check found that the validation image's engine adapter declares another drop family than the install's warehouse engine (`DEPENDENTS_CHECK_ENGINE_FAMILY`), so it cannot tell what a drop destroys; nothing is dropped. Never retried; align `validation.engine` and the validation image |
| `warehouse_unreachable` | `infra` | a seed's check-mode dependents check could not connect to the warehouse; nothing is dropped. Retried within the task's budget |
| `seed_full_refresh_macro_conflict` | `invalid` | the task overrides the seed's full refresh setting (an operator's full refresh of a `+full_refresh: false` seed), and continuo-dbt, the team container's command, found that the project already defines a macro named `should_full_refresh`, so it cannot add its full refresh macro. It writes `seed_full_refresh_macro_conflict: <message>` to the container's termination message and exits 3, before dbt runs, so nothing is dropped. Never retried, since another attempt would find the same macro |
| `seed_full_refresh_kept_table` | `invalid` | the task overrides the seed's full refresh setting, and continuo-dbt's check found that dbt's run results do not report `CREATE` for the seed: dbt kept the table and only inserted the rows. It writes `seed_full_refresh_kept_table: <message>` to the container's termination message and exits 3. Never retried, since another attempt would run the same project. A load that fails after dbt's drop has no such reason: dbt drops and creates the table in one transaction, which rolls back and keeps the old table and its views, and the failure is an ordinary `exit_code`, retried |
| `seed_load_macro_conflict` | `invalid` | the task loads a seed on Trino (marked `SeedLoadMacro`), and continuo-dbt found that the project already defines a `seed` materialization for the `trino` adapter, or a macro the seed load macro defines, so it cannot add its seed load macro. It writes `seed_load_macro_conflict: <message>` to the termination message and exits 3, before dbt runs. Never retried |
| `seed_table_replace_unsupported` | `invalid` | the task loads a seed on Trino, dbt failed the load, and continuo-dbt's explain step found in dbt's run results that the seed's catalog's connector does not support replacing tables (`CREATE OR REPLACE TABLE`), which the seed load macro needs. The macro's first statement creates its staging table with `CREATE OR REPLACE`, so the load fails before the seed's table changes; nothing falls back to dropping it. It writes `seed_table_replace_unsupported: <message>` and exits 3. Never retried, since the catalog stays the same |
| `seed_load_macro_unused` | `invalid` | the task loads a seed on Trino, and continuo-dbt's check (after dbt finished) or explain step (after it failed) found a seed result that succeeded without the seed load macro's mark `(continuo seed load)`: the seed command ran dbt on another copy of the project, so dbt-trino's own load ran, which drops the table; or dbt left no run results it could read. Never retried |
| `seed_load_refused` | `invalid` | continuo-dbt stopped a seed load on Trino (marked `SeedLoadMacro`), or an operator's full refresh, before it changed the table, on a condition no retry clears: an image whose working directory holds the workdir (`/`), whose `DBT_PROJECT_DIR` names no directory or a project outside its working directory, whose `dbt_project.yml` cannot be read, or whose `macro-paths` hold a Jinja template or leave the copy (before dbt), or one of the seed load macro's own refusals, an error that starts `continuo seed load: ` (a table of the staging name continuo did not create, a column change on a load that is not a full refresh, a value longer than its `varchar(n)` column), which its explain step names. An operator's full refresh (the full refresh macro alone) is refused the same way by the same checks. Kept for an attempt marked `SeedLoadMacro` or overriding the full refresh setting; counted as a stop. Never retried |
| `empty_run_refused` | `invalid` | in a release check, continuo-dbt could not run the project's own dbt on a changed model or snapshot with no rows, on a condition no retry clears. Before dbt runs: the project, or the node's package, defines a `run_hooks` or `apply_grants` macro of its own, so continuo cannot keep a hook or a grant from running (the message names the file); a project hook lies in a package outside the image's working directory; `packages-install-path` or a macro path is written as Jinja, or a macro path leaves that directory; the node is a dbt Python model; or the image's project holds no such package, file or snapshot. After dbt ran: the project's command ran dbt on another project than the copy continuo made (dbt's run results hold another SQL for the node), or, when dbt ended well, it did not select the node. continuo-dbt prints a result block with the reason and the message, which reaches the node's `detail` on `validation.result:v1`, writes both on the termination message, and exits 3. No task ends so, and release-controller rejects the release `validation_failed` |
| `compiled_code_unwritten` | `infra` | a compile's `compile` container failed naming it on its termination message: continuo-dbt could not write the compiled code archive (an earlier archive at its place cannot be removed before dbt runs, or, once dbt compiled the project, the manifest dbt wrote cannot be read or names a node whose unique_id cannot name a file, or the archive cannot be written); it is kept only for a compile and only from its `compile` container, and release-controller rejects the release `artifact_upload_failed`, not healable |
| `machine_timeout` | `timeout` | the attempt's pod has no machine, or Kubernetes has created no pod for the Job, `JOB_MACHINE_TIMEOUT_SECONDS` (default 60 minutes) after the Job was created; the worker ends the attempt itself (`machine_timeout`), and the message says how long it waited and why Kubernetes gave it no machine: `no machine for 60 minutes: 0/3 nodes are available: 3 Insufficient memory.` |
| `start_timeout` | `timeout` | no container of the pod, init or main, has started `JOB_START_TIMEOUT_SECONDS` (default 15 minutes) after the pod got its machine; the worker ends the attempt itself (`start_timeout`) |
| `job_missing` | `infra` | the worker's Job of the attempt is gone (`vanished`: someone else deleted it before the worker recorded how the attempt ended), or the worker's snapshot does not list an attempt it accepted (`the Job is gone: it was deleted while no worker watched it`), which also writes a Stop of the attempt |
| `worker_offline` | `infra` | the worker refused the attempt's Run because it reached the worker after its start-by time (`start_by_passed`), so no Job of it ran |
| `worker_not_ready` | `infra` | the worker refused the attempt's Run because its clock was more than 10 seconds off the database's (`clock_off`), or because one of its checks kept it from work (`not_ready`): its customer paused it, a start-up check, its bucket, its file folder, its policy file or the maximum Job size it cannot tell, so no Job of it ran |
| `deadline_exceeded` | `timeout` | the worker's ending is `deadline_exceeded`: the pod is failed with the reason `DeadlineExceeded` (it ran past its own deadline, which counts from the moment it got its machine), the Job's failure condition carries that reason (the Job ran past its own), or the attempt ran 60 seconds past either (the pod's 30-second stop grace and 30 seconds more) and the worker ended it |
| `oom_killed` | `resource` | the worker's ending is `out_of_memory` (a container of the pod, none of continuo's own steps, was killed at its memory limit, its termination reason `OOMKilled`), or the main container's termination reason is `OOMKilled`; the message starts with the worker's sentence, which names the Job, the limit and what raises it; the next attempt of a task gets twice the memory, and a release check's Job is not run again: the release is rejected `job_out_of_memory` |
| `step_oom_killed` | `resource` | the worker's ending is `step_out_of_memory`: one of continuo's own steps in the pod (`mask-setup`, `stage-in`, `stage-out`) was killed at its memory limit, which is fixed. The message starts with the worker's sentence, which names the step, the Job and the limit. The next attempt of a task gets as much memory as this one had, and a release check's Job is not run again: the release is rejected `job_out_of_memory` |
| `oom_killed_at_maximum` | `invalid` | the worker's ending is `out_of_memory_at_maximum`: the node's own container of a task was killed at its memory limit, and that limit is the maximum Job size of its project or more, so no attempt could get more memory. The message starts with the worker's sentence, which names the Job, the limit and `worker.maxJobSize`. Never retried; an admin raises the maximum, or the team makes the node need less |
| `evicted` | `resource` | the worker's ending is `evicted`: the pod's status reason is `Evicted`, from node resource pressure, or a scratch folder of a worker's Job that outgrew its size limit (`WORKER_SCRATCH_SIZE_LIMIT`), which a retry that writes as much outgrows again |
| `dbt_nothing_to_do` | `invalid` | the main container exited 0 with no container failing, and the log's last lines in the exit record show dbt's `Nothing to do`: nothing was built |
| `exit_code` | `task` | the main container exited non-zero, or an init container did (the main container then never ran, and the init container's exit code stands in for it) |
| `node_lost` | `infra` | the worker's ending is `node_lost`, or none of the above holds: no exit code was seen and the Job never reported success, so the pod left the API before its main container terminated |

Ten more reasons are decided before an attempt has a Job, by the dispatch handler, the dispatcher, the worker or the unanswered Run settler, which record the attempt failed at once:

| `failure_reason` | `failure_class` | Decided when |
|---|---|---|
| `invalid_node_type` | `invalid` | the dispatch names a node type the `node_type` vocabulary does not declare, or the type `unknown-external`, which is never run |
| `malformed_dispatch` | `invalid` | a field of the dispatch cannot run — a `known_status` other than `dispatched`, `queued` or `running`, a `job_name` that is not a Kubernetes name of 1 to 63 characters, an empty `image_tag`, a `timeout_seconds` below 1, a `memory_bytes`, `cpu_millicores` or `memory_kills` below 0, an unknown `operation`, a `dependents_check` on a node that is not a `dbt-seed` or with an unknown mode, engine family or a relation that is not `<schema>.<table>`, `overrides_full_refresh_setting` on a node that is not a `dbt-seed` or without a `dependents_check` — or no command builds the node, its `secret_ref` is not allowed, a dependents check's Job finds no `VALIDATION_IMAGE` configured, or the row's `job_params` cannot be read |
| `seed_full_refresh_undefined` | `invalid` | the dispatch is a `full_refresh` of a `dbt-seed` and the dbt-commands block that governs its project (its `projects.<name>` override, else `default`) defines no `seed_full_refresh` command; the message is `dbt-commands <block> defines no seed_full_refresh command`; recorded only for a dispatch `run-controller` knows as `dispatched`, of which no Run was written and so no Job exists; an acknowledged attempt is claimed from the tenant's worker instead, since its Job may have been made while the block defined the command |
| `full_refresh_undefined` | `invalid` | the dispatch is a `full_refresh` of a `dbt-model` (an operator's full refresh, or a Trino materialized view's rebuild below a seed or a Python node whose table was created again) and the governing block defines no `full_refresh` command; the message is `dbt-commands <block> defines no full_refresh command`; recorded only for a dispatch `run-controller` knows as `dispatched`, as for `seed_full_refresh_undefined` |
| `job_name_collision` | `invalid` | the dispatched Job name is another task's or attempt's: a Job of it exists for them (its labels differ, or it was made for another attempt), or the worker still holds the name for another attempt; the worker's exit record says `name_taken` |
| `create_failed` | `infra` | the attempt's Job could not be created: Kubernetes refused it on the worker's three tries (`launch_failed`), or the tenant has no registered worker once the launch's tries (3, with backoff) are spent |
| `recipe_refused` | `invalid` | the worker refused the attempt's recipe: before it created a Job (`worker_refusal` `recipe_unsupported`: a recipe version it does not know, or a part it cannot follow; `image_without_digest`: an image named by no sha256 digest; `image_not_allowed`: an image from no repository the worker's settings allow; `deadline_over_cap`: a deadline, the machine timeout included, over the worker's maximum; `job_size_over_maximum`: the node asks for more memory or CPU than the maximum Job size of its project, which an admin lowered after the node was promoted; `unknown_secret_role`: a secret role the worker's settings map to no Secret for the recipe's project; `folder_refused`: a container that does not carry every secret role of a container with a role writes a scratch folder that container reads; `stamp_refused`: the recipe names a stamp name for an output whose scratch folder a container without a secret role writes; `mask_missing`: a container that carries a secret role does not run its command under the `mask` the recipe's `mask-setup` step installed; `policy_refused`: a container that carries a secret role breaks the customer's policy file, by its image or its command), or before any container that reads the input ran (`stamp_mismatch`: a required input a container with a secret role reads does not match the stamp the worker made of it); its exit record carries the reason, and the message is the worker's (`refused (<rule>): ...` for every word but `recipe_unsupported`) |
| `worker_offline` | `infra` | the worker has not answered the attempt's Run (no acceptance, no exit record) 30 seconds after its start-by time, and the fault is on the worker's side (`model.UnansweredRun.Judge`): it had no connection at the start-by time, or it was connected and did not answer the Run sent to it (`the worker, connected since <time>, did not answer the Run sent to it`); the message is `worker offline since <time>`, or `the worker's connection opened at <time>, after the Run's start-by time <time>` for a worker whose current connection opened only later. An unsent Run is withdrawn (`withdrawn_because` `worker_offline`); a sent one gets a Stop of the attempt in the same transaction |
| `control_plane_unavailable` | `infra` | the worker has not answered the attempt's Run 30 seconds after its start-by time, and continuo's control plane kept the Run from it: the judgement came more than 30 seconds after the Run was due (execution-controller or Postgres was down then), the worker was connected since before the start-by time and the Run was never sent, or an instance holds the worker's lease without having renewed it, its lease having run out no more than 105 seconds ago. The message starts `continuo could not deliver the Run in time; it runs again`. An unsent Run is withdrawn (`withdrawn_because` `control_plane_unavailable`); a sent one gets a Stop. `run-controller` retries it without counting it against the task's retry budget |
| `attempt_lost` | `infra` | `run-controller` asked about an attempt it knows as acknowledged (`known_status` `queued` or `running`), and execution-controller holds no row of it: the tenant's worker, asked with a Claim (which names the attempt's Job for the worker to adopt), answers with the ending `unknown_attempt` while no stop was asked for, and a tenant with no worker has the attempt reported lost at once; an attempt an execution-controller of an earlier version started, which the claim pass hands to the worker, ends so too when the worker finds no Job it can adopt |

**An attempt the worker runs.**
The worker describes how each attempt it runs ended (see `components/worker.md`, "What it runs") in a `worker_ending` word, and execution-controller decides the same reasons from it (`model.ExitRecord.Facts`, `model.ReasonOfEnding`, held to `pkg/workerprotocol/testdata/endings.json`, the table of the Kubernetes endings the worker handles, which names the word, the failure reason and the message the attempt reports): a start error (`image_pull_failed`, `invalid_image`, `missing_config`, `image_user`, `create_failed`), the machine timeout, the start timeout and a deleted Job (`vanished`) are decided outright, the worker's own sentence (the record's platform text) as the message; a memory kill, an eviction, the deadline and a lost node (`out_of_memory`, `out_of_memory_at_maximum`, `step_out_of_memory`, `evicted`, `deadline_exceeded`, `node_lost`) are read by `Classify` after a decided reason (`ending_reason`); `none` and `killed_by_signal` leave the reason to the exit code; a word execution-controller does not know is logged and leaves the reason to the exit code.
Whether a stop ended the attempt is the worker's word, not a comparison of two clocks (`AttemptFacts.WorkerStop`): the ending `stopped`, `refused` with the refusal `run_fenced` (a StopRun of the run reached the worker before the Run), and, when a stop was asked for, `vanished` or `unknown_attempt` (the worker holds nothing of an attempt a StopRun names) end the attempt `stopped`, with no failure, and so do `refused` with `start_by_passed`, `clock_off` or `not_ready` when a stop was asked for; any other ending gives the attempt its own success or failure (`own_end`), even when the stop was asked for before the container ended by execution-controller's clock.
An attempt of a worker asked to stop whose worker stays offline is settled `stopped` once no pod of it can run (its start-by time plus the deadline its Run's recipe gave its Job (the machine timeout plus the start timeout plus the task's timeout) and 30 seconds): its report carries no failure and the error message `worker offline since <RFC3339 time>`.
A Run the worker refused because it arrived after its start-by time (`start_by_passed`) ran no Job: it fails `infra` / `worker_offline`, which run-controller retries, or ends `stopped` when a stop was asked for.
A Run the worker refused while its clock was more than 10 seconds off the database's (`clock_off`) ran no Job either: it fails `infra` / `worker_not_ready`, or ends `stopped` when a stop was asked for.
A Run the worker refused while it had no policy file that reads (`not_ready`: the ConfigMap is missing, or holds a file that cannot be read) ran no Job either: it fails `infra` / `worker_not_ready`, its message naming the check `policy_file` and the problem, or ends `stopped` when a stop was asked for.
A Run the worker refused while its customer had paused it, or while it could not tell whether they had (`not_ready`, the check `pause`), ran no Job either: it fails `infra` / `worker_not_ready`, its message `worker not ready: paused by the customer (…)`, which run-controller retries, each try counting against the task's retries, or ends `stopped` when a stop was asked for.
A Run the worker never answers fails `worker_offline` or `control_plane_unavailable` 30 seconds after its start-by time, with a Stop of the attempt written in the same transaction when the Run was sent, so the worker deletes a Job it created for it before the retry's Run, numbered after the Stop, starts.
A Job Kubernetes refused on every one of the worker's three tries is `create_failed` (`launch_failed`), and a Job name that is another task's or attempt's (a Job of it exists, or the worker still holds it) is `job_name_collision` (`name_taken`).
A main container that failed naming a full refresh, seed load macro or `seed_load_refused` reason on its termination message (continuo-dbt's refusal, the container's `message` in the record) gives the attempt that reason, kept only for an attempt whose dispatch runs that step (`Deployment.Observe`), and a dependents check that stopped a seed's load in `check` mode gives the reason its result block names, read from the result block the `dependents-check` init container's end carries (`model.ReadDependentsCheck`).
An init container of an empty run that failed and printed a result block gives the attempt the block's message, and its reason when it names one (`model.ExitRecord.FailureBlock`): dbt's own message of the node it could not build, which names no reason and so ends `exit_code`, or continuo-dbt's refusal (`empty_run_refused`).
The main container of an empty run fails its node with a result block too, whose reason (`table_not_built` when dbt left no table, `contract_too_small` when a column of the enforced dbt contract is too small for the model's SQL) is no `failure_reason`: the attempt ends `exit_code`, and the block's message, one line for each such column, is the attempt's.
Both failures are the release's own, so release-controller rejects it `validation_failed`, which is healable.
remediation's classifier has no pattern for the lines of a `contract_too_small` message, so the node is `unknown:unmatched` and is healed as any such node; each line names its model, so two models never share an error signature, and each is fixed in its own contract.
A release check warning is no error: it fails no attempt, has no class, and starts no fix.
The first init container that failed naming `compiled_code_unwritten` on its termination message gives the attempt that reason and that message, kept only for a compile whose failed container is its `compile` container, where continuo-dbt writes the compiled code archive (`Deployment.Observe`).
A tenant with no registered worker cannot be assigned an attempt of a task: its launch is tried again with the growing wait and fails `infra` / `create_failed` once its tries are spent.
A file the worker could not stage gives no reason of its own: a dbt task's parse cache is an optional input, so its attempt runs without it and records `parse_cache` `degraded` with why (`worker_file_state` `absent`, `refused` or `failed` on the exit record's file), and a stage-in step that fails on a required input ends the attempt as any init container that failed does.
A required input the worker refused because it does not match its stamp is the one exception: its exit record says `refused` with `stamp_mismatch`, so the attempt fails `recipe_refused`, `invalid`, which no retry can fix.

**Ending an attempt that cannot run.**
A start error is a condition Kubernetes never resolves by itself, the machine timeout bounds a Job whose pod gets no machine, and the start timeout a pod that has one and starts nothing; in all three cases the worker ends the attempt itself: it notes what it judged on the Job, deletes the Job with foreground propagation and seals its exit record once no pod of the attempt can run again (see `components/worker.md`, "Attempts").
The attempt is reported failed only once its exit record arrives, so the next attempt `run-controller` dispatches never runs beside the pod it replaces; its row holds its Job capacity until then.
execution-controller deletes no Job and reads no pod: the worker is the only part of continuo that talks to Kubernetes.

**A pod that does not stop.**
A pod that has not finished keeps its attempt open even when it carries a deletion timestamp or sits on a node that stopped reporting (phase `Unknown`), since its container may still be running: the worker seals no exit record until no pod of the attempt can run again, and a Stop it acts on logs every 60 seconds that it still waits, holding back every later intent (see `components/worker.md`, "Attempts").
The attempt's row keeps its Job capacity meanwhile.
When the pod's node is lost, `kubectl delete pod --force --grace-period=0` on the pod, in the worker's cluster, lets the attempt end.

**Facts only add.**
What execution-controller records of an attempt adds to the row's attempt facts and replaces none that says how the attempt ended (`AttemptFacts.Merge`), so the first reason decided stands.
A failed attempt's error message on its `failed` report is the log's (`reports.FailureMessage`) — a non-`success` result block's message, else the exit record's last lines — or, when the log gave none, the exit record's: the worker's own sentence for an ending it decided outright and for a container killed at its memory limit, else the deciding container's termination reason and message, else the record's platform text, or `the pod was gone before its main container terminated` for a `node_lost` nothing else explained (`model.FallbackMessage`).
A deciding container that exited non-zero and of which Kubernetes says only `Error`, with no message, gives `exited with code <N>` instead of that word (`ContainerEnd.endMessage`).
The exit record's message of an attempt that failed `deadline_exceeded` is execution-controller's own (`Deployment.RecordExit`), whatever the container or the worker said: a task's attempt says `stopped at its deadline: its timeout of 1 minute, plus the time its pod was given to start`, with the task timeout its dispatch carried in whole hours, minutes or seconds, since the pod's deadline is the start timeout plus the task timeout.
That of a release check leg's node, a schema Job, a dependents drop and an attempt rebuilt from a cancel that named no timeout is `stopped at its deadline` alone.
Every message `reports.FailureMessage` gives of such an attempt, a task's error message, a failed validation node's `detail` and a failed table check's `error_detail` among them, starts with that sentence even when its log gave a message, which then follows it on a new line.
That of an attempt that failed `oom_killed`, `oom_killed_at_maximum` or `step_oom_killed` starts the same way with the worker's sentence, which names the Job and its memory limit.

## catalog: writes, backups and restores

catalog's consumers classify two conditions of their own beside the shared classes:

| Condition | Class | Effect |
|---|---|---|
| A contract bundle the reader refuses, or one of another tenant or release than the promotion | permanent (`events.ErrPermanent`, from the contracts handler) | Dead-lettered; nothing is written for the message on the contracts group. A redrive after the bundle is fixed processes it |
| The live contracts folder's lease is held by another rewrite, or cannot be taken because a backup or a restore holds the tenant's lease (`ErrLiveFolderBusy` either way), or a write of the folder fails with an error other than an outage (an unreachable store or an S3 5xx is infrastructure, and the consumer pauses) | transient | The message ends with no marker after transaction A and is redelivered; the redelivery writes no contract change twice and rewrites the folder again. A failed write is counted in `continuo_catalog_live_contract_writes_total{outcome="failed"}` |
| The folder's `_index.json` exists and cannot be read (not JSON, another `schema_version`, a `written_at` that does not parse, or too large: `ports.ErrLiveIndexUnreadable`) | transient (nothing marks it permanent, so it is retried like a failed write) | `LiveFolder` logs an Error naming the key and the fix, and the rewrite fails. Every later rewrite fails the same way until an operator deletes the index object, after which the next rewrite puts every file again. The start-up rewrite (`RewriteAll`) reads the index the same way |
| A message names no tenant (`release.promoted:v1` envelope without `tenant_id`; a remediation entry without a `tenant_id` field) | permanent (`events.ErrPermanent`, from the parser) | Dead-lettered on its first delivery and acknowledged; nothing is written. A redrive of it is dead-lettered again, since its stored fields name no tenant either |
| A write finds the tenant's backup lease held by a backup or a restore (`uow.ErrWritesPaused`, from the unit of work's backup gate) | infrastructure (`neo4jinfra.IsUnavailable`) | The consumer pauses (1 s doubling to 60 s) and re-runs the same message once the lease ends; no delivery is counted and no dead letter is written |

A message whose marker its group already recorded is acknowledged without a write, and a `Write` that finds the marker recorded meanwhile by another delivery writes nothing and returns nil, so neither is an error.

The scheduled backup and `catalog-backup` report their outcomes as errors of `catalog/service/backup`, not as stream failures:

| Error | Meaning | Effect |
|---|---|---|
| `ErrSkipped` | Another backup or a restore holds the tenant's lease (`ports.ErrLeaseHeld` from `Acquire`) | The backup or restore does not start; a backup's upload is aborted. Counted `skipped`; `catalog-backup` exits 3 |
| `ports.ErrLeaseLost` | A renewal found the lease expired or held by another holder | The work is cancelled, the upload aborted, the lease released. Counted `failure`; exit 1 |
| `ErrStalled` | No record moved for 2 minutes | The same as a lost lease, so a stuck holder pauses the tenant's writes no longer than a crashed one |
| `ports.ErrBackupNotFound` | No backup is stored at the key a restore names | Nothing changes; exit 1 |
| `ports.ErrNotABackupKey` | A key outside `tenants/<tenant>/backups/catalog/<UTC second>.jsonl.gz` | Refused before anything is read; `catalog-backup restore` exits 2 |
| `ports.ErrInvalidTenant` | A tenant id that names no backup prefix: empty, `.`, `..` or one holding a `/` | Refused before anything is read or written; `catalog-backup take` and `list` exit 2 |
| `ErrPartialRestore` | A restore failed after it wiped the tenant's graph | The graph is partial and the migration has not run; the lease is released and the error logged at Error. Running the same restore again repairs it, since a restore always wipes first; exit 1 |

Any other failure of a backup (the store refuses the upload, the graph changed under the counts, a value the file format cannot carry) is counted `failure`, aborts the upload and releases the lease, so nothing is stored; the next slot runs as usual.

## Failed-log erasure

The `FailedLogErasure` service of execution-controller, catalog, release-controller, agent-remediation and run-controller answers these gRPC codes, and `continuo erase` stops at the first one it receives (flow 24 of `03-sequence-flows.md`).
Every call is idempotent, so the admin runs the same command again once the cause is gone.

| Condition | Code | Effect |
|---|---|---|
| An empty `reason`, a `tenant_id` that is not the caller's tenant, an empty list, or a malformed attempt or precedent reference | `INVALID_ARGUMENT` | Nothing is erased; the command line exits with `usage` |
| A tenant's failed-log erasure while one of its workers is connected or one of its attempts or leg nodes has not ended (execution-controller), one of its runs has not ended (run-controller), or one of its rounds of fixing a rejected release still runs (agent-remediation); a named attempt that has not ended; a backup or restore that holds the tenant's backup lease (catalog) | `FAILED_PRECONDITION`, naming what still runs | Nothing is erased by that call; the dry run meets it first, so no component has erased anything either |
| An attempt or failure precedent the component does not hold | none | Skipped; it counts nothing |
| A failure of the component itself, such as an object store or database that does not answer | `INTERNAL` | The call stops where it is; what it erased stays erased, and the same call finishes the rest |

## Component startup: waiting for Postgres

A component that keeps a Postgres database opens it through `pkg/db.Connect`, which waits for the server before anything else depends on it.
`pkg/db.isStartupRetryable` decides each failed attempt:

| Failure | Decision |
|---|---|
| A refused, reset, dropped or unanswered connection, an unresolvable host, or an attempt past its 5-second limit | Retried: no server answered yet |
| `57P03` `cannot_connect_now`, `53300` `too_many_connections` | Retried: the server answered and cannot serve yet |
| Any other server reply, such as `28P01` wrong password or missing role, `3D000` missing database, `28000` no matching `pg_hba` entry | The component exits 1 at once |
| A failure outside the connection, such as an unreadable `POSTGRES_PASSWORD_FILE` or a TLS setup the server refuses | The component exits 1 at once |

The wait starts at 250 ms between attempts and doubles up to 10 s, logging each retry at warning level, within a 5-minute budget.
When the budget runs out the component exits 1 with the last failure, and a shutdown signal during the wait exits 0.
`pkg/startupwait.Wait` holds the loop, which `pkg/redis.WaitForRedis` shares with its own classification.
Readiness stays false and `/livez` answers throughout, since the health server and its startup gate come up first.

## See also

- `docs/arch/03-sequence-flows.md` §3 (the retry and terminal-failure flow,
  including an attempt that cannot run), §8 (the attempt reconcile and stalled
  runs), and §9 (single-node run, including the full-refresh refusal).
- `docs/arch/04-component-ownership.md` (per-component invariants under
  catalog, execution-controller, and topology-controller).
- `docs/arch/components/execution-controller.md` ("The worker's attempts": how an
  attempt goes to the worker and how it settles; "How an attempt ended" and
  "Attempt facts": the rules that decide an attempt and what is kept of it;
  "Worker port": the exit record and the Claim).
- `docs/arch/components/run-controller.md` (run planning, the `runplan` selectors and
  the run-creating RPCs, in full).
- `docs/arch/components/remediation.md` (full remediation component documentation).
- `docs/arch/components/catalog.md` ("Unit of work and the backup gate", and "Backup: the scheduled backup and the restore").
