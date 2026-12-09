# worker
One sentence per line, so git merges edits to different sentences.

## Purpose

`worker` is the component that runs continuo's Jobs where the data lives.
It holds its connection to `execution-controller` (it registers, keeps its identity, renews its certificate, says Hello, exchanges heartbeats and checks the epoch of its lease) and runs every attempt of a task `execution-controller` hands it (a dbt task's run, test, build and full refresh, a seed load that runs continuo-dbt, a seed load with a dependents check, and a Python node's run or build, whose `python-job` container runs `continuo-runtime run`): it acts on each Run intent, creates the attempt's Job from its recipe, follows it to its end and sends one sealed exit record; it ends an attempt when asked to stop it, tells what it holds of an attempt when asked to claim it, and after every Welcome lists every attempt it holds in a snapshot, so a dropped connection, a restarted pod or a lost Job loses no attempt.
Every other Job kind runs on `execution-controller`'s own path.

It is responsible for:
- making its own private key, which never leaves it, and registering with a registration token to get a certificate that names its tenant and its id
- keeping its key and certificate in its identity Secret, so a restarted worker pod is the same worker
- holding one connection to `execution-controller`'s worker port, with mutual TLS, tunnelled through the forward proxy `HTTPS_PROXY` names, and connecting again with a growing wait when it fails or closes
- noticing a proxy that opens its traffic, and naming it in its log, on its status endpoint and in its metrics
- saying Hello on the control stream and keeping it alive with heartbeats, estimating its clock offset from `execution-controller`'s heartbeat and reporting it
- serving its own metrics, for the company that runs it
- renewing its certificate on the connection before it expires
- refusing any message from an `execution-controller` instance that lost the worker's lease, by the epoch it carries
- leaving when `execution-controller` asks it to, and connecting again after the delay it names
- acting on Run, Stop, StopRun and Claim intents in number order and keeping its "done up to"
- listing every attempt it holds, with the exit records that wait to be stored, in a snapshot it sends first after each Welcome
- creating the Job a recipe describes, or adopting one of the same name and labels, in its own namespace
- following each Job with live reads, and ending an attempt that cannot start, does not start within its start timeout, runs past its deadline or execution-controller asked it to stop, noting what it judged on the Job before it deletes the Job
- describing how each attempt ended in a word of the `worker_ending` vocabulary, sealing its exit record on the Job, delivering its log, and sending the record until `execution-controller` stores it
- deleting a finished Job once its exit record is stored and the debugging window passed

It never decides what an ending means and never chooses its tenant: the tenant is the one its certificate names.

**Runtime**: Go component, no database, no Redis, no S3.
It creates, watches, annotates and deletes Jobs labelled `continuo.dev/worker=<WORKER_ID>`, reads their pods and their logs, and reads and writes two Kubernetes Secrets by name, all in `K8S_NAMESPACE`, through the Kubernetes API (`KUBECONFIG` when set, the pod's ServiceAccount otherwise; in the pod it reaches the API server directly, whatever `HTTPS_PROXY` says).
HTTP on port 8097 (`HTTP_PORT`: `/health`, `/ready`, `/livez` and `/status`), Prometheus on `METRICS_PORT` (default 9464). gRPC client of `execution-controller`'s worker port (`EXECUTION_CONTROLLER_ADDR`).

## Package Structure

| Layer | Package | Contents |
|---|---|---|
| Domain | `worker/domain/identity` | `Identity` (key and certificate, PEM), `NewKey` (ECDSA P-256, PKCS #8), `CertificateRequest`, `RegistrationNeeded` (no usable key or certificate, a certificate not for the key or for another worker, or an expired one), `RenewalDue` (a third or less of the certificate's validity left, not expired), `TLSCertificate` |
| Domain | `worker/domain/epoch` | `Guard`: the highest epoch of the worker's lease seen, from Welcome and intents, across connections; `ErrOlder`, `ErrBeforeWelcome` |
| Domain | `worker/domain/reconnect` | `Delay`: the wait before the next connection |
| Domain | `worker/domain/protocol` | the worker's model of the messages: `Hello`, `CheckResults`, `Heartbeat`, `Welcome`, `Intent` (with its `Run`: the attempt, the start-by time and the recipe, `pkg/recipe`, its `Stop` or its `Claim`: the attempt, or its `StopRun`: the run and the attempts it names), `Progress` (with its snapshot mark), `SnapshotDone`, `ContainerRunning`, `ExitStored`, `Leave`, `Renew`, `Certificate`, `Refusal`, `Registered`, `Outgoing`, `Incoming` |
| Domain | `worker/domain/attempt` | `Observation` (what a live read shows of a Job and its pods: `Started`, `MainRunningSince`, `Ended`, `StartError`, `StartTimeoutText`, `Ending`, `ContainerEnds`), `Judged` (how the worker judged an attempt it ended itself; `Bounded` keeps its text within the platform text's budget), `Record` (the exit record; `Sealed` sets its digest), `Printed` (the result block and the last lines of a log), `Ledger` ("done up to") |
| Application ports | `worker/service/ports` | `Carrier` (`Register`, `Open`), `Stream` (`Send`, `Recv`, `Close`, `Deliver`), `Jobs` (`Create`, `Observe`, `Delete`, `ReadLog`, `Judge`, `Seal`, `MarkStored`, `List`, `Changes`; `ErrNameTaken`, `HeldJob`, which carries the Job's run from its `run-id` label), `Files` (`DeliverLog`), `Attempts` (`DoneUpTo`, `Welcomed`, `Snapshot`, `Take`, `Stored`, `Out`: what the connector hands the attempts and sends for them), `IdentityStore` (`Load`, `Save`), `RegistrationSource` (`Load`), `Observer` (`Connection`, `ConnectionOpen`, `IntentTaken`, `ClockOffset`: what the connection does, for the worker's metrics), `Status` (`ConnectionOpen`, `Problem`: what the worker shows about its connection), `ConnectionResult` and `ConnectionResults` (`welcomed`, `refused`, `failed`, `inspected`), `ErrCertificateRefused`, `InspectedError` (address, proxy, issuer: a proxy opened the traffic), `AuthorityChangedError` (address, issuer: the worker certificate authority changed) |
| Use case | `worker/service/connector` | `Connector.Run`: register when needed, open the control stream, Hello, Welcome, the snapshot, heartbeats, certificate renewal, the epoch check, Leave, back-off; it hands intents and ExitStored to `ports.Attempts`, sends what they hand back, and delivers logs on the open connection (`DeliverLog`, its `ports.Files`) |
| Use case | `worker/service/attempts` | `Owner`: acts on intents, owns each attempt from its Run to the deletion of its Job (`Restore`, `Run`, `Snapshot`) |
| Concrete implementations | `worker/adapters/grpccarrier` | `Carrier` over `worker.v1.WorkerConnection` (`pkg/proto/worker/v1`): TLS trusting only the worker certificate authority (the handshake starts at TLS 1.2, so a proxy's certificate is read whatever it speaks, and only a TLS 1.3 connection opens), explicit keepalive and message size limits (`pkg/workerprotocol`), the mapping of each message to and from protobuf, of a refused certificate (`UNAUTHENTICATED`, a TLS certificate alert) to `ErrCertificateRefused`, and of a server certificate the worker certificate authority did not sign to `InspectedError`, or to `AuthorityChangedError` when it names that authority as its issuer |
| Concrete implementations | `worker/adapters/k8sjobs` | `Jobs` (`ports.Jobs`) over the Kubernetes API: `JobOf` builds the Job of a recipe, `Watch` runs informers on the worker's Jobs and pods for `Changes`, and the worker's notes live in annotations |
| Concrete implementations | `worker/adapters/k8ssecrets` | `Secrets`: the identity Secret (`tls.key`, `tls.crt`; get, update) and the registration Secret (`token`, `ca.crt`; get) |
| Concrete implementations | `worker/adapters/http` | the health server and `Status` (`ports.Status`), which serves `/status` |
| Concrete implementations | `worker/adapters/metrics` | `Metrics`: the worker's own series (`ports.Observer`) |
| Wiring | `worker/main.go`, `worker/config` | configuration, the Kubernetes client, the connector as a tracked goroutine |

`service/*` imports no `adapters/*` package and no gRPC or proto package (`TestServiceHandlersDoNotImportAdapters` guards `worker/service`), and `domain/*` carries no `json:` tag.

## Configuration

| Variable | Meaning |
|---|---|
| `EXECUTION_CONTROLLER_ADDR` | `host:port` of `execution-controller`'s worker port (required) |
| `EXECUTION_CONTROLLER_SERVER_NAME` | the name `execution-controller`'s certificate must carry; the address's host when unset |
| `WORKER_ID` | the worker's id (default `worker`) |
| `K8S_NAMESPACE` | the namespace of its two Secrets and of the Jobs it creates (required) |
| `JOB_SERVICE_ACCOUNT` | the ServiceAccount, with no permissions, every Job pod runs under (required) |
| `JOB_TTL_SECONDS` | how long a finished Job is kept once its exit record is stored, whole seconds from 60 to 604800 (default 1800) |
| `WORKER_IDENTITY_SECRET`, `WORKER_REGISTRATION_SECRET` | the names of its identity and registration Secrets (required) |
| `WORKER_JOB_CAPACITY` | the Jobs it offers to run at once, 1 to 10000 (default 50) |
| `CONTINUO_VERSION` | its release version, empty for a build that is no release |
| `HTTPS_PROXY` (or `https_proxy`) | the forward proxy of the connection to `execution-controller`: `http://[user:password@]host:port` or `host:port`, the port from 1 to 65535; any other value (another scheme, no port or one out of range, a path, a query) stops it at startup, without repeating the value. Unset: it dials directly. `HTTP_PROXY` alone is not followed |
| `NO_PROXY` (or `no_proxy`) | hosts, domains, addresses and CIDR ranges it reaches directly; a loopback address and `localhost` never go through the proxy |

A missing or invalid value stops it at startup, naming the variable.

## Connection

1. **Identity.**
   Before each connection the connector loads its identity.
   It registers when the identity has no usable key or certificate, when the certificate is not for the key or names another worker id than `WORKER_ID`, when the certificate has expired, or when `execution-controller` refused the certificate on the last connection.
   So an open-source worker whose certificate expired while it was down, or whose identity Secret was lost, registers again with the standing token, with no human step.
   Registering keeps a key the worker already has, makes a new one only when it has none, sends `Register` (worker id, token, certificate request) showing no certificate, and saves the certificate it gets.
   A refused registration is logged with its reason and counts as a failed connection.
2. **Hello.**
   It opens `Attempts` showing its certificate and sends Hello: its id, version, protocol and recipe versions, Job capacity, its "done up to" (the `Ledger`'s: the higher of the number it acted on and the one it was last welcomed with, held below a Run whose record waits to be stored; 0 for a new process), its readiness (not ready, naming the failed check `clock`, while the clock offset it measured on an earlier connection is more than 10 seconds off; ready otherwise) and the clock offset it measured on an earlier connection of the process (none on its first).
   Hello lists no attempts.
3. **Welcome.**
   It waits up to 45 seconds for Welcome.
   A refusal is logged with its reason, message and version to upgrade to, and counts as a failed connection; the worker speaks protocol 6, the version whose workers write the single keys of Secrets a recipe names into the Job (protocol 5 drops them, protocol 4 also drops each init container's result block in the exit record, protocol 3 ignores a StopRun), so `execution-controller` refuses a worker that speaks only an older one (`protocol_unsupported`, naming the version to upgrade to).
   A Welcome whose epoch is older than the highest the worker has seen on any connection, and an intent that arrives before Welcome, are logged and close the connection, which counts as a failed one.
4. **Snapshot.**
   Right after Welcome, and ahead of everything else, the connector sends the worker's snapshot (`ports.Attempts.Snapshot`): for every attempt the worker holds, in the order of the attempts' ids, one Progress marked as snapshot (its `accepted_intent` and, once reported, the main container's start), followed by the attempt's exit record when one is sealed and `execution-controller` has not stored it; a record with no Job (a Run that got none, an attempt whose Job vanished, or a Claim's unknown attempt) is listed by a Progress that names no accepted intent, since the worker does not tell the two apart, and then sent.
   SnapshotDone ends it.
   The sender goroutine sends it whole and in order, however many messages it holds, and everything the owner queues meanwhile goes after SnapshotDone.
   `execution-controller` sends no intent before it has handled SnapshotDone, and fails an attempt it holds as accepted, with no exit record, that the snapshot does not list.
5. **Heartbeats.**
   After Welcome it sends a heartbeat every 15 seconds, through a sender goroutine, so a send that blocks never keeps it from closing the stream at the silence limit.
   Each heartbeat from `execution-controller` carries the database's clock, and the first arrives right after Welcome, before any intent; the worker notes the offset from its own clock on a `domain/clock.Gauge` it shares with the attempt owner.
   While the offset is more than 10 seconds either way (`workerprotocol.ClockOffsetLimit`, `clock.Reading.Off`; an offset not measured yet is not off) the worker is not ready: it warns once, reports readiness false with the failed check `clock`, and the owner refuses every Run with `clock_off`; it logs when the clock is back within the limit.
   It reports its clock offset (its clock minus the database's) in a `CheckResults` message, with its readiness, when it first measures one on the connection and whenever the offset moves by 1 second or more from what it last told the connection, Hello included.
   After 45 seconds with no message it closes the stream.
6. **Epochs.**
   Every intent carries the epoch of the `execution-controller` instance that sends it.
   The worker keeps the highest epoch it has seen, from Welcome and from intents.
   An intent with an older one is logged, not acted on and not counted in "done up to", and closes the connection that carried it; the instance that holds the lease sends it again.
   An intent at a current epoch goes to the attempt owner, which acts on intents in number order; an intent that carries none of Run, Stop and Claim asks for nothing this worker knows.
7. **Renewal.**
   Once a third or less of its certificate's validity is left (from Welcome, checked again at every heartbeat), it sends a certificate request signed by the key it keeps.
   It saves the certificate it gets beside that key, for its next connection.
   A request with no answer within the silence limit (45 seconds) is asked again.
   Renewal stops on that connection, logged, when execution-controller refuses it, or when the request cannot be made or the renewed certificate cannot be saved.
8. **Leave.**
   On Leave it logs the reason (`shutdown`, `connection_max_age`) and closes the connection.
9. **Proxies.** gRPC follows `HTTPS_PROXY` and `NO_PROXY` and opens the connection through the proxy with `CONNECT`, so the proxy only passes the encrypted bytes on and `execution-controller` records the proxy's address as the connection's source.
   The worker trusts only the worker certificate authority, and opens only a TLS 1.3 connection; its handshake starts at TLS 1.2, so the certificate of a proxy that speaks no TLS 1.3 is still read.
   When a TLS handshake refuses the server's certificate, the carrier checks the chain it received against that authority alone, ignoring the name and the validity period: a chain the authority does not sign comes from someone else, a proxy that opens the traffic, and `Register` or `Open` returns `InspectedError` instead of the gRPC error.
   A chain the authority does not sign but in which a certificate names the worker certificate authority as its issuer comes from an authority that changed under the same name (the chart generates a new one under the same name), not from a proxy: `Register` or `Open` returns `AuthorityChangedError`, and the worker logs at error level and shows as its problem `the certificate of <address> names the worker certificate authority "<issuer>" but another key signed it: the worker certificate authority changed, so put its current ca.crt in the worker's registration Secret`, counting the connection as `failed`.
   A chain the authority signs but that carries another name or has expired is a setting to fix and stays an ordinary failed connection.
   For an `InspectedError` the connector logs, at error level, `a proxy inspects traffic to <address>; add it to the inspection exclusion list (proxy <host:port>; the certificate received is issued by "<issuer>")`, tells its observer the result `inspected` and its status the problem, does not register again (its certificate never reached `execution-controller`) and keeps connecting with the growing wait.
   The problem clears after any other outcome of a connection.
10. **Reconnecting.**
    It always closes its connection before it opens a new one, so a message on an old connection after a newer one took the lease can only come from a second process holding its key.
    After a connection that was welcomed closes, it waits `Delay(0)` (0.5 to 1 second); after each connection in a row that failed or was refused, the step doubles up to 60 seconds, and the wait is a random point in the upper half of the step.
    After Leave it waits the delay Leave names instead, at most 60 seconds.

## Attempts

The attempt owner (`service/attempts.Owner`) runs every attempt from its Run intent to the deletion of its Job.

1. **Restore.**
   At start-up it lists the Jobs labelled with the worker's id and reads their notes (annotations `continuo-worker/attempt`, `intent`, `start-timeout-seconds`, `deadline-seconds`, `stop-on-start-error`, `judged`, `exit`, `exit-stored-at`): a Job whose exit record is sealed and not stored is kept as a record to send, which the snapshot lists after Welcome, and a Job without a record is followed again, with what the worker judged of it before it deleted it.
   A pod that is replaced therefore takes its "done up to" from Welcome, finds its Jobs by their labels, reads their notes and follows their running containers again.
2. **Intents.**
   It acts on intents one at a time, in the order they arrive, and skips one at or below the number it acted on.
   Welcome raises that number to the "done up to" `execution-controller` saved.
   An intent is a Run, a Stop, a StopRun or a Claim.
3. **A Run.**
   A Run whose recipe's `run-id` label names a run a StopRun stopped (see StopRun) is refused with `refused` and `run_fenced`, and creates no Job.
   While the worker's clock is more than 10 seconds off the database's, every Run is refused with `clock_off` and creates no Job, its platform text naming the offset (`worker not ready: its clock is 15s ahead of continuo's database clock, more than 10s off`), unless the worker already follows the attempt's Job, since it cannot judge a start-by time.
   A Run that arrives after its start-by time, by the worker's own clock, is refused with `start_by_passed` and creates no Job, unless the worker already follows the attempt's Job (a Run sent again after a reconnect), which it reports accepted: no Run that reaches it after its start-by time starts a Job, which execution-controller's offline settle counts on, and which lets execution-controller fail a Run still unanswered 30 seconds after its start-by time without the worker starting it later.
   Creating the Job of an attempt it does not follow yet obeys the same bound: no creation try starts after the start-by time, and the Run is then refused with `start_by_passed`, unless an earlier failed try left a Job of the attempt in Kubernetes, which the worker adopts.
   A try has no time limit of its own, so a Job may still be created some time after the start-by time.
   A try already under way is never cut, since Kubernetes could still save a Job whose request the worker gave up on and nothing would delete it; a Job such a try creates after the start-by time is accepted, or, when execution-controller has already failed the attempt unanswered, deleted by the Stop it wrote, which reaches the worker before the retry's Run.
   A recipe it cannot follow (`pkg/recipe.Recipe.Check`: another recipe version, no main container or more than one, a container without a name or image, an unknown profile, a secret key without an environment name, a Secret or a key, or setting a variable the container already sets, a mount of an unknown scratch folder, its own label set by the recipe) is refused with `refused` and `recipe_unsupported`.
   Otherwise it creates the Job (`k8sjobs.JobOf`): the recipe's labels plus `continuo.dev/worker=<WORKER_ID>` on the Job and its pod, its notes, `backoffLimit` 0, the recipe's deadline as `activeDeadlineSeconds`, Kubernetes' own time-to-live a week past `JOB_TTL_SECONDS`, a pod that never restarts under `JOB_SERVICE_ACCOUNT` with no token mounted and the Restricted settings, an emptyDir per scratch folder, each container's profile (`nonroot`, `base`, `base_writable_root`), and each container's plain environment values followed by each secret key of the recipe (a python-csv node's two storage keys) as a value read from that key of that Secret (`secretKeyRef`), so the worker writes only names and never reads a value; a Secret or key that does not exist keeps the pod from starting, `missing_config`.
   A Job of the name that carries every label of the recipe and the worker's is adopted; one that carries others is `name_taken`.
   Kubernetes refusing the Job three times, 1 and 2 seconds apart, is `launch_failed`.
   A Run whose attempt already has a sealed record has the record sent again.
   Once the Job exists it sends Progress (the attempt, `accepted_intent`, "done up to").
4. **Following.**
   It reads each held Job and its pods live when the watch reports a change, and every 5 seconds.
   It reports the main container's start once (Progress with `running`).
   A Job whose recipe stops on a start error and whose container waits on one that never resolves (`ErrImagePull`, `ImagePullBackOff`, `InvalidImageName`, `CreateContainerConfigError`, `CreateContainerError`), a Job whose pod started no container within the start timeout (counted from the Job's creation, also for a Job it adopted or found again after a restart), and a Job 30 seconds past its deadline that Kubernetes has not stopped, are ended: it notes the judgement on the Job (`continuo-worker/judged`: the word and its text, the text bounded as the record's platform text is), then deletes the Job (foreground, so its pods go first); nothing is deleted while the note cannot be written, and both are tried again at the next check while the Job stands, so a worker that restarts between the two deletes the Job and ends the attempt with the word it noted.
   It keeps the word it judged (`image_pull_failed`, `invalid_image`, `missing_config`, `image_user`, `create_failed`, `start_timeout`, `deadline_exceeded`) with Kubernetes' text, or the image-user sentence.
5. **Ending.**
   Once no pod of the attempt can run again and the Job finished, is being deleted or is gone, it reads the main container's log and the log of each init container that ran (`Jobs.ReadLog` names the container), delivers the main container's log (`Deliver` on the control stream's connection, trying again for at most 2 minutes, then the record goes without it) and builds the record: the word (what it judged; else `deadline_exceeded` for the Job's `DeadlineExceeded`, `out_of_memory` for an `OOMKilled` deciding container, `evicted`, `killed_by_signal` for exit 137 or 143, `none` for any other exit or a Job that succeeded, `vanished` for a Job someone else deleted (its text, when no pod says anything, is `the Job is gone from Kubernetes and nothing seen of the attempt shows how it ended`), `node_lost` otherwise), the pod's text, every container's end, the main container's output bytes, the log's location, the main container's result block and its last 50 lines with every long run of rows cut (`pkg/rowdump`, which never cuts an error line), on each init container's end the result block it printed (how a seed's dependents check findings reach `execution-controller`), and a digest.
   The free text is bounded in escaped bytes so the sealed record stays far below Kubernetes' 256 KiB of annotations: last lines 32 KiB, platform text 8 KiB, each container's message 2 KiB, a result block over 96 KiB left out with a note, and the init containers' result blocks kept, in the order the containers run, while together they fit what the main container's block leaves of 128 KiB (at least 32 KiB), each one that does not fit left out with a note naming its container (`execution-controller` then has no findings of that container and judges the attempt by its exit code).
   It seals the record on the Job (`continuo-worker/exit`) and sends it.
6. **Stop.**
   A Stop names an attempt.
   The worker judges the attempt it follows `stopped` (text: execution-controller asked the worker to stop the attempt), notes it and deletes its Job, then waits, reading the Job every 500 milliseconds, until no pod of the attempt can run again, however long that takes (it logs every 60 seconds that it still waits), before it acts on the next intent, so a Run numbered after a Stop never starts work beside a pod the Stop is still ending.
   The attempt then ends through the normal path, and its exit record says `stopped`.
   An attempt whose container already ended before the Stop reached the worker (the main container exited, an init container failed, or the Job finished: `attempt.Observation.Decided`) is not judged and its Job is not deleted: it keeps its own result, and the worker still waits until no pod of it can run.
   An attempt whose record is sealed has it sent again.
   An attempt the worker does not follow is looked up in Kubernetes (the Jobs are listed until Kubernetes answers): a Job that exists after all is followed and stopped, one whose record is sealed has the record sent, and an attempt of which Kubernetes holds nothing needs nothing, so only the worker's "done up to" moves.
   The "done up to" stays below a Stop until its pods are gone, so a worker that restarts meanwhile is sent the Stop again.
7. **StopRun.**
   A StopRun names a run and the attempts of it `execution-controller` awaits an exit record of.
   The worker remembers the run as stopped, in memory, for 24 hours (a cleanup forgets an older one), so a later Run of it is refused with `run_fenced`.
   It stops, as a Stop does, every attempt the StopRun names and every Job labelled with the run: the attempts it follows of that run, and the Jobs Kubernetes lists with the label `run-id=<run>` (listed until Kubernetes answers).
   It deletes every such Job first, each judged `stopped` and noted on the Job before its deletion, then waits until no pod of any of them can run again before it acts on the next intent; its "done up to" stays below the StopRun until then.
   An attempt whose container already ended keeps its own result, as under a Stop, and one whose record is sealed has it sent again.
   A named attempt the worker holds nothing of (no Job, no record) is answered with a record whose ending is `unknown_attempt` and whose intent is the StopRun's number, which waits to be stored like the record of a Run that got no Job; "done up to" stays below the StopRun until every such record is stored.
8. **Claim.**
   A Claim names an attempt, and starts nothing.
   For an attempt the worker follows it sends Progress (not marked as snapshot): `accepted_intent`, the main container's start when reported and the "done up to".
   For an attempt whose record waits to be stored it sends the Progress of the Job, if it has one, and the record.
   For an attempt it does not follow, it lists its Jobs for one of the attempt: a Job with a sealed record (one kept for the debugging window after the record was stored) gets its Progress and the sealed record, which then waits to be stored like any sealed record (the snapshot lists it, and it is sent again every 30 seconds until `execution-controller` answers); a Job with none is followed from then on and reported.
   For an attempt it holds nothing of it answers with a record whose ending is `unknown_attempt`, which waits to be stored like the record of a Run that got no Job, so "done up to" stays below the Claim until `execution-controller` stores it.
   A listing that fails three times, 1 and 2 seconds apart, leaves the Claim pending, logged: the worker's "done up to" is held below its number, so a worker that restarts meanwhile is sent the Claim again, and the Claim is answered at the next check that can list the Jobs.
9. **Records and "done up to".**
   A record is listed in the snapshot after every Welcome and sent again every 30 seconds until `execution-controller` answers ExitStored; then a Job is noted stored (`continuo-worker/exit-stored-at`) and deleted once `JOB_TTL_SECONDS` passed.
   A Run that got no Job (`refused`, `name_taken`, `launch_failed`) has no Job to note it on: its record carries the worker's "done up to", which may cover the Run itself, and the "done up to" the worker reports stays below that Run until the record is stored, so a record never stored makes `execution-controller` send the Run again, and the worker answers it again.
   A snapshot taken while an attempt is acted on or ended lists it wholly or not at all: the owner registers the attempt before it queues its message, and builds the snapshot in one critical section.

## Metrics

It serves its own series on `METRICS_PORT` (default 9464), which the connector tells through `service/ports.Observer`: `continuo_worker_connection_open` (1 while it holds a connection `execution-controller` welcomed), `continuo_worker_connections_total` by `result` (`welcomed` at Welcome, `refused` when `execution-controller` answered a refusal, `failed` when the connection could not be opened or ended before Welcome, `inspected` when a proxy opened the traffic; every result exported from the start), `continuo_worker_intents_taken_total` (intents taken at a current epoch) and `continuo_worker_local_clock_offset_seconds` (its clock minus the database's, registered with the first offset it measures).
So a company's own Prometheus can watch the worker without trusting `execution-controller`.

## Status endpoint

`GET /status` on `HTTP_PORT` answers 200 with `{"component": "worker", "connection": ..., "proxy": ..., "problem": ...}`: `connection` is `open` while it holds a connection `execution-controller` welcomed and `closed` otherwise, `proxy` the host:port of the proxy it dials through (never its credentials; absent when it dials directly), and `problem` the `InspectedError` or `AuthorityChangedError` message after each connection that ended with one (absent otherwise).
A proxy that opens the traffic keeps the connection from ever opening, so `execution-controller` cannot report it: the worker's own log, this endpoint and its metrics do.

## Deployment

The chart installs it as the Deployment `worker` (one replica, `Recreate`, so the old pod stops before the new one connects), with `worker.proxy.httpsProxy` and `worker.proxy.noProxy` as `HTTPS_PROXY` and `NO_PROXY` when set, with the ServiceAccount `worker`, whose Role allows `get` and `update` on `<release>-worker-identity`, `get` on `<release>-worker-registration`, `create`, `get`, `list`, `watch`, `patch` and `delete` on `jobs`, `get`, `list` and `watch` on `pods`, and `get` on `pods/log`, and nothing else.
It reads `JOB_SERVICE_ACCOUNT` and `JOB_TTL_SECONDS` from the shared ConfigMap.
The identity Secret is rendered with no data, so an upgrade never touches what the worker wrote. docker-compose runs the `worker` container (its dev image, behind the `worker-dev` profile, so a plain `docker compose up` skips it) with a kubeconfig against the kind cluster, its process started by hand like `execution-controller`'s there. docker-compose passes `WORKER_HTTPS_PROXY` and `WORKER_NO_PROXY` to it as `HTTPS_PROXY` and `NO_PROXY`.
The e2e suite deploys the worker's prod image (`worker/Dockerfile.prod`, a static binary on alpine) into kind beside `execution-controller` (`tests/e2e/k8s/worker-deployment.yaml`, its Secrets from `scripts/worker-pki.sh`), its connection tunnelled through the forward proxy `worker-proxy` (`tests/e2e/k8s/worker-proxy.yaml`), whose second port opens the traffic for the test of an inspecting proxy.
