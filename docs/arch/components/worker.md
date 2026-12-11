# worker
One sentence per line, so git merges edits to different sentences.

## Purpose

`worker` is the component that runs continuo's Jobs where the data lives.
It holds its connection to `execution-controller` (it registers, keeps its identity, renews its certificate, says Hello, exchanges heartbeats and checks the epoch of its lease) and runs every attempt `execution-controller` hands it (see "What it runs"): it acts on each Run intent, creates the attempt's Job from its recipe, follows it to its end and sends one sealed exit record; it ends an attempt when asked to stop it, tells what it holds of an attempt when asked to claim it, and after every Welcome lists every attempt it holds in a snapshot, so a dropped connection, a restarted pod or a lost Job loses no attempt.
The files its Jobs read and write go through it (staging: see "Staging"), so no pod of its Jobs needs continuo's storage keys for them, and only `execution-controller` knows where a file is stored.
It stamps every file a Job of its cluster produces as it stages it out, with a key only it holds, and gives a container that reads a Secret only files whose stamp matches, so a file changed on continuo's side never runs with the tenant's login (see "Stamps").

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
- creating the Job a recipe describes, or adopting one of the same name and labels, in its own namespace, with a stage-in step before the recipe's containers and, for a recipe with outputs, a stage-out step after them
- serving its file port to the pods of its Jobs, through links that name one Job, one file and one direction; asking `execution-controller` for each input (`Fetch`), keeping one disk copy of an input that never changes, and handing each output to `execution-controller` (`Deliver`) once the attempt ended
- making a stamp key at every registration, which never leaves it; stamping every output it hands over; serving an input a container with a Secret reads only once its stamp matches (`stamp_mismatch` otherwise); and refusing a recipe in which a container that does not carry a Secret writes a folder a container with that Secret reads (`folder_refused`), outside a fix's release check
- following each Job with live reads, and ending an attempt that cannot start, does not start within its start timeout, runs past its deadline or execution-controller asked it to stop, noting what it judged on the Job before it deletes the Job
- describing how each attempt ended in a word of the `worker_ending` vocabulary, and what became of each file its recipe names in a word of the `worker_file_state` vocabulary, sealing its exit record on the Job, delivering its log, and sending the record until `execution-controller` stores it
- deleting a finished Job once its exit record is stored and the debugging window passed

It never decides what an ending means and never chooses its tenant: the tenant is the one its certificate names.

**Runtime**: Go component, no database, no Redis, no S3.
It creates, watches, annotates and deletes Jobs labelled `continuo.dev/worker=<WORKER_ID>`, reads their pods and their logs, and reads and writes two Kubernetes Secrets by name, all in `K8S_NAMESPACE`, through the Kubernetes API (`KUBECONFIG` when set, the pod's ServiceAccount otherwise; in the pod it reaches the API server directly, whatever `HTTPS_PROXY` says, while with `KUBECONFIG`, in local development, the proxy settings apply to it too).
HTTP on port 8097 (`HTTP_PORT`: `/health`, `/ready`, `/livez` and `/status`), its file port on `WORKER_FILE_PORT` (default 8099: `GET` and `PUT /files/<token>`, for the pods of its Jobs), Prometheus on `METRICS_PORT` (default 9464). gRPC client of `execution-controller`'s worker port (`EXECUTION_CONTROLLER_ADDR`).
It keeps its disk copies of inputs, the outputs it holds and the inputs it buffers to check their stamps in `WORKER_FILE_DIR` (default `/worker-files`, an emptyDir in the chart): the copies and the buffers are dropped when it starts, and the outputs it holds outlive a restart of its container.
The same binary, run as `worker stage-in` or `worker stage-out`, is the stage step of a Job's pod.

### What it runs

The worker runs every Job `execution-controller` launches, of every mode `model.WorkerModes` lists, and an attempt of a task whenever `model.GoesToWorker` says so:
- Every attempt of a task (`model.GoesToWorker`): a dbt model's, seed's or snapshot's, whatever its operation (run, test, build or full refresh), with its dependents check, its seed load macro and its override of a seed's full refresh setting (golden recipes `dbt-run`, `dbt-test`, `dbt-build`, `dbt-full-refresh`, `seed-dependents-check`, `seed-full-refresh-override` and `seed-load-trino`), and a Python node's run or build, whose `python-job` container runs `continuo-runtime run` (`python-node`, `python-csv` and `python-api`).
- Every node of a release check's legs: a node's validation or seed build, and a release's compile (`validation-dbt`, `validation-python-csv`, `validation-from-prod`, `seed-build`, `seed-build-fix`, `compile` and `compile-fix`).
- Every try of continuo's own Jobs: the schema Jobs that create and drop a release check's candidate schema, and the dependents drop after a late-binding seed load (`schema-create`, `schema-drop` and `dependents-drop`).

The golden recipes are in `pkg/recipe/testdata`, which execution-controller's tests and the worker's compare.
`execution-controller` creates no Job itself: "The worker's attempts" in `components/execution-controller.md` says why no attempt takes its own Job path, and which Jobs its observer still follows.

## Package Structure

| Layer | Package | Contents |
|---|---|---|
| Domain | `worker/domain/identity` | `Identity` (key and certificate, PEM, and the stamp key), `NewKey` (ECDSA P-256, PKCS #8), `CertificateRequest`, `RegistrationNeeded` (no usable key or certificate, a certificate not for the key or for another worker, or an expired one), `RenewalDue` (a third or less of the certificate's validity left, not expired), `TLSCertificate`, `Tenant` (the certificate's organization) |
| Domain | `worker/domain/stamp` | `NewKey` (32 random bytes, `KeyBytes`), `Stamper` (`NewStamper`, over a key and the worker's tenant; `Make`, `Matches`, `Equal`), `Made` (a stamp of an output, or of one member of an archive), `Keyring` (the current `Stamper`, which the connector sets and the files service reads) |
| Domain | `worker/domain/rules` | `Rules` (continuo's own images the worker knows: `ContinuoDbt`, `Continuo`), `Folders` (the shared-folder rule: `folder_refused`, a `Refusal` naming the writer, the folder, the reader and the Secret), `Stamped` (the inputs that reach the pod only once their stamp matched) |
| Domain | `worker/domain/epoch` | `Guard`: the highest epoch of the worker's lease seen, from Welcome and intents, across connections; `ErrOlder`, `ErrBeforeWelcome` |
| Domain | `worker/domain/reconnect` | `Delay`: the wait before the next connection |
| Domain | `worker/domain/clock` | `Gauge`: the latest `Reading` of the worker's clock against the database's, which the connector notes at each heartbeat and the attempt owner reads before it acts on a Run, one gauge shared through `connector.WithClock` and `attempts.WithClock`; `Reading.Off` (more than `workerprotocol.ClockOffsetLimit` either way; an offset not measured yet is not off); `Check` (`clock`, the failed check while it is off); `Refusal` (the text of a `clock_off` refusal) |
| Domain | `worker/domain/protocol` | the worker's model of the messages: `Hello`, `CheckResults`, `Heartbeat`, `Welcome`, `Intent` (with its `Run`: the attempt, the start-by time and the recipe, `pkg/recipe`, its `Stop` or its `Claim`: the attempt, or its `StopRun`: the run and the attempts it names), `Progress` (with its snapshot mark), `SnapshotDone`, `ContainerRunning`, `ExitStored`, `Leave`, `Renew`, `Certificate`, `Refusal`, `Registered`, `Outgoing`, `Incoming` |
| Domain | `worker/domain/attempt` | `Observation` (what a live read shows of a Job and its pods: `Started`, `MainRunningSince`, `Ended`, `StartError`, `StartTimeoutText`, `Ending`, `ContainerEnds`), `Judged` (how the worker judged an attempt it ended itself; `Bounded` keeps its text within the platform text's budget), `Record` (the exit record; `Sealed` sets its digest), `Printed` (the result block and the last lines of a log), `Ledger` ("done up to"), `FileEnd` (what became of one file, its state a word of `worker_file_state`), `StageLine` and `PrintedFiles` (the line the stage-in step prints per file, and reading those lines back from its log), `Pod.StageOut` (the stage-out step, kept apart from the recipe's containers) |
| Domain | `worker/domain/filelink` | `Link` (the Job, the attempt, the file, the direction, the input's cache key, the expiry, and, for an input that must match its stamp, `Stamped` and the stamp name `StampName`), `Signer` (`NewSigner`, over an HMAC-SHA256 key that `NewKey` makes at random and the worker keeps in its identity Secret; `Token`, `Check`) |
| Application ports | `worker/service/ports` | `Carrier` (`Register`, `Open`), `Stream` (`Send`, `Recv`, `Close`, `Deliver`, `Fetch`), `Jobs` (`Create`, `Observe`, `Delete`, `ReadLog`, `Judge`, `Seal`, `MarkStored`, `Changes`, and `List` through `JobLister`; `ErrNameTaken`, `HeldJob`, which carries the Job's run from its `run-id` label), `Logs` (`DeliverLog`), `Files` (`Logs`, `Fetch`, whose answer `Fetched` carries the stamp kept beside the file, `DeliverOutput`, with the stamps of the output), `JobFiles` (`OpenInput`, `ReceiveOutput`: what the file port asks of the files service; `ErrFileAbsent`, `ErrFileUnavailable`, `ErrStampMismatch`), `JobLister` (`List`: the Jobs the worker created, `HeldJob` with the recipe's inputs and outputs from the Job's notes), `PodAddresses` (the addresses of a Job's pods that are not finished), `FileCache` (`Open`, a copy that can be read again from its start, `Keep`, `Drop`: the disk copies by cache key; `ErrTooLargeToKeep`, `ErrNoRoomNow`), `Buffers` (`Buffer`: an input held on disk while its stamp is checked), `Refusals` (`Refused`: each refusal, by its rule, for the worker's metrics), `OutputSpool` (`Hold`, `Open`, `Release`, `Attempts`: the outputs held per attempt; `ErrTooLarge`), `Outputs` (`Store`: hands an attempt's outputs to execution-controller and says what became of each; `Release`: removes them once the exit record is sealed), `Attempts` (`DoneUpTo`, `Welcomed`, `Snapshot`, `Take`, `Stored`, `Out`: what the connector hands the attempts and sends for them), `IdentityStore` (`Load`, `Save`), `RegistrationSource` (`Load`), `Observer` (`Connection`, `ConnectionOpen`, `IntentTaken`, `ClockOffset`: what the connection does, for the worker's metrics), `Status` (`ConnectionOpen`, `Problem`: what the worker shows about its connection), `ConnectionResult` and `ConnectionResults` (`welcomed`, `refused`, `failed`, `inspected`), `ErrCertificateRefused`, `InspectedError` (address, proxy, issuer: a proxy opened the traffic), `AuthorityChangedError` (address, issuer: the worker certificate authority changed) |
| Use case | `worker/service/connector` | `Connector.Run`: register when needed (making a new stamp key), open the control stream, Hello, Welcome, the snapshot, heartbeats, certificate renewal, the epoch check, Leave, back-off; it sets the stamp keyring (`WithStamps`), hands intents and ExitStored to `ports.Attempts`, sends what they hand back, and delivers logs and outputs on the open connection (`DeliverLog`, `DeliverOutput`, its `ports.Files`) |
| Use case | `worker/service/attempts` | `Owner`: acts on intents, refuses a recipe that breaks the shared-folder rule (`WithRules`), owns each attempt from its Run to the deletion of its Job (`Restore`, `Run`, `Snapshot`), counts each refusal (`WithRefusals`) |
| Use case | `worker/service/files` | `Service`: the links of a Job's files, `OpenInput` and `ReceiveOutput` for the file port (checking the link and the caller's pod, and the stamp of an input whose link names one), one shared `Fetch` per cache key, the cap on concurrent transfers, and `Store`, which stamps each of an attempt's outputs and hands it to execution-controller |
| Concrete implementations | `worker/adapters/grpccarrier` | `Carrier` over `worker.v1.WorkerConnection` (`pkg/proto/worker/v1`): TLS trusting only the worker certificate authority (the handshake starts at TLS 1.2, so a proxy's certificate is read whatever it speaks, and only a TLS 1.3 connection opens), explicit keepalive and message size limits (`pkg/workerprotocol`), the mapping of each message to and from protobuf (a Run's recipe through `pkg/recipe/recipepb.FromProto`, the one mapping execution-controller encodes it with), of a refused certificate (`UNAUTHENTICATED`, a TLS certificate alert) to `ErrCertificateRefused`, and of a server certificate the worker certificate authority did not sign to `InspectedError`, or to `AuthorityChangedError` when it names that authority as its issuer |
| Concrete implementations | `worker/adapters/k8sjobs` | `Jobs` (`ports.Jobs`, `ports.PodAddresses`) over the Kubernetes API: `JobOf` builds the Job of a recipe, its stage steps included, their links naming the stamp each input must match (`Settings.Rules`), `Watch` runs informers on the worker's Jobs and pods for `Changes`, and the worker's notes live in annotations |
| Concrete implementations | `worker/adapters/fileserver` | `Server`: the file port (`GET` and `PUT /files/<token>`), handing each request with its caller's address to `service/files` |
| Concrete implementations | `worker/adapters/diskfiles` | `Cache` (`ports.FileCache`, under `<WORKER_FILE_DIR>/cache`, within `WORKER_FILE_CACHE_BYTES`, the copy used longest ago dropped first), `Spool` (`ports.OutputSpool`, under `<WORKER_FILE_DIR>/outputs`) and `Buffers` (`ports.Buffers`, under `<WORKER_FILE_DIR>/buffers`, each removed from the folder once written, so it goes when it is closed) |
| Concrete implementations | `worker/adapters/stage` | `In` and `Out`: the stage-in and stage-out steps a Job's pod runs (`worker stage-in`, `worker stage-out`), reading `CONTINUO_STAGE_FILES` |
| Concrete implementations | `worker/adapters/k8ssecrets` | `Secrets`: the identity Secret (`tls.key`, `tls.crt`, `stamp-key` and `file-link-key`; get, update) and the registration Secret (`token`, `ca.crt`; get) |
| Concrete implementations | `worker/adapters/http` | the health server and `Status` (`ports.Status`), which serves `/status` |
| Concrete implementations | `worker/adapters/metrics` | `Metrics`: the worker's own series (`ports.Observer`, `ports.Refusals`) |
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
| `WORKER_IMAGE` | its own image, which the stage steps of its Jobs run (required) |
| `WORKER_FILE_PORT` | the file port, 1 to 65535 (default 8099) |
| `WORKER_FILE_URL` | where the pods of its Jobs reach the file port: `http://host:port`, with no path (required) |
| `WORKER_FILE_DIR` | the folder of its disk copies and held outputs (default `/worker-files`) |
| `WORKER_FILE_CACHE_BYTES` | how many bytes its disk copies of inputs may take, 67108864 to 1099511627776 (default 2 GiB) |
| `WORKER_FILE_STREAMS` | how many file transfers to and from `execution-controller` run at once, 1 to 256 (default 8) |
| `CONTINUO_DBT_IMAGE` | continuo's continuo-dbt image, as `execution-controller` names it in its recipes (required): a container of it that runs `/continuo-dbt install <path>` is the worker's own copy of the program (see "Stamps") |
| `CONTINUO_IMAGES` | continuo's own images that read a file continuo's side wrote only as data, as `execution-controller` names them in its recipes, separated by commas (required, at least one): the chart sets the validation runtime of `validation.engine` |
| `HTTPS_PROXY` (or `https_proxy`) | the forward proxy of the connection to `execution-controller`: `http://[user:password@]host:port` or `host:port`, the port from 1 to 65535; any other value (another scheme, no port or one out of range, a path, a query, a fragment) stops it at startup, without repeating the value. Unset: it dials directly. `HTTP_PROXY` alone is not followed |
| `NO_PROXY` (or `no_proxy`) | hosts, domains, addresses and CIDR ranges it reaches directly; a loopback address and `localhost` never go through the proxy |

A missing or invalid value stops it at startup, naming the variable.

## Connection

1. **Identity.**
   Before each connection the connector loads its identity.
   It registers when the identity has no usable key or certificate, when the certificate is not for the key or names another worker id than `WORKER_ID`, when the certificate has expired, or when `execution-controller` refused the certificate on the last connection.
   So an open-source worker whose certificate expired while it was down, or whose identity Secret was lost, registers again with the standing token, with no human step.
   Registering keeps a key the worker already has, makes a new one only when it has none, sends `Register` (worker id, token, certificate request) showing no certificate, and saves the certificate it gets with a new stamp key (`stamp.NewKey`, `stamp-key` in the identity Secret), so a worker that registered again matches no stamp it made before.
   An identity that holds no stamp key of 32 bytes without needing to register gets one, saved the same way; a renewal keeps it.
   Each time it loads or registers its identity, the connector sets the stamp keyring the files service reads (`stamp.Keyring`) to the stamper of that key for the tenant the certificate names (the registration's answer names it); an identity whose tenant cannot be read leaves the keyring as it was, logged.
   A refused registration is logged with its reason and counts as a failed connection.
2. **Hello.**
   It opens `Attempts` showing its certificate and sends Hello: its id, version, protocol and recipe versions, Job capacity, its "done up to" (the `Ledger`'s: the higher of the number it acted on and the one it was last welcomed with, held below a Run whose record waits to be stored; 0 for a new process), its readiness (not ready, naming the failed check `clock`, while the clock offset it measured on an earlier connection is more than 10 seconds off; ready otherwise) and the clock offset it measured on an earlier connection of the process (none on its first).
   Hello lists no attempts.
3. **Welcome.**
   It waits up to 45 seconds for Welcome.
   A refusal is logged with its reason, message and version to upgrade to, and counts as a failed connection.
   The worker speaks the current protocol (`pkg/workerprotocol.ProtocolVersion`), and `execution-controller` refuses a worker that speaks only an older one (`protocol_unsupported`, naming the version to upgrade to): "Worker port" in `components/execution-controller.md` names the versions and what each older one lacks.
   A Welcome whose epoch is older than the highest the worker has seen on any connection, and an intent that arrives before Welcome, are logged and close the connection, which counts as a failed one.
4. **Snapshot.**
   Right after Welcome, and ahead of everything else, the connector sends the worker's snapshot (`ports.Attempts.Snapshot`): for every attempt the worker holds, in the order of the attempts' ids, one Progress marked as snapshot (its `accepted_intent` and, once reported, the main container's start), followed by the attempt's exit record when one is sealed and `execution-controller` has not stored it; a record with no Job (a Run that got none, an attempt whose Job vanished, or a Claim's unknown attempt) is listed by a Progress that names no accepted intent, since the worker does not tell the two apart, and then sent.
   SnapshotDone ends it.
   The sender goroutine sends it whole and in order, however many messages it holds, never through the queue that drops a message when full, and everything the owner queues meanwhile goes after SnapshotDone.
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
   An intent at a current epoch goes to the attempt owner, which acts on intents in number order; an intent that carries none of Run, Stop, StopRun and Claim asks for nothing this worker knows: it is logged, and its number counts as acted on in "done up to".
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
   At start-up it lists the Jobs labelled with the worker's id and reads their notes (annotations `continuo-worker/attempt`, `intent`, `start-timeout-seconds`, `deadline-seconds`, `stop-on-start-error`, `inputs` (each input's id and whether it is optional), `outputs` (each output's id, whether it is optional, its stamp name and whether it is an archive), `judged`, `exit`, `exit-stored-at`): a Job whose exit record is sealed and not stored is kept as a record to send, which the snapshot lists after Welcome, and a Job without a record is followed again, with what the worker judged of it before it deleted it.
   A pod that is replaced therefore takes its "done up to" from Welcome, finds its Jobs by their labels, reads their notes and follows their running containers again.
2. **Intents.**
   It acts on intents one at a time, in the order they arrive, and skips one at or below the number it acted on.
   Welcome raises that number to the "done up to" `execution-controller` saved.
   It queues each intent once (`Owner.Take`): `execution-controller` sends every intent above the "done up to" again after each reconnect, and one already queued or acted on is not queued again, so a Stop that waits for its pods for long cannot fill the queue with repeats and keep the connector from answering heartbeats.
   An intent is a Run, a Stop, a StopRun or a Claim.
3. **A Run.**
   A Run whose recipe's `run-id` label names a run a StopRun stopped (see StopRun) is refused with `refused` and `run_fenced`, and creates no Job.
   While the worker's clock is more than 10 seconds off the database's, every Run is refused with `clock_off` and creates no Job, its platform text naming the offset (`worker not ready: its clock is 15s ahead of continuo's database clock, more than 10s off`), unless the worker already follows the attempt's Job, since it cannot judge a start-by time.
   A Run that arrives after its start-by time, by the worker's own clock, is refused with `start_by_passed` and creates no Job, unless the worker already follows the attempt's Job (a Run sent again after a reconnect), which it reports accepted: no Run that reaches it after its start-by time starts a Job, which execution-controller's offline settle counts on, and which lets execution-controller fail a Run still unanswered 30 seconds after its start-by time without the worker starting it later.
   Creating the Job of an attempt it does not follow yet obeys the same bound: no creation try starts after the start-by time, and the Run is then refused with `start_by_passed`, unless an earlier failed try left a Job of the attempt in Kubernetes, which the worker adopts.
   A try has no time limit of its own, so a Job may still be created some time after the start-by time.
   A try already under way is never cut, since Kubernetes could still save a Job whose request the worker gave up on and nothing would delete it; a Job such a try creates after the start-by time is accepted, or, when execution-controller has already failed the attempt unanswered, deleted by the Stop it wrote, which reaches the worker before the retry's Run.
   A recipe it cannot follow (`pkg/recipe.Recipe.Check`: another recipe version, no main container or more than one, a container without a name or image, an unknown profile, a secret key without an environment name, a Secret or a key, or setting a variable the container already sets, a mount of an unknown scratch folder, its own label set by the recipe, a container named `stage-in` or `stage-out`, a file whose id is no plain word or repeats another's, that lies in an unknown scratch folder, has no plain file name or shares another file's place, or a cache key over 256 bytes or on an output) is refused with `refused` and `recipe_unsupported`.
   A recipe in which a container that does not carry every Secret of a container that reads a Secret writes a scratch folder that container mounts, outside a fix's release check, is refused with `refused` and `folder_refused`, its text naming the writer, the folder, the reader and the Secret (`refused (folder_refused): container prep writes the folder work, which container dbt-job reads with the Secret continuo-warehouse`; see "Stamps").
   Otherwise it creates the Job (`k8sjobs.JobOf`): the recipe's labels plus `continuo.dev/worker=<WORKER_ID>` on the Job and its pod, its notes, `backoffLimit` 0, the recipe's deadline as `activeDeadlineSeconds`, Kubernetes' own time-to-live a week past `JOB_TTL_SECONDS`, a pod that never restarts, with a termination grace period of 30 seconds (`workerprotocol.PodStopGrace`, which `execution-controller` counts on when it settles an attempt of an offline worker), under `JOB_SERVICE_ACCOUNT` with no token mounted and the Restricted settings, an emptyDir per scratch folder, each container's profile (`nonroot`, `base`, `base_writable_root`), every image pulled only when the node lacks it (`IfNotPresent`), since a recipe names no pull policy, and each container's plain environment values followed by each secret key of the recipe (a python-csv node's two storage keys) as a value read from that key of that Secret (`secretKeyRef`), so the worker writes only names and never reads a value; a Secret or key that does not exist keeps the pod from starting, `missing_config`.
   A recipe with inputs gets the stage-in step as its first init container, and a recipe with outputs runs its containers as init containers and the stage-out step as the pod's main container (see "Staging").
   A Job of the name that carries every label of the recipe and the worker's is adopted; one that carries others is `name_taken`.
   Kubernetes refusing the Job three times, 1 and 2 seconds apart, is `launch_failed`.
   A Run whose attempt already has a sealed record has the record sent again.
   Once the Job exists it sends Progress (the attempt, `accepted_intent`, "done up to").
4. **Following.**
   It reads each held Job and its pods live (a Get of the Job and a List of the pods labelled `job-name`) when the watch reports a change, and every 5 seconds.
   It reports the main container's start once (Progress with `running`).
   A Job whose recipe stops on a start error and whose container waits on one that never resolves (`ErrImagePull`, `ImagePullBackOff`, `InvalidImageName`, `CreateContainerConfigError`, `CreateContainerError`), a Job whose pod started no container within the start timeout (counted from the Job's creation, also for a Job it adopted or found again after a restart), and a Job 30 seconds past its deadline that Kubernetes has not stopped, are ended: it notes the judgement on the Job (`continuo-worker/judged`: the word and its text, the text bounded as the record's platform text is), then deletes the Job (foreground, so its pods go first); nothing is deleted while the note cannot be written, and both are tried again at the next check while the Job stands, so a worker that restarts between the two deletes the Job and ends the attempt with the word it noted.
   It keeps the word it judged (`image_pull_failed`, `invalid_image`, `missing_config`, `image_user`, `create_failed`, `start_timeout`, `deadline_exceeded`) with Kubernetes' text, or the image-user sentence.
5. **Ending.**
   Once no pod of the attempt can run again and the Job finished, is being deleted or is gone, it reads the attempt's log, the recipe's main container's or, when it never started, the log of the init container whose failure kept it from starting (`attempt.Observation.LogContainer`, as `execution-controller`'s own Job path reads such a pod), and the log of each init container that ran (`Jobs.ReadLog` names the container), delivers the attempt's log (`Deliver` on the control stream's connection, trying again for at most 2 minutes, then the record goes without it), hands each held output to `execution-controller` within the same 2 minutes (see "Staging") and builds the record: the word (what it judged; else `deadline_exceeded` for the Job's `DeadlineExceeded`, `out_of_memory` for an `OOMKilled` deciding container, `evicted`, `killed_by_signal` for exit 137 or 143, `none` for any other exit or a Job that succeeded, `vanished` for a Job someone else deleted (its text, when no pod says anything, is `the Job is gone from Kubernetes and nothing seen of the attempt shows how it ended`), `node_lost` otherwise), the pod's text, every container's end, the output bytes of the container whose log it is, the log's location, the main container's result block (`pkg/validationresult`, empty when it never started) and the log's last 50 lines with every long run of rows cut (`pkg/rowdump`, which never cuts an error line), on each init container's end the result block it printed (how a seed's dependents check findings reach `execution-controller`), what became of each file the recipe names (`attempt.FileEnd`, each detail within 1 KiB), and a SHA-256 digest of everything the record says (`Record.Sealed`), which covers every file.
   The free text is bounded in escaped bytes (`attempt.TextCost`) so the sealed record stays far below Kubernetes' 256 KiB of annotations: last lines 32 KiB (lines dropped from their start, and a last line over the budget keeping its end), platform text 8 KiB and each container's message 2 KiB (each keeping its start), a result block over 96 KiB left out with a note, and the init containers' result blocks kept, in the order the containers run, while together they fit what the main container's block leaves of 128 KiB (at least 32 KiB), each one that does not fit left out with a note naming its container (`execution-controller` then has no findings of that container and judges the attempt by its exit code).
   A required input the stage-in step printed `refused` (it does not match its stamp; the Job's `inputs` note says which inputs are required, also after a restart) makes the record's ending `refused` with `stamp_mismatch`, its platform text `refused (stamp_mismatch): ` followed by the step's reason, although the Job ran its stage-in step; an optional one leaves the ending to the attempt's own end.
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
   Such a record carries the StopRun's number as its "done up to" only once it is the last of them left to store, so a worker that restarts before storing the others is sent the StopRun again.
8. **Claim.**
   A Claim names an attempt, and starts nothing.
   For an attempt the worker follows it sends Progress (not marked as snapshot): `accepted_intent`, the main container's start when reported and the "done up to".
   For an attempt whose record waits to be stored it sends the Progress of the Job, if it has one, and the record.
   For an attempt it does not follow, it lists its Jobs for one of the attempt: a Job with a sealed record (one kept for the debugging window after the record was stored) gets its Progress and the sealed record, which then waits to be stored like any sealed record (the snapshot lists it, and it is sent again every 30 seconds until `execution-controller` answers); a Job with none is followed from then on and reported.
   For an attempt it holds nothing of it answers with a record whose ending is `unknown_attempt`, which waits to be stored like the record of a Run that got no Job, so "done up to" stays below the Claim until `execution-controller` stores it.
   A listing that fails three times, 1 and 2 seconds apart, leaves the Claim pending, logged: the worker's "done up to" is held below its number, so a worker that restarts meanwhile is sent the Claim again, and the Claim is answered at the next check that can list the Jobs.
9. **Records and "done up to".**
   A record is listed in the snapshot after every Welcome and sent again every 30 seconds until `execution-controller` answers ExitStored; then a Job is noted stored (`continuo-worker/exit-stored-at`) and deleted once `JOB_TTL_SECONDS` passed.
   A Run that got no Job (`refused`, `name_taken`, `launch_failed`) has no Job to note it on: its record is kept in memory, as the `unknown_attempt` record of a Claim or a StopRun is, and carries the worker's "done up to", which may cover the Run itself, and the "done up to" the worker reports stays below that Run until the record is stored, so a record never stored makes `execution-controller` send the Run again, and the worker answers it again.
   A snapshot taken while an attempt is acted on or ended lists it wholly or not at all: the owner registers the attempt before it queues its message, and builds the snapshot in one critical section.

## Where an attempt flows

The table follows one attempt of a dbt task from its launch in `execution-controller` to the report run-controller reads, on both sides of the worker connection, with the function that takes each step and its file.
The flow itself, as messages between the components, is "A Task Through the Worker" in `03-sequence-flows.md`; the table names where the code of each step lives.

| # | Side | What happens | Function | File |
|---|---|---|---|---|
| 1 | execution-controller | The launch: in its transaction the dispatcher sends a reserved attempt to the tenant's worker instead of creating a Job itself. | `Dispatcher.goesToWorker`, `model.GoesToWorker` | `execution-controller/service/deployer/dispatcher.go`, `execution-controller/domain/model/worker_assignment.go` |
| 2 | execution-controller | The attempt's Job becomes its recipe. | `Dispatcher.assignToWorker`, `k8s.Deployer.TaskRecipe` | `execution-controller/service/deployer/dispatcher.go`, `execution-controller/adapters/k8s/recipe.go` |
| 3 | execution-controller | The Run intent is stored: the attempt moves to `starting` on the worker with its start-by time, and its recipe is written as an unnumbered `worker_intents` row of kind run. | `Dispatcher.handOver`, `Deployment.AssignToWorker`, `workerIntentRepository.AddRun` | `execution-controller/service/deployer/dispatcher.go`, `execution-controller/domain/model/worker_assignment.go`, `execution-controller/adapters/postgres/worker_intents_repository.go` |
| 4 | execution-controller | After the commit, a notification on the `worker_intents` channel wakes the worker's connection on every instance. | `Dispatcher.notifyWorker`, `IntentNotifier.Notify`, `Sessions.WakeAll` | `execution-controller/service/deployer/dispatcher.go`, `execution-controller/adapters/postgres/worker_intents_repository.go`, `execution-controller/service/workerconn/sessions.go` |
| 5 | execution-controller | The connection that holds the worker's lease numbers the unsent intents, lists them and sends the Run on the `Attempts` stream. | `outbox.flush`, `Sessions.Intents`, `workerIntentSender.NumberAndList`, `intentToProto` | `execution-controller/adapters/workergrpc/attempts.go`, `execution-controller/service/workerconn/sessions.go`, `execution-controller/adapters/postgres/worker_intents_repository.go` |
| 6 | worker | The Run is read back with its recipe and queued in number order; an intent of an older epoch closes the connection. | `intentFromProto`, `Connector.takeIntent`, `Owner.Take` | `worker/adapters/grpccarrier/attempts.go`, `worker/service/connector/connector.go`, `worker/service/attempts/owner.go` |
| 7 | worker | The Run is judged (`run_fenced`, `clock_off`, `start_by_passed`, `recipe_unsupported` and `folder_refused` refuse it with no Job), the Job is built from the recipe and created or adopted, and Progress with `accepted_intent` goes back. | `Owner.act`, `Owner.run`, `Owner.create`, `Jobs.Create`, `k8sjobs.JobOf` | `worker/service/attempts/owner.go`, `worker/adapters/k8sjobs/adapter.go`, `worker/adapters/k8sjobs/job.go` |
| 8 | execution-controller | The accepted intent is saved as the worker's "done up to", and the attempt's `deployed_at` is set. | `Server.progress`, `workerreports.Service.Progress`, `Deployment.MarkAccepted` | `execution-controller/adapters/workergrpc/attempts.go`, `execution-controller/service/workerreports/reports.go`, `execution-controller/domain/model/worker_assignment.go` |
| 9 | worker | The worker follows the Job on the watch and every 5 seconds, and reports the main container's start once. | `Jobs.Watch`, `Owner.check`, `Jobs.Observe`, `Owner.reportRunning` | `worker/adapters/k8sjobs/adapter.go`, `worker/service/attempts/owner.go` |
| 10 | execution-controller | The start moves the attempt to `running` and writes a running report to the outbox. | `workerreports.Service.Progress`, `reports.Write` | `execution-controller/service/workerreports/reports.go`, `execution-controller/service/reports/reports.go` |
| 11 | worker | The end of the attempt: once no pod can run, the worker reads the logs and delivers the attempt's log as FileChunks on `Deliver`. | `Owner.finish`, `Jobs.ReadLog`, `Owner.deliver`, `Connector.DeliverLog` | `worker/service/attempts/owner.go`, `worker/adapters/k8sjobs/adapter.go`, `worker/service/connector/connector.go` |
| 12 | execution-controller | The log is split from its result block, both are uploaded, and FileStored answers where the log is. | `Server.Deliver`, `Server.deliverLog`, `workerreports.Service.StoreLog`, `s3.LogUploader.UploadLog` | `execution-controller/adapters/workergrpc/attempts.go`, `execution-controller/service/workerreports/reports.go`, `execution-controller/adapters/s3/log_uploader.go` |
| 13 | worker | The exit record is built, sealed on the Job (`continuo-worker/exit`) and sent, then sent again every 30 seconds until it is stored. | `Owner.finish`, `Jobs.Seal`, `exitToProto`, `Owner.resend` | `worker/service/attempts/owner.go`, `worker/adapters/k8sjobs/adapter.go`, `worker/adapters/grpccarrier/attempts.go` |
| 14 | execution-controller | The exit record is read back and stored: in one transaction its ending, digest and facts, what the containers printed, and the "done up to". | `exits.store`, `Server.exit`, `exitFromProto`, `workerreports.Service.Exit`, `Service.decideExit`, `Service.record`, `Service.printedFacts`, `Deployment.RecordExit` | `execution-controller/adapters/workergrpc/server.go`, `execution-controller/adapters/workergrpc/attempts.go`, `execution-controller/service/workerreports/reports.go`, `execution-controller/domain/model/worker_assignment.go` |
| 15 | execution-controller | The report: in the same transaction the attempt is classified, finished, and a `task.status.updated:v1` row is written to `execution_outbox`; ExitStored goes to the worker after the commit. | `Service.settle`, `reports.Finish`, `reports.Write`, `Server.converse` | `execution-controller/service/workerreports/reports.go`, `execution-controller/service/reports/finish.go`, `execution-controller/service/reports/reports.go`, `execution-controller/adapters/workergrpc/server.go` |
| 16 | worker | ExitStored stops the resending; the Job is noted stored and deleted once `JOB_TTL_SECONDS` passed. | `Owner.Stored`, `Jobs.MarkStored`, `Owner.cleanup` | `worker/service/attempts/owner.go`, `worker/adapters/k8sjobs/adapter.go` |
| 17 | execution-controller | The outbox relay publishes the row to `task.status.updated:v1`, which run-controller reads through the group `run-controller-task-status-updated`. | `outbox.Processor.publishEach`, `publisher.OutboxPublisher.Publish` | `pkg/outbox/processor.go`, `execution-controller/adapters/publisher/outbox_publisher.go` |

The observer takes none of these steps: `Observer.Process` (`execution-controller/service/observer/observer.go`) reads the record of a Job it sees and returns without acting on it when the attempt runs on the worker, and the Job watch leaves out every Job labelled `continuo.dev/worker`, so the exit record is the only source of the attempt's end.
An attempt whose exit record never arrives ends through `workerreports.Service.SnapshotDone` (an accepted attempt the worker's snapshot does not list fails as `job_missing`), `Service.FailUnansweredRuns` (a Run still unanswered after its start-by time) or `Service.SettleStopsOfOfflineWorkers`.

## Staging

The files a worker's Jobs read and write go through the worker (`service/files`), so no pod of its Jobs holds continuo's storage keys, apart from a python-csv node's run and validation, which read their own CSV source with the Job storage keys as secret keys of the recipe (see "Attempts", A Run).
A recipe names each file by an id (`recipe.File`: the id, the scratch folder and the plain file name it is in, whether it is optional, for an input that never changes a cache key, its stamp name, and whether an output is an archive); the recipe names no storage address, and only `execution-controller` knows where the file is stored.
A dbt task's recipe names one optional input, the parse cache of its image (id `parse-cache`, see `components/execution-controller.md`, "The worker's attempts"), and no task kind names an output.
A release check leg's recipe names the files of its leg (see `components/execution-controller.md`, `LegRecipe`): a validation the node's compiled SQL or validation spec (`candidate`, required), a seed build the release's candidate parse cache (`parse-cache`, optional) and, for a fix, its overlay (`overlay`, required), and a compile a fix's overlay in and its manifest, compiled code archive, compile extras and parse caches out.

1. **The stage steps.**
   For a recipe with inputs, `k8sjobs.JobOf` adds the init container `stage-in` first; for a recipe with outputs it runs every container of the recipe as an init container, in the recipe's order, and adds the main container `stage-out`, so it runs once the recipe's last container succeeded.
   Both run `WORKER_IMAGE` as `worker stage-in` and `worker stage-out` (`adapters/stage`) under the `nonroot` profile, with `CONTINUO_STAGE_FILES` listing each file's id, link, place (`/stage/<scratch folder>/<name>`, each folder mounted there, read-only for stage-out) and whether it is optional.
   The Job notes its outputs (`continuo-worker/outputs`).
2. **Links.**
   Each link is `<WORKER_FILE_URL>/files/<token>`: a token the worker signs with HMAC-SHA256 (`domain/filelink`), naming the Job, the attempt, the file, the direction, the input's cache key and, for an input the rules say must match its stamp (`rules.Rules.Stamped`, see "Stamps"), the stamp name it must match, valid until the Job's creation plus its deadline.
   The 32-byte key (`filelink.KeyBytes`) is made at random at the worker's first start and kept in its identity Secret (key `file-link-key`, `k8ssecrets.Secrets.FileLinkKey`), so a restarted worker keeps taking the links of the Jobs already running.
   A key of another size stops the worker at startup, its log saying to delete the key so a new one is made.
3. **The file port** (`adapters/fileserver`, `WORKER_FILE_PORT`).
   `GET /files/<token>` reads an input and `PUT /files/<token>` hands over an output, each only for a link of that direction, not expired, and from a pod of the link's Job that is not finished (`ports.PodAddresses`, from the watch's copy of the pods, read live when it shows no address, and read again every 250 milliseconds for up to 5 seconds, `files.Config.PodWait`, since a pod's first container can start a moment before Kubernetes shows the pod's address).
   It answers 403 for a link the caller may not use, 404 for an input no file is stored for, 422 for an input that does not match the stamp its link names (`ports.ErrStampMismatch`, with why), 413 for an output over 1 GiB (`workerprotocol.MaxOutputBytes`) and 503 for a transfer to try again.
4. **Inputs.**
   The worker asks `execution-controller` for an input on the connection's `Fetch` call, by the attempt and the file's id.
   An input with a cache key is served from the one copy the worker keeps of it in `<WORKER_FILE_DIR>/cache` (`adapters/diskfiles.Cache`), after one `Fetch` that names the copy's version, which `execution-controller` answers unchanged, with the newer bytes, or absent (the copy is dropped).
   Requests for the same key share that one `Fetch`, so the pods of one release cause one download.
   The copies stay within `WORKER_FILE_CACHE_BYTES`: before a copy is written its size is reserved, the older copy of its key and the copies used longest ago making room, so the copies kept and the ones being written, side by side, never take more than the limit, and a copy the ones being written leave no room for is served without being kept; a file larger than the limit is served without a copy, and its key is served so for an hour.
   `execution-controller` answers `UNAVAILABLE` when the file is stored again between reading its version and opening it, so the worker never keeps a file under an older version.
5. **Stage-in.**
   The stage-in step reads each input into its place (written beside it, readable and writable by every user, since dbt rewrites its parse cache in place, and renamed into place once whole), trying 5 times, 1 second apart doubling, on an answer of 503 or an unreachable worker.
   It prints one line per file (`attempt.StageLine`: `staged`, `absent`, `refused` (an answer of 422, never tried again) or `failed`, with why).
   It fails, so the recipe's containers never start, when a required input was not staged, and leaves an optional one out.
6. **Stage-out.**
   The stage-out step hands each output to the worker the same way, which holds it in `<WORKER_FILE_DIR>/outputs` (`adapters/diskfiles.Spool`) until the attempt ended.
   It prints a line for each output it could not hand over, saying why (`absent`: the containers did not write it; `missing`: the worker refused it or could not be reached), and exits 0.
7. **Transfers.**
   No more than `WORKER_FILE_STREAMS` transfers to and from `execution-controller` run at once, an attempt's log among them.
   A download that the requests for one cache key share ends with the worker.
   At start-up the worker releases the outputs it holds for attempts whose Job is gone.
8. **Storing outputs.**
   Once the attempt ended, the worker stamps each held output (see "Stamps") and hands it to `execution-controller` with `Deliver` (kind `output`, the recipe's id of the file, its stamps on the first chunk), trying again until it is stored or refused, side by side with the log, within the same 2 minutes (`attempts.Config.StoreWait`), and releases the attempt's held outputs once its exit record is sealed, so a record built again finds them still there.
9. **What the record says.**
   The worker reads what the stage-in step printed, and the exit record carries a `FileEnd` per file: each input the stage-in step reported on, then each output but an optional one the containers did not write, `stored` with the place `execution-controller` answered, or `missing` with why (the stage-out step's line, `the stage-out step did not run` when the recipe's containers did not all succeed, or that it could not be stored in time).
10. **Reading the pod.**
    In the pod of a recipe with outputs, `k8sjobs` reads the recipe's main container, the last init container, as the pod's main container, and the stage-out step on its own (`attempt.Pod.StageOut`), so the main container's start, end and log are the recipe's, and the stage-out step's end appears in no container's end of the record.

## Stamps

A stamp is an HMAC-SHA256 code, in lowercase hex, over a file's bytes, the worker's tenant (the one its certificate names) and the file's stamp name (`recipe.StampName`: the release it belongs to, empty for the parse cache of an image, which every release of that image shares, and its path, which starts with the project), each part written as its length and its bytes (`domain/stamp`).
Its key is 32 random bytes the worker makes at every registration (`stamp-key` in its identity Secret); the key never leaves the worker's cluster, so continuo's side, which keeps each stamp beside its file, can neither make nor change one.

1. **Stamping.**
   Every output a recipe names has a stamp name (`recipe.File.Check` refuses one with none).
   Before it hands an output over, the worker reads it from its disk and stamps it under that name; an archive output (`recipe.File.Archive`, a compile's compiled code) is read as a tar archive and each regular member stamped under the name's path followed by `/` and the member's name (`recipe.StampName.Member`), which is the name a validation's recipe gives the node's compiled SQL.
   An output it cannot stamp (no stamp key yet, or an archive it cannot read) is `missing` with why and never handed over unstamped.
   `execution-controller` keeps each stamp as the metadata `continuo-stamp` of the object it stores the file in, and hands it back with the file on `Fetch`, an unchanged answer included.
2. **Which inputs must match.**
   From the recipe alone (`rules.Rules.Stamped`), an input must match its stamp when a container that reads a Secret, whole or by key, mounts its scratch folder, unless the Job is a fix's release check (`recipe.Job.Fix`, whose code no person has reviewed, by design) or every such container runs one of continuo's own images (`CONTINUO_IMAGES`, the same image by reference or by repository and digest) and the recipe names no stamp for the file, one continuo's side wrote that the image reads only as data, such as a Python node's spec.
   An input that must match and names no stamp name matches nothing.
3. **Checking.**
   The file port serves such an input only once the whole file matched the stamp `execution-controller` sent with it, under the link's stamp name, with the current key: a kept copy is checked against the stamp of the version its revalidation left (a copy that matched at the same version and stamp, under the same name and with the same key, is not read again), and any other input is first written to a buffer on the worker's disk (`<WORKER_FILE_DIR>/buffers`), so the pod never reads a byte of a file that does not match.
   A file changed after the worker stamped it, one stamped under another release or path, one stamped with another key (a worker that registered again) or one with no stamp is answered 422 (`stamp_mismatch`), logged and counted as a refusal: a required one refuses the attempt (see "Attempts", Ending), an optional one, a parse cache, is left out and dbt parses the project in full.
   A worker that holds no stamp key yet answers 503.
4. **Shared folders.**
   A scratch folder that a container with a Secret mounts is written (mounted writable) only by containers that carry every Secret it carries, or by the worker's own steps: the stage steps, which are no container of the recipe, and the copy of continuo-dbt, a container of `CONTINUO_DBT_IMAGE` that runs `/continuo-dbt install <path>`, which writes nothing but the program.
   A recipe that breaks this, outside a fix's release check, is refused with `folder_refused` before any Job (`rules.Rules.Folders`).
   A container's "Secrets" are the Secrets it reads whole (`recipe.Container.Secrets`) and those it reads by key.
5. **What the rules leave open.**
   A container of one of continuo's own images reads a file the recipe names no stamp for as its command and environment say, which the recipe sets: a breached control plane that names a node's compiled SQL with no stamp and asks continuo's runtime to build from it would have the runtime run it, within the runtime's own checks (one SELECT, a `_candidate_` schema, `WITH NO DATA`).
   A Job marked as a fix's release check (`recipe.Job.Fix`) is exempt from both rules whatever Secrets its containers read, and the recipe sets the mark: the worker cannot tell a fix's release check from another Job.
   A writer that carries every Secret of the container that reads its folder, and more, is accepted: it is at least as trusted as that container for each of that container's Secrets.

## Metrics

It serves its own series on `METRICS_PORT` (default 9464), which the connector tells through `service/ports.Observer`: `continuo_worker_connection_open` (1 while it holds a connection `execution-controller` welcomed), `continuo_worker_connections_total` by `result` (`welcomed` at Welcome, `refused` when `execution-controller` answered a refusal, `failed` when the connection could not be opened or ended before Welcome, `inspected` when a proxy opened the traffic; every result exported from the start), `continuo_worker_intents_taken_total` (intents taken at a current epoch), `continuo_worker_refusals_total` by `rule` (a word of `worker_refusal`: each Run it refused, and each input it refused for its stamp, `stamp_mismatch`, an optional one left out included; every rule exported from the start) and `continuo_worker_local_clock_offset_seconds` (its clock minus the database's, registered with the first offset it measures).
So a company's own Prometheus can watch the worker without trusting `execution-controller`.

## Status endpoint

`GET /status` on `HTTP_PORT` answers 200 with `{"component": "worker", "connection": ..., "proxy": ..., "problem": ...}`: `connection` is `open` while it holds a connection `execution-controller` welcomed and `closed` otherwise, `proxy` the host:port of the proxy it dials through (never its credentials; absent when it dials directly), and `problem` the `InspectedError` or `AuthorityChangedError` message after each connection that ended with one (absent otherwise).
A proxy that opens the traffic keeps the connection from ever opening, so `execution-controller` cannot report it: the worker's own log, this endpoint and its metrics do.

## Deployment

The chart installs it as the Deployment `worker` (one replica, `Recreate`, so the old pod stops before the new one connects), with `worker.proxy.httpsProxy` and `worker.proxy.noProxy` as `HTTPS_PROXY` and `NO_PROXY` when set, with the ServiceAccount `worker`, whose Role allows `get` and `update` on `<release>-worker-identity`, `get` on `<release>-worker-registration`, `create`, `get`, `list`, `watch`, `patch` and `delete` on `jobs`, `get`, `list` and `watch` on `pods`, and `get` on `pods/log`, and nothing else.
It reads `JOB_SERVICE_ACCOUNT` and `JOB_TTL_SECONDS` from the shared ConfigMap.
It reads `CONTINUO_DBT_IMAGE` from the shared ConfigMap, the value `execution-controller` reads, and the chart sets `CONTINUO_IMAGES` to the validation runtime image of `validation.engine`, the one `execution-controller`'s `VALIDATION_IMAGE` names.
The chart adds the Service `worker` for its file port (8099, or 8100 when the metrics port is 8099), sets `WORKER_FILE_URL` to that Service and `WORKER_IMAGE` to the worker's own image, passes `worker.files.cacheBytes` and `worker.files.streams` as `WORKER_FILE_CACHE_BYTES` and `WORKER_FILE_STREAMS`, and mounts an emptyDir of `worker.files.diskSizeLimit` at `/worker-files`; with `networkPolicy.enabled` the NetworkPolicy `<release>-allow-worker-files` admits to the file port only pods labelled `continuo.dev/worker`, the pods of the worker's Jobs.
The identity Secret is rendered with no data, so an upgrade never touches what the worker wrote. docker-compose runs the `worker` container (its dev image, behind the `worker-dev` profile, so a plain `docker compose up` skips it) with a kubeconfig against the kind cluster, its process started by hand like `execution-controller`'s there. docker-compose passes `WORKER_HTTPS_PROXY` and `WORKER_NO_PROXY` to it as `HTTPS_PROXY` and `NO_PROXY`, and sets `WORKER_FILE_URL` to `http://worker:8099` and `CONTINUO_DBT_IMAGE` and `CONTINUO_IMAGES` to the references `execution-controller` names those images by there; a pod in kind reaches that container through its node's address, which no link accepts, so there a dbt task runs without its parse cache.
The e2e suite deploys the worker's prod image (`worker/Dockerfile.prod`, a static binary on alpine) into kind beside `execution-controller` (`tests/e2e/k8s/worker-deployment.yaml`, with the Service `worker` for its file port, `CONTINUO_DBT_IMAGE` and `CONTINUO_IMAGES` as `execution-controller-deployment.yaml` names those images, its Secrets from `scripts/worker-pki.sh`; `TestE2E_ReleasePromote_ValidatesAndSwapsTopology` proves a dbt task's parse cache staged once its stamp matched, `parse_cache` `hydrated`, left out once its file is changed in storage with its stamp kept, `degraded` with the stamp's reason, and once it is deleted, `degraded`), its connection tunnelled through the forward proxy `worker-proxy` (`tests/e2e/k8s/worker-proxy.yaml`), whose second port opens the traffic for the test of an inspecting proxy.
