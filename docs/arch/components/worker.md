# worker

## Purpose

`worker` is the component that runs continuo's Jobs where the data lives. Today it holds its connection to `execution-controller` and runs no Job: it registers, keeps its identity, renews its certificate, says Hello, exchanges heartbeats and checks the epoch of its lease.

It is responsible for:
- making its own private key, which never leaves it, and registering with a registration token to get a certificate that names its tenant and its id
- keeping its key and certificate in its identity Secret, so a restarted worker pod is the same worker
- holding one connection to `execution-controller`'s worker port, with mutual TLS, and connecting again with a growing wait when it fails or closes
- saying Hello on the control stream and keeping it alive with heartbeats, estimating its clock offset from `execution-controller`'s heartbeat and reporting it
- serving its own metrics, for the company that runs it
- renewing its certificate on the connection before it expires
- refusing any message from an `execution-controller` instance that lost the worker's lease, by the epoch it carries
- leaving when `execution-controller` asks it to, and connecting again after the delay it names

It never decides what an ending means and never chooses its tenant: the tenant is the one its certificate names.

**Runtime**: Go component, no database, no Redis, no S3. It reads and writes two Kubernetes Secrets by name through the Kubernetes API (`KUBECONFIG` when set, the pod's ServiceAccount otherwise). HTTP health on port 8097 (`HTTP_PORT`: `/health`, `/ready`, `/livez`), Prometheus on `METRICS_PORT` (default 9464). gRPC client of `execution-controller`'s worker port (`EXECUTION_CONTROLLER_ADDR`).

## Package Structure

| Layer | Package | Contents |
|---|---|---|
| Domain | `worker/domain/identity` | `Identity` (key and certificate, PEM), `NewKey` (ECDSA P-256, PKCS #8), `CertificateRequest`, `RegistrationNeeded` (no usable key or certificate, a certificate not for the key or for another worker, or an expired one), `RenewalDue` (a third or less of the certificate's validity left, not expired), `TLSCertificate` |
| Domain | `worker/domain/epoch` | `Guard`: the highest epoch of the worker's lease seen, from Welcome and intents, across connections; `ErrOlder`, `ErrBeforeWelcome` |
| Domain | `worker/domain/reconnect` | `Delay`: the wait before the next connection |
| Domain | `worker/domain/protocol` | the worker's model of the messages: `Hello`, `CheckResults`, `Heartbeat`, `Welcome`, `Intent`, `Leave`, `Renew`, `Certificate`, `Refusal`, `Registered`, `Outgoing`, `Incoming` |
| Application ports | `worker/service/ports` | `Carrier` (`Register`, `Open`), `Stream` (`Send`, `Recv`, `Close`), `IdentityStore` (`Load`, `Save`), `RegistrationSource` (`Load`), `Observer` (`Connection`, `ConnectionOpen`, `IntentTaken`, `ClockOffset`: what the connection does, for the worker's metrics), `ConnectionResult` and `ConnectionResults` (`welcomed`, `refused`, `failed`), `ErrCertificateRefused` |
| Use case | `worker/service/connector` | `Connector.Run`: register when needed, open the control stream, Hello, Welcome, heartbeats, certificate renewal, the epoch check, Leave, back-off |
| Concrete implementations | `worker/adapters/grpccarrier` | `Carrier` over `worker.v1.WorkerConnection` (`pkg/proto/worker/v1`): TLS trusting only the worker certificate authority, explicit keepalive and message size limits (`pkg/workerprotocol`), the mapping of each message to and from protobuf, and of a refused certificate (`UNAUTHENTICATED`, a TLS certificate alert) to `ErrCertificateRefused` |
| Concrete implementations | `worker/adapters/k8ssecrets` | `Secrets`: the identity Secret (`tls.key`, `tls.crt`; get, update) and the registration Secret (`token`, `ca.crt`; get) |
| Concrete implementations | `worker/adapters/http` | the health server |
| Concrete implementations | `worker/adapters/metrics` | `Metrics`: the worker's own series (`ports.Observer`) |
| Wiring | `worker/main.go`, `worker/config` | configuration, the Kubernetes client, the connector as a tracked goroutine |

`service/*` imports no `adapters/*` package and no gRPC or proto package (`TestServiceHandlersDoNotImportAdapters` guards `worker/service`), and `domain/*` carries no `json:` tag.

## Configuration

| Variable | Meaning |
|---|---|
| `EXECUTION_CONTROLLER_ADDR` | `host:port` of `execution-controller`'s worker port (required) |
| `EXECUTION_CONTROLLER_SERVER_NAME` | the name `execution-controller`'s certificate must carry; the address's host when unset |
| `WORKER_ID` | the worker's id (default `worker`) |
| `K8S_NAMESPACE` | the namespace of its two Secrets (required) |
| `WORKER_IDENTITY_SECRET`, `WORKER_REGISTRATION_SECRET` | the names of its identity and registration Secrets (required) |
| `WORKER_JOB_CAPACITY` | the Jobs it offers to run at once, 1 to 10000 (default 50) |
| `CONTINUO_VERSION` | its release version, empty for a build that is no release |

A missing or invalid value stops it at startup, naming the variable.

## Connection

1. **Identity.** Before each connection the connector loads its identity. It registers when the identity has no usable key or certificate, when the certificate is not for the key or names another worker id than `WORKER_ID`, when the certificate has expired, or when `execution-controller` refused the certificate on the last connection. So an open-source worker whose certificate expired while it was down, or whose identity Secret was lost, registers again with the standing token, with no human step. Registering keeps a key the worker already has, makes a new one only when it has none, sends `Register` (worker id, token, certificate request) showing no certificate, and saves the certificate it gets. A refused registration is logged with its reason and counts as a failed connection.
2. **Hello.** It opens `Attempts` showing its certificate and sends Hello: its id, version, protocol and recipe versions, Job capacity, the "done up to" it was last welcomed with (0 for a new process) its readiness (ready, since it has no start-up check yet) and the clock offset it measured on an earlier connection of the process (none on its first). Hello lists no attempts.
3. **Welcome.** It waits up to 45 seconds for Welcome. A refusal is logged with its reason, message and version to upgrade to, and counts as a failed connection. A Welcome whose epoch is older than the highest the worker has seen on any connection, and an intent that arrives before Welcome, are logged and close the connection, which counts as a failed one.
4. **Heartbeats.** After Welcome it sends a heartbeat every 15 seconds, through a sender goroutine, so a send that blocks never keeps it from closing the stream at the silence limit. Each heartbeat from `execution-controller` carries the database's clock; the worker records the offset from its own clock and warns once while it is more than 10 seconds off. It reports its clock offset (its clock minus the database's) in a `CheckResults` message, with its readiness, when it first measures one on the connection and whenever the offset moves by 1 second or more from what it last told the connection, Hello included. After 45 seconds with no message it closes the stream.
5. **Epochs.** Every intent carries the epoch of the `execution-controller` instance that sends it. The worker keeps the highest epoch it has seen, from Welcome and from intents. An intent with an older one is logged, not acted on and not counted in "done up to", and closes the connection that carried it; the instance that holds the lease sends it again. This protocol version defines no kind of work in an intent yet, so an intent at a current epoch asks for nothing.
6. **Renewal.** Once a third or less of its certificate's validity is left (from Welcome, checked again at every heartbeat), it sends a certificate request signed by the key it keeps. It saves the certificate it gets beside that key, for its next connection. A request with no answer within the silence limit (45 seconds) is asked again. Renewal stops on that connection, logged, when execution-controller refuses it, or when the request cannot be made or the renewed certificate cannot be saved.
7. **Leave.** On Leave it logs the reason (`shutdown`, `connection_max_age`) and closes the connection.
8. **Reconnecting.** It always closes its connection before it opens a new one, so a message on an old connection after a newer one took the lease can only come from a second process holding its key. After a connection that was welcomed closes, it waits `Delay(0)` (0.5 to 1 second); after each connection in a row that failed or was refused, the step doubles up to 60 seconds, and the wait is a random point in the upper half of the step. After Leave it waits the delay Leave names instead, at most 60 seconds.

## Metrics

It serves its own series on `METRICS_PORT` (default 9464), which the connector tells through `service/ports.Observer`: `continuo_worker_connection_open` (1 while it holds a connection `execution-controller` welcomed), `continuo_worker_connections_total` by `result` (`welcomed` at Welcome, `refused` when `execution-controller` answered a refusal, `failed` when the connection could not be opened or ended before Welcome; every result exported from the start), `continuo_worker_intents_taken_total` (intents taken at a current epoch) and `continuo_worker_local_clock_offset_seconds` (its clock minus the database's, registered with the first offset it measures). So a company's own Prometheus can watch the worker without trusting `execution-controller`.

## Deployment

The chart installs it as the Deployment `worker` (one replica, `Recreate`, so the old pod stops before the new one connects) with the ServiceAccount `worker`, whose Role allows `get` and `update` on `<release>-worker-identity` and `get` on `<release>-worker-registration`, and nothing else. The identity Secret is rendered with no data, so an upgrade never touches what the worker wrote. docker-compose runs the `worker` container (its dev image, behind the `worker-dev` profile, so a plain `docker compose up` skips it) with a kubeconfig against the kind cluster, its process started by hand like `execution-controller`'s there. The e2e suite deploys the worker's prod image (`worker/Dockerfile.prod`, a static binary on alpine) into kind beside `execution-controller` (`tests/e2e/k8s/worker-deployment.yaml`, its Secrets from `scripts/worker-pki.sh`).
