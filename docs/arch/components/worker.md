# worker

## Purpose

`worker` is the component that runs continuo's Jobs where the data lives. Today it holds its connection to `execution-controller` and runs no Job: it registers, keeps its identity, says Hello and exchanges heartbeats.

It is responsible for:
- making its own private key, which never leaves it, and registering with a registration token to get a certificate that names its tenant and its id
- keeping its key and certificate in its identity Secret, so a restarted worker pod is the same worker
- holding one connection to `execution-controller`'s worker port, with mutual TLS, and connecting again with a growing wait when it fails or closes
- saying Hello on the control stream and keeping it alive with heartbeats, estimating its clock offset from `execution-controller`'s heartbeat

It never decides what an ending means and never chooses its tenant: the tenant is the one its certificate names.

**Runtime**: Go component, no database, no Redis, no S3. It reads and writes two Kubernetes Secrets by name through the Kubernetes API (`KUBECONFIG` when set, the pod's ServiceAccount otherwise). HTTP health on port 8097 (`HTTP_PORT`: `/health`, `/ready`, `/livez`), Prometheus on `METRICS_PORT` (default 9464). gRPC client of `execution-controller`'s worker port (`EXECUTION_CONTROLLER_ADDR`).

## Package Structure

| Layer | Package | Contents |
|---|---|---|
| Domain | `worker/domain/identity` | `Identity` (key and certificate, PEM), `NewKey` (ECDSA P-256, PKCS #8), `CertificateRequest`, `RegistrationNeeded` (no usable key or certificate, a certificate not for the key, or a third or less of its validity left), `TLSCertificate` |
| Domain | `worker/domain/reconnect` | `Delay`: the wait before the next connection |
| Domain | `worker/domain/protocol` | the worker's model of the messages: `Hello`, `Heartbeat`, `Welcome`, `Refusal`, `Registered`, `Outgoing`, `Incoming` |
| Application ports | `worker/service/ports` | `Carrier` (`Register`, `Open`), `Stream` (`Send`, `Recv`, `Close`), `IdentityStore` (`Load`, `Save`), `RegistrationSource` (`Load`), `ErrCertificateRefused` |
| Use case | `worker/service/connector` | `Connector.Run`: register when needed, open the control stream, Hello, Welcome, heartbeats, back-off |
| Concrete implementations | `worker/adapters/grpccarrier` | `Carrier` over `worker.v1.WorkerConnection` (`pkg/proto/worker/v1`): TLS trusting only the worker certificate authority, explicit keepalive and message size limits (`pkg/workerprotocol`), the mapping of each message to and from protobuf, and of a refused certificate (`UNAUTHENTICATED`, a TLS certificate alert) to `ErrCertificateRefused` |
| Concrete implementations | `worker/adapters/k8ssecrets` | `Secrets`: the identity Secret (`tls.key`, `tls.crt`; get, update) and the registration Secret (`token`, `ca.crt`; get) |
| Concrete implementations | `worker/adapters/http` | the health server |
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

1. **Identity.** Before each connection the connector loads its identity. It registers when the identity has no usable key or certificate, when the certificate is not for the key or names another worker id than `WORKER_ID`, when a third or less of the certificate's validity is left, or when `execution-controller` refused the certificate on the last connection. Registering keeps a key the worker already has, makes a new one only when it has none, sends `Register` (worker id, token, certificate request) showing no certificate, and saves the certificate it gets. A refused registration is logged with its reason and counts as a failed connection.
2. **Hello.** It opens `Attempts` showing its certificate and sends Hello: its id, version, protocol and recipe versions, Job capacity, the "done up to" it was last welcomed with (0 for a new process) and its readiness (ready, since it has no start-up check yet). Hello lists no attempts.
3. **Welcome.** It waits up to 45 seconds for Welcome. A refusal is logged with its reason, message and version to upgrade to, and counts as a failed connection.
4. **Heartbeats.** After Welcome it sends a heartbeat every 15 seconds, through a sender goroutine, so a send that blocks never keeps it from closing the stream at the silence limit. Each heartbeat from `execution-controller` carries the database's clock; the worker records the offset from its own clock and warns once while it is more than 10 seconds off. After 45 seconds with no message it closes the stream.
5. **Reconnecting.** After a connection that was welcomed closes, it waits `Delay(0)` (0.5 to 1 second); after each connection in a row that failed or was refused, the step doubles up to 60 seconds, and the wait is a random point in the upper half of the step.

## Deployment

The chart installs it as the Deployment `worker` (one replica, `Recreate`, so the old pod stops before the new one connects) with the ServiceAccount `worker`, whose Role allows `get` and `update` on `<release>-worker-identity` and `get` on `<release>-worker-registration`, and nothing else. The identity Secret is rendered with no data, so an upgrade never touches what the worker wrote. docker-compose runs the `worker` container (its dev image, behind the `worker-dev` profile, so a plain `docker compose up` skips it) with a kubeconfig against the kind cluster, its process started by hand like `execution-controller`'s there. The e2e suite deploys the worker's prod image (`worker/Dockerfile.prod`, a static binary on alpine) into kind beside `execution-controller` (`tests/e2e/k8s/worker-deployment.yaml`, its Secrets from `scripts/worker-pki.sh`).
