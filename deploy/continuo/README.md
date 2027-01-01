# continuo Helm chart

One umbrella chart that installs the whole continuo platform: every backend
component, plus optional quickstart datastores (PostgreSQL, Redis, Neo4j, MinIO,
Dex) so a fresh cluster needs nothing pre-created to try it. Production installs
turn those off and bring their own.

The worker it installs beside execution-controller can also run alone, in a
customer's own cluster, connecting out to this install: the chart
[`continuo-worker`](../continuo-worker/README.md) installs it there. Both
charts render the worker's objects, its Job network policy and its admission
policy from one library chart, `continuo-lib`, which this chart carries
unpacked in `charts/continuo-lib`; every `worker.*` value below means the same
in both.

Requires Kubernetes `>=1.27.0-0` and Helm 3. When you render outside a live
cluster, `helm template`/`helm install` assumes an older Kubernetes version, so
pass `--kube-version 1.29.0` (or your cluster's version). Without it, Helm
rejects the chart's `kubeVersion` gate before it reads a template.

Released versions ship as an OCI chart, so an install needs no repo clone:

```bash
helm install continuo oci://ghcr.io/carolsimone/charts/continuo \
  --version <X.Y.Z> -n continuo --create-namespace
```

No `--set global.imageTag` here: the published chart's `appVersion` is the
release tag (`v<X.Y.Z>`), and the published chart names every continuo image
by its digest at that tag (`<image>:v<X.Y.Z>@sha256:…`), the validation runtime
image of each engine at its default tag included, so a tag moved to other
content cannot change what runs. The release workflow records those digests in
the chart's `files/image-digests.yaml` before it packages the chart. An image
rendered at another tag (a `global.imageTag` or `validation.imageTag` override),
or with no registry (`global.imageRegistry: ""`, images side-loaded onto the
nodes, which have no registry digest), is named by that tag alone, and the
worker refuses every Job that runs an image named by tag alone
(`image_without_digest`), so with the worker on a published chart fails the
render on such a value, naming it: record the digests in the chart first
(`scripts/release/pin-image-digests.sh <chart> <tag> <owner>`), set
`validation.imageTag` as `vX.Y.Z@sha256:<digest>`, and push side-loaded images
to a registry the cluster pulls from. A mirror of the images in your own registry
(`global.imageRegistry`) keeps the digests only when it copies each image whole,
with every platform, as `docker buildx imagetools create` and `crane copy` do;
`docker pull` followed by `docker push` pushes one platform's image under
another digest, which the pinned reference does not find.
Repo-clone installs (the rest of this README) still pass `global.imageTag`
explicitly, because the in-repo `appVersion` is a dev placeholder and the
in-repo record of digests is empty, so they name every image by tag: record the
digests for that tag first, or the worker refuses every Job that runs one of
continuo's own images.

## 1. Quickstart (bundled everything)

```bash
helm install continuo deploy/continuo -n continuo --create-namespace \
  --set global.imageTag=<git-sha-or-release>

kubectl -n continuo get pods -w        # wait for everything Running/Completed

kubectl -n continuo port-forward svc/ui 8090:8090 &
kubectl -n continuo port-forward svc/continuo-dex 5556:5556 &

# one-time: let the browser resolve the in-cluster issuer hostname
grep -q "continuo-dex" /etc/hosts || echo "127.0.0.1 continuo-dex" | sudo tee -a /etc/hosts

open http://localhost:8090   # demo login: admin@example.com / password
```

The bundled datastores and the Dex demo user (`admin@example.com` /
`password`) are for evaluation only: passwords are generated on first install
and stay stable across upgrades (see Security defaults below), but there are no
backups, no HA, and one static login. None of this is meant to hold real data
or face real users.

The bundled MinIO server and `mc` client are served from the chart's own
`ghcr.io/carolsimone/continuo-minio` and `continuo-mc` repositories, so the
quickstart pulls its object store anonymously like every other image and needs
no MinIO or quay.io account.

<details>
<summary>Why the <code>/etc/hosts</code> line — and how to skip it</summary>

ui authenticates through OIDC (OpenID Connect), which needs one issuer URL that
both the browser (it drives the login redirect) and ui (it validates the token
server-side) can resolve. ui reaches Dex over in-cluster DNS at
`http://continuo-dex:5556/dex`, but your browser cannot resolve that name.
Port-forwarding `continuo-dex` to `localhost:5556` routes the browser to the
same pod — but only if it asks for the hostname the issuer claims. The one
`/etc/hosts` line maps `continuo-dex` to `127.0.0.1` to make that match. To
verify the port-forward without touching `/etc/hosts`: `curl --resolve
continuo-dex:5556:127.0.0.1
http://continuo-dex:5556/dex/.well-known/openid-configuration` (bundled Dex
serves plain HTTP, not HTTPS).

Run that `sudo` line in a real terminal. sudo reads the password from the
controlling terminal (`/dev/tty`), not from standard input unless you pass
`-S`. In a context with no terminal — an IDE terminal pane, an agent shell, a
non-login shell — it does not prompt at all and exits with `sudo: a terminal is
required to read the password`. The pipe into `tee` does not change this: sudo
ignores standard input either way. The password it wants is your local account
password, not the Dex demo login.

To avoid `/etc/hosts` entirely, point the browser's own resolver at the
loopback port-forward instead of the system hosts file. This needs no root —
use it when sudo is unavailable. Chrome needs the separate `--user-data-dir`,
because an already-running Chrome ignores flags passed to a second launch.

```bash
open -na "Google Chrome" --args \
  --host-resolver-rules="MAP continuo-dex 127.0.0.1" \
  --user-data-dir="$HOME/.continuo-chrome" \
  http://localhost:8090
```

</details>

<details>
<summary>Reinstalling on top of existing data</summary>

`helm uninstall` deletes the release's generated Secrets, but the bundled
datastores' `volumeClaimTemplates` PVCs (Persistent Volume Claims) survive it —
the release does not own them. A plain reinstall then generates new random
passwords while the old PVCs' data directories still hold the previous ones, so
every bundled datastore crashloops on auth. For a full reset, delete the
release's PVCs before reinstalling (`kubectl -n <namespace> delete pvc -l
app.kubernetes.io/instance=<release>`).

To reinstall while keeping existing data, pre-create a Secret with the old
password(s) for every bundled datastore still enabled and point the chart at it
before reinstalling:

| Datastore | Values field | Secret key(s) |
|---|---|---|
| PostgreSQL | `postgresql.auth.existingSecret` (+ `existingSecretPasswordKey`) | `password` by default |
| Redis | `redis.auth.existingSecret` (+ `existingSecretPasswordKey`) | `password` by default |
| Neo4j | `neo4j.auth.existingSecret` (+ `existingSecretPasswordKey`) | `password` by default |
| MinIO | `minio.auth.existingSecret` (+ `existingSecretAccessKeyIdKey` / `existingSecretSecretKeyKey`) | `access-key-id` **and** `secret-access-key` — MinIO's Secret must carry both the root user and its password, unlike the single-key password Secrets above |

Helm accepts any of these fields even while the matching `*.enabled` stays
`true` — nothing validates them together — so a mistyped field name or a Secret
missing a key fails at Pod start (`CreateContainer ConfigError`), not at `helm
install` time. Double-check the Secret's keys against the table above before
reinstalling.

</details>

## 2. Production (bring your own datastores)

Copy [`values-byo.yaml.example`](values-byo.yaml.example), fill in your real
hosts and Secret names, and install with it:

```bash
helm install continuo deploy/continuo -n continuo --create-namespace \
  -f my-values.yaml --set global.imageTag=<pinned-release>
```

Notes that matter before you commit to this path:

- **Every component signs in as its own Postgres and Redis login.** Before the
  install, your platform team creates each login and a Secret holding its
  password, and the values name the Secrets (`credentials.postgres`,
  `credentials.redis`). [CREDENTIALS.md](../CREDENTIALS.md) lists every login,
  its rights and the statements and rules that create it. The migration login
  (`externalDatabase.username`) owns every continuo database, needs no
  superuser, and grants each runtime login its rights on every deploy. The
  warehouse the Job pods sign in to is yours: set
  `validation.createWarehouseSecret: false` and map each project's logins in
  `worker.secretRoles` ([WAREHOUSE-LOGINS.md](../WAREHOUSE-LOGINS.md)).
- **A machine that runs many pods needs a higher inotify limit**, for example
  `sysctl -w fs.inotify.max_user_instances=512`. Linux allows 128 by default.
  The kubelet takes one instance for each log somebody follows, and the worker
  follows the log of each running container twice, for the bucket and for the
  live output. At the limit the live output comes in steps of some seconds, and
  a log over the kubelet's rotation size (10 MiB by default) can miss a part.
- **PostgreSQL only, today.** `externalDatabase.*` uses database-agnostic key
  names on purpose, but every SQL statement the chart and the components emit
  assumes Postgres. Another engine (MySQL is the only one planned) needs its
  own migration and query-compatibility work first — do not point
  `externalDatabase.host` at anything else yet.
- **The Postgres connection must be session-mode.** Each outbox relay (run-controller,
  execution-controller, release-controller, remediation, agent-remediation,
  dead-letter-controller) wakes on a Postgres `LISTEN`/`NOTIFY` notification
  sent when a row is committed, over one dedicated connection per pod. Two components
  hold more such connections per pod: execution-controller one more, for its
  dispatcher, which wakes when a deployment is accepted or Job capacity is freed,
  and run-controller two more, for its lease waker, which wakes when a task releases
  the write lease on its node, and for its cron loop, which wakes when a
  change to a schedule's cron commits. `LISTEN` needs a session-mode
  connection: behind a transaction-mode pooler (for example PgBouncer in
  transaction mode) it does not work. Delivery then continues on each relay's
  5 s poll instead of immediately, the dispatcher starts queued work on its
  5 s poll, run-controller grants a freed node to the task waiting for it on the lease
  waker's 60 s pass or the attempt reconcile's pass, which grants freed nodes
  before it looks for stalled runs, and a cron edit takes effect on the cron
  loop's next pass, at most 60 s later. Point `externalDatabase.host` at
  Postgres directly or at a session-mode pooler.
- **In-cluster encryption is your responsibility.** The chart does not
  configure mTLS (mutual TLS) between pods; pod-to-pod traffic inside
  the cluster is plaintext unless you run a service mesh (Istio, Linkerd) or
  CNI-level encryption underneath it. External connections
  (`externalDatabase`, `externalRedis`, `externalNeo4j`, `s3.*`) use whatever
  transport you configure at the endpoint (e.g. `sslMode: require` for
  Postgres).
- **`databaseInit` needs `CREATEDB`.** With `enabled: true` (the default), an
  init container connects as `externalDatabase.username` and idempotently
  creates the 7 Flyway-migrated component databases (including
  `continuo_dead_letter`, which dead-letter-controller owns); the migration
  login owns what it creates. catalog keeps its graph in Neo4j and has no
  database here, and the warehouse is yours. If your DBA provisions databases
  out-of-band, set `databaseInit.enabled: false`, make the migration login
  their owner, and drop `CREATEDB` from its grants.
- **How migrations run depends on the Postgres mode.** With
  `postgresql.enabled: false`, the migration Job is a Helm
  `pre-install,pre-upgrade` hook: your database already exists before the
  release, so Helm blocks on the migration before touching anything else. The
  bundled-Postgres path can't use a hook — pre-install hooks run before *any*
  release resource exists, so a hook Job could never reach a Postgres that Helm
  hasn't created yet. That path runs the migration as a regular,
  revision-suffixed resource, with Postgres-backed components gating on it via an
  init container. In bundled mode, expect new pods to briefly crashloop on an
  upgrade: the `wait-for-migrations` init container, signed in as the
  component's own login, checks that the login may read the target database's
  non-empty `flyway_schema_history` (the migrate Job grants it after Flyway),
  not that the upgrade's specific migration has been applied, so a pod can
  start before the migration Job finishes.

## 3. Security defaults

Every container in this chart, bundled or not, gets:

- **Non-root execution.** `runAsNonRoot: true` at the pod level. continuo's own
  images run as uid `65532` (ui, built on `node`, runs as uid `1000`). Bundled
  datastore images run as their own documented non-root uid/gid (e.g. neo4j
  `7474:7474`).
- **`seccompProfile: RuntimeDefault`** — the kernel syscall filter the
  container runtime ships, applied everywhere rather than left to cluster
  defaults.
- **`allowPrivilegeEscalation: false` and `capabilities: drop: ["ALL"]`** on
  every container — no container in this chart can gain more privileges than it
  starts with, or hold a Linux capability it wasn't given (none are).
- **`readOnlyRootFilesystem: true`**, with a defensive `emptyDir` mounted at
  `/tmp` for the rare container that writes scratch files there. Two
  documented exceptions, each with an `ignore-check.kube-linter.io/
  no-read-only-root-fs` annotation on the object stating why:
  - **neo4j** — the community-edition entrypoint rewrites `neo4j.conf` at
    every container start (it has no read-only startup mode), so its root
    filesystem must stay writable.
  - **the Flyway migration Job** — Flyway writes its migration report files
    under `/flyway` on every run; there is no flag to suppress that.
- **Locked-down Job pods.** The pods of every Job the worker runs
  ([what it runs](../../docs/arch/components/worker.md#what-it-runs)) run under
  the Job ServiceAccount (`execution.jobServiceAccount`, default `continuo-job`), which
  the chart creates with no Role or RoleBinding and with
  `automountServiceAccountToken: false`, so no Job pod holds a token for the
  Kubernetes API. The main container of a task's Job has the pod token, which
  Kubernetes writes for continuo's worker alone
  ([pod token](../../docs/arch/components/worker.md#pod-token)).
  Every container gets Kubernetes' Restricted settings (all capabilities
  dropped, no privilege escalation, `seccompProfile: RuntimeDefault`,
  `runAsNonRoot`) and keeps the working folder its image names. continuo's own
  images run as uid `65532` with a read-only root filesystem and a `/tmp` of
  their own. A team's image runs
  as the user it names, which must be a number other than 0
  ([dbt-image-contract.md](../dbt-image-contract.md),
  [python-image-contract.md](../python-image-contract.md)): a dbt container has
  a read-only root filesystem, scratch folders for dbt's target and log and a
  `/tmp` of its own, and a Python node's container keeps a writable one.
- **Kubernetes checks the worker's rules again.** On Kubernetes 1.30 or later,
  with continuo's images named by digest (as the published chart names them),
  the chart installs the worker's admission policy (`worker.admissionPolicy`),
  a ValidatingAdmissionPolicy that Kubernetes applies to every Job created in
  the release namespace, whoever creates it: a Job that mounts a token for the
  Kubernetes API, runs under another ServiceAccount, breaks the Restricted
  settings, mounts anything but scratch folders, its project's Secrets and, in
  its main container, the pod token, has no deadline or a longer one than the
  worker allows, or runs an image not named by digest from an allowed
  repository is refused, so a worker that is broken, or broken into, still
  cannot create such a Job. The chart's own setup Jobs
  are left out when whoever creates one may delete the policy's binding, as
  whoever installs the chart may; the worker never is.
- **Default-deny `NetworkPolicy`s** plus explicit allow rules derived from the
  real call graph of the components (who calls whom, and which datastores each
  component actually reaches). `networkPolicy.enabled` is on by default. It
  also installs the Job network policy: a Job pod reaches only the cluster's
  DNS, the worker's file and telemetry ports, the bundled Postgres and
  `networkPolicy.jobs.destinations`, never the Kubernetes API server or a cloud
  metadata address ([JOB-NETWORK.md](../JOB-NETWORK.md)). The worker proves at
  start-up that the cluster enforces it and takes no work until it does, so on
  a CNI (Container Network Interface) that doesn't implement `NetworkPolicy`,
  where every policy is inert, set `networkPolicy.enabled: false`, which
  switches the worker's network policy check off. Scrapers are admitted only through
  `metrics.scrapeNamespaceSelector` (empty by default, so none), and only to the
  metrics port.
  agent-chat and agent-remediation, the two components where a language model
  decides what happens next, also reach the outside world only through
  egress-proxy, which admits the hosts on its allowlist
  ([Outbound traffic](https://github.com/carolsimone/continuo/blob/main/deploy/README.md#outbound-traffic)).
- **One login per component.** Each component signs in to Postgres and to Redis
  as its own login. A Postgres login can connect only to its component's
  database and read and write only its tables; a Redis login reaches only its
  component's streams and keys, under rules generated from the stream contract
  (`deploy/redis-acl-rules.acl`). The migrate Job checks every Postgres
  login's rights on every deploy, `streams-init` signs in as every Redis login
  before the components roll, and each component refuses to start when its Redis
  login reaches keys outside its own. See [CREDENTIALS.md](../CREDENTIALS.md).
- **No committed credentials.** Every credential value in `values.yaml`
  defaults to an empty string. Bundled datastores auto-generate a password on
  first install via a Helm `lookup` against the live Secret, so upgrades reuse
  the existing value instead of rotating it out from under a running component.
  (`helm template`/`--dry-run` can't perform that lookup and renders a fresh
  random value each time — harmless for a dry render, since only real installs
  and upgrades touch the actual Secret.) External credentials are `required`
  and fail closed: leaving one blank fails the render instead of installing
  with an empty password.

### The install key

continuo keeps each tenant's files in that tenant's folder of the bucket
(`tenants/<tenant>/`), and encrypts the ones that hold its logs and code: the
copies of failed logs (`logs/`), the run results (`run-results/`), each
project's manifests, compiled code, compile extras, parse caches and fix
overlays (`projects/`), the seed check files (`seed-checks/`) and the Python
validation specs (`candidate-sql/`). Each file is sealed with AES-256-GCM under
a key derived from its tenant's key, which is derived from one install key. A
read of the bucket alone shows the content of none of these files. A Python
project's `odcs-bundle.json` and the ontology file your CI uploads, the code
bundles (`code-bundles/`), the topology artifacts, contract bundles and
backups are not encrypted.

- **Generated and kept.** With `objectEncryption.existingSecret` empty (the
  default), the chart generates a random key of 32 bytes on the first install, in
  the Secret `<release>-object-encryption` under the key
  `object-encryption-key`. An upgrade reads it back with a Helm `lookup` and
  never replaces it, and the Secret carries `helm.sh/resource-policy: keep`, so
  `helm uninstall` leaves it in place. `NOTES.txt` names it after every install
  and upgrade.
- **Back it up.** The encrypted files open only with this key. Copy the Secret
  somewhere safe, and keep it when you move the install to another namespace or
  cluster. A lost key loses every encrypted file: failed logs, run results and
  release files can no longer be read, and each project must be released again.
  The key cannot be rotated.
- **Your own Secret.** Set `objectEncryption.existingSecret` to a Secret you
  manage (External Secrets, Vault, Terraform), holding the standard base64 of 32
  bytes under `objectEncryption.existingSecretKey` (default
  `object-encryption-key`); `openssl rand -base64 32` prints one. The chart then
  renders no Secret of its own.
- **Who gets it.** The key reaches execution-controller, remediation,
  agent-remediation and topology-controller as `OBJECT_ENCRYPTION_KEY` (or
  `OBJECT_ENCRYPTION_KEY_FILE` with `credentials.delivery: file`), and no other
  component. Each of the four refuses to start without a key of 32 bytes. The ui
  reads stored files through execution-controller and holds no storage
  credential.

## 4. Values reference

| Key | Purpose |
|---|---|
| `global.imageRegistry` / `global.imageRepositoryPrefix` / `global.imageTag` | Compose continuo-owned component image refs as `<registry>/<prefix>/continuo-<component>:<tag>`, followed by `@<digest>` in a published chart when `<tag>` is the release tag and `imageRegistry` is set (see the top of this README). Empty `imageTag` falls back to `Chart.appVersion`. Does not apply to the validation image — see `validation.engine` / `validation.imageTag` below. |
| `global.deadLetterControllerGrpcAddr` | In-cluster gRPC address of dead-letter-controller's `DeadLetterService` (default `dead-letter-controller:50055`), set on agent-chat as `CONTINUO_DEAD_LETTER_ADDR` for the `continuo dlq` commands it runs. Set it, together with the component's `grpcPort`, only if you move the component. |
| `global.releaseControllerGrpcAddr` | In-cluster gRPC address of release-controller's `ReleaseQuery` (default `release-controller:50056`), set on agent-chat as `CONTINUO_RELEASE_CONTROLLER_ADDR` for the `continuo release notices` and `continuo release warnings` commands it runs. Set it, together with the component's `grpcPort`, only if you move the component. |
| `global.env` | Names the install's environment (`ENV` on the shared ConfigMap, default `production`). No component reads it yet. |
| `global.logLevel` | Level every Go component and topology-controller log at (`LOG_LEVEL` on the shared ConfigMap, default `INFO`): `DEBUG`, `INFO`, `WARN`, `WARNING` or `ERROR`, in any case. Rendering fails on any other value. ui's server log has no level. The worker writes its local record (a line for every recipe it receives and every decision it takes) whatever the level. |
| `global.teamImagePrefix` | Registry/namespace prefix execution-controller uses to compose per-team dbt images for compile/seed/scheduled Jobs (unrelated to `global.imageRepositoryPrefix`, which names continuo's own images). |
| `validation.engine` / `validation.imageTag` | Select and pin the external `continuo-python-runtime-<engine>` image, composed as `<registry>/<prefix>/continuo-python-runtime-<engine>:<imageTag>` (one image ships both the python-node runtime and the validation runner). The engines are `postgres` (the default), `trino` and `duckdb` (a DuckLake); any other fails the render, and every engine but `postgres` needs `validation.createWarehouseSecret: false` and login Secrets with that engine's keys (`TRINO_*` or `DUCKDB_*`), mapped per project in `worker.secretRoles`. It ships from a separate repository (`github.com/carolsimone/continuo-python-runtime`) on its own release train, so `imageTag` (default `v0.29.0`) is versioned independently of `global.imageTag`/`appVersion` and must be non-empty. The engine is part of the image name, not the tag, leaving the tag position free for a digest. A plain tag is mutable — the publish workflow re-pushes `:vX.Y.Z` (and `:latest`) on every tag, so re-running a tag moves it under existing installs. A published chart names the image of each engine at its default tag by digest; for an immutable pin of another tag, set `imageTag` to `"vX.Y.Z@sha256:<digest>"`. If you mirror images into a private registry, mirror this ref explicitly — `global.imageTag`'s same-appVersion mirroring does not cover it. A tag below `v0.29.0` fails the render: continuo runs the dependents check (`dependents_check`) and `build_from_prod` on it, runs a report-mode dependents check as a plain command, which a runner below `v0.17.0` fails when it cannot run the check, and stages each changed node's compiled SQL or spec as a local file with the upstream tables to read from the candidate schema, which a runner below `v0.18.0` cannot read, and runs a fix's nodes with the project's verify login, which may create no schema, while a runner below `v0.18.1` runs `CREATE SCHEMA` before every node, which Postgres refuses such a login even for a schema that is there, and, before a release check plans a candidate build that builds a table from its production shape, asks each project's login which of its tables production holds with the `tables_exist` op, which a runner below `v0.19.0` does not have, so every such release check would fail. It runs a changed seed's check with the `check_seed` op, which a runner below `v0.20.0` does not have, so every release check of a changed seed would fail. It runs a project's own dbt between the ops `write_empty_sql`, `copy_if_exists` and `read_columns`, which a runner below `v0.27.0` does not have, so every release check of a changed model or snapshot would fail. A runner below `v0.28.0` prints a node's SQL again before the check runs it, which can give a column another name or type than production's. A runner below `v0.29.0` does not compare a model's enforced dbt contract with the model's SQL, so a release whose contract is too small would go live. The login each project's `warehouse` role maps to must be able to list the objects that depend on a seed's table (the Postgres catalog, or on Trino and DuckDB the views that read it) and, on Trino and DuckDB, drop the views outside continuo an operator acknowledges in a seed's full refresh; without the first the dependents check reports the warehouse unreachable, and without the second each such drop fails with the warehouse's error. It must also be able to look its own tables up in the warehouse's catalog (on Trino, the access rules must let it see them), since the table check asks with it which of them production holds; a lookup it may not make fails the table check, and the release is rejected `production_tables_not_checked`. |
| `global.storageClass` | Default `StorageClass` for every bundled datastore PVC (Persistent Volume Claim); each datastore's own `persistence.storageClass` overrides it. |
| `postgresql.enabled` / `redis.enabled` / `neo4j.enabled` / `minio.enabled` / `dex.enabled` | Toggle the bundled quickstart instance of each datastore/identity-provider off to bring your own. |
| `postgresql.auth.existingSecret` / `redis.auth.existingSecret` / `neo4j.auth.existingSecret` / `minio.auth.existingSecret` | Pre-created Secret for the *bundled* instance's credentials (see the reinstall table above for keys), instead of letting the chart generate one. Empty (default) = generate and keep stable across upgrades. |
| `externalDatabase.*` / `externalRedis.*` / `externalNeo4j.*` / `s3.*` / `auth.*` (issuer/client fields) | Connection details used when the matching `*.enabled` above is `false`. |
| `externalDatabase.existingSecret` (+ `existingSecretPasswordKey`) | Pre-created Secret holding the migration login's Postgres password, instead of `externalDatabase.password` inline (each component's own login is `credentials.postgres`; the Redis password here is the one of `credentials.redis.mode=shared`). Same pattern for `externalRedis.existingSecret`, `externalNeo4j.existingSecret` (all key `password` by default), `s3.existingSecret` (keys `access-key-id` / `secret-access-key`), and `auth.existingSecret` (key `client-secret`). |
| `databaseInit.enabled` | Idempotently creates the 7 Flyway-migrated component databases, and with the bundled Postgres the warehouse (`validation.warehouseDatabase`), before migrations run. Requires the migration login to have `CREATEDB`; disable when a DBA pre-creates them and makes the migration login their owner. |
| `credentials.postgres.<component>` (`username`, `existingSecret`, `key`) | The Postgres login each of run-controller, execution-controller, release-controller, remediation, agent-remediation, agent-chat and dead-letter-controller signs in as (`POSTGRES_USER`), and the Secret and key holding its password (default `continuo_<component>`, key `password`). The migrate Job grants each login its rights on every deploy and fails the deploy, naming the login, when one is missing or has more. With an external Postgres an enabled component's login needs `existingSecret` or a `POSTGRES_PASSWORD` entry in `credentials.files`, or the render fails; with the bundled one the chart generates the passwords into `<release>-logins` and the migrate Job creates the logins. `credentials.postgres.warehouse.username` (default `continuo_warehouse`) is the bundled quickstart's warehouse login. See [CREDENTIALS.md](../CREDENTIALS.md). |
| `credentials.redis.mode` / `credentials.redis.logins.<name>` | `perComponent` (default): each component that uses Redis signs in as its own login (`REDIS_USERNAME`), `streams-init` as `continuo_redis_migrate`, each with the password in its login's `existingSecret` (key `key`, default `password`), and the rule published in `deploy/redis-acl-rules.acl` and `files/redis-acl-rules.json`; with the bundled Redis the chart generates every password and starts Redis with the rules, its `default` user off. `shared`: every component signs in with the one Redis password, for a Redis with no ACL users. `REDIS_ACL_MODE` on the shared ConfigMap; an enabled `components` entry whose `env` or `secretEnv` sets `REDIS_ACL_MODE` fails the render. With an external Redis in `perComponent` an enabled component's login, and `streams-init`'s, needs `existingSecret` (or a `REDIS_PASSWORD` entry in `credentials.files`), or the render fails. |
| `redisInit.createStreams` | `true` (default) runs `streams-init`, which creates every Redis stream and consumer group under the `continuo:` prefix (a `pre-install,pre-upgrade` hook Job with `redis.enabled=false`, a Job of the release with the bundled Redis); no component creates one. Set it to `false` when the Redis login the chart uses may not create streams (`XGROUP CREATE` with `MKSTREAM`): the Job then creates nothing, and the Redis owner runs `/streams-init` from the dead-letter-controller image with a login that may. After Redis loses its data (a failover without persistence, a flush, a restore), run `streams-init` again with `helm upgrade` or by running the Job; consumers stop with "consumer group ... does not exist" until it has run. |
| `database.pool.maxOpenConns`, `database.pool.maxIdleConns` | Postgres pool limits for every Go component that keeps a Postgres database (`DB_MAX_OPEN_CONNS`/`DB_MAX_IDLE_CONNS`; catalog and egress-proxy keep none). 0 keeps each component's own default. Set the two together; `maxIdleConns` may not exceed `maxOpenConns`. Each limit is a cap per pod, and the sum of the caps is the worst case: with the defaults and one replica of each component, 117 pooled connections plus nine `LISTEN` connections outside the pools (one per pod of the six components that run an outbox relay: run-controller, execution-controller, release-controller, remediation, agent-remediation and dead-letter-controller; one more in execution-controller and two more in run-controller), 126 in all; consumers handle one message at a time, so steady-state use is far lower. `maxOpenConns` replaces the default of every one of those components at once, the largest of which is execution-controller's 30: a lower value can leave a component's handlers waiting for a connection. To fit a small Postgres, lower the low-concurrency components one at a time through their `components[].env` (`DB_MAX_OPEN_CONNS`/`DB_MAX_IDLE_CONNS`), or raise Postgres `max_connections`. |
| `maintenance.enabled` | Refuse new work while letting running work finish. When enabled (default false), ui, the public release API and the CLI refuse new runs, releases, remediation retries, schedule edits (a cron saved, paused, resumed or removed) and dead-letter redrives with HTTP 503 / gRPC `UNAVAILABLE` and the message "continuo is in maintenance mode"; run-controller consumes each cron slot that comes due with no run (it is not caught up afterwards); release-controller activates no queued release; agent-remediation records each try that comes due as skipped, and **Retry remediation** in the UI starts it once maintenance is off. Runs, releases and the release checks of fixes already in progress complete. Changing it restarts every continuo component (the shared ConfigMap changes); turn it on with `helm upgrade <release> <chart> --reuse-values --set maintenance.enabled=true` and off again with `--set maintenance.enabled=false`. Five components (`run-controller`, `release-controller`, `agent-remediation`, `dead-letter-controller`, `ui`) refuse to start unless `MAINTENANCE_ENABLED` is exactly `true` or `false`. The chart always sets it; a deployment that does not use the chart must set it. |
| `networkPolicy.enabled` | Default-deny ingress within the release plus allow rules derived from the components' call graph and, with `egress.enabled`, the egress rules that keep the agents behind egress-proxy (default true). It also installs the Job network policy (below), and the worker, told so as `WORKER_JOB_NETWORK_POLICY=on`, takes no work until its network policy check proves the cluster enforces it: on a CNI that does not enforce NetworkPolicy, where every policy is inert, set it false, which switches the check off. With it false nothing stops a connection that skips the proxy, and nothing limits what a Job pod reaches. |
| `networkPolicy.jobs.destinations` / `networkPolicy.jobs.apiServerAddresses` | The Job network policy ([JOB-NETWORK.md](../JOB-NETWORK.md)): the pods of the worker's Jobs and check Jobs, each labelled `continuo.dev/job-network`, which one NetworkPolicy, `<release>-job-egress`, selects, so the worker's network policy check runs under the very policy every Job runs under, may connect only to the cluster's DNS, the worker's file and telemetry ports, the bundled Postgres (with `postgresql.enabled`) and each entry of `destinations` (default `[]`): TCP `ports` and either a `cidr` outside the cluster or pods of the cluster by `podLabels` and `namespace` (the release namespace when unset), such as `{cidr: 10.20.0.0/16, ports: [5432]}` or `{podLabels: {cnpg.io/cluster: warehouse}, ports: [5432]}`. The chart cuts the unspecified, loopback and link-local ranges, the cloud metadata addresses and each range of `apiServerAddresses` (default `[]`, the API server's own addresses, as its EndpointSlice lists them), every IPv4 range with its NAT64 form under `64:ff9b::/96`, out of every `cidr`, and fails the render on a `cidr` that lies wholly inside one of them or inside the IPv4-mapped range `::ffff:0:0/96`, on an `apiServerAddresses` entry inside that range (write an IPv4 address as itself), and on an empty `destinations` while the warehouse is not the bundled Postgres (`postgresql.enabled` false, or `validation.engine` not `postgres`). A pod destination in the release namespace still needs its own ingress rule. |
| `egress.enabled` | Sends the outbound HTTP and gRPC traffic of agent-chat and agent-remediation through egress-proxy, a forward proxy that admits a connection only to a host and port on its allowlist (default true). The chart sets `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY` on both agents, and with `networkPolicy.enabled` adds NetworkPolicies that drop every connection that skips the proxy (see [Outbound traffic](https://github.com/carolsimone/continuo/blob/main/deploy/README.md#outbound-traffic)). It renders the allowlist into the ConfigMap `<release>-egress-proxy`, from `llm.baseUrl` (else the provider's public API), the `GITHUB_BASE_URL` of agent-remediation's `components` entry (its `env` only; with `codeload.<host>` for archive downloads), `s3.endpointUrl` when `minio.enabled` is false, and the two lists below. A URL whose host is an IP address stays out of the allowlist, as does every other IP address the agents are given: egress-proxy admits host names only, and the agents reach those directly (see `egress.directDestinations`). A URL whose host is no valid host name (an underscore, for one) or whose port is outside 1-65535 fails the render, naming the setting. When nothing is left to allow, no egress-proxy object renders and the agents get no proxy variable; their NetworkPolicy still applies. With `egress.enabled` false no proxy runs, no proxy variable is set and the agents' egress is open: set your own proxy variables in their `env`, or manage egress natively (Cilium, GKE Dataplane V2). While it is true, a `components` entry for either agent that sets `HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY` or `S3_ENDPOINT_URL`, or a `GITHUB_BASE_URL` in the `secretEnv` of either agent, fails the render. |
| `egress.allowedDomains` | Extra hosts the proxy admits (default `[]`): `host` or `host:port` (port 443 when omitted), or `*.example.com` for every name below `example.com`. An entry is a DNS name with at most 253 characters, in labels of 1-63 letters, digits and inner hyphens. Rendering fails, naming the key and the entry, on an entry that holds whitespace, a scheme, path, query, fragment or `user@`, an IP address (including forms such as `127.1` or `2130706433`), a bare `*` or a wildcard with fewer than two labels after it, a port outside 1-65535 or with a leading zero (`:0443`), or anything that is not a string. An internationalised name is written in its punycode (`xn--`) form: a non-ASCII entry fails the render, and a non-ASCII URL host is left out of the allowlist. |
| `egress.privateDomains` | The same, for hosts that may resolve to private addresses, such as `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`, `100.64.0.0/10` and `fc00::/7`. The hosts of `llm.baseUrl`, a GitHub Enterprise `GITHUB_BASE_URL` and `s3.endpointUrl` may resolve to private addresses without being listed. The proxy never connects to loopback, unspecified, link-local (`169.254.0.0/16`, `fe80::/10`) or cloud-metadata addresses, whatever the entry says. |
| `egress.directDestinations` | Addresses the agents reach without the proxy (default `[]`), as `{cidr, ports}` entries such as `{cidr: 203.0.113.10/32, ports: [5432]}`: a Postgres or Redis on a public address, for one. `cidr` is an IPv4 or IPv6 range with a prefix length of 1 or more and no address bit set past it; `ports` are whole numbers from 1 to 65535, written without a leading zero: YAML reads an unquoted `0443` as the octal number 291, which the chart cannot detect. Rendering fails, naming the entry, on a malformed one and on a range that overlaps loopback, link-local, the unspecified network, a cloud metadata address, IPv4-mapped IPv6 or a NAT64 address of those: a whole `100.64.0.0/10` or `fc00::/7` fails because it contains a metadata address, so list the narrower ranges you need. Every IP address the agents are given (the host of `llm.baseUrl`, `GITHUB_BASE_URL`, `s3.endpointUrl`, or of a URL or `host:port` in their `env` or a `global.*GrpcAddr`) and an `externalDatabase.host` or `externalRedis.host` that is a public IP address are added for you, on their ports. An external Postgres or Redis on a private network, or running as a pod of another namespace, needs no entry; one at a host name that resolves to a public address does. |
| `egress.proxy.replicas` | Replicas of egress-proxy (default 2). |
| `egress.proxy.maxTunnels` | The most tunnels and forwarded requests one replica holds open at once (default 1024, `EGRESS_MAX_TUNNELS`); further ones are refused. |
| `egress.proxy.resources` | Resource requests and limits of the proxy container (default requests `50m` / `64Mi`, limits `500m` / `256Mi`). |
| `metrics.port` | Port every Go component, egress-proxy included, and topology-controller serve Prometheus `/metrics` on (`METRICS_PORT`, default 9464; must differ from every component's ports and, with `egress.enabled`, from the proxy's ports 3128 and 8093 while the proxy renders). |
| `metrics.podAnnotations` | Adds `prometheus.io/{scrape,port,path}` annotations to those pods (default true). |
| `metrics.scrapeNamespaceSelector` | Namespace selector admitted to the metrics port by the NetworkPolicy; empty (default) admits none. |
| `ingress.enabled` / `ingress.className` / `ingress.host` / `ingress.annotations` / `ingress.tls.*` | Front door for `ui` only. Fully values-driven — no ingress class or cert-manager/ACME assumptions are baked in; set them yourself (see `values-byo.yaml.example`). With `networkPolicy.enabled` it also renders an allow rule for cert-manager's HTTP-01 solver pods (matched by their `acme.cert-manager.io/http01-solver` label, port 8089) so ACME challenges pass the default-deny; the rule selects nothing on installs without cert-manager. |
| `auth.operatorEmails` / `auth.viewerEmails` / `auth.roleMapping` | Role assignment for authenticated users. With `dex.enabled: true`, `operatorEmails` defaults to the Dex demo user's email. |
| `llm.provider` | `anthropic`, `openai` or `openai-compatible`. |
| `llm.baseUrl` | Server root the agents send LLM requests to, without `/v1` (default `""`). Empty: the provider's public API. Required for `openai-compatible`. |
| `llm.model` / `llm.apiKey` (or `llm.existingSecret`) | Optional. Empty `apiKey`: agent-chat and agent-remediation still boot and serve, but LLM (Large Language Model) calls fail until it is set. |
| `github.token` / `github.appId` / `github.installationId` / `github.appPrivateKey` (or `github.existingSecret`) | Optional. `token` is a read-only PAT (Personal Access Token) agent-remediation uses to fetch source; the `app*` fields are a GitHub App ui uses to open fix PRs (Pull Requests) — Create-PR returns `503` until they're set. |
| `projectRepos` | agent-remediation's project map, `{<project>: <folder>}`: each project's root (dbt or python) within its repository (default `{}`). It is the whole map, so a project with no entry gets no fix, and agent-remediation hands each of its failing nodes to a human. An empty value (`--set-string projectRepos.<project>=`) maps a project at the repository root. A change rolls agent-remediation. |
| `streamReaper.enabled` / `streamReaper.schedule` / `streamReaper.retention` | Stream trimming, run every 5 minutes by dead-letter-controller (`STREAM_TRIM_ENABLED`, `STREAM_RETENTION`). `retention` (default `72h`, between 0 and `720h`) is how long an entry a lagging consumer group still needs is kept before it is stored as a dead letter and trimmed. `enabled: false` stops trimming. `schedule` is ignored. See the note below the table. |
| `catalog.backup.enabled` | Whether catalog backs up each tenant's graph on `catalog.backup.schedule` (default `true`; `CATALOG_BACKUP_ENABLED`). `false` runs no scheduled backups; `catalog-backup take` still works. See [Catalog backup and restore](#5-catalog-backup-and-restore). |
| `catalog.backup.schedule` | When catalog takes its backups, in UTC: a five-field cron or an `@` descriptor such as `@daily` or `@every 6h` (default `0 2 * * *`; `CATALOG_BACKUP_SCHEDULE`). A slot catalog misses while it is down is not caught up; the next slot runs. Rendering fails on a value that is neither five fields nor an `@` descriptor, and catalog refuses to start on a schedule its cron parser rejects, one that starts with `CRON_TZ=` or `TZ=`, or an `@every` under a minute. |
| `catalog.backup.keep` | How many of each tenant's newest backups catalog keeps (default `7`; `CATALOG_BACKUP_KEEP`); after each stored backup it deletes the rest. A whole number of at least 1. A hand-run `catalog-backup take` prunes with the same value. |
| `catalog.contractHistory.retentionDays` | How many days of contract versions catalog keeps (default `0`, which keeps every version; `CONTRACT_HISTORY_RETENTION_DAYS`). Above 0, catalog's retention sweeper deletes a version once its promotion is older than that, never a node's current contract or the version before it. A whole number from 0 to 36500 (100 years): rendering fails on any other value, and catalog refuses to start on it. |
| `nodeTelemetry.queryListDays` | How many days run-controller keeps the query list of each attempt of a node, counted from the attempt's end (default `90`; `NODE_TELEMETRY_QUERY_LIST_DAYS`). The list says which queries the node's runtime sent, with their kind, table, time and rows, never their text. run-controller's retention sweeper deletes an older list; the attempt keeps its other numbers and the totals of its queries per kind. The message that brought a list to run-controller is a copy of it, which stays in run-controller's database for at least 30 days, also with a lower value here. A whole number from 1 to 36500 (100 years): rendering fails on any other value, and run-controller refuses to start on it. |
| `contracts.publish.server.host` / `.port` / `.database` | The warehouse entry (`servers`) of the contract files catalog writes to `tenants/<tenant>/contracts/live/` in the bucket (default empty, 0, empty; `CONTRACTS_SERVER_HOST`, `CONTRACTS_SERVER_PORT`, `CONTRACTS_SERVER_DATABASE`). With a `host`, each file names the warehouse (`type`, `host`, `port`, `database`, and the contract's `schema`), so a catalog tool that reads the folder can bind a contract to its table. The `type` is `postgres`, `trino` or `duckdb`, from `validation.engine`. `database` is the catalog name on `trino`; on `duckdb`, `host`, `port` and `database` name the Postgres that holds the DuckLake catalog, and the entry carries them in its `database`, the path DuckDB attaches the lake with (`ducklake:postgres:dbname=<database> host=<host> port=<port>`), since ODCS's `duckdb` server takes no `host` or `port`. An empty `database` uses `validation.warehouseDatabase`. A `host` that is empty or only blanks is no host: no file carries a `servers` entry, and `port` and `database` are ignored. Blanks around a host or a database are trimmed. With a host, rendering fails unless `port` is a whole number from 1 to 65535 and a database that is not blank resolves. catalog refuses to start on the same values. A change rewrites every file when catalog restarts. |
| `contracts.ontology.enabled` / `.baseUrl` | The install's ontology (default `false` and empty; `ONTOLOGY_ENABLED`, `ONTOLOGY_BASE_URL`). `enabled` is read by topology-controller and release-controller, which each refuse to start on any value other than `true` or `false`. While it is `false`, release-controller refuses a release of kind `ontology` with HTTP 400, and topology-controller stores each contract without its ontology part and ignores an ontology a release carries. While it is `true`, a release that carries the install's ontology resolves the contracts of the projects the ontology declares and checks them against it. `baseUrl` is read by catalog: empty publishes the ontology links of a contract as stored, each starting with `continuo-ontology:`, and an absolute `http://` or `https://` URL with a host name, no credentials, no query, no fragment and no whitespace is put, with a slash, in front of each link in the live contracts folder and in `continuo node data-contract`. catalog trims one trailing slash and refuses to start on a value that is not empty and not such a URL. The schema refuses more than catalog does: an IPv6 literal, an empty port, an upper-case scheme, a host with a character other than letters, digits, `.`, `_`, `~` and `-`, and a path with a character other than letters, digits, `._~-!$&'()*+,;=:@/` and `%XX` escapes. [docs/ontology.md](../../docs/ontology.md) says what the ontology is and how to bind a contract to it. A change to either restarts every continuo component, and a change to `baseUrl` rewrites every file of the live folder when catalog restarts. |
| `credentials.delivery` | How the chart hands the credentials (`POSTGRES_PASSWORD`, `REDIS_PASSWORD`, `NEO4J_PASSWORD`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `LLM_API_KEY`, `GITHUB_TOKEN`, `GITHUB_APP_PRIVATE_KEY`, `AUTH_OIDC_CLIENT_SECRET`, `OBJECT_ENCRYPTION_KEY`) to the pods. `env` (default): each is an environment variable read from its Secret. `file`: the chart mounts the same Secret keys read-only under `/var/run/secrets/continuo`, one file per variable named after it, and sets `<VAR>_FILE` to the file, so no credential is in the environment; a key the chart knows is empty (`llm.apiKey` or a GitHub key left unset) is left out. Rendering fails on any other value. Install-time only: it shapes the Deployments, and every component reads both forms (see the note below the table). |
| `objectEncryption.existingSecret` / `objectEncryption.existingSecretKey` | The install key every tenant's encrypted files are keyed from (see [The install key](#the-install-key)). Empty (default): the chart generates the key on the first install in the Secret `<release>-object-encryption`, keeps it across upgrades and on uninstall. Set: the Secret you manage, holding the standard base64 of 32 bytes under `existingSecretKey` (default `object-encryption-key`). It reaches execution-controller, remediation, agent-remediation and topology-controller as `OBJECT_ENCRYPTION_KEY`, and each refuses to start without it. Back the key up: the encrypted files open only with it. |
| `credentials.files` | Credentials your company puts in the pod as files of its own (the Vault Agent injector, a Secrets Store CSI volume), per component: `{<component>: {<VAR>: <path>}}`, default `{}`. The chart attaches no Secret for those and sets `<VAR>_FILE` to the path, whatever the delivery; add the pod annotations, ServiceAccount annotations and volumes that put the file there to the component's `components` entry. A component with no enabled `components` entry, or a key that is not one of the credentials above, fails the render. With the Vault Agent injector, a Postgres or Redis password given this way also needs the pod annotation `vault.hashicorp.com/agent-init-first: "true"`, so the file exists before the component's wait init containers read it. Install-time only. |
| `execution.machineTimeoutMinutes` / `execution.startTimeoutMinutes` | How long a Job may take to start, in two parts, each with its own limit. `machineTimeoutMinutes` (default `60`, whole minutes from 1 to 1440; `JOB_MACHINE_TIMEOUT_SECONDS`) is how long it may wait for a machine, from its creation until Kubernetes gave its pod one: raise it when your cluster is often full, or takes long to add a machine. Past it the attempt fails `machine_timeout`, and its message holds Kubernetes' reason, such as `no machine for 60 minutes: 0/3 nodes are available: 3 Insufficient memory`. `startTimeoutMinutes` (default `15`, whole minutes from 1 to 120; `JOB_START_TIMEOUT_SECONDS`) is how long the pod may then take to start a container: to pull its images and mount its Secrets. Past it the attempt fails `start_timeout`. A task that fails with either is not retried, and neither takes anything from the task's own timeout. Both hold for tasks, release check Jobs and schema Jobs (a schema Job that got no machine is not tried again, one that did not start in time is); the drop of a seed's dependents keeps its own 20 seconds. agent-remediation waits `machineTimeoutMinutes` longer than its `RELEASE_CHECK_TIMEOUT` (`20m`) for the release check of a fix. Rendering fails on any other value, and execution-controller and agent-remediation refuse to start on it. |
| `execution.jobServiceAccount.name` / `.annotations` / `.imagePullSecrets` | The ServiceAccount every Job pod runs under: the worker names it in each Job it creates (`JOB_SERVICE_ACCOUNT` on the shared ConfigMap, which the worker requires at boot). Default name `continuo-job`; a name has at most 63 characters, since it is also the account's `app.kubernetes.io/name` label. The chart creates it with no Role or RoleBinding and with `automountServiceAccountToken: false`, and no Job pod mounts its token for the Kubernetes API. `annotations` go on it; `imagePullSecrets`, when set, replaces the top-level `imagePullSecrets` on it: the pull secrets Job pods pull team images and continuo's own images with. |
| `worker.id` / `worker.jobCapacity` / `worker.port` / `worker.resources` | The worker the chart installs beside execution-controller (Deployment `worker`, one replica, `Recreate`). `id` (default `worker`) is the worker id its certificate names; `jobCapacity` (default `50`, from 1 to 10000) the Jobs it offers to run at once, which it tells execution-controller in its Hello; `port` (default `50057`) execution-controller's worker port (`WORKER_GRPC_PORT`), on its pod and its Service, where the worker connects with mutual TLS that execution-controller ends itself (a load balancer in front must pass it through unopened); `resources` is the size of the worker's own pod, not of its Jobs, and defaults to requests `50m` / `256Mi`, limits `500m` / `512Mi`: the worker reads each container's log as it prints, and again after it ended, holding some tens of KiB per container (about 4.5 MiB at most, for lines over 1 MiB), and uploads it in parts, so a container that prints more than 8 MiB holds one 8 MiB part in its memory while it prints, one that prints less about what it printed; raise the limit for a worker that runs many loud Jobs at once. The worker sets Go's soft memory limit to 90% of its memory limit (an operator's `GOMEMLIMIT` wins). Its health server listens on 8097, or 8098 when `metrics.port` is 8097; `metrics.port` may not equal `worker.port`. The worker registers at its first start and keeps its key and certificate in `<release>-worker-identity`; its Role reaches that Secret and its registration Secret, by name, and no other Secret, and every Job, pod and pod log of the release namespace, for the Jobs it runs ([what it runs](../../docs/arch/components/worker.md#what-it-runs)). Its Jobs run under `execution.jobServiceAccount`, and it deletes a finished one `execution.jobTTLMinutes` after execution-controller stored its exit record. With `networkPolicy.enabled` only the worker reaches the worker port. A `components` entry named `worker` fails the render. To remove a worker, insert its row into execution-controller's deny list: `INSERT INTO worker_removals (tenant_id, worker_id) VALUES ('default', 'worker');` in the `continuo_execution` database. Its live connection closes within seconds, and its next registration, connection and certificate renewal are refused. Delete the row to let it in again. |
| `worker.jobSizes` / `worker.projectJobSizes` | How much CPU and memory each container of the worker's Jobs requests, and how much it may use. `jobSizes` holds one size per size group, the kind of work a Job does: `dbt` (a dbt task, and each Job of a release check in which the project's dbt creates a seed's, model's or snapshot's empty table), `compile`, `python-node`, `python-csv` and `python-api` (a Python task, by its node type) and `validation` (every other Job of a release check, and the limits of the worker's own check Jobs), each as `{requests: {cpu, memory}, limits: {cpu, memory}}`; a value a group leaves out is taken from `default`, which must set `requests.cpu`, `requests.memory` and `limits.memory`. The defaults request `250m` and `256Mi` (`compile` `512Mi`, `validation` `128Mi`) and allow `1Gi` (`compile` and the Python groups `2Gi`), with no CPU limit. The worker's check Jobs and the drop of a seed's dependents request nothing, so they never wait for room. `projectJobSizes` (default `{}`) maps a project's name to its own sizes, by size group, each value in place of the group's for that project alone. CPU is a number of cores or thousandths of one (`0.5`, `500m`), memory a whole number of a unit (`512Mi`, `2Gi`). A name that is no size group, a value in any other form and a request over its limit fail the render, and the worker refuses to start on them (`WORKER_JOB_SIZES`, `WORKER_PROJECT_JOB_SIZES`). A container over its memory limit is killed alone: a task fails `oom_killed` and is retried with twice the memory, up to `worker.maxJobSize`, and a release check is rejected `job_out_of_memory`, naming the Job, its limit and the setting. [Job sizes](../README.md#job-sizes) says how to size an install, and what to set in a namespace with a ResourceQuota. |
| `worker.maxJobSize` | The maximum Job size: the most memory and CPU a team may ask for one of its nodes (`meta.memory` and `meta.cpu` of a dbt node, `memory` and `cpu` of a Python contract). `default` (`{cpu: "4", memory: 8Gi}`) holds for every project and must set both; `projects` (default `{}`) maps a project's name to its own, a value left out being the default's. A release with a node that asks for more is rejected `job_size_over_maximum`, naming each node, what it asks for and the maximum, and the worker refuses such a Job, whose task is not retried. The chart writes it into the ConfigMap `<fullname>-worker-settings` (key `maxJobSize`), which the worker watches and tells execution-controller, so a change applies within seconds, with no restart. It is also the most memory a task gets after a memory kill: one killed there fails `oom_killed_at_maximum` and is not retried. It never bounds `worker.jobSizes` or `worker.projectJobSizes`. CPU and memory have the form of the Job sizes, each above 0; any other value fails the render, and the worker takes no new Run while its settings hold no maximum it can read. [What a team asks for, and the maximum](../README.md#what-a-team-asks-for-and-the-maximum) says more. |
| `worker.kubeClientQPS` / `worker.kubeClientBurst` | The request rate limit of the worker's Kubernetes client, which every request of the worker to its cluster's API server waits for: at most `kubeClientQPS` requests a second (default `100`, from 1 to 1000) and `kubeClientBurst` at once (default `200`, from 1 to 2000, at least the QPS), passed as `WORKER_KUBE_CLIENT_QPS` and `WORKER_KUBE_CLIENT_BURST`. One attempt sends about 15 requests (its Job's creation, the log follows of its containers and the last read of each log, the live reads before each step that cannot be undone, its stage-in step's log read at its end, its seal and its deletion), so with short Jobs keep `kubeClientQPS` at least 2 times `worker.jobCapacity`. Each request is load on the cluster's API server, and the workers that share one cluster add up there. The worker deletes the Jobs whose debugging window passed at most a tenth of `kubeClientQPS` a second, and `continuo_worker_kubernetes_api_throttle_seconds` shows how long its requests wait at the limit ([OBSERVABILITY.md](../OBSERVABILITY.md)). A burst below the QPS fails the render, and the worker refuses to start on a value out of range. The worker reads both at start: `helm upgrade` restarts it. |
| `worker.files.cacheBytes` / `worker.files.bufferBytes` / `worker.files.streams` / `worker.files.diskSizeLimit` | The files the worker's Jobs read and write go through the worker, so no Job pod needs continuo's storage keys for them. Each Job whose recipe names inputs gets a `stage-in` init container, which reads them (such as a dbt task's parse cache) from the worker's file port, and, when its recipe has outputs, a `stage-out` step; both run the worker's image (`WORKER_IMAGE`). The file port is 8099, or 8100 when `metrics.port` is 8099, on the Service `worker`; with `networkPolicy.enabled` only pods labelled `continuo.dev/job-network` (the pods of the worker's Jobs and check Jobs, the network policy check's among them) reach it. The same Service and the same pods reach the worker's telemetry port, 8101, or 8102 when `metrics.port` is 8101, which takes the node telemetry of the Jobs' pods, each with its pod token. The worker keeps one copy of each input that never changes, so the pods of one release cause one download: `cacheBytes` (default `2147483648`, from `67108864` to `1099511627776`) is how many bytes the copies may take, the copy used longest ago going first (`WORKER_FILE_CACHE_BYTES`); `bufferBytes` (default `1073741824`, from `67108864` to `1099511627776`) how many bytes the inputs the worker buffers on its disk to check their stamps, before a pod reads a byte, may take at once: an input that does not fit beside the ones buffered now is answered 503 and the `stage-in` step tries it up to 5 times in about 15 seconds, and one still without room, or larger than this, is not served: a parse cache is then left out (`WORKER_FILE_BUFFER_BYTES`); `streams` (default `8`, from 1 to 256) how many file transfers between the worker and execution-controller run at once (`WORKER_FILE_STREAMS`); `diskSizeLimit` (default `6Gi`, a whole number of `Ki`, `Mi`, `Gi` or `Ti` above zero) the size of the emptyDir at `/worker-files` that holds the copies, the buffered inputs, the outputs waiting to be handed on, the log backup of each container log the worker follows, from its first byte until the customer's bucket holds the log, and, until each attempt's exit record is sealed, the failed-log copy of each container log the worker reads (each about the size of the log): larger than `cacheBytes` and `bufferBytes` together (the copies kept and the ones being written stay within the one, the buffers within the other) by room for the outputs, the logs of the containers that run at once and those the bucket has not taken, and a replaced copy a pod still reads, or Kubernetes evicts the worker when the folder outgrows it. The worker gets it too (`WORKER_FILE_DIR_SIZE_LIMIT`) and measures the folder every 15 seconds: from 90% of it the worker is not ready and refuses every new Run as `worker_not_ready`, naming the check `file_folder` and the part that holds the most, until the folder holds less than 75%, while the running Jobs go on; while the folder is that full the worker gives back its copies of inputs, the ones used longest ago first, until it holds less than 75%; `continuo_worker_file_folder_bytes` shows each part (`deploy/OBSERVABILITY.md`). |
| `worker.recipes.allowedImages` / `worker.recipes.maxDeadlineSeconds` / `worker.recipes.scratchSizeLimit` | The worker's rules for the recipe of each Job execution-controller hands it; a recipe that breaks one is refused before any Job is created, and the attempt fails `recipe_refused`, which run-controller never retries, its message naming the rule. Every image must be named by a sha256 digest (`image_without_digest`) and lie under a repository the worker allows (`image_not_allowed`): continuo's own (`<global.imageRegistry>/<global.imageRepositoryPrefix>`), the team image prefix (`global.teamImagePrefix`, Docker Hub's library when empty) and each entry of `allowedImages` (default `[]`), a registry host (`registry.acme.com`), a host and a path (`ghcr.io/acme`) or a Docker Hub namespace (`acme`), with no tag or digest; list the registry of each Python project whose image lies elsewhere, since a Python release names its whole image. The three reach the worker as `WORKER_ALLOWED_IMAGES`. `maxDeadlineSeconds` (default and maximum `698400`, the longest deadline continuo writes) is the longest deadline a recipe may give its Job, its wait for a machine included (`deadline_over_cap`, `WORKER_MAX_DEADLINE_SECONDS`); a value below `execution.machineTimeoutMinutes` plus `execution.startTimeoutMinutes` plus `runs.taskTimeoutHours`, the deadline of every release check Job, fails the render, and so does a repository the worker cannot allow, whether listed in `allowedImages` or made by `global.imageRegistry`, `global.imageRepositoryPrefix` or `global.teamImagePrefix`. `scratchSizeLimit` (default `10Gi`, from `64Mi` to `1Ti`) is the size limit of each scratch folder of a Job, an emptyDir; Kubernetes evicts a pod whose folder outgrows it (`WORKER_SCRATCH_SIZE_LIMIT`). A chart rendered from a checkout or at another `global.imageTag` names continuo's own images by tag, which the worker refuses: record their digests first with `scripts/release/pin-image-digests.sh`. |
| `worker.maskPatterns` | Extra patterns that continuo's `mask` program masks inside every Job pod, beside the values of the Secrets a container receives, which reach the worker as `WORKER_MASK_PATTERNS` (JSON), default `[]`. Each is a Go regular expression (RE2 syntax), every match of which becomes `[MASKED]` in each line a container with a secret role prints, before the line leaves the pod. A pattern sees the line with its line break, so for the end of a line write `\s*$`, as in `tok-[0-9a-f]+\s*$`: `$` alone finds nothing there. The line break itself stays in the log. A pattern that does not compile, or that matches an empty text, stops the worker at start-up, naming the setting. |
| `worker.logBucket.bucket` / `prefix` / `endpointUrl` / `region` / `existingSecret` | The customer's bucket: the worker writes the full log of every container its Jobs run there, already masked, as the container prints it, at `<prefix>/<job>/<attempt>/<container>.log` (`WORKER_LOG_BUCKET`, `WORKER_LOG_PREFIX`), and reads a log from there when someone opens one continuo keeps no copy of; continuo keeps only a failed attempt's log, its long runs of printed rows cut. `bucket` empty (default): the install's own bucket, endpoint, region and keys. Set: `endpointUrl` (empty for AWS S3), `region` (empty for `us-east-1`) and `existingSecret`, a Secret with the keys `access-key-id` and `secret-access-key` (empty: the cloud SDK's default credential chain, such as the worker pod's own cloud identity; install-time only). `prefix` defaults to `continuo-logs`. The worker writes each log into a log backup in its file folder too (`worker.files.diskSizeLimit`), until the bucket holds the log. While the bucket cannot be written, the log backups wait there for it, and the worker is not ready and refuses every Run as `worker_not_ready` naming the check `log_bucket`, checking again every minute. Set a lifecycle rule on the bucket that ends incomplete multipart uploads. |
| `worker.nodeTelemetryExport.endpoint` / `worker.nodeTelemetryExport.headersSecret` | Node telemetry export ([node-telemetry-export.md](../../docs/node-telemetry-export.md)): the worker sends the spans of each ended attempt to your own monitoring tool, as OpenTelemetry over HTTP (`WORKER_NODE_TELEMETRY_EXPORT_ENDPOINT`). `endpoint` is the base address, `http://` or `https://` with a host name or an IPv4 address, without `/v1/traces`, which the worker adds, and with no user name, password or query; the render fails on any other. Empty (default): nothing is sent. `headersSecret` names a Secret of yours in the release's namespace, whose every key is the name of a header and its value the header's; the chart mounts it in the worker's pod (`WORKER_NODE_TELEMETRY_EXPORT_HEADERS_DIR`), so the worker needs no permission to read it. The render fails on a Secret with no `endpoint`, and on a name inside the reserved `continuo-api-` prefix. |
| `worker.secretRoles` | The Secret each project's Jobs sign in with, by role, which reach the worker as `WORKER_SECRET_ROLES` (JSON). A recipe names a secret role, never a Secret, and the worker attaches the Secret this map gives the recipe's project: `warehouse` (the project's warehouse login), `warehouse_verify` (the login a fix's release check runs the fix's code with, which your grants let read what the project reads and create only in the candidate schemas), `csv_source` (the storage keys a `python-csv` node reads its CSV source with, which must name its `keys`, so the node never gets the whole Secret) and `api_secret` (the list of `continuo-api-<name>` Secrets its Python nodes may name). The first three take `secret` (a Secret in the release namespace), `keys` (environment name to Secret key; empty: every key of the Secret) and `values` (environment name to a plain value, such as `S3_ENDPOINT_URL`). Default `{}`: there is no default login, so the worker refuses every Job that signs in (`unknown_secret_role`), and the attempt fails `recipe_refused`, naming the role and the project; a release check whose Job the worker refuses is rejected `recipe_refused`, which starts no fix. The schema refuses any other role, and the render a role Secret inside the reserved `continuo-api-` prefix and an environment name under both `keys` and `values`. [WAREHOUSE-LOGINS.md](../WAREHOUSE-LOGINS.md) says how to make each project's logins and grants. |
| `worker.policy` | The customer's policy file, which the chart writes into the ConfigMap `<fullname>-worker-policy` and the worker watches by name (`WORKER_POLICY_CONFIGMAP`): for each secret role, the image repositories that may receive it and the commands each may run, each the words a command starts with, read past continuo-dbt's `--`. A role the file does not name goes to no container, and a recipe that breaks it is refused before any Job (`policy_refused`; the attempt fails `recipe_refused`, naming the role, the image and the command). While the ConfigMap is missing or holds a file that cannot be read, the worker refuses every Run as not ready (`worker_not_ready`, retried). A change applies within seconds, with no restart. `null` (default): the starting file, each role to every repository the worker allows images from, with the commands continuo's own recipes run (`files/worker-policy.yaml`); set, the file is written whole, and a command a later version adds is refused until it is listed (the CHANGELOG names them). |
| `worker.admissionPolicy.mode` | Whether the chart installs the worker's admission policy: a ValidatingAdmissionPolicy and its binding, both cluster-wide and named `<fullname>-worker-jobs.<namespace>`, which Kubernetes applies to every Job created in the release namespace, whoever creates it, so a worker that is broken, or broken into, still cannot create a Job outside its rules. It refuses a Job, naming the rule, that does not run under the Job ServiceAccount (`execution.jobServiceAccount`) with `automountServiceAccountToken: false`; breaks Kubernetes' Restricted pod settings; mounts anything but emptyDir folders with a size limit, Secrets and, in its main container, the pod token (a token for continuo's worker alone); names a Secret (a volume, an image pull Secret, `envFrom` or `secretKeyRef`) that `worker.secretRoles` does not map for the project the Job names in its note `continuo-worker/project`, which the worker writes (a Job that names none gets no Secret); has no deadline (or one of 0) or one over `worker.recipes.maxDeadlineSeconds`; or runs an image not named by a sha256 digest or from outside the repositories the worker allows. A Job keeps the pod template and the deadline it was created with: a change to either is refused. The chart's own setup Jobs (`db-init-migrate`, `streams-init`, `minio-bucket-init`) are left out when whoever creates one may delete the policy's binding, as whoever installs the chart may, and the worker never is: run any other Job of yours in another namespace. `auto` (default) installs it on Kubernetes 1.30 or later when the chart names continuo's images by digest, as the published chart does, and leaves it out on an older cluster or with a chart that names them by tag (one from the source tree, whose `files/image-digests.yaml` records no digest), since the policy would refuse the worker's own Jobs, saying why in the install notes; `on` installs it whatever the chart's record of digests, and stops the install on an older cluster; `off` leaves it out; `on` and `off` may be written without quotes. The chart reads the cluster's version (`helm template`: `--kube-version`). The identity that runs Helm needs the right to create and delete cluster-wide admission policies and their bindings, since an upgrade's setup Jobs are left out only for an identity that may delete the binding: without it, set `off`. Read by the chart alone. |
| `worker.paused` | The customer's pause switch (default `false`), which the chart writes into the ConfigMap `<fullname>-worker-settings` (key `paused`) and the worker watches by name (`WORKER_SETTINGS_CONFIGMAP`). While it is `true`, the worker takes no new Run: each fails `worker_not_ready`, naming the pause, and is tried again, each try counting against the task's retries; the Jobs already running finish. The worker page shows it as paused, while Kubernetes still counts its pod Ready, so a `helm upgrade --wait` that pauses it ends. A change applies within seconds, with no restart; `kubectl patch configmap <fullname>-worker-settings -p '{"data":{"paused":"true"}}'` pauses it until the next `helm upgrade` writes `worker.paused` again. While that ConfigMap is missing, or its key holds no boolean, the worker takes no new Run either. |
| `worker.proxy.httpsProxy` / `worker.proxy.noProxy` | The forward proxy of the worker's connection to execution-controller, which reach the worker as `HTTPS_PROXY` and `NO_PROXY` (each only when set). Empty (default): the worker dials directly. `httpsProxy` is `http://host:port` (or `host:port`), or `http://user:password@host:port` for a proxy that asks for a password, which then shows in the worker Deployment; only a plain `http://` proxy that answers `CONNECT` works, the port (1 to 65535) is required, and any other value fails the render (the worker refuses to start on one too). `noProxy` lists the hosts, domains (`.example.com`), addresses and CIDR ranges the worker reaches directly, comma-separated. The worker tunnels through the proxy unopened and trusts only the worker certificate authority, so a proxy that inspects the traffic makes the connection fail: the worker logs `a proxy inspects traffic to <address>; add it to the inspection exclusion list`, with the proxy and the authority that signed the certificate it received, shows the same on `/status` of its HTTP port and counts the connection as `inspected` in `continuo_worker_connections_total`, and keeps retrying. A certificate that names the worker certificate authority but that another key signed is no proxy: the worker reports that the authority changed and its current `ca.crt` belongs in the registration Secret. Exclude execution-controller's address from inspection on such a proxy. The worker always reaches its own cluster's Kubernetes API directly. With `networkPolicy.enabled`, execution-controller's worker port admits only the worker pod, so a connection that arrives from a proxy is refused: list `execution-controller` in `noProxy`, or turn `networkPolicy.enabled` off. |
| `worker.pki.existingSecret` / `worker.registration.existingSecret` | The worker PKI (the worker certificate authority, execution-controller's certificate for the worker port and the standing registration token of the tenant `default`, keys `ca.crt`, `ca.key`, `tls.crt`, `tls.key`, `token`, and, to run workers of other tenants, one key `token.<tenant>` per tenant, its standing token, the tenant a lowercase DNS label and every token different) and the worker's registration Secret (keys `token`, `ca.crt`; a worker of another tenant gets that tenant's token in a registration Secret of its own). Empty (default): the chart generates them once into `<release>-worker-pki` and `<release>-worker-registration` and keeps them across upgrades. To replace them, delete `<release>-worker-pki`, upgrade and run `kubectl rollout restart deployment/execution-controller`: every worker certificate the old authority signed stops working, and the worker registers again. Set both names or neither: one alone fails the render, and so does a name inside the reserved `continuo-api-` prefix. Install-time only. |
| `imagePullSecrets` | Pull secrets for a private registry, as `[{name: <Secret>}]` (default `[]`). The chart puts them on the ServiceAccount of every enabled `components` entry and on the Job ServiceAccount, unless `execution.jobServiceAccount.imagePullSecrets` replaces them there. egress-proxy, the bundled datastores, Dex, the migration Job and the bundled MinIO bucket-init Job run as the namespace's `default` ServiceAccount and get no pull secrets from the chart: attach those to `default`. Install-time only. |
| `components[].serviceAccount.annotations` / `components[].serviceAccount.imagePullSecrets` | Every enabled `components` entry runs under its own ServiceAccount, named after the component; only an entry with `rbac.enabled` also gets a Role and RoleBinding. `annotations` (default none) go on that ServiceAccount, for a cloud role (`eks.amazonaws.com/role-arn` for IRSA, GKE workload identity) or the identity a Vault role is bound to. `imagePullSecrets`, when the entry sets it, replaces the top-level `imagePullSecrets` for that component; an explicit `[]` gives it none. Install-time only. |
| `components[].podAnnotations` | Annotations on the component's pods (default none), such as the Vault Agent injector's. Install-time only. |
| `components[].credentialDelivery` | `env` or `file` for that component, overriding `credentials.delivery`; empty (default) uses it. Install-time only. |
| `components[].volumes` / `components[].volumeMounts` | Extra volumes of any Kubernetes type (`csi`, `secret`, `configMap`, ...) and their mounts. A `configMap` volume with an empty name mounts the chart's ConfigMap for the components that have one; on agent-remediation, which has two, the one of the volume's name: `project-repos`, or `remediation-files` while the volume is mounted at the folder `AGENT_REMEDIATION_FILES_DIR` names (`/etc/continuo-remediation-files` when unset). Any other volume mounts `project-repos`. Install-time only. |
| `agentRemediation.approveBeforeCheck` | Ask a person to approve each fix's release check before it runs code the remediation model wrote (default `false`; `AGENT_REMEDIATION_APPROVE_BEFORE_CHECK` on the shared ConfigMap). While it is `true`, a try whose drafts passed every check waits, with no deadline, and the release page shows the draft, its diffs and its rationale with **Run the check** and **Reject**: Run the check runs the release check as usual, and Reject ends the remediation and hands its nodes to their owners with the handover reason `check_rejected`. A try that waits keeps waiting until a person answers, even after the setting is turned off. agent-remediation refuses to start unless the variable is empty, `true` or `false`, and the schema refuses a value that is not a boolean. A change restarts every continuo component (the shared ConfigMap changes). |
| `agentRemediation.files` | The install's own remediation flow, type and fixture files, as `{<name>: <content>}` (default `{}`), each passed with `--set-file agentRemediation.files.<name>\.yaml=<path>`. They become the ConfigMap `<release>-agent-remediation-files`, which agent-remediation mounts at `/etc/continuo-remediation-files` (`AGENT_REMEDIATION_FILES_DIR`) and loads over its built-in files at startup. A change rolls agent-remediation only. A file that agent-remediation would refuse for its kind, its `version`, a top-level `kind` or `version` line written twice, an empty document or a directive that no `---` follows fails the render, naming the file, and so does a `components` list whose agent-remediation entry does not mount the files where agent-remediation reads them. See [Remediation files](#7-remediation-files). |
| `components[].resources` / `defaultResources` | Per-component CPU/memory requests and limits; any component without its own `resources` block falls back to `defaultResources`. |

Every continuo component reads each credential either from the variable itself or from a file named by `<VAR>_FILE`, whichever the chart, or another deployment, sets. Setting both fails the component's start with `<VAR>: set <VAR> or <VAR>_FILE, not both`, and so does a file that is missing or empty. One trailing newline is trimmed from the file, nothing else. The Postgres and Redis passwords are read again for every new connection a component opens, so a rotated file reaches the next connection without a restart, and connections already open keep working; every other credential is read once, at start.

dead-letter-controller stores the messages stream consumers give up on (`consumer.dead_letter:v1`) and the outbox rows relays give up on (`outbox.dead_letter:v1`) in its own database, `continuo_dead_letter`, and serves `DeadLetterService` on gRPC port 50055 (`global.deadLetterControllerGrpcAddr`). List, inspect and redrive dead letters with `continuo dlq list`, `continuo dlq show` and `continuo dlq redrive`, which agent-chat reaches through `CONTINUO_DEAD_LETTER_ADDR`. A redrive republishes the stored message to its original stream, only to the consumer group that failed it, within 30 days of the original message; older dead letters are deleted. A dead letter whose stream the streams contract has retired, or whose stream or consumer group the contract does not declare, cannot be redriven: `continuo dlq list` says why, and a redrive refuses it.

dead-letter-controller also trims every Redis stream every 5 minutes, up to the oldest entry any of the stream's consumer groups still needs. An entry older than `streamReaper.retention` (default `72h`) that a lagging group still needs is first stored as a dead letter of kind `trimmed`, listed by `continuo dlq list quarantine` and redrivable for 30 days, and only then trimmed. A group whose component has not started yet keeps every entry newer than the retention. dead-letter-controller refuses to start with a retention outside 0 to `720h`; `streamReaper.enabled: false` stops trimming, and the streams then grow without bound.

release-controller serves `release.v1.ReleaseQuery` on gRPC port 50056 (`global.releaseControllerGrpcAddr`), two read-only calls that return a release's seed reload notices and its release check warnings. `continuo release notices` and `continuo release warnings` use them, and agent-chat reaches them through `CONTINUO_RELEASE_CONTROLLER_ADDR`.

## 5. Catalog backup and restore

catalog keeps the live topology, the code-version history behind it and the
remediation case base (failure precedents, error signatures, fixes, PR outcomes) in
Neo4j. Re-announcing the live release rebuilds the topology; nothing else holds
the history or the case base. So, on `catalog.backup.schedule` (UTC, default
02:00 daily), catalog backs up each tenant's whole graph to the S3 bucket and
keeps the newest `catalog.backup.keep` backups of each tenant (default 7).
`catalog.backup.enabled: false` runs no scheduled backups.

**The backup.** One object per backup, at
`tenants/<tenant>/backups/catalog/<UTC time>.jsonl.gz`, written as a stream:
catalog holds one page of records and one 8 MiB upload part in memory at a
time, whatever the size of the graph. It is gzipped JSON lines: a header line
(format version, tenant, time, catalog version and the counts per label and
relationship type), then one line per node, then one line per relationship.
Every value keeps its Neo4j type: an integer is `{"$int":"…"}`, a float
`{"$float":"…"}` and a datetime `{"$datetime":"…"}` (an RFC 3339 timestamp with
an optional `[zone]` suffix), so no reader rounds or reinterprets one.

**Writes pause during a backup.** A backup takes the tenant's backup lease
first. While it is held, on every catalog pod, catalog's consumers back off and
retry that tenant's writes (reads go on), and the writes land once the backup
ends: `continuo_catalog_backup_duration_seconds` is how long they waited. The
lease is renewed while the backup makes progress, expires within two minutes
when its process dies, and a backup that moves no record for two minutes stops
and releases it. A backup or a restore that finds the lease held by another is
skipped.

**A shutdown during a backup.** catalog stops a backup in flight within its
drain window, half of `SHUTDOWN_GRACE` (7.5 s by default): the backup aborts
its upload and releases the lease, and the next slot backs the tenant up again.
When the process ends before that, the lease lapses within two minutes and the
parts already uploaded stay in the bucket until the lifecycle rule
`AbortIncompleteMultipartUpload` (under the S3 access below) removes them.

### The command

`catalog-backup` ships in catalog's image. Run it in a catalog pod; it reads the
`NEO4J_*` and `S3_*` settings and `CATALOG_BACKUP_KEEP` from the pod's
environment and needs nothing else of catalog's configuration.

```bash
# take a backup now: every tenant, or one (--tenant default is how an install
# that has not written anything yet takes its first backup)
kubectl -n continuo exec deploy/catalog -- catalog-backup take
kubectl -n continuo exec deploy/catalog -- catalog-backup take --tenant default

# list the stored backups, newest first; after a Neo4j loss name the tenant,
# because a bare list covers only the tenants the graph still holds
kubectl -n continuo exec deploy/catalog -- catalog-backup list --tenant default

# return a tenant's graph to a backup; the tenant is the one the key names
kubectl -n continuo exec deploy/catalog -- catalog-backup restore \
  tenants/default/backups/catalog/20261030T020000Z.jsonl.gz --yes
```

`--tenant` takes a tenant id and does not check it against the graph. A bare
`take` or `list` covers the tenants the graph holds, and prints a warning on
stderr when it holds none (the case after a Neo4j loss, while the bucket still
holds the backups): name the tenant then. `take --tenant <id>` of a tenant the
graph does not list stores an empty backup, with a warning on stderr. So do not
run `take` on a lost graph before `restore`: the empty backup counts toward
`catalog.backup.keep` and can displace a good one.

On the compose stack, which runs the same image, the command is
`docker exec catalog catalog-backup take`.

stdout carries only JSON; diagnostics go to stderr.

| Command | stdout |
|---|---|
| `take [--tenant T]` | One line per stored backup: `{"object_key","bytes","nodes","relationships","duration_seconds"}` (the last is how long the tenant's writes paused) |
| `list [--tenant T]` | A JSON array of `{"key","size","last_modified"}`, newest first |
| `restore <object key> --yes` | `{"object_key","tenant_id","nodes","relationships"}` |

| Exit code | Meaning |
|---|---|
| 0 | Done |
| 1 | An error. `take` of several tenants goes on past a tenant that fails and prints the backups it stored |
| 2 | Usage: an unknown command or flag, `restore` without `--yes`, or a key outside `tenants/<tenant>/backups/catalog/` |
| 3 | Skipped: another backup or a restore holds a tenant's lease; run it again once that ends |

`SIGINT` and `SIGTERM` cancel the work in flight: a backup aborts its upload
and releases the tenant's lease, so a cancelled backup leaves no object behind.
A hand-run backup prunes with `catalog.backup.keep` like a scheduled one.

### Restore after Neo4j is lost

Restore as soon as Neo4j is back, before anything else relies on the catalog:
anything catalog wrote into the empty graph meanwhile is replaced by the backup.

1. Find the backup: `catalog-backup list --tenant default`. Take the newest.
2. `catalog-backup restore <object key> --yes`. It reads and checks the whole
   file first, with no lease and no write, so a file that cannot be loaded
   exactly, or that names another tenant, leaves the graph untouched. Then it
   takes the tenant's lease, deletes the tenant's graph, loads the nodes and
   then the relationships, runs catalog's schema migration (which brings a
   backup written by an older schema up to date) and releases the lease.
3. Re-announce the live release, so the live topology is current again:
   `kubectl -n continuo exec deploy/release-controller -- announce-topology --reannounce-live`.

`--yes` is the safeguard: `restore` deletes the tenant's graph, so without it
the command exits 2 having changed nothing, and it exits 2 for a key that is
not a backup key. The tenant is read from the key, never from a flag.

**A failed restore.** A restore that fails before it deletes the graph (a
missing key, a file that does not check out) leaves the graph as it was. One
that fails after it, exit 1 with "partial" on stderr, leaves the tenant's graph
partial, and catalog writes into it again once the lease is released. Run the
same `restore` again: it deletes the tenant's graph first, so a second run
repairs it.

**What stays lost.** A restore returns the tenant's graph to the time of the
backup. catalog's consumer groups are not rewound: their positions are in Redis,
and the stream trimmer deletes an entry once every group has read it. So what
was written after the backup is gone:

- versions of releases promoted after the backup, so a node changed since then
  keeps a stale current version until its next release;
- failure precedents, fixes and PR outcomes recorded after the backup.

A backup waits while a release's code versions are between two of their batches, so it never holds part of one release's versions. A batch that dies mid-release holds the backup back for at most two minutes.

Topology written after the backup comes back with the re-announce in step 3.

### Alerts

catalog publishes these on its `/metrics` (`metrics.port`), and only while
`catalog.backup.enabled` is true: with the backup disabled none of the five
exists, whatever `catalog-backup take` has stored.

| Series | Answers |
|---|---|
| `continuo_catalog_backup_last_success_timestamp_seconds` | When was the newest good backup? The oldest tenant's newest backup, read from the bucket when Prometheus scrapes (at most once a minute), so a backup taken with `catalog-backup` counts (while the backup is enabled) and the value survives a restart. 0 for a tenant with no backup. It has no sample until a read from the bucket succeeds |
| `continuo_catalog_backups_total{outcome}` | Scheduled backups this pod ran: `success`, `failure` or `skipped` |
| `continuo_catalog_backup_duration_seconds` | How long a scheduled backup paused the tenant's writes |
| `continuo_catalog_backup_bytes`, `continuo_catalog_backup_records{kind}` | Size and record counts of the last scheduled backup |

Two alerts for installs that scrape. The first pairs the age with `absent`,
because the gauge has no sample until the first successful read, and a catalog
that cannot read the bucket would otherwise raise nothing:

```yaml
- alert: CatalogBackupStale
  # 93600 s = 26 hours: the nightly backup plus two hours of slack.
  expr: |
    time() - continuo_catalog_backup_last_success_timestamp_seconds{component="catalog"} > 93600
      or
    absent(continuo_catalog_backup_last_success_timestamp_seconds{component="catalog"})
  for: 15m
- alert: CatalogMemoryNearLimit
  # A backup streams, so its memory does not grow with the graph; this fires
  # when the pod has no room for the backup beside catalog's own use.
  expr: |
    max by (namespace, pod) (container_memory_working_set_bytes{container="catalog"})
      / on (namespace, pod)
    max by (namespace, pod) (kube_pod_container_resource_limits{container="catalog", resource="memory"})
      > 0.85
  for: 5m
```

The rules need cAdvisor and kube-state-metrics. Without them, compare
`process_resident_memory_bytes{component="catalog"}` with the memory limit set in
`components[].resources`. With `catalog.backup.enabled: false` the gauge does not
exist, so the first alert, which pairs `absent()`, would fire at once: drop it
for such installs.

### S3 access

An install on the bundled MinIO needs nothing here. With an external bucket
(`s3.*`), the access key, or each pod's IAM role, must allow these actions. The
shared key already covers `tenants/` for release-controller; the action the
backup adds is `s3:AbortMultipartUpload`, which catalog needs on its own prefix
to discard a backup it cancels or that fails. topology-controller's reads on
`tenants/` are explained below the table.

| Prefix | Component | Actions |
|---|---|---|
| `tenants/` (topology artifacts, `tenants/<tenant>/topologies/<release>/topology.json.gz`, and contract bundles, `tenants/<tenant>/topologies/<release>/contracts.json.gz`) | topology-controller | `s3:GetObject`, `s3:PutObject`, `s3:ListBucket` |
| | release-controller | `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket` |
| | agent-remediation | `s3:GetObject`, `s3:ListBucket` |
| | run-controller, catalog | `s3:GetObject` |
| `code-bundles/` (`code-bundles/<release>/bundle.json`) | topology-controller | `s3:PutObject` |
| | catalog, agent-remediation | `s3:GetObject` |
| | release-controller | `s3:DeleteObject`, `s3:ListBucket` |
| `tenants/<tenant>/candidate-sql/` (`tenants/<tenant>/candidate-sql/<release>/candidate_<node>.json`, a Python node's validation spec) | topology-controller | `s3:PutObject` |
| | execution-controller (a validation's input, which the worker stages in), agent-remediation | `s3:GetObject` |
| | release-controller | `s3:DeleteObject`, `s3:ListBucket` |
| `tenants/<tenant>/projects/<project>/<release>/compiled/` (each dbt node's compiled code) | execution-controller (the compile Job's compiled code archive, which the worker stages out) | `s3:PutObject` |
| | execution-controller (a validation's input, which the worker stages in), agent-remediation | `s3:GetObject`, `s3:ListBucket` |
| `tenants/<tenant>/seed-checks/` (`tenants/<tenant>/seed-checks/<release>/<project>/<seed>.json`, a copy of each seed of a release check's compile) | execution-controller (the compile Job's outputs and a seed check's input, which the worker stages out and in; the release check's teardown deletes them) | `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket` |
| `tenants/<tenant>/backups/catalog/` (the backups) | catalog | `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket`, `s3:AbortMultipartUpload` |
| `tenants/<tenant>/contracts/live/` (the live contracts folder, `<unique id>.odcs.yaml` and `_index.json`) | catalog | `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket` |

Set no lifecycle expiry rule on `code-bundles/` or `tenants/`. They hold the code
bundle and the topology artifact of the release in production, which external
tools read ([docs/read-contract.md](../../docs/read-contract.md)), and an age
rule cannot tell the live release from an old one. release-controller deletes a
release's objects when its retention prunes the release, and never for the
production release.

`s3:ListBucket` applies to the bucket, not to its objects: grant it on the
bucket ARN and narrow it with an `s3:prefix` condition. A reader that holds it
also sees a missing object as 404 rather than 403. The example below is for one
key shared by all components, which is what the chart configures; with per-pod IAM
roles, give each role the actions of its own rows, so catalog's role gets the
`catalog` rows only. The shared key also needs the bucket's other prefixes (job
logs and results, dbt manifests and parse caches, chat archives and remediation
fixes), which the table leaves out.

No pod of a release check holds storage keys, apart from a python-csv node's
validation, which reads its own CSV source with the storage keys of its
project's `csv_source` role (`worker.secretRoles`): the worker stages every other file a leg
reads and writes, and execution-controller stores and reads each one with its
own key. It writes `<project>/<release>/compile-extras.json` beside the
manifest of each compile, so its key needs `s3:PutObject` on that key too. A
key scoped to `*/manifest.json` alone fails the upload of the extras. It also
stores each node's compiled code beside the manifest, under
`tenants/<tenant>/projects/<project>/<release>/compiled/` (`<unique_id>.sql`, `.py` for a Python model),
so the key needs `s3:PutObject` on `tenants/<tenant>/projects/<project>/<release>/compiled/*` as well;
without it every compile leg fails `artifact_upload_failed`. It reads the
compiled code of the node a validation runs from there, so the key needs
`s3:GetObject` on `tenants/<tenant>/projects/<project>/<release>/compiled/*`, and `s3:ListBucket` on
those prefixes so a missing object reads as 404: the node then fails
`candidate_object_missing`, which says to release the project again.
Each compile also copies every seed of its project to
`tenants/<tenant>/seed-checks/<release>/<project>/`, which a changed seed's check reads and the
release check's teardown deletes, so the key needs `s3:PutObject`,
`s3:GetObject` and `s3:DeleteObject` on `tenants/<tenant>/seed-checks/*` and `s3:ListBucket` on
that prefix; without `s3:PutObject` every compile leg fails
`artifact_upload_failed`.

topology-controller also reads `<project>/<release>/compile-extras.json` beside
each dbt manifest. With your own bucket, grant it `s3:GetObject` there and
`s3:ListBucket` on the bucket for those prefixes, so that a stored release
without extras reads as 404, not 403. A 403 still counts as "no extras", with a
WARNING in topology-controller's log that names the key, so the release parses
with dbt's checksum for its seeds until the grant is in place. A 404 is also
"no extras", logged at INFO; any other S3 error pauses the release and
redelivers it.

agent-remediation packs a Python fix with the package list of the rejected
release's image of the project. It reads the list from the release's contract
bundle, `tenants/<tenant>/topologies/<release>/contracts.json.gz`, or, only for
a release that has none, from `<project>/<release>/odcs-bundle.json`, the
bundle the project's CI uploaded. With your own bucket, grant it `s3:GetObject`
on both keys and `s3:ListBucket` on the bucket for the prefix `tenants/` and
each Python project's own prefix, so that a missing bundle reads as 404, not
403. A 404 means the release records no list: no release check starts and no fix
is proposed for the node. A 403 is a read a retry may clear, so the remediation
tries again and ends as a system failure.

topology-controller writes each release's contract bundle once. It reads the key
`tenants/<tenant>/topologies/<release>/contracts.json.gz` first. A release it
parses again (a redelivered request) keeps the bundle already stored, whose
SHA-256 the event of the first parse carries. With your own bucket, grant it
`s3:GetObject` on `tenants/` and `s3:ListBucket` on the bucket for that prefix,
so that a key never written reads as 404, not 403. A 403 fails the release with
the reason `internal`, since topology-controller cannot tell whether a bundle is
already there. It creates the bundle with a conditional write
(`If-None-Match: *`). That needs no other action, but it needs a store that
supports conditional writes, as AWS S3 and MinIO do.

catalog reads `_index.json` of the live contracts folder to decide what to
rewrite, and a folder never written has none, so catalog's `s3:ListBucket` on
`tenants/<tenant>/contracts/live/` is what makes that read a 404. It deletes the
file of a node that is no longer live. The external catalog or tool that reads
the folder needs only `s3:GetObject` and `s3:ListBucket` on that prefix.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ObjectsOfTheTopologyBundlesAndCandidates",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
      "Resource": [
        "arn:aws:s3:::continuo/tenants/*",
        "arn:aws:s3:::continuo/code-bundles/*"
      ]
    },
    {
      "Sid": "AbortCatalogBackupUploads",
      "Effect": "Allow",
      "Action": "s3:AbortMultipartUpload",
      "Resource": "arn:aws:s3:::continuo/tenants/*/backups/catalog/*"
    },
    {
      "Sid": "ListThePrefixes",
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::continuo",
      "Condition": {
        "StringLike": {
          "s3:prefix": ["tenants/*", "code-bundles/*"]
        }
      }
    }
  ]
}
```

The first statement of that example covers the topology and contract bundles
under `tenants/*` and catalog's live contracts folder, and its last statement
holds the `s3:ListBucket` they need. With per-pod IAM roles, the part of
topology-controller's role for `tenants/` is:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "TopologyAndContractBundles",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject"],
      "Resource": "arn:aws:s3:::continuo/tenants/*"
    },
    {
      "Sid": "ListTenants",
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::continuo",
      "Condition": {"StringLike": {"s3:prefix": ["tenants/*"]}}
    }
  ]
}
```

A backup that is killed mid-upload (a node loss, a `SIGKILL`) leaves its parts
in the bucket, where they are billed but never listed as a backup. A bucket
lifecycle rule `AbortIncompleteMultipartUpload` (after one day, say) removes
them.

## 6. Release flow and CI gates

How this chart is tested and published — reference for maintainers, not
something you need to install it.

<details>
<summary>CI gates on every PR, and the release-tag flow</summary>

Every PR that touches this chart (or the install-test harness under
`scripts/install-test/`) runs `install-test.yml`: `helm lint` +
`helm template` + kube-linter across four values topologies (defaults,
`values-byo.yaml.example`, BYO-inline, BYO-existingSecret).

Every PR that changes more than documentation runs three real kind installs,
the `install` jobs of `ci-sharded.yml`: bundled, BYO with inline credentials,
and BYO with a pre-created Secret. Each install is checked for completed
migrations, healthy pods, answering ui/Dex endpoints, and a catalog backup that
reaches the bucket and shows on catalog's `/metrics`. Install jobs also add a
CI-only low-CPU-request values override so the chart fits the runner's CPUs.
They run the images built from the PR's own code, all of them: the `images` job
builds each one once per run, and `scripts/install-test/load-chart-images.sh`
loads them into the cluster under a tag of the run. No registry holds that tag,
so an image that was not loaded fails the install instead of being pulled from
another build. `scripts/check-stack-images.sh` fails when one of them is built
from another Dockerfile or folder than `deploy.yml` publishes it from. On a PR
from a fork or of Dependabot the `images` job may not push, and each install
job builds the images itself. The kind cluster these jobs create enforces `NetworkPolicy`, so the chart's default-deny and
allow policies are exercised here, not just rendered — the BYO fixture
datastores need their own explicit ingress-allow policies because the chart's
default-deny would otherwise block them.

A release goes in this order:

1. Merge the release cut, the pull request that adds `## [X.Y.Z]` to
   `CHANGELOG.md`. Its push runs `deploy.yml`, which publishes `:<git-sha>` of
   every image: a commit that changes only the changelog publishes too, because
   `deploy/**` is in the workflow's release filter.
   For a short time after a push, ghcr.io can answer that it does not know what
   it has just accepted. The workflow then pushes or reads that image again, in
   up to six tries, 20 seconds apart (`scripts/ci-push-images.sh`,
   `scripts/deploy/read-pushed-image.sh`). `scripts/lib/registry-errors.sh`
   says which of the registry's errors count. A build step that fails, a missing
   platform or a program that does not run ends the job at once.
2. Push the `vX.Y.Z` tag on that commit. It can go at once, with no manual
   publish first.
3. Merge the docs-pin PR once the release has succeeded, then run
   `scripts/release/open-site-bump-pr.sh X.Y.Z`.

Pushing a `vX.Y.Z` git tag runs `release.yml`:

1. It waits for `deploy.yml`'s run of the tagged commit to publish its images,
   on a GitHub-hosted runner, for up to three hours.
2. It refuses any tag whose commit is not an ancestor of `origin/main` — a
   release ships exactly what main ships. Every published image is then retagged
   from the tagged commit's `:<git-sha>` to `:vX.Y.Z`. When an image is missing,
   the release fails closed with remediation instructions. That happens on a
   commit outside the release filter and on one whose `deploy.yml` run was
   cancelled while it queued behind a newer push: tag a newer main commit whose
   run published, or run
   `gh workflow run deploy.yml --ref main -f force_publish=true` and tag that
   head.
3. The same three installs run against the published `:vX.Y.Z` images, on an
   x86 runner (`install-test.yml`, with the chart lint), and gate the publish.
4. The chart, and the chart `continuo-worker`, are each packaged with
   `version: X.Y.Z` and `appVersion: vX.Y.Z` and pushed to
   `oci://ghcr.io/carolsimone/charts/continuo` and
   `oci://ghcr.io/carolsimone/charts/continuo-worker`.

After the release workflow succeeds and the docs-pin PR (pinning this
repository's install guides to `X.Y.Z` and adding its release notes) merges,
run `scripts/release/open-site-bump-pr.sh X.Y.Z`. It opens the pull request in
`carolsimone/continuo-site` that moves the public site's quickstart
`chartVersion` to `X.Y.Z`. It runs with your own `gh` login, which needs push
access to that repository; the release workflow does not call it.

ghcr packages created by CI start private, and GitHub has no API for
container-package visibility — the first publish needs a one-time manual flip
to public in the package's UI settings (Package settings → Change visibility),
`charts/continuo-worker` included after the first release that publishes it.

ghcr OCI tags are mutable: re-pushing an existing `vX.Y.Z` git tag re-runs this
whole flow and silently overwrites both the retagged images and the published
chart version. Treat release tags as immutable by convention — never
force-push or reuse one.

</details>

## 7. Remediation files

agent-remediation fixes a rejected release by running a **flow**. A flow lists
the steps around each model call and the **types** it may use. A type says
which failures it handles and what the model is shown. A **fixture** is a test
case a type or a flow is played against. Each flow, type and fixture is a YAML
file. agent-remediation ships its own files, and an install can add files or
replace the built-in ones.

**Where the files live.** Keep your files in your install's own git
repository, next to your values file. Pass each file to the chart with
`--set-file`. The key is the file name, with each dot written as `\.`:

```bash
helm upgrade <release> <chart> -f <your values file> \
  --set-file 'agentRemediation.files.rejected-release\.yaml=remediation/rejected-release.yaml' \
  --set-file 'agentRemediation.files.dbt-validation\.yaml=remediation/dbt-validation.yaml'
```

Pass your values file, not `--reuse-values`: `--reuse-values` keeps the
`components` list of the chart the release was installed with, so a release
first installed from an older chart has no `remediation-files` volume and
the render fails. `--reset-then-reuse-values` (Helm 3.14 or newer) works too:
it takes this chart's defaults, then the values the release had.

The chart puts the files in the ConfigMap
`<release>-agent-remediation-files`. agent-remediation mounts it at
`/etc/continuo-remediation-files` and reads the files when it starts. Each mounted
file holds the bytes you passed, its last newlines included, so its revision
is your file's. With no files, agent-remediation loads its built-in files
alone.

**Adding a type.** Every heal trigger runs the flow named `rejected-release`,
and a type runs only when that flow lists it. So to add a type, pass its file
and replace the flow: copy the built-in `rejected-release` flow, add your type
to its `types` list, and pass the whole file. A flow with another name is
loaded and checked, but no heal trigger runs it: startup and
`remediation-check files` warn `flow <name>: no heal trigger runs it`, and
`remediation-check files` still plays it as itself, each scenario running a
remediation that follows that flow, so it needs flow fixtures of its own:
fixtures copied from `rejected-release` fail the scenarios the flow cannot
handle, such as two types fixing one project in a flow that lists one type. A
type is played in `rejected-release` when that flow lists it, else in the first
flow, by name, that lists it.

**Replacing a built-in file.** A flow or type file whose `name` is the name of
a built-in flow or type replaces it whole. Nothing is merged: each list in your
file is the whole list. agent-remediation logs every replacement when it
starts. A file that is an exact copy of a built-in changes nothing and is not
logged. In a folder you check with `remediation-check files` or mount yourself,
a file at the path of a built-in file (`types/dbt-compile.yaml`, say) is
refused while what the built-in file holds stays loaded, that is while no file
of yours, at that path or another, replaces it, so that a path names one file;
give it another path. This holds whatever the two files hold: a fixture at the
path of a built-in type file is refused too. agent-remediation, which reads no
fixture, refuses a flow or type file at the path of a built-in flow or type
file; `remediation-check files` refuses every case. A file there that replaces
the built-in, or one at that path while another of your files replaces the
built-in, loads. The chart's files never have a built-in's path, since their
names hold no `/`.

**Tracking the built-in you copied.** Write `based_on: <name>@<revision>` in a
flow or type file you copied from a built-in. The revision is the first 12 hex
characters of the sha256 of the built-in file's bytes. Take the built-in file
in the continuo repository at the tag of the version you run, under
`agent-remediation/files/`:

```bash
git -C <your clone of continuo> show v<version>:agent-remediation/files/types/dbt-validation.yaml \
  | sha256sum | cut -c1-12
```

agent-remediation warns at startup when that built-in has changed since, and
the warning prints the built-in's current revision
(`based on <name>@<revision>, which is now @<revision>`). It also warns when
no built-in has that name, so you know to look at your copy again. An empty
`based_on:` is refused, and so is one that is not a name and a revision joined
by exactly one `@`.

**Fixtures.** `remediation-check files` plays every type a flow lists, and
every flow, against its fixtures. Your fixture of a type replaces the built-in
fixture of that type, and your fixture of a flow and scenario replaces the
built-in one.
- An install type that replaces a built-in type and ships no fixture is played
  against the built-in's fixture of that name.
- A type that is new to the install needs its own fixture, or
  `remediation-check files` fails it. agent-remediation still starts.
- A replaced flow is played against the built-in flow fixtures.
- A built-in type that no loaded flow lists, because your `rejected-release`
  drops it, has its built-in fixture left out, and `remediation-check files`
  warns `<file>: skipped, no loaded flow lists type <name>`.
- A flow whose types or cross-cluster checks differ from the built-in's can
  fail a built-in type or flow fixture whose failure the built-in flow handled,
  such as a shared-upstream member falling back to a type you dropped. Ship
  your own fixture of the same type, or of the same flow and scenario, to
  replace it.
- A fixture of yours that nothing plays fails: one of a type no flow lists, or
  of a flow no file defines.

**File names and what the chart checks.** A file name holds letters, digits,
`.`, `_` and `-`, ends in `.yaml` or `.yml`, and does not start with `.`. The
chart refuses any other name. Every document of a file must be a YAML mapping
whose `kind` is `flow`, `type` or `fixture` and whose `version` is a number
agent-remediation supports (`1`). A `---` line that only blank lines or
comments follow (a trailing `---`, two in a row) starts an empty document,
which agent-remediation refuses, so the chart refuses it too
(`document <n> is empty`); blank lines and comments before the first `---`
are no document. A directive (`%YAML 1.1`, `%TAG`) belongs to the document
the next `---` starts, as agent-remediation reads it: one that no `---`
follows is refused, and so is `%YAML 1.2`, which agent-remediation does not
read. A `kind` or `version` line written twice in one document is refused.
The chart sees only those lines, at the start of a line: agent-remediation
and `remediation-check files` refuse every other key written twice, nested or
in `{...}`. A file that breaks one of these fails `helm install` and
`helm upgrade`, and the error names the file. agent-remediation checks the
rest when it starts.

**Checking the files in CI.** Run `remediation-check files <dir>` inside the
agent-remediation image of the continuo version you install, with `<dir>` the
folder of your files. It reads the files as agent-remediation does, plays them
against their fixtures, prints one JSON report and exits 0 when every file is
good, 1 on a bad file or a failed scenario, and 2 on a usage error. For
example, with your files under `remediation/`:

```bash
docker run --rm -v "$PWD/remediation:/files:ro" \
  ghcr.io/carolsimone/continuo-agent-remediation:v<version> \
  remediation-check files /files
```

The image is `<global.imageRegistry>/<global.imageRepositoryPrefix>/continuo-agent-remediation:v<version>`
(the chart's defaults are `ghcr.io` and `carolsimone`), with `<version>` the
continuo version you run, without the `v` (`0.25.0` gives the tag `v0.25.0`).
remediation-check needs that folder and nothing
else: no network, no database and no cluster (it plays the scenarios against
fakes, in temporary files). The image runs as user 65532, so every file must
be readable by any user. A message names a file by its path
under the folder, and a path under `flows/`, `types/` or `fixtures/` that your
folder does not hold is a built-in file. `remediation-check steps` prints the
catalog of steps, as JSON.

**Rolling out a change.** The pod template of agent-remediation carries the
ConfigMap's digest, so a `helm upgrade` that changes a file rolls
agent-remediation and no other component. Remove or roll back a type of yours
only when no remediation of that type is in flight: a cluster whose type the
loaded files do not define fails like a step, so after five failures the
remediation ends as a system failure whose reason names the type. Once the
file is back, redrive its dead letter with `continuo dlq` to resume it.

**With your own `components` list.** agent-remediation's entry in the chart's
`values.yaml` has the volume `remediation-files`, its mount and
`AGENT_REMEDIATION_FILES_DIR`. Copy them into your own list. While a file
is set, the render fails, saying what is wrong, unless the entry has:
- a volume `remediation-files` that is a ConfigMap volume with an empty
  name, `configMap: {name: ""}`. It mounts the chart's ConfigMap and is the
  only form that puts the ConfigMap's digest on the pod template, so a changed
  file rolls agent-remediation. A name, even the chart's own
  `<release>-agent-remediation-files`, is refused: the pod would keep
  serving the files it read at startup;
- a `volumeMounts` entry of that volume, with no `subPath`, whose `mountPath`
  is the folder agent-remediation reads: the entry's
  `AGENT_REMEDIATION_FILES_DIR`, or `/etc/continuo-remediation-files` when the
  entry does not set it (a trailing `/` does not count).

An empty-named volume called `remediation-files` mounts the ConfigMap of
the files only while it is mounted at that folder. Mounted anywhere else, or
nowhere, it mounts the `project-repos` ConfigMap, as a volume of any other
name does, so a list whose volume of that name holds the project repository
map at `/etc/continuo` keeps it.

To keep your files in a ConfigMap of your own instead, name it on the
`remediation-files` volume and leave `agentRemediation.files`
empty; after you edit your ConfigMap, run
`kubectl rollout restart deployment/agent-remediation`.
