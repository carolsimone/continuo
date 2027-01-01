# Component Ownership Quick Reference
One sentence per line, so git merges edits to different sentences.

This sheet is the fastest way to answer three questions for each component:

- What durable state does it own?
- Which gRPC server surface does it own?
- Which Redis streams does it consume and produce?

Use this before diving into the full component dossiers.

`docs/tenant-data.md` (tracked in the repository) answers the first question field by field: every column, graph label and property, object-storage prefix, stream and Redis key that holds a tenant's data, with what it is, how long it is kept, who can read it and how it is deleted.
The tests in `pkg/deploycheck/tenant_data_list_test.go` fail when a table or column the migrations leave, a graph label or relationship type of the `catalog/service/graphbackup/graphschema` package, or a stream or plain key prefix of `pkg/streams/contract.yaml` has no row there.

Two operational dead-letter streams are not repeated in the per-component rows.
Every component that runs a stream consumer (`run-controller`, `catalog`, `execution-controller`, `release-controller`, `remediation`, `agent-remediation`, `dead-letter-controller`, `topology-controller`) also produces `consumer.dead_letter:v1`, and every component that owns an outbox (`run-controller`, `execution-controller`, `release-controller`, `remediation`, `agent-remediation`, `dead-letter-controller`) also produces `outbox.dead_letter:v1`.
`dead-letter-controller` is the only consumer of either; see `docs/arch/streams.md`.
Every stream and plain Redis key of every component lives under the `continuo:` prefix, and only `streams-init` creates a stream or a consumer group ("Redis keys and stream creation" in the same file).

## Port Ownership Convention

All Go components follow the same layering rule for ports and adapters:

| What | Where |
|---|---|
| Domain repository ports (collection-like aggregate abstractions, e.g. `RunRepository`, `CancelledRunsRepository`) | `<component>/domain/repository` |
| Technical / application ports (non-domain collaborators, e.g. `LogUploader`, `OutboxPublisher`, `Clock`) | `<component>/service/ports` |
| `UnitOfWork` interface | `<component>/service/uow` |
| Concrete implementations — including every `*UnitOfWork` | `<component>/adapters/*` |

The dependency arrow always runs adapter → port.
Application-layer code imports no `adapters/*` package; every collaborator is reached through a port interface.
The AST guard `TestServiceHandlersDoNotImportAdapters` in `pkg/streams/handler_imports_test.go` enforces this at CI time over each component's handler packages and its `service/uow` package — the `UnitOfWork` port is application vocabulary, so the package declaring it must not reach back into an adapter either.
Test files are exempt, because integration tests wire concrete implementations on purpose.

Domain purity has its own pair of guards.
`TestDomainPackagesDoNotImportStreams` (`pkg/streams/domain_imports_test.go`) walks every module's `domain/` tree and fails on an import of `pkg/streams`; `topology-controller/tests/test_domain_imports_no_streams_contract.py` does the same for `streams_contract` under `topology-controller/domain`.
Stream and consumer-group names are transport.
The closed value sets domain code does name — the `vocabularies:` block of `pkg/streams/contract.yaml` — are generated into `pkg/domain/model` and `topology-controller/domain/contract_vocabulary.py` instead, so a domain package spells `model.ParseFailureKind` without depending on the messaging contract.

Object storage has two guards of its own in `pkg/streams/domain_json_tags_test.go`.
`TestNoObjectStoreImportsInDomainOrServicePackages` walks every module's `domain/` and `service/` trees and fails on an import of `pkg/objectstore` or any `github.com/aws/aws-sdk-go-v2` package.
`TestAdaptersDependOnObjectStoreRoles` walks every `adapters/` tree and fails on any reference to the concrete `objectstore.Client`: an adapter depends on an `objectstore` role, and only `main` builds the client.

`topology-controller` (Python) follows the same rule: its application-layer ports live in `topology-controller/service/ports.py` (`ManifestSourcePort`, `CandidatePublisherPort`, `CodeBundleUploaderPort`, and the two candidate-artifact uploader ports), the `adapters/*` modules implement them structurally, and the parse handler depends only on the ports.
An AST guard, `test_service_imports_no_adapters.py`, fails if any module under `service/` imports an `adapters.*` module, and `test_adapters_conform_to_ports.py` checks each concrete adapter still satisfies its `runtime_checkable` port — together the Python equivalent of the Go guard, since this component has no static type checker in CI.

Every Postgres `*UnitOfWork` shares the same transaction lifecycle contract, so an instance can be reused safely across messages: `Commit` and `Rollback` clear the in-flight transaction state unconditionally, even when the underlying operation fails.
`database/sql` marks a transaction done even when its `Commit` returns an error, so a handler's deferred `Rollback` that follows a failed `Commit` sees `sql.ErrTxDone`; `Rollback` treats that as a successful no-op.
The result is that a single failed commit can never leave a `UnitOfWork` stuck in "transaction already in progress" — the next `Begin` always starts cleanly; run-controller, execution-controller and release-controller construct one per message.
catalog's unit of work is Neo4j-backed (`catalog/adapters/neo4j/unit_of_work.go`): one instance serves every consumer, and each `Write` opens and ends its own transaction, so it holds no transaction state between messages.

## Startup Environment Validation

All Go components use `pkg/config.Validator` to validate required environment variables before accepting any traffic or opening connections.

Pattern (in every Go component `main.go`):
```go
v := &pkgconfig.Validator{}
cfg := config.Load(v)
if missing := v.Missing(); len(missing) > 0 {
    logger.Error("missing required env vars", "vars", strings.Join(missing, ", "))
    os.Exit(1)
}
```

`LoadPostgres`, `LoadRedis`, `LoadRedisFromAddr`, and `LoadS3` all accept a `*Validator` and register any missing required key into it.
Optional keys with safe defaults use the package-private `env`/`envInt` helpers instead.

**Tiers:**
- **Tier 1 (required)**: recorded via `v.Require` / `v.RequireInt`; missing -> process exits with a single error listing all absent keys.
- **Tier 2 (with default)**: read via `env` / `envInt`; missing -> silently uses the default value.

`topology-controller` (Python) performs the equivalent check at startup: it reads required env vars and raises a descriptive `RuntimeError` listing all missing keys before the event loop starts.

A setting with a closed set of values fails closed the same way.
`ONTOLOGY_ENABLED` (the chart's `contracts.ontology.enabled`), read by `topology-controller` and `release-controller`, is `true` or `false`, and unset or empty reads `false`: any other value stops the process at startup (a `RuntimeError` naming the variable in `topology-controller`, a key recorded on the `Validator` in `release-controller`).
`ONTOLOGY_BASE_URL` (the chart's `contracts.ontology.baseUrl`), read by `catalog` alone, is empty or an absolute `http` or `https` URL with a host name, no credentials, no query, no fragment and no whitespace or control character, and any other value is recorded on the `Validator` the same way.
`OBJECT_ENCRYPTION_KEY`, the install key, read by execution-controller, remediation, agent-remediation and topology-controller (`pkgconfig.LoadObjectEncryptionKey`, `config.object_encryption_key()`), is the standard base64 of 32 bytes: a missing key, or any other value, is recorded on the `Validator` (`OBJECT_ENCRYPTION_KEY (not standard base64 of 32 bytes)`) or raised as a `RuntimeError`, never quoting the value, and stops the process at startup.

The process exits before any connection is attempted, so missing-config failures are immediately visible in `docker logs` or pod logs rather than surfacing as obscure connection errors.

## Port Binding Convention

Every component binds every port it listens on before it opens any outgoing connection.
Linux gives each outgoing connection a local port from 32768–60999, the range the gRPC ports 50051–50058 lie in, so a connection to Postgres, Redis, object storage, Neo4j, the Kubernetes API or another component that opened first could hold the port the component then fails to bind with `address already in use`.
A port the process holds already is never handed to an outgoing connection.
A Go component's `main` binds its health or HTTP port, its metrics port (`metrics.Listen`) and its gRPC ports right after it reads its settings, and serves each one once what it serves exists: a server adapter binds in a `Listen` step and serves in `Start`, `main` binds a gRPC port, and remediation's and agent-remediation's HTTP port, itself and hands the listener to the server.
Every bind goes through `pkg/portbind` (`Listen` for a port number, `ListenAddr` for an address such as `:8088`), which binds every interface when the address names no host, as every caller's does, and names the port and what it is for in its error.
A connection that arrives between the bind and the serve waits in the port's queue until the server serves, while the startup gate keeps readiness false; `ui` answers such a request 503 with `Retry-After: 1` instead.
A port another process holds stops the component at startup, with a log line that names the port.
`TestComponentsListenBeforeTheyDial` in `pkg/streams/listen_first_wiring_test.go` fails a component `main` that binds a port after its first outgoing connection, inside a function literal or in a `go` or `defer` statement, and `TestServersBindOnlyInAListenStep` beside it fails a `ListenAndServe`, a `net.Listen` outside `pkg/portbind`, and a `portbind` call outside `main.go` and outside a function or method named `Listen`.
`topology-controller` binds its health port with `bind_health_server` before it creates its Redis and S3 clients, and serves it once its consumer runs.
`ui` binds its HTTP port with `bindPort` (`ui/src/server/listen`) before it builds its authentication, which can fetch the login issuer's discovery document, and its gRPC clients, and serves its app once the app is built.

## Credential Convention

Ten variables are credentials: `POSTGRES_PASSWORD`, `REDIS_PASSWORD`, `NEO4J_PASSWORD`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `LLM_API_KEY`, `GITHUB_TOKEN`, `GITHUB_APP_PRIVATE_KEY`, `AUTH_OIDC_CLIENT_SECRET` and `OBJECT_ENCRYPTION_KEY`, the install key (`pkgconfig.CredentialVars`).
Every component, in Go, Python and Node alike, accepts each one in two forms: the variable itself, or `<VAR>_FILE` naming a file that holds it.
Wherever a component table in these docs lists one of the ten, either form is meant.
The rules are the same in every language:

- Setting both forms fails the start with `<VAR>: set <VAR> or <VAR>_FILE, not both`.
- A file that cannot be opened fails it with `<VAR>_FILE: <the open error>`.
- Exactly one trailing newline (`\n` or `\r\n`) is trimmed from the file; nothing else is.
  A file that is empty after that trim (empty, or only `\n` or `\r\n`) fails the start with `<VAR>_FILE: <path> is empty`.
- The Postgres and Redis passwords are read again for every new connection a component opens, so a rotated file reaches the next connection without a restart, while connections already open keep the sign-in they made.
  Every other credential is read once, at start.

**Readers.**
In Go, `pkg/config` is the only reader of a credential: `Validator.RequireSecret` and `OptionalSecret` return a `Secret` whose `Value` reads the file again on every call, and `RequireSecretValue` and `OptionalSecretValue` read it once at load.
`LoadPostgres`, `LoadRedis`, `LoadRedisFromAddr`, `LoadOptionalRedis` and `LoadS3` read their credentials through them.
A password-file read error names `<VAR>_FILE` and never carries the password.
A `Secret` formats as `[redacted]` (`""` when unset) under `%v`, `%+v`, `%s` and `%#v` and logs that way through slog (`LogValue`), so printing or logging a config never shows a credential.
topology-controller reads through `config.secrets.read_secret`, which also fails a file that is not UTF-8 text with `<VAR>_FILE: <path> is not UTF-8 text`, and ui through `readSecret` (`src/server/secrets.ts`).
`REDIS_USERNAME` is not a credential: every component reads it from the variable only.

**Guards.**
`TestCredentialsAreReadOnlyThroughSecrets` (`pkg/config`) parses every non-test Go file of the `go.work` modules and fails on an `os.Getenv`, `os.LookupEnv`, `EnvOrDefault`, `Require` or `RequireInt` of a credential name or its `_FILE` name outside `pkg/config`.
topology-controller (`tests/test_credential_reads_guard.py`) and ui (`tests/server/credential-reads-guard.test.ts`) hold the same rule for their own sources.
`TestCredentialVarsMatchTheChart` (`pkg/deploycheck`) pins `CredentialVars` to the chart twice over: to the `secretEnv` names of the chart's components plus the two S3 keys, and to the chart helper `continuo.credentialVariables`, the list `credentials.files` keys are checked against.
`TestCredentialVarsMatchThePythonAndNodeLists` (`pkg/deploycheck`) pins it to the `CREDENTIAL_VARS` lists of the topology-controller and ui guards.

**Postgres.**
`pkg/db.Open` opens the pool through a `driver.Connector` that reads the password each time the pool opens a connection and joins it to the password-free DSN (`PostgresConfig.DSNWithoutPassword`); every value of the DSN is quoted, so any character is fine in a password.
The outbox waker's `LISTEN` connection reads the DSN again when a connection attempt fails, and replaces its listener with one built from the fresh DSN when it differs.

**Redis.**
`pkg/redis.NewClient` signs in through go-redis's `CredentialsProviderContext`, which returns `REDIS_USERNAME` and the password the config holds at that moment for each new connection; `pkg/redis.Connect` builds that client, waits for Redis to answer `PING` and then runs the permission fence (see "Logins").
Every Go component, and `streams-init` whenever it talks to Redis, builds its Redis client with `Connect`.
topology-controller signs in through a redis-py `CredentialProvider` (`EnvOrFileCredentialProvider`) that reads the password for each connection, and ui sets the password again on every `reconnecting` event of its ioredis client (`watchRedisCredentials`), keeping the previous one when the file cannot be read.
ui's and topology-controller's `REDIS_URL` carries no password.

**Delivery in the chart.**
`credentials.delivery` sets how the chart hands the credentials to the pods: `env` (default) puts each in the environment from its Secret (`secretKeyRef`); `file` mounts the same Secret keys read-only under `/var/run/secrets/continuo`, one file per variable named after it, and sets `<VAR>_FILE`, leaving a key the chart knows is empty out.
A component's `credentialDelivery` overrides it.
`credentials.files` names, per component, credentials a company puts in the pod as files of its own (the Vault Agent injector, a Secrets Store CSI volume): the chart attaches no Secret for them and sets `<VAR>_FILE` to the given path, and it fails the render on a component with no enabled `components` entry or a key that is not a credential variable.
To put those files in place, a `components` entry takes `podAnnotations`, `serviceAccount.annotations` and volumes of any type.
Every enabled `components` entry runs under its own ServiceAccount, named after the component, carrying its annotations and the top-level `imagePullSecrets` (or the entry's own `serviceAccount.imagePullSecrets`); only an entry with `rbac.enabled` gets a Role and RoleBinding, and every other ServiceAccount sets `automountServiceAccountToken: false`, so its pod holds no Kubernetes token.
No entry of the chart sets `rbac.enabled`: the worker, which runs under a ServiceAccount of its own, is the only part of continuo that talks to Kubernetes, and `scripts/install-test/assert-component-holds-no-kubernetes-access.py` (run by `scripts/install-test/lint.sh`) fails a render in which execution-controller's ServiceAccount mounts a token or a Role or RoleBinding names it.
egress-proxy, the bundled datastores, Dex, the migration Job and the MinIO bucket-init Job run as the namespace's `default` ServiceAccount.
These keys are install-time only: they shape the chart's objects, and every component reads both forms whatever the delivery.

**Logins.**
Every component signs in to Postgres and to Redis as a login of its own, so one component's credential reaches only that component's data.
`deploy/CREDENTIALS.md` is the operator's guide to creating them.

- *Postgres.*
  The seven Postgres-backed components sign in as `continuo_run_controller`, `continuo_execution_controller`, `continuo_release_controller`, `continuo_remediation`, `continuo_agent_remediation`, `continuo_agent_chat` and `continuo_dead_letter_controller` (the chart's `credentials.postgres.<component>.username`).
  A component login may connect to its own database only, and holds `SELECT`, `INSERT`, `UPDATE` and `DELETE` on its tables and `USAGE` and `SELECT` on its sequences, and nothing more: only the migration login, which owns every continuo database, creates or alters objects.
  The migrate Job grants these rights on every deploy and reads the catalog back to refuse any other (see "Bootstrap Migration Image").
  The chart sets each component's `POSTGRES_USER` to its login, over the shared ConfigMap's `POSTGRES_USER` (the migration login, which only the migrate Job uses), and its `POSTGRES_PASSWORD` from `credentials.postgres.<component>.existingSecret` and `key`.
  With the bundled Postgres the chart generates every password into the Secret `<release>-logins` (key `postgres-<component>`, kept across upgrades) unless the login names an `existingSecret`, and the migrate Job creates the logins; with an external Postgres a login with no `existingSecret`, and no `credentials.files` entry for `POSTGRES_PASSWORD`, fails the render with `credentials.postgres.<component>.existingSecret is required: ...`.
  The Job pods sign in to the warehouse with their project's login: a recipe names a secret role (`warehouse`, or `warehouse_verify` for a fix's code), and the worker maps it to the Secret `worker.secretRoles` gives the project, so there is no default warehouse login (see `components/worker.md`, "Secret roles").
  `validation.createWarehouseSecret` builds one such Secret (`<release>-warehouse-validation`, for the login `continuo_warehouse`, `credentials.postgres.warehouse.username`, with a generated password) only with the bundled Postgres, which no Job reads until `worker.secretRoles` maps it, and fails the render otherwise, since an external warehouse and its logins are the company's (`deploy/WAREHOUSE-LOGINS.md`).
- *Redis.*
  `REDIS_ACL_MODE` chooses how a component signs in; the chart publishes it on the shared ConfigMap from `credentials.redis.mode` (default `perComponent`), and a process with it unset reads `shared`.
  A `components` entry may not set it in its own `env` or `secretEnv` (`continuo.component.assertEnv` fails the render), since the entry's variable would win over the ConfigMap's and that component would sign in another way than the rest of the install.
  In `perComponent` each Redis client component signs in as `REDIS_USERNAME`, its own login (`credentials.redis.logins.<name>.username`: `continuo_<component>`, and `continuo_redis_migrate` for `streams-init`), with that login's password as `REDIS_PASSWORD`.
  Each login's rule, generated from the streams contract (see `docs/arch/streams.md`, "Redis access rules"), allows only the keys and commands its component uses.
  With the bundled Redis the chart generates every password into `<release>-logins` (key `redis-<name>`; an `existingSecret` is not used), renders the ACL file, one `user <login> on #<sha256 of the password> <rule>` line per login and `user default off`, into the Secret `<release>-redis-acl`, and starts Redis with `--aclfile`; its probes sign in as `continuo_redis_migrate`, and its pod template carries `checksum/redis-acl-rules`, so a release that changes a rule restarts Redis, which reads the file only at start.
  With an external Redis every login, `streams-init`'s included, needs an `existingSecret` (or, for a component, a `credentials.files` entry for `REDIS_PASSWORD`), or the render fails with `credentials.redis.logins.<name>.existingSecret is required: ...`.
  In `shared` every component signs in with the one Redis password (`redis.auth` or `externalRedis`) and the chart sets no `REDIS_USERNAME`; any component's credential then reaches every key.
- *Permission fence.*
  In `perComponent` every Redis client checks its login before it does anything else: Go in `pkg/redis.Connect` (`CheckPermissionFence`, `pkg/redis/fence.go`) right after the `PING` wait, topology-controller in `main()` before it builds a consumer (`adapters/redis/fence.py`), and ui in `buildAuth` (`AUTH_MODE=oidc`) before it builds its session store (`src/server/auth/redis-fence.ts`).
  Each sends `XINFO GROUPS continuo-permission-probe`: every generated rule allows the command and no rule's key patterns cover the key, so the process starts only when Redis answers `NOPERM`.
  Any other answer (the key's groups, no such key, another error reply) stops the start with `redis login <login> can read keys outside its own: apply the rules in deploy/redis-acl-rules.acl`.
  A probe Redis does not answer fails the start as a failed check, not as a violation: Go returns it at once (`check the permissions of redis login <login>: ...`, after the `PING` wait has already waited for Redis), and topology-controller and ui wait up to 5 minutes for a Redis they cannot reach (1 s doubling to 10 s); a refused sign-in fails at once.
  In `shared` nothing is checked.
  A `REDIS_ACL_MODE` other than `shared` or `perComponent` stops every component at startup (Go: `REDIS_ACL_MODE (invalid value "<v>": expected shared or perComponent)` among the configuration problems; topology-controller: `unsupported REDIS_ACL_MODE`; ui: `REDIS_ACL_MODE must be "shared" or "perComponent"`).
- *Sign-in at deploy.*
  On every deploy `streams-init` signs in as every Redis login whose password the chart can mount and fails when one is refused (see "Redis Streams Init"), and the migrate Job fails when a Postgres login is missing or holds another right; with external datastores both are pre-install/pre-upgrade hooks, so the deploy stops before any component rolls.
  With the bundled datastores, each pod's `wait-for-redis` and `wait-for-migrations` init containers sign in as the component's own logins, so a wrong password stops the pod before the process starts.

**Job pods.**
The Kubernetes Jobs the worker creates from execution-controller's recipes receive every credential by reference to a Secret, never as a value: a recipe names secret roles, and the worker maps each to a Secret of its namespace for the recipe's project (`WORKER_SECRET_ROLES`, from `worker.secretRoles`).
A role reaches only the images and commands the customer's policy file lists for it (`WORKER_POLICY_CONFIGMAP`, from `worker.policy`; see `components/worker.md`, "Policy file").
While the customer's pause switch is on (`WORKER_SETTINGS_CONFIGMAP`, from `worker.paused`; see `components/worker.md`, "Pause"), the worker creates no Job for a new Run, and the Jobs already running finish.
The only Job containers that hold storage keys are a `python-csv` node's run and validation, through their project's `csv_source` role; the worker stages every other file.
Every Job pod runs under the Job ServiceAccount (`JOB_SERVICE_ACCOUNT`, from the chart's `execution.jobServiceAccount`), which holds no Kubernetes permission, and mounts no token for the Kubernetes API, so a Job pod holds no credential for the cluster.
The main container of a task's Job has the pod token, a token for the worker alone, which the Kubernetes API refuses (see `components/worker.md`, "Pod token").

## Postgres Connection Convention

Every Go component that keeps a Postgres database (all but `catalog` and `egress-proxy`) opens it through `pkg/db.Connect`, which waits for Postgres to become reachable and then calls `pkg/db.Open`.
A one-shot tool (`seed-production-pointers`, `announce-topology`) calls `pkg/db.Open` directly, which makes one attempt.
`pkg/db.Open` connects with the DSN `pkg/config.PostgresConfig` builds, which carries `DB_SSLMODE` (default `disable`) in every component, with the password read for each new connection (see "Credential Convention"), sets the pool limits, and pings the database before returning.
A component never calls `sql.Open` itself.

**Connection parameters.**
`POSTGRES_HOST`, `POSTGRES_USER` and `POSTGRES_PASSWORD` are required in every such component (in the shipped manifests `POSTGRES_USER` is the component's own login, see "Credential Convention", "Logins") and `POSTGRES_PORT` defaults to `5432`; a `POSTGRES_PORT` that is not a port number from 1 to 65535 stops the component at startup.
`POSTGRES_DB` is required for `run-controller`, `execution-controller` and `agent-chat`; `release-controller`, `remediation` and `agent-remediation` fall back to `continuo_release`, `continuo_remediation` and `continuo_agent_remediation` when it is unset.

**Pool limits.**
Each component declares its own open/idle limits, sized to how many queries it runs at once:

| Component | Max open | Max idle |
|---|---|---|
| `run-controller` | 20 | 10 |
| `execution-controller` | 30 | 5 |
| `release-controller` | 15 | 5 |
| `remediation` | 10 | 5 |
| `agent-remediation` | 10 | 5 |
| `agent-chat` | 20 | 5 |
| `dead-letter-controller` | 12 | 5 |

`DB_MAX_OPEN_CONNS` and `DB_MAX_IDLE_CONNS` override the two limits of a component (the chart publishes them from `database.pool` on the shared ConfigMap; both are unset by default).
Each is optional and reads as zero when unset.
The component refuses to start on a value that is not a whole number of at least 1, on an idle limit above an open limit set beside it, and on an idle limit above the component's own open limit when no open limit is set.
Every connection is closed 30 minutes after it was opened (`ConnMaxLifetime`), so a failover or a replaced server is picked up without a restart, and an idle connection after 5 minutes (`ConnMaxIdleTime`).

**Dead connections.**
A network can die without a word, when a machine is lost or a firewall forgets a connection, and the driver then keeps waiting, even past the time limit of a statement's context.
So the operating system ends such a connection after about 10 seconds (`pkg/db.DeadConnectionLimit`): a statement on it fails, the pool drops it, and the next statement uses another one.
`pkg/db.NewDialer` sets this on every connection to Postgres, the pool's and the `LISTEN` connections: data Postgres has not acknowledged for 10 seconds ends the connection (`TCP_USER_TIMEOUT`, which also bounds the opening), and a connection quiet for 5 seconds is probed every 5 seconds (TCP keep-alive), which finds a connection that died while Postgres ran a statement or while no statement used it.
A statement on a healthy connection may run for any time, since Postgres's machine answers the probes meanwhile.
`TCP_USER_TIMEOUT` exists on Linux only, where the components run; on another system, such as a developer's Mac, the dialer sets the probes alone.
On each connection of the pool `pkg/db` also sets the same limits on Postgres's side (`SET tcp_user_timeout`, `tcp_keepalives_idle` and `tcp_keepalives_interval`), so Postgres ends the session of a client that is gone, and frees the row locks it held, within about 10 seconds too, or once the statement it still runs for that client ends.
They are statements and not connection parameters, because PgBouncer refuses a connection with a parameter it does not know.
Behind a pooler they hold for the pooler's own connection to Postgres, so the pooler's settings decide when the session of a component that is gone ends.
The limit is a constant and not a setting: it stays below the 15 seconds between two renewals of the workers' leases (`workerprotocol.HeartbeatInterval`), so a renewal that fails on a dead connection ends before the next one is due, and a lower limit would fail statements during a short pause of the network.
It does not help when Postgres itself hangs while its machine still answers: a statement then waits until Postgres goes on.

**No compiled statements.**
On each connection of the pool `pkg/db` also sets `jit = off`, with the limits above and in the same message, so Postgres never compiles a statement before it runs it (just-in-time compilation).
Postgres compiles by default when it expects a statement to cost much, and compiling pays off for a statement that computes for seconds.
The statements of the components end in less than that, and Postgres can expect far too high a cost of one: it then compiles for longer than the statement runs.
The setting holds for every statement of these components, the large ones included, such as `ListNodes` of `run-controller`.

**Connection budget.**
Each limit is a cap per pod, and the sum of the caps is the worst case: with the defaults and one replica of each component, 117 pooled connections plus the nine `LISTEN` connections described below, 126 in all.
Consumers handle one message at a time, so steady-state use is far lower.
An install-wide `DB_MAX_OPEN_CONNS` (`database.pool.maxOpenConns`) replaces the open limit of every component in the table at once, the largest of which is execution-controller's 30: a lower value can leave a component's handlers waiting for a connection.
To fit a small Postgres, lower the low-concurrency components one at a time through their own `DB_MAX_OPEN_CONNS` / `DB_MAX_IDLE_CONNS` (`components[].env` in the chart), or raise Postgres `max_connections`.

**Listener connection.**
A component that runs an outbox relay (`run-controller`, `execution-controller`, `release-controller`, `remediation`, `agent-remediation`, `dead-letter-controller`) also holds one dedicated `LISTEN` connection per pod, opened from the same DSN and outside the pool.
A pod's connection count is therefore at most its open limit plus one; `execution-controller` holds a second `LISTEN` connection, on the `deployments` channel, that wakes its deploy dispatcher, and `run-controller` a second, on the `node_leases` channel, that wakes its lease waker when a node's write lease is released, and a third, on the `schedules` channel, that wakes its cron loop when a schedule changes, so an `execution-controller` pod holds at most its open limit plus two and a `run-controller` pod its open limit plus three.
`LISTEN` needs a session-mode connection; behind a transaction-mode pooler the relays fall back to their 5 s poll (see `docs/arch/05-error-classification.md`, "Outbox processor resilience") and `run-controller` grants freed node leases on its lease waker's 60 s pass and the attempt reconcile's pass, and its cron loop sees a schedule edit on its next pass, at most 60 s later.

## Object Storage Convention

Every Go component that reads or writes object storage (run-controller, catalog, release-controller, execution-controller, remediation, agent-remediation, agent-chat) reaches it through `pkg/objectstore`, in three layers.

- **Ports.**
  A component's domain and application code depends only on ports of its own in `service/ports`, phrased in its vocabulary: `CodeBundleReader`, `TopologyArtifactReader`, `TopologyArtifactStore`, `CandidateSQLDeleter`, `LogUploader`, `LogReader`, `EvidenceReader`, `ArtifactWriter`, `CandidateSourceReader`, `Archiver`, `BackupStore`, catalog's `ContractBundleReader` and `LiveContractsStore`, and agent-remediation's `ImagePackagesSource`.
  topology-controller, the one Python component, writes the contract bundle through its own `ContractBundleWriterPort` over boto3.
  No `domain/` or `service/` package imports `pkg/objectstore` or the AWS SDK.
- **Adapters.**
  Each port has one adapter in `adapters/s3`.
  It depends on the narrowest role `pkg/objectstore` declares, never on the concrete client: `Reader` (`Get(ctx, ref, maxBytes)`), `Writer` (`Put(ctx, ref, body, contentType)`), `PrefixDeleter` (`DeletePrefix(ctx, prefix)`), `ReadWriter`, or the streaming roles `StreamWriter` (`OpenWriter(ctx, ref, contentType)`, returning an `ObjectWriter` that `Close` completes and `Abort` discards), `StreamReader` (`GetStream(ctx, ref)`), `Lister` (`List(ctx, prefix)`, in key order) and `Deleter` (`Delete(ctx, ref)`), and `Stater` (`Stat(ctx, ref)`: the object's size and version, its entity tag, without reading it); catalog's backup store depends on `StreamWriter`, `StreamReader`, `Lister` and `Deleter` together, and execution-controller's `FileStore` on `Stater`, `StreamReader` and `StreamWriter`.
  An adapter parses a URI it receives (an event field, a database row) once, with `objectstore.ParseRef`, into a `Ref{Bucket, Key}`; an empty `Bucket` is the default bucket.
  `ParseRef` refuses an empty key, a bucket without a key, a key beginning with `/` and any scheme other than `s3://` with `objectstore.ErrInvalidRef`.
  The adapter translates `ErrNotFound`, `ErrTooLarge` and `ErrInvalidRef` into its port's errors and returns every other error with its cause.
- **Client.**
  `main` builds one `objectstore.Client` with `objectstore.New(ctx, objectstore.ConfigFromS3(pkgconfig.LoadS3(v)))` and passes it to each adapter as the role that adapter uses.
  The client signs with static credentials when both `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` are set, and with the AWS SDK's default credential chain (environment, shared config, an IAM role, workload identity) otherwise.
  A default chain that cannot be loaded stops the component at startup.
  Requests use path-style addressing against `S3_ENDPOINT_URL`.
  `Get` checks the object's declared `Content-Length` and the bytes read against `maxBytes`.
  An S3 5xx keeps its HTTP status and a body cut short keeps `io.ErrUnexpectedEOF`, so `pkg/redis` classifies both as infrastructure.
  `DeletePrefix` lists a prefix page by page and deletes each page in one `DeleteObjects` request.
  It reports a partial failure as an error naming the first refused key, and refuses an empty prefix.
  `OpenWriter` opens an S3 multipart upload of 8 MiB parts and holds one part in memory; every writer it returns must end in `Close` or `Abort`, or the upload stays in the store until a bucket rule that aborts incomplete multipart uploads removes it, and a writer is not safe for concurrent use.
  `GetStream` reads an object without a size limit, as a stream the caller closes.
  A `Ref` that names no object and an unusable read limit are refused before any request.

**Tenant folders and sealed files.**
Every tenant's files sit in its folder, `tenants/<tenant>/` (`pkg/tenantfiles`: `Key`, `ProjectKey` for the files of its projects under `tenants/<tenant>/projects/`, `TenantOf`), and the files of five of its folders are sealed: `logs/`, `run-results/`, `projects/`, `seed-checks/` and `candidate-sql/` (`tenantfiles.Sealed`).
A sealed file is a continuo sealed object v1 (`pkg/objectstore/sealed`): a 47-byte header (`CSO1`, the segment size, a random 32-byte salt and a random 7-byte nonce prefix), then segments of 64 KiB of ciphertext, each AES-256-GCM with the header as its additional data and a nonce of the prefix, the segment's index and whether it is the last.
The tenant's key is HKDF-SHA256 of the install key with the tenant in its info (`continuo tenant key v1`), and the file key HKDF-SHA256 of the tenant's key with the object's salt and its key, never its bucket, in its info (`continuo object v1`), so a changed byte, a cut-off end, segments swapped or dropped, another tenant's key and an object moved to another key all fail to open (`sealed.ErrUnreadable`).
`sealed.Store` wraps the client's roles (`Reader`, `Writer`, `StreamReader`, `StreamWriter`, `Stater`, `Deleter`, `PrefixDeleter`): it seals what it writes in a sealed folder, opens what it reads there, tells such a file's plaintext size from its stored size, and reads, writes and deletes every other key as the client does.
A key under `tenants/` that names no tenant, such as `tenants//logs/x.log`, it refuses with `tenantfiles.ErrNotATenantKey` on every read and write, so a file meant for a tenant's sealed folder is never stored plain for want of its tenant.
execution-controller, remediation and agent-remediation build it over the client in `main`, from the install key, and pass it to each adapter as the role the adapter uses; topology-controller and the dbt baseline loader (`dbt/dbt_upload`) seal and open with their Python twin, `sealed_object.py`, which the test vectors in `pkg/objectstore/sealed/testdata` pin to the Go code.
The install key is the credential `OBJECT_ENCRYPTION_KEY`, the standard base64 of 32 bytes (`pkgconfig.LoadObjectEncryptionKey`), and each of the four components refuses to start without it, naming the variable and never its value.
The install key has no rotation: the header names no key, and a later format version can add one.
`sealed.Store`'s contract test runs the same cases against `objectstoretest.Memory` and against the stack's MinIO (`objectstoretest.MinIO`, at `MINIO_TEST_ENDPOINT`).

Adapter unit tests substitute `objectstoretest.Memory`, the in-memory implementation of every role.
A contract test in `pkg/objectstore` holds it to the client's behaviour.
Each component keeps one test proving that a client built without static keys signs with the default chain.

## Metrics Convention

Every Go component serves Prometheus metrics at `GET /metrics` through the shared library `pkg/metrics`, on a listener of its own at `METRICS_PORT` (default `9464`).
The port must differ from the component's HTTP and gRPC ports; the chart fails to render when it does not.
`pkg/config.LoadMetricsPort` validates it at startup, and `metrics.Listen` binds it before the component's first outgoing connection (see "Port Binding Convention"), so a taken port stops the component.
Each `main` creates one `metrics.Registry` labelled with the component name and attaches it to its stream consumers (`pkg/redis.Observer`), its outbox processors (`pkg/outbox.Metrics`, which `outbox.NewMetrics` builds on the registry in each component that has an outbox), its Postgres pool (catalog has none) and its Redis client; catalog also registers its backup series.
Consumer lag and pending counts and outbox backlog are read inside each scrape.
`agent-chat` has no consumers or outbox and exposes pool, runtime and process series only.
`topology-controller` serves `GET /metrics` too, through `prometheus_client` on the same `METRICS_PORT`, with its own release series and the three `continuo_consumer_*` series that its consumer moves, and no Go runtime or process collectors (`docs/arch/components/topology-controller.md`, "Metrics").
`ui` exposes no metrics endpoint.
`dead-letter-controller` additionally reports, for every contract consumer group, the lag and pending counts, and for every contract stream its length and Redis memory use.
Series, labels and chart values are in `docs/arch/metrics.md`.

## Node Telemetry Convention

Node telemetry is what continuo learns about a node's attempt while it runs: the time of each of its stages, its queries' kinds, tables, times and rows, and its pod's CPU and memory.
It is the tenant's data, and it is no part of the Prometheus metrics above, which are continuo's own.
`pkg/nodetelemetry/spans.yaml` is the span list: every span, event, attribute and metric node telemetry can carry, each with its meaning, its receivers and when it is missing.
It also states the contract of the worker's telemetry port: its encoding and paths, how a send carries the pod token, the worker's time in every answer, what each send carries and how the last one says so.
The same file tells a tenant what each span and attribute of node telemetry export means; `docs/node-telemetry-export.md` is the tenant's page on how to use the export.
The worker tells five moments of an attempt in its Progress messages, as they happen, and once more with its exit record ("Attempts" in `components/worker.md`, steps 4 and 9).
Two of them, "Job created" and "pod has a machine", it sees in Kubernetes, with the names of the pod and the machine.
With "Job created" it tells the memory limit the attempt's main container has in that Job.
The other three, "main container starts", "the node's code starts" and "the node's runtime exits", come from the telemetry process.
Two more moments, "task ready" and "dispatch", only run-controller stamps: they reach the worker with the attempt, from `task.dispatch:v1` through the Run intent, together with the attempt's tenant, project, node, schedule, run, task, number and release.
While the attempt runs, the worker also sends its live numbers, at most once a second, for the people who watch it: the stage it is in, its memory and CPU time, and its queries so far ("Live numbers" in `components/worker.md`).
execution-controller keeps only the newest ones, in Redis, for an hour ("Live numbers" in `components/execution-controller.md`), and the ui shows them on the node's page and on the run's page.
The exit record also seals what the attempt's node telemetry adds up to: the main container's CPU time and memory peak, the split of its time into runtime start, warehouse time and runtime work, the totals of its queries per kind and its query list.
execution-controller puts the moments into the attempt's reports on `task.status.updated:v1`, and those numbers into the report of its end, in the transaction that stores the outcome (`streams.md`).
execution-controller's row of the attempt keeps no query list a report told: the list stays only in that report, in the outbox, until the outbox's retention ends.
run-controller stores the moments, the memory limit, the CPU time, the memory peak, the split and the totals with the attempt (`attempt_telemetry`), beside the moment the attempt's task was ready, for as long as the attempt.
It stores the query list in rows of its own (`attempt_queries`) and deletes them `NODE_TELEMETRY_QUERY_LIST_DAYS` after the attempt's end.
run-controller works out an attempt's stages from its moments and the split, each time it is read, so every reader of `run.v1.RunService` gets the same numbers ("The stages of an attempt" in `components/run-controller.md`).
With an address of the tenant set, the worker sends each attempt of a task there too, as OpenTelemetry spans, once execution-controller stored its exit record ("Node telemetry export" in `components/worker.md`).
It works out the stages of those spans itself.
While every moment is known the two tell the same times, which the attempts of `pkg/nodetelemetry/testdata/attempt_stages.json` hold them to: a test of each side reads them.
The `continuo` CLI prints them with the attempt's CPU time, memory peak, memory limit and queries, the chat reads them through the CLI, and the ui shows the same on the run page and the node page ("Where an attempt's time went" in `components/ui.md`).
Both work out the note on a task killed for its memory from the attempts run-controller returns, and one list of cases, `cli/internal/cmd/run/testdata/memory_notes.json`, holds their two implementations to the same words.
While an attempt runs, run-controller knows no split, and both pages take it from the live numbers.
In the main container of every task's Job, and in no other container or Job, `mask`, the program the node's command runs under, starts a telemetry process, which sends the moments the node's runtime starts and exits and the main container's CPU time and memory to the telemetry port ("The telemetry process" in `components/execution-controller.md`).
From the log of dbt v1 or the spans of the Python runtime it also sends the moment the node's code starts and each query's kind, time, rows and table, as far as the runtime tells them ("What the telemetry process reads from the node's runtime" in `components/execution-controller.md`).
The worker takes such a request on its telemetry port only with the pod token of a live pod of one of its own Jobs, reads it by the span list and keeps in memory what it adds to the attempt, until it seals the attempt's exit record ("Telemetry port" in `components/worker.md`).
`pkg/nodetelemetry/cmd/gen-node-telemetry` writes the names to `pkg/nodetelemetry/names.gen.go` as Go constants, run by `go generate ./pkg/nodetelemetry/...`.
It refuses a list with an entry that leaves a field out, with an attribute on a span or event its receiver does not get, or with a name OpenTelemetry gives to SQL text or a printed message, such as `db.query.text` and `db.query.summary`.
It also refuses what it would otherwise leave out: a field it does not know and a second YAML document.
`make guards` runs it with `-check`, which writes nothing and fails when the Go file is not what the list gives.
The tests of `pkg/nodetelemetry` hold the list to the stages of `GLOSSARY.md`, the engines of `pkg/warehouse` and the `node_runtime` vocabulary.

## Logging Convention

Every Go component builds its JSON `slog` logger in `main` at the level `pkg/config.LoadLogLevel` reads from `LOG_LEVEL`: `debug`, `info`, `warn` or `warning`, `error`, in any case; unset or empty is `info`.
Any other value is reported through the startup validator and the component refuses to start.
topology-controller reads the same names in `config.log_level()` and refuses to start likewise.
The chart publishes `global.logLevel` (default `INFO`) as `LOG_LEVEL` on the shared ConfigMap through the `continuo.logLevel` helper of the library chart `continuo-lib` (`charts/continuo-lib/templates/_common.tpl`), which renders the value as given and fails the render on a name outside the same list, matched in any case.
Three guards in `pkg/streams/log_level_wiring_test.go` keep these together: `TestComponentMainsLogAtTheConfiguredLevel` fails a component `main.go` that builds a slog handler at any other level (apart from the handler of the worker's local record: `worker/main.go` must build it at `slog.LevelInfo` and pass it to `attempts.WithRecord`, so the record keeps every line whatever `LOG_LEVEL` says, as `docs/arch/components/worker.md`, "The local record", states), `TestChartLogLevelsMatchTheComponents` pins the helper's list to `pkg/config.AcceptedLogLevels`, and `TestTopologyControllerLogLevelsMatchTheGoComponents` pins topology-controller's list.
`ui` logs with `console` and has no level.
`ENV` (`global.env`) names the install's environment and no component reads it.

The shared ConfigMap publishes `CONTRACTS_SERVER_HOST`, `CONTRACTS_SERVER_PORT` and `CONTRACTS_SERVER_DATABASE` (from `contracts.publish.server.*`, the warehouse entry of the live contracts folder's files, the database falling back to `validation.warehouseDatabase`) and `CONTRACT_HISTORY_RETENTION_DAYS` (from `catalog.contractHistory.retentionDays`, 0 to 36500), read by catalog, which refuses to start on a host with a port outside 1 to 65535 or a blank database, on a retention outside its range, and on a `WAREHOUSE_ENGINE` it has no server type for; the chart fails the render on the same values, and `docker-compose.yml` sets the defaults (an empty host, retention 0).
The shared ConfigMap publishes `RUN_CONTROLLER_GRPC_ADDR` for ui, the one component that reads it.
It also publishes `TASK_MAX_RETRIES` (from `runs.taskMaxRetries`, read by run-controller) and `TASK_TIMEOUT_SECONDS` (from `runs.taskTimeoutHours`, read by run-controller and execution-controller); both components refuse to start on a value outside its range, and `docker-compose.yml` sets the chart's defaults.
It publishes `NODE_TELEMETRY_QUERY_LIST_DAYS` too (from `nodeTelemetry.queryListDays`, 1 to 36500 days, default 90), how long run-controller keeps the query list of an attempt; run-controller refuses to start on a value outside that range, the chart fails the render on it, and `docker-compose.yml` sets the chart's default.
agent-chat forwards `CONTINUO_RUN_CONTROLLER_ADDR` and `CONTINUO_DEAD_LETTER_ADDR` to its CLI subprocess.
The shared ConfigMap contains no `DEAD_LETTER_CONTROLLER_GRPC_ADDR`.
Stream names come from `pkg/streams`, so run-controller needs no `REDIS_STREAM_*` environment entries.
execution-controller resolves each Job's image tag from its dispatch parameters, rather than an `IMAGE_TAG` process setting.

## Maintenance Mode Convention

Maintenance mode makes continuo accept no new work while work already admitted drains.
The install declares it once, as `maintenance.enabled` in `deploy/continuo/values.yaml` (default `false`), and the chart publishes it as `MAINTENANCE_ENABLED` on the shared ConfigMap, mirrored into `docker-compose.yml`.

Five components read the key, once at startup: `run-controller`, `release-controller`, `agent-remediation`, `dead-letter-controller` and `ui`.
Each requires it and refuses to start unless the value is exactly `true` or `false`, so a typo or a missing key stops the process instead of leaving maintenance silently off.
`catalog`, `execution-controller`, `topology-controller`, `remediation` and `agent-chat` do not read the key: they only carry out work admitted before maintenance begins.

While the value is `true`, each component refuses the entry points that start new work, and every refusal has the same shape:

| Surface | Refusal |
|---|---|
| gRPC | status `UNAVAILABLE`, message `continuo is in maintenance mode: new work is not accepted until it is turned off`, trailer `continuo-maintenance: true`. The trailer is the marker clients read to tell a deliberate refusal from an unreachable component. |
| HTTP | `503` with `Retry-After: 300` and the body `{"error": "<the message above>", "code": "maintenance"}` |
| `continuo` CLI | error code `maintenance`, exit code 7, not retryable |

| Component | Behavior while `true` |
|---|---|
| `run-controller` | The cron loop consumes each slot that comes due with no run, and a consumed slot is not caught up later. `StartRun`, `StartRerun`, `StartRebase` and `StartSingleNodeRun`, and the schedule edits `UpsertSchedule` and `DeleteSchedule`, are refused with the gRPC refusal; cancels and reads, `PreviewSchedule` among them, are not. The seed reconcile starts no promote-seed run; a promotion is still stored and still moves the live-release pointer. |
| `release-controller` | `POST /releases` and `POST /releases/{id}/retry-remediation` are refused with the HTTP refusal. The queue activates only the release checks of fixes, so candidate releases stay `received` in creation order. `POST /release-checks` stays open. |
| `agent-remediation` | A try that comes due is recorded as a skipped try, `skipped` for every node, with no model call and no release check. |
| `dead-letter-controller` | `RedriveDeadLetters` is refused with the gRPC refusal; list and show still work and the trim loop keeps running. |
| `ui` | The run-starting routes are refused with the HTTP refusal; a backend's maintenance refusal, such as `run-controller`'s refusal of a cron save or removal, is mapped to the same `503`. `GET /api/features` reports `maintenance` and the dashboard shows a banner. Cancel and "open PR" stay allowed. |

The `continuo` CLI reads the `continuo-maintenance` trailer through a unary client interceptor on its `run-controller` and `dead-letter-controller` clients.
Per-component detail is in each component's document under `docs/arch/components/`.

## Graceful Shutdown Convention

`run-controller`, `catalog`, `execution-controller`, `agent-chat` and `dead-letter-controller` drive process shutdown through the shared `pkg/lifecycle.ApplicationLifecycle`.
`release-controller` and `remediation` install `signal.Notify` directly in their own `main`.
agent-remediation also receives signals directly, and tracks its retention sweeper through `ApplicationLifecycle.Go`; its shutdown path calls `Shutdown(cancel, 5*time.Second)` to cancel and drain that worker before the deferred database close.
`topology-controller` handles SIGTERM and SIGINT in Python, with a fixed limit of 15 s, and lets the message in progress finish (`docs/arch/components/topology-controller.md`, "Stop").

For the components using `SetupSignalHandlers`, SIGTERM/SIGINT starts an ordered sequence whose total duration is bounded by `SHUTDOWN_GRACE` (default 15s; `agent-chat` defaults to 10s) for handlers that honor their context — a `Close()`-style handler that ignores `ctx` is not itself bounded by it:

1. **Stop intake** — cancel the root context so consumers and background loops stop reading new work.
2. **Drain** — wait on a `WaitGroup` for goroutines tracked via `ApplicationLifecycle.Go(...)` to return, bounded by half the grace period.
3. **Close infra** — run the registered shutdown handlers, in LIFO order, against a fresh context derived from `context.Background()`, never the just-cancelled root context.
   This context runs to a deadline fixed at the moment `Shutdown` starts, while step 2 is capped independently at half the grace budget; together the two keep infra teardown retaining at least the other half of the budget, live, even when the drain used its entire share.

`Done()` then closes and `main` blocks on it instead of on `<-ctx.Done()`, so there is no fixed sleep.

Three properties of this sequence matter beyond the mechanics:

- **Step 1 aborts in-flight work; it does not complete it.**
  The root context is threaded straight into the handler, so cancellation makes the in-flight handler's next database call fail, its transaction roll back, and the message stay un-ACKed for redelivery.
  The drain in step 2 waits for tracked goroutines to unwind, not for their work to finish — correctness comes from at-least-once redelivery plus dedup, not from finishing the message before shutdown.
- **`Go(...)` refuses to start new tracked work once shutdown has begun.**
  It checks the shutdown flag and adds to the `WaitGroup` under the same mutex `Shutdown` uses to set that flag, so every `Add` either happens-before the drain's `Wait` or is refused outright — never racing it.
  A caller still holding a reference to `ApplicationLifecycle` during teardown gets a logged warning instead of a goroutine that escapes the drain or a `WaitGroup` misuse panic.
- **`RegisterShutdownHandler(...)` refuses new registrations once shutdown has begun, for the same reason.**
  `Shutdown` sets the flag and takes a snapshot of the handler slice under one lock in `RegisterShutdownHandler`'s critical section, so every append either happens-before that snapshot or is refused outright — never racing the read step 3 iterates.
  A caller registering after that point gets a logged warning instead of a handler that silently never runs.
- **A server whose only stopper is a shutdown handler must never be tracked with `Go(...)`.**
  Such a server blocks in its start call until the handler registered via `RegisterShutdownHandler` calls `Shutdown`, and that handler only runs in step 3, after the drain.
  Tracking the server's start call in `Go(...)` would make `wg.Wait()` wait on a goroutine that cannot return before the wait itself completes, so every shutdown would burn the full drain budget.
  The AST guard `TestLifecycleGoNeverWrapsAServerStart` in `pkg/streams/lifecycle_wiring_test.go` detects a blocking-server method (`Start`/`Serve`/`ListenAndServe`/`ListenAndServeTLS`/`Run`) called on a stoppable receiver inside an inline `func(){}` literal passed to `Go(...)`, in every component `main.go` that registers at least one shutdown handler.

## Redis Streams Init

The `streams-init` step creates every Redis stream and consumer group of the release before the components need them.
It is the dead-letter-controller image's `/streams-init` binary: a `pre-install`/`pre-upgrade` Helm hook Job (weight -4, after the migration hook) when Redis is external (`redis.enabled=false`), a regular Job of the release with the bundled Redis, and a one-shot compose service (which `make test-deps-up` also runs).
It signs in as `continuo_redis_migrate` in `perComponent` mode and, before it creates anything, as every other Redis login whose password the chart mounts into its `REDIS_LOGINS_DIR`, failing the deploy when any sign-in is refused.
`redisInit.createStreams` (`REDIS_INIT_CREATE_STREAMS`, default `true`) set to `false` makes it create nothing, for a Redis login that may not create streams; the Redis owner then runs it with a login that may, and the login check still runs.
See `docs/arch/components/dead-letter-controller.md`, "streams-init".

## Bootstrap Migration Image

The dedicated Flyway image artifact runs in the db-init-migrate Job, a `pre-install`/`pre-upgrade` Helm hook when the database is external (`postgresql.enabled=false`) and a regular resource of the release with the bundled Postgres, and both provisions and migrates the per-component Postgres databases.
It signs in as the migration login (`POSTGRES_USER`/`POSTGRES_PASSWORD`, the chart's `externalDatabase.username` or `postgresql.auth.username`), which owns every continuo database, and `CONTINUO_PG_LOGINS` names each database's runtime login as space-separated `<database short name>=<login>` pairs (the chart renders it from `credentials.postgres` for every database, whether its component is enabled or not).
`db/migrate-all.sh` runs, in order:

1. **Login list.**
   An empty `CONTINUO_PG_LOGINS`, a pair naming a database not in the list, or a database with no login stops the job before it connects.
2. **Bundled logins.**
   With `CONTINUO_PG_CREATE_LOGINS=true` (the chart sets it with the bundled Postgres) it creates or resets each login with `LOGIN`, its password from `CONTINUO_PG_PASSWORD_<SHORT NAME>` and no other attribute (`db/logins/create-bundled.sql`), and, when `CONTINUO_PG_WAREHOUSE_LOGIN` is set, the warehouse login with `CONTINUO_PG_WAREHOUSE_PASSWORD`.
3. **Every login exists.**
   `require.sql` prints `login <login> does not exist: create it as described in deploy/CREDENTIALS.md` for each missing login, and the job stops before it changes anything, so an upgrade with a missing login leaves the running version untouched.
4. **Databases.**
   For each component in `{run_controller, execution, release, agent_chat, remediation, agent_remediation, dead_letter}` it idempotently creates `continuo_<component>` if it does not already exist.
5. **Per database.**
   `connect.sql` revokes `CONNECT` from `PUBLIC` and grants it to the database's login; Flyway applies the SQL files under `db/migration/<component>`; `grant.sql` revokes `CREATE` on schema `public` from `PUBLIC`, grants the login `USAGE` on the schema, `SELECT`, `INSERT`, `UPDATE`, `DELETE` on every table and `USAGE`, `SELECT` on every sequence, and sets the same as default privileges for every table and sequence a later migration adds.
6. **Bundled warehouse.**
   With `CONTINUO_PG_CREATE_LOGINS=true` and `CONTINUO_PG_WAREHOUSE_LOGIN` set, it creates `CONTINUO_PG_WAREHOUSE_DB` when missing, makes the warehouse login its owner, lets only it connect, and hands it, one object at a time, every schema, table, view, materialized view, foreign table, sequence and routine there it does not own, extension objects aside (`warehouse-handover.sql`), so dbt can replace them.
7. **Check.**
   `check.sql` reads the catalog back in each database and prints one `login <login>: <problem>` line for a login that cannot connect to its own database, can connect to another continuo database (or the bundled warehouse), has `CREATE` on schema `public`, lacks `SELECT`, `INSERT`, `UPDATE` or `DELETE` on a table, is a superuser or has `CREATEROLE`, `CREATEDB`, `REPLICATION` or `BYPASSRLS`, is a member of the migration login, or owns a database, relation, schema or routine.
   Any line fails the job with `fix each login as described in deploy/CREDENTIALS.md`.

`db/migrate-all.sh` holds the database list as a single source of truth driving the login lookup, the create step, the migrate step and the check, so they cannot drift; `TestProvisioning_ListsExactlyTheComponentsThatKeepPostgres` holds it, with every other provisioning site, to the components that keep Postgres.
`catalog` keeps no Postgres and has no database there.

Provisioning databases inside the job — rather than relying solely on the Postgres `initdb` scripts, which run only when the data directory is first initialised — keeps provisioning correct on long-lived volumes: adding a new database never requires a manual `CREATE DATABASE` on an existing cluster.
The migration login owns the databases it creates, which lets it grant on them.
In the chart, the Job's `db-init` init container (`databaseInit.enabled`, which needs `CREATEDB`) creates the seven databases and, with the bundled Postgres only, the warehouse database `validation.warehouseDatabase` before the migrate container runs; a DBA who creates them instead makes the migration login their owner. docker-compose runs the same image as its one-shot `migrations` service, signed in as `continuo_svc`, after `db/init-databases.sh` has created the databases and the logins.
The image owns no runtime state; it is only the packaging and entrypoint for those migrations.

## `run-controller`

| Category | Owned / used surface |
|---|---|
| Durable state | `runs` (+ `scheduled_for`, the slot a cron run was fired for, one run per slot through `uq_runs_scheduled_for`), `tasks`, `task_attempts` (one row per attempt of every task, keyed `(tenant_id, task_id, attempt)`), `attempt_telemetry` (what each attempt keeps of its node telemetry: its moments, its pod and machine, its CPU time, memory peak and memory limit, the split of its runtime and its queries added up per kind; same key, deleted with the attempt), `attempt_queries` (the query list of each attempt, one row per query and never its text; deleted `NODE_TELEMETRY_QUERY_LIST_DAYS` after the attempt's end), `schedules` (one row per `(tenant_id, name)` that has a cron: the cron, its IANA timezone, description, paused flag, `next_fire_at`, a `version` only an operator's edit raises, `updated_by`/`updated_at`), `topology_releases` / `topology_nodes` / `topology_edges` (every promoted release's topology, stored once per release), `live_release` (the release `run-controller` treats as live and the `promotion_seq` it was applied under), `node_materializations` (the version of each node last loaded into the warehouse and its latest build request), `node_leases` (the write lease on each node a task is writing: one row per node, held from the dispatch of the holder's attempt 0 until the holder ends), `command_requests` (one row per `(tenant_id, request_id)` of a command that started or cancelled a run, with its command, parameter fingerprint and run; kept for the 30-day replay horizon and deleted with its run), `view_outages` (one row per view that a seed's load, or the run of a Python node that replaces its table, dropped or left stale, from the commit of that task's success until a task of the view succeeds), `run_controller_outbox`, `message_processing` |
| gRPC server methods owned | `run.v1.RunService` (`run-controller/proto/run/v1/run.proto`): the commands `StartRun`, `StartRerun`, `StartRebase`, `StartSingleNodeRun` (the four that start a run), `CancelRun` and `CancelActiveRun`, each of the run-starting ones and `CancelActiveRun` idempotent per `request_id`; the schedule commands `UpsertSchedule`, `DeleteSchedule` and `PreviewSchedule` (a schedule's cron, with no `request_id`; an upsert is guarded by the schedule's `version`); the run reads `GetRun`, `ListRuns`, `ListActiveRunDrifts`, `ListTasks`, `ListRunAttempts` (a run's attempts, or one task's, ordered by task then attempt, each with its stages), `ListAttemptQueries` (the query list of one attempt, with the totals of its queries per kind), `GetRunGraph` and `PreviewRebase` (what `StartRebase` would run on the live release, without creating a run), each from the run's own release; the node reads `ListNodeTasks`, `ListNodeNames`, `ListNodes` (node list: every node the live release builds, from `topology_nodes`, never an `unknown-external` node or a dbt test, each with its `node_type`, whether it is `dormant`, and per-node aggregate stats — task count, success rate, median/p95 duration, flakiness, last task — over the most recent 50 tasks, read from `tasks`/`runs`/`task_attempts`; a node with no task under the requested operation is listed after the nodes that have one, with no stats and no last run; supports exact table-name + project filter, `dormant_only`, the `run`\|`test`\|`build`\|`full_refresh` operation dimension (`test` lists only the nodes with data tests), and paging) and `ListNodeProjects` (distinct active `project_name` values across the node list, sorted in byte order (`COLLATE "C"`, independent of the database locale); backs the catalog and Remediation-tab project filters); and the schedule reads `ListSchedules` (every schedule name the live release carries or that has a row in `schedules`), `GetScheduleGraph` and `ListScheduleTopologies`, served from `schedules` and the live release's topology tables, and `GetSchedulePerformance` (how long a schedule took the last times it got to its end, a failed run and the reruns that finished it told as one: the node time, split by system, the length, and the median times of its nodes, from `runs`, `tasks`, `topology_nodes`, `task_attempts` and `attempt_telemetry`) (`GetScheduleGraph` returns the upstreams of a schedule's nodes whatever their type, so an `unknown-external` node a schedule's node reads comes back with `node_type` `unknown-external` and an empty `project_name`, and a dormant node with `dormant` true and its `last_run_at`; `ListScheduleTopologies` also returns the live release's `dormant_node_count`); and `run.v1.FailedLogErasure` (`EraseTenant`, `EraseAttempts`: failed-log erasure of the attempts' failure messages and log addresses, called by the `continuo erase` command) |
| Redis consumes | `task.status.updated:v1` (group `run-controller-task-status-updated`: applies the attempt's report by rank, dispatches the tasks a success makes ready that take their nodes' write leases or the next attempt of a retried failure, skips the pending descendants of a final failure, releases the lease of a task it ends, finalizes the run), `release.promoted:v1` (group `run-controller-release-promoted`: stores the release's topology, moves the live-release pointer, reconciles seeds) |
| Redis produces | `task.dispatch:v1` (one per attempt, written in the transaction that decides it — the lease waker's grant of a freed node included — and again for each question of the attempt reconcile), `run.cancelled:v1` (one per cancel, written in the cancel's transaction, and again for each window in which attempts it asked to stop have not answered) |
| S3 reads | `GetObject` — the topology artifact named by each `release.promoted:v1`'s `topology_uri` (`tenants/default/topologies/<release_id>/topology.json.gz`), checksum-verified and cached, read before the transaction that stores it opens |
| Outbound gRPC calls | none |

> All internal pipeline writes (attempt reports and the dispatches, retries and skips they cause) flow through Redis consumers, and the attempt reconcile asks about quiet attempts and fails stalled runs on its own loop.
> The gRPC surface serves reads and user-initiated commands from ui, the `continuo` CLI and agent-chat (through the CLI); no backend component calls it.

### Invariants

- **The live release moves only to a higher `promotion_seq`.**
  `ReleasePromotedHandler` reads the release's topology artifact, verified against its SHA-256, before it opens a transaction.
  In one transaction, under the topology advisory lock, it stores the release once and moves `live_release` only when the event's `promotion_seq` is greater than the live one, so delivery order never decides which release is live.
  A redelivered, older or conflicting promotion leaves the pointer where it is.
- **A run is planned in the transaction that creates it.**
  Every entry point — the cron loop, `StartRun`, `StartRerun`, `StartRebase`, `StartSingleNodeRun` and the seed reconcile — selects the run's tasks through `run-controller/service/runstart.Planner` (`Schedule`, `Rerun`, `Rebase`, `SingleNode`, `Seeds`) over pure selectors in `run-controller/domain/runplan` and the immutable release graph `run-controller/domain/topology.Graph`.
  In that one transaction the run is stamped with its release (`release_id`, `promotion_seq`), its tasks are stored with their `node_key`, `runs.planned_at` is set, and each ready task that takes its node's write lease (every operation but `test` claims one) is made `dispatched` with `tasks.dispatched_at`, its attempt 0 in `task_attempts` and one `task.dispatch:v1` outbox row; a ready task whose node another task holds stays `pending` with `wait_reason` `node_lease`.
- **A refused start creates no run.**
  A run-creating RPC whose selection `runplan` refuses answers `NotFound` (`ErrTargetNotFound`), `InvalidArgument` (`ErrFullRefreshUnsupported`, `ErrExternalNode`: a run of an `unknown-external` node, which is never a task; `ErrSeedFullRefreshDisabled`; `ErrAcknowledgementNotAllowed`) or `FailedPrecondition` (`ErrEmptySelection`, `ErrNoTests`, `ErrRerunOfTestUnsupported`, `ErrInvalidNodeType`, `ErrNothingToRerun`, `runstart.ErrSourceHasNoRelease`) and its transaction rolls back (`Server.commandError`, `run-controller/internal/grpc/runservice/commands.go`).
  A cron fire on a schedule with no node in the live release records a `failed` run (`failure_reason` `empty_selection`, or `invalid_node_type` for a node of an undeclared type), and a whole-schedule `test` of a schedule without data tests — fired by cron or triggered — records a `skipped` one.
- **A dormant node runs by hand, or as a rebuild below a seed or a Python node.**
  A dormant node (`topology.Node.IsDormant`, which asks `model.IsDormant`: a node of a type a release builds whose `schedule_name` is empty) belongs to no schedule.
  The graph a cron fire, a `StartRun` or a rebase plans over (`TopologyRepository.ScheduleGraph`) holds the schedule's own nodes and the dbt-seed upstreams they read, so it never holds one, and a rerun repeats only its source run's tasks.
  The one exception is a dormant view or materialized view below a seed or a Python node: a run whose task creates that node's table again rebuilds it, since `Planner.withReloads` reads the views below the node through `TopologyRepository.ViewClosure` whatever their schedule.
  A rerun or rebase of that run rebuilds it again if the rebuild did not finish, even while that node's task is inherited (`runplan.carryRebuilds`, `withOwedRebuilds`).
  Otherwise only a run started by hand executes it: `StartSingleNodeRun` runs a dormant node like any node, and a rerun of that run runs it again.
- **A command that starts or cancels a run runs once per request id.**
  `StartRun`, `StartRerun`, `StartRebase`, `StartSingleNodeRun` and `CancelActiveRun` require a UUID `request_id`.
  `commands.Once` (`run-controller/service/commands`) runs the command and its `command_requests` record `(tenant_id, request_id)` in one transaction: a creating command claims the record before it acts, so concurrent identical calls serialise on it and the loser replays the winner's run; `CancelActiveRun` claims after it finds its run.
  A replay with the same fingerprint returns the stored run and writes nothing, the same id with other parameters is `ALREADY_EXISTS`, a refused call or a cancel with no active run stores nothing, and a claim lost five times is `ABORTED`.
  `command_requests` rows are pruned by the retention sweeper once older than the 30-day replay horizon and go with their run (`ON DELETE CASCADE`).
  `continuo_command_requests_total{command,outcome}` counts the calls.
- **`run-controller` decides every attempt.**
  `Run.RecordAttemptReport`, through the `UnitOfWork.TaskGraph` port, applies a report by rank, dispatches the tasks a success makes ready (`ReadyCandidates`, `TakeLeases`, `MarkDispatched`), dispatches the next attempt of a failure whose class is retried (`task`, `resource`, `infra`, `start`) while the task has retries left (`max_retries`, from `TASK_MAX_RETRIES`), and otherwise fails the task and skips what it blocks (`PendingDescendants`, `MarkSkipped`), and releases the write lease of a task it ends (`ReleaseLease`), in the report's transaction.
  The graph writes require `status = 'pending' AND dispatched_at IS NULL`, so a redelivered or concurrent report changes nothing twice, and a task becomes final exactly once.
  A report for a run `run-controller` never created, for a task the run it names does not hold (`run.ErrTaskNotHeld`, including a task another run holds) or for an attempt `run-controller` never dispatched (`run.ErrAttemptNotIssued`) is permanent and dead-lettered at once; a report for a run that has ended changes nothing.
- **No attempt waits unseen.**
  The attempt reconcile (every 60 seconds) sends the dispatch of each attempt nothing was heard of within its window again, with its known status, and fails a run with nothing in flight and no progress for 5 minutes as `stalled` (`continuo_runs_stalled_total`).
  A pending task that waits for a node lease whose holder is in flight, or that is queued behind an older waiter of a running run for its node, counts as in flight.
  The reconcile runs a lease waker pass before it looks for stalled runs and, under the lock of each run it would fail, first grants each free node a waiting task of the run is next in line for; a grant that keeps failing ends its run as `stalled` once the run has made no progress for 10 minutes, so it cannot hold its node's queue.
- **Two runs never write one node at once.**
  A task that writes its node (every operation but `test`) takes the lease on its node (`node_leases`, one row per `(tenant_id, node_key)`) in the transaction that first dispatches it, keeps it across retries and while `stopping`, and releases it in the transaction that ends it (a report, or a cancel that ends the task at once).
  A ready task whose node is held, or whose node an older task waits for, stays `pending` with `wait_reason` `node_lease`, no attempt and no dispatch.
  `run-controller`'s lease waker (`run-controller/service/leasewaker`) runs at startup, on every notification of the `node_leases` channel, every 60 seconds and before each stall scan, and dispatches each free node's oldest waiter in a transaction of its own (the attempt reconcile's stall check grants a waiting task of a run it would fail in the same way); it also deletes, counts (`continuo_node_leases_repaired_total`) and logs the lease of a task that ended without releasing it.
- **A schedule's slot has one run.**
  The cron loop fires each due schedule of every tenant in a transaction of its own (bounded by 30 seconds) that locks the schedule's row (`LoadForUpdate`), takes the latest due slot (`Schedule.Due`), starts the slot's run through `StartRunHandler.HandleCronFire` with `runs.scheduled_for` set (unique per tenant, schedule and slot), and moves `next_fire_at` on (`Schedule.Fired`, saved at the row's own version).
  Older missed slots are counted (`continuo_cron_fires_total{outcome="missed"}`) and logged, not fired; an active run of the schedule or maintenance mode consumes the slot with no run; a fire that rolls back keeps its slot.
  A trigger needs a model of the live release that carries the name or a row of it (`SchedulePolicy.EnsureScheduleKnown`, under the topology lock), and a name's first cron needs such a model (`EnsureNameCarried`).
- **Unplanned runs are cancelled at startup.**
  Before any consumer starts, `runsettle.Settle` cancels every active run with `planned_at IS NULL` that is not already `cancelling`, each in its own transaction, as the system identity, writing `run.cancelled:v1`; such a run has no open attempt, so it ends `cancelled` at once.
  An error exits `run-controller`.
- **A cancel ends a run only once its work has stopped.**
  `Run.Cancel` cancels the run's pending tasks, makes each task whose attempt is open `stopping` and asks that attempt to stop (`stop_requested_at`), and moves the run to `cancelling` — or to `cancelled` at once when nothing is in flight.
  A `cancelling` run holds its schedule (`uq_runs_active_per_schedule` covers it), dispatches, retries and skips nothing, and ends `cancelled` on the report that ends its last stopping task.
  The attempt reconcile sends the cancel again, naming each unanswered attempt, and sets `continuo_runs_cancelling` and `continuo_runs_cancelling_overdue` (cancelling for more than 15 minutes).
- **A seed's full refresh rebuilds the views below the seed.**
  Every run that loads a seed (every kind but a `test` run) applies `pkg/seedreload` with the warehouse family `WAREHOUSE_ENGINE` names (`run-controller` refuses to start on an engine with no family): the rule is the same on every warehouse: a plain load keeps the seed's table and plans nothing below it, and a full refresh (an operator's, `+full_refresh: true`, or a column change) brings the continuo views and materialized views below the seed into the same run, whatever their schedule and a dormant one included, ordered after the seed and the views they read, and gives the seed's task a `check`-mode dependents check that stops the load before dbt runs when an object outside those views and the operator's acknowledged list reads the seed.
  An automatic load no command can apply (a change of the columns of a seed set to `+full_refresh: false`) is refused before any container starts (`seed_full_refresh_disabled`), and a single-node run of such a seed fails its RPC with `InvalidArgument` and creates no run.
  An operator's full refresh of such a seed overrides the setting for its run instead: its task runs the plain `seed` command with the mark `tasks.overrides_full_refresh_setting`, which every dispatch carries, and execution-controller makes dbt drop and create the table with its full refresh macro.
  A seed load's success opens a `view_outages` row for each rebuild of the run that the seed reaches through views, materialized views and ephemeral nodes; the view's next success closes it.
  A Python node whose mode is `replace` builds its table new on every run, so its run rebuilds the views below it, and its success opens their outages, by the same rule ("Views below a Python node that replaces its table" in `docs/arch/components/run-controller.md`).
- **Seed loads follow content.**
  The seed reconcile creates one promote-seed run for the dbt seeds of the live release whose `content_hash` differs from the version recorded in `node_materializations`.
  A rebaseline promotion records every seed of the release as loaded at the release's `content_hash` and `seed_columns_hash` first, so it starts none.
  It runs inside every promotion transaction that moved the pointer and every 60 seconds, both under the topology lock, so two passes never plan the same seed twice.

## `catalog`

| Category | Owned / used surface |
|---|---|
| Durable state | Neo4j only, every node carrying `tenant_id` (which leads every uniqueness constraint and index): `Node` nodes (+ `image_tag`, `content_hash`, `active`, `retired_at`, `code_version_promotion_seq` props; a node a release drops stays, retired, with its history), `DEPENDS_ON` edges among live nodes; the code-version graph — `NodeVersion` / `CodeUnit` / `CodeUnitVersion` nodes and their `CURRENT`, `USES_CODE` edges; the failure-precedent case base — `FailurePrecedent` / `ErrorSignature` / `Fix` / `PullRequest` nodes and their `HAS_SIGNATURE`, `PROPOSED`, `HAS_PR`, `EDITED` edges, plus `[:FAILED {release_id}]` from an existing `Node`; `RESOLVED_BY` — a shared relationship type with two target-label families, written independently: `(:FailurePrecedent)-[:RESOLVED_BY]->(:NodeVersion)` (own-timeline resolution) and `(:FailurePrecedent)-[:RESOLVED_BY {amended, project}]->(:Fix)` (merged-fix-PR provenance); the contract history — `ContractVersion` nodes (one per node and contract hash, immutable) and the `CONTRACT_PROMOTED` (one per promotion that changed a node's contract, numbered per node) and `CURRENT_CONTRACT` edges from `Node`, guarded by the node's `contract_promotion_seq` watermark; each tenant's `:Meta {key:'current_release'}` (live `release_id` + `promotion_seq`), `:Meta {key:'contracts-live'}` (the live contracts folder's watermark, settings fingerprint and lease) and `:Meta {key:'backup'}` (the backup lease and the write gate); `:ProcessedMessage` markers, one per message a consumer group processed. No Postgres |
| gRPC server methods owned | `catalog.v1.CatalogQuery` (`catalog/proto/catalog/v1/catalog.proto`): `GetNode`, `GetNodeLocation`, `GetNodeVersions`, `GetNodeVersionDiff`, `GetUpstreamChanges`, `GetCodeUnitVersions`, `GetPrecedents`, `GetNodeDataContract`, `ListNodeDataContractVersions`, `GetNodeDataContractDiff` (topology, code-version, contract and precedent reads under the request's tenant; no run reads); and `catalog.v1.FailedLogErasure` (`EraseTenant`, `ErasePrecedents`: failed-log erasure of failure precedents' failure lines and log addresses, called by `continuo erase`) |
| Redis consumes | `release.promoted:v1` (groups `catalog-release-topology`: topology swap, `catalog-release-versions`: code-version history, and `catalog-release-contracts`: contract history and the live contracts folder), `heal.triggered:v1` (group `catalog-heal-triggered-failure-precedents`, a `:FailurePrecedent` for each node not marked `unfixable`), `fix.pr_opened:v1` (group `catalog-fix-pr-opened-fixes`), `fix.pr_closed:v1` (group `catalog-fix-pr-closed-provenance`) |
| Redis produces | none of its own (no outbox) |
| S3 reads | `GetObject` — the topology artifact named by each `release.promoted:v1`'s `topology_uri` (`tenants/default/topologies/<release_id>/topology.json.gz`), checksum-verified and cached, on the topology and versions consumer groups; and the code-bundle document at `code-bundles/<release_id>/bundle.json`: named by each `release.promoted:v1`'s `code_bundle_uri` on the version-ingestion consumer group, and by each `heal.triggered:v1`'s `code_bundle_uri` on the case-base failure precedents consumer group, unless every node of the message is unfixable; and the contract bundle at `tenants/default/topologies/<release_id>/contracts.json.gz`, named by each `release.promoted:v1`'s `contract_bundle_uri` and verified against its `contract_bundle_sha256`, on the contracts consumer group |
| S3 owned | `tenants/<tenant>/backups/catalog/<UTC time>.jsonl.gz` — each tenant's graph backups: a streamed multipart upload per backup, listed and deleted by retention (the newest `catalog.backup.keep` are kept), read twice by a restore; `tenants/<tenant>/contracts/live/` — the live contracts folder (`<unique_id>.odcs.yaml` per live node that has a contract, a dbt model, seed or snapshot (an ephemeral model aside) or a Python node, and `_index.json`), rewritten after each promotion that changes it, for external catalogs to read |
| Background loops | the marker sweeper; the contract history sweeper (only while `catalog.contractHistory.retentionDays` is above 0); the live folder's start-up rewrite for a tenant whose publishing settings changed; the backup scheduler |
| Commands | `catalog-backup` (in the image): `take [--tenant]`, `list [--tenant]`, `restore <object key> --yes` |
| Outbound gRPC calls | none |

### Invariants

- **Postgres is awaited at startup.**
  Every Go component that keeps a Postgres database waits for it through `pkg/db.Connect` (250 ms → 10 s backoff, 5-minute budget, 5 s per attempt) instead of exiting on the first refused connection.
  A new pod's connections are refused for a second or two after it starts, until the NetworkPolicy in front of Postgres admits its IP, with Postgres itself up.
  A refused, dropped or unanswered connection and the replies `cannot_connect_now` and `too_many_connections` are retried; any other reply, such as a wrong password or an unknown database, fails at once.
  The health server and its startup gate come up first, so `/livez` answers throughout the wait and readiness stays false.
  `TestComponentMainsOpenPostgresThroughTheStartupWait` in `pkg/streams` fails a component `main.go` that calls `pkg/db.Open`, or that reaches `pkg/db.Connect` before `AddStartupGate`.
- **Redis is awaited at startup.**
  Every Go component waits for Redis through `pkg/redis.WaitForRedis` (1 s → 10 s backoff, 5-minute budget) instead of exiting on the first refused connection; a Redis error reply such as `WRONGPASS` fails at once.
  In `REDIS_ACL_MODE=perComponent` `pkg/redis.Connect` then runs the permission fence (see "Credential Convention").
  Its health server is already serving while it waits (`/livez` ok, readiness 503 until startup completes).
- **Neo4j is awaited at startup, then migrated.**
  `catalog` retries Neo4j connectivity failures with capped backoff (1 s → 10 s, within a 5-minute wall-clock budget) rather than exiting on the first failure; bad credentials or a cancelled context stop the wait at once.
  It then runs the startup migration (`InitSchema`: the tenant on every node, `:Table` relabelled `:Node`, the run history and `:TopologyRoot` deleted, the tenant-led constraints and indexes) before any consumer or the gRPC server starts; pods that migrate together retry the migration on the deadlocks they cause each other.
  The health server is already serving meanwhile (`/livez` ok, `/ready` 503 until startup completes).
- **A message's tenant comes from the message.**
  The envelope's `tenant_id` (`release.promoted:v1`, `heal.triggered:v1`) or the entry's `tenant_id` field (`fix.pr_opened:v1`, `fix.pr_closed:v1`); a message without one is dead-lettered as permanent.
  Every Cypher statement names `tenant_id: $tenant_id` in each label-qualified node pattern (`TestCypherCarriesTheTenant`).
- **Marker in the write transaction.**
  Each consumer group records the message it processed as a `:ProcessedMessage` marker in the Neo4j transaction that writes the message's data, and checks it first, so a redelivery is acknowledged without reading object storage.
- **Writes pass the backup gate.**
  Every write transaction first locks the tenant's `(:Meta {key:'backup'})` node; while a backup or a restore holds the lease there, the write returns `ErrWritesPaused` and the consumer backs off without a dead letter.
  A write that leaves its message unfinished (a non-final batch of the code versions) marks the message in flight on that node, and a backup waits until the message's last write, or at most two minutes after its last batch.
- **Topology swap on promotion.**
  `ReleasePromotedHandler` consumes
  `release.promoted:v1`, loads the topology artifact the event names
  (verified against its SHA-256) and calls
  `ReleasePromotionRepository.PromoteRelease`, which swaps the tenant's Neo4j
  topology only when the event's `promotion_seq` is greater than the live one
  recorded on the tenant's `:Meta`, so delivery order never decides which
  topology is live.
  A node the release drops is retired, never deleted.
  `image_tag` arrives already populated: `topology-controller` joins the
  per-project tags that `release.requested:v1` carries into the artifact, so
  there is no catalog-side `image_tag` rejection.
- **No run control.**
  catalog calls no `run-controller` RPC and takes no part in
  running a run; `run-controller` fails a run that stops making progress itself.
- **The ontology reaches catalog through the contract bundle and one setting.**
  catalog does not read `ONTOLOGY_ENABLED`.
  It records the ontology a promotion's
  contracts were resolved against (`ontology_version` on each `CONTRACT_PROMOTED`
  edge, from the bundle's `ontology` value) and, with `ONTOLOGY_BASE_URL` set,
  publishes each `continuo-ontology:` link of a contract as an absolute address in
  the live folder and in `GetNodeDataContract`.
  The stored contract and its hash keep
  the relative link, and an install that leaves the base URL empty keeps the live
  folder's settings fingerprint.

## `execution-controller`

| Category | Owned / used surface |
|---|---|
| Durable state | `deployments` (one production row per `(task_id, attempt)`, one row per release check leg's node, and one row per try of a schema Job (`schema_create`, `schema_drop`) or a dependents drop (`dependents_drop`); its `facts` column keeps what the worker's Progress and exit record say of each attempt and `last_report` the report last emitted for it), `admission_capacity`, `execution_outbox`, `message_processing`, `cancelled_runs` (the run fence, kept for the 30-day replay horizon), `validation_aggregates`, `worker_connections` (one row per worker: its lease, held by the execution-controller instance whose connection it holds, its takeovers, the last result of each of its checks and the maximum Job size it last told), `worker_check_requests` (a person's latest request, per worker, that it run its checks again), `worker_removals` (the deny list of removed workers), `worker_disconnects` (each worker's ended connections, by reason), `worker_refusals` (each worker's refused attempts, by rule), `worker_intents` (the Run, Stop and Claim intents of a worker's attempts and the StopRun intents of a cancelled run's attempts on a worker, numbered when sent; a Run keeps in `files` where each file its recipe names is kept, which the worker never receives) and `worker_offline_spells` (each worker's spells without a working connection, per histogram bucket); in Redis, the live buffer of the running attempts' output (`continuo:attempt-output:{<attempt>}` and its hash `…:held`: an attempt's latest 2 MiB, for an hour after its last piece) and their live numbers (the hash `…:numbers`: the newest ones of an attempt, for an hour after the last) |
| gRPC server methods owned | `worker.v1.WorkerConnection` on the worker port (`Register`, `Attempts`, `Deliver`: continuo's copy of a failed attempt's log, an output of an attempt's Job, or a log a `ReadLog` asked for, `Fetch`: an input of an attempt's Job, `Output`: what a running container of an attempt prints, `Numbers`: the live numbers of a running attempt), with mutual TLS; `execution.v1.WorkerQuery` on the internal port (`ListWorkers`, `RunWorkerChecks`, `WatchOutput`, `ListLiveNumbers` and `ReadLog`, read by `ui`); `execution.v1.FailedLogErasure` on the internal port (`EraseTenant`, `EraseAttempts`, `ErasePrecedents`: failed-log erasure, called by `continuo erase`); `execution.v1.StoredFileQuery` on the internal port (`ReadStoredFile`: a file continuo stores, opened with its tenant's key when it is sealed, read by `ui`) |
| Redis consumes | `task.dispatch:v1`, `run.cancelled:v1` (group `execution-controller-run-cancelled`: fence the run and stop its attempts), `validation.requested:v1`, `validation.result:v1` (kind=complete, for candidate schema teardown), `seed.build.requested:v1`, `compile.requested:v1`, `table.check.requested:v1` (group `execution-controller-table-check-requested`: one `table_check` row per project, whose Job asks with that project's `warehouse` login which of its tables production holds), `release_check.finished:v1`, `release.promoted:v1`, `release.rejected:v1` |
| Redis produces | `task.status.updated:v1` (`queued` when the dispatch handler accepts an attempt, `running` when the worker reports its main container started, each of the two again when the worker tells something new of the attempt, `succeeded`/`failed` with the failure's class and reason once the attempt ended or at once for an attempt that cannot run, `stopped` for an attempt of a fenced run that did not succeed first, and the latest report again for each repeated dispatch and each cancel that names the attempt), `validation.result:v1` (unified validation leg: `kind=node` per-node projections as each node settles, each with the node's release check warnings, then a trailing `kind=complete` per-release decision with every node's result), `seed.build.completed:v1`, `compile.completed:v1`, `table.check.completed:v1` (each project's answer, which of its tables production holds), `worker.max_job_size.told:v1` (the maximum Job size a worker told, at each connection and at each change) |
| External DB writes | None directly. Candidate-schema create/drop run as schema Jobs and the dependents drop, each a try the worker runs from a recipe execution-controller writes, so execution-controller holds no warehouse connection. The Job pods of its recipes receive the warehouse connection through the secret role their recipe names (`warehouse`, or `warehouse_verify` for a fix's code), which the worker maps to the operator-owned Secret of the recipe's project; team dbt profiles read the Secret's engine-native keys. A `python-api` production pod also names the `api_secret` role with the `continuo-api-*` Secret of the task's `secret_ref`, before its login, which the worker attaches when the project's mapping lists it; validation pods never do. These Secrets are operator-owned and live in the namespace the worker runs its Jobs in (its `K8S_NAMESPACE`); execution-controller only names the roles in the recipe, and the worker the Secrets in the Job, and neither reads them. |
| S3 | every object below sits in a tenant's sealed folder and is sealed with the tenant's key as it is written, through the sealed store (`pkg/objectstore/sealed.Store`); write — continuo's copy of each failed attempt's log, its long runs of printed rows cut, and its structured result to `tenants/<tenant>/logs/task-executions/` and `tenants/<tenant>/run-results/task-executions/`; write — for the worker's `Deliver` of an output, the place its Run intent keeps for it: a compile leg's manifest, each node's compiled code beside it (`tenants/<tenant>/projects/<project>/<release_id>/compiled/<unique_id>.sql`, `.py` for a Python model, one object per member of the archive continuo-dbt writes in the compile Job's `compile` container), its compile extras (`tenants/<tenant>/projects/<project>/<release_id>/compile-extras.json`, which the compile Job's `compile-extras` container writes with the team image's `python3`, stored with no stamp), each seed's check file (`tenants/<tenant>/seed-checks/<release_id>/<project>/<seed unique_id>.json`: its CSV text, delimiter and declared column types, one object per member of the seed checks archive the same container writes, stored with no stamp) and parse-cache artifacts, each other output with the stamp the worker made of it as its metadata `continuo-stamp`; read — for the worker's `Fetch`, the input a Run intent places (a dbt task's prod-context parse cache, a seed build's candidate-context parse cache, a fix's overlay, a validation's node file: a dbt node's compiled SQL, a seed's check file or a python node's spec), its size, entity tag and stamp first; delete — at a release check's teardown, every seed check file of the release (`tenants/<tenant>/seed-checks/<release_id>/`), before the drop of its candidate schema |
| Kubernetes API | none: execution-controller holds no Kubernetes client, its module requires no Kubernetes package (`TestExecutionControllerRequiresNoKubernetesModule` in `pkg/deploycheck`), and the chart gives it no Role and mounts its pod no token; the worker creates, follows and deletes every Job (see `components/execution-controller.md`, "The worker's attempts") |
| Outbound gRPC calls | none |

### Invariants

- **Each attempt is accepted once.**
  `TaskDispatchHandler` keys every dispatch by `(task_id, attempt)` (`uq_deployments_task_attempt`): a new attempt `run-controller` still knows as `dispatched` becomes a `pending` row with its `queued` report, a repeated dispatch is answered with the stored last report, a dispatch older than an attempt held creates nothing, a dispatch that cannot run is recorded failed (`invalid`), and an acknowledged attempt it holds no row of is claimed from the tenant's worker: its row is rebuilt waiting for the worker and a Claim written in the same transaction, and it is reported `infra` / `attempt_lost` when the worker holds nothing of it, or at once when the tenant has no worker.
  `model.DecideDispatch` decides from the held row, a later attempt's row, the command's problem, the dbt-commands configuration's refusal and `run-controller`'s known status, first match wins: `ResendReport`, `IgnoreOlder`, `RefuseInvalid`, `CreateAttempt`, `ClaimFromWorker`.
  A full refresh that the dbt-commands block refuses is recorded failed only when `run-controller` knows the attempt as `dispatched`: with no row, no Run of it was written, so no Job of it exists; an acknowledged one is claimed from the worker like any other.
  A dispatch of a fenced run with no row of its attempt, nor of a later one, writes no Run: it is stored `stopped` at once, unless `run-controller` knows it as queued or running and its tenant has a worker, which is then asked in a StopRun to stop it.
  It writes only `deployments`, `worker_intents` and `execution_outbox`, and reads nothing from Kubernetes.
- **execution-controller never retries a task.**
  A failed attempt is reported with its failure class and reason; `run-controller` decides whether the task runs again and dispatches the next attempt itself.
  The dispatcher's repeated tries create one attempt's Job, never a second run of it.
- **Concurrency is capped by Job capacity held in Postgres.**
  `deployer.Dispatcher` reserves capacity in one claim transaction that locks the `admission_capacity` row (scope `global`), within `MAX_CONCURRENT_JOBS` for the install and each tenant's own Job capacity, serving the tenants in turn; "Deploy dispatcher (claim, then launch)" in `components/execution-controller.md` gives the counts, the limits and the order.
  The count does not depend on listing Jobs, so it holds across every replica.
  `MAX_CONCURRENT_JOBS` and `TENANT_JOB_SHARES` are the shared ConfigMap keys fed by `execution.maxConcurrentJobs` and `execution.tenantJobShares`.
  A dependents drop is handed to the worker in the transaction that decides it, not claimed, and holds Job capacity while it runs, in the place of its seed load, whose Job has ended; a schema Job's try, its first one included, waits `pending` and is claimed like any row.
  Rows beyond the cap remain `pending` until capacity is freed.
  Each reserved row is launched in its own transaction (handed to the tenant's worker with its Run intent, row `starting`); the worker's Progress moves it to `running` when the Job's main container starts, and its exit record, stored in one transaction once no pod of the attempt can run, records the outcome and releases its capacity; the `admission_reconciler` worker returns reservations a crashed launcher left behind.
  See `docs/arch/components/execution-controller.md`, "Deployment state machine".
- **Validation rows start `gated`, `blocked` or `pending`.**
  Each per-node `deployments` row written by `ValidationRequestedHandler` for a request that names a candidate schema starts `gated`, held until the schema Job has created the schema; it then queues `pending` (no in-set upstreams) or `blocked` (has in-set upstreams — intra- or cross-project — that are not yet `ok`), as a row of a request that names no candidate schema starts.
  The dispatcher only claims `pending` rows.
- **Topological unblock/skip on node completion.**
  When a validation node settles (by its exit record, `workerreports.Service.settleLeg`, or by a settle that ends it without one), `outcomes.Recorder.Record` runs in the same transaction: this transitions `blocked` downstreams whose every in-set upstream is now `ok` to `pending` (ready for dispatch); on a node failure it marks transitively `blocked` downstreams `skipped` (terminal non-`ok`).
  `blocked` is non-terminal; `skipped` fails the release.
- **A Job that cannot be created fails its attempt.**
  A tenant with no registered worker has the launch tried again with the growing wait, and the attempt fails `infra` / `create_failed` once its tries are spent; a dispatch the recipe builder refuses for good fails `invalid` / `malformed_dispatch` at once, before any recipe.
  The worker answers a Run it created no Job for with its exit record: a Job name that is another task's or attempt's (a Job of it exists, or the worker still holds it) fails the attempt `invalid` / `job_name_collision`, a Job Kubernetes refused on three tries `infra` / `create_failed`, and a recipe it cannot follow `invalid` / `recipe_refused`.
  The dispatch handler records an attempt of a node type no Job runs (a node type the vocabulary does not declare, or `unknown-external`) as failed `invalid` / `invalid_node_type` at once (`model.DispatchProblem`), so it never reaches the dispatcher.
  The failed attempt is reported with its class and reason, its deployment ends `failed`, and `run-controller` decides by the class whether the task runs again.
- **Uniform outbox publisher.**
  `OutboxPublisher` renders each row (a report under the shared event envelope) and XADDs it.
  It has no `TerminalFailureHook` and carries no Job-creation or Job-observation logic.
  All failure signalling is performed upstream by the dispatch handler, the dispatcher or the handling of the worker's reports.
- **Candidate schema is created by a schema Job, behind a gate.**
  The `validation.requested:v1` and `seed.build.requested:v1` handlers write the leg's rows `gated` and, in the same transaction, the first try of the schema Job that creates the candidate schema (`workerjobs.Service.CreateSchema`: an `ensure_schema` recipe of the validation image, with the releasing project's `warehouse` role), which waits for the dispatcher's claim like any row; no transaction waits for it, and the engine adapter owns idempotency (the postgres adapter takes a session advisory lock and tolerates a duplicate schema).
  The schema must be created explicitly because node validation is materialized by the engine directly — dbt runs only for seeds — so a nodes-only release never invokes dbt to create it.
  The `table.check.requested:v1` handler writes its rows `pending` and no schema Job: a table check only reads the warehouse's catalog, so it needs no candidate schema.
  The try's exit record opens the gate; a failed try is followed by the next, three tries 5 and 10 seconds apart, and when the third fails, or the worker refused a try's recipe (which no later try passes), or a try's Job got no machine within the machine timeout or was killed at its memory limit, every row of the leg ends `skipped` and the leg's result carries `candidate_schema_not_created: true` (and `recipe_refused: true` for the refusal, `job_out_of_memory: true` for the kill) and the try's message, for the kill the worker's sentence alone, as `error_detail`, which release-controller rejects as `candidate_schema_not_created`, or `recipe_refused` for the refusal and `job_out_of_memory` for the kill (none healable).
- **Candidate schema teardown.**
  A dedicated consumer on `validation.result:v1` (group `execution-controller-validation-result-teardown`) reacts to the `kind=complete` message, and the consumers of `release_check.finished:v1`, `release.promoted:v1` and `release.rejected:v1` back it up: each writes the first try of the schema Job that drops the shared `_candidate_<release>` schema regardless of pass/fail outcome (`workerjobs.Service.DropSchema`), handed to the worker of the tenant whose rows used it, unless a drop of it is already under way (checked under the schema's advisory lock, so two teardowns at once write one drop).
  A failed drop is tried again, six tries from a minute apart, each wait twice the last, and then logged, at once when the worker refused its recipe or its Job got no machine within the machine timeout; a teardown message whose drop cannot be written is delivered again.
  Each teardown first deletes the release's seed check files (`tenants/<tenant>/seed-checks/<release>/`, `ports.SeedCheckFiles`), which hold seed rows and live only while the check runs; a delete that fails returns the message, which is delivered again.
- **Every candidate table is empty.**
  A release check's seed build runs the team's seed command through `continuo-dbt` with the install engine's empty seed load (`--empty-seed=<engine>`), so dbt creates each seed's candidate table with production's types and no row, and the seed's check in the validation leg (`VALIDATION_OP=check_seed`) confirms the table holds no row and checks each value of the seed's CSV against its column's type (none for a seed too large to copy, whose check file holds only its header).
- **The worker's reports produce the running and terminal reports of its attempts.**
  An attempt on the worker is reported `queued` again on `task.status.updated:v1` when the worker's Progress says its Job was created or its pod got a machine, `running` when it says its main container started, each again when a later Progress tells something new, such as when the node's code started, and `succeeded`/`failed`/`stopped` when its exit record is stored (`workerreports.Service`), or when a settle ends it without one (a Job the worker's snapshot leaves out, an unanswered Run, a stop of a worker that stays offline); the dispatch handler, the fence and the dispatcher report `failed` or `stopped` only for an attempt that never got a Job.
- **A fenced run starts no work.**
  The `run.cancelled:v1` handler inserts the run into `cancelled_runs` under the run's exclusive advisory hold, which every dispatch that may store an attempt of the run takes shared before it reads the fence.
  The dispatch, the claim and the launch (under its row lock) each read the fence, so no attempt of a cancelled run gets a Job.
  The cancel ends a pending or reserved row `stopped` at once, since no Run of it was written; it withdraws an attempt's unsent Run, or names the attempt in the one StopRun it writes for its worker, which deletes the run's Jobs; and a started row no worker holds moves to `terminating`, which the pass that claims such rows answers with a Claim and a Stop for the tenant's worker.
  Each attempt on a worker is reported `stopped` only once the worker's exit record says no pod of it can run again, or once its offline worker can run none, and each stopped attempt is counted in `continuo_attempts_stopped_total`.
- **A seed load checks the warehouse before it drops.**
  A dispatch or seed-build entry that carries a `dependents_check` gets a `dependents-check` init container (the validation image, `VALIDATION_OP=dependents_check`, the `warehouse` role) that runs last before dbt.
  In `check` mode its stop fails the pod before dbt runs, as `invalid` / `unowned_dependents` or `engine_mismatch`, or `infra` / `warehouse_unreachable`; in `report` mode (every seed-build leg) the runner, continuo-python-runtime 0.17.0 or later, exits 0 by itself and never stops the load; only a crash below it fails the container.
  A late-binding load the worker ran that succeeded, whose operator acknowledged objects, has those objects dropped by a dependents drop (`app=continuo-dependents-drop`, `VALIDATION_OP=drop_dependents`), a try written in the transaction that stores the load's exit record and handed to the same worker, as Postgres's cascade drops them inside the load; the load's report waits for the drop's answer, 55 seconds at most, and what it did to each object rides on the final report as the findings' `drops` and never fails the attempt.
  On the worker the findings travel in the exit record, on the `dependents-check` init container's end.
  A `full_refresh` whose governing dbt-commands block lacks the command is recorded failed (`seed_full_refresh_undefined`, `full_refresh_undefined`) before any Job is made.
- **An operator's full refresh can override a seed's `+full_refresh: false`.**
  A dispatch that carries `overrides_full_refresh_setting` (only a `dbt-seed`'s with a `dependents_check`; any other dispatch with the mark fails `invalid` / `malformed_dispatch` before any Job) runs the team's ordinary `seed` command through `continuo-dbt`, continuo's own program, which the pod's `mask-setup` init container copies from continuo's `continuo-dbt` image beside `mask`, as the team container's one plain command, under `mask`: it copies the project into the `/work` emptyDir, adds continuo's `should_full_refresh` macro for the seed's relation, runs the load and checks that dbt's run results report `CREATE` for the seed.
  The mark is kept in `deployments.job_params`.
  A refusing step names `seed_full_refresh_macro_conflict` or `seed_full_refresh_kept_table` on the container's termination message, which execution-controller takes as the attempt's `invalid` failure reason, from the container's end in the worker's exit record.
  No chart value, warehouse grant or change to the team's image is needed.
- **Every Job has a deadline.**
  The pod of each task and release-leg Job carries `activeDeadlineSeconds` = the start timeout + its container's time (the dispatch's `timeout_seconds` for a task, `TASK_TIMEOUT_SECONDS` for a leg), which Kubernetes counts from the moment the pod has a machine; an attempt past it ends `timeout` / `deadline_exceeded`.
  The Job carries that plus the machine timeout, so no Job outlives it.
- **A wait for a machine has its own limit.**
  A Job may wait `JOB_MACHINE_TIMEOUT_SECONDS` (the chart's `execution.machineTimeoutMinutes`, default 60 minutes, which the recipe carries) until its pod has a machine; past it the worker deletes the Job, and the attempt ends `timeout` / `machine_timeout` with Kubernetes' own reason.
  The wait takes nothing from the time a pod has to start and to run.
- **An attempt ends only when its pods are gone.**
  The worker sends an attempt's exit record only once no pod of its Job can run again, and execution-controller decides the attempt from that record alone.
  A pod that cannot start (an image it cannot pull, a missing Secret or ConfigMap, a container the runtime cannot create) or has started no container within the start timeout after it got its machine (`JOB_START_TIMEOUT_SECONDS`, the chart's `execution.startTimeoutMinutes`, default 15 minutes, which the recipe carries) has its Job deleted by the worker, and its row holds its Job capacity until the record is stored, so a task's next attempt never runs beside the pod it replaces.
  An accepted attempt that the worker's snapshot does not list lost its Job and fails `infra` / `job_missing`.
- **The attempts an earlier execution-controller started are handed to the worker.**
  Every 30 seconds (`earlier_attempts_claimer`, `workerreports.Service.ClaimEarlierAttempts`) each started row (`starting`, `running` or `terminating`, of any mode) that no worker holds is claimed, in a transaction of its own, from its tenant's worker: the row is assigned to the worker with the claim's moment as its start-by time (`Deployment.ClaimOnWorker`), a Claim names the Job the worker may adopt (`model.AdoptableJobOf`), and a `terminating` row gets a Stop after it; a tenant with no worker leaves the row for a later pass.
- **Run commands parse like the compile.**
  execution-controller refuses to start when a node operation's argv in its dbt commands file parses the project with other `--vars`, `--target`, `--profile`, `--profiles-dir` or `--project-dir` values than the `compile` command (`--profiles-dir /project` and `--project-dir /project` count as absent), since every fingerprint is read from the manifest the compile writes.
- **Startup refuses an unmigrated schema.**
  execution-controller exits at startup while the execution database lacks a column its code reads (`deployments.facts`, `deployments.attempt`, `deployments.last_report`, `deployments.run_id`, `deployments.tenant_id`, `deployments.worker_id`, `start_by`, `exit_ending` and `exit_digest`, `cancelled_runs.run_id`, `worker_connections.epoch`, `takeovers`, `version`, `clock_offset_seconds`, `renewed_at`, `last_intent`, `job_capacity`, `checks`, `max_job_sizes` and `protocol_version`, `worker_check_requests.requested_at`, `worker_removals.worker_id`, `worker_disconnects.reason`, `worker_refusals.rule`, `worker_offline_spells.upper_bound`, `worker_intents.number` and `files`), before it waits for Redis, opens the object store or starts a consumer (`TestStartupChecksTheExecutionSchemaFirst`).

## `topology-controller`

| Category | Owned / used surface |
|---|---|
| Durable state | none (S3 objects at `tenants/<tenant>/candidate-sql/<release_id>/candidate_<unique_id>.json` (python validation specs), `code-bundles/<release_id>/bundle.json`, `tenants/default/topologies/<release_id>/topology.json.gz` and `tenants/default/topologies/<release_id>/contracts.json.gz` are written but not owned; retention is managed by release-controller prune, backstopped for `tenants/<tenant>/candidate-sql/` and `code-bundles/` by a 30-day S3 lifecycle rule on each prefix) |
| gRPC server methods owned | none |
| S3 reads | `download_file` of each `manifest.json`, `odcs-bundle.json` or `ontology.yaml` named in `manifest_keys`, and of the `compile-extras.json` beside each dbt manifest (`tenants/<tenant>/projects/<project>/<release_id>/`, each opened with the tenant's key right after its download, one that does not open failing the release `internal`; written by execution-controller's compile leg, and for the local and e2e baseline by the `dbt/dbt_upload` uploader, which runs the same `compile_extras.py`; topology-controller is its only reader; a 404 or 403 means no extras, any other error leaves the message unacknowledged); `GetObject` of the release's contract bundle key before it writes it, and again after a conditional put the store refused (write once) |
| Redis consumes | `release.requested:v1` (per-entry `kind` selects the parser — dbt manifest or Python bundle — for that `manifest_keys` entry, an `ontology` entry being read as the install's company ontology instead of parsed; absent defaults to dbt; `image_tags` maps each project to the image tag joined onto its nodes) |
| Redis produces | `release.parsed:v1` (no node list: `topology_uri` and `topology_sha256` — `s3://` reference to the release's topology artifact and the SHA-256 of its stored bytes —, `node_count`, and `code_bundle_uri` — `s3://` reference to the release's code-bundle contract document, empty string for an empty-manifest release; `contract_bundle_uri` and `contract_bundle_sha256` — the release's contract bundle, which holds every dbt and Python contract; a failure carries `failure_kind`, `detail`, `failed_nodes`; both outcomes carry `continuo_contracts`, `parse_ms` and `contracts_ms`, and `ok` carries `contracts_by_family`) |
| S3 writes | `PutObject` to `tenants/<tenant>/candidate-sql/<release_id>/candidate_<unique_id>.json` per python node, sealed with the tenant's key, its validation spec (`PythonSpecBuilder`: `{reads, output_columns, config[, csv_source]}`, the reads exactly as the contract writes them); a dbt node gets no candidate object (its validation reads the compiled SQL its project's compile Job stored), and an `unknown-external` node has no candidate object and no code-bundle entry, and appears only in the topology artifact; `PutObject` to `code-bundles/<release_id>/bundle.json` once per release; `PutObject` with `If-None-Match: *` to `tenants/default/topologies/<release_id>/contracts.json.gz` once per release that parses ok, only when no object is there (a `412 PreconditionFailed` or `409 ConditionalRequestConflict` answer means another writer's object is there or is being written: it reads that object and publishes its SHA-256, putting again after a short wait while the object is not readable yet, five puts at most); `PutObject` to `tenants/default/topologies/<release_id>/topology.json.gz` once per release; an upload connection error or 5xx pauses the consumer and retries, any other upload failure is fatal and publishes `status=failed, failure_kind=internal` on `release.parsed:v1` |
| Outbound gRPC calls | none |

## `release-controller`

| Category | Owned / used surface |
|---|---|
| Durable state | Postgres `release_checks` (one row per release check of either kind, `check_kind` ∈ `candidate`\|`fix` — shared non-terminal statuses `received`, `compiling`, `parsing`, `checking_tables`, `seed_building`, `validating`, then a kind-specific terminal: `promoted`\|`rejected`\|`superseded` for a candidate, `passed`\|`failed` for a fix's — `manifest_kind` (`dbt`/`python`/`ontology`; a stored check may hold `python`), `changed_project`, assembled per-project `image_tags`, the candidate topology reference (`candidate_topology_uri`, `candidate_topology_sha256`, `candidate_node_count`; the nodes live in the S3 topology artifact), the check-level `code_bundle_uri` set from the parse result, the contract bundle reference (`candidate_contract_bundle_uri`, `candidate_contract_bundle_sha256`) and `continuo_contracts` set from it, the parse timings (`parse_ms`, `contracts_ms`, `contracts_by_family`, nullable), `missing_production_tables` (the nodes the table check found production lacks, `text[]`, `NULL` until a table check answered), validation results, each with the node's release check warnings, transitions, `notices` (the check's seed reload notices, JSONB, `[]` on a fix's release check and on a rebaseline release); candidate-only `repo` + `commit_sha` + `bootstrap` + `rebaseline` (only with `bootstrap`, a CHECK constraint) + `rejection_payload`; `round` (a candidate's round, or the round of the try a fix's release check verifies); fix-only `verifies_release_id` + `try` + `source_overlay_uri`), `promotion_sequence` (single-row counter handing out one strictly increasing `promotion_seq` per promotion or announcement), `live_release` (the live release, one row: promoted `release_id`, the reference to its topology artifact — `topology_uri`, `topology_sha256`, `node_count` — and `promotion_seq`), `production_pointers` (one row per project, its production pointer: live `manifest_s3_key` + `manifest_kind` + `image_tag` + `release_id`), `message_processing`, `release_controller_outbox` |
| HTTP server (cluster-internal, no authentication; callers are `ui` and `agent-remediation`) | `POST /releases` (single-project candidate; requires `repo` + `commit_sha`; optional `kind` (`dbt`/`python`/`ontology`, default `dbt`, `python` refused 400, `ontology` refused 400 while `ONTOLOGY_ENABLED` is false and 409 in the two ontology conflicts), `bootstrap` and `rebaseline` (only with `bootstrap`); `source_overlay_uri`/`verifies_release_id` refused, 400 — those belong to `POST /release-checks`), `GET /releases` (candidates only), `GET /releases/{id}` (candidates only; returns `repo` + `commit_sha`, `continuo_contracts`, the contract bundle reference and, when the check holds them, `parse_ms`, `contracts_ms` and `contracts_by_family`), `POST /release-checks`, `GET /release-checks/{id}`, `GET /release-checks?verifies=`, `GET /release-queue`, `GET /live-release`, `GET /healthz` |
| gRPC server methods owned | `release.v1.ReleaseQuery` (`release-controller/proto/release/v1/release.proto`, port 50056, `RELEASE_CONTROLLER_GRPC_PORT`): `GetReleaseNotices` and `GetReleaseWarnings`, read-only, the seed reload notices and the release check warnings of a candidate release; called only by the `continuo` CLI (and agent-chat through it); the chart's NetworkPolicy admits agent-chat alone to the port; and `release.v1.FailedLogErasure` on the same port (`EraseTenant`, `ErasePrecedents`: failed-log erasure of the release checks' failure text, called by `continuo erase`) |
| Redis consumes | `compile.completed:v1`, `release.parsed:v1`, `table.check.completed:v1` (group `release-controller-table-check-completed`: the tables production lacks, which fix the plan), `seed.build.completed:v1` (with each seed's dependents check findings, applied to its notice), `validation.result:v1`, `worker.max_job_size.told:v1` (group `release-controller-worker-max-job-size-told`: the maximum Job size of a tenant, which a release's nodes are compared with) |
| Redis produces | `release.requested:v1` (with `image_tags`), `table.check.requested:v1` (per project that owns a table the check may build from its production shape, the tables its own login is asked about), `validation.requested:v1` (per node: `candidate_artifact_uri`, a dbt model/snapshot/test's compiled SQL key `tenants/<tenant>/projects/<project>/<manifest_release_id>/compiled/<manifest_unique_id>.sql` (`handlers.CompiledCodeKey`) or a python node's spec key derived from release id, unique id and node type; and `candidate_tables`, the `[schema, relation]` pairs of its upstream tables built in the candidate schema (`release.NodesByID.CandidateTables`)), `release.promoted:v1` (a reference to the topology artifact — `topology_uri`, `topology_sha256` — with `promotion_seq`, `changed_node_ids`, `code_bundle_uri`, the contract bundle reference (`contract_bundle_uri`, `contract_bundle_sha256`) and `bootstrap`; emitted by a candidate's promotion and by an announcement that moves no release, never by a fix's release check), `release.rejected:v1` (candidate-only — the failure of a fix's release check never rides this stream; on `validation_failed` also includes top-level `repo` + `commit_sha` and, per node, `candidate_artifact_uri` plus the candidate topology's `node_type`, `file_path`, and `project`), `release_check.finished:v1` (either kind, every terminal outcome: `check_id`, `check_kind`, `outcome`, `project`, `candidate_schema`, `verifies_release_id`, `round`, `try`) |
| S3 reads | `GetObject` of a run's or of the live release's topology artifact (`tenants/default/topologies/<release_id>/topology.json.gz`), checksum-verified and cached |
| S3 writes | `DeleteObjects` — prune-time delete of `tenants/<tenant>/candidate-sql/<release_id>/` (python validation specs) and `code-bundles/<release_id>/` prefixes per pruned release, both soft-fail and both backstopped by a 30-day S3 lifecycle rule on the respective prefix; prune-time delete of the topology artifact and the contract bundle of every run that was never promoted; `PutObject` of a topology artifact for the `announce-topology` command |
| Outbound gRPC calls | none |

### Invariants

- **Release state is owned here, access control is not.**
  `release-controller` owns the lifecycle of every release check, a candidate release's and a fix's, the live release and the production pointers.
  Its HTTP API authenticates no one: it is reachable only inside the cluster (by `ui` and `agent-remediation`), and an external submission is authenticated and authorized by `ui` before it is forwarded.
  Input it rejects as invalid answers 400, a run-kind conflict 409, and a storage failure 500 with a generic body.
- **One project per release.**
  `POST /releases` accepts `{project, release_id, image_tag, repo, commit_sha, kind?, bootstrap?}` — a delta for a single project, dbt, python or ontology (the kind `python` is refused with 400).
  `repo` (GitHub owner/name) and `commit_sha` (full SHA) are required provenance fields captured at receipt, stored as NOT NULL immutable columns, and returned on `GET /releases/{id}`.
  The full per-project manifest set and image-tag map are assembled later, at activation, never at receipt.
- **A fix's release check never promotes.**
  A release check posted to `POST /release-checks` carries a fix proposed by agent-remediation that no human has approved.
  It passes through the same release check (compile, parse, candidate schema, validation) as a candidate release and then stops at a terminal `passed`/`failed` verdict, so it never writes the live release, never upserts the production pointers, and never emits `release.promoted:v1` or `release.rejected:v1`.
  The `releasecheck.Check` aggregate enforces both halves: `Promote` refuses a non-candidate, and `Pass` refuses a check that is not a fix's, so neither kind can reach the other's terminal status.
- **Assembly reads the production pointers.**
  When a release transitions to `Parsing`, the queue advance combines the changed project's new canonical manifest key with every other project's production pointer.
  Reading at activation (not receipt) reflects any promotion an earlier-queued release made meanwhile.
- **An unknown-external node is never validated.**
  A node of type `unknown-external` (a table that nodes read and no node builds) is never changed, never in a validation or seed-build set, never an ancestor or a seed of one, and never a claimant of the duplicate-table check: nothing builds it, so there is nothing to validate, build from production or collide.
- **A failed build from production is no code failure.**
  A validation node that the release did not build from its own code is built empty from its production table, its production shape (`build_from_prod`), a dormant node included, unless the table check found that production has no table for it: then it is built from its own unchanged code (`ValidationPlan.Missing`).
  When every failed node is built from production or is such a table production lacks, the release is rejected `upstream_build_from_prod_failed`, which is not healable, naming those nodes and asking the operator to run them and release again.
  When a node built from the release's code failed too, the reason stays `validation_failed`, those upstreams leave `failing_nodes`, and the detail also names them.
  Every `per_node[]` entry of a validation rejection carries its `validation_op`, so remediation never tries to fix a build from production.
- **An install has one ontology project.**
  A release of the kind `ontology` is accepted only while `ONTOLOGY_ENABLED` is `true`, for one project at a time: a second project is refused 409 while another has the kind in its production pointer or in a candidate release check that has not ended, and a project never changes between the kind `ontology` and a node kind (409 at intake, and `rejected` `invalid_artifact` with the same text when the queue advance meets a release check whose kind is on the other side of its project's production pointer).
  A fix's release check cannot have the kind (400).
  The kind has no compile leg and no node, so its release takes the nothing-to-validate path, and its production pointer is in the manifest set of every other release.
  See `components/release-controller.md`, "The ontology kind".
- **Promotion refreshes the pointer.**
  Every promotion path (validation-passed, bootstrap, empty-diff) upserts the changed project's production pointer (canonical key + image tag + release id) in the same transaction that updates the live release.
- **A notice predicts, the run decides.**
  Each candidate release stores one seed reload notice per changed seed whose load creates its table again or is refused, built with `pkg/seedreload` from the warehouse family `WAREHOUSE_ENGINE` names (release-controller refuses to start on an engine with no family) against production's topology, and updated with what the seed-build leg's report-mode dependents check found.
  A fix's release check and a rebaseline release get none.
  The seed rules never reject a release; the dependents check of the run that loads the seed decides.
- **Activation requires full coverage.**
  A release does not activate while any project of the live release lacks a production pointer (and is not the changed project); it stays queued until the pointers are seeded.
  This prevents a live release whose projects have no production pointers from assembling a partial topology and retiring the unpointered projects on promotion.
  An `unknown-external` node of the live release belongs to no project, so the check skips it.

## `agent-remediation`

| Category | Owned / used surface |
|---|---|
| Durable state | Postgres `continuo_agent_remediation`: `fix` (one row per try of a release's round, plus the round's hand-over row, try 0, unique on `(release_id, round, try)`, with `remediation_id`, the owning remediation's id (NULL on a row no remediation owns), and `approvers`, the owner of each node the try settled, empty on a row no remediation owns), `fix_pull_request`, `agent_remediation_outbox`, `message_processing`, and the runner's four tables: `remediation` (one per tenant, release and round: `running`, `done`, `system_failure`, with the worker's lease and a count of its own failures in a row), `remediation_try` (`drafting`, `checking`, `verifying`, `passed`, `failed`), `remediation_cluster` (`gathering`, `proposing`, `preflight`, `checked`, `handed_over`, `fell_back`) and `remediation_step`, the journal of each step run (`running`, `waiting`, `done`, `failed`). The runner's tables are written only by `agent-remediation`; the retention sweeper deletes a finished remediation after the longer of `RETENTION_DAYS` and the 30-day replay horizon. |
| gRPC server methods owned | `RemediationFixes` (port 50054), the fix and pull-request lifecycle read and driven by `ui`; and `remediation.v1.FailedLogErasure` on the same port (`EraseTenant`, `ErasePrecedents`: failed-log erasure of the fixes' failure lines and hand-over messages and of ended rounds of fixing a rejected release, called by `continuo erase`) |
| Redis consumes | `heal.triggered:v1` (group `agent-remediation-heal-triggered`): one `remediation` recorded per message under the envelope's tenant, unfixable nodes included, or the `system_failure` one a redrive answers resumed |
| Redis produces | `fix.proposed:v1`, `remediation.handed_over:v1`, `fix.pr_opened:v1`, `fix.pr_closed:v1`, and, for a remediation ended as a system failure, the dead letter of its trigger on `consumer.dead_letter:v1`, all through its outbox |
| Outbound calls | `catalog` gRPC reads (`GetNodeDataContract` among them, a python node's current contract), `release-controller` HTTP (the release checks of fixes, and a rejected release's image tag and contract bundle reference), GitHub read-only GETs, the LLM provider, S3 (code bundle and dbt logs read; a python fix's image package list read from the release's contract bundle, or the project's `odcs-bundle.json` for a release with none; fix artifacts and a python fix's packed `odcs-bundle.json` written); the `continuo-runtime` CLI (`continuo-python-runtime` 0.20.0, in the image) packs a python fix; see `components/agent-remediation.md` |
| Configuration files it reads | the project-to-repository map (`PROJECT_REPO_MAP_PATH`, mounted at `/etc/continuo/project_repos.yaml`) and the folder of an install's own remediation flow, type and fixture files (`AGENT_REMEDIATION_FILES_DIR`, default `/etc/continuo-remediation-files`), both read at startup only. The Helm chart renders the map, from the `projectRepos` values alone (`projects: {}` while they are empty), into the ConfigMap `<fullname>-project-repos` and the files from `agentRemediation.files` into `<fullname>-agent-remediation-files`, each mounted read-only through its own volume of agent-remediation's `components` entry and each digested into the pod template (`checksum/project-repos`, `checksum/agent-remediation-files`) while its volume names no ConfigMap of the operator's own, so a changed file rolls agent-remediation alone. An empty-named `remediation-files` volume mounts the files' ConfigMap only while it is mounted at the folder `AGENT_REMEDIATION_FILES_DIR` names (`/etc/continuo-remediation-files` when unset), and `<fullname>-project-repos` anywhere else, as a volume of any other name does. Each file is written into the ConfigMap as a JSON string, so the mounted file holds the bytes given and keeps their revision. While `agentRemediation.files` is set, the render fails unless the `remediation-files` volume mounts the chart's ConfigMap of the files through an empty `configMap.name` (a name, the chart's own included, would leave the pod without the digest), with no `subPath`, at the folder the entry's `AGENT_REMEDIATION_FILES_DIR` names (`/etc/continuo-remediation-files` when unset) |

### Invariants

- **One runner, three loops.**
  Every heal trigger is recorded as a remediation, and the remediation worker, the gate poller and the sweeper finish it (startup refuses a file set without the `rejected-release` flow or with a gate of more than one step).
  At every start, before the worker runs and the consumer reads, agent-remediation fails each fix row in `generating` or `verifying` that has no `remediation_id`, since nothing drives such a row: it takes the reason `continuo changed its remediation engine while this try was in flight; use Try again`, which lets the release page offer Try again.
- **An install's files replace a built-in whole, and startup refuses what it cannot honour.**
  A flow or type file with the `kind` and `name` of a built-in replaces it with no merge of lists, and startup logs each replacement at Warn.
  A folder that is missing means no install files.
  A folder that exists and cannot be listed, a file the loader refuses, a file the check against the step registry refuses and a file set without the flow `rejected-release` stop startup, so the component never runs on files other than the ones its install gave it.
  The chart refuses, at render, a file of a `kind` other than flow, type or fixture or of an unsupported `version`.
- **A remediation has one writer at a time.**
  A worker claims it by lease (`FOR UPDATE SKIP LOCKED`, five minutes, renewed while it drives), every step commits its journal row and what it changes in one transaction that first holds the lease, and a worker that loses the lease stops without writing.
  No transaction is open across a model call.
- **Tries are counted from fix rows.**
  The flow's `tries` counts the release's terminal `fix` rows of the trigger's round, the round's hand-over row left out, and a try is numbered after them, so the try number restarts at 1 in each round and a try is named by its round and number ("round 2, try 1").
  Only the flow file's `tries` limits them.

## `ui`

| Category | Owned / used surface |
|---|---|
| Durable state | Redis `continuo:uisession:<id>` plain keys — server-side OIDC (OpenID Connect) login sessions (`AUTH_MODE=oidc`), TTL-bound, not streams. The CI bindings are read-only configuration, loaded at boot from the file the Helm chart renders from the `ciAuth` values. |
| Public contract | The `/api/v1` HTTP API (`POST /api/v1/releases`, `GET /api/v1/releases/{id}`, `GET /api/v1/live-release`): its request and response shapes (typed field by field from release-controller's JSON; a release names `continuo_contracts`, never the contract bundle's location), error codes, submit and read rate limits and audit events are owned by `ui`, independent of release-controller's internal JSON. Whether a reused `release_id` names the same release is not: `release-controller` decides it and `ui` passes its 409 through. |
| Access control | Authenticates browser sessions and bearer tokens (GitHub Actions OIDC tokens for CD pipelines, login-issuer ID tokens for humans), maps a CI token to the projects its repository is bound to (`ciAuth.bindings`), and makes every permission decision in one `authorize` function. It is the only component reachable from outside the cluster. |
| gRPC server methods owned | none |
| Redis consumes | none (no stream consumption; session keys only) |
| Redis produces | none (no stream production; session keys only) |
| Outbound gRPC calls | `run-controller`: `ListSchedules`, `GetScheduleGraph`, `GetSchedulePerformance`, `ListScheduleTopologies`, `ListRuns`, `StartRun`, `GetRun`, `ListTasks`, `ListRunAttempts`, `ListAttemptQueries`, `GetRunGraph`, `StartRerun`, `PreviewRebase`, `StartRebase`, `CancelRun`, `ListNodes`, `ListNodeNames`, `ListNodeProjects`, `ListNodeTasks`, `StartSingleNodeRun`; `catalog`: `GetNode`, `GetNodeVersions`, `GetNodeDataContract`, `ListNodeDataContractVersions`, `GetNodeDataContractDiff` (the node page's Data contract tab); `agent-chat`: `AgentChat.Chat` (bidirectional streaming, `/ws/chat` relay, operator-only, feature-flagged by `CHAT_BRIDGE_ENABLED`); `agent-remediation`: `ListFixes`, `GetFix`, `BeginPullRequest`, `RecordPullRequest`, `FailPullRequest`, `AnswerCheckApproval`; `execution-controller`: `ListWorkers` and `RunWorkerChecks` (the internal port, the workers page), `WatchOutput` (server streaming, the internal port, the live output socket `/ws/attempt-output`), `ListLiveNumbers` (server streaming, the internal port, `GET /api/runs/:id/live-numbers`), `ReadLog` (server streaming, the internal port, `GET /api/attempts/:taskId/:attempt/log` and `GET /api/attempts/:attemptId/log`), `ReadStoredFile` (server streaming, the internal port, every stored file the ui shows: `GET /api/attempts/:id/logs`, `GET /api/logs` and a fix's edits and diff for Create PR; the ui reaches no object storage) |
| Outbound HTTP | `release-controller` (`GET /releases`, `GET /releases/{id}`, `GET /live-release`, `GET /release-checks/{id}`, `GET /release-checks?verifies=`, `GET /release-queue`, `POST /releases`, `POST /releases/{id}/retry-remediation`); the OIDC discovery and signing-key endpoints of the login issuer and the CI issuer (to verify bearer tokens) |
| External write | GitHub App API — create branch + one tree commit carrying every changed file + open pull request on `continuo-demo` (operator-only, one repo, `contents:write` + `pull-requests:write`); before writing, it reads `main`'s head and each edited file at the release commit and on `main` (`getRef`, `getCommit`, `getContent`) and writes nothing when a file changed on `main` |

## `agent-chat`

| Category | Owned / used surface |
|---|---|
| Durable state | Postgres `continuo_agent_chat`: `threads` (conversation metadata per user), `messages` (full turn history per thread), `pending_actions` (tool calls awaiting human confirmation before execution) |
| gRPC server methods owned | `AgentChat.Chat` (bidirectional streaming; port 50053, cluster-internal) |
| Redis consumes | none |
| Redis produces | none |
| Outbound connections | LLM provider HTTPS (Anthropic Messages API, OpenAI, or any OpenAI-compatible endpoint; operator-configured via `LLM_PROVIDER`, `LLM_API_KEY`, `LLM_MODEL`, `LLM_BASE_URL`; the base URL is the root every provider's requests go to, empty means the provider's public address, and the HTTP client honours `HTTP_PROXY`/`HTTPS_PROXY`/`NO_PROXY`); S3 `PutObject` (optional chat-archive to `chat-archive/<user>/<thread>.json` on thread expiry, enabled when `RETENTION_ARCHIVE_S3=true`); `continuo` CLI subprocess (argv exec, no shell) which in turn calls `run-controller` gRPC (port 50051) and `catalog` gRPC (port 50052) |

### Invariants

- **Tool catalog from CLI self-description.**
  At boot, agent-chat runs `continuo describe` and builds its tool catalog from the output.
  Adding a CLI command makes it available to the agent automatically without changes to agent-chat, unless the command is marked `not_for_chat`, as the three `erase` commands are.
  A command whose argument gives a tool parameter name Anthropic's API would refuse stops agent-chat at boot, whatever the LLM provider (`components/agent-chat.md`, "Tool Execution").
- **Direct argv exec, no shell.**
  CLI tools are executed by spawning the `continuo` binary directly via OS exec (no shell interposition).
  Arguments are validated against the catalog (membership check, schema check, no flag injection) before the process is created.
- **Read-only tools run immediately; mutating tools require confirmation.**
  The agent loop emits a `confirm_request` event to the client and persists a `PendingAction` row in Postgres before any tool annotated as mutating executes.
  Execution only proceeds on an explicit `approve` message from the client.
  No mutation can occur without a round-trip human approval.
- **No direct gRPC connections to backend components.**
  agent-chat never imports or holds connections to `run-controller`, `catalog`, or any other component internals.
  All system reads happen through the `continuo` CLI subprocess, which uses the components' public gRPC interfaces.
- **Conversation persistence and retention.**
  Threads and messages are persisted in `continuo_agent_chat`; a background retention job deletes threads idle past `RETENTION_DAYS`.
  When `RETENTION_ARCHIVE_S3=true`, each thread is written to S3 as a JSON archive before deletion.

## `dead-letter-controller`

| Category | Owned / used surface |
|---|---|
| Durable state | Postgres `continuo_dead_letter`: `dead_letters` (one row per stored dead letter, unique on `dedup_key`), `dead_letter_outbox` (redrive events and the component's own outbox dead letters; rows carry the status, retry and `next_attempt_at` columns the shared outbox processor drives) |
| gRPC server methods owned | `DeadLetterService`: `ListDeadLetters`, `GetDeadLetter`, `RedriveDeadLetters` (port 50055, cluster-internal) |
| HTTP server | `/health`, `/ready`, `/livez` on port 8096 |
| Redis consumes | `consumer.dead_letter:v1` (group `dead-letter-controller-consumer-dead-letters`), `outbox.dead_letter:v1` (group `dead-letter-controller-outbox-dead-letters`) |
| Redis produces | a redrive entry on whichever stream the dead letter failed on (a stream `pkg/streams/contract.yaml` declares and has not retired), through the outbox; `consumer.dead_letter:v1` and `outbox.dead_letter:v1` for its own outbox relay's terminal failures |
| Redis stream creation | its `streams-init` command (`/streams-init` in the component image) is the only creator of streams and consumer groups: `XGROUP CREATE ... MKSTREAM` for every group in `streams.Groups` under `continuo:<stream>`, and the streams with no group. It runs as a Helm hook or Job and a one-shot compose service, not inside the component process. Details in `docs/arch/components/dead-letter-controller.md`, "streams-init" |
| Redis stream trimming | every 5 minutes, under a Postgres advisory lock: `XTRIM` of every contract stream up to the oldest entry any of its contract consumer groups still needs, quarantining entries past the retention cap as `trimmed` dead letters first; `DEL` of the contract's retired streams. Details in `docs/arch/streams.md`, "Stream trimming" |
| Outbound gRPC calls | none |
| S3 | none |

The full dossier is `docs/arch/components/dead-letter-controller.md`.

## `worker`

| Category | Owned / used surface |
|---|---|
| Durable state | none of its own: the Jobs of the attempts it runs, in its namespace, carry its notes and each sealed exit record as annotations; its key, certificate, stamp key and file link key live in its identity Secret. Its file folder (`WORKER_FILE_DIR`, an emptyDir emptied when it starts) holds the inputs it buffers to check their stamps, within `WORKER_FILE_BUFFER_BYTES` together, one copy of each input that never changes, by its cache key, within `WORKER_FILE_CACHE_BYTES` (the one used longest ago dropped first, and a copy execution-controller answers absent dropped at once), each output a Job's stage-out step handed it, until the attempt's exit record is built, and each log the customer's bucket has not taken yet (`<WORKER_FILE_DIR>/logs`), until it does |
| gRPC | client of `worker.v1.WorkerConnection` on execution-controller's worker port (`Register`, `Attempts`, `Deliver`: continuo's copy of a failed attempt's log, an output, or a log a `ReadLog` asked for, `Fetch`: an input, `Output`: what a running container prints, `Numbers`: the live numbers of a running attempt) |
| HTTP client | the tenant's OpenTelemetry receiver, when `WORKER_NODE_TELEMETRY_EXPORT_ENDPOINT` names one: `POST <address>/v1/traces`, the spans of each attempt of a task whose exit record is stored |
| HTTP server | `/health`, `/ready`, `/livez`, `/status` on port 8097; the file port on `WORKER_FILE_PORT` (default 8099: `GET` and `PUT /files/<token>`, for the stage steps of its Jobs' pods); the telemetry port on `WORKER_TELEMETRY_PORT` (default 8101: `POST /v1/metrics` and `POST /v1/traces`, for the telemetry process of its Jobs' pods); metrics on `METRICS_PORT` |
| Redis | none |
| Kubernetes API | create, get, list, watch, patch and delete — the Jobs labelled `continuo.dev/worker=<WORKER_ID>`; get and patch — the Job an execution-controller of an earlier version created for an attempt it claims, which a merge patch adopts by adding that label and its notes and the time-to-live of the worker's own Jobs; get, list and watch — their pods; get — the pods' logs; get and update — its identity Secret; get — its registration Secret |
| S3 | none of continuo's; the customer's bucket (`WORKER_LOG_BUCKET`): write — every container's full log, `<prefix>/<job>/<attempt>/<container>.log`, streamed in parts of 8 MiB, and the check object `<prefix>/.continuo-check` (then deleted); read — a log a `ReadLog` asks for |

The full dossier is `docs/arch/components/worker.md`.

## `egress-proxy`

| Category | Owned / used surface |
|---|---|
| Durable state | none |
| gRPC | none |
| HTTP server | proxy listener on port 3128 (`CONNECT` and absolute-form `http://` requests); `/health`, `/ready`, `/livez` on port 8093 |
| Redis | none |
| Configuration it reads | one allowlist YAML file (`EGRESS_ALLOWLIST_PATH`, mounted at `/etc/egress-proxy/allowlist.yaml`); the Helm chart renders it into the ConfigMap `<release>-egress-proxy` |
| Outbound | TCP connections to the addresses of allowlisted hosts, after the address check; DNS lookups through the pod's resolver |
| S3 | none |

The full dossier is `docs/arch/components/egress-proxy.md`.

## `continuo CLI`

A standalone command-line client, invoked by humans and LLM agents rather than run as a Docker Compose service.
It owns no storage and constructs no Redis client; it reaches the system exclusively through public gRPC.

| Category | Owned / used surface |
|---|---|
| Durable state | none |
| gRPC server methods owned | none |
| Redis consumes | none |
| Redis produces | none |
| Outbound gRPC calls | `run-controller`: `ListSchedules`, `GetScheduleGraph`, `ListTasks`, `ListNodes`, `StartRun`, `CancelActiveRun`, `ListNodeTasks`, `StartSingleNodeRun`; `catalog`: `GetNodeVersions`, `GetNodeVersionDiff`, `GetUpstreamChanges`, `GetCodeUnitVersions`, `GetPrecedents`; `dead-letter-controller`: `ListDeadLetters`, `GetDeadLetter`, `RedriveDeadLetters`; `release-controller`: `GetReleaseNotices`, `GetReleaseWarnings` |

## Integration test databases

execution-controller database suites share `execution-controller/test.SetupPostgres`, which reads `POSTGRES_*` and `DB_SSLMODE`, requires the production Flyway schema and empty application tables, and serializes tests with a session advisory lock.
The database must have no running controllers or other writers.
The helper covers the Redis bindings, Postgres adapters, deployer integration suites and execution schema/outbox tests.
agent-remediation's Postgres tests likewise require a dedicated, externally migrated database with empty application tables and no other writers; that package runs serially.
run-controller's Postgres tests open the database with `run-controller/test.OpenPostgres`, which reads the same settings, requires the production Flyway schema and keeps the database for one test binary at a time with a session advisory lock.
The tests of the package `run-controller/test` also require empty application tables and no session of another login; those of its other packages check neither.
remediation's Postgres tests (`remediation/adapters/postgres`) read `POSTGRES_*` and `DB_SSLMODE` and require the production Flyway schema; each test records its decisions under a release of its own, so they need neither empty tables nor a lock.
Each of these helpers fails with a run-migrations instruction when the schema is missing and executes no DDL or migration replay, and the tests clean up only the rows they wrote.

The empty and shared single-node-run e2e cleanups delete run-owned rows from `run_controller_outbox` by `aggregate_id`.
Each failed delete produces a test-log warning naming the table and run.

The e2e harness empties the Redis streams its tests publish to (`continuo:task.dispatch:v1` and `continuo:run.cancelled:v1`) with a trim to length 0 instead of deleting them: `streams-init` created each stream with its consumer groups, and no component recreates either.
The kind e2e stack gets its streams and groups through the compose Redis, where the one-shot `streams-init` service creates them.
