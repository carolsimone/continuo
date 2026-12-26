# Security posture

What the `deploy/continuo` chart guarantees, and what remains the
operator's responsibility. The mechanics behind each guarantee are described
in the chart README's [Security defaults](continuo/README.md#3-security-defaults).

## What the chart guarantees

- **No default credentials.** No secret in this chart has a committed
  default. Bundled quickstart datastores generate strong random passwords at
  install (stable across upgrades); external credentials are fail-closed —
  Helm refuses to render if they are missing. Every credential group also
  accepts `existingSecret`, so secret-manager users never put a password in
  a values file.
- **Non-root, hardened containers.** Every chart-rendered workload runs
  `runAsNonRoot` with `seccompProfile: RuntimeDefault`,
  `allowPrivilegeEscalation: false`, `capabilities: drop: ["ALL"]`, and
  `readOnlyRootFilesystem` wherever the workload tolerates it.
- **Job pods with no token for the Kubernetes API, under the Restricted
  settings.** Every Job pod, which the worker creates from
  execution-controller's recipe
  ("What it runs" in `docs/arch/components/worker.md` lists the Jobs it
  runs), runs under the Job ServiceAccount
  (`execution.jobServiceAccount`), which holds no Kubernetes permission and
  mounts no token, and no Job pod mounts one for the Kubernetes API. The main
  container of a task's Job has the pod token instead: Kubernetes writes it
  for continuo's worker alone, it names that one pod and lasts an hour, and
  the Kubernetes API refuses it. The worker's telemetry port takes a request
  only with the pod token of a live pod of one of its own Jobs, which it checks
  against the public keys of its cluster. A team's code in that container can read it,
  and continuo's `mask` program writes `[MASKED]` in its place when that code
  prints it. Every container carries
  Kubernetes' Restricted settings (`runAsNonRoot`, `seccompProfile:
  RuntimeDefault`, `allowPrivilegeEscalation: false`, `capabilities: drop:
  ["ALL"]`) and starts in the working folder its image names. continuo's own
  images run as uid 65532 with a read-only root filesystem; a team's image runs
  as the user it names, which must be a number other than 0, with a read-only
  root filesystem for dbt (whose target, log and temporary files go to scratch
  folders) and a writable one for a Python node.
- **Node telemetry without SQL.** In the pod of each task, continuo's `mask`
  program sends the worker how long the parts of the node took, its CPU time
  and memory, and of each query the kind, the time, the rows and the table,
  never the SQL. It reads the queries from a file the node's runtime writes
  into a folder of the pod: dbt's debug log, which does hold the SQL, or the
  spans of the Python runtime. That folder is on the machine's disk, nothing
  copies it, and it is gone with the pod. With node telemetry export
  (`worker.nodeTelemetryExport`, off by default) the worker also sends these
  numbers, with the names of the node, the run, the pod and the machine, to the
  one address you set. It follows no redirect. The headers it sends, which can
  hold a key, come from a Secret mounted in its pod, so it needs no Kubernetes
  permission for them, and no log or error message holds their values
  ([node-telemetry-export.md](../docs/node-telemetry-export.md)).
- **Default-deny NetworkPolicies** (`networkPolicy.enabled: true` by
  default) with allow rules derived from the real component graph. On
  policy-enforcing CNIs these are load-bearing — the CI install test
  exercises them behaviorally on kind. Caveat: when your datastores are
  pre-existing pods in the same namespace, the default-deny selects them
  too; either run datastores in another namespace, add your own allow
  policies for them, or disable the policies.
- **The Job network policy.** A Job pod, which runs a team's code with a
  warehouse login, may connect only to the cluster's DNS, the worker's file
  and telemetry ports, the bundled Postgres and the destinations
  `networkPolicy.jobs` lists;
  never to the Kubernetes API server or a cloud metadata address, which the
  chart cuts out of every range it admits. The worker proves at start-up that
  the cluster enforces it, and that the policy is there (its network policy
  check runs under the very policy every Job runs under), and takes no work
  until it does ([JOB-NETWORK.md](JOB-NETWORK.md)).
- **Pinned images.** Published charts pin every continuo image to the
  release tag via `appVersion`; nothing references `:latest`. Release tags
  must point at commits reachable from `main`, images are retagged (not
  rebuilt) from the exact commit's digests, and chart publish is gated on a
  passing kind install test in bundled and BYO modes.
- **Least-privilege RBAC.** Every `components` entry runs under its own ServiceAccount.
  One ServiceAccount holds (namespace-scoped, minimal) Kubernetes API access:
  the worker's, whose Role reaches its two Secrets by name and every Job, pod
  and pod log of the namespace, so the worker is the only part of continuo that
  talks to Kubernetes. Every other one is bound to nothing and mounts no
  Kubernetes token (`automountServiceAccountToken: false`), execution-controller's
  included, and so is the Job ServiceAccount every Job pod runs under, which
  holds no permission. egress-proxy, the bundled datastores, Dex and the
  chart's own Jobs run as the namespace's `default` ServiceAccount.
- **Credentials as files.** With `credentials.delivery: file` the chart
  mounts each credential read-only under `/var/run/secrets/continuo` and sets
  `<VAR>_FILE`, so no credential is in a pod's environment;
  `credentials.files` points a component at files a secret manager writes
  (the Vault Agent injector, a Secrets Store CSI volume). The Postgres and
  Redis passwords are read again for every new connection.
- **One login per component.** Each component signs in to Postgres and Redis as
  its own login, so a leaked credential reaches one component's database and
  one component's streams and keys. The migrate Job revokes `CONNECT` from
  `PUBLIC` on every continuo database, grants each login only its own, and
  fails the deploy when a login holds more (superuser, `CREATEDB`,
  `CREATEROLE`, `REPLICATION`, `BYPASSRLS`, another database). Each Redis
  login's rule comes from the stream contract, and a component refuses to start
  when its login reaches keys outside its own. `credentials.redis.mode:
  shared`, for a Redis with no ACL users, gives this up for Redis.
- **Each tenant's stored files encrypted with its own key.** The failed-log
  copies, run results, release files and validation specs continuo keeps in
  its bucket sit in their tenant's folder, encrypted with AES-256-GCM under a
  key derived from the tenant's key, itself derived from one install key, so
  the bucket's access key alone reads none of them. Only execution-controller,
  remediation, agent-remediation and topology-controller hold the install key,
  and each refuses to start without it; the ui reads stored files through
  execution-controller and holds no storage credential
  ([The install key](continuo/README.md#the-install-key)).

## What the operator owns

- **Ingress and TLS termination** — `ingress.*` is fully values-driven; TLS
  certificates, cert-manager/ACME, and the ingress controller are yours.
- **Encryption in transit inside the cluster** — run a service mesh or an
  encrypting CNI; the chart is mesh-compatible and configures no app-level
  mTLS.
- **Logins and secret storage** — with your own Postgres and Redis you create
  each component's login, its password and the Secret or file holding it
  ([CREDENTIALS.md](CREDENTIALS.md)); the chart consumes Secrets or files a
  secret manager writes (via `existingSecret` or `credentials.files`), and
  rotating them is operator process. continuo grants each Postgres login its
  rights and checks them; it never creates a login on your datastores, and
  never runs `ACL SETUSER` on your Redis.
- **The warehouse logins** — every Job pod signs in to your warehouse with
  its project's login, the Secret `worker.secretRoles` maps its role to, and
  a project with no mapping runs nothing that signs in. The logins, their
  Secrets and their grants are yours ([WAREHOUSE-LOGINS.md](WAREHOUSE-LOGINS.md));
  continuo builds one login Secret only for the bundled Postgres.
- **The policy file** — `worker.policy` is your own list of the image
  repositories that may receive each login and the commands each may run
  there; the worker refuses any other recipe before it creates a Job. Narrow
  the starting file to your images and commands; continuo's side cannot
  change the ConfigMap in your cluster.
- **The install key's backup** — the chart generates the install key once
  and keeps it in the Secret `<release>-object-encryption`, or reads the one
  `objectEncryption.existingSecret` names. The encrypted files open only with
  it: back it up, and keep it when you move the install. A lost key loses
  every encrypted file, and the key cannot be rotated.
- **Datastore hardening and backups** — bundled datastores are
  quickstart-grade (single instance, no backups); production datastores,
  their TLS, HA, and backup story are yours.
- **OIDC provider** — ui is fail-closed on auth (it crashloops
  rather than serving an open UI); you supply a real IdP per
  [AUTH.md](AUTH.md), or accept the quickstart-only bundled Dex demo login.
