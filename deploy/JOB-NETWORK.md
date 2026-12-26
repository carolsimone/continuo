# What a Job pod may reach

Every Job continuo runs is a pod in the worker's namespace: a node's task, a
release check's legs, the schema Jobs, a seed's dependents drop, and the
worker's own check Jobs. Most of them run your team's code with a warehouse
login. The **Job network policy** limits where such a pod may connect, so code
that runs with a warehouse login reaches the warehouse and nothing it has no
business with: not the Kubernetes API server, not the cloud's metadata service
(which hands out the node's cloud credentials), not continuo's own components.

With `networkPolicy.enabled` (the default) the chart installs the policy, and
the worker proves at start-up that your cluster enforces it. Until it does, the
worker takes no work. Both charts that install the worker install the same
policy: `continuo`, beside the control plane, and `continuo-worker`, the
worker alone in your own cluster ([its guide](continuo-worker/README.md));
what differs between them is said where it applies. This guide says what a
Job pod reaches, how to list your warehouse, what the worker's check reports,
and what to do on a cluster whose network plugin enforces no NetworkPolicy.

## What a Job pod reaches

| Destination | Why | How the chart admits it |
|---|---|---|
| The cluster's DNS | To look up the warehouse's name | Any pod on port 53, UDP and TCP, and a link-local address on port 53 (a node-local DNS cache) |
| The worker's file port (8099) | The Job's staged files: its inputs, such as a dbt task's parse cache, and its outputs | The worker's pod, on that port |
| The worker's telemetry port (8101) | The node telemetry of the Job: when the node's runtime starts and ends, when the node's code starts, the kind, the time, the rows and the table of each of its queries but never the SQL, its CPU time and its memory | The worker's pod, on that port |
| The bundled Postgres (5432) | The quickstart's warehouse, with `postgresql.enabled` (the chart `continuo` alone) | Its pod, on that port |
| Each entry of `networkPolicy.jobs.destinations` | Your warehouse, and anything else your Jobs read | An address range, or pods of the cluster, on the entry's ports |

Every other connection is dropped: the Kubernetes API server, the cloud
metadata address (169.254.169.254 and its kin), the worker's status and metrics
ports, continuo's other components and datastores, and the rest of the
internet.

The chart writes the policy as one NetworkPolicy, `<release>-job-egress`,
which selects every pod that carries the label `continuo.dev/job-network`. The
worker gives that label to the pod of every Job it runs and of every check Job,
so the worker's network policy check runs under the very policy every Job runs
under: when the policy is missing, the check finds it out. Each pod also
carries a label that says which part of the worker owns it:
`continuo.dev/worker` on a Job of a run, `continuo.dev/worker-check` on a check
Job.

## Listing your warehouse

Each entry of `networkPolicy.jobs.destinations` gives TCP `ports` and either an
address range outside the cluster (`cidr`) or pods of the cluster (`podLabels`,
`namespace`):

```yaml
networkPolicy:
  jobs:
    destinations:
      # A warehouse outside the cluster, such as a managed Postgres in your
      # network.
      - {cidr: 10.20.0.0/16, ports: [5432]}
      # A warehouse that runs as pods of the release namespace, such as a
      # CloudNativePG cluster.
      - {podLabels: {cnpg.io/cluster: warehouse}, ports: [5432]}
      # A warehouse in another namespace.
      - {namespace: trino, podLabels: {app.kubernetes.io/name: trino}, ports: [8080]}
      # A cloud warehouse (Snowflake, BigQuery, Databricks), a bucket a
      # python-csv node reads its CSV from, or an API a Python node calls, on
      # HTTPS at any address.
      - {cidr: 0.0.0.0/0, ports: [443]}
      - {cidr: "::/0", ports: [443]}
```

- **List the pods of the cluster by `podLabels` and `namespace`, never by a
  range.** Network plugins differ on whether a range admits a pod's address:
  Cilium, for one, never does.
- **A destination in the release namespace of the chart `continuo` needs an
  ingress rule of its own.** That chart denies ingress to every pod of its
  namespace and admits only the edges continuo's components need, so a
  warehouse there admits Job pods only once you add a NetworkPolicy that lets
  them in (for example one that admits pods with the label
  `continuo.dev/job-network` on its port). The chart `continuo-worker` denies
  ingress to no pod but the worker's.
- **A warehouse anywhere but the bundled Postgres needs at least one entry.**
  With the chart `continuo`, while `postgresql.enabled` is false, or
  `validation.engine` is not `postgres`, an empty list fails the render,
  naming the key: a Job pod could reach no warehouse. The chart
  `continuo-worker` has no bundled Postgres, so it always needs one.
- **List everything else your Jobs read.** A Job that reaches an address the
  list leaves out fails: dbt with its own connection error, the warehouse
  check as `warehouse_unreachable`, a Python node with the error of the client
  it uses.
- **The bundled MinIO is continuo's own store, which no Job pod reaches.** Every
  file a Job reads or writes goes through the worker. A python-csv node whose
  CSV source is a bucket of the bundled MinIO, as in the quickstart, needs an
  entry for MinIO's pods, which already admit Job pods:
  `{podLabels: {app.kubernetes.io/name: minio, app.kubernetes.io/instance: <release>}, ports: [9000]}`.

The chart cuts the ranges no Job pod may reach out of every `cidr` entry: the
unspecified, loopback and link-local ranges, the cloud metadata addresses
(169.254.169.254, 100.100.100.200, 168.63.129.16, fd00:ec2::/32,
fd20:ce::254), and the API server's addresses you list (below), each IPv4
range with its NAT64 form under the well-known prefix `64:ff9b::/96`, through
which a pod on a cluster with NAT64 reaches the IPv4 address. An entry that
lies wholly inside one of them fails the render, naming it, and so does one
inside `::ffff:0:0/96`: an IPv4-mapped IPv6 address stands for an IPv4 address,
and a connection to it leaves the pod as IPv4, so write the IPv4 address
itself.

The chart knows no other NAT64 prefix. On a cluster whose NAT64 gateway uses
another one, the local-use `64:ff9b:1::/48` or one of its own, an IPv6 entry
that holds that prefix, such as `::/0`, lets a Job pod reach every IPv4
address through it, the metadata address and the API server among them: list
IPv6 ranges that leave that prefix out.

## A wide range and the API server

On a managed cluster (EKS, GKE, AKS) the Kubernetes API server answers on port
443, often at an address inside the ranges a cloud warehouse needs. A
NetworkPolicy judges a connection by the address a Service sends it to, so the
address of the `kubernetes` Service (such as 10.96.0.1) cuts nothing: cut out
the API server's own addresses, which its EndpointSlice lists.

```bash
kubectl get endpointslices -n default -l kubernetes.io/service-name=kubernetes \
  -o jsonpath='{range .items[*].endpoints[*]}{.addresses[*]}{"\n"}{end}'
```

List each as a range in `networkPolicy.jobs.apiServerAddresses`, an IPv4
address as itself (an IPv4-mapped IPv6 address, `::ffff:a.b.c.d`, fails the
render):

```yaml
networkPolicy:
  jobs:
    apiServerAddresses: [172.20.0.10/32, 172.20.0.11/32]
```

The list matters only while a `cidr` entry holds the API server's address on
one of its ports: a cluster whose API server answers on 6443 (kubeadm, k3s,
kind) needs none for an entry on port 443. On EKS the API server's addresses
can change when AWS replaces the control plane's network interfaces: the
worker runs its network policy check again every 4 hours, and a check that
fails then raises `WorkerCheckFailed` (`deploy/OBSERVABILITY.md`) without
stopping work.

An API server that also has a public endpoint (EKS's default) answers at
public addresses too, which the EndpointSlice does not list and an entry such
as `{cidr: 0.0.0.0/0, ports: [443]}` holds. The network policy check tries only
the address Kubernetes gives every container, so it does not see them. Make the
endpoint private, let only the addresses that need it reach it (on EKS,
`publicAccessCidrs`), or narrow the range so that it does not hold them.

## How the worker proves the policy holds

The worker's network policy check (the start-up check `network_policy`) runs a
check Job, under the very policy every Job runs under, that tries these
addresses at once:

- the worker's file port, which it must reach: this proves that the pod's own
  network and DNS work;
- the Kubernetes API server, at the address Kubernetes gives every container
  (`KUBERNETES_SERVICE_HOST`), which it must not reach;
- the worker's status port on the worker's own pod, which it must not reach;
- the worker's telemetry port, which it should reach. A Job runs without it, so
  a pod that cannot reach it does not fail this check: it fails the check
  `node_telemetry`, and the worker takes work as before. The check waits for
  this port at most 2 seconds longer than for the others.

The API server and the status port always answer when nothing stands in the
way, so a connection to either proves the policy is not in force. A network
plugin may police a new pod only a moment after it starts (kindnet about a
second later), so the check tries each address again every second, each try
for at most 5 seconds, until it finds what the policy says or 30 seconds have
passed (the telemetry port, as said, hardly longer than the others); only an
address it still reaches then counts as reached. Some plugins
leave that first moment open: a Job's pod could connect anywhere before the
policy applies to it. Until the
check passes, the worker takes no work: every Run fails `worker_not_ready`,
naming the check, and run-controller tries it again. The worker page shows the
check and its problem, `continuo_worker_check{check="network_policy"}` is 0,
and `WorkerNotReady` fires (`deploy/OBSERVABILITY.md`). The worker runs a failed
check again every minute, and the page's button runs it at once.

| The check says | What it means | What to do |
|---|---|---|
| `a Job pod reached the Kubernetes API server at …` | The cluster enforces no NetworkPolicy, the namespace has no `<release>-job-egress`, or a `cidr` entry holds the API server's address | On a network plugin that enforces no NetworkPolicy, see below; apply the chart again when the policy is missing; otherwise list the API server's addresses in `apiServerAddresses`, or narrow the range |
| `a Job pod reached the worker's status port at …` | The cluster enforces no NetworkPolicy, the namespace has no `<release>-job-egress`, or a destination admits the worker's pod | See below; apply the chart again when the policy is missing; or narrow the destination that admits it |
| `a Job pod cannot reach the worker's file port at …` | The cluster's DNS, or the worker's file port, is out of a Job pod's reach: often a NetworkPolicy of your own that denies egress | Let Job pods reach DNS and the worker's pod on port 8099 |
| `a Job pod cannot reach the worker's telemetry port at …` (the check `node_telemetry`) | The worker's telemetry port is out of a Job pod's reach: often a NetworkPolicy of your own that denies egress. The worker still takes work, and continuo shows less of what the nodes do | Let Job pods reach the worker's pod on port 8101 |
| `the network policy check's Job did not start a container within 2m0s: …` | The check Job could not run, for the reason Kubernetes gives (a quota, an admission policy, no room on the nodes) | Mend what the reason names |

## A network plugin that enforces no NetworkPolicy

Some network plugins enforce no NetworkPolicy (Flannel alone, for one): every
policy is then inert, and the worker's check finds a Job pod that reaches the
API server. Set `networkPolicy.enabled: false` there. The chart then installs
no NetworkPolicy, tells the worker so (`WORKER_JOB_NETWORK_POLICY=off`), and
the worker's network policy check is off: it never runs, never keeps the
worker from work, and the worker page shows it as Off, with the reason.
Nothing then limits what a Job pod reaches, so consider a network plugin that
enforces NetworkPolicy (Calico, Cilium, or kind's own kindnet from kind 0.24).

## dbt's usage tracking

dbt sends anonymous usage events to dbt Labs' collector at each command. A Job
pod cannot reach the collector, and dbt would wait for it at each command, so
continuo runs every dbt container with `DO_NOT_TRACK=1` and
`DBT_SEND_ANONYMOUS_USAGE_STATS=false`.
