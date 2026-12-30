# continuo-worker Helm chart

This chart installs continuo's worker alone, in the cluster where your data lives.
The worker connects out to an existing continuo control plane and runs your tenant's Jobs in this cluster.
Their pods sign in to your warehouse with logins you hold, and every full log they print goes to your own bucket.
No continuo component but the worker runs here, and nothing on the control plane's side reads your warehouse logins.

The chart installs the same worker, with the same rules, as the chart `continuo` installs beside its own execution-controller.
Both charts render the worker's objects from one library chart, `continuo-lib` (`deploy/continuo/charts/continuo-lib`), and every value this chart shares with `continuo` means the same there ([its values reference](../continuo/README.md#4-values-reference)).

## What it installs

In the release's namespace:

- The Deployment `worker`: one replica, `Recreate`, its image named by digest in the published chart. Its ServiceAccount `worker` and its Role reach exactly its two Secrets, by name, its policy and settings ConfigMaps, by name, the Jobs it runs, their pods and the pods' logs, and the namespace's ResourceQuotas.
- The Service `worker`, with the worker's file port and its telemetry port, which only the pods of its Jobs reach.
- The Secret `<release>-worker-registration` with your registration token and the worker certificate authority (unless you name your own), and the empty Secret `<release>-worker-identity`, where the worker keeps its own key and certificate.
- The ConfigMaps `<release>-worker-policy` (your policy file, `worker.policy`), `<release>-worker-settings` (the pause switch, `worker.paused`, and the maximum Job size, `worker.maxJobSize`) and `<release>-worker-config` (the worker's other settings).
- The Job ServiceAccount (`worker.jobServiceAccount`, `continuo-job`), which every Job pod runs under, with no permission and no token for the Kubernetes API mounted. The main container of a task's Job has the pod token, a token for the worker alone.
- With `networkPolicy.enabled` (the default), the Job network policy: the pods of the worker's Jobs reach only the cluster's DNS, the worker's file and telemetry ports and `networkPolicy.jobs.destinations`, never the Kubernetes API server or a cloud metadata address ([JOB-NETWORK.md](../JOB-NETWORK.md)). The worker takes no work until its network policy check proves that the cluster enforces it.
- On Kubernetes 1.30 or later, the worker's admission policy and its binding, both cluster-wide (`<release>-worker-jobs.<namespace>`): Kubernetes refuses every Job of the namespace that breaks the worker's rules, whoever creates it (`worker.admissionPolicy.mode`).

## Before you install

From the operator of your continuo control plane:

| What | Value it goes to |
|---|---|
| execution-controller's worker port, `host:port` | `worker.executionController.address` |
| the name its certificate carries, when it is not `execution-controller` | `worker.executionController.serverName` |
| your tenant's registration token | `worker.registration.token` |
| the worker certificate authority's certificate (PEM) | `worker.registration.caCert` |
| the control plane's continuo version and warehouse engine | the chart's `--version`, `validation.engine` |

Install the chart of the control plane's version, and upgrade it when the control plane upgrades.
execution-controller still connects a worker of the minor version before its own, and refuses any other, naming the version to run.
But the worker treats an image as continuo's own only when it is the one execution-controller names in its recipes: a worker of another version than the control plane refuses every Job whose containers carry a secret role, such as a warehouse login (`mask_missing`), since the recipe's step that installs `mask` runs the control plane's `continuo-dbt` image, not the worker's.
For the same reason, keep `global.imageRegistry`, `global.imageRepositoryPrefix` and `validation.imageTag` as the control plane has them.

In your cluster and your warehouse:

1. A namespace for the worker, and the right to create cluster-wide admission policies, which a cluster administrator holds. Without it, set `worker.admissionPolicy.mode=off`.
2. For each project, a Secret with its warehouse login and one with its verify login, mapped in `worker.secretRoles` by the name the project releases under. A release check builds or copies each table with the login of the project that owns it, in a candidate schema (`_candidate_...`) every project's logins share: let every `warehouse` and `warehouse_verify` login create and read tables in every candidate schema ([WAREHOUSE-LOGINS.md](../WAREHOUSE-LOGINS.md) shows the grants on Postgres, Trino and DuckDB).
3. A bucket for the logs (`worker.logBucket`), and a Secret with the keys `access-key-id` and `secret-access-key`, unless the worker's pod signs in with its own cloud identity.
4. Where the pods of the worker's Jobs connect: the warehouse, and anything else your Jobs read (`networkPolicy.jobs.destinations`).
5. A forward proxy, when the cluster reaches the internet through one (`worker.proxy`). The worker tunnels through it unopened and trusts only the worker certificate authority, so exclude execution-controller's address from inspection on a proxy that inspects traffic.
6. A higher inotify limit on each machine that runs many of the Jobs' pods, for example `sysctl -w fs.inotify.max_user_instances=512`. Linux allows 128 by default. The kubelet takes one instance for each log somebody follows, and the worker follows the log of each running container twice, for the bucket and for the live output. At the limit the live output comes in steps of some seconds, and a log over the kubelet's rotation size (10 MiB by default) can miss a part.

## Install

`values.example.yaml` holds every value an install sets; copy it and replace each value with yours.

```bash
helm install continuo oci://ghcr.io/carolsimone/charts/continuo-worker \
  --version <the control plane's version> \
  --namespace continuo-worker --create-namespace \
  -f my-values.yaml
kubectl -n continuo-worker rollout status deployment/worker
kubectl -n continuo-worker logs deployment/worker | grep 'start-up check'
```

The pod is Ready once every start-up check has passed at once: its Kubernetes permissions, continuo's images, each project's warehouse logins, the namespace's quota and the Job network policy.
While you pause it, while its bucket cannot be written, while its policy file is missing, while it cannot read the maximum Job size and while its clock is off, it takes no new work either.
A failed check names its problem in the worker's log and on its status endpoint (`/status` on port 8097).
The control plane's worker page shows the worker and its check results once it has connected.

The install notes repeat the warehouse grant and say why the chart left the admission policy out, when it did.

## Change it while it runs

- **Pause**: `worker.paused=true`, or `kubectl -n <namespace> patch configmap <release>-worker-settings -p '{"data":{"paused":"true"}}'`, applies within seconds: the worker takes no new Run, and the Jobs already running finish.
- **Policy file**: `worker.policy` lists, for each secret role, the images that may receive it and the commands each may run; the worker applies a change within seconds.

## Uninstall

`helm uninstall continuo -n <namespace>` removes every object the chart installed, the cluster-wide admission policy and its binding included.
Finished Jobs the worker ran stay until Kubernetes' own time-to-live deletes them.

## Values reference

Each value the chart `continuo` also has means the same there; [its values reference](../continuo/README.md#4-values-reference) describes it in full.
`values.schema.json` refuses an unknown key and a value of the wrong shape, and the render fails, naming the value, on a missing address, registration, bucket or Job destination.

| Key | Purpose |
|---|---|
| `worker.executionController.address` | execution-controller's worker port, `host:port`, with no scheme or path (`EXECUTION_CONTROLLER_ADDR`). Required. |
| `worker.executionController.serverName` | The name execution-controller's certificate carries, which the worker checks whatever address it dials (`EXECUTION_CONTROLLER_SERVER_NAME`); `execution-controller` by default. |
| `worker.registration.token` / `worker.registration.caCert` | Your registration token and the worker certificate authority's PEM certificate, which the chart writes into `<release>-worker-registration`. |
| `worker.registration.existingSecret` | A Secret of yours with the keys `token` and `ca.crt`, in place of `token` and `caCert`. |
| `worker.id` / `worker.jobCapacity` / `worker.resources` | The worker's id, which its certificate names, how many Jobs it offers to run at once, and the CPU and memory of its own pod, not of its Jobs (default requests `50m` / `256Mi`, limits `500m` / `512Mi`). The worker reads each container's log as it prints, and again after it ended, holding some tens of KiB per container (about 4.5 MiB at most, for lines over 1 MiB); a container that prints more than 8 MiB also holds one 8 MiB upload part in the worker's memory while it prints, one that prints less about what it printed: raise the memory limit for a worker that runs many loud Jobs at once. The worker sets Go's soft memory limit to 90% of its memory limit. |
| `worker.jobSizes` / `worker.projectJobSizes` | How much CPU and memory each container of the worker's Jobs requests, and how much it may use, by the kind of work (`jobSizes`), and for single projects (`projectJobSizes`). By default a dbt Job requests `250m` and `256Mi` and may use `1Gi`, so 50 of them at once reserve 12.5 cores and 12.5 GiB of your cluster; with less room, Jobs wait for a machine. A container over its memory limit is killed, and a task's next attempt gets twice the memory, up to `worker.maxJobSize`. [Job sizes](../README.md#job-sizes) says how to size your cluster, and what to set in a namespace with a ResourceQuota. |
| `worker.maxJobSize` | The most memory and CPU a team may ask for one of its nodes: `default` (`{cpu: "4", memory: 8Gi}`) for every project, and `projects` (default `{}`) for one project by its name, a value left out being the default's. The worker tells it to your control plane, which rejects a release that asks for more, and refuses such a Job itself. A change applies within seconds, with no restart. It is also the most memory a task gets after a memory kill. It never bounds `worker.jobSizes` or `worker.projectJobSizes`. CPU and memory have the form of the Job sizes, each above 0; any other value fails the render, and the worker takes no new Run while its settings hold no maximum it can read. [What a team asks for, and the maximum](../README.md#what-a-team-asks-for-and-the-maximum) says more. |
| `worker.kubeClientQPS` / `worker.kubeClientBurst` | The request rate limit of the worker's Kubernetes client: at most `kubeClientQPS` requests a second (default 100, 1 to 1000) and `kubeClientBurst` at once (default 200, 1 to 2000, at least the QPS). One attempt sends about 15 requests, so with short Jobs keep `kubeClientQPS` at least 2 times `jobCapacity`. Each request is load on your cluster's API server, and the workers that share one cluster add up there. |
| `worker.files.*` | The files the worker's Jobs read and write through it: its cache, its buffers, its transfers and its folder's size, which also holds the failed-log copy of each container log it reads until the attempt's exit record is sealed. |
| `worker.recipes.allowedImages` / `maxDeadlineSeconds` / `scratchSizeLimit` | The worker's rules for each recipe. Keep `maxDeadlineSeconds` at least the deadline the control plane gives a release check Job (its machine timeout plus its start timeout plus its task timeout), or the worker refuses those Jobs `deadline_over_cap`. |
| `worker.maskPatterns` | Extra patterns `mask` masks in every line a container with a secret role prints. For the end of a line write `\s*$`: a pattern sees the line with its line break, so `$` alone finds nothing there. |
| `worker.secretRoles` | Each project's Secrets, by role: `warehouse`, `warehouse_verify`, `csv_source` and `api_secret`. |
| `worker.policy` | Your policy file; `null` is the starting file. |
| `worker.admissionPolicy.mode` | `auto` (default: installed on Kubernetes 1.30 or later with the published chart's digests), `on` or `off`. |
| `worker.paused` | The pause switch, `false` by default. |
| `worker.proxy.httpsProxy` / `worker.proxy.noProxy` | The forward proxy of the worker's connection (`HTTPS_PROXY`, `NO_PROXY`). |
| `worker.logBucket.bucket` / `prefix` / `endpointUrl` / `region` / `existingSecret` | Your bucket for every full log. `bucket` is required. |
| `worker.nodeTelemetryExport.endpoint` / `worker.nodeTelemetryExport.headersSecret` | Where the worker sends the spans of each ended attempt, off by default, and your Secret with the headers it sends them with ([node-telemetry-export.md](../../docs/node-telemetry-export.md)). |
| `worker.jobServiceAccount.name` / `annotations` / `imagePullSecrets` | The Job ServiceAccount, `continuo-job` by default (the chart `continuo`'s `execution.jobServiceAccount`). |
| `worker.jobTTLMinutes` | How long a finished Job stays once its exit record is stored, 30 minutes by default (the chart `continuo`'s `execution.jobTTLMinutes`). |
| `networkPolicy.enabled` / `networkPolicy.jobs.destinations` / `networkPolicy.jobs.apiServerAddresses` | The Job network policy. While it is on, `destinations` must name the warehouse. |
| `metrics.port` / `metrics.podAnnotations` / `metrics.scrapeNamespaceSelector` | The worker's metrics port, its Prometheus annotations and the namespaces the NetworkPolicy admits to scrape it. |
| `validation.engine` / `validation.imageTag` | The control plane's warehouse engine and its validation runtime's tag. |
| `global.imageRegistry` / `imageRepositoryPrefix` / `imageTag` / `imagePullPolicy` / `teamImagePrefix` / `logLevel` / `terminationGracePeriodSeconds` | continuo's images, your teams' image prefix, the worker's log level and its shutdown budget. |
| `imagePullSecrets` / `nameOverride` / `fullnameOverride` | Pull secrets for a private registry, and the names of the chart's objects (the release's name by default). |

## Connect a worker of another cluster to the chart `continuo`

An operator of the open-source chart gives a worker of another cluster:

- **A token of its tenant**: the chart `continuo` generates the standing token of the tenant `default`, whose worker it installs itself. For another tenant, name your own worker PKI Secret in `worker.pki.existingSecret`, with one key `token.<tenant>` for each ([values reference](../continuo/README.md#4-values-reference), `worker.pki.existingSecret`).
- **The worker certificate authority**: the key `ca.crt` of `<release>-worker-pki`.
- **An address**: execution-controller's worker port (`worker.port`, 50057) is on its ClusterIP Service. Expose it with a load balancer that passes the encrypted traffic through unopened, and, with `networkPolicy.enabled`, admit the load balancer's traffic to that port with a NetworkPolicy of your own, since the chart's admits only its own worker pod. execution-controller's certificate names `execution-controller` and its Service's in-cluster names, so the worker keeps `worker.executionController.serverName` at `execution-controller`.
