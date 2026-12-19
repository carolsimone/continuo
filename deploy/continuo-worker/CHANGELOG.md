# Changelog

All notable changes to the `continuo-worker` Helm chart (`deploy/continuo-worker/`) are
documented here. Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
Each release publishes this chart with the same version as the chart `continuo`, whose
worker it installs alone. Its `version` follows semver against its own values contract —
see the "Helm chart versioning" section of the repository's `AGENTS.md`. A change to the
library chart both charts render the worker from (`deploy/continuo/charts/continuo-lib`)
is named here and in `deploy/continuo/CHANGELOG.md`.

## [Unreleased]

### Added

- `worker.kubeClientQPS` (default 100, 1–1000) and `worker.kubeClientBurst` (default 200, 1–2000, at least the QPS): the request rate limit of the worker's Kubernetes client, which every request of the worker to its cluster's API server waits for, as `WORKER_KUBE_CLIENT_QPS` and `WORKER_KUBE_CLIENT_BURST` in the worker's environment, with the same schema and defaults as in the chart `continuo` (library chart `continuo-lib`). One attempt sends about 12 requests, so with short Jobs keep `worker.kubeClientQPS` at least 1.5 times `worker.jobCapacity`; each request is load on the cluster's API server, and the workers that share one cluster add up there. A burst below the QPS fails the render, and the worker refuses to start on a value out of range. The worker deletes the Jobs whose debugging window passed at most a tenth of `worker.kubeClientQPS` a second, beside its attempts, and records how long each request waited at the limit in `continuo_worker_kubernetes_api_throttle_seconds` (by `verb`; the alert `WorkerKubernetesClientThrottled` of `deploy/OBSERVABILITY.md` reads it).
- The chart `continuo-worker`: continuo's worker alone, for the cluster where a customer's data lives. It connects out to an existing control plane (`worker.executionController.address`, `serverName`), registers with the tenant's token and the worker certificate authority (`worker.registration.token` and `caCert`, or `existingSecret`), and installs the same worker, Job network policy and admission policy as the chart `continuo`, from the library chart `continuo-lib`: the Deployment `worker`, its Service, ServiceAccount, Role and RoleBinding, its identity and registration Secrets, its policy, settings and config ConfigMaps, the Job ServiceAccount (`worker.jobServiceAccount`), the two NetworkPolicies of the Job network (`networkPolicy.jobs.destinations`, required while `networkPolicy.enabled`), the NetworkPolicy that admits the metrics scrapers of `metrics.scrapeNamespaceSelector` to the worker and, on Kubernetes 1.30 or later, the admission policy (`worker.admissionPolicy.mode`). Every value it shares with the chart `continuo` holds the same schema and default there. The render fails, naming the value, without an address, a registration, a logs bucket (`worker.logBucket.bucket`) or a Job destination. The install notes name the warehouse grant every project's logins need. `values.example.yaml` holds every value an install sets. A release whose name YAML reads as a number or a boolean (`123`, `true`) renders it as a string in every label and selector.

### Changed

- The comments of `worker.files.cacheBytes` and `worker.logBucket` name the worker's file folder and its log backups, the words of `worker/GLOSSARY.md`. No value changes. PATCH.
- The worker reads each container's log once, as the container prints it, and no longer reads it again whole at the attempt's end: one pass writes the full log into the customer's bucket, gives the exit record its result block, last lines and byte total, and writes the failed-log copy onto the worker's file folder, from which a failed attempt's copy goes to execution-controller. Six containers that print 10 MB at once no longer run the worker out of its default 256Mi, and a log that passes the kubelet's 10 MiB rotation keeps its result block, last lines and byte total. An upload holds what it was written, up to one 8 MiB part, instead of 8 MiB from its first byte. The worker sets Go's soft memory limit to 90% of its container's memory limit, read from the cgroup at start; a `GOMEMLIMIT` you set wins. A run of printed rows whose rows past the first 5 take more than 1 MiB is cut in the failed-log copy before it reaches 20 rows, and a line over 1 MiB is never cut as a row. The `worker.resources` and `worker.files.diskSizeLimit` comments say what a loud log costs the worker's memory and its folder. No values change. PATCH.

### Fixed

- A check Job whose container leaves a termination message with a result block's end marker inside its begin marker (`===CONTINUO_VALIDATION_RESULT_BEGIN===CONTINUO_VALIDATION_RESULT_END===`, where the two share their `===`) no longer stops the worker. Such an end marker is text, as it is in a container's log: the result block runs to the first end marker that starts after the begin marker ends. No values change.
