# Changelog

All notable changes to the `continuo-worker` Helm chart (`deploy/continuo-worker/`) are
documented here. Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
Each release publishes this chart with the same version as the chart `continuo`, whose
worker it installs alone. Its `version` follows semver against its own values contract —
see the "Helm chart versioning" section of the repository's `AGENTS.md`. A change to the
library chart both charts render the worker from (`deploy/continuo/charts/continuo-lib`)
is named here and in `deploy/continuo/CHANGELOG.md`.

## [Unreleased]

### Changed

- The worker tells its control plane when it created each attempt's Job and when the Job's pod got a machine, with the names of the pod and the machine (`spec.nodeName`). It needs no new Kubernetes permission. Its clock offset (`continuo_worker_local_clock_offset_seconds`) no longer counts the network's delay. The worker protocol moves to version 17, so upgrade the worker together with its control plane: a control plane of this release refuses a worker of an earlier one, naming the version to upgrade to. No value changes. Same as the chart `continuo`. PATCH.

## [0.27.0] - 2026-12-23

**TL;DR**

- A Job starts its work sooner. In continuo's own benchmark, with the worker beside its control plane, the step that copies a Job's files into its pod fell from 1.35 s to 0.10 s for small nodes, and from 1.83 s to 0.53 s with a 47.6 MB parse cache.
- The default validation image is continuo-python-runtime v0.22.0, the same as the control plane's.
- Upgrade the worker together with its control plane, with your own values file or `--reset-then-reuse-values`, not with `--reuse-values`: that keeps the old default `validation.imageTag: v0.21.0`, which the published chart refuses without a digest.
- No values key changes.

### Changed

- A Job that reads a file starts its main container sooner. The worker's `stage-in` step tries a blocked connection to the worker's file port again after 100 milliseconds instead of after 1 second and then 2, gives a silent network at most 500 milliseconds to open a connection (doubled each time, up to 5 seconds) and gives up on a file after 15 seconds without a connection; the `stage-out` step does the same. A new pod's first connections are blocked until the cluster's network knows the pod's address, which Kubernetes before 1.36 publishes only once the first container runs, so `stage-in` now runs right after `mask-setup` instead of before it. A Job whose required input is missing fails about a second later than before. No value changes. Same as the chart `continuo`. PATCH.
- The default `validation.imageTag` is `v0.22.0` (was `v0.21.0`): continuo-python-runtime 0.22.0, which can write telemetry spans of a Python node's queries when continuo asks for them, which this version does not. Projects need no change. Same as the chart `continuo`. MINOR.

## [0.26.0] - 2026-12-21

**TL;DR**

- First release of the chart `continuo-worker`: continuo's worker alone, for the cluster where your data lives. It connects out to a control plane that the chart `continuo` 0.26.0 installs, and it needs no inbound connection.
- Install it with the control plane's address, the tenant's registration token and the worker certificate authority, a logs bucket, and the list of where Job pods may connect (`deploy/continuo-worker/README.md`).
- Upgrade the worker together with its control plane: a worker of another version refuses every Job that uses a secret role (#1262).
- The default validation image is continuo-python-runtime v0.21.0 (DuckDB 2.0.1).

### Added

- The worker measures its file folder against `worker.files.diskSizeLimit` and takes no new Run while the folder is nearly full, before Kubernetes evicts it for a full folder and loses the logs, failed-log copies and outputs only the folder held (`continuo-lib`). The worker gets the limit as `WORKER_FILE_DIR_SIZE_LIMIT`, the same amount as the emptyDir's `sizeLimit`, and stops at startup without it; it measures the folder every 15 seconds, and from 90% of the limit it is not ready, refusing every new Run as `worker_not_ready` naming the new check `file_folder` (the worker page's "File folder", `/ready` and `continuo_worker_check`), until the folder holds less than 75%, while the running Jobs go on. Its own metrics show the bytes of each part of the folder (`continuo_worker_file_folder_bytes{part}`: `cache`, `buffers`, `outputs`, `logs`, `failed-logs`, `other`) and the limit (`continuo_worker_file_folder_limit_bytes`), and `deploy/OBSERVABILITY.md` adds the example alert `WorkerFileFolderFilling`, at 75% for 5 minutes. `worker.files.diskSizeLimit` is no longer install-time only, and its schema refuses a limit of zero (`0Gi`), which the worker cannot measure against. While the folder is nearly full, the worker gives back the copies of inputs it keeps (`worker.files.cacheBytes`), the ones used longest ago first, until the folder holds less than 75%: the cache drops a copy only to write a new one, which a worker that takes no new Run never does, so its copies alone could otherwise keep the worker from work for good. MINOR.
- `worker.kubeClientQPS` (default 100, 1–1000) and `worker.kubeClientBurst` (default 200, 1–2000, at least the QPS): the request rate limit of the worker's Kubernetes client, which every request of the worker to its cluster's API server waits for, as `WORKER_KUBE_CLIENT_QPS` and `WORKER_KUBE_CLIENT_BURST` in the worker's environment, with the same schema and defaults as in the chart `continuo` (library chart `continuo-lib`). One attempt sends about 12 requests, so with short Jobs keep `worker.kubeClientQPS` at least 1.5 times `worker.jobCapacity`; each request is load on the cluster's API server, and the workers that share one cluster add up there. A burst below the QPS fails the render, and the worker refuses to start on a value out of range. The worker deletes the Jobs whose debugging window passed at most a tenth of `worker.kubeClientQPS` a second, beside its attempts, and records how long each request waited at the limit in `continuo_worker_kubernetes_api_throttle_seconds` (by `verb`; the alert `WorkerKubernetesClientThrottled` of `deploy/OBSERVABILITY.md` reads it).
- The chart `continuo-worker`: continuo's worker alone, for the cluster where a customer's data lives. It connects out to an existing control plane (`worker.executionController.address`, `serverName`), registers with the tenant's token and the worker certificate authority (`worker.registration.token` and `caCert`, or `existingSecret`), and installs the same worker, Job network policy and admission policy as the chart `continuo`, from the library chart `continuo-lib`: the Deployment `worker`, its Service, ServiceAccount, Role and RoleBinding, its identity and registration Secrets, its policy, settings and config ConfigMaps, the Job ServiceAccount (`worker.jobServiceAccount`), the two NetworkPolicies of the Job network (`networkPolicy.jobs.destinations`, required while `networkPolicy.enabled`), the NetworkPolicy that admits the metrics scrapers of `metrics.scrapeNamespaceSelector` to the worker and, on Kubernetes 1.30 or later, the admission policy (`worker.admissionPolicy.mode`). Every value it shares with the chart `continuo` holds the same schema and default there. The render fails, naming the value, without an address, a registration, a logs bucket (`worker.logBucket.bucket`) or a Job destination. The install notes name the warehouse grant every project's logins need. `values.example.yaml` holds every value an install sets. A release whose name YAML reads as a number or a boolean (`123`, `true`) renders it as a string in every label and selector.

### Changed

- The default `validation.imageTag` is `v0.21.0` (was `v0.20.0`): continuo-python-runtime 0.21.0, whose duckdb image runs DuckDB 2.0.1, which opens a DuckLake catalog DuckDB 1.5 wrote, and vice versa. Projects need no change. Same as the chart `continuo`. MINOR.
- The comments of `worker.files.cacheBytes` and `worker.logBucket` name the worker's file folder and its log backups, the words of `worker/GLOSSARY.md`. No value changes. PATCH.
- The worker reads each container's log once, as the container prints it, and no longer reads it again whole at the attempt's end: one pass writes the full log into the customer's bucket, gives the exit record its result block, last lines and byte total, and writes the failed-log copy onto the worker's file folder, from which a failed attempt's copy goes to execution-controller. Six containers that print 10 MB at once no longer run the worker out of its default 256Mi, and a log that passes the kubelet's 10 MiB rotation keeps its result block, last lines and byte total. An upload holds what it was written, up to one 8 MiB part, instead of 8 MiB from its first byte. The worker sets Go's soft memory limit to 90% of its container's memory limit, read from the cgroup at start; a `GOMEMLIMIT` you set wins. A run of printed rows whose rows past the first 5 take more than 1 MiB is cut in the failed-log copy before it reaches 20 rows, and a line over 1 MiB is never cut as a row. The `worker.resources` and `worker.files.diskSizeLimit` comments say what a loud log costs the worker's memory and its folder. No values change. PATCH.

### Fixed

- A full log the customer's bucket refuses keeps every byte. The worker writes each container log it follows into a log backup in its file folder as well as into the bucket, deletes the log backup once the bucket holds the log, and, when the bucket refuses a write or refuses to land the log, sends the log from its log backup once the bucket takes writes again, without opening the container's log a second time. Before, it read the log again from its first byte, which after Kubernetes rotated the log (past 10 MiB) got only the newest file, or nothing, and still called the copy complete (`customer_log_complete`). The file folder now holds each running log's backup, about the log's size, until the bucket holds the log, as the comments of `worker.files.diskSizeLimit` and `worker.logBucket` say. No values change. PATCH.
- A check Job whose container leaves a termination message with a result block's end marker inside its begin marker (`===CONTINUO_VALIDATION_RESULT_BEGIN===CONTINUO_VALIDATION_RESULT_END===`, where the two share their `===`) no longer stops the worker. Such an end marker is text, as it is in a container's log: the result block runs to the first end marker that starts after the begin marker ends. No values change.
