# Release notes

Every continuo release is one published Helm chart
(`oci://ghcr.io/carolsimone/charts/continuo`). A single `vX.Y.Z` tag stamps the
chart `version` and its `appVersion`, so a release pins every component image to
the same tag. A version is the whole platform at that point.

Highlights are below, newest first. For the rest:

- [Chart changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md): values-contract detail such as schema changes, upgrade steps, and what a breaking change does to an existing `values.yaml`.
- [GitHub releases](https://github.com/carolsimone/continuo/releases): the full commit and PR list per version, including the dependency and CI churn left out here.

The `MAJOR` / `MINOR` / `PATCH` tag is the chart's semver against the values
contract, not the size of the release. `MAJOR` means an unmodified `values.yaml`
may not survive the upgrade, so read the changelog first. A release with large
app changes can still be a `PATCH`.

---

## 0.28.0 · 2026-12-27 · `MAJOR`

**TL;DR**

- **You see where the time of a node goes.** Each attempt has a bar: how long it waited, how long it ran, and how much of that was continuo, Kubernetes, dbt or Python, and the warehouse. You also see its CPU time, its memory and its queries, but never their SQL. It is on the run page, on the node page, in the new **Performance** tab of a schedule, and in the CLI (`continuo run attempts`, `continuo run queries`). [Where a node's time goes](https://github.com/carolsimone/continuo/blob/main/docs/where-a-nodes-time-goes.md) explains the parts.
- **A running node shows these numbers live,** about every second.
- **Your own monitoring tool can get the same numbers,** as OpenTelemetry spans. This is off until you set it: see [node telemetry export](https://github.com/carolsimone/continuo/blob/main/docs/node-telemetry-export.md).
- **A run and its nodes link to each other.** The address of a schedule's page says which run, view and filter it shows, so you can share it.
- **The chat works again with Anthropic,** the default provider. It had answered every message with an error since 0.26.0.
- **A node's log is no longer lost** on a machine that runs many pods.
- Before the upgrade you must act in three cases: you install your own dbt-commands file, you run the chart `continuo-worker`, or you have network rules or pod rules of your own. The [upgrade steps](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0280---2026-12-27) say what to do.
- On 0.25.0 or earlier, follow the [upgrade steps of 0.26.0](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0260---2026-12-21) first.
- New values, all optional: `nodeTelemetry.queryListDays`, `worker.nodeTelemetryExport.endpoint` and `worker.nodeTelemetryExport.headersSecret`.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0280---2026-12-27) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.28.0)

## 0.27.0 · 2026-12-23 · `MINOR`

**TL;DR**

- **A Job starts its work sooner.** The step that copies a Job's files into its pod waited up to 3 seconds for the cluster's network. In continuo's own benchmark it fell from 1.35 s to 0.10 s for small nodes, and from 1.83 s to 0.53 s with a 47.6 MB parse cache.
- **A node's time is its median.** One very slow run no longer hides the usual time.
- The default validation image is continuo-python-runtime v0.22.0.
- From 0.26.0 you must act in two cases only. A script that reads `avg_duration_sec` must read `median_duration_sec`. An upgrade must not use `--reuse-values`: use your own values file, or `--reset-then-reuse-values`. The [upgrade steps](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0270---2026-12-23) say why.
- On 0.25.0 or earlier, follow the [upgrade steps of 0.26.0](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0260---2026-12-21) first.
- No values key changes.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0270---2026-12-23) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.27.0)

## 0.26.0 · 2026-12-21 · `MAJOR`

**TL;DR**

- continuo has a **worker**: the one part of continuo that talks to Kubernetes. It creates every Job, follows it and reports back over one outgoing connection. The chart installs it beside execution-controller, and the new chart `continuo-worker` installs it alone in the cluster where your data lives.
- Jobs are locked down: every Job pod runs as a user that is not root, every image runs by its digest, each project's Jobs sign in with that project's own warehouse logins, and secrets are masked in every log.
- You must act before the upgrade: make each team image name its user by number (`USER 1000:1000`), have each project's CI send `image_digest`, and map every project in `worker.secretRoles`. Follow the [upgrade steps](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0260---2026-12-21) in order.
- After the upgrade, release every project once, with its image digest.
- The default validation image is continuo-python-runtime v0.21.0 (DuckDB 2.0.1).

What else is new:

- **Live output.** While a node runs, its page shows what it prints, line by line.
- **The Workers page.** Each worker's connection, version, clock and start-up checks, with a button to run the checks again, and alerts for a worker that is offline or not ready.
- **Your logs stay with you.** The worker writes every full log into your own bucket. continuo keeps only a failed attempt's log, with long runs of table rows cut to their first 5.
- **Pause the worker.** `worker.paused` stops new work in your cluster without a restart, and running Jobs finish.
- **Many tenants on one install.** Each tenant has its own workers, Job share and quotas, and its stored files are sealed with its own key.
- **Better release checks.** A changed seed is checked against its values without copying its rows, and a release whose nodes read a table production never built passes.
- **Approve a fix before it runs.** With `agentRemediation.approveBeforeCheck`, a person approves each fix's release check on the release page.
- **See a full refresh before you start it.** The UI, the command line and the chat show the plan first.
- **DuckDB.** `validation.engine: duckdb` runs continuo on DuckDB over a DuckLake.
- **Current Claude models.** The chat and agent-remediation run on Claude Haiku 5.5, Sonnet 5.5, Opus 5.5 and Fable 5.2.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0260---2026-12-21) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.26.0)

## 0.25.0 · 2026-11-28 · `MAJOR`

**TL;DR**

- continuo speaks its glossary everywhere: the release API, the UI, the command line, gRPC, events, storage, metrics and chart keys. A team's code is a **project** (`"project"` in a release), a Python project is released with kind `python`, and the checks a release passes are its **release check**.
- You must act first: check every dbt project with `continuo-contracts dbt check` (0.5.0) and release its fixes on the version you run now. An invalid dbt contract rejects the release.
- You must act: this version starts empty. Follow the [upgrade steps](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0250---2026-11-28) in order: they hold releases with maintenance mode, drain the remediation in flight and turn stream trimming off before anything is deleted. Only then drop five continuo Postgres databases, empty catalog's Neo4j graph (or point catalog at a new, empty Neo4j when the database holds anything else), and delete the Redis keys under `continuo:` and the bucket's `tenants/` objects. After the upgrade, release every project again as a bootstrap release.
- Values change: `services:` is `components:`, the Redis mode is `perComponent`, `agentRemediation.engine` is gone, and every metric carries the label `component`. Update dashboards and alerts.
- The chart ships no project map: set `projectRepos` to every project whose fixes continuo should propose.

What else is new:

- **dbt models have data contracts.** continuo builds an ODCS contract for every dbt model, seed and snapshot, catalog keeps their versions, and the node page shows them on its Data contract tab.
- **A company ontology (optional).** Release it as a project of kind `ontology` and bind models to it (`contracts.ontology.enabled`).
- **Fixes name their owner.** The release page shows who owns each node, says why a node was handed to a human, and Create PR asks the owners to review.
- **Your own remediation files.** `agentRemediation.files` loads an install's flow, type and fixture files over the built-in ones.
- **Secrets stay out.** Credentials, keys and email addresses are redacted from stored code, hand-over messages and the text sent to the model.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0250---2026-11-28) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.25.0)

## 0.24.0 · 2026-11-17 · `MINOR`

**TL;DR**

- The release kind `python` (`contract.yaml`) is no longer accepted. A Python service is released as `python-odcs`, one ODCS contract per node.
- You must act first: release every Python service as `python-odcs` before you upgrade. The upgrade stops, or release-controller refuses to start, while any service is still on `python`, and the message names the services.
- On 0.22.0 or earlier with a Python service, upgrade to 0.23.0 first: it is the first release that accepts `python-odcs`. Follow the [upgrade steps](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0240---2026-11-17).
- No values change is needed.

What else is new:

- **A run stored with the kind `python` is rejected, not promoted.** One still queued or in flight when the new version starts ends `invalid_artifact` and promotes nothing, so it cannot leave a service stuck on the kind `python`.
- **A release page shows the right stages for a `python-odcs` release.** It no longer lists a compile or a seed-build stage ahead.
- **agent-remediation refuses a non-bundle contract.** A packaged contract that is not an ODCS bundle fails the try with a finding, and nothing is submitted.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0240---2026-11-17) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.24.0)

## 0.23.0 · 2026-11-17 · `MINOR`

**TL;DR**

- A dbt model or snapshot with an owner and no tag is now a dormant node: no cron runs it, you run it by hand.
- A Python service can be released as `python-odcs`, one ODCS contract per node, and catalog keeps every version of each contract.
- The node type `ingested` is now `unknown-external`. Nodes stored as `ingested` keep working.
- You must act: check your models with no tag, upgrade with maintenance mode on, then run each dormant node whose table does not exist yet. Follow the [upgrade steps](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0230---2026-11-17).

What else is new:

- **Read a node's contract.** `continuo node contract`, `node contract-history` and `node contract-diff`, catalog's gRPC reads, and a Contract tab on the node page show the contract a node has and its versions.
- **A live contracts folder.** catalog writes `tenants/<tenant>/contracts/live/` in your bucket: one `<unique id>.odcs.yaml` per live node and an `_index.json`. `contracts.publish.server.*` puts the warehouse in each file.
- **Dormant nodes show up.** The Topology tab has a Dormant tile, and the Nodes tab lists every node of the live release with a `Dormant only` filter.
- **Pick agent-remediation's engine.** `agentRemediation.engine` is `legacy` by default. `runner` works each heal trigger as steps a restart continues.
- **A new reject reason, `upstream_clone_failed`,** when only the copies of unchanged upstream tables fail.
- The default validation image is `v0.13.0`.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0230---2026-11-17) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.23.0)

## 0.22.0 · 2026-11-14 · `MINOR`

**TL;DR**

- Tables continuo does not build now show in the DAG as grey `ingested` nodes.
- A seed load that drops its table rebuilds the views that read it in the same run, and stops on Postgres before it drops an object continuo does not own.
- You must act: hold releases with maintenance mode while you upgrade, then release every service once with `"rebaseline": true`. Follow the [upgrade steps](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0220---2026-11-14).
- A pinned `validation.imageTag` below `v0.12.0` fails the render.

What else is new:

- **Code fingerprints are complete.** A change to a macro, a hook, a function or a seed's bytes now counts, and a release that changes nothing validates nothing.
- **See what a release will reload.** The release page, `GET /api/v1/releases/<id>` and `continuo release notices` show each seed reload before it happens.
- **Name the objects a stopped load may drop.** `continuo node full-refresh … --acknowledge <schema>.<name>`, the full-refresh dialog on the node page, or the assistant.
- **A missing view shows on its node page** until its rebuild succeeds.
- **topology-controller serves metrics**, and release-controller counts releases by outcome.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0220---2026-11-14) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.22.0)

## 0.21.0 · 2026-11-06 · `MINOR`

**TL;DR**

- The Runs tab is redesigned: every schedule card has the same shape, and a failed run stands out.
- A rejected release names the nodes that failed, on the release page, in the public API and in CI.
- Upgrade through 0.20.0 first: this release no longer checks or deletes the old Redis keys. With your own Redis, apply the new Redis rules.

What else is new:

- **A guide for your own monitoring.** `deploy/OBSERVABILITY.md` lists the metrics, the Job labels and example alert rules.
- **Services wait for Postgres at startup** instead of exiting, so a deploy restarts fewer containers.
- **The schedule page and the topology page follow a run** without a reload: a new run shows within 5 seconds, and the topology page leaves `running` when the run ends.
- **The assistant answers the first question after a quiet spell** instead of failing with "turn exceeded token budget".

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0210---2026-11-06) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.21.0)

## 0.20.0 · 2026-11-05 · `MINOR`

**TL;DR**

- Services now read only the `continuo:` Redis keys, and `streams-init` deletes the old ones. Upgrade from 0.19.0, not from an older release.
- With your own Redis, apply the new Redis rules before or with the upgrade. The bundled Redis needs nothing and restarts once.
- Upgrade through this release: the next one no longer checks or deletes the old keys.

What else is new:

- **The schedule page stays usable when reads of runs fail.** It keeps what it holds, shows a notice and retries every 5 seconds, instead of "Loading run…" or a blank page.
- **run-controller answers sooner after a deploy,** so reads of runs fail for less time during an upgrade.
- **A remediation pull request links to your ui.** "View in continuo UI" opens the Remediation tab of `auth.publicUrl`, and is left out when that is empty.
- `llm.model` defaults to `claude-haiku-5-5`. An install that sets it keeps its value.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0200---2026-11-05) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.20.0)

## 0.19.0 · 2026-11-04 · `MINOR`

**TL;DR**

- Every service now signs in to Postgres and to Redis as its own login. With your own Postgres or Redis, create the logins and their Secrets **before you upgrade**: follow the steps in the changelog and `deploy/CREDENTIALS.md`. The bundled Postgres and Redis need nothing.
- Redis keys move under `continuo:`, and a new `streams-init` step creates every stream. ui users sign in once more.
- Upgrade through this release: the next one reads only the `continuo:` keys.

What else is new:

- **Credentials as files.** Every credential can be an environment variable or a file named by `<VAR>_FILE`. The Postgres and Redis passwords are read again for every new connection, so a rotated file needs no restart. `credentials.delivery: file` mounts the chart's Secrets as files, and `credentials.files` takes files your company provides (Vault Agent, a CSI volume).
- **A ServiceAccount per service.** Pull secrets go in `imagePullSecrets`, and cloud roles in `services[].serviceAccount.annotations`.
- **A credentials guide.** `deploy/CREDENTIALS.md` lists every login, its rights and how to create it.
- Finished Jobs are deleted after 30 minutes (`execution.jobTTLMinutes`), and validation runs on continuo-python-runtime 0.11.0.
- The changes are breaking, and while continuo is in beta they ship as a `MINOR`.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0190---2026-11-04) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.19.0)

## 0.18.0 · 2026-11-01 · `MINOR`

**TL;DR**

- Two services have new names: `state` is now `run-controller`, and `orchestrator` is now `catalog`. Old names and settings stop working, so **this release needs a manual upgrade**: follow the steps in the changelog.
- `catalog` no longer uses Postgres, and it backs itself up to your S3 bucket every night.
- Before you upgrade: stop all runs, releases and remediation rounds, and take a Postgres dump and a Neo4j dump. The upgrade changes both in place.

What else is new:

- **catalog keeps what a release drops.** A node that leaves the live topology stays in the graph as a retired node, with its code versions, failures and fix PRs. A release that brings it back makes it live again.
- **Nightly backup.** catalog writes each tenant's graph to your bucket at 02:00 UTC and keeps the last 7. `catalog-backup` takes an export now, lists them and restores one. On an external bucket, catalog's role needs `s3:AbortMultipartUpload` on `tenants/<tenant>/backups/catalog/`. Turn it off with `catalog.backup.enabled=false`.
- **Safer cron.** A schedule whose fire keeps failing backs off, one minute doubling up to fifteen, and a schedule whose stored cron no longer parses shows in a new `continuo_schedules{state="unparsable"}` series.
- The changes are breaking, and while continuo is in beta they ship as a `MINOR`.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0180---2026-11-01) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.18.0)

## 0.17.0 · 2026-10-28 · `MINOR`

- **Schedules are data.** An operator sets a schedule's cron in the ui (**Edit cron** or **Add cron** on its card) or with `continuo schedule set-cron`; state stores it in its own database and fires it durably: one run per slot, also across restarts, and after a downtime only the latest missed slot fires. The chart carries no schedules file any more, so **every cron stops until it is set again**. `helm upgrade` deletes the `<fullname>-schedules` ConfigMap, so copy the crons out of it first; `NOTES.txt` prints a warning on upgrade.
- **Run commands run once.** state serves `run.v1.RunService`, and every command that starts a run (and a cancel by schedule) carries a `request_id`: a retry after a lost response returns the same run instead of starting a second. The ui, the CLI and the chat send one on every action.
- **A `continuo run` command group.** `run show`, `run graph`, `run attempts`, `run cancel`, `run rerun`, `run rebase-preview` and `run rebase` read and act on one run by id; `continuo schedule runs` lists a schedule's completed runs, and `continuo schedule list` now names a schedule's cron `cron` and carries its `version`.
- **Metrics.** `continuo_cron_fires_total{outcome}` counts the fires of the crons and `continuo_schedules{state}` the schedules that have one.
- **Upgrade with care.** The state migrations V52 to V56 rename and rekey the run tables and drop the schedule catalog, and the previous release's state replicas fail while the new one rolls out. Deploy with no run in flight and cancel every pending or running run once the new release has deployed; roll back only together with a database restore. Maintenance mode now also refuses schedule edits.
- The changes are breaking, and while continuo is in beta they ship as a `MINOR`.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0170---2026-10-28) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.17.0)

## 0.16.0 · 2026-10-26 · `MINOR`

- **Two runs never write one node at once.** A writing task takes the write lease on its node when state dispatches it, keeps it across retries and while it is `stopping`, and releases it when the task ends. A ready task whose node another run is writing stays `pending` and waits; the run page and the run graph show it as "waiting for node", linked to the run it waits for. A freed node goes to its oldest waiter, and a wait behind a run that is still writing is not treated as a stall.
- **The read surfaces carry the wait.** gRPC tasks, run graphs and node runs have `wait_reason`, `waiting_on_run_id` and `waiting_since`, and `continuo schedule status` and `continuo node history` print them.
- **Kubernetes client rate limit.** `execution.kubeClientQPS` (default 50) and `execution.kubeClientBurst` (default 100) set the request rate of execution-controller's client, which every Job it creates, watches and reads goes through; the library's own limit of 5 requests per second held back the reads that record how an attempt ended on wide levels.
- No values change is required. The state migration V51 runs on upgrade; runs in flight keep running, and a task already dispatched writes without a lease until it ends.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0160---2026-10-26) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.16.0)

## 0.15.0 · 2026-10-26 · `MINOR`

- **The two LLM agents reach the outside only through an egress proxy.** agent-chat and agent-remediation send their outbound traffic through `egress-proxy`, which admits a connection only to a host and port on its allowlist. The chart builds the allowlist from your settings (`llm.provider` and `llm.baseUrl`, agent-remediation's `GITHUB_BASE_URL`, `s3.endpointUrl` with an external bucket, `egress.allowedDomains`, `egress.privateDomains`), and with `networkPolicy.enabled` a NetworkPolicy drops every other outbound connection from the agents. It is on by default.
- **Addresses the agents reach directly.** An IP address the agents are given (a URL host, a gRPC address, a Postgres or Redis on a public address) is a direct destination, and `egress.directDestinations` lists more.
- **Breaking, read the changelog first.** An install whose agents reach a host that is not on the allowlist, or a Postgres or Redis on a public address, needs `egress.allowedDomains`, `egress.privateDomains` or `egress.directDestinations` before it upgrades, or `egress.enabled: false` to keep open egress. The render fails, naming the key, when an agent's `services` entry sets a proxy variable, `LLM_BASE_URL`, `S3_ENDPOINT_URL` or a literal `LLM_PROVIDER`, or when a URL host is no valid host name.
- The proxy's refusals are logged: `kubectl -n <ns> logs -l app.kubernetes.io/name=egress-proxy --tail=-1 | grep "egress denied"`. See [Outbound traffic](https://github.com/carolsimone/continuo/blob/main/deploy/README.md#outbound-traffic).

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0150---2026-10-26) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.15.0)

## 0.14.0 · 2026-10-24 · `MINOR`

- **A cancel is asynchronous.** A cancelled run goes to `cancelling` and its tasks in flight to `stopping`; execution-controller deletes each attempt's Job and reports it `stopped`, and the run then ends `cancelled`. While a run is `cancelling` it holds its schedule, so no cron fire or manual trigger creates a second run. The run page and `continuo schedule status` show the new states.
- The `schedule.cancelled:v1` stream is replaced by `run.cancelled:v1`, which names the attempts state still waits on and is sent again for them.
- Upgrade with no run active: runs in flight when this release deploys are not carried over. Cancel every pending or running run once it has deployed.
- The chart also deploys `egress-proxy`, a forward proxy with an allowlist; the agents start using it in 0.15.0.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0140---2026-10-24) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.14.0)

## 0.13.0 · 2026-10-23 · `MINOR`

- **Retries are decided by failure class.** The state service decides every attempt of every task and retries a failed one at once while the task has retries left (`runs.taskMaxRetries`, default 2); a failure by timeout, or a dispatch that cannot run, is never retried. A task shows `dispatched` and `queued` before it runs, and a run that fails without a failed task says why, for example `stalled` when nothing was in flight for 5 minutes.
- **Every task has a timeout.** Domain teams declare a node's timeout (`meta.timeout_minutes` on a dbt node, `timeout_minutes` on a Python contract entry, 1 to 10,080 minutes); a node that declares none gets `runs.taskTimeoutHours` (default 24). Kubernetes stops the Job at its timeout. A Python domain repository declares it only once both its CLI and its image base are continuo-python-runtime 0.10.0 or later, and the default `validation.imageTag` moves to `v0.10.0`. `execution.startTimeoutMinutes` (default 15) bounds how long a pod may take to start a container.
- **Attempts are visible.** The run page shows every attempt of every task, `continuo node history` carries each attempt's failure class and reason, and the node page and `continuo node list` show a node's task timeout and whether the node declares it.
- A pod that cannot start (an image it cannot pull, a missing Secret or ConfigMap) has its Job deleted and its attempt fails as a start failure, so a retry never runs beside it.
- The orchestrator's dispatch watchdog is gone: the state service fails a stalled run itself, and a healthy run waiting for a slot is no longer cancelled.
- Upgrade with no run active: runs in flight when this release deploys are not carried over, because their tasks were dispatched on a stream nothing reads any more. Turn maintenance mode on and wait for running work to finish first.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0130---2026-10-23) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.13.0)

## 0.12.0 · 2026-10-16 · `MINOR`

- **Rerun failed nodes → Latest snapshot** (a rebase) restarts a failed run from its failure on the live release. It re-runs what did not succeed, the nodes the release added and everything below them and, by default, the changed nodes upstream of what it re-runs, so a fix to the node that caused the failure is picked up. A change to a node's image alone does not count. The dialog previews the selection before you confirm: how many nodes run and why, and each changed upstream node with its last run time.
- The state service plans every run itself and starts its ready tasks in the same transaction. A trigger that cannot make a valid run is refused at once and creates no run.
- `llm.baseUrl` points the agents at an LLM server for every provider. A values file that sets `LLM_BASE_URL` through `services[].env` or `secretEnv` now fails the render: move the value to `llm.baseUrl`.
- Upgrade with no run active: on its first start, the state service cancels every pending or running run it did not plan. Turn maintenance mode on and wait for running work to finish first; `helm upgrade` prints the same note.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0120---2026-10-16) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.12.0)

## 0.11.0 · 2026-10-13 · `MINOR`

- release-controller's database drops the columns that held topologies inline. Upgrade to 0.10.0 first and let release-controller start once, then upgrade to 0.11.0 with no release in flight; the migration refuses to run otherwise and changes nothing. No values change.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0110---2026-10-13) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.11.0)

## 0.10.0 · 2026-10-13 · `MINOR`

- Messages are no longer dropped: a new service, dead-letter-controller, stores every message a consumer or an outbox gives up on, and `continuo dlq list`, `show` and `redrive` read and replay them. It also trims the Redis streams, so the `stream-reaper` CronJob is gone.
- `maintenance.enabled` puts continuo in maintenance mode: no new work starts and work already running finishes.
- Every Go service serves Prometheus metrics on `metrics.port` (default 9464). `execution.maxConcurrentJobs` caps the Jobs that run at once, and `database.pool.*` bounds each service's Postgres pool.
- Promotions travel by reference to a topology object in the bucket. With an external bucket, orchestrator and state need read access to the `tenants/` prefix.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#0100---2026-10-13) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.10.0)

## 0.9.1 · 2026-10-02 · `PATCH`

- A fresh install comes up in dependency order with no restarts: every service that uses Redis waits for it, in an init container with the bundled Redis and in code everywhere else (BYO, docker-compose). Before, the Go services waited only for their database migrations and could crash-loop if Redis started later.
- Each Go service answers its liveness probe while it waits for Redis and stays unready until startup completes.
- The datastore gates no longer fill the Postgres and MinIO bucket-init logs with errors while they wait.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#091---2026-10-02) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.9.1)

## 0.9.0 · 2026-10-02 · `MINOR`

- CD pipelines release through continuo's public URL: `POST /api/v1/releases` on the ui, authenticated with the workflow's own GitHub Actions OIDC token. Bind each service to its repository in `ciAuth.bindings`. A pipeline needs no kubeconfig, SSH key or stored secret, and polls `GET /api/v1/releases/{id}` until the release is final. See [Releasing from CI](../deploy/README.md#releasing-from-ci-github-actions).
- An operator can call the same API with a 1-hour token from the bundled Dex; the tutorial no longer port-forwards to release-controller.
- Re-submitting a release id with different content is refused with `409` instead of being silently ignored.
- release-controller and remediation receive their HTTP port under the variable they read.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#090---2026-10-02) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.9.0)

## 0.8.1 · 2026-10-01 · `PATCH`

- A fresh install no longer restarts `orchestrator` while Neo4j is still starting: it waits for Neo4j instead of exiting and relying on a pod restart.
- The state database drops the unused `task_tracker.manifest_version` column. Upgrade through 0.8.0 first; an install already on 0.8.0 is unaffected.
- Node services are listed in a stable order regardless of the database's locale.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#081---2026-10-01) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.8.1)

## 0.8.0 · 2026-10-01 · `MAJOR`

- Full refresh of a single dbt node from the node page: its table is dropped and rebuilt from scratch. Seeds always full-refresh. `dbt-commands.yaml` gains two optional keys, `full_refresh` and `seed_full_refresh`.
- New `python-api` node kind: a python script node that can read an operator-created Secret named in its contract (`secret_ref`). The chart now reserves the `continuo-api-` prefix, so a release name, `fullnameOverride` or Secret name inside it fails `helm upgrade`; read the changelog before upgrading.
- The python script node kind is `python-node`; contracts written for `python-model` keep working.
- The node run history no longer shows a Manifest column, and `continuo node history` no longer returns `manifest_version`; it was always empty. Use `image_tag`.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#080---2026-10-01) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.8.0)

## 0.7.0 · 2026-09-24 · `MINOR`

- Remediation can target your own repositories. The new `serviceRepos` value maps each service to its project root; set it and it replaces the shipped demo map, now marked example-only.
- `agent-chat` caches its prompt prefix and stops dropping tool calls when the turn budget runs low.
- CLI: `node list`, plus an optional source run id on node `trigger`, `test`, and `build`.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#070---2026-09-24) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.7.0)

## 0.6.2 · 2026-09-17 · `MINOR`

- The Run tab shows status directly. Fast tasks now register as `running` instead of jumping straight from `pending` to `succeeded`, nodes are coloured by status with a legend, and graphs draw in execution order (seeds on the left, arrows from a table to its readers).

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#062---2026-09-17) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.6.2)

## 0.6.1 · 2026-09-16 · `PATCH`

- Dashboard cleanup before go-live: dropped the misleading "topology version unknown" strip and the Flaky node column, and tidied the Runs and Nodes tabs and the schedule page.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#061---2026-09-16) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.6.1)

## 0.6.0 · 2026-09-15 · `MAJOR`

- `executor-controller` and `k8s-controller` become one `execution-controller` that settles retries in-process. Nothing in flight carries over, so upgrade only when nothing is running.
- Schedule detail redesigned: a status-first Run tab and a Topology tab, plus a grouped snapshot picker.
- Remediation now handles parse-stage failures, not just validation ones.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#060---2026-09-15) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.6.0)

## 0.5.0 · 2026-09-09 · `MAJOR`

- Remediation got a big pass. It retries a rejected release in rounds, opens one batched PR per release, and has a rebuilt tab: proposals grouped by release and round, nested attempts, status pills, a service filter, and the diff shown first. A proposal with no repository fails closed.
- Validation bind-checks dbt tests. A test that reads a column the change removed rejects the release.
- Verification runs got their own page (`/verifications/:id`) and `passed`/`failed` states, split out from releases. (Two `agentRemediation` env keys renamed to `VERIFICATION_TIMEOUT` and `VERIFICATION_POLL_INTERVAL`.)
- UI: header branding, service tiles and a pipeline timeline on release pages, an Author column on Releases, schedule Active/Inactive badges with cron and timezone, and a liveness badge.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#050---2026-09-09) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.5.0)

## 0.4.1 · 2026-08-25 · `PATCH`

- The `continuo-python-runtime-<engine>` image installs its runtime and adapters from PyPI instead of building from source. It is a drop-in change.
- The local stack moves from LocalStack to MinIO for S3, and a new walkthrough runs real dbt projects on Continuo locally. Demo repo renamed to `continuo-demo`.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#041---2026-08-25) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.4.1)

## 0.4.0 · 2026-08-23 · `MAJOR`

- Service renames: `ui-service` to `ui`, `agent-runner` to `agent-chat`, `remediation-agent` to `agent-remediation`, `manifest-controller` to `topology-controller`. Databases and images renamed to match, migrated in place (see the chart NOTES).
- New python-csv node kind across validation, remediation, the executor, and the chart. The UI shows node types with icons, a header chip, and the csv source URI.
- Network policy lets cert-manager's ACME HTTP-01 solver through when ingress and TLS are on.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#040---2026-08-23) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.4.0)

## 0.3.0 · 2026-08-21 · `MAJOR`

- Python-node remediation with shadow-release verification: proposals carry file edits, the fix prompt reads the graph and the release code bundle, and past fixes inform new ones.
- Each release's node code versions are recorded in the graph and queryable.
- A release is rejected when two models write the same warehouse table.
- The validation runner ships from the merged `continuo-python-runtime-<engine>` image. `/livez` restarts a pod whose Redis consumer has wedged, and a configurable grace period bounds shutdown.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#030---2026-08-21) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.3.0)

## 0.2.0 · 2026-08-10 · `MINOR`

- Validation renders candidate SQL in the target warehouse's dialect, so Trino stops getting Postgres SQL. `helm upgrade` restarts only the pods whose config changed.
- Security: non-root containers with tighter pod security contexts, rate-limited expensive routes, redacted startup logs, and hardened GitHub App key handling.
- The validation stack moved to the `continuo-validation` repo, pinned by the new `validation.imageTag`. Early python-node contract work landed.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#020---2026-08-10) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.2.0)

## 0.1.1 · 2026-07-29 · `PATCH`

- Multi-arch images (linux/arm64 as well as amd64).
- Trino validation engine, and an engine-agnostic dbt connection: pods read the warehouse Secret instead of assuming Postgres.
- Parse-free dbt Jobs reuse a release-proven partial-parse cache.
- Chart hardening: typed `values.schema.json` checked on lint, install, and upgrade; post-install `NOTES.txt`; this changelog and its CI gate; and a security-scanning baseline.

[Changelog](https://github.com/carolsimone/continuo/blob/main/deploy/continuo/CHANGELOG.md#011---2026-07-29) · [Release](https://github.com/carolsimone/continuo/releases/tag/v0.1.1)

## 0.1.0 · 2026-07-17

- First published chart release. It predates these notes; see `git log v0.1.0 -- .` for what it contained.

[Release](https://github.com/carolsimone/continuo/releases/tag/v0.1.0)
