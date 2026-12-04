# Changelog

All notable changes to the `continuo` Helm chart (`deploy/continuo/`) are
documented here. Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
Chart `version` follows semver against the values contract — see the "Helm
chart versioning" section of the repository's `AGENTS.md` for the exact rule
and the process for updating this file.

This changelog starts at the point it was introduced. `v0.1.0-rc.1` and
`v0.1.0` predate it — see `git log v0.1.0 -- deploy/continuo` for what
shipped in those.

## [Unreleased]

### Added

- The release API (`POST /api/v1/releases`) takes an optional `image_digest`: the digest of the image `image_tag` names, as the registry reports it after the push (`sha256:` followed by 64 lowercase hex digits; any other value is a `400`). Every Job of such a release pulls the image by that digest (`<image>@sha256:…`): its compile and seed-build legs, each task of every run on the release, and a fix's release check of it, so a tag pushed again cannot change what runs. A release without one runs its image by tag, as before. The digest travels in `release.requested:v1`, `compile.requested:v1`, `seed.build.requested:v1`, `validation.requested:v1`, `task.dispatch:v1` and the topology artifact (`image_digest`, left out when empty). The compile leg of such a release stores the production parse cache under the digest (`<project>/parse-cache/sha256-<hex>/partial_parse.msgpack`), where the image's runs read it, so two images that share a tag never share a cache. No values change.
- release-controller's database gains `release_checks.image_digests` and `production_pointers.image_digest` (migration `V2`), and run-controller's gains `topology_nodes.image_digest` (migration `V3`), which the migration Job adds on upgrade.
- The worker, a new component (image `continuo-worker`), installed beside execution-controller as the Deployment `worker` (one replica, `Recreate`), with a ServiceAccount whose Role reaches only its two Secrets, by name. It opens one connection to execution-controller's new worker port (`worker.port`, default `50057`, on execution-controller's pod and Service), with mutual TLS that execution-controller ends itself; a NetworkPolicy admits only the worker to that port. At its first start the worker makes its own key and registers with the standing registration token; execution-controller signs a 24-hour certificate naming the tenant and the worker, and the worker keeps both in `<release>-worker-identity`, so a restarted pod does not register again. It says Hello (its id, version, protocol and recipe versions, Job capacity and "done up to"), execution-controller answers Welcome with the epoch of the worker's lease or a refusal naming the version to upgrade to (it takes a worker of its own minor version or the one before), and both send a heartbeat every 15 seconds, execution-controller's carrying the database's clock. The worker runs no Job yet. The chart generates the worker certificate authority, execution-controller's certificate and the token once and keeps them across upgrades in `<release>-worker-pki` and `<release>-worker-registration`, unless `worker.pki.existingSecret` and `worker.registration.existingSecret` name Secrets of your own (set both or neither; one alone fails the render). New values `worker.id` (default `worker`), `worker.jobCapacity` (default `50`), `worker.port` and `worker.resources`; the shared ConfigMap gains `CONTINUO_VERSION` (the chart's appVersion). An unmodified values file installs the worker with no other change. An install that mirrors images mirrors `continuo-worker` too.
- execution-controller's database gains `worker_connections` (migration `V3`), one row per worker: the execution-controller pod that holds its connection, the epoch, until when the lease holds, when it connected or disconnected, the connection's source address, "done up to", and its readiness. The migration Job adds it on upgrade, and execution-controller refuses to start until it exists. `SELECT worker_id FROM worker_connections WHERE valid_until IS NULL OR valid_until < now()` lists every worker with no working connection.
- `execution.jobServiceAccount` (`name`, default `continuo-job`; `annotations`; and `imagePullSecrets`, which replaces the top-level `imagePullSecrets` on it when set): the ServiceAccount every Job pod execution-controller creates runs under (task, validation, seed-build, compile, schema and view-probe Jobs). The chart creates it with no Role or RoleBinding, so it holds no Kubernetes permission, and with `automountServiceAccountToken: false`; execution-controller's pod specs set the same, so no Job pod holds a Kubernetes token. The name reaches execution-controller as `JOB_SERVICE_ACCOUNT` on the shared ConfigMap, which it requires at boot, so it reaches it whatever `components` list an install keeps; an upgrade with `--reuse-values` names `continuo-job`, the account the chart creates. A name longer than 63 characters (the length of a label value, which the account's `app.kubernetes.io/name` label holds), or one that is `default` or an enabled component's ServiceAccount, fails the render, since the chart creates the account itself and a component's would share that component's RoleBinding.
- `failure_reason` gains `image_user` (class `start`): an image of a Job's pod names its user by name, or runs as root, so Kubernetes cannot run it as a user other than root. The attempt's message names the container and the user and says to name the user by number.
- `agentRemediation.approveBeforeCheck` (default `false`): a person approves each fix's release check before it runs code no person has read. While it is `true`, a try whose drafts passed every check waits, with no deadline, and the release page shows the draft, its diff and its rationale with **Run the check** and **Reject**. Run the check runs the release check as before; Reject ends the remediation and hands its nodes to their owners with the new handover reason `check_rejected`. It reaches agent-remediation as `AGENT_REMEDIATION_APPROVE_BEFORE_CHECK` on the shared ConfigMap, and a value that is not a boolean fails the render. An unmodified values file keeps the default, so nothing changes.
- agent-remediation's `remediation.v1.RemediationFixes` gains `AnswerCheckApproval`, and each `Fix` carries `check_approval` (the answer, who gave it and when). Its database gains the fix status `awaiting_approval`, the try status `awaiting_approval` and three `fix.check_approval*` columns (migration `V2`), which the migration Job adds on upgrade. The `handover_reason` vocabulary gains `check_rejected`.
- The ui's Full refresh dialog shows, before the operator confirms, the plan run-controller would make, as numbered steps: for a seed, the check of what reads it, the drop and load (naming a `+full_refresh: false` the full refresh overrides), the continuo views rebuilt in the same run and the nodes below that refresh only on their own schedule; for a model, its one rebuild; and why a run would be refused. It no longer says the table is rebuilt "with `--full-refresh`". A plan it cannot read (for example from a run-controller of the previous version during a rolling upgrade) does not block the confirmation.
- run-controller's `run.v1.RunService` gains the read-only `PreviewSingleNodeRun`, which returns the run `StartSingleNodeRun` would create for the same request and writes nothing; maintenance mode does not refuse it.
- `continuo node full-refresh-preview <project> <schema> <table> [source-run-id]` (with `--acknowledge`) prints that plan as JSON, so the chat shows it before asking to approve `node full-refresh`.
- continuo's own `continuo-dbt` image is published with each release as `ghcr.io/carolsimone/continuo-dbt:<release tag>`. It holds `continuo-dbt`, a static program that runs one dbt command of a team's image in a copy of its project, lays a fix's overlay over the copy or adds the full refresh macro, and checks the result. A Job whose team container runs it gets a `continuo-dbt-setup` init container of that image, which copies the program into the pod (`/continuo-bin/continuo-dbt`), so a team's dbt image needs nothing of continuo's. execution-controller reads the image from `CONTINUO_DBT_IMAGE` and refuses to start without it. The chart sets it on the shared ConfigMap from `global.imageRegistry`, `global.imageRepositoryPrefix` and `global.imageTag`, like every continuo image, so it reaches execution-controller whatever `components` list an install keeps, `--reuse-values` included, and no values change is needed. An install that mirrors images mirrors this one too.
- The compile Job stores each node's compiled code as an object of its own beside the release's manifest: `<project>/<release_id>/compiled/<unique_id>.sql` (`.py` for a Python model), the text dbt writes to the node's file under its target path's `compiled/` folder. No values change; the objects are kept like the manifest.
- `failure_reason` gains `seed_load_macro_conflict` (the project defines its own `seed` materialization for `trino`), `seed_table_replace_unsupported` (the seed's catalog cannot replace a table), `seed_load_macro_unused` (dbt loaded the seed without the seed load macro, for example because the seed command ran dbt on another copy of the project) and `seed_load_refused` (continuo-dbt or the seed load macro stopped a seed's load, a Trino seed load or an operator's full refresh, before it changed the table), all of class `invalid`, so none is retried; `continuo_seed_reload_stops_total` counts all but `seed_load_macro_unused`.

### Changed

- Send `image_digest` with a release only once every pod runs this version: a component of the previous version ignores the field, so a Job it creates runs the image by tag, and a release-controller of the previous version that promotes a release writes its tag on the project's production pointer but leaves the earlier digest beside it, which would run the earlier image.
- Every Job pod runs under Kubernetes' Restricted settings, and holds no Kubernetes token. Every container drops every capability, forbids privilege escalation, carries the `RuntimeDefault` seccomp profile and `runAsNonRoot`, and sets no working folder, so it starts in the one its image names. continuo's own images (the validation runtime, s3-sidecar, continuo-dbt) run as user 65532 with a read-only root filesystem. A team's dbt image runs as the user it names with a read-only root filesystem: each dbt container writes only into scratch folders, its target (`DBT_TARGET_PATH`: in a run or seed-build pod the project's target directory, where the parse cache sits) and its log (`DBT_LOG_PATH`), and every container with a read-only root filesystem, continuo's or a team's, gets a `/tmp` of its own for temporary files. A Python node's image runs as the user it names with a writable root filesystem. The compile Job writes each dbt container's log to `/dbt-target/<container>-log`, so the rehearsal's debug log is `/dbt-target/parse-<ctx>-rehearsal-log/dbt.log`. An attempt whose Job has no pod when the start timeout passes fails `start_timeout` saying so, and that a missing Job ServiceAccount, a ResourceQuota or an admission policy keeps Kubernetes from creating one.
- An operator's full refresh of a dbt seed that sets `+full_refresh: false` (the ui's Full refresh, `continuo node full-refresh`, the chat) drops the seed's table and creates it again on Postgres, overriding the setting for that run, instead of being refused as `seed_full_refresh_disabled`. The seed's task runs the plain `seed` command of `files/dbt-commands.yaml` through `continuo-dbt`, continuo's own program, which a setup init container copies into the pod from continuo's `continuo-dbt` image (see Added), in a copy of the project to which the program adds a `should_full_refresh` macro for that seed, and rebuilds the continuo views below it. No values change, and the team's dbt image needs no change. Automatic loads keep respecting the setting, so a column change of such a seed is still refused.
- `failure_reason` gains `seed_full_refresh_macro_conflict` (the project defines its own `should_full_refresh`) and `seed_full_refresh_kept_table` (dbt kept the table), both of class `invalid`; `continuo_seed_reload_stops_total` counts the first.
- run-controller's database gains `tasks.overrides_full_refresh_setting` (migration `V2`), which the migration Job adds on upgrade.
- Each leg of a release check (compile, seed build, validation) runs for the tenant that asked for it. release-controller's leg requests (`compile.requested:v1`, `seed.build.requested:v1`, `validation.requested:v1`) carry the event envelope, naming the default tenant, and execution-controller stores the leg's attempts under the envelope's tenant and publishes the leg's results (`compile.completed:v1`, `seed.build.completed:v1`, `validation.result:v1`) with an envelope naming it. execution-controller dead-letters a leg request that names no tenant. No values change.
- execution-controller's database gains migration `V2`, which the migration Job applies on upgrade: it rewrites the leg results still waiting in its outbox so they publish with their tenant (`default`).
- Upgrade with no release check in flight, under maintenance mode: turn it on with the version you run (`helm upgrade <release> <chart> --version <the version you run> --reuse-values --set maintenance.enabled=true`), which holds every queued release and stops new remediation tries, wait until the Releases tab shows no release check in flight and the Remediation tab shows no try `generating` or `verifying` (maintenance mode still runs the release checks of fixes that tries already in progress submit), upgrade to this version with maintenance still on, and turn it off once every pod runs this version. A leg request written by a release-controller of the previous version names no tenant, so an execution-controller of this version dead-letters it, and a leg result written by an execution-controller of this version cannot be read once a pod of the previous version publishes it. Either leaves the release check unfinished, and an unfinished release check holds the release queue.
- During a rolling upgrade, an operator's full refresh of a `+full_refresh: false` seed that a run-controller of this version plans and an execution-controller of the previous version runs keeps the table: the older execution-controller does not read the new dispatch field, runs the plain `seed` command and reports success. Start such a full refresh once every execution-controller pod runs this version.
- The default validation image is `v0.17.0` (`validation.imageTag`), and agent-remediation packs a fix's Python contracts with `continuo-python-runtime` 0.17.0. That runtime creates, drops and builds only in a candidate schema (`_candidate_` followed by letters, digits or underscores), so no validation or schema Job can drop or build in a production schema; its dependents check in `report` mode exits 0 by itself, and it has the warehouse check (`VALIDATION_OP=warehouse_check`) that the worker's start-up checks will use. On Trino and DuckDB its dependents check lists every view that reads a seed through other views too (runtime 0.16.0), so a seed's release notice and the views probed after a reload can name more outside views. An unmodified values file moves to the new default, but an upgrade with `--reuse-values`, or with a copy of the previous chart's full values file, keeps the previous default `v0.15.0`, which now fails the render (see Breaking). An install that mirrors images mirrors `continuo-python-runtime-<engine>:v0.17.0` before it upgrades, since `global.imageTag` does not cover that image.
- No container that carries the warehouse login runs a shell. The compile Job's containers run the project's `compile` and `parse` commands of `files/dbt-commands.yaml` as they are, with dbt's target path in a scratch folder of the pod (`DBT_TARGET_PATH`), and the compile extras (seed hashes and headers) run in a container of the team's image of their own, without the warehouse login. Each parse context gets three containers, `parse-<ctx>` (the export), `parse-<ctx>-rehearsal` (dbt writes its debug log to a file) and `parse-<ctx>-check` (continuo's s3-sidecar image reads that log), and a failure of any of them still rejects the release `parse_rehearsal_failed`. A seed's dependents check in `report` mode runs the runner as its one plain command, relying on the runtime's own exit code, so a crash below the runner (an import error, an out-of-memory kill) now fails the seed's load or seed build instead of passing silently. No values change.
- With `validation.engine: trino`, every seed task loads its seed with continuo's seed load macro instead of dbt-trino's load, which dropped the table and created it again outside a transaction on every load. The task runs the plain `seed` command through `continuo-dbt`, continuo's own program (see Added), which adds a `seed` materialization for the `trino` adapter to a copy of the project: the load fills a staging table beside the seed (`<table>__continuo_load`) and replaces the seed's table in one `CREATE OR REPLACE TABLE … AS SELECT`, so it never drops the table, readers see the old or the new rows, and views on the seed keep working while its columns and their types stay the same. A load that is not a full refresh keeps the table's column types, and a value that does not fit fails the load and keeps the table; a load whose CSV adds, removes or renames a column is a full refresh, which takes dbt's types, or fails on a seed set to `+full_refresh: false`. An operator's full refresh of a `+full_refresh: false` seed overrides the setting on Trino too, through the same `should_full_refresh` macro. run-controller plans a Trino seed's column change and an operator's full refresh as on Postgres: `seed_full_refresh` for a seed that leaves `+full_refresh` unset (a block without that command fails the task `seed_full_refresh_undefined`), the override for a `+full_refresh: false` seed, whose automatic column change is refused `seed_full_refresh_disabled`. The plan reasons and release notices on Trino say `on Trino every load replaces the table`, and the ui's Full refresh dialog and `continuo node full-refresh-preview --human` say the table is replaced in one commit, never dropped.
- execution-controller reads `WAREHOUSE_ENGINE` (the shared ConfigMap's, from `validation.engine`) and stops at boot on an engine it does not support.
- When continuo-dbt adds a macro (an operator's full refresh of a `+full_refresh: false` seed, every seed load on Trino), a `DBT_PROJECT_DIR` the team's image sets inside its working directory is pointed at its place in the copy, so dbt loads the copy that holds the macro; one outside the working directory or naming no directory, an unreadable `dbt_project.yml` and a `macro-paths` entry outside the working directory or written as Jinja stop continuo-dbt before dbt runs, failing the task `seed_load_refused`, never retried. Every continuo-dbt run, a fix's seed build and compile included, stops before it copies anything when the image's working directory holds the workdir (a working directory of `/`): as `seed_load_refused` when it adds a macro, as a plain failure otherwise.
- During a rolling upgrade on Trino, a seed task an execution-controller of the previous version accepted and that still waits for Job capacity is loaded with dbt-trino's own load, which drops the table: the mark that gives a Job the seed load macro is set when a dispatch is accepted. Upgrade while no Trino seed task is queued, or expect those loads to drop their tables once.

### Breaking

- **A team's image must name its user by number, a number other than 0.** Every container of a team's image (a dbt or Python node's task, the compile and seed-build legs of a release check) runs with `runAsNonRoot`, and the kubelet refuses an image whose user is a name (`USER dbt`), which it cannot check is not root, or root (`USER 0`, or no `USER` at all): every attempt fails `start` `image_user`, with a message that names the container and the user. A release check of the project fails too, at its first leg, and that leg's result carries no failure reason or message, so the release page does not say why: fix the image before you upgrade. Set `USER <uid>:<gid>` in the image, for example `USER 1000:1000`; continuo-python-runtime's base images already name `65532:65532`. NOTES.txt says so on upgrade.
- **A team's dbt image runs on a read-only root filesystem.** dbt writes its target and its log into the scratch folders the pod gives it, and temporary files into a `/tmp` of its own, so a project that writes anything else inside the image while it runs fails. A dbt-commands file whose node command (`run`, `seed`, `snapshot`, `test`, `build`, `full_refresh`, `seed_full_refresh`, `seed_build`) names `--target-path`, `--log-path` or `--partial-parse-file-path`, or whose `compile` command names `--log-path`, stops execution-controller at startup, since a command-line option wins over the folders the pod gives dbt: remove them. So does a `compile.manifest_path` directly under `/` or a folder a run pod mounts itself (`/tmp`, `/dbt-logs`, `/work`, `/continuo-bin`, `/shared`), since a run pod mounts dbt's target folder at that directory.
- **Job pods run under the Job ServiceAccount (`execution.jobServiceAccount`), not the namespace's `default` one.** An install that gave the `default` ServiceAccount the pull secrets its team images need, or annotations its Job pods relied on, sets them in `execution.jobServiceAccount.imagePullSecrets` and `execution.jobServiceAccount.annotations`; with no `imagePullSecrets` of its own the Job ServiceAccount carries the top-level `imagePullSecrets`.
- **A `validation.imageTag` below `v0.17.0` fails the render.** A seed's dependents check in `report` mode runs as a plain command, and a runner older than continuo-python-runtime 0.17.0 exits 2 there when it cannot run the check, which would fail the seed's load. Set `validation.imageTag` to `v0.17.0` or later, or remove it; an upgrade with `--reuse-values`, or with a copy of the previous chart's full values file, keeps the previous default `v0.15.0`, so upgrade with `--reset-then-reuse-values` or set the tag. NOTES.txt says so on upgrade.
- **A compile or parse command that names where dbt writes stops execution-controller at startup.** The compile Job gives dbt its target path in `DBT_TARGET_PATH`, a scratch folder its other containers read, and the rehearsal's debug log in `DBT_LOG_PATH` (`DBT_LOG_LEVEL_FILE=debug`, `DBT_LOG_FILE_MAX_BYTES=0`), which its parse check reads; a command-line option would win over them. In an overridden dbt-commands file, remove `--target-path` from `compile.command`, and `--target-path`, `--partial-parse-file-path`, `--log-path`, `--log-level-file` and `--log-file-max-bytes` from `parse`. `compile.manifest_path` keeps naming the project's target directory, where a run pod finds the parse cache. A team dbt image runs dbt-core 1.5.5 or later, which reads those variables.
- **With your own bucket, the Job S3 key writes `<project>/<release>/compiled/*`.** The compile Job stores each node's compiled code there (see Added). A key scoped to the manifest and `compile-extras.json` needs `s3:PutObject` on `<project>/<release>/compiled/*` too, before you upgrade, or every compile leg fails `artifact_upload_failed` (`deploy/continuo/README.md`, "S3 access"). The chart's shared key and the bundled MinIO need nothing. NOTES.txt says so on upgrade.
- **On Trino every seed load needs a catalog that can replace a table.** With `validation.engine: trino`, every seed load runs the seed load macro (see Changed), so a Trino install upgraded with unchanged values fails a seed task when: the seed's catalog cannot replace a table, as with the Hive connector (`seed_table_replace_unsupported`); the image's working directory is `/`, its `DBT_PROJECT_DIR` or a path of the project's `macro-paths` lies outside its working directory, a path of `macro-paths` is written as Jinja, or the project directory holds no readable `dbt_project.yml` (`seed_load_refused`); or the seed command in `files/dbt-commands.yaml` names its own `--target-path`, `--no-write-json`, an absolute `--project-dir` or one outside the working directory (`malformed_dispatch`). A column change of a seed that leaves `+full_refresh` unset, and an operator's full refresh of such a seed, run `seed_full_refresh`, so a dbt-commands block without that command fails them `seed_full_refresh_undefined`, and a column change of a seed set to `+full_refresh: false`, which dbt-trino's load applied by dropping the table, is refused `seed_full_refresh_disabled` (the promote-seed run's task fails at attempt 0, and the release notice predicts `refused`). A project's own `trino__reset_csv_table`, `trino__create_csv_table` or `trino__load_csv_rows` is no longer called, since the macro takes the place of the seed materialization that calls them.

## [0.25.0] - 2026-11-28

**TL;DR**

- Breaking: an install upgrades by starting with empty databases. The migrations of five continuo databases are one baseline each, and the migration Job fails on one of them that the earlier migrations built.
- Breaking: the code a team releases is a project everywhere: the release API's `project` field, `<project>/<release_id>/…` S3 keys, the command line's `<project>` arguments, `project_name` in gRPC, events and storage, the Job variable `PROJECT_NAME`, `projectRepos` and the `projects:` key of the dbt-commands file. A data contract names its project in the property `project` (continuo-contracts 0.5.0).
- Breaking: `agentRemediation.engine` is removed and the runner is agent-remediation's only engine. `helm upgrade` fails, naming the key, when the key reaches it: from a values file that sets it, or from `--reuse-values`, even if you never set it. Upgrade without it (step 2). A try the old engine left in flight is failed when agent-remediation starts, and "Try again" starts a new round.
- Breaking: every Redis stream starts again at `:v1`, and an install upgrades with an empty Redis. The heal trigger is `heal.triggered:v1`, the result of a release's parse is `release.parsed:v1`, and no stream is retired. An install's own `rejected-release` flow file says `trigger: heal.triggered`.
- Breaking: a Python project is released with the kind `python`. The kind it was released with before is refused as an unknown kind, so every Python project's CI must post `"kind": "python"`.
- Breaking: every dbt model, seed and snapshot has an ODCS contract that continuo builds from your dbt project, and an invalid one rejects the release as `invalid_contract`. A seed whose declared columns and CSV header differ is one of them.
- Breaking: a malformed ontology binding key in `meta.continuo` rejects the release as `invalid_contract`, with the ontology switch off too, and so does `contract: {enforced: true}` on a snapshot.
- Breaking: a continuo program is a component in every name. The chart's `services:` list is `components:`, every metric series carries the label `component` instead of `service`, the Redis sign-in mode where each component has its own login is `perComponent`, and run-controller, dead-letter-controller, egress-proxy and agent-chat name themselves under the key `component` in their probe bodies. A values file that sets `services:`, or sets `credentials.redis.mode` to the old per-service value, fails the render: rename the key or the value. Update every dashboard and alert that reads the `service` label.
- Breaking: the checks a release passes before production are its release check, of a candidate release or of a fix. The stream that says a release check ended is `release_check.finished:v1`, and agent-remediation reads `RELEASE_CHECK_TIMEOUT` and `RELEASE_CHECK_POLL_INTERVAL`. With your own Redis, apply the new Redis rules with the upgrade.
- Breaking: the public API serves the release the install runs on at `GET /api/v1/live-release` (`live_release_id`). Each project's record of what production runs is its production pointer, and the tool that writes them is `seed-production-pointers`.
- Breaking: a change continuo proposes to a rejected release's code is a fix in every name. The three streams of a fix are `fix.proposed:v1`, `fix.pr_opened:v1` and `fix.pr_closed:v1`, and an install's own `rejected-release` flow file says `emits: fix.proposed`.
- Breaking: one go at fixing every failing node of a rejected release is a try, named by its round and number ("round 2, try 1"). A try is numbered from 1 in each round, a fix's release check id ends `-r<round>-t<try>` and the branch of its pull request is `remediation/<release>/round<r>/try<t>`.
- Breaking: one turn of fixing a rejected release is a round in every name (`round`), and "Try again" sends `round.requested:v1`. A type file counts the drafts a cluster gets in one try with the key `drafts`, so an install's own type files must rename `rounds` to `drafts`.
- Breaking: a run of a whole schedule started by hand is a manual run (run kind `manual`). gRPC `run.v1.RunService` serves `StartRerun`, `StartRebase` and `StartSingleNodeRun`, and the command line starts runs with `continuo schedule run` and `continuo node run`.
- Breaking: the check that lists what reads a seed's table before its load drops it is the dependents check in every name, and the release check builds a node that only feeds the changed nodes from its production shape. The validation image is continuo-python-runtime v0.15.0, and a `validation.imageTag` below it fails the render.
- Breaking: a node's published contract is its data contract. catalog serves `GetNodeDataContract`, `ListNodeDataContractVersions` and `GetNodeDataContractDiff`, the command line reads it with `continuo node data-contract`, `node data-contract-history` and `node data-contract-diff`, and the node page's tab is Data contract (`?tab=data-contract`).
- Breaking: catalog's saved copy of a tenant's graph is a backup, an earlier failure it keeps is a failure precedent, execution-controller's limit is Job capacity and a dbt model the parse leaves out is an excluded model. Six metric series are renamed: `continuo_catalog_backups_total`, `continuo_catalog_backup_duration_seconds`, `continuo_catalog_backup_bytes`, `continuo_catalog_backup_records`, `continuo_catalog_backup_last_success_timestamp_seconds` and `continuo_topology_release_excluded_models`.
- Breaking: a round's hand-over row has the status `handed_over`, a single-node run of a node as an earlier run's release holds it sends `metadata_source` `release_of_run`, and no component reads the node type `ingested` any more.
- Breaking: the chart ships no project map of its own. agent-remediation's map from each project to its dbt project folder is `projectRepos` alone, so an install that leaves it empty maps no project, and agent-remediation proposes no fix for a project until `projectRepos` names it.
- New: catalog keeps and publishes dbt contracts, and the release page shows how long the parse and the contract generation took.
- New: the release page says why each node was handed to a human, and a remediation that ends as a system failure is dead-lettered and can be redriven.
- New: an optional company ontology (`contracts.ontology.enabled`, off by default). A company releases its ontology as a project of the kind `ontology`, binds dbt models and Python contracts to it, and every release checks the bindings. With the switch off, continuo ignores the ontology.
- New: `agent-remediation` and `remediation` export `continuo_remediation_*` metrics, the release page shows each node's owner, and "Create PR" asks the owners to review the pull request.
- New: `agentRemediation.files` passes an install's own remediation flow, type and fixture files to agent-remediation, which loads them over its built-in files.
- Changed: credentials, private keys and email addresses are redacted from the code and error lines catalog stores, from the hand-over messages and from the text sent to the model.
- You must act first (steps below): run `continuo-contracts dbt check <project>` (continuo-contracts 0.5.0) on the dbt project folder of each project, fix every error line, seed headers included, and release and promote each fix before you upgrade.
- You must act (steps below): upgrade with no remediation in flight and the remediation outboxes drained. With your own Redis, apply the new Redis rules with the upgrade, not before.
- You must act first (steps below): upgrade without `agentRemediation.engine`, or the upgrade fails. Delete the key from your values file, and do not use `--reuse-values` for the upgrade to this version. If you keep your values in the release, step 2 says which command to use. Rename `services:` to `components:`, and the old per-service `credentials.redis.mode` to `perComponent`, wherever your values set them, or the upgrade fails (see Breaking). If you pin `global.imageTag`, or the `image` of a `components` entry, to an earlier version, set it to this version, or remove it, in the same upgrade: the images of an earlier version refuse `REDIS_ACL_MODE=perComponent`, the default mode, so with your own Redis the `streams-init` pre-upgrade hook fails and the upgrade stops, and with the bundled Redis `streams-init`, the ui and every Go component that reads Redis stop at startup (a `components` entry's pinned `image` stops that component). Remove `REDIS_ACL_MODE` from the `env` and `secretEnv` of every enabled `components` entry that sets it, or the render fails (see Breaking). Set `validation.imageTag` to `v0.15.0` or later, or remove it, and leave the `VALIDATION_IMAGE` of a `components` entry at `__VALIDATION_IMAGE__`, or the render fails (see Breaking). No other values change is needed: the new keys, `agentRemediation.files`, `contracts.ontology.enabled` and `contracts.ontology.baseUrl`, are optional. On 0.23.0 or earlier, upgrade to 0.24.0 first.

### Upgrade steps

1. **On 0.23.0 or earlier:** upgrade to 0.24.0 first and follow its steps (0.22.0 or earlier: to 0.23.0 first). The steps below start from 0.24.0.
2. **Upgrade without `agentRemediation.engine`, even if you never set it.** This version has no such key, and `helm upgrade` fails when the key reaches it, naming the key. A values file that sets the key carries it: delete the key there. `--reuse-values` carries it too, even when you never set it, because Helm then uses the defaults of the chart you run now, `agentRemediation.engine: legacy` among them. So do not use `--reuse-values` for the upgrade to this version. Upgrade the way you keep your values:
   - **A full values file:** upgrade with it, without the key, and with no reuse flag. If it sets `validation.imageTag` below `v0.15.0`, set it to `v0.15.0` or later or delete it, and if a `components` entry in it sets `VALIDATION_IMAGE` to an image, set it back to `__VALIDATION_IMAGE__`: the render fails on either (see Breaking).
   - **Values kept in the release:** run `helm get values <release>`. If it shows `agentRemediation.engine`, upgrade with `--reset-then-reuse-values --set agentRemediation.engine=null`, which removes the stored key. If it does not show the key, upgrade with `--reset-then-reuse-values` alone: a null for a key that nothing holds leaves `engine: null` in your values, and the schema refuses it (`additional properties 'engine' not allowed`). If it shows `services:`, or `credentials.redis.mode` set to the old per-service value, `--reset-then-reuse-values` carries them and the schema refuses them: save them as YAML with `helm get values <release> -o yaml > values.yaml` (without `-o yaml` the output starts with a `USER-SUPPLIED VALUES:` line, which the schema refuses as an unknown key), rename them there (`components:`, `perComponent`), delete `agentRemediation.engine` there if it shows, and upgrade with that file and no reuse flag instead. Take the same file route when a `components` entry it shows sets `REDIS_ACL_MODE` in its `env` or `secretEnv`: delete the variable there. If it shows `global.imageTag`, or the `image` of a `components` entry, pinned to an earlier version, set it to this version or delete it, in the file or with `--set global.imageTag=<this version>` beside `--reset-then-reuse-values`. If it shows `validation.imageTag` below `v0.15.0`, set it to `v0.15.0` or later or delete it, the same way: the render fails on an older tag (see Breaking). If a `components` entry of yours sets `VALIDATION_IMAGE` to an image, set it back to `__VALIDATION_IMAGE__` and pin the image with `validation.engine` and `validation.imageTag`: the render fails on any other value (see Breaking).

   If a `components` entry of yours sets `AGENT_REMEDIATION_ENGINE` or `AGENT_REMEDIATION_MAX_ATTEMPTS` for agent-remediation, delete it: nothing reads either variable any more, and the `tries` of the `rejected-release` flow file (3) decides how many times a fix is tried. If it sets `VERIFICATION_TIMEOUT` or `VERIFICATION_POLL_INTERVAL`, rename them to `RELEASE_CHECK_TIMEOUT` and `RELEASE_CHECK_POLL_INTERVAL`: nothing reads the old names.

   If `agentRemediation.files` holds a type file of yours, rename its `agent.rounds` to `agent.drafts`, and in a fixture of yours write the trigger's round as `round:`: agent-remediation refuses to start on a type file with `rounds`, and `remediation-check files` refuses both (see Breaking).

   If `agentRemediation.files` holds a flow file of yours, set its `trigger` to `heal.triggered`, its `gate` to `[release_check]` and the `emits` of its `pull_request` output to `fix.proposed` in the values you upgrade with: agent-remediation refuses to start on a flow with any other trigger, a gate step it does not know, or an output that emits no stream it knows (see Breaking).
3. **Check every dbt project, and release its fixes, before you upgrade.** Run `continuo-contracts dbt check <project>` (continuo-contracts 0.5.0) on the dbt project folder of each project and fix every error line, seed headers included. The check runs with `continuo-contracts` 0.5.0, the version this chart pins. It refuses `contract.enforced` on a snapshot, and it also checks the shape of the binding keys in `meta.continuo` (`entity`, `grain`, `fixed`, `filter`, and a column's `property`, `local`, `from`, `agg`, `where`, `period`), which this version reads whatever the ontology switch says. The check takes the folder's name, with `_` written `-`, as the project. When you deploy the project under another name, pass `--project <that name>`: the check fails a node of another project, as the release does (`invalid_artifact`). This version rejects a release whose dbt contract is invalid (see Breaking). Release and promote each fix on the version you run now: every release parses the production manifest of every project, not only the one it changes. So after the upgrade, one project with an invalid contract rejects the release of every other project, and two such projects block each other's fix. If you upgraded first, go back to the version you ran before with the values file you used for that version and no reuse flag (`helm upgrade <release> <chart> --version <that version> -f <that values file>`, plus `--set agentRemediation.engine=runner` if that install ran the runner), release and promote the fixes, then upgrade again. `--reuse-values` does not work here: Helm would render the old version with the values of this chart, whose new keys (`agentRemediation.files`, `contracts.ontology`) the schema of the old version refuses, and an install that ran `runner` would come back on the old default, `legacy`. Going back needs the databases of the version you go back to: this version starts with empty databases (see Breaking), and the earlier version's migrations refuse them. Keep the ontology switch off, and release no ontology, if you may go back: the version you go back to does not know the kind `ontology`. Go back the way steps 4 and 5 upgrade (maintenance mode on, no remediation in flight, the three outboxes drained), and with your own Redis apply the ACL rules of the version you go back to, since the rules of this version leave out the remediation streams that version uses. `docs/contracts.md`, "Check a dbt project in CI", says how.
4. **Upgrade with no remediation in flight.** This version starts with empty databases and an empty Redis, and every stream starts again at `:v1` (see Breaking), so a remediation in flight is lost. Do it in this order:
   1. Turn maintenance mode on and stream trimming off, on the chart version you run now: `helm upgrade <release> <chart> --version <the version you run now> --reuse-values --set maintenance.enabled=true --set streamReaper.enabled=false`. No new release starts, so no new release is rejected while you wait. The dead-letter-controller of the version you run now deletes, each time it trims, every stream it holds as retired that this version uses again (on 0.24.0, `task.status.updated:v1` and `release.promoted:v1`), with its consumer groups. Turn trimming off whatever version you run: with trimming off it deletes nothing while it still runs during the upgrade.
   2. Wait until no release is compiling, parsing, seed-building or validating, no remediation try is generating or verifying, and `remediation_outbox`, `release_controller_outbox` and `agent_remediation_outbox` hold no row with status `pending` or `scheduled`.
   3. Delete every key under the prefix `continuo:` from Redis (`FLUSHDB` on a Redis database that only continuo uses). Then run the upgrade to this version with maintenance mode still on: pass `--version <this version>` and keep `--set maintenance.enabled=true`, with your full values file, which no longer sets `agentRemediation.engine`. If you keep your values in the release, use `--reset-then-reuse-values` instead of the file, add `--set agentRemediation.engine=null` only when `helm get values <release>` shows the key, and do not use `--reuse-values`; when step 2 sent you to a saved values file, upgrade with that file and no reuse flag instead (step 2).
   4. Turn maintenance mode off and stream trimming back on: `helm upgrade <release> <chart> --version <this version> --reuse-values --set maintenance.enabled=false --set streamReaper.enabled=true` (leave out `--set streamReaper.enabled=true` if you run with trimming off).
5. **With your own Redis, apply the new rules from `deploy/redis-acl-rules.acl` with the upgrade, not before** (see Changed).
6. **To use the ontology (optional), after the upgrade.** The default, `contracts.ontology.enabled=false`, changes nothing for a project that writes no binding. To use it, set `contracts.ontology.enabled=true` (and `contracts.ontology.baseUrl` if you want absolute links), then release the ontology file as a project of the kind `ontology`. `docs/ontology.md` says how. In the CI of each project that writes bindings, add `continuo-contracts dbt check <project> --ontology <file>` for a dbt project (continuo-contracts 0.5.0) and `continuo-runtime validate <contracts> --project <name> --ontology <file>` for a Python project (`continuo-python-runtime` 0.15.0). Take the ontology file from the ontology repository, at a pinned commit.

This release adds three values keys, `agentRemediation.files`, `contracts.ontology.enabled` and `contracts.ontology.baseUrl`, with safe defaults (`{}`, `false` and empty), and it removes the key `agentRemediation.engine`. The removal is breaking: `helm upgrade` fails while `agentRemediation.engine` reaches it, from a values file that sets it or from `--reuse-values` (step 2). In the beta the chart stays 0.x, so a breaking change still ships as a `MINOR`. A values file that does not set `agentRemediation.engine` keeps working, as long as you do not upgrade with `--reuse-values`.

### Breaking

- **An install upgrades by starting with empty databases.** TL;DR: the migrations of `continuo_run_controller`, `continuo_execution`, `continuo_release`, `continuo_remediation` and `continuo_agent_remediation` are squashed into one baseline each, `V1__baseline.sql`, that builds the same tables, columns, constraints, indexes and rows. Flyway refuses one of those databases that the earlier migrations built (`Validate failed: Migration checksum mismatch for migration version 1`), so the `db-init-migrate` Job fails and the upgrade stops.
  - Before the upgrade, drop those five databases. Leave your warehouse alone. `continuo_agent_chat` and `continuo_dead_letter` can stay: their migrations did not change. With `databaseInit.enabled: true` the migration Job creates the five again; otherwise create each one empty, owned by the migration login (`deploy/CREDENTIALS.md`). The Job then migrates them and grants each login its rights, as on a new install.
  - Empty catalog's graph too, before the upgrade. catalog uses the default database of the Neo4j it connects to. With the bundled Neo4j, delete every node in batches (`MATCH (n) CALL { WITH n DETACH DELETE n } IN TRANSACTIONS OF 10000 ROWS`, run as an auto-commit statement), or give Neo4j a new volume. With `externalNeo4j`, run that delete only when the database holds nothing but this install's catalog graph: the statement deletes every node in it. When it holds anything else, leave it alone and point `externalNeo4j.uri` at a new, empty Neo4j instead. catalog creates its schema under this version's names at startup and reads no node or property an earlier version wrote, so a graph it did not build breaks its backups and drops earlier fixes from the precedents. A graph left behind also keeps the old live promotion sequence, which the empty `continuo_release` starts again at 1: catalog swaps its topology and stores contracts only for a higher one, so it would ignore every bootstrap promotion until the count passed the old value. Deleting the nodes keeps the constraints the earlier version created, which no node of this version matches; a new volume or a new Neo4j drops them too.
  - Empty continuo's own objects in the bucket too, before the upgrade: delete every object under `tenants/` (the topology artifacts and contract bundles, each tenant's live contracts folder `contracts/live/` with its `_index.json`, and catalog's backups, which this version cannot restore). The files your CI uploads under `<project>/` stay. A live folder left behind keeps the promotion sequence of the old install, which starts again at 1, so catalog skips writing the folder until a promotion passes that sequence and serves the old contracts until then. A contract bundle left behind is kept unchanged for a new release that reuses its release id.
  - After the upgrade, release every project again as a bootstrap release, and set each schedule's cron again.
  - On Postgres 18 a `NOT NULL` constraint the earlier migrations created on a table or column they renamed later kept its old name, such as `cancelled_schedules_schedule_id_not_null` on `cancelled_runs.run_id`. The baseline gives every `NOT NULL` constraint its default name. Nothing in continuo names one.
  - release-controller no longer checks at startup for the columns that held topologies inline, since no database built by the baseline has them. It still refuses to start on a database whose release tables are absent.
- **A team's releasable unit is a project, in every name.** TL;DR: what continuo called a service (the code a team releases as one unit) is a project in the release API, the command line, gRPC, events, storage, S3 keys, logs, the chart and the ui. Nothing reads the old names, so an install upgrades by starting empty (the entry above) and every team's CI must send the new names.
  - The release API (`POST /api/v1/releases`) takes `project`; a body that names only `service` is refused with 400 `project is required and must be a non-empty string`. A release's status and notices return `project`.
  - CI uploads to `s3://<bucket>/<project>/<release_id>/manifest.json`, `…/odcs-bundle.json` and `…/ontology.yaml`.
  - A Python project packs with continuo-python-runtime 0.15.0 (`continuo-runtime pack --project <name>`), whose bundle names `project`. A data contract names its project in the `continuo` property `project`: topology-controller pins continuo-contracts 0.5.0, which refuses `service` as `unknown_property`, and every `contract_hash` moves once. An ontology file lists `principals.projects`.
  - The command line takes `<project>` where it took `<service>` (`node run`, `test`, `build`, `full-refresh`, `history`, `versions`, `diff`, `upstream-changes`) and `--project` on `node list` and `node code-units`; its JSON says `project_name`. `release notices` says `project`.
  - gRPC: nodes and tasks carry `project_name`, `ListNodeProjects` returns `project_names`, and the release notice and remediation messages say `project`, `projects` and `pr_projects`. Node ids read `project.schema.table`.
  - The reject reason for a changed node whose upstream the candidate topology lacks is `unbuildable_cross_project_upstream`.
  - A dbt image reads the node's project from `PROJECT_NAME` (`deploy/dbt-image-contract.md`), and every Job carries the label `project_name` (kube-state-metrics: `label_project_name`; update the label allowlist and every alert that reads the Job's project label).
  - The dbt-commands file's top-level key is `projects:`. A file of yours that still says `services:` is read as having no project blocks, so its projects run plain dbt: rename the key.
  - Chart values: the map from each project to its folder in the repository is `projectRepos`, rendered as the ConfigMap `<release>-project-repos` with the data key `project_repos.yaml` and the top-level key `projects:`. agent-remediation reads it from `PROJECT_REPO_MAP_PATH` on the volume `project-repos`. `helm upgrade` fails, naming the key, on a values file that still sets the map under its old name: rename it. If you keep your own `components` list, set the variable, the volume and its mount of your agent-remediation entry to these names, or agent-remediation starts with an empty map.
  - Install remediation files: the fixture keys `project_repo_paths`, a trigger node's `project` and `other_project`, `changed_ancestors[].project` and `catalog.locations.*.project`; the cluster kind `cross_project` in a type's `match`; the built-in type `cross-project-upstream` (a `based_on` or a replacement file must name it); the cross-cluster check `edits_map_to_a_project` and its finding `edit_outside_projects`.
  - ui: the Project filter, `/api/nodes/:project/…`, `GET /api/nodes/projects` and `?project=`.
  - The read set of `docs/read-contract.md` says project: the topology artifact's `nodes[].project_name`, the contract bundle's `contracts.<id>.project` and its ontology value's `project` and `declared_projects`. Their `schema_version` stays 1: the upgrade starts empty, so no document holds the old keys. A reader of yours must read the new keys.
- **`agentRemediation.engine` is removed: the runner is agent-remediation's only engine.** TL;DR: `helm upgrade` fails, naming the key, when `agentRemediation.engine` reaches it: from a values file that sets it, or from `--reuse-values`, even if you never set it. Upgrade without it (step 2). Each heal trigger becomes a remediation that agent-remediation works as steps a restart continues. This is what `runner` did, and `legacy`, the old default, is gone.
  - The chart no longer publishes `AGENT_REMEDIATION_ENGINE` on the shared ConfigMap, and agent-remediation no longer reads it. With `--reuse-values`, Helm uses the old chart's defaults, `agentRemediation.engine: legacy` among them, and puts back a key you set once from the release's stored values. So do not upgrade with `--reuse-values`. Upgrade with your full values file, without the key, and with no reuse flag. If you keep your values in the release, run `helm get values <release>`: when it shows the key, use `--reset-then-reuse-values --set agentRemediation.engine=null`, and when it does not, use `--reset-then-reuse-values` alone, because a null for a key that nothing holds leaves `engine: null`, which the schema refuses.
  - agent-remediation no longer reads `AGENT_REMEDIATION_MAX_ATTEMPTS`. The `tries` of the `rejected-release` flow file, 3 in the built-in file, decides how many tries a round gets.
  - A try the old engine left `generating` or `verifying` is failed when agent-remediation starts, with the reason `continuo changed its remediation engine while this try was in flight; use Try again`. "Try again" on the release page starts a new round. Upgrade with no remediation in flight (step 4) and no try is left that way.
  - agent-remediation now rolls with strategy `Recreate`: during an upgrade its old pod stops before the new one starts, so the start-up step that fails the tries left in flight sees every row the old pod wrote. Its gRPC reads, the release page's remediation panel among them, are unavailable until the new pod is Ready, which takes at least 10 to 15 seconds.
  - An install that ran the old default, `legacy`, now gets what the entries below describe: a reason code for each node handed to a human, the owner of each node, a remediation that ends as a system failure dead-lettered and redrivable, model input with credentials and email addresses replaced, and its own remediation files run, not only loaded and checked. An install that already ran `runner` loses nothing: remove the key.
- **Every stream starts again at `:v1`, and three streams have new names.** TL;DR: every stream name ends in `:v1`. The heal trigger is `heal.triggered:v1`, read by the consumer groups `agent-remediation-heal-triggered` and `catalog-heal-triggered-failure-precedents`. The result of a release's parse is `release.parsed:v1`, read by `release-controller-release-parsed`. An operator's "Try again" is `round.requested:v1`, read by `remediation-round-requested`. `task.status.updated` and `release.promoted` keep their names, at `:v1`. No stream is retired, so dead-letter-controller deletes no stream key. Upgrade with an empty Redis (step 4).
  - The two remediation streams carry the envelope of the other streams: `event_id`, `tenant_id`, `occurred_at`, `producer` and `schema_version` beside the `payload`. A script that reads them must read that shape.
  - `heal.triggered:v1` is one trigger per rejected release and round, and it carries every failing node. A node the classifier judged no fix can reach is marked `unfixable`, with the reason `classifier_infra` or `classifier_unhealable_parse`. agent-remediation proposes no fix for it, and catalog keeps it out of its case base.
  - `round.requested:v1` carries the release's stored `release.rejected:v1` payload unchanged, as `rejection`, with the round beside it.
  - agent-remediation writes the new stream `remediation.handed_over:v1`: one event when a remediation ends with nodes a human must fix, each with its reason code, its message and its owner when it has one. No component reads it.
  - The `trigger` of the built-in `rejected-release` flow file is `heal.triggered`. An install file that replaces that flow must say `trigger: heal.triggered`: agent-remediation refuses to start on a flow with another trigger, naming the file and line, and so does `remediation-check files`.
  - A dead letter stored before the upgrade keeps the stream name it had. When this version has no stream of that name, `continuo dlq` refuses its redrive and says the stream is not in the streams contract. `task.status.updated:v1` and `release.promoted:v1`, which an earlier version retired, are names this version uses again: a dead letter stored under either name before it was retired can be redriven again, and its consumer dead-letters the old entry again as permanent.
- **Every dbt node continuo keeps has an ODCS contract, and an invalid one rejects the release.** TL;DR: continuo builds the contract of each dbt model, seed and snapshot from your dbt project and the tests on the node (`continuo-contracts` 0.5.0), and the release's topology reads its facts from that contract. A dbt node whose definitions make an invalid contract rejects the release as `invalid_contract`, naming the node and what is wrong. Run `continuo-contracts dbt check <project>` on the dbt project folder of each project before you upgrade (step 3).
  - A dbt test and an `unknown-external` table have no contract.
  - These reject the release as `invalid_contract`, and each rejection names the node and what is wrong:
    - A `meta.criticality` other than `REGULATORY`, `CORE` or `SECONDARY`. The parse took any value as written.
    - A `meta.timeout_minutes` that is not a whole number from 1 to 10,080, one written `30.0` or `"30"` included. It was `invalid_artifact`.
    - A `meta.owner` that holds only whitespace. The parse took it as the owner. An empty `meta.owner` still leaves the node out.
    - A first tag with more than 50 characters or with whitespace in it, and a schema with whitespace, a dot or a slash in it. dbt accepts them.
    - A node field the contracts library cannot read, such as `tags`, `fqn`, `name`, `version`, `meta.owner`, `description`, a column's `data_type`, or a `deprecation_date` that is not written `YYYY-MM-DD`. The parse took most of them as written.
    - A node whose manifest entry has no `config.materialized` or no `original_file_path`. dbt always writes both.
    - A table that the compiled SQL names, or a read the node declares in `meta.continuo.reads`, that cannot be written `<schema>.<table>`.
    - A node whose contract id is not its id in continuo. The library writes `<schema>.<table>` in lower case as one string, and continuo writes each part on its own. The two ids can differ for a capital Greek `Σ`, as in `DATAΣ.Orders`. The parse compares them and rejects a difference, and the rejection names both ids. `continuo-contracts dbt check` does not find it.
    - A seed whose declared columns and CSV header differ, in either direction and by exact name. The rejection names the seed and each column: `<column> is in the CSV header but not declared` or `<column> is declared but not in the CSV header`. A seed that declares no column is rejected for every column of its header.
    - A snapshot with `contract: {enforced: true}`. dbt does not support a contract on a snapshot: it enforces the contract on the first run and fails from the second run, so `continuo-contracts` 0.5.0 refuses the flag and the release names the snapshot. Remove the flag. A model or a seed with the flag is accepted as before.
    - A malformed ontology binding key, with the ontology switch off too, such as `meta.continuo.entity: 42`. A binding links a node to the company ontology (see Added). `continuo-contracts` 0.5.0 checks the shape of the keys `entity`, `grain`, `fixed` and `filter` of a node's `meta.continuo`, and of a column's `property`, `local`, `from`, `agg`, `where` and `period`, whatever the switch says. The parse ignored them before. `continuo-contracts dbt check` finds such a key.
  - The release reads a seed's header from `compile-extras.json`. A seed that file does not name is not compared, and the parse logs one warning per release with the number of such seeds.
  - An empty `meta.timeout_minutes` (`""`, `[]` or `{}`) reads as no timeout, and an empty `meta.criticality` as `SECONDARY`. The parse refused an empty timeout before.
  - A contract's id is the node's id, in lower case: the model `orders` in the schema `Analytics` has the contract id `analytics.orders`. The topology's schema and the warehouse relation keep the spelling your project declares.
  - One rejection names every invalid contract of the release, dbt and Python ones together. A manifest that is malformed as a whole (a `metadata.project_name` or the links of a test that are not text, a kept node or test with no `fqn`, a node that is not an object, a `compiled_code`, `raw_code` or `database` that is not text, a `depends_on` that is not an object, a `nodes` that is null, a macro, function or unit test entry that is not an object, text that UTF-8 cannot encode) is still `invalid_artifact`, and a defect of the library is `internal`. Before, such a node made the parse fail, the release request was retried and then dead-lettered, and the release got no answer.
  - Before you upgrade, run `continuo-contracts dbt check <project>` (continuo-contracts 0.5.0) on the dbt project folder of each project, fix every error line, seed headers included, and release and promote the fixes (step 3).
- **A continuo program is a component.** TL;DR: what continuo called a service (one of its own programs, such as run-controller or catalog) is a component in the chart, the metrics, the streams contract and the probe bodies. Nothing reads the old names.
  - Chart values: the list of component entries is `components:`, not `services:`. `helm upgrade` fails on a values file that still sets `services:` (the schema refuses `additional properties 'services' not allowed`): rename the key. `--reuse-values` from an earlier version carries that version's `services:` list even when you never set it, so the upgrade fails the same way: do not use it (step 2). Its entries keep their keys. A render error names an entry as `components[name=<component>]`.
  - Metrics: every series a component exports carries the label `component` (`continuo_consumer_lag{component="run-controller",…}`), not `service`. Update every Prometheus rule, recording rule and dashboard that selects or groups by `service`. The rules in `deploy/OBSERVABILITY.md` use `component`.
  - Redis: the sign-in mode where each component signs in as its own login is `credentials.redis.mode: perComponent` (`REDIS_ACL_MODE=perComponent` on the shared ConfigMap). It is the default, so most installs set nothing. A values file that sets the old per-service value fails the render, since the schema allows only `perComponent` and `shared`: write `perComponent`. `mode: shared` stays as it is. An enabled `components` entry that sets `REDIS_ACL_MODE` in its `env` or `secretEnv` fails the render too (`components[name=<component>].env sets REDIS_ACL_MODE: the chart sets it from credentials.redis.mode`), since the entry's variable would win over the shared ConfigMap's: remove it and set `credentials.redis.mode`. The images of an earlier version refuse `perComponent`, so a pinned `global.imageTag`, or a `components` entry's pinned `image`, moves to this version with the chart.
  - The generated `files/redis-acl-rules.json` names each login's component under the key `component`, and `pkg/streams/contract.yaml` names the component of a stream's consumer under `component:`. A script of yours that reads either file reads the new key. The header comment of `deploy/redis-acl-rules.acl` says one login per component. No Redis rule changes, so there is nothing to re-apply.
  - Probe bodies: run-controller, dead-letter-controller, egress-proxy and agent-chat name themselves under the key `component` instead of `service` (`/health`, `/ready`, `/livez`). A probe that checks only the status code, as the chart's do, needs no change; a script that reads the body's `service` key reads `component`. catalog's and agent-remediation's plain-text probes answer `NOT READY: N check(s) unhealthy` (catalog's `/ready`) or `NOT <kind>: N check(s) unhealthy` (catalog's `/livez`, agent-remediation's `/healthz` and `/livez`) instead of `component(s)`, and both log each failing dependency or worker under the key `check`, since component names only continuo's programs.
- **A Python project's release kind is `python`.** TL;DR: post a Python project's release with `"kind": "python"`. The bundle keeps its name, `odcs-bundle.json`.
  - `POST /api/v1/releases` and release-controller's `POST /release-checks` refuse the kind a Python project was released with before as an unknown kind: a 400 whose message holds `unknown manifest kind "<kind>" (expected "dbt", "python" or "ontology")`.
  - release-controller no longer checks at startup for a project released with the kind `python`, and no longer rejects a stored run of that kind: `python` is the kind of every Python project.
  - The release database's `manifest_kind` columns accept `dbt`, `python` and `ontology`.
- **The checks a release passes before production are its release check.** TL;DR: every name continuo gave the checks a release passes before production (compile, parse, seed build, validate) says release check, for a candidate release and for a fix alike. Nothing reads the old names.
  - Redis: the stream that says a release check ended is `release_check.finished:v1`, read by the consumer group `execution-controller-release-check-finished`. Its payload names the check with `check_id` and its kind with `check_kind` (`candidate` or `fix`). With your own Redis, apply the new rules from `deploy/redis-acl-rules.acl` with the upgrade (step 5): the logins of release-controller and execution-controller name the new stream.
  - agent-remediation's gate step is `release_check`: a flow file names it as `gate: [release_check]`, and a flow file that names the gate step by its earlier name stops agent-remediation at startup. The gate's findings carry the codes `release_check_failed` and `release_check_timed_out`.
  - agent-remediation reads `RELEASE_CHECK_TIMEOUT` (default `20m`) and `RELEASE_CHECK_POLL_INTERVAL` (default `15s`). A `components` entry whose `env` sets these two durations under their earlier names sets nothing: rename them.
  - release-controller's internal API: a fix's release check is posted to `POST /release-checks` and read at `GET /release-checks/{id}` and `GET /release-checks?verifies=<release_id>` (`{"checks": [...]}`), and the release check in flight at `GET /release-queue`. Each names the check with `check_id`, and `GET /release-queue` its kind with `check_kind`.
  - agent-remediation's gRPC `Fix` carries `release_check_id` and `release_checks` (messages `ReleaseCheck`). The ui's API answers at `/api/release-checks/:id`, `/api/releases/:id/release-checks` and `/api/release-queue`, and a fix's release check has its page at `/release-checks/<id>`.
  - The release database keeps every release check in `release_checks` (`check_id`, `check_kind`), and agent-remediation's fix rows carry `release_check_id` and `release_checks`. The install starts with empty databases (see above).
- **The release the install runs on is its live release, and each project's record of what production runs is its production pointer.** TL;DR: the public API serves the live release at `GET /api/v1/live-release`, naming it `live_release_id`. A CI script that reads the earlier route gets a 404 until it reads this one. Nothing reads the old names.
  - The public API: `GET /api/v1/live-release` answers `{"live_release_id", "node_count", "updated_at"}`. The ui's own API serves it at `GET /api/live-release` and a stored log at `GET /api/logs?key=`, both outside `/api/releases/`, so a release whose id is `live-release` or `log` opens its own page. release-controller's internal API serves the live release at `GET /live-release`.
  - The release database keeps the live release in `live_release` and each project's production pointer in `production_pointers`. The install starts with empty databases (see above).
  - Tools in the release-controller image: `seed-production-pointers` writes a production pointer for every project of the live release, replacing any the project already has (run it when a project of the live release has none), and `announce-topology --reannounce-live` and `--print-live` act on the live release's topology.
- **A change continuo proposes to a rejected release's code is a fix.** TL;DR: every name of such a change says fix, and the three streams of a fix are `fix.proposed:v1`, `fix.pr_opened:v1` and `fix.pr_closed:v1`. An install's own `rejected-release` flow file says `emits: fix.proposed` (step 2). Nothing reads the old names.
  - Redis rules: `continuo_agent_remediation` writes the three streams of a fix, and `continuo_catalog` reads `fix.pr_opened:v1` through the consumer group `catalog-fix-pr-opened-fixes` and `fix.pr_closed:v1` through `catalog-fix-pr-closed-provenance`, and their payloads name a fix with `fix_id`. No component reads `fix.proposed:v1`. With your own Redis, apply the new rules from `deploy/redis-acl-rules.acl` with the upgrade (step 5).
  - The flow file: agent-remediation refuses to start on an `output` whose `emits` names no stream of the streams contract, so a flow file of yours that replaces `rejected-release` sets `emits: fix.proposed` on its `pull_request` output, and so does `remediation-check files`.
  - agent-remediation's gRPC is `remediation.v1.RemediationFixes` (`ListFixes`, message `Fix`, `fix_id`), and catalog's precedents carry `PrecedentFix`. The release page says fix.
  - agent-remediation keeps fixes in `fix` and their pull requests in `fix_pull_request` (`fix_id`), and catalog's case base keeps them as `:Fix` nodes. catalog reads a fix's pull request only from its `:PullRequest` node. The install starts with empty databases (see above), and catalog with an empty Neo4j graph: catalog does not move a graph's earlier nodes to `:Fix`.
- **One go at fixing a rejected release is a try, numbered in its round.** TL;DR: every name of agent-remediation's tries says try, and the release page names each one by its round and number (`round 2, try 1`). Nothing reads the old names.
  - agent-remediation keeps one `fix` row per try, keyed by release, round and `try`; the number starts again at 1 in each round. A round's hand-over row, written with the status `handed_over` once its tries are spent, is try 0 and reads `round 2, hand-over`. `remediation_try` names each try by its `try` alone. The install starts with empty databases (see above).
  - agent-remediation's gRPC `Fix` and `BeginPullRequestResponse` carry `try` (`BeginPullRequestResponse` also `round`), and `fix.proposed:v1` carries `try`.
  - A fix's release check: agent-remediation posts `round` and `try` to release-controller's `POST /release-checks`, release-controller stores them in `release_checks` (`round`, `try`) and returns them on `GET /release-checks`, `GET /release-checks/{id}` and its release queue, and `release_check.finished:v1` carries both. The check's id ends `-r<round>-t<try>`, the artifacts its draft writes sit under `proposed-fix/<release>/<node>/round-<r>/try-<t>`, and the branch of its pull request is `remediation/<release>/round<r>/try<t>[/<project>]`.
  - Logs say `round` and `try` where they said `attempt`.

- **One turn of fixing a rejected release is a round, and the model's new draft is a revision.** TL;DR: one turn of fixing a rejected release, the first rejection or a "Try again", is a round in every name, and the key of a type file that counts a cluster's drafts in one try is `drafts`. An install's own type files must rename `rounds` to `drafts` (step 2).
  - Fields, columns and messages say `round`: `heal.triggered:v1`, `remediation.handed_over:v1` and `round.requested:v1` payloads, release-controller's `POST /release-checks`, `GET /releases/{id}`, `GET /release-checks`, `GET /release-checks/{id}` and its release queue, agent-remediation's gRPC `Fix` and `BeginPullRequestResponse`, and the `remediation`, `fix`, `release_checks` and `classification_decision` tables. The release's timeline records `round_started` when "Try again" starts the next round.
  - "Try again" sends `round.requested:v1`, read by the consumer group `remediation-round-requested`. The Redis rule of `continuo_release_controller` writes it and the Redis rule of `continuo_remediation` reads it: with your own Redis, apply the new rules from `deploy/redis-acl-rules.acl` with the upgrade (see Changed).
  - A type file's `agent.rounds` is `agent.drafts` (`agent: { prompt: upstream, tools: [], drafts: 3 }`), and a fixture's trigger writes its round as `round:`. agent-remediation refuses to start on a type file with `rounds`, naming the file and line, and `remediation-check files` refuses both. The built-in files say `drafts: 3`. The scenario of `remediation-check files` that refuses every draft is `drafts_spent` in its JSON report.
  - Each cluster and journal row of agent-remediation carries its `draft` number (`remediation_cluster.draft`, `remediation_step.draft`), the model call's idempotency key ends `:draft:<n>`, and a revision's request labels the earlier findings `draft <n>:`.
  - A node handed over because pre-flight refused every draft its type allows has the code `drafts_spent`, and a try that ends that way counts `drafts_spent` on `continuo_remediation_tries_total`. `continuo_remediation_drafts_total` counts each pre-flight pass of a draft. Rename these in your dashboards and alerts.

- **A run started by hand is a manual run, and every command that starts a run is Start….** TL;DR: a run of a whole schedule started by hand has the kind `manual`, and run-controller's commands, the command line and the ui say start.
  - gRPC `run.v1.RunService` serves `StartRerun`, `StartRebase` and `StartSingleNodeRun`, beside `StartRun`, with their request and response messages named the same way. A client built against the earlier names gets `UNIMPLEMENTED`. Their command records and the `command` label of `continuo_command_requests_total` say `start_rerun`, `start_rebase` and `start_single_node_run`: rename these in your dashboards and alerts.
  - A run of a whole schedule started by hand has the kind `manual` (`runs.kind`, `ListRuns`, `continuo run show`), beside `cron`, `rerun`, `rebase`, `single_node_run` and `promote_seed`. The ui shows the kinds as cron run, manual run, rerun, rebase, single-node run and promote-seed run.
  - The command line starts runs with `continuo schedule run <schedule>` and `continuo node run <project> <schema> <table> [source-run-id]`, and agent-chat's tools are `schedule_run` and `node_run`. `schedule run`, `schedule test` and `schedule build` print when they asked for the run as `requested_at`, by the clock of the machine that runs the command.
  - The ui's schedule card starts a manual run with `POST /api/schedules/:name/manual-run`, and its buttons say Start run, Start test and Start build.
  - The default first cancel reason in `files/cancel-config.json` is "Started by mistake".

- **The dependents check, and nodes built from their production shape.** TL;DR: the check, before a seed reload drops the seed's table, that lists every object reading that table is the dependents check in every name, and the validation op that builds an unchanged upstream as an empty table with its production table's columns is `build_from_prod`. continuo moves to continuo-python-runtime v0.15.0, the first validation image that knows both names, and refuses an older one.
  - A seed task's dispatch on `task.dispatch:v1` asks for the check as `dependents_check`, the final report on `task.status.updated:v1` and `seed.build.completed:v1` carry its findings as `dependents_check`, and run-controller stores them in `tasks.dependents_check` and `task_attempts.dependents_check_findings` (the install starts with empty databases, see above). gRPC `run.v1.RunService`'s `TaskAttempt` carries `dependents_check` (`DependentsCheckFindings`, each object a `DependentObject`).
  - execution-controller runs the check as the init container `dependents-check` with `VALIDATION_OP=dependents_check` and the inputs `DEPENDENTS_CHECK_MODE`, `DEPENDENTS_CHECK_ENGINE_FAMILY`, `DEPENDENTS_CHECK_ALLOWED` and `DEPENDENTS_CHECK_ACKNOWLEDGED`, and logs and the ui say dependents check.
  - The validation op is `build_from_prod` (`validation.requested:v1`, `VALIDATION_OP`, and the `validation_op` of each `per_node` entry of a validation rejection on `release.rejected:v1`). A release whose only failing nodes are such builds is rejected `upstream_build_from_prod_failed`, with the detail `Could not build <ids> from their production tables. Run them, then release again.` (`from its production table` and `Run it` for one node). remediation drops that reason, and never makes a fix for a failed `build_from_prod` node, as before.
  - `validation.imageTag` defaults to `v0.15.0`. A tag below `v0.15.0` fails the render, because that runner knows neither `dependents_check` nor `build_from_prod`: re-pin an override to `v0.15.0` or later, or drop it to track the chart's default.
  - A `components` entry that sets `VALIDATION_IMAGE` in `secretEnv`, or in `env` to anything but `__VALIDATION_IMAGE__`, fails the render, naming the entry: the image comes from `validation.engine` and `validation.imageTag` alone, so the gate sees every runner continuo starts.

- **A node's published contract is its data contract.** TL;DR: the RPCs, the commands and the node page's tab that read a node's data contract are named for it.
  - catalog's gRPC `catalog.v1.CatalogQuery` serves `GetNodeDataContract`, `ListNodeDataContractVersions` and `GetNodeDataContractDiff`, with their request and response messages named the same way. A client built against the earlier names gets `UNIMPLEMENTED`. Their NOT_FOUND errors say `has no data contract`.
  - The command line reads it with `continuo node data-contract <unique_id>`, `node data-contract-history <unique_id> [limit]` and `node data-contract-diff <unique_id> <from> <to>`, and agent-chat's tools are `node_data-contract`, `node_data-contract-history` and `node_data-contract-diff`.
  - The node page's tab is Data contract (`?tab=data-contract`), read through `GET /api/nodes/:project/:schema/:table/data-contract` and `.../data-contract/diff?from=&to=`, and a node with none says `This node has no data contract. A dbt test and an unknown-external table have none.`

- **Backup, failure precedent, Job capacity and excluded model.** TL;DR: catalog's saved copy of a tenant's graph is a backup, an earlier failure catalog keeps with its fix is a failure precedent, the number of Jobs execution-controller runs at once is its Job capacity, and a dbt model, seed or snapshot the parse leaves out is an excluded model. Six metric series have new names; change your dashboards and alerts.
  - catalog's five backup series say backup where they said export: `continuo_catalog_backups_total{outcome}`, `continuo_catalog_backup_duration_seconds`, `continuo_catalog_backup_bytes`, `continuo_catalog_backup_records{kind}` and `continuo_catalog_backup_last_success_timestamp_seconds`, with the same labels and meaning. The example alert in `deploy/OBSERVABILITY.md` and the chart README is `CatalogBackupStale`.
  - topology-controller's gauge of the models a release leaves out says excluded models where it said skipped nodes: `continuo_topology_release_excluded_models{reason}`, with the same reasons. Its log line for such a model is `candidate: model excluded`, and the release's log line counts them in the field `excluded`.
  - The operator command takes a backup with `catalog-backup take [--tenant <tenant>]`; `list` and `restore` keep their names. The tenant's backup lease is the `(:Meta {key:'backup'})` node, and a backup file is format version 2, whose header names its time `taken_at`. A backup taken before this version (format version 1) is refused for its version and cannot be restored by it; the install starts with an empty graph anyway (see above).
  - catalog's graph keeps each failure precedent as a `:FailurePrecedent` node, and reads `heal.triggered:v1` with the consumer group `catalog-heal-triggered-failure-precedents`. The Redis ACL rules name no consumer group, so this changes none of them.
  - execution-controller's logs, the chart's `execution.maxConcurrentJobs` description, the ui's title of a queued task (`waiting for Job capacity`) and the command line's help say Job capacity. The value and its key are unchanged.
- **The hand-over status, a run on an earlier release, and the last old words.** TL;DR: the status of a round's hand-over row, the metadata source of a single-node run on an earlier run's release, and every page and doc say the glossary's words.
  - A round's hand-over row, written once its tries are spent, has the status `handed_over`. agent-remediation's gRPC `Fix` and the ui read it, and `fix_status_check` in the `continuo_agent_remediation` baseline accepts it.
  - A single-node run of a node as an earlier run's release holds it sends `metadata_source` `release_of_run` to `run.v1.RunService`; the command line and the ui send it. The node page's button is "Run on an older release…".
  - A node type stored as `ingested` is no longer read as `unknown-external`: topology artifacts, run-controller's `topology_nodes` and catalog's `:Node` hold `unknown-external` only, which a reset install writes.
  - The ui and the docs say schedule, release and topology where they used other words (`retired-names.yaml` lists them): the schedule tiles, the graph card's `past run` badge and the node page's picker, whose entries are images.
- **The chart ships no project map: `projectRepos` is the whole map.** TL;DR: set `projectRepos` to every project whose fixes agent-remediation should propose, or it maps none.
  - The ConfigMap `<release>-project-repos` (data key `project_repos.yaml`, top-level key `projects:`) holds exactly the entries of `projectRepos`, and `projects: {}` while it is empty. The demo map the chart rendered for an empty `projectRepos`, which named the tutorial projects by `services/<name>` folders, is gone.
  - A project with no entry gets no fix: agent-remediation hands each of its failing nodes to a human. An install that relied on the demo map sets `projectRepos` to its own layout (for the continuo-demo-docs tutorial and continuo-demo, whose projects sit in `projects/<name>`: `projectRepos: {core: projects/core, finance: projects/finance, marketing: projects/marketing, project-py: projects/project-py}`).

### Added

- **A runner system failure is dead-lettered, and a redrive resumes it.** TL;DR: a system failure also dead-letters the remediation's heal trigger on `consumer.dead_letter:v1`, and the try's fix row's reason says so. Fix the cause, then redrive the dead letter with `continuo dlq`: the same remediation goes on from the try and step it stopped at, and a step that already finished does not run again. A redrive of a round that "Try again" already replaced starts nothing.
- **The release page says why a node was handed to a human.** TL;DR: each failing node remediation does not fix carries a reason code, and the FIX cell says what it means and what to do, with the node's own message behind `more`.
  - The codes are `tries_spent`, `unverifiable_edits`, `drafts_spent`, `declined`, `no_type`, `no_repository`, `classifier_infra` and `classifier_unhealable_parse`. Each node outcome that agent-remediation's `remediation.v1.RemediationFixes` returns carries its code as `code`.
  - A node the classifier judged unfixable is on the release page too. An infrastructure error says to run the release again.
  - A node that a step declined, that no type matches or that the classifier judged unfixable is not tried again in a later try of the same round.
- **catalog keeps every dbt contract version, and the live folder publishes dbt contracts.** TL;DR: a dbt model, seed or snapshot has contract versions in catalog like a Python node, and `continuo node data-contract`, `node data-contract-history`, `node data-contract-diff` and the Data contract tab of the node page show them. The live contracts folder has one file for each, except an ephemeral model, which makes no table. The Data contract tab of a dbt test or an `unknown-external` table says `This node has no data contract. A dbt test and an unknown-external table have none.` The contract bundle of a release holds both families, counted in `summary.by_family`.
  - topology-controller writes the contract bundle a piece at a time and keeps no generated contract once it is stored. `topology-controller/bench/README.md` gives the peak resident memory of the benchmark process on a cold release of 10,000 dbt models with 40 columns each, which holds about 80 MiB of in-memory S3 objects that a pod keeps on disk.
  - With `contracts.publish.server.host` set, the `servers` entry of a node's file in the live folder names the schema the node is declared in, such as `Analytics`, and not the lower-case schema of its contract id. The contract id, its hash and its versions do not change. catalog reads each node's schema from the topology artifact of the promotion it rewrites the folder for, so a file names it from its first write, whichever of catalog's three consumers of the promotion runs first, and a schema that changes only in case is published at once. A node that no topology promotion has reached yet takes the id's schema.
- **The release page shows how long the parse and the contract generation took.** TL;DR: under the parsing step, `parsing <s> s` and `generating contracts <s> s · <n> contracts (dbt <d>, python <p>)`. `release.parsed:v1` carries `parse_ms` and `contracts_ms` on both outcomes and `contracts_by_family` on `ok`. release-controller keeps them in three nullable columns of `release_checks` and returns them on its internal `GET /releases/{id}` only when set. The public release status names none of them.
  - `contracts_by_family` counts the contract bundle the store holds. When another parse of the release stored its bundle first, such as a redelivered request on an earlier version, the counts are that bundle's, which is the one catalog reads.
- **New labels on the topology-controller metrics.** TL;DR: `continuo_topology_stage_duration_seconds` has the stage `contract_generation`, and `continuo_topology_contract_failures_total` has the stage `generate` with the reason `manifest_shape`, and the reason `seed_header` on the stage `validate`. All of them are exported at 0 from startup. If you copied the rule `TopologyStageNearLivenessBudget` from `deploy/OBSERVABILITY.md`, add `contract_generation` to the stages it leaves out, in both expressions: this stage refreshes the liveness heartbeat after every contract.
- **An optional company ontology.** TL;DR: with `contracts.ontology.enabled=true`, a company releases its ontology, one YAML file that names its domains, its projects and the things its data is about, as a project of the kind `ontology`. dbt models and Python contracts bind to those things, and every release fills in the bindings and checks them: a binding that names a thing the ontology does not have rejects the release as `invalid_contract`. With the switch off, the default, continuo ignores the ontology. `docs/ontology.md` says what it is and how to bind a contract.
  - The new values are `contracts.ontology.enabled` (`false`) and `contracts.ontology.baseUrl` (empty), which reach the components as `ONTOLOGY_ENABLED` and `ONTOLOGY_BASE_URL` on the shared ConfigMap, so a change restarts every continuo component. topology-controller and release-controller read `ONTOLOGY_ENABLED` and each refuse to start on any value other than `true` or `false`. catalog reads `ONTOLOGY_BASE_URL` and refuses to start on a value that is not empty and not an absolute `http://` or `https://` URL with a host name, no credentials, no query, no fragment and no whitespace. The chart's schema refuses more than catalog does: an IPv6 literal, an empty port, an upper-case scheme, a host with a character other than letters, digits, `.`, `_`, `~` and `-`, and a path with a character other than letters, digits, `._~-!$&'()*+,;=:@/` and `%XX` escapes.
  - The release kind `ontology` is one file, `ontology.yaml`, uploaded to `s3://<bucket>/<project>/<release_id>/ontology.yaml`. It has no compile step, no node and nothing to validate. release-controller answers 400 for the kind while the switch is off (`kind "ontology" is accepted only when the install's ontology switch is on (contracts.ontology.enabled)`) and for a fix's release check of that kind, and 409 for a second ontology project, and for a project that changes between the kind `ontology` and a node kind. Two queued releases that change a project between the two both pass that check, and the second to come up to run is rejected `invalid_artifact` with the same text and not promoted. A release of the kind `ontology` that is queued or parsing when the switch is turned off is rejected `invalid_artifact` with the 400's text, at activation or at its parse result, and not promoted. The two `manifest_kind` constraints accept `ontology`. The public `POST /api/v1/releases` lets the kind-change conflict through to a CI token as it is, and the second-ontology conflict as `an install has one ontology project`, with the other project's name left out. Every other 409 still reads `release id already exists with different content` to a CI token.
  - With the switch on, topology-controller reads the production ontology on every release and stores each contract of a project the ontology declares filled in from it (its domain, a link to each thing it is bound to, and what the ontology knows of each bound column). With no ontology released, bindings are kept as written and nothing checks them. With the switch off, each contract is stored with no binding, and a contract that writes bindings has the hash it has without them.
  - The check runs the rules `contract`, `coverage`, `quality`, `privacy`, `access`, `order` and `drift` over every contract of the release, and the rule `ontology` over the file. An error rejects the release as `invalid_contract` and names each failing node with the rule and what it found, or, for an error that names no contract, as `invalid_artifact`. A new ontology can break the binding of a project that did not change: the release of the ontology is rejected, each failing node is a node of the other project, production keeps the old ontology, and no remediation is proposed. A warning or an information finding never rejects: it is in the contract bundle's `ontology.findings`, and the release's log line counts them (`ontology_warnings`, `ontology_information`).
  - The contract bundle's `ontology` value is `null` with the switch off. Otherwise it is `{enabled, project, release_id, sha256, declared_projects, findings}`. `docs/read-contract.md` lists it.
  - catalog records, for each contract version, the ontology it was made against (`<release id>@sha256:<hex>`), and `GetNodeDataContract` and the live folder publish it as `ontologyVersion` in the `provenance` property, only when the version has one. With `contracts.ontology.baseUrl` set, each ontology link of a published contract is the absolute address `<baseUrl>/<Thing>`. Without it the links stay `continuo-ontology:<Thing>`, and catalog's live folder keeps its settings fingerprint, so the upgrade does not rewrite every live file. A change of the base URL rewrites every file when catalog starts.
  - The release page of an ontology release has no compile step on its timeline.
  - A Python contract may write bindings. Before, any binding was an unknown property and rejected the release.
- **A producer's CI can check its bindings.** TL;DR: `continuo-contracts dbt check <project> --ontology <file>` (continuo-contracts 0.5.0) and `continuo-runtime validate <contracts> --project <name> --ontology <file>` (`continuo-python-runtime` 0.15.0) read each contract of a project against the company's ontology file and print what a release would say about its bindings. Both run the rules `contract`, `coverage`, `quality` and `privacy`, print each finding at its level and exit 1 on an error. Take the ontology file from the ontology repository, at a pinned commit. `docs/ontology.md`, "Checking bindings in CI", says how to run them.
- **New labels for the ontology on the topology-controller metrics.** TL;DR: `continuo_topology_stage_duration_seconds` has the stage `ontology`, and `continuo_topology_contract_failures_total` has the stage `ontology`, whose reason is the name of the ontology rule that found the error (`ontology`, `contract`, `coverage`, `access`, `order`, `drift`, `quality` or `privacy`). Every stage now exports every reason from startup, 120 series in all. The `ontology` stage counts in the `contracts_ms` the release page shows. If you copied the rule `TopologyStageNearLivenessBudget` from `deploy/OBSERVABILITY.md`, add `ontology` to the stages it leaves out, in both expressions: the check refreshes the liveness heartbeat after every contract.
- **A dbt project's CI can check its contracts before a release.** TL;DR: `continuo-contracts dbt check <project> --dbt <dbt>` (continuo-contracts 0.5.0) runs `dbt parse`, which needs no warehouse, and does with each model, seed and snapshot what the release does, seed headers and the project check included. `docs/contracts.md`, "Check a dbt project in CI", says what only the release checks. With `--ontology <file>` it also checks the bindings (see the ontology entry above).
- **Remediation metrics.** TL;DR: Prometheus now shows what the remediation runner does and what the classifier decides, and two alerts in `deploy/OBSERVABILITY.md` use them.
  - `agent-remediation` exports `continuo_remediation_tries_total`, `continuo_remediation_drafts_total`, `continuo_remediation_outcomes_total`, `continuo_remediation_system_failures_total`, `continuo_remediation_stage_seconds` and `continuo_remediation_model_tokens_total`, labelled by the flow and the type its remediation files name. `remediation` exports `continuo_remediation_classified_total`. `deploy/OBSERVABILITY.md` lists every label and what each series counts.
  - The new alerts are `RemediationHasNoType` (a failing node was handed over with `no_type`, which also happens for every dbt test) and `RemediationSystemFailure` (a remediation stopped and waits for a redrive).
- **Each node's owner reviews its fix.** TL;DR: agent-remediation works out each node's owner, the release page shows it, and "Create PR" asks the owners of the nodes a pull request fixes to review it.
  - The owner is the node's `meta.owner`, or the ODCS `team.name` of a Python node. A pull request body lists each owner and says whether the review was requested, refused or only listed.
  - An owner written `org/team` is asked as a team when `org` owns the pull request's repository, and a GitHub login as a user. Any other owner, the team of another organization among them, such as an email address, is listed in the body and not asked. When GitHub refuses the combined request, each owner is asked on its own and the body marks the refused ones. The pull request is opened whatever GitHub answers.
  - The GitHub App needs no new permission: **Pull requests: Read and write** already covers requesting reviewers and updating the body. A review requested from a team needs the team to have access to the repository, or GitHub refuses it.
  - The `continuo_agent_remediation` database gains a `fix.approvers` column.
- **An install's own remediation files.** TL;DR: the new optional value `agentRemediation.files` (default `{}`) passes your own flow, type and fixture files to agent-remediation, which loads them over its built-in files at startup, and every remediation runs them. The key is optional: with no files, agent-remediation loads its built-in files.
  - Each entry is one file, `<name>: <content>`. Pass each with `--set-file agentRemediation.files.<name>\.yaml=<path>`. The files become the ConfigMap `<release>-agent-remediation-files`, which agent-remediation mounts read-only at `/etc/continuo-remediation-files` (`AGENT_REMEDIATION_FILES_DIR`). Each mounted file holds the bytes you passed, its last newlines included, so its revision is your file's. The default install renders the ConfigMap with no key.
  - agent-remediation's pod template carries the ConfigMap's digest (`checksum/agent-remediation-files`), so a `helm upgrade` that changes a file rolls agent-remediation and nothing else. An upgrade with your values file or `--reset-then-reuse-values` takes this chart's `components` list, which adds the volume and the digest to agent-remediation's pod template. `--reuse-values` keeps the list of component entries of the chart the release was installed with. From a version before this one that list is `services:`, which the schema refuses, so the upgrade to this version fails with `--reuse-values` (step 2). On a later upgrade, a kept list with no `remediation-files` volume makes agent-remediation load its built-in files alone, and setting a file fails the render, saying to upgrade once with your values file or `--reset-then-reuse-values`.
  - `helm install` and `helm upgrade` fail, naming the file, on a document that does not parse as a YAML mapping, whose `kind` is not `flow`, `type` or `fixture`, or whose `version` agent-remediation does not support (it supports `1`), and on an empty document: a `---` that only blank lines or comments follow, such as a trailing `---` (`document <n> is empty`). Blank lines and comments before the first `---` are no document. A directive (`%YAML 1.1`, `%TAG`) belongs to the document the next `---` starts, as agent-remediation reads it: one that no `---` follows fails, and so does `%YAML 1.2`. A `kind` or `version` line written twice in one document fails too. The chart sees only those lines: agent-remediation and `remediation-check files` refuse every other key written twice. The schema refuses a file name that is not letters, digits, `.`, `_` and `-` ending in `.yaml` or `.yml`, or that starts with a dot.
  - agent-remediation's `components` entry gains the volume `remediation-files`, its mount and `AGENT_REMEDIATION_FILES_DIR`. If you keep your own `components` list, an entry without them keeps running the built-in files. Setting a file fails the render, saying what is wrong, unless the entry has a `remediation-files` volume with an empty `configMap.name` (`configMap: {name: ""}`, which mounts the chart's ConfigMap with its digest on the pod template; not an `emptyDir`, a ConfigMap of your own, or the chart's ConfigMap named explicitly, which gets no digest, so a changed file would not roll the pod) and a `volumeMounts` entry of it, with no `subPath`, at the folder `AGENT_REMEDIATION_FILES_DIR` names (`/etc/continuo-remediation-files` when unset). With no file set, nothing is checked.
  - On agent-remediation, a volume with an empty `configMap.name` mounts the chart ConfigMap of the volume's name: `project-repos`, or `remediation-files` while the volume is mounted at the folder `AGENT_REMEDIATION_FILES_DIR` names (`/etc/continuo-remediation-files` when unset). Any other volume, one called `remediation-files` mounted elsewhere included, mounts the project-repos ConfigMap, as before.
  - The chart README's "Remediation files" says how to keep the files, replace a built-in and check the files in CI with `remediation-check files`, and gives the `docker run` command that runs it in the agent-remediation image.
  - Remove or roll back a type of yours only when no remediation of that type is in flight: a cluster whose type the loaded files do not define fails like a step, so after five failures the remediation ends as a system failure whose reason names the type. Once the file is back, redrive its dead letter with `continuo dlq` to resume it.
  - `remediation-check files` leaves out the built-in fixture of a built-in type your `rejected-release` drops, with a warning, and fails a fixture of yours that nothing plays (one of a type no flow lists, or of a flow no file defines). A flow other than `rejected-release` is warned about at startup and by `remediation-check files`: no heal trigger runs it. `remediation-check files` plays such a flow as itself, so fixtures copied from `rejected-release` fail the scenarios it cannot handle, and plays each type in `rejected-release` when that flow lists it, else in the first flow, by name, that lists it.
  - A file at the path of a built-in file, such as `types/dbt-compile.yaml` in a folder you check with `remediation-check files`, is refused, naming both files' definitions, while what the built-in file holds stays loaded, that is while no file of yours, at that path or another, replaces it: give it another path. `remediation-check files` refuses it whatever the two files hold, a fixture at the path of a built-in type file among them; agent-remediation, which reads no fixture, refuses a flow or type file at the path of a built-in flow or type file. A file there that replaces the built-in, or one at that path while another of your files replaces the built-in, loads. The chart's files never have a built-in's path, since their names hold no `/`.

### Changed

- **Credentials and email addresses are redacted before they are stored or sent to the model.** TL;DR: a password, token, private key or email address in a project's code or in a failure's error line no longer reaches catalog's graph or a hand-over message as written, and it no longer reaches the model.
  - catalog stores every code version and every rejection's error excerpt and code with the matched text replaced by `[redacted:secret]`, `[redacted:key]` or `[redacted:email]`. A version or excerpt stored before the upgrade is not rewritten.
  - After the upgrade, catalog's first new code version of a node whose code holds a credential or an email address differs from the version stored before only by the redaction, so a diff of those two versions shows that change once.
  - The runner replaces each matched value in the text it sends the model with a numbered placeholder (`[redacted:email:1]`) and puts the value back into the file the model edits only when the code the model was shown held it. A fix that needs a value seen only in a log is handed to a human.
  - The message of every hand-over, and the detail of a node the classifier judged unfixable, is cleaned the same way, so the release page and `remediation.handed_over:v1` show `[redacted:secret]` where an error line held a credential. A node's owner is not cleaned: it is the person or team to ask for a review.
- **Redis rule changes for the streams.** TL;DR: every login's rules name the streams at `:v1` and by their new names, and agent-remediation can write the new `remediation.handed_over:v1`. With your own Redis, apply the new rules from `deploy/redis-acl-rules.acl` with the upgrade, not before: the pods still running the old version lose access to the streams they use. The bundled Redis needs nothing and restarts once, because its rules change.
  - `continuo_remediation` reads `round.requested:v1` and writes `heal.triggered:v1`.
  - `continuo_release_controller` reads `release.parsed:v1` and writes `release.promoted:v1` and `round.requested:v1`.
  - `continuo_agent_remediation` reads `heal.triggered:v1` and writes `remediation.handed_over:v1`, `fix.proposed:v1`, `fix.pr_opened:v1` and `fix.pr_closed:v1`.
  - `continuo_catalog` reads `heal.triggered:v1`, `release.promoted:v1`, `fix.pr_opened:v1` and `fix.pr_closed:v1`.
  - `continuo_topology_controller` writes `release.parsed:v1`.
  - `continuo_run_controller` reads `release.promoted:v1` and `task.status.updated:v1`.
  - `continuo_execution_controller` reads `release.promoted:v1` and writes `task.status.updated:v1`.
- **topology-controller reads the dbt node gates from continuo-contracts 0.5.0.** TL;DR: topology-controller pins `continuo-contracts` 0.5.0, which also decides which models, seeds and snapshots of a dbt manifest a release keeps, and gives each its project, schedule and table. A project team's CI that pins the same version, `continuo-contracts` 0.5.0, gets the same answer for the same node. No values change is needed.
  - For a well-formed manifest, the nodes a release keeps do not change: a node with no owner, a node tagged `local_stub` and an untagged node of an installed dbt package are still left out, in that order.
  - A node that has an owner and whose `tags`, `fqn` (its first entry must be a string), `name` or `version` has the wrong shape rejects the release `invalid_contract`. The detail names the node and the field, as in `model.shop.orders: tags must be a list of strings, got str`. A manifest whose `metadata.project_name` is not a string rejects the release `invalid_artifact`, and its detail names `manifest`. dbt writes none of these.
  - A node whose `config` is null or a list, or whose `meta` is a string, is left out as `no_owner`. An untagged node with no `fqn`, or an empty one, in a manifest whose project is known is left out as `installed_package`. Before, either failed the release.
- **The contract bundle's `source.sha256` of a dbt node that writes binding keys changes once.** TL;DR: `continuo-contracts` 0.5.0 reads the binding keys of `meta.continuo` into the contract, so a dbt node that writes any has a different `source.sha256` in its contract bundle after the upgrade, whether the ontology switch is on or off. With the switch off the stored contract holds no binding, so its `contract_hash` and its contract version do not change. No values change is needed.
- **The schema-check cache of topology-controller holds up to 100,000 documents.** TL;DR: dbt contracts share the cache with Python ones, and a cache of 10,000 would push Python contracts out on every release of a large estate. No values change is needed.
- The validation image defaults to `continuo-python-runtime-<engine>:v0.15.0`, and agent-remediation packs Python fixes with the same runtime, 0.15.0 (`continuo-runtime pack --project`, continuo-contracts 0.5.0). An install that sets `validation.imageTag` keeps its value only at `v0.15.0` or later: an older tag fails the render (see Breaking).

## [0.24.0] - 2026-11-17

**TL;DR**

- Removed: the release kind `python` (`contract.yaml`) is no longer accepted. Release every Python service as `python-odcs` before you upgrade.
- You must act first: the upgrade stops, or release-controller refuses to start, while any service is still on `python`. The message names the services.
- On 0.22.0 or earlier with a Python service, upgrade to 0.23.0 first: it is the first release that accepts `python-odcs`.
- No values change is needed.

### Upgrade steps

1. **On 0.22.0 or earlier:** upgrade to 0.23.0 first and follow its steps (0.21.0 or earlier: to 0.22.0 first). The steps below start from 0.23.0.
2. **Release every Python service as `python-odcs`**, built on continuo-python-runtime 0.13.0 or later. `docs/contracts.md`, "Moving from `contract.yaml`", says how.
3. **Upgrade with no release in flight.** A queued or running release of a service still on `python` is rejected when the new version starts (see below).
4. **If the upgrade stops, or release-controller will not start,** the migration Job's log or release-controller's log names the services (the commands are under Removed). Release them as `python-odcs`, then upgrade again.

### Removed

- **BREAKING: the release kind `python` (`contract.yaml`) is no longer accepted.** TL;DR: release every Python service as `python-odcs` on a continuo version that accepts it, then upgrade. The upgrade stops, or release-controller refuses to start, while any service is still on `python`, and the message names them.
  - topology-controller reads no `contract.yaml`. release-controller refuses a release or a verification that names the kind `python`, and the refusal says to use `python-odcs`.
  - Release migration V30 fails with `these services are still released as kind "python": <names>. Release each one as "python-odcs" (docs/contracts.md) on a continuo version that accepts it, then upgrade.` The names are sorted and separated by commas.
  - With your own database, the migration runs in the `db-init-migrate` hook Job before any pod changes, so `helm upgrade` fails on the hook and nothing rolls. The names are in that Job's log: `kubectl -n <namespace> logs -l app.kubernetes.io/name=db-init-migrate -c migrate --tail=-1`.
  - With the bundled Postgres, the Job is not a hook, so the pods roll while it fails and `helm upgrade` can still report success. release-controller on the new version refuses to start, and its log has the same message. Run `helm rollback <release>`, release the listed services as `python-odcs` on a continuo version that accepts it, then upgrade again.
  - To fix it, release each named service as `python-odcs` on a continuo version that accepts it. `docs/contracts.md`, "Moving from `contract.yaml`", says how.
  - An install on 0.22.0 or earlier with a Python service upgrades to 0.23.0 first (0.21.0 or earlier: to 0.22.0 first, then 0.23.0). 0.23.0 is the first release that accepts `python-odcs`. Release the Python services as `python-odcs` there, then upgrade to this version.
  - A run of the kind `python` that is still queued or in flight when the new version starts is rejected `invalid_artifact`, with the refusal of the kind `python` as its detail, and promotes nothing; a verification of that kind fails. Upgrade with no release in flight: turn maintenance mode on, on the version you run now (`helm upgrade <release> <chart> --version <the version you run now> --reuse-values --set maintenance.enabled=true`), let the active release finish, upgrade, then turn it off.
  - The upgrade notes and `deploy/README.md`, "Re-baseline after a fingerprint change", say the same thing: release every Python service as `python-odcs` before the upgrade, built on continuo-python-runtime 0.13.0 or later. The re-baseline steps no longer ask for a release during the freeze.
  - A run or a release stored with the kind `python` keeps its row and its history. A service already released as `python-odcs` is not affected.
  - No values change is needed. MINOR.

## [0.23.0] - 2026-11-17

**TL;DR**

- New: a dbt model or snapshot with an owner and no tag is a dormant node: no cron runs it, you run it by hand. A Python service can be released as `python-odcs`, one ODCS contract per node, and catalog keeps every contract version.
- The node type `ingested` is now `unknown-external`, and nodes stored as `ingested` keep working. A script that looks for `ingested` must look for `unknown-external`.
- You must act (steps below): check your models with no tag, upgrade with maintenance mode on, then run each dormant node whose table does not exist yet. Do not roll release-controller back afterwards.
- With your own bucket and per-pod IAM roles, grant topology-controller `s3:GetObject` on `tenants/` and `s3:ListBucket` on the bucket for that prefix first, or every release fails `internal` (agent-remediation needs the reads listed under Added). The chart's own S3 key needs nothing. No values change is needed: the new keys have safe defaults. On 0.21.0 or earlier, upgrade to 0.22.0 first.

### Upgrade steps

1. **On 0.21.0 or earlier:** upgrade to 0.22.0 first and follow its steps. The steps below start from 0.22.0.
2. **Check every model and snapshot that has an owner and no tag.** Do this before you upgrade.
   - In each dbt project, list the models and snapshots with no tag: `dbt ls --resource-type model --resource-type snapshot --select package:this --exclude "tag:*"`. After the upgrade, each one that has an owner is a dormant node of its service.
   - A model in that list may stand in for a table it does not really build: a stub with the same schema and name as another service's table, or as a table another system loads. Tag each such stub `local_stub`, or remove its owner, and release that change now: the version you run now leaves such a model out too, so production does not change.
   - A stub that stays a node claims its table. With a stub of another service's table, every release is rejected `duplicate_table`, and a run of a stub of a loaded table replaces that table.
   - Every other model or snapshot in that list must build. Production does not hold it yet, so the first release after the upgrade, whatever its service, builds it and every node below it. A broken one rejects that release and every later one until you fix it.
3. **Hold releases with maintenance mode while you upgrade.** This version names the type of a table no node builds `unknown-external`, and that name replaces `ingested`. A release-controller older than this version, 0.22.0's included, does not know the new name: when it receives a topology with `unknown-external` nodes, it sends them to validation, which stalls that release and the queue. A release that is queued or submitted while the pods roll can be parsed by the new topology-controller while the old release-controller still runs, so keep releases from starting until every pod is new. Do it in this order:
   1. Turn maintenance mode on, on the chart version you run now: `helm upgrade <release> <chart> --version <the version you run now> --reuse-values --set maintenance.enabled=true`. Do not change the chart version in this step: without `--version`, Helm pulls the latest chart, which is this release, and the pods roll before the drain. A new release is refused with HTTP 503, release-controller activates no queued release, and the releases already in progress finish. A scheduled run that comes due while maintenance mode is on is skipped, not caught up later; the comment above `maintenance:` in `deploy/continuo/values.yaml` lists what else it refuses.
   2. Wait until no release is compiling, parsing, seed-building or validating. A fix verification of a remediation attempt already in progress still activates in maintenance mode, so wait for those too.
   3. Run the upgrade to this version with maintenance mode still on: pass `--version <this version>` and keep `--set maintenance.enabled=true`, with your usual values. Its migration Job builds the index `idx_tasks_node_key_created` on run-controller's `tasks` table. run-controller cannot write a task until the index is built, so the runs in progress pause for that time. The build takes longer the more rows the `tasks` table holds, and afterwards the index adds a little work to every task insert.
   4. Turn maintenance mode off: `helm upgrade <release> <chart> --version <this version> --reuse-values --set maintenance.enabled=false`. release-controller activates the oldest queued release when it starts.

   Each change of `maintenance.enabled` restarts every continuo service. If you skip this and a release stalls, it stays in `validating` and the release queue stops. No API, CLI or UI action fails a release, so an operator has to fail that release directly in release-controller's database and then restart release-controller, which advances the queue as it starts. This has not been rehearsed.
4. **Do not roll release-controller back below this version** after a release with `unknown-external` nodes has been promoted. An older release-controller, 0.22.0's included, counts the empty service of those nodes as uncovered at activation, so no later release activates.
5. **Run each dormant node whose table does not exist yet.** A dormant node enters production with the first release after the upgrade, and no cron runs it. Run it once from its node page (the Dormant tile on the Topology tab opens their list) before you release a change to any node below it. Otherwise validation cannot copy its production table, and that release is rejected `upstream_clone_failed`.
6. **Do not roll topology-controller or release-controller back below this version once a service is released as `python-odcs`.** An older one does not know the kind and refuses every release of that service. To roll back, first release each such service as `python` again (with its `contract.yaml`), then roll back release-controller and topology-controller. Rolled back on its own, catalog keeps the contract versions it stored but records no new one until it is upgraded again.

This release adds the values keys `agentRemediation.engine`, `contracts.publish.server.host`, `contracts.publish.server.port`, `contracts.publish.server.database` and `catalog.contractHistory.retentionDays`, each with a safe default, and it ships as a `MINOR`: an unmodified values file keeps working.

### Added

- **Dormant nodes.** TL;DR: a dbt model or snapshot with an owner and no tag is now a node with no schedule. No cron runs it, except to rebuild it: any run whose load of a seed drops the seed's table rebuilds the dormant views and materialized views below that seed. You run it by hand from its node page, from its ▶ on a schedule's graph, or with `continuo node trigger`.
  - A schedule's graph shows each dormant node it reads in light grey, with a `dormant` chip and a tooltip with its last run. The last run is its newest run or full refresh, as on the Nodes tab: a test of the node is not a run of it. Its node page marks it `dormant` too.
  - `continuo schedule graph` and `continuo node list` mark each node `dormant`, and `continuo node list --dormant` lists only the dormant ones.
  - On the release page, a seed reload notice says that a dormant node below the seed refreshes only when run by hand, unless the load rebuilds it.
  - The table a dormant model writes never shows as an `unknown-external` node. The table of a model with no owner still can.
  - No values change is needed.
- **The Dormant tile.** TL;DR: when the live release has dormant nodes, the Topology tab shows a Dormant tile with their number. It opens the Nodes tab filtered to them.
- **`agentRemediation.engine` picks agent-remediation's fix proposer.** TL;DR: `legacy` (the default) keeps today's proposer, and `runner` works each heal trigger as a remediation of committed steps that a restart continues. No values change is needed.
  - The value reaches agent-remediation as `AGENT_REMEDIATION_ENGINE` on the shared ConfigMap, so it restarts every continuo service when it changes. agent-remediation refuses to start on any other value.
  - Both engines run the remediation worker, the verification poller and the sweeper, so a remediation the runner started finishes after the value is set back to `legacy`.
  - Upgrade to this version with `legacy` first, and set `runner` in a later upgrade. While the pods roll, a pod of an older version runs only the legacy verification reconciler, which does not skip the runner's attempt rows.
  - Under `runner`, the `tries` of the `rejected-release` flow file (3) sets how many attempts a release round gets. The runner does not read `AGENT_REMEDIATION_MAX_ATTEMPTS`, which only `legacy` reads, and agent-remediation logs a warning at startup when the engine is `runner` and the variable differs from the flow's `tries`.
  - A remediation the runner cannot move on is ended as a system failure, and its attempt row (generating or verifying) is failed with the reason: a step that failed five times (a gate that failed five polls in a row), a remediation that could not be loaded or could not open its next try five times in a row, and a try still drafting or checking past its deadline. A step that runs longer than ten minutes is stopped and counts as one failure, and a remediation whose step failed is retried two minutes later.
- **Python services can be released as ODCS contracts.** TL;DR: the service's CI uploads an `odcs-bundle.json` with one ODCS contract per node, and the release names the kind `python-odcs`. topology-controller reads the bundle with continuo-contracts 0.2.0, the version it pins. A service on `contract.yaml` keeps working.
  - A service on `contract.yaml` gets no fix proposals from agent-remediation (see Changed).
  - A bundle written by a newer continuo-contracts than the one topology-controller runs fails the release `invalid_artifact`, with the detail `the bundle was written by continuo-contracts <x> and this install runs <y>: upgrade continuo, or pin an older runtime`.
  - A contract that is not valid fails the release `invalid_contract`, and the rejection names every such node with each issue, as `<path>: <message>`. It is not healable: remediation proposes no fix for it. An `id` with a non-ASCII capital letter (`analytics.Ölstand`) is not valid. continuo keys the node by the id in lower case, and the issue names the file and both ids.
  - Two services that declare the same `id` are rejected `duplicate_table`, which names both services, as for any other table two services claim.
  - Every release that passes writes a contract bundle, `tenants/<tenant>/topologies/<release>/contracts.json.gz`, beside its topology artifact, and `manifest.loaded.candidate:v2` and `release.promoted:v2` carry its URI and SHA-256. The release status shows `continuo_contracts`, the version of continuo-contracts that read the release's contracts.
  - **With your own S3-compatible store, it must support conditional writes.** topology-controller creates each contract bundle with `If-None-Match: *`, so when two replicas parse one release only the first bundle is kept and both report its checksum. AWS S3 and MinIO support it. A store that ignores the header works as before. A store that refuses it stops every release at the contract bundle. A 5xx answer is retried as an outage until the store accepts the write. Any other refusal fails the release `internal`.
  - topology-controller adds the series `continuo_topology_contract_failures_total{stage,reason}`, which counts each issue of an invalid contract and each contract the library refused after its checks, and `continuo_topology_validation_cache_total{result}`, which counts the schema-check cache's hits and misses. `continuo_topology_stage_duration_seconds` gains the stages `contract_validation` (inside `python_parse`, whose time includes it), `canonical_hashing` and `contract_bundle`.
  - **With your own bucket, topology-controller needs two more grants.** It reads the bundle's key before it writes it, so that a release it parses again keeps the bundle already stored. Grant `s3:GetObject` on `tenants/` and `s3:ListBucket` on the bucket for that prefix, so a key never written reads as 404 and not 403. A 403 fails the release `internal`. The chart's own S3 key already covers `tenants/`, so an install on that key needs nothing. `deploy/continuo/README.md`, "S3 access", has the table and an IAM example.
  - **With your own bucket, agent-remediation needs two reads.** It packs a Python fix with the package list of the rejected release's image. It reads the list from the release's contract bundle or, for a release with none, from `<service>/<release>/odcs-bundle.json`. Grant `s3:GetObject` on both and `s3:ListBucket` on the bucket for `tenants/` and each Python service's prefix, so a missing bundle reads as 404 and not 403. On a 404 no fix is proposed for the node. On a 403 the remediation retries, and under `runner` ends as a system failure.
  - No values change is needed.
- **catalog keeps every version of each node's contract and writes the live contracts folder.** TL;DR: each promotion records, per node, the contract versions it carries, and catalog rewrites `tenants/<tenant>/contracts/live/` in your bucket: one `<unique id>.odcs.yaml` per live node and an `_index.json`, written last. An external catalog can read the folder.
  - A node's contract gets a version number that rises each time a promotion changes the contract, a revert to an earlier contract included.
  - catalog reads the folder's `_index.json` and writes and deletes its files. With your own bucket, its role needs `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` and `s3:ListBucket` on `tenants/<tenant>/contracts/live/`. The chart's own S3 key already covers `tenants/`.
  - catalog adds the series `continuo_catalog_contract_versions_written_total`, `continuo_catalog_live_contract_writes_total{op,outcome}` and `continuo_catalog_contracts_duration_seconds{step}`, each exported at 0 from boot.
- **`contracts.publish.server.*` puts the warehouse in the published contracts.** TL;DR: with `host` set, each file of the live folder carries a `servers` entry (`server: warehouse`, the `type`, `host`, `port`, `database` and the contract's `schema`), so a catalog tool that reads the folder can bind a contract to its table. With no host (the default) no file has one.
  - `host` and `port` are where a reader of the files reaches the warehouse. `database` is the warehouse database, and the catalog name on Trino; empty uses `validation.warehouseDatabase`. The `type` is not a value: it is `postgres` or `trino`, from `validation.engine`.
  - A `host` that is empty or only blanks is no host, and blanks around a host or a database are trimmed. With a `host`, rendering fails unless `port` is a whole number from 1 to 65535 and a database that is not blank resolves, naming the key. catalog refuses to start on the same values, and on an engine it has no type for.
  - The three reach catalog as `CONTRACTS_SERVER_HOST`, `CONTRACTS_SERVER_PORT` and `CONTRACTS_SERVER_DATABASE` on the shared ConfigMap, so a change restarts every continuo service. catalog rewrites every file of the live folder when it starts with other settings. While the catalog pods roll after such a change, a pod still on the old settings can rewrite the folder after the new pod starts. Those files keep the old entry until the next promotion, or the next catalog start, rewrites every file.
- **`catalog.contractHistory.retentionDays` bounds how long catalog keeps contract versions.** TL;DR: `0` (the default) keeps every version. Above 0, catalog deletes a version once its promotion is older than that many days, never a node's current contract or the version before it. A whole number from 0 to 36500 (100 years): rendering fails on any other value, and catalog refuses to start on it. It reaches catalog as `CONTRACT_HISTORY_RETENTION_DAYS`.
- **catalog serves a node's contract over gRPC.** TL;DR: three new reads on `catalog.v1.CatalogQuery`: `GetNodeContract` returns the contract a node has now (with its published YAML, without `servers`, when asked), `ListNodeContractVersions` lists its versions newest first, and `GetNodeContractDiff` lists the fields two versions differ at. They only read, and no values change is needed.
- **`continuo node contract`, `node contract-history` and `node contract-diff` read a node's contract.** TL;DR: three read-only commands over catalog's `GetNodeContract`, `ListNodeContractVersions` and `GetNodeContractDiff`: `node contract <unique_id>` prints the contract a node has now with its ODCS document, `node contract-history <unique_id> [limit]` lists its versions newest first, and `node contract-diff <unique_id> <from> <to>` lists the fields two versions differ at. `<unique_id>` is `<schema>.<table>`. No values change is needed.
- **The node page has a Contract tab.** TL;DR: a node's page in the UI shows its contract as YAML, every version catalog kept (each with its release and date, and "same as version N" when it repeats an earlier contract), and the fields two versions differ at. History is the first tab, and `?tab=contract` opens the Contract tab. It reads catalog's `GetNodeContract`, `ListNodeContractVersions` and `GetNodeContractDiff` through two new routes of the UI, `GET /api/nodes/:service/:schema/:table/contract` and `.../contract/diff`. No values change is needed.

### Changed

- **The default validation image is `v0.13.0`** (`validation.imageTag`). A pinned tag of `v0.12.0` or later still renders, and agent-remediation packs a proposed Python fix with `continuo-python-runtime` 0.13.0.
- **agent-remediation proposes Python fixes only for services released as `python-odcs`.** TL;DR: a Python or csv node's contract is its ODCS file under `contracts/`. A fix is packed with `continuo-runtime pack` into an `odcs-bundle.json`, and its verification run is a `python-odcs` release.
  - A service whose repository holds no `contracts/*.odcs.yaml` for the node gets no fix proposal, and agent-remediation logs `service <s> still uses contract.yaml; convert it to ODCS`. `docs/contracts.md`, "Moving from `contract.yaml`", says how to convert one.
  - No values change is needed.
- **The node type `ingested` is now `unknown-external`.** TL;DR: a table that a node reads and no node builds is still a grey node in the DAG, now of type `unknown-external`. Its chip says `external` instead of `ingested`.
  - The gRPC API, `continuo schedule graph` and every new topology artifact name the type `unknown-external`. A script that looks for `ingested` must look for `unknown-external`.
  - A node that a 0.22.0 install stored as `ingested`, in a topology artifact, in run-controller's database or in catalog's graph, reads as `unknown-external`. Nothing is migrated.
  - No values change is needed.
- **A model with an owner and no tag is validated.** TL;DR: continuo used to skip such a model. It is now a dormant node, and a release checks it like any model, so a broken one rejects the release.
  - To keep a model out of continuo, leave out its `meta.owner` or tag it `local_stub`.
  - This is only for your own dbt project. A model, seed or snapshot of an installed dbt package is left out when it has no tag, even though dbt gives it the owner of your project's top-level `+meta`. A seed like that used to reject the release `invalid_artifact`. A package's node with an owner and a tag still rejects the release `invalid_artifact`, unless it carries the tag `local_stub`. One with no owner is left out.
- **The Nodes tab lists every node of the live release.** TL;DR: a node that never ran is listed too, after the nodes that ran, with `never` and dashes. A node the live release does not hold is not listed, whatever runs it had.
  - A `Dormant only` filter lists only the dormant nodes.
  - The Service filter offers every service with a listed node, and the search suggests every listed table, a node that never ran included. A node the live release does not hold is no longer suggested.
  - `continuo node list` lists the same nodes, each with its `node_type`. A node that never ran has `task_count` 0 and no `last_run_at`.
- **A new reject reason: `upstream_clone_failed`.** TL;DR: validation copies the production table of each unchanged upstream. When only such copies fail, the release is rejected `upstream_clone_failed`, and the message names the nodes (the first five, then how many more): run them, then release again.
  - When a node built from the release's code fails too (a changed node, or a node below one), the reason stays `validation_failed`, and the message also names the copies.
  - It is not healable: remediation proposes no fix for it, and "Try again" is refused.
  - remediation never tries to fix a copied node, in a `validation_failed` rejection either.
  - Each node of a validation rejection on `release.rejected:v1` names how validation prepared it, as `validation_op`: `clone_from_prod` for a copy, and `build_from_sql`, `build_from_columns` or `check_binds` otherwise.
  - A CI pipeline that reads `reject_reason` can get the new value, and `continuo_releases_total{reject_reason}` counts it.
- **topology-controller counts dormant nodes.** TL;DR: `continuo_topology_release_dormant_nodes` counts the dormant nodes of the last release. `continuo_topology_release_skipped_nodes{reason}` has no `no_tag` value any more: its reasons are `no_owner`, `local_stub` and `installed_package`, a node of an installed dbt package with no tag.
- **A CTE hides a table name only where it is in scope.** TL;DR: a read can name a table without its schema where a CTE of the same name is defined but not in scope, as in `WITH orders AS (SELECT * FROM orders)`. topology-controller refuses such a read, as continuo-python-runtime 0.13.0's `validate` does. The release fails with the same unqualified-table error as `select * from orders`.

## [0.22.0] - 2026-11-14

**TL;DR**

- New: tables continuo does not build show as grey `ingested` nodes, a seed load that drops its table rebuilds the views that read it in the same run, and `continuo release notices` shows what a release will reload.
- You must act: hold releases with maintenance mode while you upgrade, then release every service once with `"rebaseline": true` (steps below). Do not roll release-controller back afterwards.
- The default validation image is `v0.12.0`, and a pinned `validation.imageTag` below it fails the render.
- No other values change is needed.

### Upgrade steps

0. **Check every dbt team image for `python3` with PyYAML and dbt.** The compile Job runs `compile_extras.py` with the image's `python3`, so run `docker run --rm --entrypoint python3 <team-image> -c 'import yaml, dbt'` for each one. An image where it fails fails its compile after the upgrade.
1. **Freeze producer merges.** Keep them frozen until step 6, so no service releases a change between the upgrade and its re-baseline release.
2. **Hold releases with maintenance mode while you upgrade.** A release-controller older than this version that receives a topology with ingested nodes sends them to validation, which stalls that release and the queue. A release that is queued or submitted while the pods roll can be parsed by the new topology-controller while the old release-controller still runs, so keep releases from starting until every pod is new. Do it in this order:
   1. Turn maintenance mode on, on the chart version you run now: `helm upgrade <release> <chart> --version <the version you run now> --reuse-values --set maintenance.enabled=true`. Do not change the chart version in this step: without `--version`, Helm pulls the latest chart, which is this release, and the pods roll before the drain. A new release is refused with HTTP 503, release-controller activates no queued release, and the releases already in progress finish. A scheduled run that comes due while maintenance mode is on is skipped, not caught up later; the comment above `maintenance:` in `deploy/continuo/values.yaml` lists what else it refuses.
   2. Wait until no release is compiling, parsing, seed-building or validating. A fix verification of a remediation attempt already in progress still activates in maintenance mode, so wait for those too.
   3. Run the upgrade to this version with maintenance mode still on: pass `--version <this version>` and keep `--set maintenance.enabled=true`, with your usual values.
   4. Turn maintenance mode off: `helm upgrade <release> <chart> --version <this version> --reuse-values --set maintenance.enabled=false`. release-controller activates the oldest queued release when it starts.

   Each change of `maintenance.enabled` restarts every continuo service. If you skip this and a release stalls, it stays in `validating` and the release queue stops. No API, CLI or UI action fails a release, so an operator has to fail that release directly in release-controller's database and then restart release-controller, which advances the queue as it starts. This has not been rehearsed.
3. **Do not roll release-controller back below this version** after a release with ingested nodes has been promoted. The old activation check counts the nodes' empty service as uncovered, and no later release activates.
4. **Re-baseline the fingerprints.** After the upgrade, release every dbt service once with its current `image_tag` and `"bootstrap": true, "rebaseline": true`. Then rebuild each Python service on `continuo-python-runtime` 0.12.0 with no other change (its image's `FROM` tag and the runtime its CI installs) and release it with `"bootstrap": true, "rebaseline": true` and `"kind": "python"`, its `image_tag` the full registry reference. See "Re-baseline after a fingerprint change" in `deploy/README.md`.
5. Release one service with no change: nothing validates.
6. Unfreeze producer merges.

Rebuild a Python service on 0.12.0 only inside these steps: a normal release on 0.12.0 outside them moves its hashes outside the window and starts a validation.

This release adds the values key `global.releaseControllerGrpcAddr` with a default, and it ships as a `MINOR`.

### Breaking

- **A pinned validation image below `v0.12.0` fails the render.** TL;DR: re-pin `validation.imageTag` to `v0.12.0` or later before you upgrade, or drop the override. Every seed load that drops its table now runs the seed preflight first, and only the `v0.12.0` runner has it. An unmodified values file gets the new default and is not affected.

### Added

- release-controller serves `release.v1.ReleaseQuery` on gRPC port 50056 for `continuo release notices`, with the values key `global.releaseControllerGrpcAddr` (default `release-controller:50056`). A values file that overrides the whole `services` list gets neither release-controller's `grpcPort` and `RELEASE_CONTROLLER_GRPC_PORT` nor agent-chat's `CONTINUO_RELEASE_CONTROLLER_ADDR`: copy them from the chart's `values.yaml`, or `continuo release notices` cannot reach release-controller. Nothing else depends on them.
- **Tables no node builds show as `ingested` nodes.** TL;DR: a table that a node reads and no node builds, such as a table another system loads, now shows in the DAG as a grey `ingested` node with an edge to each node that reads it.
  - An ingested node has no schedule and is never built, run or validated. A node that reads its table still reads it where it is.
  - A system relation never becomes an ingested node.
  - No values change is needed.
- **topology-controller serves metrics.** TL;DR: topology-controller now serves Prometheus metrics at `/metrics` on `metrics.port`, as the Go services do, with how long each stage of a release parse takes.
  - Its pod gets the `metrics` container port, the `prometheus.io/*` annotations and a place in the scrape NetworkPolicy. `deploy/OBSERVABILITY.md` lists the new series and an example rule for a stage near the liveness budget.
  - No values change is needed.
- **release-controller counts releases.** TL;DR: `continuo_releases_total` counts promoted and rejected releases by reason, and `continuo_release_stage_duration_seconds` times each pipeline stage.

- **The code bundle and topology keys external tools read are declared and versioned.** TL;DR: [docs/read-contract.md](../../docs/read-contract.md) names the keys of the code bundle (`contract_version` 1), the topology artifact (`schema_version` 1) and `GET /api/v1/current-prod` that a reader may rely on, and what raises a version. Tests pin them.
  - With your own bucket, set no lifecycle expiry on `code-bundles/` or `tenants/`: an age rule can delete the objects of the release in production. release-controller deletes a release's objects when its retention prunes it, and never for the production release.
  - No values change is needed.
- **`rebaseline` on `POST /api/v1/releases`.** TL;DR: a bootstrap that re-baselines fingerprints; accepted only with `"bootstrap": true` and authorized like it. Its promotion records every live seed as loaded at its new fingerprint, so no seed is reloaded.

### Changed

- **Code fingerprints close 23 gaps.** TL;DR: `content_hash` now covers compiled SQL, the macros, hooks and `flags:` block teams write, functions, unit tests, raw seed bytes and enforced contract columns, and leaves out access, group, freshness and a Python node's owner, schedule, criticality and description. topology-controller pins `continuo-contracts` 0.1.0.
  - The compile Job runs `compile_extras.py` with the team image's `python3` and uploads `compile-extras.json` beside `manifest.json`. A team image without `python3` fails its compile. The script reads the project the compile command reads: its `--project-dir`, or else the directory the command runs in.
  - topology-controller reads `compile-extras.json` beside each manifest. With your own bucket, grant it `s3:ListBucket` on the manifest prefixes: without it, a release stored before this version answers 403 for its missing extras, which topology-controller logs as a WARNING and treats as none.
  - execution-controller refuses to start when a run command parses with other `--vars`, `--target`, `--profile`, `--profiles-dir` or `--project-dir` values than the compile command; `--profiles-dir /project` and `--project-dir /project` count as the default, and `-t` counts as `--target`.
  - A Python task whose image does not hash to its released `content_hash` fails with reason `image_contract_mismatch`, class `invalid`, and is not retried.
  - Each version of a dbt model is its own node, `<schema>.<name>.v<version>`, and a reference to an aliased model keeps its edge.
  - A function's body (its language, arguments, return type, config, compiled SQL and overload bodies, but not its descriptions), the functions it calls and the macros that on-run hooks and functions call are in the fingerprint. A bare macro call resolves in dbt's order: the node's own package, the root project, other packages, then dbt's own. An enforced contract is hashed on models only.
  - agent-remediation packages a proposed Python fix with `continuo-python-runtime` 0.12.0.
- **The default validation image is `v0.12.0`** (`validation.imageTag`).
- A seed load that drops the seed's table now rebuilds, in the same run, the continuo views that read it, and stops before it drops an object continuo does not own on Postgres.
- **`validation.engine` also decides which relations are system relations.** TL;DR: the engine you set picks the SQL dialect and also the warehouse's own relations, which never become nodes.
  - `postgres` has `information_schema` and the `pg_*` schemas, `trino` has `information_schema` and the `system` catalog. A system relation never becomes an ingested node, never resolves to a node and is never redirected to the candidate schema.
  - The key and its default are unchanged, and no values change is needed.
- **topology-controller logs JSON lines.** TL;DR: topology-controller writes one JSON object per line on stderr, with every field, as the Go services do. A log agent that read its old text lines needs its JSON parser instead.
  - Each release logs one `release parsed` line with its stage times and counts. A skipped dbt node logs at INFO instead of WARNING, and a dbt test node no longer logs an ERROR on every release.
- **The release page shows how long each node took.** TL;DR: the duration column of a release's node results shows each compile, seed-build and validation Job's run time instead of a dash.

### Security
- Service and CLI images are built with Go 1.27.4, and every Go module requires Go 1.26.11: both fix GO-2026-6859 in `net/http` (an HTTP/1 server that uses `MaxBytesReader` or `MaxBytesHandler` could crash when its handler read the request body while it wrote the response header). No values change. PATCH.

## [0.21.0] - 2026-11-06

**TL;DR**

- The Runs tab is redesigned: every schedule card has the same shape, and a failed run stands out.
- A rejected release now names the nodes that failed, on the release page, in the public API and in CI.
- Upgrade through 0.20.0 first: this release no longer checks or deletes the old Redis keys. With your own Redis, apply the new Redis rules.
- No values change is needed.

### Upgrade steps

1. **On 0.19.0 or earlier:** upgrade to 0.20.0 first and follow its steps, so `streams-init` finishes there.
2. **Your own Redis:** apply the rules in `deploy/redis-acl-rules.acl` before or with the upgrade. A login that keeps its older rule goes on working. The bundled Redis restarts once.
3. **Upgrade.**

This release changes no values key, and it ships as a `MINOR`.

### Added

- **A guide for your own monitoring.** TL;DR: `deploy/OBSERVABILITY.md` lists the metrics continuo exposes, the labels on its Jobs and example alert rules.
  - It covers the `/metrics` endpoint, the NetworkPolicy setting that lets a scraper in, and the Job labels that kube-state-metrics must export.
  - No values change is needed to upgrade.

### Changed

- **The Runs tab reads at a glance.** TL;DR: every schedule card has the same shape and uses the pills, bar and square dots of the rest of the UI, so a failed run stands out.
  - Each card shows one count for each status that has tasks, and a bar with a segment for each status, as on the run page. A failed count and a failed segment are red, a cancelled one is orange. An active card reads `28 of 41 nodes complete · 68%` and an ended one reads `41 nodes`, so a failed run never reads 100%. A failed run's card has a red rail.
  - The cron reads in words, with the raw cron on hover. `started 18m ago` replaces the clock time, with the exact time on hover.
  - The operation and Trigger run are one split button, and Cancel takes its place while a run is active. The `scheduled` and `manual` pills are gone, and `paused` stays.
  - The schedule's name is a link, so Cmd-click opens it in a new tab. The node page's buttons lose their emoji.
  - The run page shares the new bar: a pending task is hollow, and the percentage reads 100 only once every task has ended.
  - No values change is needed to upgrade.
- **A rejected release says which nodes failed.** TL;DR: the release page, the public API's `reject_detail` and CI name the nodes that did not pass, instead of only the reason.
  - A validation rejection names the nodes that failed with their service (the first 5, then a count), counts the skipped ones apart and names the changed upstream nodes of the failing ones. A seed rejection names the seeds that did not build, and a compile rejection says what failed to compile.
  - Example: `3 of 44 nodes failed validation: analytics.daily_transactions (core), analytics.ltv_per_user (finance) and analytics.revenue_per_user (core); 24 were skipped because an upstream failed; changed upstream of the failing nodes: analytics.fx_transactions_eur (finance)`.
  - It says where to look, not why: the cause stays in each node's log. Text that a stage already reports still wins.
  - No values change is needed to upgrade.
- **`streams-init` no longer touches the old Redis keys.** TL;DR: upgrade through 0.20.x first; this release no longer checks for or deletes the old stream keys.
  - An install on 0.19.x upgrades to 0.20.x first and lets `streams-init` finish there. This release no longer protects against skipping 0.20: an old key left in Redis stays there, and its entries are never read.
  - Redis rule changes: the rule of `continuo_redis_migrate` drops the old name of every stream, live and retired, and `+xinfo|stream`, `+del` and `+type`. With your own Redis, apply the new rules from `deploy/redis-acl-rules.acl` before or with the upgrade; a login that keeps its older rule goes on working. The bundled Redis restarts once, because its rules change.
  - No values change is needed to upgrade.

### Fixed

- **Services no longer crash on each deploy while Postgres admits them.** TL;DR: a new pod retries Postgres at startup instead of exiting, so a deploy restarts fewer containers and `run-controller` is back sooner.
  - A new pod's first connections to Postgres are refused for a second or two, until the NetworkPolicy in front of Postgres admits its IP. Services used to exit on that refusal, and Kubernetes could then hold the restart back for 10 seconds.
  - They now retry for up to 5 minutes, as they do for Redis. A wrong password or an unknown database still fails at once.
  - release-controller starts its health endpoints before it waits, so its liveness probe does not restart it meanwhile.
  - No values change is needed to upgrade.
- **The assistant no longer fails on the first question after a quiet spell.** TL;DR: "turn exceeded token budget" no longer ends a turn whose prompt alone is over `CHAT_MAX_TURN_TOKENS`.
  - The first call of a turn writes the whole prompt to the prompt cache when the cache is cold. That write no longer counts toward the budget. Later calls' cache writes, such as a large tool result, still count.
  - No values change is needed to upgrade.
- **A schedule's page shows a new run without a reload.** TL;DR: after a trigger or rerun, or a run started anywhere else, the page moves to the new run within 5 seconds.
  - A past run you chose stays on screen. Past runs updates when a run starts or ends, and a node's history updates while a row is still running.
  - No values change is needed to upgrade.
- **A schedule's topology page shows a run's end without a reload.** TL;DR: `/schedule/<name>/latest` no longer stays on `running` with Trigger run disabled after the run has ended.
  - No values change is needed to upgrade.

## [0.20.0] - 2026-11-05

**TL;DR**

- Services now read only the `continuo:` Redis keys, and `streams-init` deletes the old ones. Upgrade from 0.19.0, not from an older release.
- With your own Redis, apply the new Redis rules before or with the upgrade. The bundled Redis needs nothing and restarts once.
- No values change is needed. `llm.model` now defaults to `claude-haiku-5-5` unless you set it.
- Upgrade through this release: the next release no longer checks or deletes the old keys.

### Upgrade steps

1. **On 0.18.0 or earlier:** upgrade to 0.19.0 first.
2. **On 0.19.0:** let its services run until they have read the old stream keys.
3. **Your own Redis:** apply the rules in `deploy/redis-acl-rules.acl`, before or with the upgrade. 0.19.0's services keep running under them.
4. **Upgrade.** If `streams-init` stops the deploy, naming an old key and a group, that key still holds entries. Let 0.19.0 finish them and deploy again, or discard them with `DEL <key>`.

This release changes no values key, and it ships as a `MINOR`.

### Fixed

- **run-controller answers sooner after a deploy.** TL;DR: reads of runs fail for less time during an upgrade.
  - run-controller is one pod that rolls with Recreate, so its Service has no endpoint until the new pod is Ready.
  - A startup probe now checks `/ready` every second instead of waiting 10 seconds first. It allows 6 minutes, longer than the process's own 5-minute wait for Redis.
  - No values change is needed to upgrade.
- **The schedule page stays usable when reads of runs fail.** TL;DR: a backend error no longer looks like "Loading run…" or a blank page.
  - The page keeps what it holds, shows a notice and retries every 5 seconds.
  - The dashboard no longer shows a backend error as "No schedules found."
  - No values change is needed to upgrade.

### Changed

- **`llm.model` defaults to `claude-haiku-5-5`, and a remediation pull request's "View in continuo UI" link points at your UI.** TL;DR: an unmodified install runs Haiku 5.5, and the link in the PR body opens the Remediation tab of your UI.
  - The link is `<auth.publicUrl>/?tab=remediation`, and is left out when `auth.publicUrl` is empty.
  - No values change is needed to upgrade.
- **Services read only the `continuo:` keys, and `streams-init` deletes the old ones.** TL;DR: upgrade from 0.19.0, once its services have read the old stream keys; this release does not read them.
  - A service no longer reads a stream under its old unprefixed name (`task.dispatch:v1`).
  - Before the services roll, `streams-init` deletes the old key of each stream once every consumer group of the release has read and acknowledged all of it, and the old key of every retired stream.
  - `streams-init` stops the deploy, naming the key and the group, while an old key still holds entries, and then deletes no old key: let 0.19.0 finish them and deploy again, or discard them with `DEL <key>`. It also stops it, before it creates anything, when Redis holds a stream under its old name and not under `continuo:`: that is an upgrade from 0.18.0 or earlier, which must go through 0.19.0 first. With the bundled Redis, `streams-init` is not a hook, so a stop shows as a failed Job and the rollout goes on.
  - A key `streams-init` may not read or delete is logged and left, and so is a key with one of those names that is not a Redis stream.
  - dead-letter-controller's trim loop now deletes the `continuo:` key of a retired stream.
  - Redis rule changes: every service's rule drops the unprefixed stream names, and the rule of `continuo_redis_migrate` adds the unprefixed name of every stream, live and retired, with `+xinfo|stream` and `+del`. With your own Redis, apply the new rules before or with the upgrade: 0.19.0's services keep running under them. The bundled Redis restarts once, because its rules change.
  - No values change is needed to upgrade.

## [0.19.0] - 2026-11-04

**TL;DR**

- Every service now signs in to Postgres and to Redis as its own login. With your own Postgres or Redis, create the logins and their Secrets **before you upgrade** (steps below and `deploy/CREDENTIALS.md`). The bundled Postgres and Redis need nothing.
- Redis keys move under `continuo:`, and a new `streams-init` step creates every stream and consumer group. ui users sign in once more.
- Credentials can also be given as files (`<VAR>_FILE`), and every service runs under its own ServiceAccount.
- Upgrade through this release: the next release reads only the `continuo:` keys.

### Upgrade steps

1. **Your own Postgres:** create one login per service (`LOGIN` and a password, nothing else), a Secret holding each password, and set `credentials.postgres.<service>.existingSecret`. The migration login (`externalDatabase.username`) must own every continuo database. Then set `validation.createWarehouseSecret: false` and `validation.warehouseSecret` to your own warehouse Secret.
2. **Your own Redis:** create one login per service with its rule from `deploy/redis-acl-rules.acl`, a Secret holding each password, and set `credentials.redis.logins.<name>.existingSecret`. A Redis with no ACL users sets `credentials.redis.mode: shared` instead.
3. **The namespace's `default` ServiceAccount:** move what you attached to it (image pull secrets, RoleBindings, cloud roles) to `imagePullSecrets`, `services[].serviceAccount.annotations` and the new per-service accounts.
4. **Upgrade.** Before any service rolls, the migrate job checks every Postgres login and `streams-init` signs in as every Redis login; either stops the deploy, naming the login, when one is missing or wrong.
5. **Stay on this release until its services have run for a while.** They read the old unprefixed Redis keys beside the `continuo:` ones; the next release no longer does.

This is a breaking release. While continuo is in beta it ships as a `MINOR`.

### Breaking

- **Every service signs in to Postgres as its own login.** run-controller, execution-controller, release-controller, remediation, agent-remediation, agent-chat and dead-letter-controller sign in as `continuo_run_controller`, `continuo_execution_controller`, `continuo_release_controller`, `continuo_remediation`, `continuo_agent_remediation`, `continuo_agent_chat` and `continuo_dead_letter_controller` (names in the new `credentials.postgres`). The migration login (`externalDatabase.username`) keeps owning every database. On every deploy the migrate job lets only each login connect to its own database, grants it read and write on its tables, and fails the deploy, naming the login, when a login is missing or has more rights (superuser, `CREATEDB`, `CREATEROLE`, `REPLICATION`, `BYPASSRLS`, membership in the migration login, `CONNECT` on another continuo database). Upgrade note:
  - **External Postgres:** create each login with `LOGIN` and a password and nothing else, a Secret holding its password, and set `credentials.postgres.<service>.existingSecret` (or give `POSTGRES_PASSWORD` in `credentials.files`). A values file without them fails the render, naming the first login. The migration login must own every continuo database. See `deploy/CREDENTIALS.md`.
  - **Bundled Postgres:** nothing to do. The chart generates each login's password into the Secret `<release>-logins`, and the migrate job creates the logins. dbt and validation pods already running during the upgrade still sign in as the bundled superuser; an object one of them creates after the migrate job hands the warehouse over belongs to the superuser until the next deploy hands it over too.
- **The warehouse login is the company's.** `validation.createWarehouseSecret: true` now needs the bundled Postgres; with an external Postgres it fails the render. Set `validation.createWarehouseSecret: false` and `validation.warehouseSecret` to your own Secret. With the bundled Postgres the warehouse Secret is `<release>-warehouse-validation` for the new login `continuo_warehouse` (`credentials.postgres.warehouse`), which the migrate job makes the owner of `validation.warehouseDatabase` and of every object in it. `databaseInit` creates the warehouse database only for the bundled Postgres.

- **Every service signs in to Redis as its own login** (new `credentials.redis`, `mode: perService` by default): `continuo_run_controller`, `continuo_catalog`, `continuo_execution_controller`, `continuo_release_controller`, `continuo_remediation`, `continuo_agent_remediation`, `continuo_agent_chat`, `continuo_dead_letter_controller`, `continuo_topology_controller` and `continuo_ui`, and `continuo_redis_migrate` for the `streams-init` step. Each login's Redis rule is the one in `deploy/redis-acl-rules.acl` and `deploy/continuo/files/redis-acl-rules.json`. Before any service rolls, `streams-init` signs in as every login whose password is in a Secret and stops the deploy, naming the login, when one is missing or its password is wrong. A service refuses to start when its login can reach keys outside its own. Upgrade note:
  - **External Redis:** create each login with its rule and a password, a Secret holding its password, and set `credentials.redis.logins.<name>.existingSecret` (or give `REDIS_PASSWORD` in `credentials.files`). A values file without them fails the render, naming the first login. A Redis with no ACL users sets `credentials.redis.mode: shared`, which keeps one password for every service.
  - **Bundled Redis:** nothing to do. The chart generates each login's password into `<release>-logins` and starts Redis with the rules and its `default` user off. Redis restarts whenever its rendered ACL file changes (a rule, a login's name or password), including once on the first upgrade after this one.

### Added

- **Credentials as files.** Every service reads each credential from `<VAR>` or from a file named by `<VAR>_FILE`. The Postgres and Redis passwords are read again for every new connection, so a rotated file needs no restart. `credentials.delivery: file` mounts each credential read-only under `/var/run/secrets/continuo` (one file per variable, from the same Secrets) and sets `<VAR>_FILE` instead of putting the value in the environment. The default, `env`, works as before. A service's `credentialDelivery` overrides it for that service.
- **Credentials your company provides as files** (the Vault Agent injector, a Secrets Store CSI volume): list them in `credentials.files`, per service, with their paths. The chart attaches no Secret for them, and a service name with no enabled `services` entry fails the install. To put the files there, a `services` entry now takes `podAnnotations`, `serviceAccount.annotations`, and `volumes` of any type (not only ConfigMaps).
- **`execution.jobS3Secret`**: the Secret and keys validation, seed-build and compile Job pods read the S3 key pair from, by reference. Empty (the default) uses the chart's own S3 Secret. Set it when execution-controller's S3 keys are files in `credentials.files`: Job pods can only read a Kubernetes Secret.
- **`imagePullSecrets`** (top level, a list of `{name: ...}`): the chart puts these pull secrets on every ServiceAccount it creates. A service's `serviceAccount.imagePullSecrets` replaces the list for that service. Empty by default.
- **Generated Redis rules.** `deploy/redis-acl-rules.acl` and `deploy/continuo/files/redis-acl-rules.json` list the Redis rule of every service login (`continuo_<service>`) and of the stream-creating step (`continuo_redis_migrate`), generated from `pkg/streams/contract.yaml`. Each login signs in with its rule (see the Breaking entry on Redis logins). A later change to a Redis rule is named in this file with the words "Redis rule".

### Changed

- **Every `services` entry now runs under its own ServiceAccount**, named after the service. Before, all of them but execution-controller ran as the namespace's `default` ServiceAccount. egress-proxy, the bundled datastores, Dex and the migration and MinIO bucket-init Jobs still run as `default`. Upgrade note:
  - Every pod restarts on upgrade.
  - Anything you attached to the `default` ServiceAccount no longer reaches the services: image pull secrets, RoleBindings, and cloud roles (IRSA, GKE workload identity). Set `imagePullSecrets` for pull secrets, `services[].serviceAccount.annotations` for cloud roles, and bind roles to the new accounts. Keep pull secrets on `default` too if egress-proxy or the migration Job pull from a private registry.
  - If a ServiceAccount named after a service already exists and the chart did not create it, `helm upgrade` fails because Helm cannot adopt it. Delete it, or label and annotate it for Helm, before you upgrade.
- **Job pods get the S3 keys by reference to a Secret**, not as values in their spec. No values change is needed to upgrade.
- ui's and topology-controller's `REDIS_URL` no longer carries the Redis password; they read it from `REDIS_PASSWORD`. No values change is needed to upgrade if you use the `REDIS_URL` the chart builds. If you override `REDIS_URL` with a password in it, remove the password from the URL and give it as the Redis password (`externalRedis.password` or `externalRedis.existingSecret`), which reaches them as `REDIS_PASSWORD`: ui and topology-controller refuse a `REDIS_URL` with credentials.
- **Redis keys move under the `continuo:` prefix, and a `streams-init` step creates the streams.** Every stream key, the ui session keys, agent-chat's rate-limit keys and agent-remediation's LLM cache keys now start with `continuo:` (consumer group names do not change), and no service creates a stream or group any more: the new `streams-init` Job (the dead-letter-controller image's `/streams-init`) creates them all. With `redis.enabled=false` it runs as a `pre-install,pre-upgrade` hook after the migrations, so the streams exist before the services roll; with the bundled Redis it is a regular Job, and the services wait up to five minutes for their groups. During this release a service also reads a stream under its old unprefixed name while that key still holds its group, and old keys are not deleted. A service stops reading an old key, and goes on reading its `continuo:` key, once the old key is deleted or its Redis login may no longer read it, so the next release can delete the old keys while this one still runs. ui users sign in once more, because their sessions move to `continuo:uisession:`, and the rate-limit counters and the LLM cache start empty. The new `redisInit.createStreams` (default `true`) turns creation off, for a Redis login that may not create streams: set it to `false` and have the Redis owner run `/streams-init` with a login that may. No values change is needed to upgrade.
- **Rebuild the streams after Redis loses its data.** TL;DR: if Redis loses its data, run `streams-init` again. Nothing but `streams-init` creates a stream or group, so after a Redis failover without persistence, a flush or a restore, run `helm upgrade` or run the `streams-init` Job again. Until it has run, consumers stop with "consumer group ... does not exist", and outbox rows that cannot publish are retried for about 24 minutes and then dead-lettered. A `helm rollback` to a chart without the prefix leaves messages in the `continuo:` streams unread until the next upgrade, which delivers them. During a rolling upgrade, messages written by already-upgraded producers wait in the `continuo:` streams until their consumer's pods are upgraded too.
- **The default `validation.imageTag` moves from `v0.10.0` to `v0.11.0`** (continuo-python-runtime 0.11.0). A validation Job's adapter now waits up to about 10 s for a warehouse that refuses its first connections, as a new pod sees until the cluster's network policy admits it, and a failed node's stored log names its failure. An install that leaves `validation.imageTag` unset pulls the new image on `helm upgrade`; one that pins its own tag is unaffected. Python domain images get the same fixes when they build `FROM` a `v0.11.0` engine image. No values change is needed to upgrade. MINOR.
- **Finished Jobs are now deleted after 30 minutes instead of 24 hours.** This covers task, validation, seed-build and compile Jobs and their pods. Set `execution.jobTTLMinutes` (1 to 10080) to change it; it reaches execution-controller as `JOB_TTL_SECONDS`. If a Job is deleted before its log was uploaded (for example, execution-controller was down for longer than this time), its pod log is lost. No values change is needed to upgrade.

## [0.18.0] - 2026-11-01

**TL;DR**

- Two services have new names: `state` is now `run-controller`, and `orchestrator` is now `catalog`. The old names and settings stop working, so **this release needs the manual upgrade below**.
- `catalog` no longer uses Postgres. It keeps everything in Neo4j, keeps nodes that a release drops (with their history), and backs itself up to your S3 bucket every night.
- Before you upgrade: stop all runs, releases and remediation rounds, and take a Postgres dump and a Neo4j dump. Both are changed in place and nothing undoes it.

### Upgrade steps

Do these in order. Nothing may be running: no run, no release, no remediation round, no fix PR opening or closing, and no cron slot close (a slot missed while `state` is down fires once when run-controller starts).

1. **Dead letters.** Redrive the open dead letters of the old consumer groups (table below) with `continuo dlq`, and let the consumers finish. After the upgrade, dead-letter-controller refuses a dead letter stored under an old group.
2. **Stop.** Scale `state`, `orchestrator` and `execution-controller` to 0. For every old group, check that `XPENDING` is empty: an entry delivered but not acknowledged is not delivered again under the new name.
3. **Back up.** Take a `pg_dump` of `continuo_state`. Dump Neo4j (stop it, run `neo4j-admin database dump`, start it again).
4. **Rename the database**, as the user that owns it: `ALTER DATABASE continuo_state RENAME TO continuo_run_controller`. If you skip this, the upgrade creates an empty `continuo_run_controller` and run-controller starts with no runs. To recover: scale run-controller to 0, drop the empty database, rename `continuo_state`, scale back up.
5. **Create the new consumer groups** at the last-delivered id of the old ones: `XGROUP CREATE <stream> <new group> <last-delivered-id>`. A group created any other way starts at the beginning of its stream and replays it, and execution-controller would run every teardown again.
6. **Edit your values:**
   - `global.stateGrpcAddr` is now `global.runControllerGrpcAddr`, and `global.orchestratorGrpcAddr` is now `global.catalogGrpcAddr` (the schema refuses the old keys).
   - In a `services` override, name the entries `run-controller` and `catalog`. Set `POSTGRES_DB: continuo_run_controller` on run-controller. Delete `POSTGRES_DB` and `POSTGRES_PASSWORD` from catalog's entry.
   - `CONTINUO_STATE_ADDR` is now `CONTINUO_RUN_CONTROLLER_ADDR`, and `CONTINUO_ORCHESTRATOR_ADDR` is now `CONTINUO_CATALOG_ADDR`.
7. **Upgrade.** Wait until catalog is ready: its log ends with `Neo4j startup migration finished`.
8. **Clean up.** Destroy the old groups with `XGROUP DESTROY` (until then dead-letter-controller logs a warning for each, on every pass). Drop the database `continuo_orchestrator` when you no longer need it.

| Old group | New group | Stream |
|---|---|---|
| `state-task-status-updated` | `run-controller-task-status-updated` | `task.status.updated:v2` |
| `state-release-promoted` | `run-controller-release-promoted` | `release.promoted:v2` |
| `executor-task-dispatch` | `execution-controller-task-dispatch` | `task.dispatch:v1` |
| `executor-run-cancelled` | `execution-controller-run-cancelled` | `run.cancelled:v1` |
| `executor-validation-requested` | `execution-controller-validation-requested` | `validation.requested:v1` |
| `executor-validation-result-teardown` | `execution-controller-validation-result-teardown` | `validation.result:v1` |
| `executor-seed-build-requested` | `execution-controller-seed-build-requested` | `seed.build.requested:v1` |
| `executor-compile-requested` | `execution-controller-compile-requested` | `compile.requested:v1` |
| `executor-release-promoted` | `execution-controller-release-promoted` | `release.promoted:v2` |
| `executor-release-rejected` | `execution-controller-release-rejected` | `release.rejected:v1` |
| `executor-pipeline-run-finished` | `execution-controller-pipeline-run-finished` | `pipeline.run.finished:v1` |
| `orchestrator-release-promoted` | `catalog-release-topology` | `release.promoted:v2` |
| `orchestrator-release-promoted-versions` | `catalog-release-versions` | `release.promoted:v2` |
| `orchestrator-remediation-requested-rejections` | `catalog-remediation-requested-rejections` | `remediation.requested:v2` |
| `orchestrator-remediation-pr-opened-proposals` | `catalog-remediation-pr-opened-proposals` | `remediation.pr_opened:v1` |
| `orchestrator-remediation-pr-closed-provenance` | `catalog-remediation-pr-closed-provenance` | `remediation.pr_closed:v1` |

This is a breaking release. While continuo is in beta it ships as a `MINOR`.

### Breaking

- **`state` is now `run-controller`.** Image `continuo-run-controller`, address `run-controller:50051`, database `continuo_run_controller`, outbox table `run_controller_outbox` (migration V58 renames the table and its constraints, indexes and trigger: nothing to do by hand). Its metrics carry `service="run-controller"`. The `table` label of the `continuo_outbox_*` metrics is now `run_controller_outbox` for run-controller and `agent_remediation_outbox` for agent-remediation (it was `state_outbox` and `remediation_agent_outbox`): update any alert or dashboard that selects on them. The envelopes run-controller publishes name `run-controller` as the producer.
- **agent-remediation's outbox is renamed too.** Migration V20 renames the table to `agent_remediation_outbox` and keeps pending rows. Until the old agent-remediation pod is replaced, it logs errors and cannot write an outbox row.
- **`orchestrator` is now `catalog`.** Image `continuo-catalog`, address `catalog:50052` (ports unchanged), gRPC package `catalog.v1` with service `CatalogQuery` (same calls and messages: a client outside the chart must regenerate its stubs), CLI flag `--catalog-endpoint`. Its metrics carry `service="catalog"`, and its dead letters name `catalog` as the producer.
- **catalog has no Postgres.** Each consumer group now records the messages it handled in Neo4j, in the same transaction as the data. Nothing creates, migrates or drops `continuo_orchestrator` any more: an existing one stays, unused. A `services` list copied from an earlier chart (also what `helm upgrade --reuse-values` keeps) still holds catalog's `POSTGRES_DB` and `POSTGRES_PASSWORD`. A leftover `POSTGRES_DB` can keep catalog's pod from starting, so delete both keys (step 6). `helm upgrade` prints the same reminder.
- **catalog changes the graph in place at its first start.** Readiness stays false until it ends, and its log ends with `Neo4j startup migration finished`. It deletes the `:Run` history and `:TopologyRoot`, relabels every `:Table` as `:Node`, gives every node that has no tenant the tenant `default` (`tenant_id`), and re-creates its constraints and indexes with `tenant_id` first. Every step can safely run again after a crash. Nothing undoes it, so dump Neo4j first (step 3). Anything outside the chart that reads the graph must read `:Node` and name `tenant_id`.
- **remediation and agent-remediation now put `tenant_id` (`default`) on every message they publish.** catalog dead-letters a message without a tenant. Messages published before the upgrade have none, so upgrade with no remediation round running and no fix PR opening or closing.

### Added

- **catalog backs up its graph every night.** It is on by default. At each slot of `catalog.backup.schedule` (default `0 2 * * *`, UTC) catalog writes each tenant's graph as one compressed file, `tenants/<tenant>/backups/catalog/<UTC time>.jsonl.gz` in your bucket, and keeps the newest `catalog.backup.keep` (default `7`). While an export runs, the tenant's writes wait and then continue; reads go on. `catalog.backup.enabled` turns it off. The settings reach catalog as `CATALOG_BACKUP_ENABLED`, `CATALOG_BACKUP_SCHEDULE` and `CATALOG_BACKUP_KEEP` (compose sets the same keys). The render fails on a value the code cannot use.
- **`catalog-backup`**, in catalog's image: `kubectl exec deploy/catalog -- catalog-backup export` takes an export now, `list` lists them, and `restore <object key> --yes` deletes the tenant's graph and loads the export. The chart README's "Catalog backup and restore" is the runbook, including what a restore loses.
- **Five metrics** on catalog's `/metrics` while the backup is on: `continuo_catalog_exports_total{outcome}`, `continuo_catalog_export_duration_seconds`, `continuo_catalog_export_bytes`, `continuo_catalog_export_records{kind}` and `continuo_catalog_export_last_success_timestamp_seconds`. The README suggests two alerts: an export older than 26 hours, and catalog's memory near its limit.
- **S3 permissions for the backup.** With an external bucket, catalog needs `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket` and `s3:AbortMultipartUpload` on `tenants/<tenant>/backups/catalog/`. The shared key's access to `tenants/` covers the first four. A bucket rule `AbortIncompleteMultipartUpload` cleans up exports killed halfway. `helm upgrade` prints a note while the backup is on. The bundled MinIO needs nothing.
- `continuo_schedules` has a new state, `unparsable`: a schedule whose stored cron or timezone no longer parses. It never fires until an operator saves a new cron or removes it. A value above 0 is worth an alert.

### Changed

- **A node a release drops now stays in catalog's graph**, retired (`active=false`), with its code versions, failures and fix PRs. A release that brings it back makes it live again. `GetNode` finds a retired node only with `include_inactive`.
- catalog applies a release's code versions without waiting for the topology swap, and moves a node's current version by promotion sequence number, so a late, older promotion cannot move it back.
- Every catalog write takes a short per-tenant lock first, so a tenant's writes run one at a time. A write that meets a running export or restore waits and retries; it does not become a dead letter.
- run-controller's cron loop backs off a schedule whose fire failed: one minute, doubling up to fifteen, until an operator edits it or a fire succeeds. It no longer retries it at every pass.
- run-controller migration V57 moves a schedule stored at version 0 or below (for example a row written by hand) to version 1 and adds `CHECK (version >= 1)`.
- docker-compose runs Neo4j `5.26.28`, the version the chart bundles. A Neo4j store upgrade is one-way: a developer's existing `neo4j_data` volume cannot be opened by the old 5.15 server again.

### Removed

- catalog's run sweeper and its two settings, `RUN_HISTORY_RETENTION_DAYS` and `RUN_SWEEPER_INTERVAL_MINUTES`. The startup migration deletes the `:Run` history it used to clear.
- catalog's Postgres connection: no pool (35 connections with the defaults), no outbox relay, no `LISTEN` connection, no `go_sql_*` metrics. Its Flyway job in compose and its Postgres readiness probe are gone. With the defaults and one replica of each service, Postgres now sees 126 connections at most.

## [0.17.0] - 2026-10-28

Schedules are data: an operator sets a schedule's cron in the ui (Edit cron) or with `continuo schedule set-cron`, state fires it from its own database (one run per slot; after a downtime only the latest missed slot fires), and the chart carries no schedules file, so **every cron stops until it is set again**. `helm upgrade` deletes the `<fullname>-schedules` ConfigMap, so copy the crons out of it first. The same release moves every run command to `run.v1.RunService` (each command that starts a run requires a `request_id` and runs once), names state's tables for runs, keys them by tenant, and adds the `continuo run` command group. State migrations V52 to V56 run on upgrade and state replicas of the previous release fail while it rolls out: deploy with no run in flight, cancel every pending or running run once the new release has deployed, and roll back only together with a database restore. The changes are breaking, and while continuo is in beta they ship as a 0.x MINOR. **MINOR.**

### Breaking

- Run state and attempt records are named for runs. State's tables `scheduler_tracker` and `task_tracker` are now `runs` and `tasks` (migration V52): the column holding a run's id is `run_id` in both, and `last_heartbeat_at` is `last_progress_at`. execution-controller's `deployments.schedule_id` is `deployments.run_id` (migration V14, which also renames the `schedule_id` key inside each stored `job_params` to `run_id`), and the Job and pod label `schedule-id` is `run-id`. The migrations run on upgrade and rename in place. Deploy with no run in flight: an execution-controller that starts after the upgrade selects a run's Jobs by the `run-id` label, so a Job created before it carries the old label and is not found by a cancel. The migrations apply before the new pods roll out, so until they are replaced the old state and execution-controller pods fail every query on the renamed tables: a cron fire or a release promoted in that window fails. Cancel or wait out every running run before `helm upgrade`. Anything outside the chart that reads those tables, or selects Jobs by `schedule-id`, must follow the new names. No values change. MINOR.
- The run tables are keyed by tenant. State's `runs`, `tasks`, `task_attempts` and `node_leases` lead every primary key, unique index and composite foreign key with `tenant_id` (migration V53, which gives every existing row the `default` tenant and sets no column default), and the node lease queue is kept per tenant. execution-controller's `deployments` carry the tenant of the dispatch they run (migration V15), and each report it publishes repeats it. Outbox rows are now stored with their tenant inside the payload, as `{"tenant_id": ..., "payload": ...}`. State's V53 and execution-controller's V15 wrap the `task.dispatch:v1`, `run.cancelled:v1` and task report rows still pending when they apply, under the `default` tenant, so those rows publish as they would have. A row an old pod writes after the migration (while the pods roll out) has no tenant and dead-letters when it is published; a lost dispatch or report heals through the attempt reconcile's re-send. A run's id now includes its tenant, so a promote-seed run started before the upgrade has a different id from the one the new state computes: a release promoted before the upgrade and redelivered after it builds its seeds once more. Deploy with no run in flight, and cancel every pending or running run once the new release has deployed. The migrations apply before the new pods roll out, so until they are replaced the old state and execution-controller pods fail every insert into the changed tables. Anything outside the chart that reads or writes those tables must name `tenant_id`. MINOR.
- state serves `run.v1.RunService` and no longer serves `state.v1.StateService`; every run-starting command requires a `request_id`. `RunService` (state/proto/run/v1/run.proto, same port 50051) carries the commands, the run, task, attempt and node reads, the schedule list, the schedule graph and the topology tiles. Every command that starts a run (`StartRun`, `TriggerRerun`, `TriggerRebase`, `TriggerSingleNodeRun`) and `CancelActiveRun` require a UUID `request_id`, and an empty or malformed one is `INVALID_ARGUMENT`. orchestrator's `GetScheduleGraph` and `ListScheduleTopologies` are removed from `OrchestratorQuery`: `RunService` serves them from the nodes and edges state keeps in its own Postgres for the live release, and `continuo schedule graph` no longer emits `owner`, `criticality`, `created_at`, `last_updated_at` or `status`. `continuo schedule graph` of a schedule the live release does not hold answers empty `nodes` and `edges` and exits 0, where it answered `not_found` (exit 3); its `exit_codes` no longer list 3. The ui routes move from `/api/schedulers` to `/api/runs` and from `/api/task-execution` to `/api/attempts`. The CLI's JSON keys are renamed: `schedule_id` is `run_id`, `is_running` is `has_active_run`, `run_count` is `task_count`, and a node history entry's `terminal_status` is `run_status`. State's migration V54 creates `command_requests` and drops `runs.initialization_status` (a run is planned once `planned_at` is set). The migration applies before the new pods roll out, so until they are replaced the old state pods fail every read and insert of `runs`: a cron fire or a release promoted in that window fails. Cancel or wait out every pending or running run before `helm upgrade`. The ui, the CLI and agent-chat move with state, so deploy the whole release together: an old ui or CLI calls a service that no longer exists. Anything outside the chart that calls state's gRPC, calls the ui's `/api/schedulers` or `/api/task-execution`, calls orchestrator's two removed RPCs, parses the CLI's renamed keys or reads `runs.initialization_status` must follow the new names. No values change. MINOR.
- `continuo schedule status <schedule-name>` prints the shape of `continuo run show` for the schedule's latest run: `{"run":{...},"tasks":[{"node","status","attempt","failure_class","failure_reason","wait_reason","waiting_on_run_id"}]}`, and `{"run":null,"tasks":[]}` for a schedule that never ran. Its fields `schedule_name`, `run_id`, `has_active_run`, `last_run_status` and `nodes` (with each node's `service_name`, `schema_name`, `table_name` and `waiting_since`) are gone: the run is under `run` (`run.run_id`, `run.status`, `run.schedule_name`), a node is the string `service.schema.table` under `tasks[].node`, and whether the schedule is held is read from `run.status` being `pending`, `running` or `cancelling`. `continuo schedule list` still reports `has_active_run`, `last_run_id`, `last_run_status` and `last_run_at`. Anything outside the chart that parses the output of `continuo schedule status` must follow the new shape; agent-chat reads it from the CLI's own catalog and needs no change. No values change. MINOR.
- Schedules are no longer read from the chart. state reads its cron schedules from its own database (the `schedules` table), and the chart and docker-compose carry none, so after `helm upgrade` every cron stops firing until it is set again, in the ui (Edit cron on the schedule's card) or with `continuo schedule set-cron`. A schedule with no cron runs only when it is triggered, and a new install has none. `helm upgrade` prints the same note. Nothing is copied from the previous `files/schedules.yaml`: before upgrading, note the crons in the `schedules.yaml` key of the release's `-schedules` ConfigMap (`kubectl -n <namespace> get configmap <fullname>-schedules -o yaml`), which `helm upgrade` deletes, and set each one again once the upgrade has deployed. What an existing values file does with the removed items: state ignores a `SCHEDULES_CONFIG_PATH` in `services[].env`; a `services` list copied from an earlier chart, which is also what `helm upgrade --reuse-values` carries over, still holds state's `schedules` volume with an empty `configMap.name`, and the render now fails on it with `services[state].volumes[schedules]: configMap.name is empty`, so drop that volume, its `volumeMounts` entry and the env key from your `services` list, or upgrade without `--reuse-values`; a state volume that names a ConfigMap of your own still renders and mounts, and state no longer reads it. `values.schema.json` names none of these keys, so it needs no change. No other values change. MINOR.
- A schedule is the dbt tag of the live release's models, and its cron is a row of state's `schedules` table. State migration V55 adds `schedules` (one row per tenant and schedule name: cron, IANA timezone, description, paused flag, next fire, version and who changed it last) and `runs.scheduled_for` with the unique index `uq_runs_scheduled_for`, so a schedule slot has at most one run; V56 drops `schedule_catalog`, `schedule_catalog_state` and `runs.service_metadata`. `StartRun` (`continuo schedule trigger`, `test`, `build`; the ui's Trigger) of a name that no model of the live release carries and that has no cron is `NOT_FOUND`, and of a name that has a cron but no model is refused as an empty selection (`FAILED_PRECONDITION`) with no run; a cron fire of such a name records a `failed` run (`failure_reason` `empty_selection`). The migrations apply before the new pods roll out, so until they are replaced the old state pods fail every read and insert of `runs`: a trigger, a cron fire or a release promoted in that window fails. Cancel or wait out every pending or running run before `helm upgrade`. `helm rollback` leaves the previous `state` failing its schema check and every `runs` read, so roll back only together with a restore of the database. Anything outside the chart that reads `schedule_catalog`, `schedule_catalog_state` or `runs.service_metadata` must read the live release's `topology_nodes.schedule_name` and `schedules` instead. No values change. MINOR.
- `continuo schedule list` and the ui's `GET /api/schedules` name a schedule's cron `cron`, where they named it `cron_expression`, and list every schedule name the live release carries or that has a cron, each with its `timezone`, `description`, `paused`, `next_fire_at`, `version` (0 while the schedule has no cron), `updated_by`, `updated_at`, `model_count` (models of the live release with the schedule's tag) and `cron_words` (the cron in English) beside its last run; the CLI also emits `has_cron`. gRPC `ScheduleSummary` field 2 is renamed `cron` (the field number is unchanged, so the wire format is the same) and gains those fields. A schedule whose stored cron no longer parses (a timezone the timezone database has dropped) is listed with no cron and fires nothing until a new cron is saved over it. Anything outside the chart that parses `cron_expression` must read `cron`. No values change. MINOR.

### Added

- A `run` command group in the CLI, and `continuo schedule runs`. `run show <run-id>` prints one run and the status, attempt number, failure class and reason, and node-lease wait of each of its tasks; `run graph <run-id>` its nodes and the edges among them; `run attempts <run-id> [task-id]` every attempt of its tasks (or one task's) with timings, exit code, error and log and result locations; `run cancel <run-id> <reason>` cancels one run by id; `run rerun <run-id>` re-executes what did not succeed in a failed or cancelled run on the release it ran on; `run rebase-preview <run-id> [with-changed-upstream]` counts what a rebase would re-execute on the live release and prints that release's `release_id`; `run rebase <run-id> <release-id> [with-changed-upstream]` restarts the run from its failure on the live release, and is refused (exit 4, `conflict`) when the live release is no longer `<release-id>`. `schedule runs <schedule-name>` lists a schedule's completed runs, newest first, with a `total_count`. `run cancel`, `run rerun` and `run rebase` are mutating, so the chat asks the user to approve them; `run rerun` and `run rebase` send one request id per invocation like the other run-starting commands, and `run cancel` sends none because a second cancel of a run changes nothing. The chat's tool catalog is derived from `continuo describe`, so agent-chat offers all eight with no change of its own. No values change. MINOR.
- Idempotent commands. A command that starts a run, or cancels a schedule's active run, runs once per tenant and `request_id`: state records the request (`command_requests`, keyed by tenant and request id, with the command, a fingerprint of its parameters and its run) in the transaction that creates or cancels the run, and a repeat of the same id with the same parameters writes nothing and answers with the run of the first call, so a lost response is safe to retry. The same id with other parameters is `ALREADY_EXISTS`, and the CLI reports it as a `conflict` that is not retryable; a call state refuses stores nothing. A call whose id concurrent calls of it keep claiming and rolling back is `ABORTED`, and may be sent again with the same id: the CLI retries it like `UNAVAILABLE`, and the ui answers it with HTTP 503 and `Retry-After: 1`, so the retry of the action sends the same id. A record is kept for at least 30 days (the longer of `RETENTION_DAYS` and the replay horizon). The CLI sends one request id per invocation of such a command (`CONTINUO_REQUEST_ID` overrides it; a value that is not a UUID is refused, exit 2) and retries a command on `UNAVAILABLE` and `ABORTED`, the ui sends one per user action that starts a run or cancels a schedule's active run, and agent-chat one per approved mutating tool call. `continuo_command_requests_total{command,outcome}` (state, counter) counts the commands that end `created`, `replayed`, `conflict` or `no_run`; a command that ends in another error, `ABORTED` included, is not counted. `ListNodeTasks` and `ListNodes` refuse an operation the operation vocabulary does not declare with `INVALID_ARGUMENT`, where they returned an empty result. No values change.
- Crons are set in continuo. State's `RunService` gains `UpsertSchedule` (create or replace a schedule's cron: five fields or a descriptor such as `@daily`, the IANA timezone it is read in, a description and a paused flag; it answers with the schedule as saved and its next three fires), `DeleteSchedule` (remove a schedule's cron, after which it runs only when triggered; removing a cron that does not exist succeeds) and `PreviewSchedule` (the cron in words and its next three fires, writing nothing). None takes a request id. `UpsertSchedule` with an `expected_version` above 0 saves only while the schedule is at that version and is `ABORTED` otherwise; with 0 the last write wins. Only a schedule's first cron needs a model of the live release with its tag (`NOT_FOUND` otherwise); a schedule name longer than 50 characters is `INVALID_ARGUMENT`, and so is a cron the parser refuses (a `CRON_TZ=` or `TZ=` prefix, an empty, `Local` or unknown timezone, a cron that never fires, an `@every` under one minute), with the parser's message. The ui's schedule card shows whether the schedule is scheduled, paused or manual, its cron and timezone, and its next fire or who paused it, warns when a scheduled schedule has no model in the live release, and offers an operator **Edit cron** (**Add cron** on a schedule with none). Its dialog previews the cron as it is typed and saves it with the version it opened with, pauses it, or removes it (`GET /api/schedules/cron-preview`, `PUT /api/schedules/:name/cron`, `DELETE /api/schedules/:name/cron`); a save another edit overtook answers 409 `stale_version` and names who saved last. The CLI gains `schedule set-cron <name> <cron> <timezone> [description]`, `schedule remove-cron <name>`, `schedule pause <name>` and `schedule resume <name>`: `set-cron`, `pause` and `resume` send the version they read, `pause` and `resume` exit 4 (`conflict`) when another edit saved in between and `set-cron` reads again and saves once more first; the client retries them on `UNAVAILABLE` only. The chat's tool catalog is derived from `continuo describe`, so agent-chat offers the four as mutating tools, approved by the user, with no change of its own. No values change. MINOR.
- `continuo_cron_fires_total{outcome}` (state, counter): the fires of the schedules' crons, by `started`, `skipped_active` (the schedule's previous run is still active), `skipped_maintenance`, `empty_selection` and `invalid_node_type` (a `failed` run recorded because the live release gives the schedule nothing it can run), `missed` (the older slots a fire of the latest one left unfired, at most 1000 per fire), and `failed` (a fire that failed or did not end within 30 seconds, rolled back and left its slot for a later pass, counted once per pass that tries it). `continuo_schedules{state}` (state, gauge): the schedules with a cron, of every tenant, `scheduled` or `paused`.
- The render refuses a `services[].volumes` entry whose `configMap.name` is empty on a service the chart mounts no ConfigMap into (anything but execution-controller, agent-remediation and the ui), naming the entry. Such a volume rendered a Deployment the API server rejected at apply time. A volume that names a ConfigMap, and the empty name on the three services above (which falls back to the chart's own ConfigMap), render as before. PATCH.

### Changed

- State fires each schedule from its row in `schedules`, which records the instant of its next fire. A fire starts the run of its slot, stamped with it (`runs.scheduled_for`), and moves the next fire on, in one transaction, so two state replicas or a restart fire a slot once. A slot that came due while state was down fires once, late, when it starts again; only the latest due slot fires, and the older ones are counted (`continuo_cron_fires_total{outcome="missed"}`) and logged. A slot whose schedule still has an active run, or that comes due in maintenance mode, is consumed with no run and not caught up later. A fire that does not end within 30 seconds (one waiting for a promotion's topology lock, for instance) rolls back and its slot fires on a later pass. An edit of a cron takes effect at once: the `schedules` table notifies state on every change, which state hears on one more Postgres `LISTEN` connection per pod, outside its pool, so a state pod holds at most its open limit plus three connections. Behind a transaction-mode pooler no notification arrives, and the loop sees an edit on its next pass, at most 60 seconds later. No values change.
- Maintenance mode also refuses schedule edits: `UpsertSchedule` and `DeleteSchedule` answer gRPC `UNAVAILABLE` with the maintenance message, the ui's cron save and removal answer 503 `maintenance`, and `continuo schedule set-cron`, `remove-cron`, `pause` and `resume` exit 7. `PreviewSchedule` and `ListSchedules` are not refused. No values change.

### Removed

- The `schedules.loaded:v1` stream is retired, with its consumer group `state-schedule-catalog`: orchestrator writes no event when it swaps the topology, and state reads each release's schedule names from its own copy of the topology. dead-letter-controller deletes the stream's key, and its open dead letters are listed as not redrivable. A `schedules.loaded:v1` row orchestrator's outbox still holds when this release deploys is retried and, once its 13 attempts are spent, dead-lettered as not redrivable. MINOR.
- The schedules file `files/schedules.yaml` and the ConfigMap `<fullname>-schedules` rendered from it, `SCHEDULES_CONFIG_PATH` in state's `env`, state's `schedules` volume and `volumeMounts` entry in `values.yaml`, and the `checksum/schedules` annotation on state's pod template (`helm upgrade` no longer rolls state for a schedules change, because there is no schedules file). The docker-compose stack's `config/schedules.yaml` mount and `SCHEDULES_CONFIG_PATH` go too. `helm upgrade` deletes that ConfigMap. MINOR.

### Fixed

- Service entries honor `enabled: false` across Deployments, Services and RBAC, preserve an explicit `replicas: 0`, and expose a configured gRPC port without requiring an HTTP port. An entry with a gRPC port and no HTTP port is probed by a TCP connect to its gRPC port, which works in the Go service images (they carry no Python). Existing values keys and accepted types are unchanged. PATCH.

## [0.16.0] - 2026-10-26

Two runs never write one node at once: a writing task takes its node's lease when state dispatches it and holds it until the task ends, so a run that needs a node another run is writing waits for it (shown as "waiting for node"), and execution-controller's Kubernetes client rate limit is a chart value. An unmodified values file keeps working; the state migration V51 runs on upgrade. **MINOR.**

### Added
- `execution.kubeClientQPS` (default 50, 1–1000; `K8S_CLIENT_QPS` on the shared ConfigMap) and `execution.kubeClientBurst` (default 100, 1–2000, at least `kubeClientQPS`; `K8S_CLIENT_BURST`): the request rate limit of execution-controller's Kubernetes client, which every Job it creates, watches and reads goes through. The client library's own limit of 5 requests per second (burst 10) held back the reads that record how an attempt ended, so a wide level waited about 30 seconds for each result and sent fewer `running` reports; the new defaults lift it. Each request is load on the cluster's API server, so size both to what it can take. A value outside its range, or a burst below the QPS, fails the render, and execution-controller refuses to start on one. An existing values file keeps working and gets the defaults. MINOR.
- Node write leases: two runs never write one node at once. A writing task (every operation but `test`) takes the write lease on its node when state dispatches it, holds it across retries and while `stopping`, and releases it in the transaction that ends the task. A ready task whose node another run's task holds stays `pending` and waits for that run's write, shown as "waiting for node" beside its pending status on the run page and the run graph, linked to the run it waits for; state's lease waker grants a freed node to its oldest waiter and dispatches it, on every release, every 60 s and before the attempt reconcile looks for stalled runs. A lease wait is never failed `stalled` while its node is held by a task in flight, while it is queued behind an older waiter, or while its node is grantable to it: before the attempt reconcile would fail a run waiting for a lease, it grants the freed node to the run's waiting task under the run's lock. A grant that keeps failing, which only a defect in state causes, fails its run as `stalled` once the run has made no progress for 10 minutes, so the node's next waiter is served. gRPC `Task`, `RunGraphNode` and `NodeRun` carry `wait_reason` (`node_lease`), `waiting_on_run_id` and `waiting_since`, and `continuo schedule status` and `continuo node history` emit the same JSON fields, omitted when empty. `continuo_node_lease_waiters` (state, gauge): tasks waiting for the write lease on their node. `continuo_node_lease_wait_seconds` (state, histogram): seconds a task waited before state granted it its lease. `continuo_node_leases_repaired_total` (state): leases the waker deleted because their task had ended without releasing them, which only a defect in state causes. state holds a second Postgres connection per pod outside its pool, a `LISTEN` for lease releases; behind a transaction-mode pooler it grants freed nodes on the waker's 60 s pass and the attempt reconcile's pass instead. State migration V51 adds `node_leases` and `task_tracker.wait_reason` and `lease_wait_since`. A run in flight when it applies keeps running: its tasks not yet dispatched take their leases when dispatched, while a task already dispatched holds none, its retries included, and writes without one until it ends. No values change. MINOR.

## [0.15.0] - 2026-10-26

agent-chat and agent-remediation reach the outside world only through egress-proxy, on by default, and with `networkPolicy.enabled` a NetworkPolicy drops every connection that skips it. An install whose agents reach a host that is not on the proxy's allowlist, or a Postgres or Redis at a host name that resolves to a public address, needs `egress.allowedDomains`, `egress.privateDomains` or `egress.directDestinations` (or `egress.enabled=false`) before it upgrades; apart from the render failures listed under Breaking, an unmodified values file keeps working. **MINOR.**

### Breaking

- agent-chat and agent-remediation reach the outside world only through egress-proxy, on by default (`egress.enabled`). The chart sets `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY` on both agents and, with `networkPolicy.enabled`, adds egress NetworkPolicies. The agents may resolve names, reach every pod in the release namespace, an external Postgres or Redis on its configured port (on a private network, or as a pod of any namespace), the pods of another namespace on the port of each in-cluster address they are given there (`global.*GrpcAddr` or a URL in their `env`), and `egress.directDestinations`; egress-proxy reaches public addresses on its allowlisted ports, and private ones only on the ports of entries that allow them. `NO_PROXY` lists the release's own Services in every form and on every port, and every other in-cluster address the agents are given as `host:port`; an address in another namespace written as `<name>.<namespace>`, without `.svc`, goes through the proxy, which refuses it unless the allowlist names it. An install whose every destination is an IP address has an empty allowlist: no egress-proxy object and no proxy variable render, and the agents' NetworkPolicy still applies. Every IP address the agents are given (the host of a URL or `host:port` in their `env`, of a `global.*GrpcAddr`, of `llm.baseUrl`, `GITHUB_BASE_URL` or `s3.endpointUrl`) is reached directly on its port, because egress-proxy admits host names only, and so is an external Postgres or Redis whose `externalDatabase.host` or `externalRedis.host` is an IP address outside the private ranges. Affected: an install whose agents reach a host that is not on the allowlist (`kubectl get configmap <release>-egress-proxy`), a Postgres or Redis at a host name that resolves to a public address (`helm upgrade` names the configured host), or a service in another namespace reached through a `<name>.<namespace>` address (write `<name>.<namespace>.svc`). Before upgrading, add such a host to `egress.allowedDomains` (or `egress.privateDomains`, when it resolves to a private address) and such an address to `egress.directDestinations`, or set `egress.enabled=false` to keep open egress; `helm upgrade --reuse-values` from a chart without an `egress` block gets the lockdown too. With `networkPolicy.enabled=false` nothing stops a connection that skips the proxy, and `helm upgrade` prints a warning. egress-proxy logs each refusal (`kubectl -n <namespace> logs -l app.kubernetes.io/name=egress-proxy --tail=-1 | grep "egress denied"`). The render fails, naming the key, on: a `services` entry for either agent whose `env` or `secretEnv` sets `HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY` (in either case) or `S3_ENDPOINT_URL` while `egress.enabled` is true; a `GITHUB_BASE_URL` in the `secretEnv` of either agent (the allowlist reads agent-remediation's `env`); an `LLM_PROVIDER` in the `secretEnv` of either agent, or in its `env` with a value other than `__LLM_PROVIDER__` (the allowlist follows `llm.provider`); an `llm.baseUrl`, `GITHUB_BASE_URL` or `s3.endpointUrl` whose host is no DNS host name egress-proxy accepts (an underscore, as in `http://vllm_x:8000`) or whose port is outside 1-65535, where a DNS-valid host name or the IP address fixes it; an `egress.directDestinations` entry that is malformed or covers loopback, link-local, the unspecified network, a cloud metadata address, IPv4-mapped or NAT64 addresses of those, or every address (prefix length 0), so a whole `100.64.0.0/10` or `fc00::/7` fails and its narrower ranges are listed instead; an IP address the agents are given or an external datastore's IP address that lies in link-local or a cloud metadata range, is no valid address or has a port outside 1-65535; and, with `networkPolicy.enabled` and an external Postgres or Redis, an `externalDatabase.port` or `externalRedis.port` that is not a port from 1 to 65535. MINOR.

### Added

- `egress.directDestinations` (default `[]`) lists the addresses the agents reach without the proxy, as `{cidr, ports}` entries: a Postgres or Redis on a public address, for one. Each entry is checked as written (a CIDR with a prefix length of at least 1, ports as whole numbers from 1 to 65535; write them without a leading zero, because YAML reads an unquoted `0443` as the octal number 291 and the chart cannot detect it) and reaches `NO_PROXY` and the agents' NetworkPolicy. Every IP address the agents are given (the host of `llm.baseUrl`, `GITHUB_BASE_URL`, `s3.endpointUrl`, or of a URL or `host:port` in their `env` or a `global.*GrpcAddr`) and an external Postgres or Redis at a public IP address are added to it for you, on their ports. MINOR.

## [0.14.0] - 2026-10-24

A cancel is asynchronous: state moves a run to `cancelling` and its tasks in flight to `stopping`, execution-controller deletes each attempt's Job and reports it `stopped`, and the run then ends `cancelled`; the `schedule.cancelled:v1` stream is replaced by `run.cancelled:v1`. Runs in flight when this release deploys are not carried over: cancel them once it has deployed. The chart also deploys egress-proxy, a forward proxy for the two LLM agents' outbound traffic; the agents do not use it in this release. **MINOR.**

### Breaking

- A cancel is asynchronous. state moves the run to `cancelling` and its tasks in flight to `stopping`; execution-controller deletes each attempt's Job and reports the attempt `stopped` once its pods are gone; the run then ends `cancelled`. While a run is `cancelling` it holds its schedule: no cron fire and no manual trigger creates a second run, and a rerun or rebase of it is refused until it is `cancelled`. A cancel of a run with nothing in flight still ends it `cancelled` at once, and a second cancel of a `cancelling` run succeeds and changes nothing. A client that treats the answer of a cancel, or the `cancelled` status, as "the run's work has stopped" must wait for `cancelled`: `continuo schedule cancel` now reports `cancelling`, and the ui shows a `cancelling` run and its `stopping` tasks. A warehouse statement a pod sent may outlive the pod, so `cancelled` means no pod of the run can run again, not that the warehouse has stopped. MINOR.
- The `schedule.cancelled:v1` stream is replaced by `run.cancelled:v1` (consumer group `executor-run-cancelled`), which names the attempts state still waits on and is sent again for them 5 minutes after the cancel, then at gaps of 10, 20, 40 and 60 minutes, and every 60 minutes after that. dead-letter-controller deletes the retired stream, and its open dead letters are listed as not redrivable. execution-controller keeps a fence per cancelled run (`cancelled_runs`, 30 days): a dispatch of a fenced run creates no Job and is answered `stopped`, and the fence deletes the Jobs of the run it holds no record of. MINOR.
- Runs in flight when this release deploys are not carried over: cancel every pending or running run once it has deployed. state cancels by itself, when it starts, every active run it did not plan. The attempt status `cancelled` is `stopped`, and the migrations rename it in place: state V50 (`cancelling` runs, `stopping` tasks, `stopped` attempts, `task_attempts.stop_requested_at`) and execution V13 (`cancelled_schedules` becomes `cancelled_runs`; the `stopped` outcome). MINOR.

### Added

- egress-proxy, a new service: a forward proxy that admits a connection only to a host and port on its allowlist and resolves the name itself, refusing loopback, unspecified, link-local and cloud-metadata addresses and, unless the entry allows them, private ones. The chart deploys it (Deployment and Service `egress-proxy`, port 3128, two replicas) and renders the allowlist into the ConfigMap `<release>-egress-proxy` from `llm.baseUrl` (else the provider's public API), the `GITHUB_BASE_URL` of agent-remediation's `services` entry with `codeload.github.com` for archive downloads, `s3.endpointUrl` when `minio.enabled` is false, `egress.allowedDomains` and `egress.privateDomains`. A URL whose host is an IP address, is no valid host name (an underscore, no scheme) or has a port outside 1-65535 is left out of the allowlist, and when nothing is left (every URL is left out and no domain is listed) no egress-proxy object renders, because the proxy refuses to start on an empty list. `egress.enabled` (default true), `egress.proxy.replicas` (2), `egress.proxy.maxTunnels` (1024) and `egress.proxy.resources` are optional; a release whose values hold no `egress` block (`helm upgrade --reuse-values` from an older chart) runs the proxy with these defaults. Each `egress.allowedDomains` and `egress.privateDomains` entry is checked as written, and rendering fails naming the key and the entry on one that is not a host name with an optional port; a port is written without a leading zero. `metrics.port` may not be 3128 or 8093, and a `services` entry may not be named `egress-proxy`, while the proxy renders. The agents do not use the proxy yet.
- `continuo_runs_cancelling` and `continuo_runs_cancelling_overdue` (state, gauges): runs in `cancelling`, and those that have waited more than 15 minutes for their attempts to stop (state also logs the attempts it waits for). `continuo_run_cancel_seconds` (state, histogram): seconds from a run's cancel to its end as `cancelled`.
- `continuo_attempts_stopped_total` (execution-controller): attempts reported `stopped` because their run was cancelled. `continuo_fenced_jobs_deleted_total{reason}` (execution-controller): Jobs deleted because no row deploys them, with reason `fenced_run` (their run is fenced) or `ended_undeployed` (their row ended before it was deployed, for example after a failed create call).
- gRPC `SCHEDULER_STATUS_CANCELLING` and `TASK_STATUS_STOPPING`, and the attempt status `stopped`; the run page and `continuo schedule status` show them. No values change.

### Removed

- execution-controller's `CANCELLED_SCHEDULES_TTL_HOURS` and `CANCELLED_SCHEDULES_SWEEP_INTERVAL_MINUTES`: a run's fence is kept 30 days and swept hourly. The chart never set them; a `services[].env` override that still does is ignored.

## [0.13.0] - 2026-10-23

state decides every attempt of every task and execution-controller runs exactly one attempt per dispatch: a failed attempt is retried by its failure class, each task's Job is stopped at its timeout, and a run left with nothing in flight fails as `stalled`. `runs.taskMaxRetries`, `runs.taskTimeoutHours` and `execution.startTimeoutMinutes` are new with defaults, and an existing values file keeps working. **MINOR.**

### Added
- Domain teams declare a node's task timeout: `meta.timeout_minutes` on a dbt node (inherited from `dbt_project.yml`), `timeout_minutes` on a Python contract entry (only when both the CLI that builds the contract and the image base the service's nodes run in are continuo-python-runtime 0.10.0 or later; with an older image base every run of every node of that service fails when it loads its contracts). The value must be an integer from 1 to 10,080 minutes, or the release is rejected as `invalid_artifact` naming the node. It is outside the content hash, so a release that changes only a timeout promotes without validation. state stores it per release (`topology_nodes.timeout_seconds`, migration V46); the node page and `continuo node list` show the timeout a node's tasks get and whether it is declared or the install default (`timeout_seconds`, `timeout_declared`). Each task's Job is stopped at its timeout (see `runs.taskTimeoutHours`). MINOR.
- `runs.taskMaxRetries` (default 2, 0–10; `TASK_MAX_RETRIES` on the shared ConfigMap): how many retries a task gets after its first attempt, stamped on each task when its run is created. state retries a failed attempt at once while its task has retries left, unless the attempt failed by timing out or because its dispatch cannot run (failure classes `timeout` and `invalid`). A budget of 0 fails a task on its first failure. A value outside the range fails the render, and state refuses to start on one. MINOR.
- `runs.taskTimeoutHours` (default 24, 1–168; `TASK_TIMEOUT_SECONDS` on the shared ConfigMap): how long a task's container may run when its node declares no `timeout_minutes`, and how long a validation, seed-build or compile Job may run. Every such Job carries `activeDeadlineSeconds` = the start timeout + its timeout; Kubernetes stops it there and the attempt fails `timeout deadline_exceeded`, which is not retried. A value outside the range fails the render, and state and execution-controller refuse to start on one. MINOR.
- `continuo_runs_stalled_total` (state): runs state failed as `stalled`, which only a defect in state causes.
- `execution.startTimeoutMinutes` (default 15, 1–120; `JOB_START_TIMEOUT_SECONDS` on the shared ConfigMap): how long a Job's pod may take, after the Job is created, to start any container (init or main) — waiting for a node, pulling images, mounting Secrets. Past it execution-controller deletes the Job and fails the attempt as `start_timeout`; work a container does once it runs does not count. A value outside the range fails the render, and execution-controller refuses to start on one. MINOR.

### Changed
- execution-controller observes every Job, task and release leg alike, through a watch on its Jobs and pods instead of polling each one: a task is reported running when its main container starts and finished within about a second of its pod. A pod waiting on an image it cannot pull, a missing Secret or ConfigMap, or a container the runtime cannot create has its Job deleted, and its attempt is reported failed once the pod is gone, so a retry never runs beside it. A pod that has not stopped 15 minutes after its deletion raises `continuo_attempts_awaiting_pod_stop`. Each attempt the watch sees fail records why it failed (`deployments.facts`), and a task's retry Job is named `<prefix>-<first 8 characters of the run id>-r<attempt>` without ever cutting the run-id part; a retry whose node prefix must be cut ends it with a short hash of the full prefix, so two nodes of one run whose attempt-0 Job names differ keep different retry Job names. execution-controller refuses to start until the execution database migration has applied.
- state records every attempt of every task in `task_attempts` (migration V44): which Job ran it, when it was dispatched, queued, started and finished, its status, exit code, failure class and reason, log and run results. The `task_execution` table is dropped (migration V45), and the execution history of earlier runs is not carried over. state refuses to start until its migration has applied.
- The run page shows each task's attempts, for the latest run and for historical runs alike.
- `continuo node history` and state's gRPC rename `retry_count` to `attempt` (same field numbers) and carry `failure_class` and `failure_reason`. gRPC `ListTaskAttempts` replaces `ListTaskExecutions` and `GetTaskExecution`.
- state owns every attempt of every task: it numbers the attempt, names its Job, sends it on `task.dispatch:v1` with the attempt's task timeout and, when an attempt fails, decides in the same transaction whether to dispatch the next one by the failure's class. execution-controller runs exactly one attempt per dispatch, however often it is delivered, labels its Job with `attempt` and gives its pods `TASK_ATTEMPT`, and reports it on `task.status.updated:v2`: `queued` once accepted, `running` once its main container starts, and the final report, with its class and reason, once no pod of it can run again. It records each attempt's number and the last report it sent (`deployments.attempt`, `deployments.last_report`, execution migration V12). It never retries a task. A Job name another task's or attempt's Job holds fails the attempt `invalid job_name_collision`; a Job Kubernetes refuses on every try fails it `infra create_failed`, but only once a live read of the API finds no Job.
- Tasks have two more statuses, `dispatched` (sent, not yet accepted) and `queued` (accepted, waiting for a slot; state migration V47); a failure with retries left never shows the task `failed`. The ui shows both (queued titled "waiting for a slot"), `continuo schedule status` names them, and gRPC `TaskStatus` gains `TASK_STATUS_DISPATCHED` and `TASK_STATUS_QUEUED`.
- state asks execution-controller about an attempt it has heard nothing of, by sending its dispatch again with its known status: while unacknowledged, after 5 minutes, then at gaps of 10, 20, 40 and 60 minutes and every 60 after that; once acknowledged, after 30 minutes of silence and then every 30. A run with no attempt in flight and no progress for 5 minutes fails as `stalled`. A run that fails without a failed task records why (`stalled`, `empty_selection`, `invalid_node_type`; `scheduler_tracker.failure_reason`, state migration V47): the ui shows it beside the run's status, and gRPC `Scheduler.failure_reason` and `RunSummary.failure_reason` carry it. State migrations V48 and V49 restate the column comments of `task_attempts.next_check_at` and `scheduler_tracker.last_heartbeat_at` and change no schema.
- Runs in flight when this release deploys are not carried over: cancel every pending or running run once it has deployed. Their tasks were dispatched on `query.model:v1`, which nothing reads any more. MINOR.
- Node duration statistics count succeeded attempts only. No values change. MINOR.
- The default `validation.imageTag` moves from `v0.7.0` to `v0.10.0` (continuo-python-runtime 0.10.0), the first runtime that accepts `timeout_minutes` on a Python node. An install that leaves `validation.imageTag` unset pulls the new image on `helm upgrade`; an install that pins its own `imageTag` is unaffected, and no values key changes. A Python domain repository declares `timeout_minutes` only when both the CLI that builds its contract and the image base its nodes run in (`FROM …continuo-python-runtime-<engine>:v0.10.0` or later) are continuo-python-runtime 0.10.0 or later; with an older image base every run of every node of that service fails when it loads its contracts. MINOR.

### Removed
- orchestrator's dispatch watchdog, which cancelled a run that made no progress for 30 minutes, and its requirement for `STATE_GRPC_ADDR`: state fails a stalled run itself, and no healthy run waiting for a slot is cancelled any more. orchestrator calls no state RPC, so the NetworkPolicy on state's gRPC port (50051) admits agent-chat and ui only, and gRPC `ListStuckCandidates` is gone. `global.stateGrpcAddr` and `STATE_GRPC_ADDR` stay on the shared ConfigMap, which ui still reads. No values change. MINOR.
- The `query.model:v1`, `task.status.updated:v1` and `task.execution.recorded:v1` streams are retired: dead-letter-controller deletes them, and their open dead letters are listed as not redrivable. execution-controller no longer warns that it ignores `DEFAULT_TASK_MAX_RETRIES`.
- execution-controller's default `env` drops `K8S_CHECK_DELAY_SECONDS` and `K8S_FIRST_CHECK_DELAY_SECONDS`, which nothing reads any more; a values file that still sets them keeps working. The `check.k8s:v1` stream is retired: dead-letter-controller deletes it, and its open dead letters are listed as not redrivable.

### Fixed
- dead-letter-controller lists a dead letter as not redrivable, and says why in `not_redrivable_reason` (shown by `continuo dlq list` and `dlq show`), when its stream is retired or the streams contract does not name its stream or consumer group, and refuses to redrive it (gRPC `FAILED_PRECONDITION`, `continuo dlq redrive` exit 4). A redrive into a retired stream reported success and lost the message. No values change. PATCH.

### Security
- Service and CLI images are built with Go 1.27.3, and every Go module requires Go 1.26.10: both fix GO-2026-6809 in `crypto/x509` certificate verification (compromised intermediate certificates are distrusted). No values change. PATCH.

## [0.12.0] - 2026-10-16

`llm.baseUrl` is new, with an empty default that keeps each provider's public address; an unmodified values file upgrades unchanged, including with `--reuse-values`, unless it sets `LLM_BASE_URL` through `services[].env` or `services[].secretEnv` (see Breaking). **MINOR.**

### Breaking

- A `services` entry for agent-chat or agent-remediation whose `env` or `secretEnv` sets `LLM_BASE_URL` fails the render ("services[name=...].env sets LLM_BASE_URL" or "services[name=...].secretEnv sets LLM_BASE_URL", each followed by ", which the chart sets itself: set llm.baseUrl instead"). Before upgrading, move the value to `llm.baseUrl`, as the server root without `/v1`; this is the setting an install running `llm.provider: openai-compatible` used. MINOR.

### Added

- `llm.baseUrl` (default empty) points the agents at an LLM server: the root of an OpenAI-compatible server (`llm.provider: openai-compatible`, e.g. Mistral, OpenRouter, Groq, or a vLLM/Ollama you host), or a gateway in front of Anthropic or OpenAI. The chart sets it on agent-chat and agent-remediation as `LLM_BASE_URL`; a `services` entry whose `env` or `secretEnv` sets `LLM_BASE_URL` fails the render. Give the root without `/v1`: the render fails on a URL ending in `/v1`, on anything but an http(s) URL with a host, on a `user:password@`, `?query` or `#fragment` (put the key in `llm.apiKey`), and on `openai-compatible` without it. A release whose values hold no `llm.baseUrl` (`helm upgrade --reuse-values` from an older chart) renders with the default.

### Changed

- agent-chat reads `LLM_BASE_URL` for every provider, not only `openai-compatible` (agent-remediation already did). Both strip a trailing slash from it and refuse to start on one ending in `/v1`, or holding a `user:password@`, `?query` or `#fragment`. agent-chat's LLM client now honours `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY`. `llm.provider` accepts only `anthropic`, `openai` and `openai-compatible`; the schema rejects any other value.
- Every run records the release it runs on and that release's promotion seq: the live release for scheduled, triggered, rebased and single-node runs, the source run's for reruns and single-node runs pinned to a past run. Every task records its node's key in that release.
- The state service serves run graphs, run lists and active-run drift (`GetRunGraph`, `ListRuns`, `ListActiveRunDrifts`), read from each run's own release, and `ListNodeRuns` returns each run's content hash. The ui's run graph, drift badge and run list and the CLI's `node history` read them from the state service.
- Releases a run names are kept by topology retention, finished runs included.
- The state service plans every run itself, in the transaction that creates it, and starts its ready tasks. Recording a task's status starts the tasks a success makes ready and skips the pending tasks below a task that failed on its last attempt, so a run with a failure finishes `failed` as soon as nothing else can run instead of waiting for the dispatch watchdog. The orchestrator no longer takes part in running runs.
- A trigger that cannot make a valid run is refused and creates no run, instead of recording a `failed` or `skipped` run: a single-node run of a node the live release does not hold (gRPC `NOT_FOUND`, HTTP 404); a single-node `test` of a node without data tests, a trigger of a schedule with no node in the live release, and a rerun or rebase of a `test` run or of a run that names no release (`FAILED_PRECONDITION`, 409); a full refresh of a node type that cannot be rebuilt from scratch (`INVALID_ARGUMENT`, 400). A cron fire on a schedule with no node in the live release still records a `failed` run, and a whole-schedule `test` of a schedule without data tests still records a `skipped` one.
- **Rerun failed nodes → Latest snapshot** (a rebase) restarts the failed run from its failure on the live release: it re-runs the nodes that failed or were skipped, the live schedule's nodes the failed run never ran, every node below those and, with "Include changed upstream nodes" (checked by default in the ui), every node upstream of what it re-runs whose `content_hash`, node type, secret or upstream nodes changed since the release it was last built on, so a fix to the node that caused the failure is picked up, also when the failed run is itself a rebase that inherited that node from an earlier run. A new image tag alone is not a change. Before it starts, the dialog previews the selection: how many nodes run and why, and each changed upstream node with how many nodes it feeds and how long its last successful run took; unchecking the option re-runs only the failed part. The state service gains `PreviewRebase`, and `TriggerRebase` takes `include_changed_upstream` and `expected_release_id`: a rebase previewed on a release that is no longer live is refused (`FAILED_PRECONDITION`, "the live release changed; preview again"; HTTP 409 `release_moved`) and the dialog previews again. A caller that sends neither field gets the rebase without changed upstream nodes and no release check. No values change.
- The state Deployment rolls with strategy `Recreate`: its previous pod stops before the new one starts, because both would otherwise consume the task status stream and an old pod would record a success without dispatching the tasks it unblocks. state is unavailable for the seconds between the two; tasks keep running and their statuses wait on the stream. No values change.
- Upgrade: on its first start on this version, the state service cancels every pending or running run it did not plan (cancelled by `system`). Such runs were created by continuo 0.11.x or earlier and cannot be rerun: trigger their schedules again. To keep them, upgrade with no run active: turn maintenance on, wait until no run is pending or running, upgrade, then turn maintenance off. `helm upgrade` prints the same note. No values change.

### Removed

- The orchestrator's `ListRuns`, `GetRunGraph`, `ListActiveRunDrifts` and `GetNodeRunHistory` RPCs.
- The Redis streams `scheduler.started:v1`, `run.entries.dispatched:v1`, `run.entries.dispatch_failed:v1`, `trigger.rerun:v1`, `trigger.rebase:v1`, `trigger.single_node_run:v1`, `trigger.promoted_seeds:v1`, `node.updated:v1` and `run.finalized:v1`: nothing writes or reads them, and dead-letter-controller deletes their keys.
- The orchestrator's `cancelled_schedules` table (orchestrator migration V16) and its `ORCHESTRATOR_RECONCILER_INTERVAL_SECONDS`, `CANCELLED_SCHEDULES_TTL_HOURS` and `CANCELLED_SCHEDULES_SWEEP_INTERVAL_MINUTES` settings. The chart never set them; the orchestrator ignores them if a `services[].env` override still does.

## [0.11.0] - 2026-10-13

### Breaking
- release-controller's database drops the columns that held topologies inline in Postgres — `release_pipeline_runs.candidate_topology`, `release_pipeline_runs.parsing_at_upgrade` and `current_prod.topology_snapshot` — and release-controller drops the startup steps that moved their contents into object storage. An install must have run release-controller of continuo 0.10.0 at least once before it upgrades to this release. The release database migration refuses to run otherwise: while a run still holds an inline candidate topology, a run left parsing by that earlier upgrade is still parsing, or `current_prod` names a release with no topology object, it fails with "upgrade to continuo 0.10.0 and let release-controller start once before upgrading to this release" and drops nothing. From an older release, upgrade to 0.10.0 first, wait until release-controller is Ready, then upgrade to this release. Upgrade with no release in flight (maintenance on, the active release finished): a release-controller 0.10.0 pod still serving during the upgrade fails any promotion it handles once the column is dropped. release-controller refuses to start until that migration has applied, so with the bundled Postgres, where pods start before the `db-init-migrate` Job ends, it restarts until the Job completes; if the migration refused, release-controller keeps exiting with a message naming the Job and 0.10.0, and the previous release's data is untouched. No values change. MINOR.

## [0.10.0] - 2026-10-13

A new service, dead-letter-controller, stores every dead letter in its own database, `continuo_dead_letter`, and serves them to `continuo dlq list`, `show` and `redrive`. Stream consumers dead-letter the messages they cannot process and pause while a dependency refuses connections, every Go service bounds its handlers' run time and its Postgres pool, outbox relays publish as soon as the writing transaction commits (Postgres `LISTEN`/`NOTIFY`), keep the rows of one aggregate in creation order in every service and give every row one retry budget, `database.pool` sets the pool limits install-wide, orchestrator, release-controller and remediation honour `externalDatabase.sslMode`, every Go service serves Prometheus metrics at `/metrics` on `metrics.port`, and `helm upgrade` rolls services whose mounted ConfigMap changed. dead-letter-controller now trims every Redis stream every 5 minutes, storing the entries a lagging consumer group still needs as dead letters before it trims past the retention, and the `stream-reaper` CronJob and image are removed; `streamReaper.enabled` and `streamReaper.retention` keep their meaning and `streamReaper.schedule` is ignored. `maintenance.enabled` (new, default false) puts continuo in maintenance mode: no new work starts and work already running finishes. New values with safe defaults; an unmodified values file upgrades unchanged, including with `--reuse-values`. A values file that overrides the whole `services:` list does not get dead-letter-controller: add its entry from the chart's `values.yaml`, and `CONTINUO_DEAD_LETTER_ADDR` to agent-chat's `env`, or `continuo dlq` cannot reach it. Every Go service and topology-controller now log at `global.logLevel`, which must be `DEBUG`, `INFO`, `WARN`, `WARNING` or `ERROR` in any case: any other level fails the install and upgrade, and a service refuses to start on it, like `streamReaper.retention` above; `message_processing` dedup rows are pruned after 30 days in every service that writes them, and execution-controller and agent-remediation prune their processed outbox rows; the shared ConfigMap drops `STATE_SERVICE_GRPC_ADDR` and `DEAD_LETTER_CONTROLLER_GRPC_ADDR`, which no service read, and execution-controller's default `env` drops `IMAGE_TAG`. execution-controller admits Jobs atomically under `execution.maxConcurrentJobs` (new, default 50), counted across replicas. topology-controller writes each release's resolved topology once to object storage (`tenants/default/topologies/<release_id>/topology.json.gz`, in the existing bucket) and announces it on `manifest.loaded.candidate:v2`; release-controller reads it from there instead of storing it in Postgres, and an object-storage outage while a release is resolved now pauses that release until storage is back instead of rejecting it. release-controller numbers every promotion (`promotion_seq`) in the transaction that moves `current_prod` and announces it by reference on `release.promoted:v2`; orchestrator applies a promotion only when its number is higher than the live one, so a late or redriven older promotion no longer reverts the live topology or the schedule catalog. state keeps its own copy of every promoted topology and loads a dbt seed whenever the live release's content for it differs from the version last loaded, and `release.seeds.pending:v1` is retired. **MINOR.**

### Added
- `maintenance.enabled` (default false) puts continuo in maintenance mode: no new work starts and work already running finishes. While enabled, ui, the public release API (`POST /releases`) and the CLI (`continuo schedule trigger`/`build`/`test`, `continuo node trigger`/`build`/`test`/`full-refresh`, `continuo dlq redrive`) refuse new work with HTTP 503 / gRPC `UNAVAILABLE` and the message "continuo is in maintenance mode", and exit with code 7 (the `maintenance` CLI code). state skips cron fires (they are not caught up after maintenance is off). release-controller activates no queued release. agent-remediation records each fix attempt that comes due as skipped, and **Retry remediation** (in the UI) starts it once maintenance is off. Runs, releases and fix verifications already in progress complete. Changing it restarts every continuo service (the shared ConfigMap changes); turn it on with `helm upgrade <release> <chart> --reuse-values --set maintenance.enabled=true` and off again with `--set maintenance.enabled=false`. Five services (`state`, `release-controller`, `agent-remediation`, `dead-letter-controller`, `ui`) refuse to start unless `MAINTENANCE_ENABLED` is exactly `true` or `false`. The chart always sets it; a deployment that does not use the chart must set it.
- dead-letter-controller, a new service, stores every dead letter in its own database, `continuo_dead_letter`, created and migrated by the install like the others. It stores the messages stream consumers give up on (`consumer.dead_letter:v1`) and the outbox rows relays give up on (`outbox.dead_letter:v1`). It serves `DeadLetterService` on gRPC port 50055 (`global.deadLetterControllerGrpcAddr`, default `dead-letter-controller:50055`), which `continuo dlq list`, `continuo dlq show` and `continuo dlq redrive` use; agent-chat reaches it through `CONTINUO_DEAD_LETTER_ADDR`, which the chart sets from `global.deadLetterControllerGrpcAddr`. A redrive republishes the stored message to its original stream, only to the consumer group that failed it, within 30 days of the original message; older dead letters are deleted. Its metrics add `continuo_dead_letters_total`, `continuo_dead_letters_redriven_total`, `continuo_dead_letters_expired_total`, `continuo_dead_letter_backlog` and `continuo_dead_letter_oldest_open_age_seconds`.
- Outbox dead letters carry the fields the failed row would have published (`original_fields`), its creation time and its outbox table, so they can be redriven.
- `database.pool.maxOpenConns` and `database.pool.maxIdleConns` (optional; default 0 keeps each service's own limit) bound every Go service's Postgres pool, published as `DB_MAX_OPEN_CONNS` / `DB_MAX_IDLE_CONNS` on the shared ConfigMap. Each service now has an explicit limit (open/idle): state 20/10, orchestrator 35/5, execution-controller 30/5, release-controller 15/5, remediation 10/5, agent-remediation 10/5, agent-chat 20/5, dead-letter-controller 12/5. Set the two together: the render fails when `maxIdleConns` exceeds `maxOpenConns` or is set without `maxOpenConns`. A service refuses to start on a limit that is not a whole number of at least 1, on an idle limit above its open limit, or on an idle limit above its own default open limit when no open limit is set.
- Every Go service serves Prometheus metrics at `/metrics` on a listener of its own, on `metrics.port` (default 9464, `METRICS_PORT` on the shared ConfigMap). They cover consumer handler durations by result, dead letters, infrastructure pauses, consumer lag and pending entries per group, outbox rows published and failed, outbox backlog, the age of the oldest open row, dead-lettered rows, Postgres pool statistics, and Go runtime and process metrics. Lag and backlog are read when scraped. `metrics.podAnnotations` (default true) adds `prometheus.io/*` pod annotations. `metrics.scrapeNamespaceSelector` (default empty) adds a NetworkPolicy that admits the selected namespaces to the metrics port only. A service refuses to start when it cannot bind the port, and rendering fails when `metrics.port` equals a service's HTTP or gRPC port.
- `execution.maxConcurrentJobs` (default 50, `MAX_CONCURRENT_JOBS` on the shared ConfigMap) caps the Jobs execution-controller holds at once: every task, whole-DAG test, validation, seed-build and compile Job takes a slot from admission until its outcome is recorded; per-release schema-operation Jobs take none. The cap holds across replicas and during a rolling update. Rendering fails on a value below 1, and execution-controller refuses to start on one.

### Changed
- Promotions travel by reference on `release.promoted:v2` (topology URI, SHA-256 and `promotion_seq`); `release.promoted:v1` is retired and dead-letter-controller deletes its key. orchestrator and state ignore a promotion older than the live one. The ui's drift badge counts promotions. On its first start after the upgrade release-controller writes the topology object of the current prod release and re-announces it; orchestrator's `topology_state` table is dropped. The release-controller image ships `announce-topology`, an operator command that publishes a topology file (or re-announces the current prod release) under a fresh `promotion_seq` without changing `current_prod`; the benchmark harness and the e2e suite use it.
- orchestrator's `OrchestratorQuery` gRPC fields that carry a promotion seq are named for it: `GetScheduleGraphResponse.promotion_seq`, `GetRunGraphResponse.run_promotion_seq` and `latest_promotion_seq`, `ListActiveRunDriftsResponse.latest_promotion_seq` and `ActiveRunDrift.run_promotion_seq`. Their field numbers are unchanged, so the wire format is the same and clients built from either name read the same value. The ui's `/api/schedules/:name/graph` and `/api/runs/:run_id/graph` responses use the same names, the drift badge reads "source N releases behind latest" ("source 1 release behind latest" for one) and the latest-topology chip reads "promotion N". A browser tab left open across the upgrade shows no drift badge or promotion chip until it is reloaded. No values change.
- With an external bucket (`s3.*`), orchestrator and state also need read access to the `tenants/` prefix.
- state reads each promoted release's topology artifact from object storage. The chart now gives state the S3 credentials and admits it to the bundled MinIO; state refuses to start without `S3_ENDPOINT_URL`, `S3_BUCKET` and `AWS_DEFAULT_REGION`, which the chart's shared ConfigMap sets. No values key changes.
- state stores every promoted release's topology (its nodes and the edges between them) in its own database, once per release, and keeps its own live release, moved only by a higher `promotion_seq`; a new migration (state V40) adds `topology_releases`, `topology_nodes`, `topology_edges`, `live_release`, `node_materializations` and `scheduler_tracker.release_id`. state now decides seed loads itself: a dbt seed of the live release is loaded when its `content_hash` differs from the version state last recorded as loaded into the warehouse, in one `promote-seed-<id>` run per check, right after each promotion and every 60 seconds. A seed already at the live content is not reloaded (a new image alone reloads nothing), at most one load of a seed runs at a time, and a load that failed is not retried until the seed's content changes or an operator reruns the run. While maintenance is on, no seed load starts. The version a seed holds is recorded when a promote-seed run, or a rerun of one, succeeds. On the first promotion state applies after the upgrade, the seeds that promotion did not change are recorded as already loaded; state's new consumer group then reads the promotions the stream still holds, oldest first, so a seed changed among them may be loaded once more than needed. state deletes a stored topology once it is older than `RETENTION_DAYS`, unless it is live or a pending or running run builds it. orchestrator dispatches a seed run only once its own topology has reached the promotion the run was planned against, waiting up to 30 seconds and then retrying. `release.seeds.pending:v1` is retired; dead-letter-controller deletes its key.
- The resolved candidate topology of each release is an immutable gzipped JSON object under `tenants/default/topologies/<release_id>/` in the configured bucket, written by topology-controller and announced with its SHA-256 on `manifest.loaded.candidate:v2` (`manifest.loaded.candidate:v1` is retired; dead-letter-controller deletes its key). release-controller verifies the checksum on every read; a missing or corrupt object rejects the release with `internal_error`. An object-storage connection failure or 5xx no longer rejects a release: topology-controller and release-controller pause and retry until storage answers. If you set `s3.*` for an external bucket, topology-controller needs write access and release-controller read, write and delete access to the `tenants/` prefix; a bucket lifecycle rule must not expire objects under `tenants/`.
- Upgrade: drain releases first. Turn maintenance on (`--set maintenance.enabled=true`), wait until no release is being compiled, parsed or validated, upgrade, then turn maintenance off. On its first start release-controller writes the topology object of every stored release that does not have one yet; a release that was being parsed during the upgrade is rejected with the new reason `upgrade_interrupted` and must be submitted again.
- execution-controller counts the Jobs it holds from its own records instead of listing every Job on each tick, and a Job counts from admission, including while its pod is still being scheduled, so the same cap admits fewer Jobs at once when pods start slowly. Queued work starts as soon as a slot frees or new work arrives (Postgres `LISTEN`/`NOTIFY`), with the 5 s poll as a fallback; the listener is one more Postgres connection per execution-controller pod. A new migration (execution V9) adds the admission record and the deployment states. Jobs running when you upgrade finish normally but are not counted against the cap until they end.
- execution-controller's default `env` drops `MAX_CONCURRENT_JOBS`; the value comes from `execution.maxConcurrentJobs`. A values file that sets `MAX_CONCURRENT_JOBS` in execution-controller's `env` keeps working, and that entry wins over the ConfigMap.
- Outbox relays publish as soon as the writing transaction commits: each outbox table carries an insert trigger that notifies its relay. The relays poll less often, every 5 s instead of every 500 ms (state) or every second (the others), as a fallback for retries coming due and for notifications lost while a relay reconnects. A new migration in each of the six services with an outbox replaces the relay's claim indexes and adds the trigger.
- Every outbox publishes the rows of one aggregate in creation order (only execution-controller's did), whole batches at a time. state and orchestrator send a whole batch in one Redis pipeline, so there a row sent in the same pipeline as an older row of its aggregate that failed can reach its stream before that row's retry.
- Every outbox row gets the same publish budget: 13 attempts over about 24 minutes, then `outbox.dead_letter:v1`. state's rows had 3 or 5.
- Each outbox relay (state, orchestrator, execution-controller, release-controller, remediation, agent-remediation, dead-letter-controller) holds one extra Postgres connection per pod for `LISTEN`, outside the pool limits above, so a service pod with a relay uses its open limit plus one. The notification needs a session-mode connection: through a transaction-mode pooler such as PgBouncer in transaction mode `LISTEN` does not work and relays publish on the 5 s poll instead.
- Every Go service refuses to start when `POSTGRES_PORT` is set to anything but a port number from 1 to 65535, instead of connecting to 5432.
- Every Go service closes a Postgres connection 30 minutes after it was opened and an idle connection after 5 minutes. State recycled connections after 2 minutes.
- Stream consumers no longer drop messages they cannot process. A message whose handler reports a permanent error, or still fails on its fifth delivery, is first written to the new `consumer.dead_letter:v1` stream (with its original stream, group, id, fields, error and delivery count) and acknowledged only once that write succeeded. This covers every Go service and topology-controller; release-controller, remediation and agent-remediation dead-letter malformed payloads they used to discard.
- A dependency that refuses or drops connections (connection refused or reset, DNS failure, host unreachable, a Postgres connection error, an S3 5xx, Neo4j unavailable) pauses the consumer without counting toward a message's delivery limit: the consumer retries the same message after 1 s, doubling to 60 s, and resumes when the dependency answers. An outage that makes a handler hang until its deadline counts as a failed delivery.
- Every Go service's message handlers have a time limit; topology-controller has none. The limit is 30 s by default (state's consumers other than `release.promoted:v2`, and orchestrator's other consumers); orchestrator's whole-DAG and whole-release consumers and state's `release.promoted:v2` consumer allow 5 minutes; execution-controller allows 60 s, and 6 minutes for its schema-operation consumers; release-controller and remediation allow 60 s; agent-remediation allows 5 minutes. A message that runs out its limit on every delivery is dead-lettered after its fifth. A consumer keeps the messages it is working on from being taken by another replica; a pending message nobody is working on (one a crashed, stopped or stuck consumer left, or one waiting for a retry after a failure) is taken by a replica's sweep once it has been idle for the handler's limit plus one minute (1.5 minutes for the 30 s consumers).
- dead-letter-controller trims every stream every 5 minutes, up to the oldest entry any of the stream's consumer groups (as declared by the release) still needs. Entries older than `streamReaper.retention` (default 72h) that a lagging group still needs are first stored as dead letters of kind `trimmed`, listed by `continuo dlq list quarantine` and redrivable for 30 days, and only then trimmed. A group whose service has not started yet keeps every entry newer than the retention. `streamReaper.enabled` and `streamReaper.retention` keep their meaning and reach dead-letter-controller as `STREAM_TRIM_ENABLED` and `STREAM_RETENTION`; dead-letter-controller refuses to start with a retention outside (0, 720h). `streamReaper.schedule` is ignored. New metrics: `continuo_stream_trimmed_entries_total`, `continuo_stream_quarantined_total`, `continuo_stream_length`, `continuo_redis_used_memory_bytes`, `continuo_redis_maxmemory_bytes`, `continuo_stream_trim_last_success_timestamp_seconds`, and consumer lag and pending entries for every consumer group.
- Publishers no longer cap streams at about 10,000 entries; trimming alone bounds them.
- Streams the release no longer uses (14 names, from `compile.node.completed:v1` to `validation.node.completed:v1`) are deleted from Redis.
- Stream consumers acknowledge without handling an entry that dead-letter-controller redrove for another consumer group, and an entry that was trimmed from the stream while it was pending.
- `message_processing` dedup rows are pruned in state, orchestrator, execution-controller and agent-remediation once they are older than 30 days (longer when the service's `RETENTION_DAYS` is longer), whatever their state; state's, execution-controller's and agent-remediation's rows were never pruned. execution-controller and agent-remediation also prune processed outbox rows after `RETENTION_DAYS` (default 7), like state and orchestrator. A new execution migration makes `deployments.message_processing_id` `ON DELETE SET NULL` and indexes it, so pruning clears that provenance instead of being refused. release-controller and remediation write no dedup rows.
- Every Go service and topology-controller log at `global.logLevel` (`LOG_LEVEL` on the shared ConfigMap); they logged at INFO whatever it said. The accepted levels are `DEBUG`, `INFO`, `WARN`, `WARNING` and `ERROR`, in any case. Any other value now fails `helm install` and `helm upgrade` with a message naming the accepted levels, and a service started outside the chart with another value refuses to start. ui's server log has no level and is unaffected.
- remediation reads at most 64 MiB of a failing node's log, and agent-remediation at most 64 MiB of an evidence object (candidate SQL, a dbt or runner log, a run result, a proposal's content or diff). A larger object is treated as missing: remediation classifies the failure `unknown:log_unavailable`, and agent-remediation works without that evidence. Both read the whole object before.
- Values-contract semver impact: MINOR; existing supported `global.logLevel` overrides continue to work unchanged. Chart versions are stamped by the release workflow.

### Removed
- The `stream-reaper` CronJob and its image. An install that mirrors images no longer needs `stream-reaper`.
- `DB_POOL_SIZE` and `DB_MAX_OVERFLOW` from state's default `env`. State's own defaults equal the values they set (20 open, 10 idle). An overridden `services` list that still sets them keeps working: state ignores them and logs a warning at startup naming `DB_MAX_OPEN_CONNS` / `DB_MAX_IDLE_CONNS`, the keys it reads; use those instead.
- `STATE_SERVICE_GRPC_ADDR` and `DEAD_LETTER_CONTROLLER_GRPC_ADDR` from the shared ConfigMap. No service read them: `global.stateGrpcAddr` reaches orchestrator and ui as `STATE_GRPC_ADDR`, and `global.deadLetterControllerGrpcAddr` reaches agent-chat as `CONTINUO_DEAD_LETTER_ADDR`; both values keys are unchanged.
- `IMAGE_TAG` from execution-controller's default `env`. execution-controller does not read it: each team dbt Job runs the image tag its dispatch carries. A values file that overrides the whole `services:` list and still sets it keeps working; the variable is ignored.

### Fixed
- orchestrator, release-controller and remediation honour `externalDatabase.sslMode` (`DB_SSLMODE`); they always connected with `sslmode=disable`.
- `helm upgrade` rolls state, execution-controller and agent-remediation when the chart-managed ConfigMap each one mounts changes: the schedules (`files/schedules.yaml`), the dbt commands (`files/dbt-commands.yaml`) and the service repos (`serviceRepos`, or `files/service_repos.yaml` when that is empty). Each service reads that file only at startup, and its pod template carried no digest of it, so an upgrade that changed only the file updated the ConfigMap and left the service on the previous crons, dbt commands or repo map with no error. Their pod templates now carry `checksum/schedules`, `checksum/dbt-commands` and `checksum/service-repos`, so each rolls once on the upgrade to this release. A volume that names an operator-owned ConfigMap (`volumes[].configMap.name` set) carries no digest; after editing such a ConfigMap, run `kubectl rollout restart` on the service. The ui needs neither: it re-reads `cancel-config.json` on every request.
- agent-chat, agent-remediation, execution-controller and remediation use the AWS SDK's default credential chain (an IAM role, workload identity, environment variables or shared config) when the S3 access keys are empty (`s3.accessKeyId` and `s3.secretKey` unset, no `s3.existingSecret`), as orchestrator and release-controller do. They signed every object-storage request with the empty keys, so on an install that authenticates through a role their reads and writes failed: execution-controller dropped every task log and run result, remediation could not read failure logs, agent-remediation could not read evidence or code bundles or store proposal artifacts, and agent-chat's retention archive failed. Every service that uses object storage now refuses to start when the default chain cannot be loaded, for example when `AWS_PROFILE` names a profile the shared config does not define.

## [0.9.1] - 2026-10-02

Template and service startup fixes; no values change. An unmodified values file upgrades unchanged. **PATCH.**

### Fixed
- With the bundled Redis (`redis.enabled=true`), every service that connects to Redis — state, orchestrator, agent-chat, execution-controller, release-controller, remediation, agent-remediation, ui and topology-controller — waits for it in a `wait-for-redis` init container. Only ui and topology-controller waited before, so on a fresh install the Go services could start before Redis was resolvable and crash-loop. BYO installs render no Redis gate.
- The seven Go services wait for Redis at startup in code too (capped backoff, 5 minutes in total), so BYO installs and docker-compose ride out a Redis that is still starting instead of exiting on the first refused connection; a wrong Redis password still fails at once. Each serves its liveness endpoint while it waits and holds readiness at 503 until startup completes.
- `wait-for-migrations` checks for the service's database through the `postgres` maintenance database and for `flyway_schema_history` with `to_regclass`, so waiting on a database or table that does not exist yet no longer logs a `FATAL`/`ERROR` on Postgres every few seconds.
- The MinIO bucket-init Job prints one `waiting for minio (N)...` line per attempt instead of an `mc` error, gives up after 10 minutes, and then prints `mc`'s last error.

## [0.9.0] - 2026-10-02

CD pipelines release through continuo's public URL with their GitHub Actions OIDC token, and release-controller is reached only inside the cluster. New values with safe defaults; an unmodified values file upgrades unchanged, including with `--reuse-values`. **MINOR.**

### Added
- `ciAuth` values (optional, as is each key): CD pipelines release through `POST <publicUrl>/api/v1/releases` with their GitHub Actions OIDC token. `ciAuth.bindings` maps each service to the GitHub `repositoryId` (plus optional `ref`, `refProtected`, `environment`, `workflowRef`, `allowBootstrap`) allowed to release it; a token can release, and read releases of, only its bound services. Empty bindings (the default) grant no CI access: the ui does not trust the CI issuer at all. An install upgraded with `helm upgrade --reuse-values` (no `ciAuth` in its stored values) renders the defaults — the GitHub Actions issuer, the origin of `auth.publicUrl` as audience, no bindings. The ui's CI-auth file, its mount and `CI_AUTH_CONFIG_PATH` are injected by the Deployment template, so an overridden `services` list keeps them.
- The ui serves `GET /api/v1/releases/{id}` and `GET /api/v1/current-prod` for pipelines polling a release, limited to 300 reads a minute per principal.
- Bundled Dex enables the password grant and issues ID tokens valid for 1 hour, so an operator can obtain an API bearer token with one `curl`.

### Changed
- release-controller's internal `POST /releases` answers 409 when the release id already exists with a different service, image tag, kind, bootstrap flag, repo or commit sha, instead of silently keeping the first submission; resubmitting identical content still answers 202. Two simultaneous first submissions of the same id can no longer both be accepted. Only invalid input answers 400; a storage failure answers 500, which the public API reports as 503 `upstream_unavailable`.
- The bundled Dex config change (password grant, 1-hour ID tokens) restarts the Dex pod on upgrade.

### Fixed
- release-controller and remediation receive their HTTP port under the variable they read (`RELEASE_CONTROLLER_HTTP_PORT`, `REMEDIATION_HTTP_PORT`); agent-remediation no longer receives an unused `HTTP_PORT`.

### Security
- Dependency updates: `undici` 7.30.0 and `ip-address` 10.7.2 in the ui, `urllib3` 2.8.0 in topology-controller and the dbt images.

## [0.8.1] - 2026-10-01

### Fixed
- `orchestrator` waits for Neo4j at startup (capped backoff, 5 minutes in total) instead of exiting on the first connection error and relying on a pod restart. On a fresh bundled install it no longer shows one or two restarts while Neo4j's Service name starts resolving. Its health endpoint now answers while it waits, with `/ready` returning 503 until startup completes.
- The state service lists node services in byte order, independent of the database's locale, so the order no longer varies between installs.

### Changed
- The state database migration drops the unused `task_tracker.manifest_version` column that 0.8.0 kept for rollout safety. **Upgrade through 0.8.0 first.** An install going straight from a release before 0.8.0 to this one runs the drop while the old state pods still read and write the column, and they fail until replaced. Installs already on 0.8.0 are unaffected.

## [0.8.0] - 2026-10-01

### Added
- `dbt-commands.yaml` accepts two optional keys per block, both backing the new single-node full-refresh operation: `full_refresh` (rebuilds one dbt model from scratch) and `seed_full_refresh` (rebuilds one dbt seed from scratch). A block without one of them keeps loading; full refresh of that node kind is then unavailable for the services it covers. Production, scheduled and promoted-release seed loads are unaffected — they remain a normal, non-destructive `dbt seed`.
- `python-api` node kind: a python script node with no declared reads. Its contract may name one Secret with `secret_ref` (must start with `continuo-api-`); execution-controller attaches it to the node's pod with `envFrom`, before the warehouse Secret. Create the Secret in the namespace execution-controller runs Jobs in (`K8S_NAMESPACE`, the release namespace by default) with kubectl, External Secrets Operator or Vault Secrets Operator (see docs/run-projects-in-continuo.md).

### Changed
- `manifest_version` is gone from node run history. `continuo node history` (and the chat tool built on it) no longer returns it, and the node page's run history drops its Manifest column; `image_tag` identifies the code a run executed. The field was always empty for release-sourced runs. The state database keeps the now-unused `task_tracker.manifest_version` column (empty, defaulted) so the previous release's pods keep working while `helm upgrade` migrates; a later release drops it.
- Default `validation.imageTag` is `v0.7.0` (continuo-python-runtime 0.7.0).
- The python script node kind is `python-node`. Contracts written by continuo-python-runtime < 0.6.0 (kind `python-model`) keep working; stored node types are rewritten on upgrade by the release DB migration and orchestrator's startup data migration. Domain repos that upgrade to continuo-python-runtime 0.6.0 see every python node re-validated once on their next release (the node kind is part of its content hash).

### Breaking
- The chart refuses a release name / `fullnameOverride` / Secret name inside the reserved `continuo-api-` prefix, which is kept for the operator-created Secrets a `python-api` contract may name. Affected: an install whose release name or `fullnameOverride` is `continuo-api` or starts with `continuo-api-`, or whose `*.existingSecret`, `validation.warehouseSecret` or `ingress.tls.secretName` value starts with `continuo-api-`; `helm upgrade` fails to render for it. Before upgrading, rename any such Secret and point its values key at the new name; for a release name or `fullnameOverride` inside the prefix, move to a release name or `fullnameOverride` outside it (either renames every chart object, including the bundled datastores' volumes, so migrate their data first). Installs outside the prefix are unaffected. MAJOR.

## [0.7.1] - 2026-09-24

### Fixed
- Bundled MinIO quickstart images are now served from the chart's own
  `ghcr.io/carolsimone/continuo-minio` and `continuo-mc` repositories, mirrored
  from an anonymously-pullable MinIO build. Upstream MinIO gated its `quay.io`
  images behind authentication, which broke `helm install` for the bundled
  object store (`ImagePullBackOff`). The MinIO StatefulSet now runs the `minio`
  binary directly (`command: ["minio"]`) so it behaves like the upstream image
  regardless of the packaging's own entrypoint — same `server /data`, uid 1000,
  read-only root filesystem, S3 API, and `continuo` bucket. No registry
  credentials are required to install. Existing overrides are unaffected,
  including a custom `minio.image` (any MinIO image ships the `minio` binary);
  `minio.enabled=false` installs never used these images. PATCH.

## [0.7.0] - 2026-09-24

Operators can map their own service names for agent-remediation without forking
the chart, and the shipped map is labelled demo-only. New value with a safe
default; an unmodified existing values file upgrades unchanged. MINOR.

### Added
- `serviceRepos` (default `{}`): a `service_name → project-root` map for
  agent-remediation source resolution. When non-empty it **replaces** the shipped
  demo map (`files/service_repos.yaml`) entirely, so a production install maps
  only the services it runs and a demo entry can never mis-own a path;
  empty/unset keeps the demo map. Explicit empty-string values (a dbt project at
  the repository root) are preserved.

### Changed
- `files/service_repos.yaml` now also maps the `continuo-core-finance-demo`
  services (`continuo-core`, `continuo-finance`), and is labelled EXAMPLE DATA —
  NOT FOR PRODUCTION.

## [0.6.2] - 2026-09-17

Fast tasks are now observed `running`, and the Run tab graph reads status
at a glance. Adds one execution-controller env value with a safe default;
an unmodified existing values file upgrades unchanged. MINOR.

### Added
- `executionController.env.K8S_FIRST_CHECK_DELAY_SECONDS` (default `"1"`):
  how long after a Kubernetes Job is created its first status check runs.
  The first check is what marks a task `running`, so with only the 10s
  `K8S_CHECK_DELAY_SECONDS` re-check cadence a Job finishing in a few seconds
  went straight from `pending` to `succeeded` and never showed as running in
  the UI.

### Changed
- UI: dependency graphs on the Run tab (List order, Graph swimlane) and the
  Topology tab flow in execution order — seeds in the leftmost column,
  arrows pointing from a table to the tables that read it, and a selected
  node's highlighted upstreams are the tables it depends on. The UI server
  reverses the orchestrator's DEPENDS_ON edges once at the API boundary.
- UI: the Run tab graph colours each node by its status (tinted fill and
  border, dashed while pending, struck through when skipped) instead of by
  service, adds a status legend, and sizes the lane-label column to the
  longest service name so labels no longer sit under the first node column.

## [0.6.1] - 2026-09-16

Pre-go-live polish of the operator dashboard. Ships an updated `ui` image
that removes cosmetic rough edges from the Runs and Nodes tabs and the
schedule detail page; no values-contract change, so an unmodified existing
values file upgrades unchanged. PATCH.

### Fixed
- UI: a run predating topology tracking no longer renders a grey "topology
  version unknown" strip on the Runs dashboard cards or the schedule/node
  detail headers. That strip read like an error on the home page. Only a run
  pinned to an older topology than the latest still shows a strip — the amber
  "source N gen behind latest" warning, which remains a real drift signal.
- UI: the schedule detail page no longer stretches its Run list and Past runs
  across the whole monitor. The run-mode tabs and content sit in a centered,
  width-capped column, and a past-run row shows its status pill next to the
  timestamp instead of at the far edge, so neither surface reads as a sea of
  empty space on a wide screen.

### Removed
- UI: the `Flaky` column on the node catalog and the "% flaky" stat on the
  node detail header, dropped as a redundant metric. The state gRPC contract
  is unchanged (`NodeSummary.flaky_rate_pct` still returned); the UI simply
  stops surfacing it.

## [0.6.0] - 2026-09-15

### Breaking
- `executor-controller` and `k8s-controller` are replaced by one service,
  `execution-controller` (port 8084), with one database `continuo_execution`
  and one outbox. The migrate job creates and migrates `continuo_execution`
  and no longer touches `continuo_executor` or `continuo_k8s`; those are left
  in place for the operator to drop. Nothing in flight is carried over, so
  upgrade only when nothing is in flight: stop the old services and let every
  run, release and queued retry finish first. A values
  file that overrides either old `services[]` entry must replace both with one
  `execution-controller` entry. RBAC is the union of the two old Roles. The
  `k8s-controller` allow on the state gRPC NetworkPolicy is gone (never used).
  MAJOR.

### Removed
- `RESOLVER_CHECK_INTERVAL_SECONDS`, `RESOLVER_STUCK_THRESHOLD_SECONDS`,
  `RESOLVER_BATCH_SIZE`, `RESOLVER_MAX_ATTEMPTS`: the stuck-entry resolver is
  gone. Its condition (`pending` with `retry_count >= max_retries`) cannot
  occur because the outbox processor marks such rows failed and dead-letters
  them.

### Fixed
- Pull the bundled MinIO server and client images from Quay
  (`quay.io/minio/minio`, `quay.io/minio/mc`) instead of Docker Hub, which no
  longer serves the `minio/minio` / `minio/mc` community images. Same image
  releases; only the registry changes, so an existing values file that does
  not pin `minio.image.repository` / `minio.mcImage.repository` keeps working.

## [0.5.0] - 2026-09-09

### Added
- `global.agentRemediationGrpcAddr` (default `agent-remediation:50054`) —
  release-controller reads remediation attempts before starting a retry
  round. New key with a safe default; an unmodified existing values file
  keeps working unmodified. MINOR.
- Validation bind-checks every dbt test of a changed model (`check_binds`): a
  test whose compiled SQL names a column or relation the release removed
  rejects the release. Tests are validation-only nodes; they are not
  promoted, scheduled, or drawn.

### Changed
- `validation.imageTag` default is `v0.5.0` (continuo-python-runtime with the
  `check_binds` op). An existing install's first release per service after
  upgrading bind-checks all of that service's tests once.
- The chart refuses a `validation.imageTag` below `v0.5.0`: dbt-test bind
  checks (`check_binds`) require it, and a v0.4.x runner would report success
  without running the `check_binds` nodes topology-controller emits, promoting
  a changed test's bind unvalidated. Only explicit v0.4.x pins are affected —
  a default install (default is `v0.5.0`) renders unchanged; re-pin to
  `v0.5.0`+ or drop the override to track the chart default. PATCH.
- The shipped `files/service_repos.yaml` (the `-service-repos` ConfigMap
  agent-remediation reads) now maps the `service-py` python service to
  `services/service-py`. Without it a python node's proposed contract fix
  belongs to no configured service and the attempt is recorded failed before
  verification. Installs that name their own ConfigMap in
  `services.agent-remediation.volumes` are unaffected. PATCH.
- During a rolling upgrade, the old `remediation` binary logs `ON CONFLICT`
  constraint errors for a few seconds after migration `V4` applies the wider
  `classification_decision` unique key; affected messages stay pending on
  their stream and are processed once the new pod is up. No values or
  template change.
- Fix-verification runs are no longer releases: they leave `GET /releases` and the
  Releases tab, get their own `GET /verification-runs/{id}` and UI page
  `/verifications/:id`, and end in `passed`/`failed`. Existing rows are
  converted in place by the release-controller migration. No values change.

### Breaking
- `agentRemediation.env.SHADOW_VERIFY_TIMEOUT` and
  `agentRemediation.env.SHADOW_VERIFY_POLL_INTERVAL` are renamed
  `VERIFICATION_TIMEOUT` and `VERIFICATION_POLL_INTERVAL` (same defaults,
  `20m` and `15s`). An override of the old keys is ignored after upgrade. MAJOR.

### Fixed
- `templates/networkpolicy.yaml`: added the two remediation reachability edges
  the default-deny policy was missing — `agent-remediation → release-controller`
  on 8088 (the verification lane: submitting/polling verification runs and
  reading the failing release's image tags) and `release-controller →
  agent-remediation` on 50054 (`ListProposals` before a retry round). Without
  them, on a cluster whose CNI enforces NetworkPolicy every proposed fix stalled
  before verification and every "try again" failed. No values key change; PATCH.

## [0.4.1] - 2026-08-25

### Changed
- Comment-only: `files/dbt-commands.yaml` now names the demo repository by its
  new name, `continuo-demo` (renamed from `continuo-dbt-demo`). No rendered
  template, values key, or behavior changes; PATCH when released.
- `validation.imageTag` default bumped `v0.4.0` → `v0.4.1`. The
  `continuo-python-runtime-<engine>` image now installs its runtime and engine
  adapter from PyPI (versioned) instead of building from source, and the
  adapter packages were renamed to `continuo-<engine>-adapter`. The image name,
  entrypoint, `run`/`validation-op` commands, uid `65532`, and adapter
  discovery are unchanged, so it is a drop-in; an unmodified existing values
  file that keeps `imageTag: "v0.4.0"` still installs and runs. PATCH when
  released.

## [0.4.0] - 2026-08-23

### Added
- `networkPolicy.enabled` now also renders an `allow-acme-solver` policy when
  `ingress.enabled=true`: cert-manager's HTTP-01 solver pods (label
  `acme.cert-manager.io/http01-solver`, port 8089) answer ACME challenges
  through the ingress controller, and the chart's default-deny would otherwise
  block the challenge so certificate issuance times out. Selects only pods
  carrying cert-manager's solver label, so it is inert for installs that
  terminate TLS elsewhere or bring their own certificate Secret. No values
  schema change; an unmodified existing values file renders the same
  manifests as before unless both toggles are already on.

### Changed
- Bumped the default `validation.imageTag` (and its `_helpers.tpl` fallback)
  from `v0.3.0` to `v0.4.0`. The runner at that release adds python-csv node
  support. No values key changes shape, so an unmodified existing values file
  keeps working and simply picks up the new default on upgrade. **Installs
  pinning `validation.imageTag`** must re-pin to `v0.4.0` (or drop the
  override to track the chart's default) before upgrading, the same way as
  any other `continuo-python-runtime-<engine>` tag bump — an unmirrored or
  stale pin otherwise renders healthy at install and only fails later, at the
  next release promotion, as a validation-pod `ErrImagePull`. A pin to an
  older tag is now caught at render time rather than left as a warning here:
  see the `validation.imageTag` capability gate under Breaking below.

### Breaking
- Renamed service `ui-service` to `ui`: the `services[]` entry, Deployment,
  Service, NetworkPolicy, and ingress backend now use the name `ui`.
  Image is now `continuo-ui`. The default `ingress.tls.secretName` also
  changed, from `ui-service-tls` to `ui-tls`: any install with
  `ingress.tls.enabled=true` that relies on this default (rather than
  setting `ingress.tls.secretName` explicitly) must rename/recreate the
  Secret before upgrading, or TLS termination breaks.
- Renamed service `agent-runner` to `agent-chat`; its database
  `continuo_agent` is now `continuo_agent_chat` (renamed in place on
  upgrade — see NOTES). Image is now `continuo-agent-chat`. The
  `global.agentRunnerGrpcAddr` values key is renamed to
  `global.agentChatGrpcAddr`; any install overriding it must rename the
  key before upgrading.
- Renamed service `remediation-agent` to `agent-remediation`; database
  `continuo_remediation_agent` is now `continuo_agent_remediation` (rename in
  place on upgrade — see NOTES); consumer group
  `remediation-agent-remediation-requested` is now
  `agent-remediation-remediation-requested`. Image is now
  `continuo-agent-remediation`.
- Renamed service `manifest-controller` to `topology-controller`; consumer
  group `manifest-controller-release-requested` is now
  `topology-controller-release-requested` (drained group deleted on upgrade —
  see NOTES). Image is now `continuo-topology-controller`. Stream names are
  unchanged — `manifest.loaded.candidate:v1` still names the dbt-manifest
  artifact this service loads, not the service itself.
- `validation.imageTag`, when set explicitly, is now checked against the tag
  ranges known to predate python-csv validation support: `_helpers.tpl`'s
  `continuo.validation.image` fails the render (rather than only warning here)
  when the tag matches `v0.1.x`-`v0.3.x`, or when it isn't shaped like a
  released tag (`"vX.Y.Z"` or `"vX.Y.Z@sha256:<digest>"`) at all — an
  unparseable tag can't be checked against that known-bad range, so it fails
  closed the same way. **BREAKING only for an install that explicitly pins
  `validation.imageTag` to one of those tags** (or to something unparseable):
  it previously rendered and installed, silently running a validation runner
  that ignores a python-csv node's `csv_source` contract field and reports
  success without checking the file's header, letting a mismatched-header csv
  promote unvalidated; it now fails `helm template`/`helm install`/`helm
  upgrade` outright, naming the tag and the required floor. No values key is
  added, renamed or removed, and an install that has never overridden
  `validation.imageTag` (or that already pins `v0.4.0` or later) is
  unaffected. Re-pin to `v0.4.0` or later, or drop the override, before
  upgrading.

## [0.3.0] - 2026-08-21

### Added
- `global.terminationGracePeriodSeconds` (default `30`) — sets every service
  Deployment's `terminationGracePeriodSeconds` explicitly instead of relying
  on Kubernetes' implicit 30s default. Each service bounds its own graceful
  shutdown sequence via the `SHUTDOWN_GRACE` env var (default 15s, 10s for
  `agent-runner`); the pod-level value must stay comfortably above whatever
  `SHUTDOWN_GRACE` is configured to, or Kubernetes can SIGKILL the container
  mid-teardown. The default of `30` matches today's implicit behavior, so an
  unmodified existing values file renders the same Deployment as before.
- `remediation-agent.env.RELEASE_CONTROLLER_URL` (default
  `http://release-controller:8088`), `remediation-agent.env.SHADOW_VERIFY_TIMEOUT`
  (default `"20m"`) and `remediation-agent.env.SHADOW_VERIFY_POLL_INTERVAL`
  (default `"15s"`) — release-controller's HTTP address, how long a python-node
  fix proposal waits for its shadow verification release to reach a verdict
  before the attempt is recorded as failed, and how often the remediation-agent
  reads those releases. The timeout is spent only while the shadow release is
  actually running: time it spends queued behind another release does not count
  against it. All three sit in the same free-form `env` map as the
  existing `REMEDIATION_PR_POLL_INTERVAL`/`REMEDIATION_PR_OPENING_GRACE_PERIOD`
  keys, so no schema change is required; an unmodified existing values file
  already gets these defaults via the chart's own `env` defaults.

### Breaking
- The validation image is renamed to `continuo-python-runtime-<engine>` (it ships
  from the merged `continuo-python-runtime` repository, which now carries both the
  python-node runtime and the validation runner); the default
  `validation.imageTag` becomes `v0.3.0`.

  **BREAKING for any install that pins `validation.imageTag`.** No values key is
  added, renamed or removed, but the key's meaning moves to a different image
  repository, and `validation.imageTag` is composed into the ref verbatim. An
  existing values file that keeps the previous default `imageTag: "v0.4.0"` now
  renders `continuo-python-runtime-<engine>:v0.4.0` — a manifest that does not
  exist, so every validation Job fails with `ErrImagePull`. A digest pin is worse:
  `"v0.4.0@sha256:<digest>"` names a digest from the retired
  `continuo-validation-<engine>` repository, which is meaningless against the new
  one. Only an install that never set `imageTag` upgrades cleanly, because it
  picks up the new `v0.3.0` default.

  **Upgrade guidance.** Before upgrading, either remove your
  `validation.imageTag` override entirely (recommended — you then track the
  chart's default), or set it to a tag that exists in the new repository:

  ```yaml
  validation:
    imageTag: "v0.3.0"                      # or "v0.3.0@sha256:<digest>" to pin immutably
  ```

  Re-resolve any digest against `ghcr.io/carolsimone/continuo-python-runtime-<engine>`;
  digests are repository-scoped and do not carry over. Operators who mirror
  images into a private registry must mirror the new name. The old
  `continuo-validation-<engine>` images are no longer referenced by the chart.
  The engine remains part of the image name rather than the tag, so the
  `"vX.Y.Z@sha256:<digest>"` override form still composes a valid immutable ref.
- `remediation-agent` now refuses to start when one of its optional duration
  settings — `LLM_CACHE_TTL`, `REMEDIATION_PR_POLL_INTERVAL`,
  `REMEDIATION_PR_OPENING_GRACE_PERIOD`, `SHADOW_VERIFY_TIMEOUT`,
  `SHADOW_VERIFY_POLL_INTERVAL` — is set to something that is not a Go duration
  (e.g. `"20 minutes"`), naming the offending key in the boot log. Previously
  such a value was silently replaced by the default, so an install looked
  configured while every process ran the built-in value. Leaving a key unset is
  unchanged and still runs its documented default, so an unmodified values file
  is unaffected.
- The `orchestrator` service now requires object storage to be reachable at
  start-up: it reads each release's code-bundle document to record node
  code-version history in the graph. Endpoint, bucket and region already reach
  every pod through the shared ConfigMap.
- S3 credentials (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`) are now injected
  by the deployment template for every storage-reading service, instead of being
  listed in each service's `secretEnv`. `services` is a list and Helm replaces
  lists wholesale, so an operator upgrading with their own older copy of
  `values.yaml` would otherwise carry an entry lacking the new refs and start
  orchestrator with no credentials. An unmodified existing values file now keeps
  working, and an entry that still lists the refs is de-duplicated rather than
  emitted twice. Installs authenticating by IAM role or workload identity leave
  the secret empty and are unaffected.
- `orchestrator` is now allowed through the bundled-MinIO NetworkPolicy. Without
  it, a default install with `networkPolicy.enabled=true` blocked every
  code-bundle read.
- `files/service_repos.yaml` header comments describe the map accurately: it
  covers every service that ships data jobs, not dbt services only, and each
  team's repository is named by the remediation trigger rather than assumed to
  be one shared checkout. Comments only — the file's keys, the ConfigMap it
  populates, and the values contract are unchanged, so an existing
  `values.yaml` or override needs no edit.
- `state`, `orchestrator`, and `agent-runner` now set `livenessPath: /livez`
  instead of falling back to the always-200 `/health`. For `state` and
  `orchestrator` this means a dead or wedged Redis stream consumer restarts
  the pod, since `/livez` reports workers and heartbeats only, deliberately
  excluding dependency probes, so a transient Redis/Postgres outage no longer
  restarts a pod whose consumers are already retrying. `agent-runner` runs no
  stream consumers, so this change gives it no new restart behavior — it now
  answers `/livez` so every Go service exposes the same liveness probe
  contract. Readiness (`readinessPath: /ready`) is unchanged for all three,
  and is not uniform across the chart: `state`, `orchestrator`,
  `executor-controller`, `k8s-controller`, and `agent-runner` use `/ready`,
  while `release-controller`, `remediation`, and `remediation-agent` use
  `/healthz`. `services` is a list and Helm replaces lists wholesale, so an
  operator who overrides it in their own values file keeps their old entries
  as-is on upgrade; they must add `livenessPath: /livez` to their own service
  entries themselves, or those pods keep probing the always-200 `/health`.
  Implies a MINOR version bump.
- `global.terminationGracePeriodSeconds`'s schema `minimum` is now `20`,
  raised from `1`. A value at or below the largest `SHUTDOWN_GRACE` default
  in the code (15s) guarantees the kubelet SIGKILLs the container
  mid-teardown before its own graceful-shutdown sequence can finish; 20s
  leaves 5s of genuine headroom above that default. The chart's own default
  of `30` is unaffected. An existing values file that already sets this key
  to `20` or above is unaffected; one that set it below `20` now fails
  `helm lint`/install and must raise the value. Implies a MINOR version
  bump (a previously-valid low value is no longer accepted, but no existing
  *default* installation is affected).
- `pkg/lifecycle`'s in-flight drain step is capped at half of
  `SHUTDOWN_GRACE`, not the full value — fixed in the previous release
  alongside `global.terminationGracePeriodSeconds`'s introduction, but not
  called out here at the time. `state`, `orchestrator`,
  `executor-controller`, and `k8s-controller` therefore drain in-flight work
  for up to 7.5s (half of their 15s default), not 15s. An operator who had
  raised `SHUTDOWN_GRACE` specifically to widen the in-flight drain window
  now gets half of what they set for that half, though the *total* shutdown
  sequence (drain plus infra teardown) stays bounded by the same
  `SHUTDOWN_GRACE` value as before. All tracked goroutines in every service
  unwind well within 7.5s on cancellation, so this is not expected to change
  observed shutdown behavior for a default install.


## [0.2.0] - 2026-08-10

### Added
- `remediation-agent.env.REMEDIATION_PR_OPENING_GRACE_PERIOD` (default `"10m"`) — how long the remediation-agent reconciler's opening sweep waits, measured against the claim's own `pr_claimed_at`, before releasing a stranded `pr_state='opening'` proposal back to `'failed'` for retry. Sits alongside the existing `REMEDIATION_PR_POLL_INTERVAL` in the same free-form `env` map, so no schema change is required; an unmodified existing values file already gets this default via the chart's own `env` defaults.
- `validation.imageTag` — pins the external `continuo-validation-<engine>` image version independently of the chart `appVersion` (default `v0.4.0`). The key is optional (not in `validation`'s `required` list), so a release that predates it — e.g. one upgraded with `helm upgrade --reuse-values` — still validates and falls back to the chart's current default in `templates/_helpers.tpl`'s `continuo.validation.image`. An explicit `imageTag: null` override collapses to that same "key absent, use the default" path (Helm drops a null-valued override key before merging). A present-but-empty string (`""`) is different — it survives the merge as a deliberate misconfiguration — and is rejected: at `helm lint`/`install` time by the schema's `minLength: 1`, and at `helm upgrade --reuse-values` time (where the schema cannot see the merged value) by a `fail` in the same helper. Accepts an optional `@sha256:<digest>` suffix (`"vX.Y.Z@sha256:<digest>"`) for an immutable pin — a plain tag is mutable, since `continuo-validation`'s publish workflow re-pushes `:vX.Y.Z` on every tag; see `values.yaml`/README.
- `helm upgrade` NOTES.txt now reminds operators that the validation image is externally released and pinned by `validation.imageTag` independently of `appVersion`, and that private-registry mirrors need it mirrored explicitly — an unmirrored bump otherwise renders healthy at install and only fails later, at the next release promotion, as a validation-pod `ErrImagePull`.

### Changed
- The validation image is now the externally released `continuo-validation-<engine>` (from github.com/carolsimone/continuo-validation), replacing the chart-appVersion-tagged `continuo-validation-runner-<engine>`; `global.imageTag` no longer applies to it.
- Bumped the default `validation.imageTag` (and its `_helpers.tpl` fallback) from `v0.2.0` to `v0.4.0`. The runner at that release adds the `build_from_columns` op and the `CANDIDATE_SPEC_URI` env contract, which python-node validation Jobs require; an install still on `v0.2.0` would dispatch a Job the runner rejects as an unknown op.

### Fixed
- Service pods now carry a `checksum/config` annotation over the shared
  ConfigMap, so `helm upgrade` restarts the pods whose configuration actually
  changed. Services read that ConfigMap through `envFrom`, and Kubernetes never
  refreshes environment variables in a running pod, so changing `REDIS_HOST`,
  `S3_BUCKET`, `LOG_LEVEL` or `validation.engine` previously rendered an
  identical Deployment and every pod kept serving the old value indefinitely.
  The engine case corrupted output rather than merely going stale:
  `executor-controller` rolls on an engine change because its validation image
  reference changes, so `manifest-controller` would have kept uploading the
  previous engine's SQL to the new engine's validator. **Upgrade note:** an
  upgrade that changes any shared ConfigMap value now performs a rolling
  restart of the affected services; an upgrade that changes none does not, as
  the digest covers only values derived deterministically from `values.yaml`
  (generated credentials live in Secrets).
- `manifest-controller` now reads and re-renders SQL in the dialect of the
  engine the install actually targets, instead of always assuming Postgres. The
  shared ConfigMap gained a `WAREHOUSE_ENGINE` key derived from the existing
  `validation.engine` value — no new values key, so unmodified overrides keep
  working. On a `validation.engine: trino` install, the candidate SQL uploaded
  for blue/green validation was previously re-rendered through sqlglot's
  `postgres` dialect, emitting constructs Trino rejects (a cast came out as
  `CAST(x AS TEXT)` rather than `CAST(x AS VARCHAR)`), so validation could fail
  on SQL the warehouse would otherwise have accepted. An engine with no dialect
  mapping now fails the service at startup rather than silently emitting another
  engine's SQL.
- Redis-backed services (`manifest-controller`, `ui-service`) no longer start
  before the bundled Redis is reachable. They previously raced the Redis
  StatefulSet, crashed on connect, and entered CrashLoopBackOff — whose
  exponential backoff (10s, 20s, 40s, 80s...) kept them down well after Redis
  became ready, so the restart loop cost more time than the wait it replaced. A
  `wait-for-redis` initContainer now gates them, mirroring the existing
  `wait-for-migrations` gate for Postgres-backed services. Bundled installs only;
  BYO installs point at Redis that is already running and render no initContainer.
- The quickstart's `/etc/hosts` step is documented with the two things operators
  actually get stuck on: it must be run from a real terminal, because sudo reads
  the password from the controlling terminal and exits with `a terminal is
  required to read the password` in an IDE pane or agent shell; and the password
  it asks for is the local account password, not the Dex demo login printed
  directly below it. The chart README now also documents a browser
  `--host-resolver-rules` flag that resolves the issuer hostname without root,
  for operators who cannot use sudo at all.

## [0.1.1] - 2026-07-29

### Fixed
- `values.schema.json` was rejecting the existing `services[].image` override
  and any resource key beyond `cpu`/`memory` (e.g. `ephemeral-storage`,
  `nvidia.com/gpu`) — both are valid, already-supported overrides that would
  have blocked upgrades for anyone using them.
- `templates/NOTES.txt` advertised an HTTPS URL regardless of
  `ingress.tls.enabled`, a fixed "password" login regardless of
  `dex.demoUser.passwordHash` overrides, and omitted the Dex port-forward/
  `/etc/hosts` steps the quickstart login actually needs when Ingress is off.
- `dbt/README.md` described the dispatched dbt Jobs as running
  `base/entrypoint.sh` against a throwaway DuckDB file; in reality
  `executor-controller` sets `Command` explicitly from
  `deploy/continuo/files/dbt-commands.yaml` (bypassing the image entrypoint)
  and every service's `profiles.yml` targets real Postgres.

### Added
- `values.schema.json` validates `values.yaml` structure and types on `helm
  lint`/`install`/`upgrade`, catching typos and wrong-shaped overrides before
  they reach template rendering or the `required` guards in `_helpers.tpl`.
- `templates/NOTES.txt` prints post-install/upgrade access instructions, the
  quickstart Dex login, and an upgrade-notes pointer to this changelog.
- This changelog, and a CI gate requiring it to be updated whenever
  `values.yaml` or `templates/` change.

## [0.1.0] - 2026-07-17

First published chart release (`oci://ghcr.io/carolsimone/charts/continuo`).
Predates this changelog — see repository git history for what shipped.
