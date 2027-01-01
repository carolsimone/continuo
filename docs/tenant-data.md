# What continuo stores about a tenant

This is the list of every field continuo keeps about a tenant: its code, its runs, its errors, the names of its people. Each row answers five questions:

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| The column, property, object or key | What the field holds, in plain words | When continuo deletes it, or "for good" | The components that read it, and the pages and commands through which people see it | The code that deletes it, or "no delete path today" |

Where a field is kept is the heading it sits under: the store (Postgres, Neo4j, object storage, Redis), then the database, then the table or graph label.

A pull request that stores a new field updates this list in the same pull request (see `AGENTS.md`). The tests in `pkg/deploycheck/tenant_data_list_test.go` fail when a Postgres table or column, a graph label or relationship type, a stream or a Redis key prefix has no row here.

## How to read this list

- **One tenant per install.** Every install serves one tenant today, `default`. A table keyed by `tenant_id` holds `default` there. A table, object or stream without a tenant key holds the same tenant's data.
- **"For good"** means nothing in continuo deletes the field. **"No delete path today"** means the only way to delete it is by hand: SQL on the database, Cypher on the graph, or deleting objects in the bucket.
- **`RETENTION_DAYS`** is a setting of each component. It is 7 days unless the install sets it (agent-chat: 30). The chart sets none of these, so the defaults apply. **The replay horizon** is 30 days: a component keeps what it needs to recognise a repeated message at least that long.
- **Cleaned** means continuo replaced every credential, private key and email address in the text with a marker (`[redacted:secret]`, `[redacted:key]`, `[redacted:email]`, through `pkg/sanitize.Text`) before it stored it. A field not called cleaned is stored as it arrived.
- **A user id** is the id of a signed-in person, written `<issuer host>|<subject>` by the UI from the login's identity provider, or `system` when nothing names a person.
- **Who can read a store.** Each Postgres database admits only its own component's login and the migration login. Only catalog reaches Neo4j. On a Helm install each component has its own Redis login, limited to its own streams and keys. The chart gives every component, and continuo's own containers in Job pods (the validation runner and the helpers that fetch and upload files), one shared object-storage key, which reaches the whole bucket. People read through the UI (any signed-in user, viewer or operator, sees every page; there is no view per tenant), through the `continuo` CLI, and through the chat, which runs the CLI. The install's operators can read every store directly.
- **The model provider.** agent-chat and agent-remediation send text to the install's LLM provider. A row says so when its field is sent.
- **Copies in backups.** Backups an install takes of its stores (database dumps, volume snapshots) keep copies as long as the install keeps them. continuo manages only catalog's graph backups, listed under object storage.
- **Failed-log erasure.** An admin's `continuo erase` removes, for good, the failed-log copies and the failure messages and failure lines taken from them, for the whole tenant or for named attempts and failure precedents; a row it reaches names it. It does not reach the full copies of consumed messages that release-controller's and remediation's `message_processing.payload` keep for good, the other components' `message_processing` and outbox payloads, dead letters, a catalog backup taken before it, the live output buffer, or the customer bucket, the tenant's own.

## Postgres

### `continuo_run_controller` (run-controller)

#### `runs`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `run_id`, `tenant_id`, `schedule_name`, `kind`, `operation`, `status`, `source_run_id`, `release_id`, `promotion_seq`, `failure_reason`, `total_task_count`, `terminal_task_count` | One run of a schedule: which schedule, what kind of run, what it does, its status, the release it builds and the run it came from | For good | run-controller. People: the UI's run pages, `continuo run show`, `continuo schedule runs`, `continuo schedule status`, the chat | No delete path today |
| `created_at`, `started_at`, `completed_at`, `last_progress_at`, `planned_at`, `scheduled_for`, `cancelled_at` | When the run was created, planned, started, last moved, ended or cancelled, and the cron slot it was fired for | For good | As above | No delete path today |
| `initiated_by` | The user id of the person who started the run, or `system` for a cron run | For good | As above | No delete path today |
| `cancelled_by`, `cancellation_reason` | The user id of the person who cancelled the run, and the reason they typed | For good | As above | No delete path today |

#### `tasks`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `task_id`, `run_id`, `tenant_id`, `node_key`, `project_name`, `schema_name`, `table_name`, `job_name`, `status`, `attempt`, `max_retries`, `operation`, `image_tag`, `inherited_from_task_id`, `wait_reason`, `rebuild_seed_key`, `overrides_full_refresh_setting` | One task of a run: the node it works on (project, schema, table), the Job name, its status, its attempt number and retry budget, the image it runs and what it waits for | For good, like its run | run-controller. People: the UI's run and node pages, `continuo run show`, `continuo node history`, the chat | No delete path today (a deleted run would take its tasks with it) |
| `created_at`, `dispatched_at`, `lease_wait_since`, `cancelled_at` | When the task was created, dispatched, began to wait for its node, or was cancelled | For good | As above | No delete path today |
| `cancelled_by` | The user id of the person whose cancel ended the task | For good | As above | No delete path today |
| `plan_reason` | Why the planner added the task, in a fixed sentence continuo writes | For good | As above | No delete path today |
| `dependents_check` | The check a seed's load runs first: the warehouse objects the run rebuilds and the outside objects an operator acknowledged, by schema and name | For good | As above | No delete path today |

#### `task_attempts`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `task_id`, `attempt`, `tenant_id`, `job_name`, `status`, `failure_class`, `failure_reason`, `exit_code`, `parse_cache`, `parse_cache_reason`, `checks_sent` | One attempt of a task: its Job, its status, how it failed (class and reason from a fixed list), the exit code and whether dbt reused its parse cache | For good, like its task | run-controller. People: the UI's run page and node page, `continuo run show`, `continuo run attempts`, `continuo node history`, the chat | No delete path today |
| `dispatched_at`, `queued_at`, `started_at`, `finished_at`, `execution_seconds`, `last_report_at`, `next_check_at`, `stop_requested_at` | When the attempt was dispatched, queued, started, ended and last heard of, and how long it ran | For good | As above | No delete path today |
| `timeout_seconds` | How long the attempt's container may run, decided at its dispatch and carried by every later message about the attempt | For good | As above | No delete path today |
| `error_message` | The failure message of the attempt, taken from the result block or the last lines of its log, or from Kubernetes; that of an attempt stopped at its deadline starts with a sentence of continuo's own that names the task timeout, and that of one killed at its memory limit with one that names the kind of Job, its project and the limit. For an attempt the worker runs, the last lines are the last 50 of its exit record, in which every run of more than 20 same-shaped lines (printed rows) keeps its first 5 rows and a count line, and no error line is cut. It is dbt's or the runtime's own text, so it can hold SQL and values from the tenant's data. Not cleaned | For good | As above | Failed-log erasure (`continuo erase`) blanks it, for the tenant or for the named attempt |
| `log_s3_key`, `run_results_uri` | Where the attempt's log and result block sit in object storage | For good | As above; the UI opens the log through them | Failed-log erasure (`continuo erase`) blanks them, with the objects they name |
| `dependents_check_findings` | What a seed's dependents check found in the warehouse: the names of the objects that read the seed's table, and, after a late-binding load, what the drop of the acknowledged objects did to each of them (dropped, skipped or failed, with the warehouse's error) | For good | As above | No delete path today |

#### `attempt_telemetry`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `task_id`, `attempt`, `task_ready_at`, `job_created_at`, `pod_has_machine_at` | The summary of the attempt's node telemetry: when its task was ready, when its Job was created and when its pod got a machine. Each read works out the attempt's stages, where its time went, from this row and the times of `task_attempts`; the stages are not stored | For good, like its attempt | run-controller. People: the UI's run page and node page, `continuo run attempts`, the chat | No delete path today (a deleted attempt would take its row with it) |
| `pod_name`, `machine_name` | The names of the attempt's pod and of the machine of the tenant's cluster it ran on | For good | As above | No delete path today |
| `main_container_started_at`, `code_started_at`, `runtime_exited_at` | When the attempt's main container started, when the node's code started in it and when the node's runtime ended, as the pod told them | For good | As above | No delete path today |
| `runtime_start_seconds`, `warehouse_time_seconds`, `runtime_work_seconds`, `cpu_time_seconds`, `memory_peak_bytes` | How the time of the node's runtime splits into its start, its queries and its work, the CPU time the main container used and the most memory it used at once | For good | run-controller. People: the UI's run page and node page, `continuo run attempts`, the chat | No delete path today |
| `memory_limit_bytes` | How much memory the main container of the attempt could use, as its Job said in Kubernetes | For good | run-controller. People: the UI's run page and node page, `continuo run attempts`, the chat | No delete path today |
| `query_totals` | The queries of the attempt added up per kind (SELECT, CREATE and so on): how many, how long, and the rows the warehouse reported. No SQL and no table name | For good | run-controller. People: the UI's run page and node page, `continuo run attempts`, `continuo run queries`, the chat | No delete path today |
| `query_list_stored_at`, `query_list_deleted` | When run-controller stored the attempt's query list, and whether it has deleted it since | For good | run-controller. People: the UI's run page and node page, `continuo run queries` and the chat say that a list was deleted | No delete path today |

#### `attempt_queries`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `task_id`, `attempt`, `list_index`, `position`, `kind`, `table_name`, `sent_after_seconds`, `time_seconds`, `row_count`, `before_code_start`, `failed` | The query list of one attempt, one row per query, at most its 300 slowest: the query's first SQL keyword, the table when the node's runtime names it, when it was sent, how long its answer took, the rows the warehouse reported, whether it was sent before the node's code started and whether it failed. Never the SQL | 90 days after the attempt ended, which the chart value `nodeTelemetry.queryListDays` changes. The report that brought the list is a copy of it, kept as long as `message_processing.payload` below, so for at least 30 days whatever the value is | run-controller. People: the UI's run page and node page, `continuo run queries`, the chat | run-controller's retention sweeper (`querylistretention`), which deletes a list whole; a deleted attempt would take its list with it |

#### `schedules`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `name`, `cron`, `timezone`, `paused`, `next_fire_at`, `version` | A schedule's cron: when it fires, in which time zone, whether it is paused and when it next fires | Until an operator removes the cron | run-controller. People: the UI's schedule cards, `continuo schedule list`, the chat | `DeleteSchedule` (Remove cron in the UI, `continuo schedule remove-cron`) |
| `description` | What the schedule is for, as the operator typed it | As above | As above | As above |
| `updated_by`, `updated_at` | The user id of the person who last edited the cron, and when | As above | As above | As above |

#### `topology_releases`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `release_id`, `promotion_seq`, `topology_uri`, `topology_sha256`, `loaded_at`, `bootstrap` | One promoted release run-controller stored: where its topology artifact is, its hash and its promotion number | For good while it is live or any run names it, so a release that ever ran is kept for good. Any other release: `RETENTION_DAYS` after it was loaded | run-controller | run-controller's retention sweeper; its nodes and edges go with it |

#### `topology_nodes`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `release_id`, `node_key`, `unique_id`, `project_name`, `schema_name`, `table_name`, `node_type`, `schedule_name`, `materialized`, `mode_type`, `resolved_relation_id` | One node of a stored release: its name, project, type, schedule, how it writes its table and the warehouse relation it builds | Like its release | run-controller. People: the UI's schedule graph, Topology and Nodes tabs, `continuo schedule graph`, `continuo node list`, the chat | With its release, by run-controller's retention sweeper |
| `content_hash`, `seed_columns_hash`, `image_tag`, `image_digest`, `test_count`, `timeout_seconds`, `memory_bytes`, `cpu_millicores`, `full_refresh` | The node's code hash, its seed columns' hash, its image (its tag, and its digest when the release named one), how many tests it has, its task timeout, the memory and the CPU its contract asks for and its full refresh setting | Like its release | As above | As above |
| `secret_ref` | The name of the Secret a Python API node's pod receives (the name only, never its value) | Like its release | As above | As above |

#### `topology_edges`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `release_id`, `upstream_key`, `downstream_key` | One dependency between two nodes of a stored release | Like its release | run-controller. People: the UI's graphs, `continuo schedule graph`, `continuo run graph` | With its release, by run-controller's retention sweeper |

#### `live_release`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `release_id`, `promotion_seq`, `updated_at` | Which stored release is live for the tenant | One row, replaced at each promotion | run-controller | No delete path today |

#### `node_materializations`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `node_key`, `content_hash`, `seed_columns_hash`, `image_tag`, `release_id`, `run_id`, `task_id`, `materialized_at`, `source`, `attempt_content_hash`, `attempt_run_id`, `attempted_at` | The version of each node last loaded into the warehouse, and the load in flight | Until a promoted release no longer has the node (and no unfinished run is loading it) | run-controller | run-controller, when it applies a promotion |

#### `node_leases`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `node_key`, `task_id`, `run_id`, `acquired_at` | The task that holds the write lease on a node | Until the task ends | run-controller. People: the run that holds a node, shown on a waiting task | run-controller, in the transaction that ends the task |

#### `view_outages`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `node_key`, `state`, `since`, `seed_key`, `run_id` | A view that a seed's load, or the run of a Python node that replaces its table, dropped or left stale, since when, and the node and the run that did it | Until a task of the view succeeds, or a promoted release no longer has the view | run-controller. People: the UI's node page, `continuo node history` | run-controller, when the view's task succeeds or when it applies a promotion that drops the view |

#### `command_requests`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `request_id`, `command`, `fingerprint`, `run_id`, `created_at` | One command that started or cancelled a run: its request id, the command's name, a hash of its parameters and the run | The longer of `RETENTION_DAYS` and the replay horizon | run-controller | run-controller's retention sweeper |

#### `message_processing`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `message_id`, `stream_name`, `state`, `created_at`, `updated_at`, `outbox_entry_id` | One message run-controller consumed (`release.promoted:v1`, `task.status.updated:v1`) and its processing state | The longer of `RETENTION_DAYS` and the replay horizon, and while an outbox row of it is kept | run-controller | run-controller's retention sweeper |
| `payload` | A full copy of the message, an attempt's error message, log key, the names of its pod and machine, the memory limit of its main container and, from the report of its end, its node telemetry with the list of its queries (the kind, the time, the rows and the table of each, never its SQL) included | As above | run-controller | As above |
| `error` | Why processing the message failed | As above | run-controller | As above |

#### `run_controller_outbox`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `aggregate_type`, `aggregate_id`, `event_type`, `stream_name`, `status`, `max_retries`, `retry_count`, `created_at`, `message_processing_id`, `processed_at`, `next_attempt_at` | One event waiting to be published, and its publishing state | Published: `RETENTION_DAYS` after publishing. Failed: for good | run-controller | run-controller's retention sweeper deletes published rows; failed rows have no delete path today |
| `payload` | The event: a dispatch (`task.dispatch:v1`: the node, its image, its Secret's name, the memory and CPU it asks for, how many earlier attempts of the task were killed for their memory (`memory_kills`), the run's release, when the task was ready and when the attempt was dispatched) or a cancel (`run.cancelled:v1`: the canceller's user id and reason, and each attempt to stop with its Job name and its timeout) | As above | run-controller | As above |
| `error_message` | Why publishing the event failed | As above | run-controller | As above |

### `continuo_execution` (execution-controller)

#### `deployments`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `tenant_id`, `task_id`, `run_id`, `attempt`, `job_name`, `mode`, `release_id`, `node_id`, `status`, `retry_count`, `max_retries`, `next_attempt_at`, `created_at`, `deployed_at`, `state_changed_at`, `outcome`, `outcome_at`, `failed_container`, `message_processing_id` | One Job execution-controller runs: an attempt of a task, or a node of a release check's leg, with its status and outcome | For good | execution-controller | No delete path today |
| `job_params` | What the Job runs: the node, schedule, image (tag, and digest when the release named one), API Secret name (`secret_ref`), asked memory and CPU (`memory_bytes`, `cpu_millicores`, a seed build's and a model's or snapshot's validation's too), number of earlier attempts killed for their memory (`memory_kills`) and dependents check of an attempt, whether it overrides the seed's full refresh setting and whether it loads the seed with the seed load macro (`seed_load_macro`, on Trino), the release its run runs on (`release_id`), when its task was ready (`task_ready_at`) and when it was dispatched (`dispatched_at`), or the release, node, candidate schema and artifact addresses of a leg, the releasing project (`release_project`), the node's project (`project_name`), whether the check is a fix's (`fix`) and whether the fix changed the node (`changed_by_fix`), and for a validation leg the upstream tables its node reads from the candidate schema (`candidate_tables`) and, for a model or snapshot, dbt's unique id and name of the node and the path of its file (`manifest_unique_id`, `dbt_name`, `original_file_path`), or for a table check the tables its project's login is asked about (`tables`, each `<schema>.<table>`), or, for a try of a schema Job or a dependents drop, the try's number, the project whose login it runs with (`project`), the release and candidate schema it creates or drops and the leg it opens (`gates`), or the seed load attempt it drops for (`drop_for`), the seed's relation and the names of the warehouse objects it drops (`objects`) | For good | execution-controller; the worker receives an attempt's tenant, node, schedule, run, task, number, release and two times in its Run intent | No delete path today |
| `facts` | What the worker told of the attempt in its Progress messages and its exit record: when its Job was created and when its pod got a machine (`job_created_at`, `pod_has_machine_at`), how much memory its main container may use (`memory_limit_bytes`), the names of the pod and of the machine of the tenant's cluster it ran on (`pod_name`, `machine_name`), when its main container and its node's code started and when its node's runtime exited (`main_container_started_at`, `code_started_at`, `runtime_exited_at`), what its node telemetry adds up to (`node_telemetry`: its CPU time, its memory peak, how its time splits up into runtime start, warehouse time and runtime work, and the count, the time and the rows of each kind of query; also the list of its queries, each with its kind, time, rows and the name of its table, never its SQL, but only while a late-binding seed load waits for the drop of its acknowledged objects, since the report of the end takes the list away), start and end, exit code, container and termination reasons, the reason its ending word stands for (`ending_reason`), whether the worker's stop ended it or it reached its own end first (`worker_stop`), and a failure message from the log, or from the exit record's last 50 lines with every long run of printed rows cut to its first 5 rows and a count line and no error line cut (free text that can hold SQL and data values; not cleaned), and where the customer's bucket holds the attempt's full log and whether that copy is complete (`customer_log`, `customer_log_complete`: a bucket, a prefix, the Job's name, the attempt and a container's name), a seed's dependents check findings with, after a late-binding load, what the drop of the acknowledged objects did to each (warehouse object names and errors), a table check's answer: for each table it asked about, its schema, its name and whether production holds it (`tables`), and what a validation of a release check warned about its node, sentences with the names and types of its columns and no value (`warnings`). A row of an attempt an execution-controller of an earlier version followed itself may also hold what Kubernetes said of its pod and Job (`pod_reason`, `job_failure_reason`, `awaiting_stop_since`), which execution-controller ignores and drops the next time it saves the row | For good | execution-controller | Failed-log erasure (`continuo erase`) blanks its failure message and log addresses; the rest has no delete path today |
| `last_report` | The last report sent for the attempt: its status, times, the names of its pod and machine, the memory limit of its main container, what its node telemetry adds up to (as in `facts`, without the list of its queries), failure, error message (not cleaned), log keys and dependents check findings | For good | execution-controller | Failed-log erasure (`continuo erase`) blanks its error message and log keys; the rest has no delete path today |
| `error_message` | Why the Job could not be handed to the worker (no registered worker of the tenant, a recipe that cannot be written, unreadable `job_params`), why a dispatch was refused or an acknowledged attempt is lost, why a release check leg's node was skipped, or, for a schema Job's failed try and the leg rows it held back, the try's last lines or the warehouse's error; a row of an attempt an execution-controller of an earlier version followed itself may hold Kubernetes' words | For good | execution-controller | Failed-log erasure (`continuo erase`) blanks it |
| `dbt_log_uri`, `run_results_uri` | Where a leg's log and result block sit in object storage | For good | execution-controller; release-controller and remediation receive them on the leg's result | Failed-log erasure (`continuo erase`) deletes the objects and blanks them |
| `worker_id`, `start_by` | The worker an attempt was handed to, and the latest time it may create the attempt's Job | For good | execution-controller | No delete path today |
| `exit_ending`, `exit_digest` | The ending word and the digest of the worker's exit record of the attempt, once stored | For good | execution-controller | No delete path today |

#### `cancelled_runs`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `run_id`, `cancelled_at` | A run that was cancelled, so no Job of it starts | The replay horizon | execution-controller | execution-controller deletes it after the replay horizon |

#### `worker_connections`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `worker_id` | A worker and the tenant its certificate names | For good | execution-controller | No delete path today |
| `held_by_instance`, `epoch`, `valid_until` | The worker's lease: the execution-controller pod that holds its connection, how many times a connection took the lease, and until when the lease holds | For good; the holder and `valid_until` are cleared when the connection closes | execution-controller | No delete path today |
| `connected_since`, `disconnected_since` | When the worker's current or last connection opened, and when it closed | For good | execution-controller | No delete path today |
| `from_address` | The network address the worker's current or last connection came from (behind a proxy, the proxy's) | For good; each connection replaces it | execution-controller | No delete path today |
| `done_up_to`, `ready`, `failed_check` | The highest intent the worker acted on, and the readiness and the first check that keeps it from work it reported | For good | execution-controller, and every instance exports the readiness as `continuo_worker_ready`; the ui reads them through the internal port | No delete path today |
| `checks` | The last result of each of the worker's checks, as it reported them: each check's name, whether it passed, its problem (which names the tenant's projects, roles, Secret-free login descriptions, images, namespace, ResourceQuotas, candidate schema, the worker's settings ConfigMap with the value of its key `paused`, and the addresses of the Kubernetes API server, the worker's pod and its Service's file and telemetry ports that the network policy check tried, what the Kubernetes API server answered to a read of the cluster's public keys, how many bytes the worker's file folder holds of its limit and which of its parts holds the most, and what Kubernetes or the warehouse answered, which `mask` masked in the check Job's pod), when it last ran, whether it runs and whether the worker's settings switch it off | For good; each report replaces it | execution-controller, and every instance exports each result as `continuo_worker_check` (labelled with the tenant, the worker and the check); the ui reads them through the internal port and shows them on the worker page | No delete path today |
| `takeovers` | How many times a connection of the worker kept sending messages after a newer connection took its lease: two processes held the worker's key | For good | execution-controller | No delete path today |
| `version` | The worker's release version from the Hello of its current or last connection | For good; each connection replaces it | execution-controller; the ui reads it through execution-controller's internal port | No delete path today |
| `protocol_version` | The version of the worker protocol spoken with the worker on its current or last connection, which decides which Jobs it is given | For good; each connection replaces it | execution-controller | No delete path today |
| `clock_offset_seconds` | The worker's clock minus the database's clock, as the worker last reported it | For good; each report replaces it | execution-controller, and every instance exports it as `continuo_worker_clock_offset_seconds` (labelled with the tenant and the worker); the ui reads it through the internal port | No delete path today |
| `renewed_at` | When the worker's lease was last taken or renewed | For good; each renewal replaces it | execution-controller, and every instance exports its age as `continuo_worker_lease_age_seconds`; the ui reads it through the internal port | No delete path today |
| `job_capacity` | The Job capacity the worker offered in the Hello of its current or last connection, which limits how many Jobs of its tenant run at once | For good; each connection replaces it | execution-controller | No delete path today |
| `max_job_sizes`, `max_job_sizes_told_at` | The maximum Job size the worker told: the most memory and CPU a team may ask for one of its nodes, for every project and, by name, for single projects; and when it was stored | For good; each time the worker tells it replaces it | execution-controller | No delete path today |
| `last_intent` | The highest intent number given to the worker | For good | execution-controller | No delete path today |

#### `worker_intents`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `tenant_id`, `worker_id`, `number`, `deployment_id`, `kind`, `start_by`, `created_at`, `numbered_at`, `withdrawn_at`, `withdrawn_because` | What execution-controller asked a worker to do: run an attempt, stop it, tell what the worker holds of it, or stop every attempt of a run (`kind` run, stop, claim or stop_run; `deployment_id` is `NULL` for a stop_run), written with no number, numbered when sent, or withdrawn before it was sent (`run_cancelled`, `worker_offline` or `control_plane_unavailable`) | As long as its deployment; a stop_run, which has no deployment, for good | execution-controller | Deleted with its deployment (`ON DELETE CASCADE`); deployments have no delete path today, and a stop_run has none either |
| `recipe` | For a run intent, the recipe of the attempt's Job: its containers, images, commands, environment values (the task, attempt, run, schedule, project, schema and table; for a release check leg's node its release, node, candidate schema, upstream tables in the candidate schema, validation op and production schema; for a Python node its node id and content hash), the project its Job runs for and the secret roles each container names (`warehouse`, `warehouse_verify`, `csv_source`, and `api_secret` with the name of its `continuo-api-*` Secret), never another Secret's name, its folders, its time limits and its size group (the kind of work its CPU and memory go by), the stamp name of each file a Job of the worker's cluster produces or reads (its release and its path, which starts with the project) and whether the Job runs a fix's code; never a password or a key's value | As above | execution-controller; the worker receives it in the Run intent | As above |
| `files` | For a run intent whose recipe names files, where execution-controller keeps each one, by the recipe's id for it: an object-storage URI, whether the file is an output, and, for an output kept member by member in a folder, `folder` (for a dbt task, the project's parse cache of its image; for a release check leg, a validation's node file, a seed build's candidate parse cache, a fix's overlay, and a compile's manifest, compiled code folder, compile extras and parse caches); `NULL` otherwise | As above | execution-controller, which reads it when the worker asks for an input or hands over an output; the worker never receives it | As above |
| `run_id` | For a stop_run intent, the run whose attempts the worker stops, and whose later Runs it refuses; `NULL` for every other kind | For good | execution-controller; the worker receives it in the StopRun intent | No delete path today |
| `attempts` | For a stop_run intent, the attempts (deployment ids) of the run it names, those execution-controller awaits an exit record of; `NULL` for every other kind | For good | execution-controller; the worker receives them in the StopRun intent | No delete path today |

#### `worker_disconnects`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `worker_id`, `reason`, `total` | How many connections of a worker ended, by why they ended | For good | execution-controller, and every instance exports it as `continuo_worker_disconnects_total` (labelled with the tenant, the worker and the reason) | No delete path today |

#### `worker_refusals`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `worker_id`, `rule`, `total` | How many attempts a worker refused (an exit record whose ending is `refused`), by the `worker_refusal` word of the rule (such as `image_without_digest` or `recipe_unsupported`), counted when execution-controller first stores the refused exit record | For good | execution-controller, and every instance exports it as `continuo_worker_refused_attempts_total` (labelled with the tenant, the worker and the rule) | No delete path today |

#### `worker_offline_spells`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `worker_id`, `upper_bound`, `spells`, `seconds` | How long a worker stayed without a working connection: per histogram bucket, the spells that ended in it and their summed length | For good | execution-controller, and every instance exports it as `continuo_worker_offline_seconds` (labelled with the tenant and the worker) | No delete path today |

#### `worker_check_requests`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `worker_id`, `requested_at`, `sent_at` | A person's latest request, from the worker page, that a worker run its checks again, and when the instance holding the worker's lease sent it | For good; each request replaces it | execution-controller | Deleted with the worker's `worker_connections` row (`ON DELETE CASCADE`), which has no delete path today |

#### `worker_removals`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `worker_id`, `removed_at` | A removed worker, refused at its next registration, connection and certificate renewal, and when it was removed | Until an operator lets the worker in again | execution-controller | An operator deletes the row |

#### `validation_aggregates`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `release_id`, `mode`, `aggregate_emitted_at` | That a release check's leg has sent its one combined result, and the tenant whose release check it is | For good | execution-controller | No delete path today |

#### `admission_capacity`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `scope`, `created_at` | The one row execution-controller locks to share Job capacity. It holds no tenant data | For good | execution-controller | Not needed: no tenant data |

#### `message_processing`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `message_id`, `stream_name`, `state`, `created_at`, `updated_at`, `outbox_entry_id` | One message execution-controller consumed (dispatches, cancels, leg requests, promotions, rejections) and its processing state | The longer of `RETENTION_DAYS` and the replay horizon, and while an outbox row of it is kept | execution-controller | execution-controller's retention sweeper |
| `payload` | A full copy of the message: a dispatch, a cancel with the canceller's user id and reason, or a leg request with its release and artifact addresses | As above | execution-controller | As above |
| `error` | Why processing the message failed | As above | execution-controller | As above |

#### `execution_outbox`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `aggregate_type`, `aggregate_id`, `event_type`, `stream_name`, `status`, `max_retries`, `retry_count`, `created_at`, `message_processing_id`, `processed_at`, `next_attempt_at` | One event waiting to be published, and its publishing state | Published: `RETENTION_DAYS` after publishing. Failed: for good | execution-controller | execution-controller's retention sweeper deletes published rows; failed rows have no delete path today |
| `payload` | The event: an attempt's report (`task.status.updated:v1`, with its error message, its log key, the names of its pod and machine, the memory limit of its main container and, at its end, its node telemetry with the list of its queries: the kind, the time, the rows and the table of each, never its SQL) or a leg's result (with its errors and log addresses) or the maximum Job size a worker told (`worker.max_job_size.told:v1`, with the projects it names) | As above | execution-controller | As above |
| `error_message` | Why publishing the event failed | As above | execution-controller | As above |

### `continuo_release` (release-controller)

#### `release_checks`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `check_id`, `check_kind`, `status`, `round`, `try`, `verifies_release_id`, `bootstrap`, `rebaseline`, `manifest_kind`, `changed_project`, `transitions`, `created_at`, `parsing_started_at`, `validating_started_at`, `resolved_at`, `parse_ms`, `contracts_ms`, `contracts_by_family`, `continuo_contracts`, `candidate_node_count` | One release check, a candidate release's or a fix's: its kind, status, round and try, each step it went through and when, and how long parsing took | An ended check: `RELEASE_RETENTION_DAYS` (default 90) after it was created, unless it is the live release or a production pointer names it. A check that has not ended: until it ends | release-controller. People: the UI's release and fix's release check pages, the public release status CI reads, `continuo release notices` and `continuo release warnings`, the chat. agent-remediation reads it to verify a fix | release-controller's retention prune |
| `repo`, `commit_sha` | The repository and commit the release was built from | As above | As above | As above |
| `image_tags`, `image_digests` | The image tag of each project in the release, and the image digest of each project whose release named one | As above | As above | As above |
| `code_bundle_uri`, `source_overlay_uri`, `candidate_topology_uri`, `candidate_topology_sha256`, `candidate_contract_bundle_uri`, `candidate_contract_bundle_sha256` | Where the release's code bundle, a fix's source overlay, the candidate topology and the contract bundle sit in object storage, with their hashes | As above | As above | As above |
| `validation_node_ids`, `per_node_results`, `failing_nodes`, `fail_reason`, `fail_detail`, `rejection_payload` | What validation found: the nodes it built, each node's result with its error text and log addresses, the id of its attempt when the customer's bucket holds its log (`attempt_id`, which the ui reads that log through the worker by) (and each project's table check result, with its Job's message when it failed, and a failed validation node's message, which for a seed's check names one value of the seed's CSV with its column and line), each node's release check warnings (`warnings`, sentences with the names and types of its columns and no value), the reason the release was rejected and its detail. Error text from the warehouse can hold SQL and values; not cleaned | As above | As above | As above; failed-log erasure (`continuo erase`) also blanks each node's failure text and log addresses in `per_node_results` and `rejection_payload`, and `fail_detail` |
| `missing_production_tables` | The ids of the nodes the release check's table check found production has no table for, which the check builds from their own code; `NULL` when no table check answered | As above | release-controller | As above |
| `notices` | Each changed seed's reload notice: what its load does, the views it rebuilds and the outside warehouse objects that read it, by name | As above | As above | As above |

#### `production_pointers`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `project_name`, `release_id`, `manifest_s3_key`, `image_tag`, `image_digest`, `manifest_kind`, `updated_at` | Each project's release in production: the release, where its manifest sits, its image tag and, when the release named one, its image digest | For good, replaced at each promotion of the project | release-controller | No delete path today |

#### `live_release`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `release_id`, `updated_at`, `topology_uri`, `topology_sha256`, `node_count`, `promotion_seq` | The install's live release, where its topology artifact is, and how many nodes it has | One row, replaced at each promotion | release-controller. People: the UI's release pages | No delete path today |

#### `promotion_sequence`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `last_seq` | The counter that numbers promotions. It holds no tenant data | For good | release-controller | Not needed: no tenant data |

#### `worker_max_job_sizes`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `max_job_sizes`, `told_at` | The maximum Job size a tenant's worker told last, for every project and, by name, for single projects, and when execution-controller stored it | One row for each tenant, replaced each time its worker tells it | release-controller | No delete path today |

#### `message_processing`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `message_id`, `stream_name`, `state`, `created_at`, `updated_at`, `outbox_entry_id` | One message release-controller consumed (parse results, leg results) and its processing state | For good: release-controller runs no sweeper over it | release-controller | No delete path today |
| `payload` | A full copy of the message: a parse result with its failed nodes and their errors, or a leg's result with each node's error text | For good | release-controller | No delete path today |
| `error` | Why processing the message failed | For good | release-controller | No delete path today |

#### `release_controller_outbox`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `aggregate_type`, `aggregate_id`, `event_type`, `stream_name`, `status`, `max_retries`, `retry_count`, `created_at`, `message_processing_id`, `processed_at`, `next_attempt_at` | One event waiting to be published, and its publishing state | For good: release-controller runs no sweeper over it | release-controller | No delete path today |
| `payload` | The event: a release request, a leg request, a promotion (repository, commit, artifact addresses), a rejection (error detail and log addresses of each failing node) or a round of remediation | For good | release-controller | No delete path today |
| `error_message` | Why publishing the event failed | For good | release-controller | No delete path today |

### `continuo_remediation` (remediation)

#### `classification_decision`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `source`, `release_id`, `round`, `node_id`, `category`, `decision`, `created_at` | The classifier's decision on one failing node of a rejected release: its category and whether a fix is tried | For good | remediation | No delete path today |
| `error_signature` | A SHA-256 hash of the failure's category and its error line with numbers, times and ids taken out. It does not hold the error text | For good | remediation | No delete path today |
| `reason` | The classifier rule that matched, in continuo's own words | For good | remediation | No delete path today |
| `dbt_log_uri` | Where the failing leg's log sits in object storage; after a failed-log erasure it names a deleted object | For good | remediation | No delete path today |

#### `message_processing`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `message_id`, `stream_name`, `state`, `created_at`, `updated_at`, `outbox_entry_id` | One message remediation consumed (`release.rejected:v1`, `round.requested:v1`) and its processing state | For good: remediation runs no sweeper over it | remediation | No delete path today |
| `payload` | A full copy of the rejection: the error detail and log addresses of each failing node. Not cleaned | For good | remediation | No delete path today |
| `error` | Why processing the message failed | For good | remediation | No delete path today |

#### `remediation_outbox`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `aggregate_type`, `aggregate_id`, `event_type`, `stream_name`, `status`, `max_retries`, `retry_count`, `created_at`, `message_processing_id`, `processed_at`, `next_attempt_at` | One event waiting to be published, and its publishing state | For good: remediation runs no sweeper over it | remediation | No delete path today |
| `payload` | The heal trigger (`heal.triggered:v1`): each failing node's error line (cleaned), its file path, project and log address | For good | remediation | No delete path today |
| `error_message` | Why publishing the event failed | For good | remediation | No delete path today |

### `continuo_agent_remediation` (agent-remediation)

#### `remediation`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `tenant_id`, `release_id`, `round`, `flow`, `status`, `current_try`, `lease_owner`, `lease_until`, `failures`, `trigger_message_id`, `created_at`, `updated_at` | One round of fixing a rejected release, its status and which worker holds it | While it runs. Once done or failed: the longer of `RETENTION_DAYS` and the replay horizon after its last change | agent-remediation | agent-remediation's retention sweeper, or failed-log erasure (`continuo erase`) of the tenant or of the round's release once the round ended; its tries, clusters and steps go with it |
| `trigger_payload`, `trigger_fields` | The heal trigger as it arrived: each failing node's error line (cleaned), file path, project, changed ancestors, repository and commit | As above | agent-remediation | As above |
| `failure`, `last_error` | Why the round stopped as a system failure (cleaned), and the last error that counted against it | As above | agent-remediation. People: the UI's Remediation tab shows the stop reason | As above |

#### `remediation_try`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `remediation_id`, `try`, `status`, `file_revisions`, `deadline_at`, `created_at`, `updated_at` | One try of a round: its status, its deadline and the revision of each flow and type file it follows | Like its remediation | agent-remediation | With its remediation |

#### `remediation_cluster`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `remediation_id`, `try`, `cluster`, `kind`, `target_node_id`, `members`, `type_name`, `status`, `draft`, `updated_at` | One group of failing nodes a try fixes together, the node it fixes them at and how far it got | Like its remediation | agent-remediation | With its remediation |
| `outcome` | How the group ended: a hand-over code and its message (cleaned) | Like its remediation | agent-remediation | With its remediation |

#### `remediation_step`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `remediation_id`, `try`, `cluster`, `step`, `kind`, `draft`, `status`, `input_digest`, `waiting_on`, `model`, `prompt_version`, `tokens_in`, `tokens_out`, `cache_hit`, `file_revision`, `failures`, `started_at`, `finished_at` | One step the runner ran: which step, its status, the model it called and the tokens it used | Like its remediation | agent-remediation | With its remediation |
| `output` | What the step produced. A context step keeps the evidence it gathered as read: source files, diffs, data contracts, the failure's text and dbt log lines, failure precedents and earlier tries. A prompt step keeps the request sent to the model provider (cleaned, with numbered markers) and the model's answer, with how it ended (`stop_reason`) and the category of a Model refusal (`refusal_category`) | Like its remediation | agent-remediation; a prompt step's request is sent to the model provider | With its remediation |
| `findings` | What the step's checks found wrong with a draft, in continuo's words with quotes from the draft | Like its remediation | agent-remediation; findings go back to the model provider in a revision | With its remediation |
| `last_error` | The step's last error | Like its remediation | agent-remediation | With its remediation |

#### `fix`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `source`, `release_id`, `round`, `try`, `node_id`, `status`, `error_signature`, `created_at`, `remediation_id`, `release_check_id`, `release_checks`, `projects`, `resolved_node_ids` | One try's fix: the release, round and try, the nodes it fixes, its status and the release checks that verified it | For good | agent-remediation. People: the UI's release page and Remediation tab | No delete path today (agent-remediation's sweeper only clears `remediation_id`); failed-log erasure (`continuo erase`) blanks the error of each of `release_checks` |
| `confidence`, `rationale`, `model` | Why the model proposed the fix, how sure it was and which model it was | For good | As above | No delete path today |
| `file_edits`, `file_path`, `repo`, `commit_sha`, `source_resolved`, `proposed_sql_uri`, `diff_uri`, `candidate_fix_sql_uri`, `candidate_fix_diff_uri` | The proposed change: each edited file's path, new content and diff, the repository and commit, and where the content and diffs sit in object storage | For good | As above; Create PR writes the edits to the tenant's repository | No delete path today |
| `trigger_payload` | The heal trigger the fix answers: each failing node's error line (cleaned), file path and project | For good | As above | Failed-log erasure (`continuo erase`) blanks each failing node's error line; the rest has no delete path today |
| `verify_error` | Why the fix's release check failed (cleaned) | For good | As above | Failed-log erasure (`continuo erase`) blanks it |
| `node_outcomes` | How each node ended: fixed, or handed over with a code and a message (cleaned) | For good | As above | Failed-log erasure (`continuo erase`) blanks each hand-over message; the rest has no delete path today |
| `approvers` | Each node's owner as its code names it (`meta.owner`, or an ODCS contract's `team.name`): a name, a team or an email address, stored as read | For good | As above; Create PR asks each owner to review | No delete path today |
| `pr_url`, `pr_number`, `pr_state`, `pr_opened_at`, `pr_closed_at`, `pr_claimed_at` | The fix's pull request, its state and when it was opened, closed or claimed | For good | As above | No delete path today |
| `pr_opened_by` | The user id of the person who clicked Create PR | For good | As above | No delete path today |
| `check_approval`, `check_approval_by`, `check_approval_at` | A person's answer to the fix's check approval (`run` or `reject`, while `agentRemediation.approveBeforeCheck` is on), the user id of who answered and when | For good | As above | No delete path today |

#### `fix_pull_request`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `fix_id`, `project`, `repo`, `branch`, `pr_state`, `pr_url`, `pr_number`, `pr_claimed_at`, `pr_opened_at`, `pr_closed_at` | The pull request of a fix in one project's repository: its branch, address, number and state | For good, like its fix | agent-remediation. People: the UI's release page | No delete path today |
| `pr_opened_by` | The user id of the person who opened it | For good | As above | No delete path today |

#### `message_processing`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `message_id`, `stream_name`, `state`, `created_at`, `updated_at`, `outbox_entry_id` | One heal trigger agent-remediation consumed, and its processing state | The longer of `RETENTION_DAYS` and the replay horizon, and while an outbox row of it is kept | agent-remediation | agent-remediation's retention sweeper |
| `payload` | A full copy of the heal trigger: each failing node's error line (cleaned), file path and project | As above | agent-remediation | As above |
| `error` | Why processing the message failed | As above | agent-remediation | As above |

#### `agent_remediation_outbox`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `aggregate_type`, `aggregate_id`, `event_type`, `stream_name`, `status`, `max_retries`, `retry_count`, `created_at`, `message_processing_id`, `processed_at`, `next_attempt_at` | One event waiting to be published, and its publishing state | Published: `RETENTION_DAYS` after publishing. Failed: for good | agent-remediation | agent-remediation's retention sweeper deletes published rows; failed rows have no delete path today |
| `payload` | The event: a fix proposed (rationale, model, content addresses), a hand-over (each node's code, message and owner), a pull request opened (its address and the opener's user id) or closed (with the diff of each edit), or a dead letter | As above | agent-remediation | As above |
| `error_message` | Why publishing the event failed | As above | agent-remediation | As above |

### `continuo_agent_chat` (agent-chat)

#### `threads`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `created_at`, `updated_at` | One chat conversation and when it last changed | Until it has been idle for `RETENTION_DAYS` (default 30) | agent-chat. People: the person who owns the thread, in the UI's chat | agent-chat's retention job; its messages and pending actions go with it |
| `user_id` | The user id of the person who owns the thread | As above | As above | As above |

#### `messages`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `thread_id`, `seq`, `role`, `created_at` | One message of a thread, its place and who wrote it (the person, the model, a tool call or its result, a thinking block of the model, or a notice continuo wrote) | Like its thread | agent-chat. People: the thread's owner | With its thread |
| `content` | The text of the message: what the person typed, the model's answer, the commands it ran and their output (runs, nodes, logs, contracts). A thinking row holds a thinking block of a model answer: its text (empty unless the provider returns a summary) and the model provider's opaque signature, which the provider derives from the thread. A notice row holds continuo's own text and its code (`model_refusal` or `cut_off`) | Like its thread | As above; sent to the model provider, except a notice, and a thinking row is never shown to people | With its thread |
| `refused` | Whether the message belongs to a turn the model provider refused (a Model refusal): such a message stays visible and is no longer sent to the model provider | Like its thread | agent-chat. People: the thread's owner | With its thread |

#### `pending_actions`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `thread_id`, `status`, `created_at`, `expires_at` | A command the model asked to run that waits for the person's approval, and its state | Like its thread | agent-chat. People: the thread's owner | With its thread |
| `tool`, `args`, `summary` | The command, its arguments and the summary shown for approval | Like its thread | As above | With its thread |

### `continuo_dead_letter` (dead-letter-controller)

#### `dead_letters`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `dedup_key`, `source`, `failure_kind`, `stream`, `consumer_group`, `original_message_id`, `producer`, `delivery_count`, `redrivable`, `original_event_type`, `failed_outbox_id`, `original_at`, `recorded_at`, `status`, `redriven_at` | A message no component could process: where it came from, who failed it and whether it was sent again | The replay horizon after the original message was produced | dead-letter-controller. People: `continuo dlq` | dead-letter-controller deletes it after the replay horizon |
| `fields` | A full copy of the message: whatever its stream carries (error text, log addresses, an attempt's node telemetry, user ids, diffs) | As above | As above; a redrive publishes it again | As above |
| `error` | Why the consumer or the relay gave up on it | As above | As above | As above |
| `redriven_by`, `redrive_reason` | The user id of the person who sent it again, and the reason they gave | As above | As above | As above |

#### `dead_letter_outbox`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `id`, `aggregate_type`, `aggregate_id`, `event_type`, `stream_name`, `status`, `max_retries`, `retry_count`, `created_at`, `message_processing_id`, `processed_at`, `next_attempt_at` | One redrive waiting to be published, and its publishing state | Published: 7 days after publishing. Failed: for good | dead-letter-controller | dead-letter-controller's retention sweeper deletes published rows; failed rows have no delete path today |
| `payload` | The message being sent again, a full copy of the dead letter's fields | As above | dead-letter-controller | As above |
| `error_message` | Why publishing it failed | As above | dead-letter-controller | As above |

## Neo4j

catalog's graph. Every node carries `tenant_id`, which leads every uniqueness constraint. Only catalog reaches Neo4j. People read the graph through catalog's gRPC `CatalogQuery`: the UI's node page (History and Data contract tabs), `continuo node data-contract`, `continuo node data-contract-history`, `continuo node data-contract-diff`, `continuo precedents` and the chat. agent-remediation reads code versions, upstream changes, failure precedents and data contracts and sends them, cleaned, to the model provider. Every node and relationship of the tenant is also in each of catalog's graph backups (see object storage).

### `:Node`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `unique_id`, `project_name`, `schema_name`, `table_name`, `original_file_path`, `node_type`, `schedule_name`, `test_count` | A node of the tenant's topology: its name, project, source file, type, schedule and test count | For good: a node a release drops stays, retired | catalog. People: the UI's node page | No delete path today |
| `content_hash`, `image_tag`, `release_id`, `active`, `retired_at`, `code_version_promotion_seq`, `contract_promotion_seq` | The node's code hash, image, the release that last wrote it, whether it is live or retired, and how far its versions are up to date | For good | catalog | No delete path today |
| `secret_ref` | The name of the Secret a Python API node's pod receives (the name only) | For good | catalog | No delete path today |

### `:NodeVersion`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `unique_id`, `content_hash`, `source_hash`, `shared_code_hash`, `config_hash`, `compiled_hash`, `compiled_truncated`, `runtime`, `version_seq`, `healed`, `backfilled` | One version of a node's code: its hashes and number | For good | catalog. People: the UI's node History tab, `continuo node versions`, the chat | No delete path today |
| `raw_code`, `compiled_code` | The node's source code and its compiled SQL (at most 256 KiB), cleaned | For good | As above; agent-remediation sends it to the model provider | No delete path today |
| `config_json` | The node's dbt or Python config. Not cleaned | For good | catalog | No delete path today |
| `repo`, `commit_sha`, `release_id`, `promoted_at` | The repository, commit and release the version came from, and when it was promoted | For good | As above | No delete path today |

### `:CodeUnit`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `unit_id`, `code_version_promotion_seq` | A piece of shared code, such as a dbt macro | For good | catalog. People: `continuo node code-units` | No delete path today |

### `:CodeUnitVersion`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `unit_id`, `checksum` | One version of a piece of shared code | For good | catalog | No delete path today |
| `source` | The shared code's source, cleaned | For good | catalog. People: `continuo node code-units` | No delete path today |
| `repo`, `commit_sha`, `release_id`, `promoted_at` | Where and when the version came from | For good | catalog | No delete path today |

### `:FailurePrecedent`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `release_id`, `node_id`, `at`, `content_hash`, `stub`, `stage`, `category`, `reason` | One failing node of a rejected release: when, at which stage, and the classifier's category and rule | For good | catalog. People: `continuo precedents`, the chat. agent-remediation reads it as a precedent | No delete path today |
| `error_excerpt` | The failure's error line, at most 4 KiB, cleaned | For good | As above; agent-remediation sends it to the model provider | Failed-log erasure (`continuo erase`) removes it and marks the precedent erased (`erased_at`); a catalog backup taken earlier keeps it until it is rotated out (`catalog.backup.keep`) |
| `raw_code` | The failing candidate code, cleaned | For good | As above | No delete path today |
| `dbt_log_uri` | Where the failing leg's log sits in object storage | For good | catalog | Failed-log erasure (`continuo erase`) removes it |
| `erased_at` | When a failed-log erasure removed the precedent's failure line and log address; absent on a precedent never erased | For good | catalog. People: `continuo precedents`, which shows the precedent as erased | No delete path today |

### `:ErrorSignature`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `signature`, `category`, `reason` | A failure signature (a SHA-256 hash, not the error text) that joins failures with the same cause | For good | catalog | No delete path today |

### `:Fix`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `fix_id` | A fix proposed for a failure | For good | catalog. People: `continuo precedents` | No delete path today |

### `:PullRequest`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `fix_id`, `project`, `pr_url`, `pr_number`, `pr_state`, `opened_at`, `closed_at` | A fix's pull request in one project: its address, number, state and times | For good | catalog. People: `continuo precedents` | No delete path today |
| `opened_by` | The user id of the person who opened it | For good | catalog (not served by any RPC) | No delete path today |

### `:ContractVersion`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `unique_id`, `contract_hash`, `family`, `project`, `first_release_id` | One version of a node's data contract | For good. With `CONTRACT_HISTORY_RETENTION_DAYS` above 0 (default 0), a version older than that is deleted unless it is current or one of the node's two newest | catalog. People: the UI's Data contract tab, `continuo node data-contract-history` | catalog's contract-history sweeper, when it is on |
| `document` | The whole data contract: schema, columns, descriptions, the owning team's name and other people the contract names. Not cleaned | As above | As above, and `continuo node data-contract`; agent-remediation sends it to the model provider | As above |

### `:ProcessedMessage`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `group`, `message_id`, `outbox_entry_id`, `processed_at` | That one consumer group processed one message | The longer of `RETENTION_DAYS` and the replay horizon | catalog | catalog's marker sweeper |

### `:Meta`

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenant_id`, `key`, `release_id`, `promotion_seq`, `updated_at`, `settings_sha256`, `holder`, `kind`, `until`, `inflight_message_ids`, `inflight_untils` | The tenant's live release, the backup lease and the live contracts folder's state: who holds a lease and until when | For good | catalog | No delete path today |

### Relationships

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `:DEPENDS_ON` | One node reads another. It has no properties | Until a release drops the node or the dependency | catalog. People: through the node's reads | catalog, when it applies a promotion |
| `:CURRENT` | Points a node or a piece of shared code at its current version. Properties: `release_id`, `promoted_at` | Until a newer version replaces it | catalog | catalog, when it records a newer version |
| `:USES_CODE` | A node version uses a version of shared code. It has no properties | For good | catalog | No delete path today |
| `:RESOLVED_BY` | A failure precedent was resolved by a later node version (properties: `release_id`, `promoted_at`) or by a merged fix (properties: `project`, `amended`, whether a person changed the fix before merging) | For good | catalog. People: `continuo precedents` | No delete path today |
| `:HAS_SIGNATURE` | A failure precedent has a signature. It has no properties | For good | catalog | No delete path today |
| `:FAILED` | A node failed in a rejected release. Property: `release_id` | For good | catalog | No delete path today |
| `:PROPOSED` | A fix was proposed for a failure precedent. Property: `project` | For good | catalog | No delete path today |
| `:HAS_PR` | A fix has a pull request. It has no properties | For good | catalog | No delete path today |
| `:EDITED` | A merged fix edited a node. Properties: `path` (the file), `diff` (the edit's diff, code text, not cleaned), `project`, `amended` (whether a person changed the edit before merging) | For good | catalog. People: `continuo precedents` | No delete path today |
| `:CONTRACT_PROMOTED` | A promotion changed a node's data contract. Properties: `version`, `promotion_seq`, `release_id`, `promoted_at`, `content_hash` (the node's code hash), `continuo_contracts` (the library version that wrote it), `ontology_version` (the ontology it was resolved against), `same_as_version` (the earlier version it repeats, on a revert) and `source_path` (the contract's file in the repository) | Like its contract version | catalog. People: the UI's Data contract tab | catalog's contract-history sweeper, when it is on |
| `:CURRENT_CONTRACT` | Points a node at its current data contract version. Properties: `version`, `promotion_seq`, `release_id`, `promoted_at` | Until a newer version replaces it | catalog | catalog, when it records a newer version |

## Object storage

One bucket (`continuo` by default) holds every object. Every component that reads or writes it, and continuo's own containers in Job pods, use one shared key; the ui holds no key and reads through execution-controller. The files of a tenant's sealed folders (`tenants/<tenant>/logs/`, `run-results/`, `projects/`, `seed-checks/` and `candidate-sql/`, the rows below that say sealed) are encrypted with AES-256-GCM under a key derived from the install key (`objectEncryption`, a Secret the chart keeps) and the tenant, and bound to their key: the shared S3 key alone reads none of their content, and only execution-controller, remediation, agent-remediation and topology-controller hold the install key. Any signed-in UI user, viewer or operator, can read any object in the bucket by its key: the UI's log routes (`GET /api/logs?key=` and `GET /api/attempts/<id>/logs?key=`) read whatever key they are given through execution-controller (`StoredFileQuery`), which opens a sealed file with its tenant's key. A Helm install sets no expiry rule on the bucket; a docker-compose install expires `tenants/default/logs/` and `tenants/default/candidate-sql/` after 30 days.

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `tenants/<tenant>/topologies/<release>/topology.json.gz` | A release's topology: every node's name, project, type, source file, schedule, image (tag, and digest when the release named one), code hash, upstreams, Secret name and the memory and CPU it asks for, and each dbt node's id in its manifest and the release whose compile wrote that manifest | A promoted release's: for good. Any other: until release-controller prunes the release check (`RELEASE_RETENTION_DAYS`, default 90) | topology-controller writes it; release-controller, run-controller and catalog read it; tools outside continuo read the live one (`docs/read-contract.md`); the UI's log routes | release-controller's retention prune, for a release that was not promoted |
| `tenants/<tenant>/topologies/<release>/contracts.json.gz` | A release's contract bundle: every node's data contract (columns, descriptions, owning team) and the image packages of each Python project | As above | topology-controller writes it; catalog and agent-remediation read it; the UI's log routes | As above |
| `code-bundles/<release>/bundle.json` | A release's code: every node's source, compiled SQL, config and shared code. Not cleaned | Until release-controller prunes the release check (`RELEASE_RETENTION_DAYS`, default 90; never while it is live or a production pointer names it) | topology-controller writes it; catalog and agent-remediation read it (agent-remediation sends parts to the model provider); tools outside continuo read the live one; the UI's log routes | release-controller's retention prune |
| `tenants/<tenant>/candidate-sql/<release>/candidate_<node>.json` | The validation spec of each Python node a release check validates: its declared read queries, output columns and layout config, and its CSV file's address. Sealed | Until release-controller prunes the release check (`RELEASE_RETENTION_DAYS`, default 90; never while it is live or a production pointer names it). A docker-compose install also expires it 30 days after it was written, live or not | topology-controller writes it; validation Jobs and agent-remediation read it; the UI's log routes | release-controller's retention prune; on docker-compose also the bucket's expiry rule |
| `tenants/<tenant>/projects/<project>/<release>/manifest.json` | A dbt project's manifest for one release, and beside it `compile-extras.json` (seed hashes and headers) and `partial_parse.candidate.msgpack` (dbt's parse cache). The manifest holds every model's code, SQL, descriptions and owners. Sealed | For good | The compile Job writes it (the dbt baseline loader in a local stack); topology-controller and validation Jobs read it; the UI's log routes | No delete path today |
| `tenants/<tenant>/projects/<project>/<release>/compiled/<unique_id>.sql` | The compiled code of each node of a dbt project's release, one object per node (`.py` for a Python model): the text dbt writes to the node's file in its target path's `compiled/` folder, the same code the manifest holds. Sealed | For good | execution-controller writes it, each member of the compiled code archive continuo-dbt writes in a compile Job's `compile` container, which the worker stages out; execution-controller reads it for the node a validation runs, which the worker stages in, and agent-remediation reads it for a node whose validation failed; the UI's log routes | No delete path today |
| `tenants/<tenant>/seed-checks/<release>/<project>/<seed id>.json` | A copy of each seed of a dbt project a release check compiles: every row of its CSV (only its header for a seed whose file would pass 64 MiB, or the project's files 1 GiB), its delimiter and its declared column types, which the seed's check reads to check each value against its column's type. It holds the seed's data; not cleaned. Sealed | Until the release check ends: its teardown deletes it | execution-controller writes it, each member of the seed checks archive a compile Job's `compile-extras` container writes, which the worker stages out; execution-controller reads it for the check of a changed seed, which the worker stages in; the UI's log routes | execution-controller deletes every object under `tenants/<tenant>/seed-checks/<release>/` at the release check's teardown, before it drops the candidate schema; a delete that fails is tried again when the teardown message is delivered again |
| `<project>/<release>/odcs-bundle.json` | A Python project's contract bundle for one release, or a fix's packed contract under `<project>/<check>/` | For good | The project's CI or agent-remediation writes it; topology-controller and agent-remediation read it; the UI's log routes | No delete path today |
| `<project>/<release>/ontology.yaml` | The company ontology for one release | For good | The ontology project's CI writes it; topology-controller reads it; the UI's log routes | No delete path today |
| `tenants/<tenant>/projects/<project>/<check>/source-overlay.tar.gz` | A fix's edited files, laid over the project by its release check. Sealed | For good | agent-remediation writes it; the compile Job, the seed-build Jobs and the Jobs in which the project's own dbt builds a model or snapshot read it; the UI's log routes | No delete path today |
| `tenants/<tenant>/projects/<project>/parse-cache/<image>/partial_parse.msgpack` | dbt's parse cache for one image, named by its digest (`sha256-<hex>`) when its release named one, else by its tag: the parsed project, with its code. Sealed | For good | The compile Job of a release check writes it, a fix's excepted; run pods read it; the UI's log routes | No delete path today |
| The metadata `continuo-stamp` of each object above that a compile Job produced and the worker stamped (`manifest.json`, `partial_parse.candidate.msgpack`, each `compiled/<unique_id>.sql` and the parse cache of an image; `compile-extras.json` and the seed check files under `tenants/<tenant>/seed-checks/`, which a container without a role writes, carry none) | The stamp the worker made of the file when it staged it out: an HMAC-SHA256 code over the file's bytes, the tenant, the release and the file's path, with a key only the worker holds. It holds none of the file's content and cannot be turned back into it | As long as its object: written with the object and replaced or deleted with it | execution-controller writes it and hands it to the worker with the file; the worker alone can check it; anyone who can read the object's metadata in the bucket | Deleted with its object; no delete path of its own |
| `tenants/<tenant>/logs/task-executions/<project>/<schema>/<table>/<deployment>.log` | continuo's copy of the log of an attempt or of a release check's leg that failed, sealed, the only log continuo keeps: a succeeded attempt's log lies only in the customer's bucket. In the copy every run of more than 20 printed rows keeps its first 5 rows and one line counting the rest, a run whose rows past the first 5 take more than 1 MiB is cut so before it reaches 20, a line over 1 MiB is never a row, and error lines are never cut (a compile leg's under `tenants/<tenant>/logs/task-executions/<project>/compile/`). It can hold SQL, error text and rows of the tenant's data. Not cleaned, but masked inside the Job's pod: each value of 8 characters or more of the Secrets a container receives, its Base64 and URL-encoded forms, and every match of `worker.maskPatterns` read `[MASKED]` | For good on a Helm install. A docker-compose install expires it 30 days after it was written | execution-controller writes it; the UI shows it from the run and release pages; agent-remediation reads it and sends lines to the model provider | Failed-log erasure (`continuo erase`) deletes it, for the tenant, a named attempt or a named failure precedent; on docker-compose also the bucket's expiry rule |
| `tenants/<tenant>/run-results/task-executions/<project>/<schema>/<table>/<deployment>.json` | The result block the pod of an attempt that failed printed, stored with continuo's copy of its log: its outcome, failure reason and message. Sealed | For good | execution-controller writes it; the UI and agent-remediation read it | Failed-log erasure (`continuo erase`) deletes it, with the log beside it |
| `proposed-fix/<release>/<node>/round-<r>/try-<t>.sql` | A fix's proposed content and diffs (`.diff`, `.source.sql`, `.source.diff`, and `try-<t>/edit-<i>.content` and `.diff` for each edited file) | For good | agent-remediation writes it; the UI reads it to show the fix and to open its pull request | No delete path today |
| `tenants/<tenant>/backups/catalog/<UTC time>.jsonl.gz` | A backup of the tenant's whole graph: every node and relationship listed under Neo4j, code, error excerpts, contracts and user ids included | The newest `catalog.backup.keep` (default 7). A backup taken before a failed-log erasure keeps the failure lines and log addresses it erased until it is rotated out, and restoring it brings them back | catalog writes it; `catalog-backup list` and `catalog-backup restore` read it; the UI's log routes | catalog deletes the older backups after each new one |
| `tenants/<tenant>/contracts/live/<unique_id>.odcs.yaml` | The published data contract of each live node, and the folder's `_index.json` | While the node is live | catalog writes it; tools outside continuo read it; the UI's log routes | catalog deletes a file when its node is no longer published; `_index.json` has no delete path today |
| `chat-archive/<user id>/<thread>.json` | A copy of a whole chat thread, written just before agent-chat deletes it. Only when `RETENTION_ARCHIVE_S3` is on (off by default) | For good | agent-chat writes it; the UI's log routes | No delete path today |
| `static-files/<path>` | Files a team puts in the bucket for its Python CSV nodes to read | As long as the team keeps them | The team writes them; Python CSV nodes' pods read them; the UI's log routes | The team deletes them |

## Redis streams

Each stream entry is one event between components. The entries are removed by dead-letter-controller's trim, every 5 minutes: an entry goes at the first trim after every consumer group has finished it. An entry a group still needs after `STREAM_RETENTION` (72 hours) is copied to the dead letters first, then removed, and a stream no group reads keeps its entries 72 hours. No path deletes a tenant's entries. Each stream is read by the components of its consumer groups and by dead-letter-controller, which reads every stream to trim it. On a Helm install Redis writes every entry to its append-only file on its volume, which keeps removed entries until Redis rewrites the file.

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `task.dispatch:v1` | An attempt to run: the run, task, schedule, node, image (tag, and digest when the release named one), Secret name, the memory and CPU the node asks for, how many earlier attempts of the task were killed for their memory (`memory_kills`) and release, when the task was ready and when the attempt was dispatched | The trim rule above | execution-controller | dead-letter-controller's trim |
| `task.status.updated:v1` | What happened to an attempt: its status, times, how much memory its main container may use, the names of its pod and of the machine it ran on, exit code, failure, error message (not cleaned), log address, a seed's dependents check findings with what the drop of the acknowledged objects did to each, and, at its end, its node telemetry: its CPU time, its memory peak, how its time splits up, the count, the time and the rows of each kind of query, and the list of its queries (the kind, the time, the rows and the table of each, never its SQL) | The trim rule above | run-controller | dead-letter-controller's trim |
| `run.cancelled:v1` | A run's cancel: the canceller's user id, the reason and the attempts to stop, each with its Job name and its timeout | The trim rule above | execution-controller | dead-letter-controller's trim |
| `outbox.dead_letter:v1` | An event a component could not publish: a full copy of it and the error | The trim rule above | dead-letter-controller | dead-letter-controller's trim |
| `consumer.dead_letter:v1` | A message a component could not process: a full copy of it and the error | The trim rule above | dead-letter-controller | dead-letter-controller's trim |
| `release.requested:v1` | A release to parse: its id, the address of each project's manifest, its image tag and, when its release named one, its image digest | The trim rule above | topology-controller | dead-letter-controller's trim |
| `release.parsed:v1` | A parse's result: the topology and contract bundle addresses, or the failed nodes and their errors | The trim rule above | release-controller | dead-letter-controller's trim |
| `validation.requested:v1` | The nodes a release check validates, with each node's project, the address of each node's compiled SQL or Python spec and the upstream tables it reads from the candidate schema, for a dbt model or snapshot dbt's unique id of the node, the path of its file and the memory and CPU it asks for, the images (tag, and digest when named), the releasing project, whether the check is a fix's, which nodes the fix changed and the address of the fix's proposed files, and the tenant the leg runs for | The trim rule above | execution-controller | dead-letter-controller's trim |
| `validation.result:v1` | Each validated node's result, on a message of its own as the node settles and again on the last message of its leg: its error text and log addresses, the id of its attempt when the customer's bucket holds its log (`attempt_id`), a failed node's message (`detail`, which for a seed's check names one value of the seed's CSV with its column and line; not cleaned), its release check warnings (`warnings`, sentences with the names and types of its columns and no value), the worker's sentence when it refused a node's recipe or a Job was killed at its memory limit (`error_detail`, which can name a secret role, a project and the memory limit) with the mark that says which (`recipe_refused`, `job_out_of_memory`), and the tenant the leg runs for | The trim rule above | release-controller, execution-controller | dead-letter-controller's trim |
| `table.check.requested:v1` | The tables a release check asks production about before it plans, by project (each table's node id, schema and name), the releasing project, whether the check is a fix's, and the tenant the leg runs for | The trim rule above | execution-controller | dead-letter-controller's trim |
| `table.check.completed:v1` | The table check's result: for each project, which of the tables it was asked about production holds, its log address, the id of its attempt when the customer's bucket holds its log (`attempt_id`) and, for a Job that failed, its message (free text that can hold the warehouse's error; not cleaned), the worker's sentence when it refused a Job's recipe or a Job was killed at its memory limit (`error_detail`, which can name a secret role, a project and the memory limit) with the mark that says which (`recipe_refused`, `job_out_of_memory`), and the tenant the leg runs for | The trim rule above | release-controller | dead-letter-controller's trim |
| `seed.build.requested:v1` | The seeds a release check builds, with their images (tag, and digest when named) and the memory and CPU each asks for, the releasing project, whether the check is a fix's and which seeds the fix changed, and the tenant the leg runs for | The trim rule above | execution-controller | dead-letter-controller's trim |
| `seed.build.completed:v1` | The seed build's result, with each seed's errors, the id of its attempt when the customer's bucket holds its log (`attempt_id`) and dependents check findings, the worker's sentence when it refused a seed's recipe or a Job was killed at its memory limit (`error_detail`, which can name a secret role, a project and the memory limit) with the mark that says which (`recipe_refused`, `job_out_of_memory`), and the tenant the leg runs for | The trim rule above | release-controller | dead-letter-controller's trim |
| `compile.requested:v1` | A project to compile for a release check: its image (tag, and digest when named), candidate schema, a fix's overlay address, whether the check is a fix's and the tenant the leg runs for | The trim rule above | execution-controller | dead-letter-controller's trim |
| `compile.completed:v1` | The compile's result, with its errors and log address, the id of its attempt when the customer's bucket holds its log (`attempt_id`), the container that failed first (`failed_container`) and, when that container named why, the reason (`failure_reason`, a word of continuo's vocabulary such as `compiled_code_unwritten`, no free text), the worker's sentence when it refused the compile's recipe or a Job was killed at its memory limit (`error_detail`, which can name a secret role, a project and the memory limit) with the mark that says which (`recipe_refused`, `job_out_of_memory`), and the tenant the leg runs for | The trim rule above | release-controller | dead-letter-controller's trim |
| `release.promoted:v1` | A promotion: the release, its artifact and bundle addresses, the changed nodes, the repository and commit | The trim rule above | catalog, execution-controller, run-controller | dead-letter-controller's trim |
| `release.rejected:v1` | A rejection: its reason, error detail, and each failing node's log addresses, repository and commit | The trim rule above | remediation, execution-controller | dead-letter-controller's trim |
| `worker.max_job_size.told:v1` | The maximum Job size a tenant's worker told: the most memory and CPU a team may ask for one of its nodes, for every project and, by name, for single projects, and when it was told | The trim rule above | release-controller | dead-letter-controller's trim |
| `release_check.finished:v1` | That a release check ended, and its candidate schema | The trim rule above | execution-controller | dead-letter-controller's trim |
| `round.requested:v1` | A new round of fixing: the stored rejection, as above | The trim rule above | remediation | dead-letter-controller's trim |
| `heal.triggered:v1` | The failing nodes to fix: each one's error line (cleaned), log and artifact addresses, file path, project, changed ancestors, repository and commit | The trim rule above | agent-remediation, catalog | dead-letter-controller's trim |
| `fix.proposed:v1` | A proposed fix: its rationale, model and content addresses | 72 hours: no group reads it | dead-letter-controller only | dead-letter-controller's trim |
| `remediation.handed_over:v1` | Nodes handed to a person: each node's code, message and owner | 72 hours: no group reads it | dead-letter-controller only | dead-letter-controller's trim |
| `fix.pr_opened:v1` | A fix's pull request was opened: its address, project and the opener's user id | The trim rule above | catalog | dead-letter-controller's trim |
| `fix.pr_closed:v1` | A fix's pull request was closed: its outcome and the diff of each edit | The trim rule above | catalog | dead-letter-controller's trim |

## Redis keys

| Field | What it is | How long it is kept | Who can read it | How it is deleted |
|---|---|---|---|---|
| `continuo:uisession:<session id>` | A signed-in person's session: their user id, email address, name and role | Until 8 hours idle or 24 hours old (`AUTH_SESSION_IDLE_TTL`, `AUTH_SESSION_MAX_TTL`) | The UI | Redis expires it; signing out deletes it |
| `continuo:llmcache:<key>` | The model's answer to one remediation request: the proposed content, the file it edits and its rationale | `LLM_CACHE_TTL` (default 1 hour) | agent-remediation | Redis expires it |
| `continuo:attempt-output:{<attempt id>}`, and the same key followed by ":held" | What the containers of a running attempt print, as the worker sends it live: the same bytes as the container's log, so it holds whatever the job prints, SQL and data values included, with each container's start and end; the hash beside it says how far each container's output is held | The latest 2 MiB of an attempt's printed output, until 1 hour after its last piece | execution-controller, which serves it on its internal port to the UI, which shows it to any signed-in person | Redis expires both keys; the oldest entries go first once an attempt printed more than 2 MiB |
| The key of an attempt's live output (the row above) followed by ":numbers" | The live numbers of a running attempt, as the worker sends them about every second: the stage it is in, the memory its container uses now and its peak, its CPU time, how the time of its runtime splits up so far, the kind and the place of the query it waits for and how long it has waited, and the queries that ended so far, at most the 300 slowest, with what `attempt_queries` holds of each, and added up per kind. Never the SQL | Only the newest numbers, until 1 hour after the last ones | execution-controller, which serves them on its internal port to the UI, which shows them on the page of the node and of the run to any signed-in person | Redis expires the key |
| `continuo:log-read:requests`, `continuo:log-read:{<read id>}`, and the same key followed by ":reader" | A read of an attempt's full log from the customer's bucket while it passes between execution-controller instances: the requests stream holds each read's id, the worker's tenant and id, the attempt and the log's address in the bucket; each read's stream holds the pieces of the log the reader has not taken yet, so it holds whatever the job printed, SQL and data values included, already masked | A read's pieces until the reader takes them, at most 8 of 256 KiB at once, and its stream until the read ends or 2 minutes after its last piece; the requests stream keeps about the last 1,000 reads | execution-controller, which passes the log to the UI, which shows it to any signed-in person | The reader deletes each piece it takes, and the read's stream and its ":reader" key when the read ends; Redis expires them otherwise, 2 minutes after the last piece or the reader's last read; the requests stream drops the oldest reads past about 1,000 |
| `continuo:agent-chat:ratelimit:<user id>` | The times of a person's recent chat messages, to limit how many they send | 1 minute | agent-chat | Redis expires it |

## Outside continuo's stores

continuo also hands a tenant's data to places it does not keep:

- **Kubernetes.** A finished Job and its pods, with their logs, stay in the cluster for `execution.jobTTLMinutes` (30 minutes) after they finish. Each Job carries the worker's notes on its attempt as annotations, its exit record among them, and the Job of a task's attempt the names of that attempt (`continuo-worker/task-attempt`): its tenant, project, schema, table, schedule, run, task, number and release, and when its task was ready and it was dispatched. The worker's Deployment holds `WORKER_SECRET_ROLES`, from the chart's `worker.secretRoles`: each project's name and the names of the Secrets and keys, and the plain values (such as a storage endpoint and region), its secret roles map to, never a Secret's value; it changes only when the operator changes the values, and goes with the release. It also holds `WORKER_PROJECT_JOB_SIZES`, from `worker.projectJobSizes`: the name of each project whose Jobs have a size of their own, with the CPU and memory; it changes only when the operator changes the values, and goes with the release. It also holds `WORKER_MASK_PATTERNS`, from `worker.maskPatterns`: the extra patterns the company asks `mask` to mask, which the worker gives each Job container that receives a secret role as `CONTINUO_MASK_PATTERNS`; they change only when the operator changes the values. The worker's admission policy, the cluster-wide ValidatingAdmissionPolicy `<fullname>-worker-jobs.<namespace>` the chart installs with `worker.admissionPolicy.mode`, holds the same project names and Secret names, from `worker.secretRoles`, beside the Job ServiceAccount, the longest deadline and the repositories images may come from, never a Secret's value; it changes only when an admin changes the values, and goes with the release. The ConfigMap `<fullname>-worker-policy` holds the customer's policy file, from the chart's `worker.policy`: for each secret role, the image repositories that may receive it and the commands each may run; only the worker reads it, it changes when the operator changes the values or the ConfigMap, and it goes with the release, and a refusal by it reaches continuo's side only as the attempt's error message, which names the role, the image's repository and the command. A Job the worker runs carries the worker's notes as annotations: the attempt, the Run intent, the project whose secret roles it mapped (`continuo-worker/project`, which a check Job of the warehouse check carries too), the size group its CPU and memory were looked up by (`continuo-worker/size-group`), the recipe's time limits, the ids of the recipe's inputs and outputs with each output's stamp name (its release and its path, which starts with the project), what the worker judged when it ended the attempt itself (the ending word and a sentence of at most 8 KiB, noted before it deletes the Job) and, once the attempt ended, its sealed exit record (the ending word, each container's exit, the result block the main container printed and its last 50 lines, row dumps cut, which can hold SQL and data values, and the result block each init container printed: a seed's dependents check names each object that reads the seed's table, with its owner; and the attempt's node telemetry: its moments, its memory limit, the names of its pod and machine, its CPU time, its memory peak, how its time splits up, and its queries, at most 300, with the kind, the time, the rows and the table of each and never its SQL) and when execution-controller stored it. The worker deletes such a Job `execution.jobTTLMinutes` after execution-controller stored its exit record, and Kubernetes a week after that when the worker never did. A Job an execution-controller of an earlier version created, which the worker adopts for an attempt it claims, gets the worker's label `continuo.dev/worker` and the notes `continuo-worker/attempt`, `continuo-worker/intent` (the Claim's number), `continuo-worker/start-timeout-seconds` and `continuo-worker/deadline-seconds` (both the Job's active deadline), `continuo-worker/stop-on-start-error` and `continuo-worker/adopted`, and from then on carries the worker's judgement and sealed exit record and is deleted like a Job the worker created. An exit record that has no Job (a Run that got none, or a Claim of an attempt the worker holds nothing of) is kept in the worker's memory until execution-controller stores it. The node telemetry the pod of a running attempt sends to the worker is kept in the worker's memory too, until the attempt's exit record is sealed. In the pod of a task the node's runtime writes the file that node telemetry is read from into the folder `/continuo/telemetry`: dbt its debug log, which holds the SQL of the node's queries, and the Python runtime one line for each query. The folder lies on the machine's disk, nothing copies it, and it is gone with the pod.
- **The customer's bucket.** The worker writes the full log of every container its Jobs run, already masked, into the bucket the customer names (`WORKER_LOG_BUCKET`, the install's own bucket on a chart that names none), at `<prefix>/<job>/<attempt>/<container>.log`. continuo keeps no copy of it, besides a failed attempt's cut log; it reads it only when someone opens a log in the UI, through the worker. The customer keeps and deletes it.
- **The tenant's monitoring tool.** With node telemetry export on (`worker.nodeTelemetryExport.endpoint`, off by default), the worker sends the spans of each ended attempt of a task to the address the tenant set: the names of the tenant, the project, the node's schema and table and the schedule, the ids of the run, the task and the release, the attempt's number, the names of the pod and the machine, the CPU time, the memory peak, the time of each stage, and of each listed query the kind, the table, the times and the rows, never the SQL and no message ([node-telemetry-export.md](node-telemetry-export.md)). The spans wait in the worker's memory until they are sent or dropped, and continuo keeps no copy of what it sent. The tenant's tool keeps and deletes them. The headers the worker sends with them lie in the tenant's own Secret, which only the worker's pod mounts, and in no log.
- **The worker's file folder.** The worker keeps a copy of each input that never changes and that its Jobs read through it (a dbt project's parse cache of an image: the project's parsed code), under its recipe's cache key, in its file folder (`WORKER_FILE_DIR`, an emptyDir), and holds each output a Job's stage-out step hands it until execution-controller stored it. It also buffers each input it checks against its stamp and keeps no copy of (a node's compiled SQL in memory, a larger file in `<WORKER_FILE_DIR>/buffers`, the files on disk within `WORKER_FILE_BUFFER_BYTES` together) for the one request that reads it, and drops it once that request closes it. A copy goes when the folder is over its limit (`WORKER_FILE_CACHE_BYTES`, the copy used longest ago first), when the worker's file folder is nearly full (the copies used longest ago first, until the folder holds less than 75% of its limit), when execution-controller answers that the file is no longer stored, when the worker starts, and with the worker's pod; a held output goes once the attempt's exit record is sealed; a buffer goes once its request ends, and with the worker's pod. A Job's stage-in and stage-out steps carry the links to these files in their environment, which work only for that Job's pods and until its deadline. It writes each container log it follows into a log backup there too, in `<WORKER_FILE_DIR>/logs`, as it writes the log into the customer's bucket, and deletes the log backup once the bucket holds the log; a log the bucket refused stays there until the bucket takes it. It writes the failed-log copy of each container log it reads, masked and with its row dumps cut, in `<WORKER_FILE_DIR>/failed-logs` (it can hold SQL, error text and rows of the tenant's data), hands a failed attempt's copy to execution-controller from there, and deletes each once the attempt's exit record is sealed, every one a worker that stopped left when it starts again, and all with the worker's pod. The worker measures the folder every 15 seconds and keeps only the bytes of each part and the folder's limit, in its own metrics, and its check `file_folder`, which names how full the folder is and its largest part.
- **Kubernetes Secrets of the worker connection.** The worker keeps its private key, the certificate execution-controller signed for it (which names the tenant and the worker), the key it stamps its Jobs' files with (`stamp-key`, made anew at every registration, which never leaves the cluster) and the key it signs its Jobs' file links with (`file-link-key`) in its identity Secret, `<release>-worker-identity`, and reads the registration token and the worker certificate authority from `<release>-worker-registration`; execution-controller reads the worker PKI, `<release>-worker-pki`, which holds the standing registration token of the tenant `default` (`token`) and, on an install whose operator registers workers of other tenants, one per tenant (`token.<tenant>`, which names the tenant). They stay until the release is uninstalled or an operator deletes them; the worker registers again when its identity Secret is emptied.
- **Log lines.** The UI prints one audit line per sign-in, sign-out, change and refused action to its standard output, with the person's user id and email address. Every component prints log lines that name runs, nodes and releases. execution-controller prints a line when a worker registers, connects and disconnects, naming the tenant, the worker and the network address its connection came from. The worker prints, in the cluster it runs in, the host and port of the forward proxy it dials through (never the proxy's credentials) and, when a proxy inspects its traffic, the authority named in the certificate that proxy showed; its `/status` endpoint shows the same, and keeps nothing once the pod stops. The worker also prints its local record there: for every recipe it receives, the recipe's digest, the project its Job runs for and each container's name, image, the secret roles it names (with the name of an `api_secret` Secret) and its command, and a line for each decision (the recipe accepted, or refused with its rule; a Run sent again, answered as before; a Job created, not created with why, its creation cut by the worker's stop, or found by the worker when it starts; a Job deleted, with why). The install's log collection keeps them as long as it is set to.
- **The model provider.** agent-chat sends each chat thread (its thinking blocks included, and its notices and the messages of refused turns left out), and agent-remediation sends each prompt (code, contracts, error lines and log lines, cleaned with numbered markers), to the install's LLM provider.
- **GitHub.** Create PR writes a fix's edited files to a branch of the tenant's repository and asks each node's owner to review.
