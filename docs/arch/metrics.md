# Metrics
One sentence per line, so git merges edits to different sentences.

Every Go component (`run-controller`, `catalog`, `execution-controller`, `release-controller`, `remediation`, `agent-remediation`, `agent-chat`, `dead-letter-controller`, `egress-proxy`, `worker`) serves Prometheus metrics in the text exposition format at `GET /metrics`.
The shared library `pkg/metrics` builds the registry and the listener; each component's `main` wires it to its consumers, Postgres pool and Redis client.
The outbox series belong to `pkg/outbox`: a component with an outbox builds them on its registry (`outbox.NewMetrics`), passes them to its outbox processor as its observer and watches the processor's table (`Watch`), so `pkg/metrics` links no outbox and a component without one, such as catalog, links no Postgres driver through it.
`topology-controller` (Python) serves the same endpoint through `prometheus_client`, on the listener described below.

`ui` (Node) does not serve this endpoint.

## Listener

| Setting | Value |
|---|---|
| Port | `METRICS_PORT`, default `9464` |
| Path | `GET /metrics`; every other path answers 404 |
| Binding | All interfaces, TCP |

The endpoint runs on a listener of its own, separate from the component's HTTP and gRPC ports, so a scraper can be admitted to the metrics port without reaching anything else the component exposes.

- **Bound eagerly.**
  `metrics.Listen` binds the port during startup, before the component begins serving.
  A component whose `METRICS_PORT` is already taken refuses to start rather than run without observability.
- **Validated at startup.**
  `pkg/config.LoadMetricsPort` reads `METRICS_PORT`.
  An unset value selects `9464`; a value that is not a whole number from 1 to 65535 is reported through the startup `Validator` with the other missing or invalid settings, and the process exits before any connection is attempted.
- **Shut down with the component.**
  The metrics server stops during graceful shutdown, letting an in-flight scrape finish within the shutdown context.
- **The same in `topology-controller`.**
  The Python component validates and binds the port the same way.
  `config.metrics_port()` reads `METRICS_PORT` (unset or empty selects `9464`, and a value that is not a whole number from 1 to 65535 in ASCII digits raises `RuntimeError`), `config.validate()` calls it at startup, and `main()` binds it through `adapters/metrics/server.py` (`start_metrics_server`) before the consumer starts.
  A taken port is logged as `cannot listen on the metrics port` and the process exits with code 1.
  Its `/health` and `/ready` probes stay on `HTTP_PORT`.

## The `component` label

Every series a process exposes carries `component=<name>`, set once on the registry (`run-controller`, `catalog`, `execution-controller`, `release-controller`, `remediation`, `agent-remediation`, `agent-chat`, `dead-letter-controller`, `egress-proxy`, `worker`).
Series from several components can therefore be scraped into one store and told apart without relabelling.

`topology-controller` (Python) declares `component` as the first label of every series instead, with the value `topology-controller`, because a `prometheus_client` registry takes no labels of its own.
It registers no process or Python runtime collectors, which could not carry the label.

## Series

Where a label's values are a closed list, this table and the one in `deploy/OBSERVABILITY.md` write it as `` `label` (`a`, `b`) ``.
`pkg/deploycheck` (`TestMetricLabelValues_*`, run by `make guards`) fails when only one of the two tables lists a label's values, when they list different values, and when a label whose values the code declares as a type of string constants (`declaredLabelSets`) lists other values than the code in either table.

| Series | Type | Labels | Emitted by |
|---|---|---|---|
| `continuo_consumer_handler_duration_seconds` | histogram | `stream`, `group`, `result` | components with stream consumers |
| `continuo_consumer_dead_letters_total` | counter | `stream`, `group`, `kind` | components with stream consumers |
| `continuo_consumer_infra_pauses_total` | counter | `stream`, `group` | components with stream consumers |
| `continuo_consumer_lag` | gauge | `stream`, `group` | Go components with stream consumers |
| `continuo_consumer_pending` | gauge | `stream`, `group` | Go components with stream consumers |
| `continuo_outbox_published_total` | counter | `table` | components with an outbox |
| `continuo_outbox_publish_failures_total` | counter | `table`, `kind` | components with an outbox |
| `continuo_outbox_backlog` | gauge | `table` | components with an outbox |
| `continuo_outbox_oldest_open_age_seconds` | gauge | `table` | components with an outbox |
| `continuo_outbox_dead_letters` | gauge | `table` | components with an outbox |
| `continuo_dead_letters_total` | counter | `source`, `stream`, `group`, `kind` | `dead-letter-controller` |
| `continuo_dead_letters_redriven_total` | counter | `source`, `stream` | `dead-letter-controller` |
| `continuo_dead_letters_expired_total` | counter | `source` | `dead-letter-controller` |
| `continuo_dead_letter_backlog` | gauge | `source`, `stream`, `kind` | `dead-letter-controller` |
| `continuo_dead_letter_oldest_open_age_seconds` | gauge | `source` | `dead-letter-controller` |
| `continuo_stream_trimmed_entries_total` | counter | `stream` | `dead-letter-controller` |
| `continuo_stream_quarantined_total` | counter | `stream`, `group` | `dead-letter-controller` |
| `continuo_stream_length` | gauge | `stream` | `dead-letter-controller` |
| `continuo_redis_used_memory_bytes` | gauge | none beyond `component` | `dead-letter-controller` |
| `continuo_redis_maxmemory_bytes` | gauge | none beyond `component` | `dead-letter-controller` |
| `continuo_stream_trim_last_success_timestamp_seconds` | gauge | none beyond `component` | `dead-letter-controller` |
| `continuo_egress_requests_total` | counter | `decision` (`allowed`, `denied`), `reason` | `egress-proxy` |
| `continuo_egress_bytes_total` | counter | `direction` (`up` to the destination, `down` to the agent) | `egress-proxy` |
| `continuo_egress_active_tunnels` | gauge | none beyond `component` | `egress-proxy` |
| `continuo_attempts_stopped_total` | counter | none beyond `component` | `execution-controller` |
| `continuo_worker_connected` | gauge | `tenant`, `worker` | `execution-controller`, read from the database at each scrape |
| `continuo_worker_disconnects_total` | counter | `tenant`, `worker`, `reason` (`missed_heartbeats`, `worker_closed`, `shutdown`, `connection_max_age`, `worker_removed`, `stopped_reading`, `replaced`, `error`) | `execution-controller`, read from the database at each scrape |
| `continuo_worker_offline_seconds` | histogram | `tenant`, `worker` | `execution-controller`, read from the database at each scrape |
| `continuo_worker_lease_age_seconds` | gauge | `tenant`, `worker` | `execution-controller`, read from the database at each scrape |
| `continuo_worker_takeovers_total` | counter | `tenant`, `worker` | `execution-controller`, read from the database at each scrape |
| `continuo_worker_clock_offset_seconds` | gauge | `tenant`, `worker` | `execution-controller`, read from the database at each scrape, once the worker reported one |
| `continuo_worker_refused_attempts_total` | counter | `tenant`, `worker`, `rule` | `execution-controller`, read from the database at each scrape |
| `continuo_worker_ready` | gauge | `tenant`, `worker` | `execution-controller`, read from the database at each scrape: 1 while the worker last reported itself ready |
| `continuo_worker_check` | gauge | `tenant`, `worker`, `check` (`pause`, `kubernetes_permissions`, `images`, `warehouse`, `quota`, `network_policy`, `log_bucket`, `file_folder`, `policy_file`, `max_job_size`, `clock`, `node_telemetry`) | `execution-controller`, read from the database at each scrape: 1 when the check's last result passed, 0 when it failed or has not run; a check the worker did not report, and one its settings switch off, is absent |
| `continuo_tenant_file_bytes_total` | counter | `tenant`, `direction` (`fetch`, `deliver`) | `execution-controller` |
| `continuo_tenant_output_bytes_total` | counter | `tenant` | `execution-controller` |
| `continuo_tenant_quota_wait_seconds_total` | counter | `tenant`, `quota` (`file_streams`, `file_bytes`, `output_bytes`) | `execution-controller` |
| `continuo_worker_connection_open` | gauge | none beyond `component` | `worker` |
| `continuo_worker_connections_total` | counter | `result` (`welcomed`, `refused`, `failed`, `inspected`) | `worker` |
| `continuo_worker_intents_taken_total` | counter | none beyond `component` | `worker` |
| `continuo_worker_refusals_total` | counter | `rule` | `worker` |
| `continuo_worker_node_telemetry_requests_total` | counter | `kind` (`metrics`, `traces`) | `worker` |
| `continuo_worker_node_telemetry_refusals_total` | counter | `reason` | `worker` |
| `continuo_worker_node_telemetry_export_spans_sent_total` | counter | none beyond `component` | `worker` |
| `continuo_worker_node_telemetry_export_spans_dropped_total` | counter | `reason` (`queue_full`, `refused`, `gave_up`, `stopping`) | `worker` |
| `continuo_worker_local_clock_offset_seconds` | gauge | none beyond `component` | `worker`, once it measured an offset |
| `continuo_worker_kubernetes_api_throttle_seconds` | histogram | `verb` (the request's HTTP method) | `worker`, through client-go's rate limiter hook |
| `continuo_worker_file_folder_bytes` | gauge | `part` (`cache`, `buffers`, `outputs`, `logs`, `failed-logs`, `other`) | `worker`, once it measured its file folder |
| `continuo_worker_file_folder_limit_bytes` | gauge | none beyond `component` | `worker`, once it measured its file folder |
| `continuo_runs_stalled_total` | counter | none beyond `component` | `run-controller` |
| `continuo_runs_cancelling` | gauge | none beyond `component` | `run-controller` |
| `continuo_runs_cancelling_overdue` | gauge | none beyond `component` | `run-controller` |
| `continuo_run_cancel_seconds` | histogram | none beyond `component` | `run-controller` |
| `continuo_node_lease_waiters` | gauge | none beyond `component` | `run-controller` |
| `continuo_node_lease_wait_seconds` | histogram | none beyond `component` | `run-controller` |
| `continuo_node_leases_repaired_total` | counter | none beyond `component` | `run-controller` |
| `continuo_command_requests_total` | counter | `command`, `outcome` | `run-controller` |
| `continuo_cron_fires_total` | counter | `outcome` | `run-controller` |
| `continuo_schedules` | gauge | `state` | `run-controller` |
| `continuo_seed_reloads_total` | counter | `action` (`load`, `full_refresh`), `outcome` (`loaded`, `stopped`, `refused`, `failed`) | `run-controller` |
| `continuo_seed_reload_stops_total` | counter | `reason` | `run-controller` |
| `continuo_views_missing` | gauge | `state` (`missing`, `stale`) | `run-controller` |
| `continuo_view_outage_seconds` | histogram | none beyond `component` | `run-controller` |
| `continuo_catalog_backups_total` | counter | `outcome` (`success`, `failure`, `skipped`) | `catalog`, while `CATALOG_BACKUP_ENABLED` is true |
| `continuo_catalog_backup_duration_seconds` | histogram | none beyond `component` | `catalog`, while `CATALOG_BACKUP_ENABLED` is true |
| `continuo_catalog_backup_bytes` | gauge | none beyond `component` | `catalog`, while `CATALOG_BACKUP_ENABLED` is true |
| `continuo_catalog_backup_records` | gauge | `kind` (`node`, `relationship`) | `catalog`, while `CATALOG_BACKUP_ENABLED` is true |
| `continuo_catalog_backup_last_success_timestamp_seconds` | gauge | none beyond `component` | `catalog`, while `CATALOG_BACKUP_ENABLED` is true |
| `continuo_topology_stage_duration_seconds` | histogram | `stage` | `topology-controller` |
| `continuo_topology_releases_total` | counter | `outcome`, `failure_kind` | `topology-controller` |
| `continuo_topology_release_nodes` | gauge | `family` | `topology-controller` |
| `continuo_topology_release_columns` | gauge | `family` | `topology-controller` |
| `continuo_topology_release_excluded_models` | gauge | `reason` (`no_owner`, `local_stub`, `installed_package`) | `topology-controller` |
| `continuo_topology_release_dormant_nodes` | gauge | none beyond `component` | `topology-controller` |
| `continuo_topology_release_peak_rss_bytes` | gauge | none beyond `component` | `topology-controller` |
| `continuo_topology_contract_failures_total` | counter | `stage` (`generate`, `validate`, `normalise`, `hash`, `ontology`), `reason` | `topology-controller` |
| `continuo_topology_validation_cache_total` | counter | `result` (`hit`, `miss`) | `topology-controller` |
| `continuo_catalog_contract_versions_written_total` | counter | none beyond `component` | `catalog` |
| `continuo_catalog_live_contract_writes_total` | counter | `op` (`put`, `delete`, `index`), `outcome` (`ok`, `failed`) | `catalog` |
| `continuo_catalog_contracts_duration_seconds` | histogram | `step` (`ingest`, `live_rewrite`) | `catalog` |
| `continuo_releases_total` | counter | `outcome` (`promoted`, `rejected`), `reject_reason` (`none` or a reject reason) | `release-controller` |
| `continuo_release_stage_duration_seconds` | histogram | `stage` (`compiling`, `parsing`, `checking_tables`, `seed_building`, `validating`), `outcome` (`ok`, `failed`) | `release-controller` |
| `continuo_remediation_tries_total` | counter | `tenant`, `flow`, `type`, `result` (`passed`, `gate_failed`, `checks_failed`, `drafts_spent`, `declined`, `check_rejected`, `model_refused`) | `agent-remediation` |
| `continuo_remediation_drafts_total` | counter | `tenant`, `flow`, `type`, `result` (`passed`, `revised`, `spent`) | `agent-remediation` |
| `continuo_remediation_outcomes_total` | counter | `tenant`, `flow`, `type`, `outcome` (`fixed`, `handed_over`), `reason` | `agent-remediation` |
| `continuo_remediation_system_failures_total` | counter | `tenant`, `flow`, `reason` (`step_failures`, `remediation_failures`, `deadline`) | `agent-remediation` |
| `continuo_remediation_stage_seconds` | histogram | `tenant`, `flow`, `type`, `stage` (`context`, `propose`, `preflight`, `cross_cluster`, `gate`, `output`) | `agent-remediation` |
| `continuo_remediation_model_tokens_total` | counter | `tenant`, `flow`, `type`, `direction` (`in`, `out`) | `agent-remediation` |
| `continuo_remediation_model_answers_total` | counter | `tenant`, `flow`, `type`, `model`, `stop_reason` (`tool_use`, `end_turn`, `max_tokens`, `refusal`), `category` (`none` or the provider's refusal category, such as `cyber` or `bio`) | `agent-remediation` |
| `continuo_chat_model_answers_total` | counter | `model`, `stop_reason` (`tool_use`, `end_turn`, `max_tokens`, `refusal`), `category` (`none` or the provider's refusal category, such as `cyber` or `bio`) | `agent-chat` |
| `continuo_remediation_classified_total` | counter | `decision` (`emit`, `drop`), `reason` (`infra`, `parse`, `logic`, `test`, `unknown`) | `remediation` |
| `go_sql_*` (open, in-use, idle connections, wait count and duration, closed-by-limit counters) | gauge / counter | `db_name` | every component that keeps a Postgres database (not `catalog` or `egress-proxy`) |
| `go_*`, `process_*` | Go runtime and process collectors | none beyond `component` | every Go component |

Label meanings:

| Label | Meaning |
|---|---|
| `stream` | The versioned Redis stream name a consumer reads, as declared in `pkg/streams/contract.yaml`, without the `continuo:` key prefix. The series are read from the prefixed key, the only key a consumer reads. |
| `group` | The consumer group that reads the stream. |
| `result` | How one handler invocation ended: `ok` (handled), `permanent` (an error no retry can fix), `infrastructure` (Postgres, Redis or another dependency was unavailable, or, in catalog, the tenant's backup lease paused the write; the message stays pending and does not count against the delivery limit), or `transient` (a retryable error; the message is redelivered). |
| `kind` on consumer dead letters | Why a message was written to the dead-letter stream: `permanent` (the handler reported an unfixable error) or `transient_exhausted` (a retryable error persisted through the delivery limit). |
| `source` on dead-letter series | Where a stored dead letter came from: `consumer` (a stream consumer gave up on a message), `outbox` (an outbox relay gave up on a row) or `quarantine` (the stream's retention cap removed an entry a group had not finished). |
| `kind` on stored dead letters | The dead letter's failure kind: `permanent`, `transient_exhausted` or `trimmed` (the retention cap removed the entry before a group finished it). |
| `table` | The outbox table: `run_controller_outbox`, `execution_outbox`, `release_controller_outbox`, `remediation_outbox`, `agent_remediation_outbox`, `dead_letter_outbox`. |
| `kind` on outbox failures | `retry` when the row is rescheduled for another attempt; otherwise the dead-letter kind (`permanent` or `transient_exhausted`) of a row parked as failed. |
| `tenant`, `worker` on worker series | The tenant and the worker id the worker's certificate names. Every `execution-controller` instance reads these series from `worker_connections`, `worker_disconnects`, `worker_refusals` and `worker_offline_spells` at each scrape, so all instances export the same values, and a worker whose connection no instance holds shows as `0` on every one of them; aggregate them with `max by (tenant, worker)`. |
| `reason` on `continuo_worker_disconnects_total` | Why a connection of the worker ended, as the instance that held it saw it: `missed_heartbeats` (45 seconds without a message), `worker_closed`, `shutdown`, `connection_max_age`, `worker_removed`, `stopped_reading` (the worker left its messages unread), `replaced` (the worker connected again while this connection still held its lease, and this connection sent nothing more: it broke without the instance seeing it close) or `error`. Once the instance sent Leave, the Leave's reason (`shutdown` or `connection_max_age`). The older connection of a takeover, and a connection that ended before Welcome, count none. A removed worker exports no series. Every reason is exported, at 0 before its first disconnect. |
| `result` on `continuo_worker_connections_total` | How one connection of the worker went: `welcomed` (counted at Welcome), `refused` (`execution-controller` answered a refusal), `failed` (it could not be opened, or ended before Welcome) or `inspected` (a proxy opened the traffic, so the connection never opened). Every result is exported from the start. |
| `rule` on `continuo_worker_refusals_total` | The `worker_refusal` word of what the worker refused: each Run it created no Job for (`recipe_unsupported`, `run_fenced`, `start_by_passed`, `clock_off`, `not_ready`, `image_without_digest`, `image_not_allowed`, `deadline_over_cap`, `job_size_over_maximum`, `unknown_secret_role`, `folder_refused`, `stamp_refused`, `mask_missing`, `policy_refused`) and each input it refused because it does not match its stamp (`stamp_mismatch`, an optional input left out included). Every rule is exported from the start. |
| `kind` on `continuo_worker_node_telemetry_requests_total` | What a request the worker's telemetry port took carried: `metrics` (the main container's CPU time and memory) or `traces` (the moments of the node's runtime, and its queries). Both are exported from the start. |
| `reason` on `continuo_worker_node_telemetry_refusals_total` | Why the worker's telemetry port refused a request: `no_token`, `bad_token`, `unknown_key`, `other_issuer`, `other_audience`, `expired`, `not_yet_valid`, `no_live_pod`, `keys_unreadable`, `too_large` or `not_telemetry` ("Telemetry port" in `components/worker.md` says what each means). Every reason is exported from the start. |
| `reason` on `continuo_worker_node_telemetry_export_spans_dropped_total` | Why spans of node telemetry export never got to the tenant's address: `queue_full` (the worker's queue had no room for the attempt), `refused` (the receiver refused them), `gave_up` (it took them at no try in 5 minutes) or `stopping` (the worker stopped and could not send them in time). Every reason is exported from the start, while the export is off too. |
| `verb` on `continuo_worker_kubernetes_api_throttle_seconds` | The HTTP method of the request of the worker's Kubernetes client that waited at the client's rate limit, as client-go names it (`GET` for a read, a list, a watch or a log, `POST` for a creation or an access review, `PATCH` for a note on a Job, `DELETE` for a deletion). The request's address, which client-go hands the hook with every name and namespace replaced by `{name}` and `{namespace}`, is on no series. |
| `part` on `continuo_worker_file_folder_bytes` | The part of the worker's file folder the bytes lie in, one per top-level folder: `cache` (the copies of inputs that never change), `buffers` (the inputs it buffers to check their stamps), `outputs` (the outputs it holds until it hands them on), `logs` (the log backup of each log the worker follows, until the customer's bucket holds the log), `failed-logs` (the failed-log copies of the attempts whose exit record is not sealed), and `other` for any file outside them; every part is set at each measure, 0 for an empty one. The bytes are what the files take on the disk, their allocated blocks. |
| `tenant` on `continuo_tenant_*` | The tenant the worker's certificate names, whose worker moved the bytes or waited. Each `execution-controller` instance counts what passed through its own worker port. |
| `direction` on `continuo_tenant_file_bytes_total` | `fetch` for a file the tenant's worker took from `execution-controller` (an input its Jobs read), `deliver` for one it gave (an output, a failed-log copy, or a log it sent for a read). |
| `quota` on `continuo_tenant_quota_wait_seconds_total` | What the tenant's stream waited for: a free file stream (`file_streams`), or its file rate (`file_bytes`) or the rate its live output and live numbers share (`output_bytes`) (`service/quotas`). |
| `rule` on `continuo_worker_refused_attempts_total` | The `worker_refusal` word of each attempt the worker refused, as execution-controller stored its exit record: every word of `continuo_worker_refusals_total` but an optional input left out, each exported at 0 before its first. |
| `db_name` | The Postgres database the pool connects to (`POSTGRES_DB`, e.g. `continuo_run_controller`). |
| `decision` | Whether `egress-proxy` carried a request or tunnel (`allowed`) or refused it (`denied`). |
| `reason` on egress series | Why: `ok` (carried), `not_allowed` (host and port not on the allowlist), `private_address`, `metadata`, `resolve_failed`, `dial_failed`, `upstream_error`, `capacity` (all tunnel and forwarded-request slots in use), `bad_request`, `unsupported` (not `CONNECT` or an absolute-form `http://` request, or a protocol upgrade). The set is closed and every `decision` x `reason` pair is exported at 0 from startup. |
| `direction` | The way bytes flowed through `egress-proxy`: `up` (agent to destination) or `down` (destination to agent). |
| `command` on `continuo_command_requests_total` | The command that named a request id: `start_run`, `start_rerun`, `start_rebase`, `start_single_node_run` or `cancel_active_run`. |
| `outcome` on `continuo_command_requests_total` | How the call ended: `created` (it ran and stored its record), `replayed` (a repeat of a request id, answered from the record with nothing written), `conflict` (the id was reused with other parameters: `ALREADY_EXISTS`) or `no_run` (it acted on no run and stored nothing: a cancel of a schedule with no active run). |
| `outcome` on `continuo_cron_fires_total` | What a fire of a schedule's cron did with its slot: `started` (it started the slot's run), `skipped_active` (the schedule's previous run is still active, so the slot is consumed with no run), `skipped_maintenance` (maintenance mode is on, so the slot is consumed with no run), `empty_selection` (a `failed` run recorded with that `failure_reason`: the live release gives the schedule nothing to run, as for a schedule whose models are gone), `invalid_node_type` (a `failed` run recorded with that `failure_reason`: the schedule's selection holds a node of a type the `node_type` vocabulary does not declare), `missed` (an older slot the fire of the latest one left unfired, one per slot), or `failed` (the fire returned an error or did not end within its 30 seconds, rolled back and left its slot due for a later pass). |
| `state` on `continuo_schedules` | `scheduled` (a schedule with a cron that is not paused), `paused`, or `unparsable` (the stored cron or timezone no longer parses, paused or not). Each row is in one state, `unparsable` first. |
| `action` on `continuo_seed_reloads_total` | The operation the seed's task applied: `full_refresh` when it fully refreshed the seed (an operator's full refresh that overrides the seed's `+full_refresh: false` included, though its task runs the plain `seed` command), `load` otherwise. |
| `outcome` on `continuo_seed_reloads_total` | How a seed load that creates its table again (or that the planner refused) ended: `loaded` (it succeeded), `stopped` (a seed rule stopped it before it changed the table: its dependents check with `unowned_dependents` or `engine_mismatch`, or continuo-dbt: `seed_full_refresh_macro_conflict`, `seed_load_macro_conflict`, `seed_table_replace_unsupported` or `seed_load_refused`), `refused` (no command can apply it, so it never started a container: `seed_full_refresh_disabled`, `seed_full_refresh_undefined` or `full_refresh_undefined`) or `failed` (any other final failure, `seed_full_refresh_kept_table` included). Every `action` and `outcome` pair is exported at 0 from boot. |
| `reason` on `continuo_seed_reload_stops_total` | The failure reason a seed rule stopped a task of a seed reload with: `unowned_dependents`, `engine_mismatch`, `seed_full_refresh_disabled`, `seed_full_refresh_undefined`, `full_refresh_undefined`, `seed_full_refresh_macro_conflict`, `seed_load_macro_conflict`, `seed_table_replace_unsupported` or `seed_load_refused`. All nine are exported at 0 from boot. `seed_full_refresh_kept_table` is not a stop. |
| `state` on `continuo_views_missing` | `missing` (on a schema-bound warehouse, a seed's load or the run of a Python node that replaces its table dropped the view) or `stale` (on a late-binding one, the view stayed in place over the table created again). Both are exported, a state with no outage at 0. |
| `outcome` on `continuo_catalog_backups_total` | How a scheduled backup of one tenant ended: `success` (the backup was stored), `failure` (nothing was stored) or `skipped` (another backup or a restore held the tenant's lease). |
| `stage` on `continuo_topology_stage_duration_seconds` | A stage of a release's parse: `download`, `dbt_parse`, `python_parse`, `registry`, `resolve`, `candidate_upload` (a python node's validation spec), `code_bundle`, `contract_generation`, `contract_validation`, `canonical_hashing`, `ontology`, `contract_bundle`, `topology_artifact` or `publish`. `contract_generation` runs inside `dbt_parse` and `contract_validation` inside `python_parse` and `dbt_parse`, so a parse's time includes theirs: do not add them up (see `docs/arch/components/topology-controller.md`, "Stage timing"). `ontology` runs only for a release with the ontology switch on that carries an ontology: it adds up the reading of the file and the check of the stored contracts against it. Every stage is exported at 0 from startup, so the first observation of a stage in a pod's life is an increase over a series that already exists. |
| `outcome` on `continuo_topology_releases_total` | How a release's parse ended: `ok` (the topology artifact was written and `status=ok` published) or `failed` (`status=failed` published). |
| `failure_kind` on `continuo_topology_releases_total` | `none` for an `ok` release, otherwise the `parse_failure_kind` of the failed release: `invalid_sql`, `unqualified_reference`, `invalid_contract`, `invalid_artifact` or `internal`. Every `ok`/`none` and `failed`/kind pair is exported at 0 from startup. |
| `family` on `continuo_topology_release_nodes` and `continuo_topology_release_columns` | The runtime a node belongs to: `dbt` or `python`. Both families are always set. |
| `reason` on `continuo_topology_release_excluded_models` | Why the parse left a dbt node out of the topology without failing the release: `no_owner`, `local_stub`, or `installed_package` (a node of an installed dbt package that carries no tag). Each is exported at 0 from startup. A dbt model or snapshot of the release's own project with an owner and no tag is not left out: it is a dormant node, which `continuo_topology_release_dormant_nodes` counts. |
| `outcome` on `continuo_releases_total` | How a candidate release ended: `promoted` or `rejected`. |
| `reject_reason` on `continuo_releases_total` | `none` for a promoted candidate, otherwise the `reject_reason` vocabulary value the candidate was rejected with (`compile_failed`, `parse_rehearsal_failed`, `artifact_upload_failed`, `invalid_sql`, `unqualified_reference`, `invalid_contract`, `invalid_artifact`, `internal_error`, `duplicate_table`, `unbuildable_cross_project_upstream`, `nothing_to_validate`, `seed_build_failed`, `validation_failed`, `upgrade_interrupted`, `upstream_build_from_prod_failed`, `production_tables_not_checked`, `candidate_schema_not_created`, `recipe_refused`, `job_out_of_memory` or `job_size_over_maximum`; the contract's `vocabularies:` block declares them). Every `promoted`/`none` and `rejected`/reason pair is exported at 0 from startup; `nothing_to_validate`, which only a fix's release check ends with, and `upgrade_interrupted`, which the running component never writes, stay at 0. |
| `stage` on `continuo_release_stage_duration_seconds` | A leg of the release check, named by the status the check spends in it: `compiling`, `parsing`, `checking_tables` (the table check), `seed_building` or `validating`. |
| `outcome` on `continuo_release_stage_duration_seconds` | The leg's own result: `ok` when the leg's work succeeded, `failed` when it did not. It says nothing of what the release does afterwards. |
| `stage` on `continuo_topology_contract_failures_total` | Where a contract failure of a release that ended was met: `generate` (a part of a dbt manifest entry the contract generation cannot read, or a manifest node field of a shape the hashing cannot read), `validate` (an issue of a contract's checks, a dbt node's or a Python node's: for python strict YAML, the ODCS schema, continuo's rules, the node; or a column that a seed's CSV header and its contract do not both have), `normalise` (a table a contract's SQL or read queries name, or a read a dbt node declares, that it cannot list as `<schema>.<table>`, or a stored form the library refused) `hash` (a hash the library refused) or `ontology` (an error of the check of the contracts against the company ontology, or of the ontology file's own rule). |
| `reason` on `continuo_topology_contract_failures_total` | The `continuo-contracts` library's reason (`continuo_contracts.validate.REASONS`): `strict_yaml`, `odcs_schema`, `api_version`, `identity`, `file_name`, `project`, `missing_field`, `unknown_property`, `refused_property`, `refused_field`, `kind_rule`, `column_type`, `primary_key` or `value`, then two of continuo's own: `manifest_shape` (on `generate`: the library could not read a part of a dbt manifest entry, or a manifest node field has a shape the hashing cannot read) and `seed_header` (on `validate`: one column that a seed's CSV header and its declared columns do not both have), and, on the stage `ontology`, the name of the ontology rule that found the error (`continuo_contracts.ontology_check.RULES`): `ontology`, `contract`, `coverage`, `access`, `order`, `drift`, `quality` or `privacy`. Every stage with every reason is exported at 0 from startup, 5 stages by 24 reasons. |
| `result` on `continuo_topology_validation_cache_total` | How a contract check's ODCS schema part was answered: `hit` (from the validator's memory, kept across releases for up to 100,000 documents) or `miss` (the schema check ran). Both are exported at 0 from startup. |
| `op` on `continuo_catalog_live_contract_writes_total` | A write of a tenant's live contracts folder: `put` (a node's published file), `delete` (the file of a node no longer published) or `index` (`_index.json`, the interim index before a rewrite's puts and deletes and the final index after them). |
| `outcome` on `continuo_catalog_live_contract_writes_total` | `ok` or `failed`. Every `op`/`outcome` pair is exported at 0 from startup. |
| `step` on `continuo_catalog_contracts_duration_seconds` | A step of one promotion on catalog's contracts group: `ingest` (from the contract bundle's read to the commit of its contract versions) or `live_rewrite` (the rewrite of the live contracts folder). Buckets run from 50 ms to 5 min. |
| `tenant` on `continuo_remediation_*` | The tenant the remediation records: the tenant its heal trigger's envelope names, or `default` when it names none. |
| `flow` and `type` on `continuo_remediation_*` | The name of the flow file a remediation follows and of the type file that matched the cluster of the node counted. Both come only from the files `agent-remediation` loaded, so a label has as many values as the install has files. `type` is `none` for a node no type matched (a node the classifier marked unfixable, which no cluster worked, included) and a node settled in an earlier try keeps the type of the cluster that settled it. The cross-cluster, gate and output stages of `continuo_remediation_stage_seconds` belong to no cluster, so their `type` is empty. |
| `result` on `continuo_remediation_tries_total` | How a cluster ended in the try that worked it: `passed` (its release checks passed), `gate_failed` (a release check failed or never answered), `checks_failed` (a cross-cluster check or the gate refused the try's drafts at submit), `drafts_spent` (pre-flight refused every draft), `declined` (a step declined it or its draft made no edit), `check_rejected` (a person rejected the check approval of the try's drafts) or `model_refused` (the model provider refused the request of its prompt step). |
| `result` on `continuo_remediation_drafts_total` | How one pre-flight pass of a draft ended: `passed` (no check found anything), `revised` (one did and the model gets another draft) or `spent` (one did in the type's last draft). |
| `outcome` and `reason` on `continuo_remediation_outcomes_total` | How a failing node ended when its remediation did: `fixed` (a verified fix covers it, `reason` empty) or `handed_over` (left to a human, `reason` the `handover_reason` code it was handed over with). |
| `reason` on `continuo_remediation_system_failures_total` | Why the runner stopped a remediation: `step_failures` (a step failed five times in a row), `remediation_failures` (the remediation itself failed five times in a row before a step could run) or `deadline` (a drafting or checking try past its deadline). |
| `stage` on `continuo_remediation_stage_seconds` | The kind of step a committed step was: `context`, `propose` (the prompt step), `preflight`, `cross_cluster`, `gate` or `output`. |
| `direction` on `continuo_remediation_model_tokens_total` | `in` (tokens of the request) or `out` (tokens of the answer). |
| `model`, `stop_reason` and `category` on `continuo_remediation_model_answers_total` | The model that answered a call, as the provider names it; how its answer ended: `tool_use` (a call of the request's tool, the fix), `end_turn` (an answer that did not call the tool), `max_tokens` (an answer cut off at the token limit) or `refusal` (a Model refusal); and the refusal category the provider gave, such as `cyber` or `bio`, or `none` for every answer that is no refusal and for a refusal that names none. The OpenAI adapters report `tool_use` for every answer they parse. |
| `model`, `stop_reason` and `category` on `continuo_chat_model_answers_total` | The model that answered the chat, as the provider names it; how its answer ended: `tool_use` (an answer that calls a tool), `end_turn` (a complete answer), `max_tokens` (an answer cut off at its token limit, which the chat follows with a cut-off notice) or `refusal` (a Model refusal, which the chat answers with a notice); and the refusal category the provider gave, such as `cyber` or `bio`, or `none` for every answer that is no refusal and for a refusal that names none. The OpenAI adapters report `tool_use` or `end_turn` for every answer they parse. The series carries no `tenant` label: agent-chat has no notion of a tenant, and each install serves one, so its counts are per install. |
| `decision` and `reason` on `continuo_remediation_classified_total` | The classifier's decision for a failing node: `emit` (a change to the release's source can fix it) or `drop` (none can, so the trigger carries it marked unfixable), and the family of the rule that matched: `infra`, `parse`, `logic`, `test` or `unknown`. |
| `kind` on `continuo_catalog_backup_records` | `node` or `relationship`: the records of that kind in the last backup the pod stored. |

What each series measures:

- `continuo_consumer_handler_duration_seconds` observes the wall time of every handler invocation.
  Buckets run from 5 ms to 300 s, covering the per-handler deadline.
- `continuo_consumer_dead_letters_total` counts messages the consumer wrote to its dead-letter stream before acknowledging them.
- `continuo_consumer_infra_pauses_total` counts the pauses a consumer takes after an infrastructure error, before it reads again.
- `continuo_consumer_lag` is the number of stream entries not yet delivered to the group; `continuo_consumer_pending` is the number delivered and not yet acknowledged.
  Together they separate "the consumer is behind" from "the consumer is stuck on messages it cannot finish".
- `continuo_dead_letters_total` counts dead letters `dead-letter-controller` stored, once per dead letter: an entry it receives again (the same source message and group) is not counted twice.
  `continuo_dead_letters_redriven_total` counts dead letters moved to `redriven` by a `RedriveDeadLetters` call; a call for a dead letter that is already redriven changes nothing and is not counted.
  `continuo_dead_letters_expired_total` counts dead letters the hourly expirer deleted after their original message passed the 30-day replay horizon.
- `continuo_dead_letter_backlog` is the number of open dead letters per source, stream and kind, and `continuo_dead_letter_oldest_open_age_seconds` is the age of the oldest open dead letter per source; both are read from `continuo_dead_letter` when `/metrics` is scraped, and a source with no open dead letters reports no series.
- `continuo_egress_requests_total` counts every request or tunnel `egress-proxy` decides, once: a refusal counts as `denied` with its reason, a carried request or tunnel as `allowed` with `ok` (a reply that is cut mid-stream still counts `allowed`).
  A request abandoned because its client left or the proxy is shutting down counts nothing.
  `continuo_egress_bytes_total` adds the bytes relayed per direction, and `continuo_egress_active_tunnels` is the number of `CONNECT` tunnels open now (forwarded plain-HTTP requests use the same slots but are not in this gauge).
  No series carries the destination host: refused hosts are unbounded, and the `egress denied` log line names them.
- The stream trim loop's series (see `docs/arch/streams.md`, "Stream trimming"): `continuo_stream_trimmed_entries_total` counts the entries the loop removed from a stream, and `continuo_stream_quarantined_total` counts the entries it newly stored as `trimmed` dead letters before the retention cap removed them, per stream and consumer group (an entry already stored by an earlier run is not counted again); each newly stored entry is also counted in `continuo_dead_letters_total` with `source=quarantine` and `kind=trimmed`.
  `continuo_stream_length` is the number of entries each contract stream holds, and `continuo_redis_used_memory_bytes` and `continuo_redis_maxmemory_bytes` are Redis's `used_memory` and `maxmemory` (0 means no limit); all three are read from Redis when `/metrics` is scraped.
  `continuo_stream_trim_last_success_timestamp_seconds` is the Unix time of the last trim run that finished without an error; it is 0 until a run succeeds, and a value that stops advancing means the loop is failing, lock-starved or disabled (`STREAM_TRIM_ENABLED=false`).
- `continuo_outbox_published_total` counts rows published to Redis; `continuo_outbox_publish_failures_total` counts failed publish attempts by outcome.
- `continuo_outbox_backlog` is the number of rows still `pending` or `scheduled`; `continuo_outbox_oldest_open_age_seconds` is the age of the oldest of them; `continuo_outbox_dead_letters` is the number of rows parked as `failed`.
- `continuo_runs_stalled_total` counts the runs `run-controller`'s attempt reconcile ended by its stall rule: an active run with no work in flight and no progress for 5 minutes.
  A task dispatched, queued, running or stopping is work in flight, and so is a pending task that waits for a node lease whose holder is one of those or that is queued behind an older waiter of a running run for its node.
  The rule runs after a lease waker pass, which grants a freed node to its waiter first, and grants, under the run's lock, each free node a waiting task of the run is next in line for before it ends the run: a run granted a task is not stalled.
  A grant that keeps failing ends its run once the run has made no progress for 10 minutes.
  Every legitimate wait of a run has a clock of its own, so only a defect in `run-controller` leaves a run so, and any increase calls for a look; each such run is also logged at ERROR, and carries `failure_reason` `stalled` — except a `cancelling` run, which the rule ends `cancelled` with no failure reason.
  The counter and the log line are emitted once the transaction that failed the run has committed, so a run whose commit fails counts nothing.
  The counter is held in the process, so each `run-controller` replica counts the runs it failed.
- `continuo_runs_cancelling` is the number of runs that are `cancelling` — cancelled, with attempts execution-controller has not yet reported stopped — and `continuo_runs_cancelling_overdue` the number of those whose cancel is more than 15 minutes old.
  `run-controller`'s attempt reconcile reads both from `runs`, against the pass's time on its own clock, on every 60-second pass, across every tenant.
  A run stays overdue while an attempt of it has not answered its stop — for instance one whose worker stays offline, or whose pod does not stop in the worker's cluster; each re-send of such a run's cancel is logged at ERROR with the attempts it waits for.
- `continuo_run_cancel_seconds` observes, for each run a report ends `cancelled`, the time from the run's cancel (`cancelled_at`) to that report, once the transaction that ended the run has committed.
  Buckets run from 1 s to 1 h.
  A run a cancel ends at once, with nothing in flight, or that the stall rule ends, is not observed.
- `continuo_node_lease_waiters` is the number of tasks waiting for the write lease on their node, whatever their run's status: a ready task whose node another run's task holds, or an older task waits for.
  `run-controller`'s lease waker sets it at the end of every pass (at startup, on each lease release, every 60 seconds and before each stall scan).
- `continuo_node_lease_wait_seconds` observes, for each task granted its node's lease, by the lease waker or by the attempt reconcile's stall check, how long the task waited (from `lease_wait_since` to the grant, both on `run-controller`'s clock), once the grant's transaction has committed.
  Buckets run from 1 s to 4 h.
- `continuo_node_leases_repaired_total` counts the node leases the lease waker deleted because the task that held one had ended without releasing it.
  A task releases its lease in the transaction that ends it, so only a defect in `run-controller` leaves one, and any increase calls for a look; each deletion is also logged at ERROR with the node, task, run and the status the task ended in.
  The counter is held in the process.
- `continuo_command_requests_total` counts the calls of the commands that name a request id (see `docs/arch/components/run-controller.md`, "Idempotent commands"), once per call, by command and outcome.
  A call that returns another error, a refusal or `ABORTED` (a claim lost to concurrent repeats that kept rolling back) included, is not counted.
  The counter is held in the process, so it restarts from zero with the pod.
- `continuo_cron_fires_total` counts the fires of `run-controller`'s cron loop by outcome.
  A fire that committed counts its outcome once the transaction has committed: one outcome for the slot it fired, except a slot that already had its run, which counts none and is logged.
  A fire that failed or ran out of its 30 seconds rolled back and counts `failed`, once in each pass that tries it, since its slot stays due for the next pass; a fire the loop's shutdown ended counts nothing, and so does one that met a run another caller started at that moment (its slot fires on a later pass).
  A row whose stored cron does not parse is left out of the pass, logged by the repository, counted by `continuo_schedules{state="unparsable"}`, and counts no fire.
  A schedule whose fire failed is not tried again until its backoff (one minute from the end of the failed fire, doubled by each failure up to fifteen) has passed, so `failed` rises by at most a few a hour for it.
  A steady rise of `failed` means a schedule no pass can fire; the loop logs the failed fires of a pass at ERROR, each with its schedule, tenant and error.
  The same fire adds the number of older slots it left unfired to `missed` in one step, at most 1000 per fire: a schedule that missed more (a per-minute cron after a long outage) adds 1000, a lower bound.
  A rise of `empty_selection` points at a schedule that has a cron and no model in the live release (its `model_count` is 0 in `ListSchedules`), and each such fire is logged at WARN with its `run_id` and `failure_reason`.
  The counter is held in the process, so each `run-controller` replica counts the fires it made.
- `continuo_schedules` is the number of `schedules` rows of every tenant by state: `scheduled`, `paused` and `unparsable`, each row in one.
  `unparsable` counts a row whose stored cron or timezone no longer parses (a zone the timezone database dropped, or a row written by hand), paused or not; it never fires until an operator saves a new cron over it or removes it, so a value above 0 deserves an alert.
  The cron loop sets the gauge at the end of every pass.
  A schedule with no cron has no row and is in none.
- The seed reload series are registered by `run-controller` (see `docs/arch/components/run-controller.md`, "Seed reloads").
  `continuo_seed_reloads_total` counts each seed load that ended, once the transaction that recorded its end committed: a task that carries a dependents check (a load that creates the seed's table again) when its report ends it, succeeded or failed for good, and a seed task the planner refused when the run that refused it commits.
  A seed load that drops nothing carries no dependents check and is not counted.
  `continuo_seed_reload_stops_total` counts the seed loads, and the rebuilds of a view after a seed's load or a Python node's run, that one of the six seed rules ended before they changed the warehouse, at the same moments.
  `continuo_view_outage_seconds` observes, once the transaction commits, the seconds from the success of a seed's load, or of the run of a Python node that replaces its table, to the next success of a task of a view it dropped or left stale (buckets 5, 15, 30, 60, 120, 300, 600, 1800, 3600, 7200, 21600 and 86400 s).
  `continuo_views_missing` is the number of open `view_outages` rows of every tenant by state, read at each scrape with a 2-second budget; a failed read exports no sample of it and logs at WARN.
  Each run of a Python node that replaces its table opens the outages of the views below it for as long as their rebuilds take, so an alert on the series fires on a value that lasts, not on one that is above 0.
- `continuo_tenant_file_bytes_total` and `continuo_tenant_output_bytes_total` (live output and live numbers) count the bytes each tenant's quota let through the worker port, as each piece passes it (`quotas.Limiter`; an archive member's bytes once the quota lets them move, before they arrive, so a delivery that breaks within a member counts bytes that never arrived), and `continuo_tenant_quota_wait_seconds_total` the time the quota held one of the tenant's streams back, as long as it lasted, once the wait ends, a wait its call's end cut short included.
- `continuo_attempts_stopped_total` counts the attempts execution-controller reported `stopped` because their run was cancelled: by the fence, a fenced dispatch or the launch for an attempt that never got a Job (a withdrawn Run of the worker included), by the worker's exit record of an attempt its stop ended, and by the offline stops settler for an attempt of a worker that stayed offline until no pod of it could run.
  Each is counted once the transaction that wrote its report has committed.
- The nine `continuo_topology_*` series are registered by `topology-controller` (see `docs/arch/components/topology-controller.md`, "Metrics") and move once a release's parse has ended, published or failed, never for a handler that raised.
  `continuo_topology_stage_duration_seconds` observes each stage's seconds summed over its runs, once per release, for every stage that ran (a stage that did not run observes nothing, and every stage is exported at 0 from startup); buckets run from 5 ms to 30 min.
  `continuo_topology_releases_total` counts the releases that ended, by outcome and failure kind.
  The five gauges describe the last release that ended, a failed one included, and each is set afresh: a family or an exclusion reason the last release lacked reads 0 instead of keeping the value of the release before it.
  `continuo_topology_release_nodes` and `continuo_topology_release_columns` count the nodes the parses returned and the columns they declare, per family; `continuo_topology_release_excluded_models` counts the nodes the parses left out, per reason; `continuo_topology_release_dormant_nodes` counts the dormant nodes the release holds (nodes a release builds that belong to no schedule), over all its projects, and reads 0 from startup; `continuo_topology_release_peak_rss_bytes` is the largest resident set read at a stage boundary, a lower bound of the process's true peak.
  `continuo_topology_contract_failures_total` and `continuo_topology_validation_cache_total` add each ended release's contract failures and validation cache answers, so a release with none adds nothing.
  The three `continuo_consumer_*` series that `topology-controller` emits have the names, labels, help text and buckets of the Go consumers', and it emits no lag or pending series.
  No topology series carries a node id.
- `continuo_releases_total` and `continuo_release_stage_duration_seconds` are registered by `release-controller` (see `docs/arch/components/release-controller.md`, "Metrics") and move after the transaction that made the transition has committed.
  The stage durations come from the check's own recorded transitions (the time from its transition into a stage to the next transition) and cover every release check, a candidate release's or a fix's; a check that validates no node adds no `validating` sample; buckets run from 100 ms to 2 h.
  A stage's `outcome` is its leg's own result, so a parse that succeeded on a release that is later rejected for a duplicate table counts `ok`, and the rejection counts in `continuo_releases_total`.
  `continuo_releases_total` counts candidates only, once each, when they are promoted or rejected: a fix's release check is never counted there.
  Both series are held in the process, so they restart from zero with the pod.
- The seven `continuo_remediation_*` series of `agent-remediation` count what the remediation runner does (see `docs/arch/components/agent-remediation.md`, "Metrics" under "Remediations of committed steps").
  A series exists once its first sample is counted.
  Each sample is counted after the transaction that stores it has committed, so a step that rolls back and runs again counts once, except the tokens and the answers: `continuo_remediation_model_tokens_total` and `continuo_remediation_model_answers_total` count each model call that was not a cache answer when it returns, since a call whose commit failed afterwards was still paid for.
  `continuo_remediation_tries_total` counts each cluster a try worked, once, when the try ends.
  `continuo_remediation_drafts_total` counts each pre-flight pass.
  `continuo_remediation_outcomes_total` counts each failing node once, when its remediation ends, so a remediation stopped and later resumed counts its nodes once, at its real end.
  `continuo_remediation_system_failures_total` counts each stop, and again if a resumed remediation stops again.
  `continuo_remediation_stage_seconds` times each committed step (a `gate` stage lasts from the submission of a try's drafts to the verdict of its release checks).
- `continuo_remediation_classified_total` is registered by `remediation` (see `docs/arch/components/remediation.md`, "Metrics endpoint") and counts each failing node of a rejected release once, when its decision is recorded: a node already recorded for its release and round counts nothing when its rejection is delivered again.
- The three contract series of catalog are registered at startup, whatever the install enables, every label pair at 0 (see `docs/arch/components/catalog.md`, "On `release.promoted:v1` (contracts)").
  `continuo_catalog_contract_versions_written_total` counts the stored contracts the contracts group created, once their transaction committed (a redelivery that finds them stored adds nothing).
  `continuo_catalog_live_contract_writes_total` counts every write of a live contracts folder, so `outcome="failed"` rising says a folder is behind its promotions; the message is redelivered until the write succeeds.
  `continuo_catalog_contracts_duration_seconds` observes each promotion's `ingest` and `live_rewrite` steps.
- The five `continuo_catalog_backup*` series are registered by catalog only while `CATALOG_BACKUP_ENABLED` is true (see `docs/arch/components/catalog.md`, "Backup: the scheduled backup and the restore").
  `continuo_catalog_backups_total` counts the backups of one tenant this pod's scheduler ran, by outcome; the three outcome series exist at 0 from registration.
  `continuo_catalog_backup_duration_seconds` observes, for each stored backup, how long it held the tenant's backup lease, which is how long the tenant's catalog writes waited; buckets run from 1 s to 2 h.
  `continuo_catalog_backup_bytes` and `continuo_catalog_backup_records{kind}` are the size and record counts of the last backup this pod stored.
  A backup run by hand with `catalog-backup` is a separate process and moves none of these four.
  `continuo_catalog_backup_last_success_timestamp_seconds` is the Unix time of the newest stored backup of the tenant whose newest backup is the oldest (0 for a tenant with none): it is read from the bucket when Prometheus scrapes, at most once a minute and bounded at 5 s, so it counts every stored backup, a hand-run one included, and holds its value across a restart.
  A read that fails is logged at Warn and keeps the last value; with no tenant, or before the first read succeeds, it has no sample, so an alert on its age pairs it with `absent()`.

## Read at scrape time

Consumer lag and pending counts, and the outbox backlog gauges, are read inside each scrape rather than sampled in the background.
A custom collector issues `XINFO GROUPS` once per watched stream and one backlog query per outbox table when `/metrics` is requested.
A process nobody scrapes therefore performs no metrics I/O.

- **Scrape timeout.**
  The Redis reads and the Postgres reads of one scrape are each bounded by a 2-second timeout: the consumer collector's `XINFO GROUPS` calls share one 2-second context and the outbox collector's backlog queries share another.
- **Partial results.**
  A stream Redis cannot answer for, or an outbox table Postgres cannot answer for, is skipped; the scrape still succeeds and returns every other series.
  Redis reports lag as unknown after some stream trims, and the lag gauge for that group is then omitted while its pending gauge is kept.
- **Watched groups.**
  Only the groups a component watches are reported, even when the stream has other groups.
  A component watches the groups its own consumers read; `dead-letter-controller` watches every consumer group the contract declares, so `continuo_consumer_lag` and `continuo_consumer_pending` exist for every contract group whichever component runs it, and a group `streams-init` has not created reports no series.
- **Counters and histograms** are updated in process by the consumer and outbox processor through their observer ports (`pkg/redis.Observer`, implemented by `pkg/metrics`, and `pkg/outbox.Observer`, implemented by `outbox.Metrics`), which default to no-ops when none is attached.
- **In `topology-controller`**, the consumer reports through `ConsumerObserver` (`adapters/redis/consumer.py`) and the release handler through `ReleaseObserverPort` (`service/ports.py`), both implemented by `TopologyMetrics` and both defaulting to no-ops.
  Nothing is read at scrape time: a scrape renders the values the observers have set.

`agent-chat` runs no stream consumer groups and no outbox, so besides `go_sql_*`, `go_*` and `process_*` it exposes only `continuo_chat_model_answers_total`, which counts each model answer of the chat when it ends, through the `ports.ChatMetrics` port its session calls and the Prometheus adapter `adapters/metrics`.
A series exists once its first answer is counted.
`catalog` keeps no Postgres and no outbox, so it exposes the consumer series, its backup series and `go_*` and `process_*`, and no `go_sql_*`.

`run-controller`'s `continuo_views_missing` is read inside a scrape too: one count of `view_outages` by state, bounded by its own 2-second timeout; a failed read leaves the series out of that scrape.

The last-success gauge of catalog's backup reads the bucket inside a scrape too, at most once a minute (the value is cached between reads) and bounded at 5 s; a failed read keeps the last value.

## Chart and deployment

| Key | Default | Effect |
|---|---|---|
| `metrics.port` | `9464` | Published to every Go component and to `topology-controller` as `METRICS_PORT` on the shared ConfigMap, declared as the container port named `metrics`, and used in the annotations and the NetworkPolicy. Rendering fails when it equals any component's `httpPort` or `grpcPort`. |
| `metrics.podAnnotations` | `true` | Adds `prometheus.io/scrape: "true"`, `prometheus.io/port` and `prometheus.io/path: /metrics` to the pods of those components, for scrapers that discover pods by annotation. |
| `metrics.scrapeNamespaceSelector` | `{}` | A namespace label selector. When set (and `networkPolicy.enabled` is on) the chart renders the `<release>-allow-metrics-scrape` NetworkPolicy. |

The default-deny ingress policy of the release (`networkPolicy.enabled`) otherwise blocks scrapers.
The scrape policy selects the pods of those components by name, admits only the namespaces `metrics.scrapeNamespaceSelector` matches, and opens only the metrics port, so a scraper gets no route to a component's HTTP or gRPC ports.
With the selector empty no rule is added and no scraper can reach the port.

The chart's list of components that carry the port and annotations (`continuo.metrics.components` in `_helpers.tpl`) holds the nine Go components and `topology-controller`.
`assert-metrics.py` pins it to the components whose source serves metrics, so the two cannot drift apart: a directory holding `main.go` with a non-test `.go` file that imports `pkg/metrics`, or a directory holding `main.py` with a non-test `.py` file that imports `prometheus_client`.
For Python the scan skips any path part that starts with a dot, the `tests` and `bench` directories and `test_*.py` files.
The lint fails on a serving component the list lacks and on a listed component that serves nothing.
`scripts/install-test/test-assert-metrics.py` exercises the discovery, and `lint.sh` runs it before the guard.

`deploy/OBSERVABILITY.md` is the operator's guide to these series, the labels on continuo's Jobs and example alert rules.
`assert-metrics.py` also pins its metric table to the `continuo_*` metrics the source registers, in both directions: the `Name:` and `NewDesc(` literals of the Go source, and the literal first argument of the Python source's `Counter`, `Gauge`, `Histogram` and `Summary` calls.
A series that more than one component registers, such as the three `continuo_consumer_*` series `topology-controller` shares with the Go components, has one row.

`docker-compose.yml` sets `METRICS_PORT=9464` on each of the nine Go components and on `topology-controller`.
The e2e test `TestMetrics_ComponentsServePrometheusMetrics` scrapes `/metrics` on every component the e2e stack runs in compose and asserts the series each exposes are present: the consumer, outbox and `go_sql_*` series on every component that keeps an outbox, the consumer series and `continuo_catalog_backups_total` on catalog, `continuo_releases_total{` on release-controller (its release counters are exported at 0 from startup), `go_sql_*` on agent-chat, the tunnel gauge on egress-proxy and, on `topology-controller`, the `# TYPE` line of `continuo_topology_stage_duration_seconds` (present before any release) and `continuo_topology_releases_total{` (its release pairs are exported at 0 from boot).
The chart lint covers every component's metrics port, `execution-controller`'s included.
