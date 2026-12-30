# Observability

continuo ships no monitoring stack, dashboards or alert rules. It exposes metrics, labels on its Jobs and logs, so you can use the tools you already run.

| What | Where it comes from | What you do |
|---|---|---|
| Component metrics | `/metrics` on every Go component and on topology-controller | Point your scraper at it and allow it through the NetworkPolicy |
| Failed Jobs, with their table | Labels on each Kubernetes Job | Export the labels through kube-state-metrics or your agent's equivalent |
| Alerts | Your monitoring tool | Write your own, or start from the [example rules](#example-alert-rules) |
| Logs | Pod output, and the bucket for attempt logs. The Go components and topology-controller log one JSON object per line | Collect pod output with your log agent |

continuo emits no traces.

## Component metrics

Every Go component and topology-controller serve Prometheus metrics at `/metrics` on `metrics.port` (default 9464), on a listener of its own. `ui` doesn't serve metrics.

| Value | Default | Effect |
|---|---|---|
| `metrics.port` | `9464` | The port the components serve metrics on |
| `metrics.podAnnotations` | `true` | Adds `prometheus.io/scrape`, `prometheus.io/port` and `prometheus.io/path` to those pods, for scrapers that find pods by annotation |
| `metrics.scrapeNamespaceSelector` | `{}` | The namespaces allowed to reach the port |

**With `networkPolicy.enabled`, no scraper can reach the port until you set `metrics.scrapeNamespaceSelector`:**

```yaml
metrics:
  scrapeNamespaceSelector:
    matchLabels:
      kubernetes.io/metadata.name: monitoring
```

With the Prometheus Operator, this PodMonitor scrapes the components. Replace `<release>` and `<namespace>` with your own, and make sure your Prometheus selects it:

```yaml
apiVersion: monitoring.coreos.com/v1
kind: PodMonitor
metadata:
  name: continuo
spec:
  selector:
    matchLabels:
      app.kubernetes.io/instance: <release>
  namespaceSelector:
    matchNames: [<namespace>]
  podMetricsEndpoints:
    - port: metrics
      path: /metrics
```

### Metrics

Every series also carries a `component` label.

| Metric | Type | Labels | Served by |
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
| `continuo_worker_connected` | gauge | `tenant`, `worker` | `execution-controller` |
| `continuo_worker_disconnects_total` | counter | `tenant`, `worker`, `reason` (`missed_heartbeats`, `worker_closed`, `shutdown`, `connection_max_age`, `worker_removed`, `stopped_reading`, `replaced`, `error`) | `execution-controller` |
| `continuo_worker_offline_seconds` | histogram | `tenant`, `worker` | `execution-controller` |
| `continuo_worker_lease_age_seconds` | gauge | `tenant`, `worker` | `execution-controller` |
| `continuo_worker_takeovers_total` | counter | `tenant`, `worker` | `execution-controller` |
| `continuo_worker_clock_offset_seconds` | gauge | `tenant`, `worker` | `execution-controller` |
| `continuo_worker_refused_attempts_total` | counter | `tenant`, `worker`, `rule` (every `worker_refusal` word) | `execution-controller` |
| `continuo_worker_ready` | gauge | `tenant`, `worker` | `execution-controller` |
| `continuo_worker_check` | gauge | `tenant`, `worker`, `check` (`pause`, `kubernetes_permissions`, `images`, `warehouse`, `quota`, `network_policy`, `log_bucket`, `file_folder`, `policy_file`, `max_job_size`, `clock`, `node_telemetry`) | `execution-controller` |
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
| `continuo_worker_local_clock_offset_seconds` | gauge | none beyond `component` | `worker` |
| `continuo_worker_kubernetes_api_throttle_seconds` | histogram | `verb` (the request's HTTP method) | `worker` |
| `continuo_worker_file_folder_bytes` | gauge | `part` (`cache`, `buffers`, `outputs`, `logs`, `failed-logs`, `other`) | `worker` |
| `continuo_worker_file_folder_limit_bytes` | gauge | none beyond `component` | `worker` |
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
| `continuo_catalog_contract_versions_written_total` | counter | none beyond `component` | `catalog` |
| `continuo_catalog_live_contract_writes_total` | counter | `op` (`put`, `delete`, `index`), `outcome` (`ok`, `failed`) | `catalog` |
| `continuo_catalog_contracts_duration_seconds` | histogram | `step` (`ingest`, `live_rewrite`) | `catalog` |
| `continuo_topology_stage_duration_seconds` | histogram | `stage` | `topology-controller` |
| `continuo_topology_releases_total` | counter | `outcome`, `failure_kind` | `topology-controller` |
| `continuo_topology_release_nodes` | gauge | `family` | `topology-controller` |
| `continuo_topology_release_columns` | gauge | `family` | `topology-controller` |
| `continuo_topology_release_excluded_models` | gauge | `reason` (`no_owner`, `local_stub`, `installed_package`) | `topology-controller` |
| `continuo_topology_release_dormant_nodes` | gauge | none beyond `component` | `topology-controller` |
| `continuo_topology_release_peak_rss_bytes` | gauge | none beyond `component` | `topology-controller` |
| `continuo_topology_contract_failures_total` | counter | `stage` (`generate`, `validate`, `normalise`, `hash`, `ontology`), `reason` (a `continuo-contracts` validation reason, `manifest_shape` or `seed_header`, or, on the stage `ontology`, the name of an ontology rule) | `topology-controller` |
| `continuo_topology_validation_cache_total` | counter | `result` (`hit`, `miss`) | `topology-controller` |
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

`continuo_topology_stage_duration_seconds` times each stage of a release's parse, `stage` being one of `download`, `dbt_parse`, `python_parse`, `registry`, `resolve`, `candidate_upload`, `code_bundle`, `contract_generation`, `contract_validation`, `canonical_hashing`, `ontology`, `contract_bundle`, `topology_artifact` and `publish`. `contract_generation` runs inside `dbt_parse`, because a dbt node's contract is generated from its manifest entry while the manifest is parsed. `contract_validation` runs inside `python_parse` and `dbt_parse`, because a contract is checked while its bundle or manifest is parsed. So the time of a parse includes the `contract_generation` and `contract_validation` time of the same parse: do not add them up. `canonical_hashing` stores and hashes every contract, and fills it in from the ontology when the ontology switch is on. `ontology` times the reading of the release's ontology file and the check of every stored contract against it, and runs only for a release with the switch on that carries an ontology. `contract_bundle` writes the release's contract bundle. The contract stages (`contract_generation`, `contract_validation`, `canonical_hashing`, `ontology` and `contract_bundle`) add up to the `contracts_ms` the release page shows. `continuo_topology_contract_failures_total` counts each part of a dbt manifest the contract generation cannot read (`generate`, reason `manifest_shape`), each issue of an invalid contract (`validate`), each column that a seed's CSV header and its declared columns do not both have (`validate`, reason `seed_header`), each table a contract cannot list as `<schema>.<table>` (`normalise`), each contract the library refused after its checks (`normalise`, `hash`) and each error the ontology check found, under the stage `ontology` with the rule that found it as the reason (`ontology` for the ontology file's own rule, then `contract`, `coverage`, `access`, `order`, `drift`, `quality` and `privacy`). `continuo_topology_validation_cache_total` counts the schema-check cache's lookups.

`continuo_tenant_*` describe what each tenant's worker moves through one execution-controller instance's worker port and how long its quota (`execution.tenantQuotas`) held it back: each instance exports its own, so sum them across instances. `continuo_tenant_file_bytes_total` counts the bytes of files a tenant's worker fetched (`fetch`: parse caches, overlays, compiled SQL and the other inputs its Jobs read) or delivered (`deliver`: outputs, failed-log copies and the logs it sends for a read), and `continuo_tenant_output_bytes_total` the bytes of its containers' live output and of its attempts' live numbers. `continuo_tenant_quota_wait_seconds_total` counts the seconds a tenant's streams waited for its quota: for a free file stream (`file_streams`), or for its file rate (`file_bytes`) or the rate of its live output and live numbers (`output_bytes`). A tenant whose wait grows steadily runs at its quota; raise its own quota under `execution.tenantQuotas.tenants` when its plan allows more.

`continuo_worker_*` with the labels `tenant` and `worker` describe each worker's connection to execution-controller. Every execution-controller instance reads them from its database at each scrape, so all instances export the same values, and a worker whose connection no instance holds shows as `0` on every one of them. Aggregate them with `max by (tenant, worker)`, as the example rules do. `continuo_worker_connected` is `1` while a connection holds the worker's lease and the lease is still valid. `continuo_worker_disconnects_total` counts each connection that ended, by why: `missed_heartbeats` (no message for 45 seconds), `worker_closed`, `shutdown` (the instance shut down, or asked the worker to leave for it), `connection_max_age` (the instance asked the worker to leave after about 2 hours, which is normal), `worker_removed`, `stopped_reading` (the worker left messages unread), `replaced` (the worker connected again while this connection still held its lease: the connection broke without execution-controller seeing it close) or `error`. The older connection of a takeover, and a connection that ends before Welcome, are not counted. A removed worker exports no series, so it raises no alert. After an execution-controller instance stops without closing its connections, a worker shows as connected until its lease runs out, at most 45 seconds, so WorkerOffline can fire up to 45 seconds later than 2 minutes after the connection died, and that offline spell is measured from when the lease ran out. `continuo_worker_offline_seconds` records how long each spell without a working connection lasted, when the worker connects again. `continuo_worker_lease_age_seconds` is the time since the worker's lease was last renewed: it stays under 15 seconds while the worker is connected and grows while it is not. `continuo_worker_takeovers_total` counts connections that kept sending messages after a newer connection took the worker's lease, which means two processes hold the worker's key. `continuo_worker_clock_offset_seconds` is the worker's clock minus the database's clock, as the worker last reported it, and is absent until it reports one. `continuo_worker_refused_attempts_total` counts the attempts the worker refused (an exit record whose ending is `refused`), by the `worker_refusal` word of the rule (every word exported, at `0` before its first refusal), counted once when execution-controller stores the refused exit record: a recipe that breaks one of the worker's rules (`recipe_unsupported`, `image_without_digest`, `image_not_allowed`, `deadline_over_cap`, `job_size_over_maximum`, `unknown_secret_role`, `folder_refused`, `stamp_refused`, `mask_missing`, `policy_refused`, `stamp_mismatch`), and the refusals that follow the worker's state, not the recipe (`run_fenced`, `start_by_passed`, `clock_off`, `not_ready`), which the WorkerRefusal alert leaves out. `not_ready` counts every Run the worker refused while one of its checks kept it from work. `continuo_worker_ready` is `1` while the worker last reported itself ready: every one of its start-up checks (`kubernetes_permissions`, `images`, `warehouse`, `quota` and `network_policy`, unless its settings switch that one off) has passed at once since it started, its customer has not paused it (`pause`), and its customer's bucket, its file folder, its policy file, its maximum Job size and its clock pass. `continuo_worker_check` is the last result of each check the worker reported, `1` when it passed and `0` when it failed or has not run, and a check the worker's settings switch off has no series; the worker page in the ui shows each check's problem, and its button runs the checks again. A start-up check that fails after the worker was ready sets its `continuo_worker_check` to `0` while `continuo_worker_ready` stays `1`: the worker keeps taking work, and a Job that meets the same problem fails on its own. Both describe the worker's last report on its current or last connection, so the example rules join them with `continuo_worker_connected`, leaving an offline worker to WorkerOffline. The worker's own `continuo_worker_refusals_total` counts the same refusals on its side, and an optional input it left out besides.

The `worker` component serves its own series, for the company that runs the worker. `continuo_worker_connection_open` is `1` while it holds a connection execution-controller welcomed. `continuo_worker_connections_total` counts its connections by result: `welcomed`, `refused` (execution-controller answered a refusal, which the worker's log names), `failed` (not opened, or ended before Welcome) or `inspected` (a proxy opened the traffic, so the connection never opened; the worker's log and its `/status` name the proxy, and execution-controller sees nothing). `continuo_worker_intents_taken_total` counts the intents it took. `continuo_worker_refusals_total` counts what it refused, by the rule: each Run it created no Job for (its rules include `folder_refused`, `stamp_refused`, a recipe that asks it to stamp a file a container without a Secret writes, `mask_missing`, a recipe in which a container with a Secret does not run under continuo's `mask`, and `policy_refused`, a recipe the customer's policy file refuses; and `not_ready`, every Run it refused while one of its checks kept it from work), and each input it refused because it does not match the stamp the worker made of it (`stamp_mismatch`; an optional parse cache it left out counts too, so a count after the worker registered again, until the next compile stamps new ones, is expected, while one at any other time means a file changed in storage). `continuo_worker_node_telemetry_requests_total` counts the requests with node telemetry its telemetry port took from the pods of its Jobs, by `kind`, and `continuo_worker_node_telemetry_refusals_total` the ones it refused, by `reason`: `keys_unreadable` means that the worker cannot read the keys its cluster signs pod tokens with, and any other that a request came without the pod token of a live pod of its Jobs, came after the attempt's exit record was sealed, or held no node telemetry. A Job runs and ends the same when its node telemetry is refused. `continuo_worker_node_telemetry_export_spans_sent_total` counts the spans your receiver took from node telemetry export ([node-telemetry-export.md](../docs/node-telemetry-export.md)), and `continuo_worker_node_telemetry_export_spans_dropped_total` the ones it never got, by `reason`: `queue_full` (too many waited), `refused` (the receiver refused them), `gave_up` (it took them at no try in 5 minutes) or `stopping` (the worker stopped before it could send them); both stay at `0` while the export is off. `continuo_worker_local_clock_offset_seconds` is the clock offset it measured, absent until its first heartbeat from execution-controller. `continuo_worker_kubernetes_api_throttle_seconds` records how long each request of its Kubernetes client waited at the client's own rate limit (`worker.kubeClientQPS` a second, `worker.kubeClientBurst` at once) before it was sent, by `verb`, the request's HTTP method; client-go hands the hook behind it the request's address too, with every name and namespace already replaced by `{name}` and `{namespace}`, and the series leaves that address out, so it holds one series per verb. Most requests wait no time at all, so its `le="0.05"` bucket against its count tells how many waited over 50 ms. `continuo_worker_file_folder_bytes` is what each part of its file folder (`worker.files.diskSizeLimit`) takes on the disk, by `part`: `cache` (the copies of inputs), `buffers`, `outputs` (the outputs it holds until it hands them on), `logs` (the log backups the customer's bucket has not taken yet), `failed-logs` (the failed-log copies of the attempts whose exit record is not sealed yet) and `other`, and `continuo_worker_file_folder_limit_bytes` is the folder's limit; the worker measures the folder every 15 seconds, and both series are absent until its first measure. From 90% of the limit the worker takes no new Run until the folder holds less than 75% (its check `file_folder`), and past the limit Kubernetes evicts it.

`continuo_seed_reloads_total` counts the seed loads that create the seed's table again (full refreshes), when they end, and the seed loads the planner refused before they started. A seed load that drops nothing is not counted.

`continuo_remediation_*` count what the remediation runner of `agent-remediation` does, by the `tenant` the remediation records (the tenant its heal trigger names, or `default`), and by the `flow` and the `type` its remediation files name. `type` is the type of the cluster a node is fixed in, and `none` for a node whose cluster no type matched. A node settled in an earlier try keeps the type of the cluster that settled it. A node the classifier marked unfixable was never worked by a cluster, so it is `none`. The steps of a cluster, the flow's own context steps (such as `previous_tries`) among them, count under the cluster's type. The `cross_cluster`, `gate` and `output` stages belong to no cluster, so their `type` is empty. A series exists once its first sample is counted. Every sample is counted once the transaction that stores it has committed, so a step that rolls back and runs again counts once.

`continuo_remediation_tries_total` counts each cluster a try worked, once, when the try ends. `passed` is a try whose release checks passed, `gate_failed` one whose release check failed or never answered, `checks_failed` one whose drafts a cross-cluster check or the gate refused at submit, `drafts_spent` a cluster whose every draft pre-flight refused, `declined` a cluster a step declined or whose draft made no edit, `check_rejected` one whose drafts a person rejected at the check approval, so their release check never ran, and `model_refused` one whose prompt step's request the model provider refused (a Model refusal). A cluster no type matched and one handed over when the try opened count nothing. A shared-upstream cluster that fell back to its members counts nothing itself, and its members count their own result. A cross-project cluster that fell back creates no cluster for its members, so it counts `declined`, `model_refused` or `drafts_spent`, the result of its own failure. `continuo_remediation_drafts_total` counts each pre-flight pass of a draft: `passed` when no check found anything, `revised` when one did and the model gets another draft, `spent` when one did in the type's last draft.

`continuo_remediation_outcomes_total` counts each failing node once, when its remediation ends. `fixed` is a node a verified fix covers, with an empty `reason`. `handed_over` is a node left to a human, and its `reason` is the code it was handed over with, from the `handover_reason` vocabulary. A remediation whose fix row was changed by someone else while its try was verifying ends too, and counts its nodes from that row: each node that row holds with a code counts as `handed_over`, though no `remediation.handed_over:v1` is written for it. A node skipped because maintenance mode was on is neither, and is not counted. `continuo_remediation_system_failures_total` counts a remediation the runner stops because it can go no further: `step_failures` is a step that failed five times, `remediation_failures` a remediation that failed five times in a row before a step could run, and `deadline` a drafting or checking try past its deadline. A stopped remediation counts no outcome and waits for a redrive of its dead-lettered trigger (`continuo dlq`). It counts again if it stops again, and its nodes count when it finally ends.

`continuo_remediation_stage_seconds` times each committed step. A `gate` stage lasts from the submission of a try's drafts to the verdict of its release checks. `continuo_remediation_model_tokens_total` counts the tokens of each model call, when the call returns, so a call whose commit failed afterwards still counts. An answer the response cache replays counts none.

`continuo_remediation_model_answers_total` counts each model answer, when its call returns, by the `model` that answered and how the answer ended: `tool_use` is a fix, `end_turn` an answer that did not call the request's tool, `max_tokens` one cut off at the token limit, and `refusal` a Model refusal, the model provider declining the request for its own safety reasons, with the provider's `category` (such as `cyber` or `bio`). Every other answer has the `category` `none`, and so does a refusal that names none. The OpenAI adapters report `tool_use` for every answer they parse. An answer the response cache replays counts nothing. A refused node is handed over with the reason `model_refused`, so `rate(continuo_remediation_model_answers_total{stop_reason="refusal"}[1d])` against all answers is the refusal rate of a model, and the same with `max_tokens` its cut-off rate.

`continuo_chat_model_answers_total` is served by `agent-chat` and counts each model answer of the chat, when the answer ends, by the `model` that answered and how the answer ended: `tool_use` is an answer that calls a tool, `end_turn` a complete answer, `max_tokens` one cut off at its token limit (the chat shows a cut-off notice after it), and `refusal` a Model refusal (the chat shows a Model refusal notice instead of the answer), with the provider's `category` (such as `cyber` or `bio`). Every other answer has the `category` `none`, and so does a refusal that names none. The OpenAI adapters report `tool_use` or `end_turn` for every answer they parse. The series has no `tenant` label: agent-chat has no notion of a tenant and each install serves one, so read its counts as the install's. `sum by (model) (rate(continuo_chat_model_answers_total{stop_reason="refusal"}[1d]))` against all answers is the chat's refusal rate by model, and the same with `max_tokens` its cut-off rate. A series exists once its first answer is counted.

`continuo_remediation_classified_total` is served by `remediation`, the failure classifier that runs before the runner, and counts each failing node of a rejected release once, when its decision is recorded. `emit` is a node a change to the release's source can fix. `drop` is one none can, which the trigger still carries, marked unfixable. `reason` is the family of the classifier's rule: `infra` (an infrastructure failure, always dropped), `parse` (a parse failure of a kind no source change fixes, dropped), `logic` (the SQL or the model is wrong, a healable parse failure and a duplicate relation included), `test` (a failed test) or `unknown` (a failure no rule matches, and one whose log is empty or unreadable). Only the family is kept, so the label holds five values at most. A node already recorded for its release and round counts nothing when its rejection is delivered again, and a decision whose transaction rolls back counts when it is recorded.

`continuo_catalog_contract_versions_written_total` counts the contract versions a promotion creates in the graph, once the transaction that stored them has committed. A promotion that changes no node's contract adds nothing, and a redelivered one adds nothing the first delivery already stored. `continuo_catalog_live_contract_writes_total` counts the writes of the live contracts folder (`tenants/<tenant>/contracts/live/`): `put` is a node's file, `delete` the file of a node that is no longer live, `index` the folder's `_index.json`. A rewrite that puts or deletes files writes the index twice. The interim index comes first and lists every file about to be put or deleted at version 0. The final index comes last, once every put and delete has succeeded. Each write moves `ok` when the store accepted it and `failed` when it did not. A promotion whose rewrite failed is retried, so a failing store keeps `failed` rising. `continuo_catalog_contracts_duration_seconds` times the two steps of a promotion on the contracts group: `ingest` reads the contract bundle and records its versions, and `live_rewrite` rewrites the live folder. A step that fails is not observed. All three are served from boot with every label pair at 0.

## Job labels

continuo runs each task and each release check as a Kubernetes Job, and these labels say what the Job is for:

| Label | Task | Validation | Seed-build | Compile |
|---|---|---|---|---|
| `app` (always `dbt-job`) | yes | yes | yes | yes |
| `project_name` | yes | yes | yes | yes |
| `schema_name` | yes | yes | yes | |
| `table_name` | yes | yes | yes | |
| `run-id` | yes | | | |
| `task-id` | yes | | | |
| `attempt` | yes | | | |
| `schedule` | yes | | | |
| `runtime` (Python Jobs only) | yes | | | |
| `mode` | | yes | yes | yes |
| `release-id` | | yes | yes | yes |
| `node-id` | | yes | yes | yes |

Kubernetes limits a label value to 63 characters, so continuo shortens longer `table_name`, `release-id` and `node-id` values. Validation Jobs for dbt tests have a `schema_name` such as `analytics_dbt_test__audit`, so `node-id` identifies them better.

### Export the labels to Prometheus

A Job's pods carry the same labels. kube-state-metrics skips these labels unless you list them, and without a list it emits no `kube_job_labels` or `kube_pod_labels` series at all. Start it with:

```text
--metric-labels-allowlist=jobs=[app,project_name,schema_name,table_name,run-id,task-id,attempt,schedule,runtime,mode,release-id,node-id],pods=[app,project_name,schema_name,table_name,run-id,task-id,attempt,schedule,runtime,mode,release-id,node-id]
```

With the `kube-prometheus-stack` chart, set the same lists in its values:

```yaml
kube-state-metrics:
  metricLabelsAllowlist:
    - jobs=[app,project_name,schema_name,table_name,run-id,task-id,attempt,schedule,runtime,mode,release-id,node-id]
    - pods=[app,project_name,schema_name,table_name,run-id,task-id,attempt,schedule,runtime,mode,release-id,node-id]
```

Dashes become underscores in Prometheus, so `run-id` becomes `label_run_id`.

### Failed Jobs that are expected

Validation, seed-build, compile and table check Jobs are all named `validate-*`. When one fails, it usually means the release was rejected, which continuo handles itself, so leave these Jobs out of your alerts.

A failed Job stays on the cluster for `execution.jobTTLMinutes` (default 30). An alert on it can only fire during that time, so its wait must be shorter than this value.

### CPU and memory per table

The kubelet reports each container's CPU and memory by pod name. Join that with `kube_pod_labels` to see the table. This assumes you scrape the kubelet's cAdvisor endpoint, as `kube-prometheus-stack` does, and these queries are for Prometheus.

Memory of each running Job, right now:

```promql
container_memory_working_set_bytes{container="dbt-job"}
  * on (namespace, pod) group_left (label_schema_name, label_table_name)
  kube_pod_labels{label_table_name!=""}
```

CPU cores of each running Job, right now:

```promql
rate(container_cpu_usage_seconds_total{container="dbt-job"}[1m])
  * on (namespace, pod) group_left (label_schema_name, label_table_name)
  kube_pod_labels{label_table_name!=""}
```

Highest memory seen per table over the last day. The range on `kube_pod_labels` is needed, because that series ends once the Job is deleted:

```promql
max by (label_schema_name, label_table_name) (
  max by (namespace, pod) (max_over_time(container_memory_working_set_bytes{container="dbt-job"}[1d]))
    * on (namespace, pod) group_left (label_schema_name, label_table_name)
    max by (namespace, pod, label_schema_name, label_table_name) (max_over_time(kube_pod_labels{label_table_name!=""}[1d]))
)
```

For the CPU used by a finished Job, replace the memory metric in that query with `container_cpu_usage_seconds_total`. The result is CPU-seconds.

How close each table came to its memory limit over the last day, from 0 to 1. A table near 1 needs a higher limit soon ([Job sizes](README.md#job-sizes)):

```promql
max by (label_schema_name, label_table_name) (
  max by (namespace, pod) (max_over_time(container_memory_working_set_bytes{container="dbt-job"}[1d]))
    / on (namespace, pod)
    max by (namespace, pod) (max_over_time(kube_pod_container_resource_limits{container="dbt-job", resource="memory"}[1d]))
    * on (namespace, pod) group_left (label_schema_name, label_table_name)
    max by (namespace, pod, label_schema_name, label_table_name) (max_over_time(kube_pod_labels{label_table_name!=""}[1d]))
)
```

The Jobs a container of which was killed at its memory limit in the last hour. This query needs only kube-state-metrics. The second half is for Jobs that hand files on, such as a compile, whose work runs in an init container:

```promql
max by (namespace, pod, container) (max_over_time(kube_pod_container_status_terminated_reason{reason="OOMKilled"}[1h])) > 0
  or
max by (namespace, pod, container) (max_over_time(kube_pod_init_container_status_terminated_reason{reason="OOMKilled"}[1h])) > 0
```

It lists every pod Prometheus sees, so limit it to the namespace of the Jobs when others share it.

These numbers are samples, not a record of each Job:

- **Short Jobs can be missed:** a Job that ends between two scrapes has no samples at all. On a kubelet scraped every 10 seconds, Jobs of a few seconds often have none or one.
- **Peaks can be missed:** the real peak can fall between samples, so don't size memory limits from a short Job's numbers. The page of the node shows the highest memory of each attempt beside the limit it had (`memory peak 217.0 MiB of 1 GiB`). continuo reads the memory in the pod once a second, so it misses only a peak shorter than that.
- **`rate` reads low on short Jobs:** a Job shorter than the `[1m]` range shows fewer cores than it used. Use CPU-seconds for those.

## Example alert rules

These are Prometheus rules. Adjust the thresholds to your install, and the `job="kube-state-metrics"` selector if your scrape job has another name.

```yaml
groups:
  - name: continuo
    rules:
      - alert: ContinuoJobFailed
        expr: |
          (kube_job_failed{job="kube-state-metrics", job_name!~"validate-.*"} > 0)
            * on (namespace, job_name) group_left (label_project_name, label_schema_name, label_table_name, label_schedule, label_run_id, label_attempt)
            kube_job_labels
          or on (namespace, job_name)
          (kube_job_failed{job="kube-state-metrics", job_name!~"validate-.*"} > 0)
        for: 15m
        labels:
          severity: warning
        annotations:
          summary: "{{ if $labels.label_table_name }}{{ $labels.label_schema_name }}.{{ $labels.label_table_name }} failed (project {{ $labels.label_project_name }}{{ if $labels.label_schedule }}, schedule {{ $labels.label_schedule }}{{ end }}{{ if $labels.label_run_id }}, run {{ $labels.label_run_id }}, attempt {{ $labels.label_attempt }}{{ end }}){{ else }}Job {{ $labels.namespace }}/{{ $labels.job_name }} failed{{ end }}"
      - alert: OutboxStuck
        expr: continuo_outbox_oldest_open_age_seconds > 300
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "The oldest open row of outbox {{ $labels.table }} is {{ $value | humanizeDuration }} old"
      - alert: NewDeadLetters
        expr: increase(continuo_dead_letters_total[15m]) > 0
        labels:
          severity: warning
        annotations:
          summary: "New dead letters from {{ $labels.source }} on {{ $labels.stream }} ({{ $labels.kind }})"
      - alert: RunCancellingOverdue
        expr: continuo_runs_cancelling_overdue > 0
        labels:
          severity: warning
        annotations:
          summary: "{{ $value }} cancelling runs are overdue and still wait for attempts to stop"
      - alert: CatalogBackupStale
        expr: time() - continuo_catalog_backup_last_success_timestamp_seconds > 26 * 3600
        labels:
          severity: warning
        annotations:
          summary: "The last stored catalog backup is older than 26 hours"
      - alert: CatalogLiveContractWriteFailed
        expr: increase(continuo_catalog_live_contract_writes_total{outcome="failed"}[15m]) > 0
        labels:
          severity: warning
        annotations:
          summary: "catalog failed to write {{ $value }} files of the live contracts folder ({{ $labels.op }}) in the last 15 minutes"
      - alert: RemediationHasNoType
        expr: increase(continuo_remediation_outcomes_total{reason="no_type"}[1d]) > 0
        labels:
          severity: info
        annotations:
          summary: "A failing node was handed over with no_type: no remediation type matches it, or it is a dbt test"
      - alert: RemediationSystemFailure
        expr: increase(continuo_remediation_system_failures_total[15m]) > 0
        labels:
          severity: warning
        annotations:
          summary: "A remediation stopped ({{ $labels.reason }}) and waits for a redrive of its dead-lettered trigger: continuo dlq"
      - alert: WorkerOffline
        expr: max by (tenant, worker) (continuo_worker_connected) == 0
        for: 2m
        labels:
          severity: critical
        annotations:
          summary: "Worker {{ $labels.worker }} of tenant {{ $labels.tenant }} has had no connection to execution-controller for 2 minutes"
      - alert: WorkerFlapping
        expr: sum by (tenant, worker) (max by (tenant, worker, reason) (increase(continuo_worker_disconnects_total[1h]))) > 5
        labels:
          severity: warning
        annotations:
          summary: "Worker {{ $labels.worker }} of tenant {{ $labels.tenant }} lost its connection {{ $value | humanize }} times in the last hour"
      - alert: WorkerRefusal
        expr: max by (tenant, worker, rule) (increase(continuo_worker_refused_attempts_total{rule!~"run_fenced|start_by_passed|clock_off|not_ready"}[10m])) > 0
        labels:
          severity: warning
        annotations:
          summary: "Worker {{ $labels.worker }} of tenant {{ $labels.tenant }} refused a recipe that breaks its rule {{ $labels.rule }}"
      - alert: WorkerNotReady
        expr: max by (tenant, worker) (continuo_worker_ready) == 0 and on (tenant, worker) max by (tenant, worker) (continuo_worker_connected) == 1
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: "Worker {{ $labels.worker }} of tenant {{ $labels.tenant }} is connected but takes no work: the worker page names the check that fails"
      - alert: WorkerCheckFailed
        expr: max by (tenant, worker, check) (continuo_worker_check) == 0 and on (tenant, worker) max by (tenant, worker) (continuo_worker_ready) == 1 and on (tenant, worker) max by (tenant, worker) (continuo_worker_connected) == 1
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "The check {{ $labels.check }} of worker {{ $labels.worker }} of tenant {{ $labels.tenant }} failed: the worker still takes work, and the worker page names the problem"
      - alert: WorkerTakenOver
        expr: max by (tenant, worker) (increase(continuo_worker_takeovers_total[10m])) > 0
        labels:
          severity: critical
        annotations:
          summary: "Two processes hold the key of worker {{ $labels.worker }} of tenant {{ $labels.tenant }}: a stolen key or a second copy of the worker"
      - alert: WorkerKubernetesClientThrottled
        expr: |
          (
            sum by (namespace, pod) (rate(continuo_worker_kubernetes_api_throttle_seconds_count[5m]))
              - sum by (namespace, pod) (rate(continuo_worker_kubernetes_api_throttle_seconds_bucket{le="0.05"}[5m]))
          )
            > 0.05 * sum by (namespace, pod) (rate(continuo_worker_kubernetes_api_throttle_seconds_count[5m]))
        for: 15m
        labels:
          severity: warning
        annotations:
          summary: "More than 1 request in 20 of the worker {{ $labels.pod }} in {{ $labels.namespace }} waits over 50 ms at its own Kubernetes client rate limit: raise worker.kubeClientQPS and worker.kubeClientBurst"
      - alert: WorkerFileFolderFilling
        expr: |
          sum by (namespace, pod) (continuo_worker_file_folder_bytes)
            > 0.75 * max by (namespace, pod) (continuo_worker_file_folder_limit_bytes)
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "The file folder of the worker {{ $labels.pod }} in {{ $labels.namespace }} holds over 75% of its limit: at 90% the worker takes no new Run, and past the limit Kubernetes evicts the worker"
      - alert: TopologyStageNearLivenessBudget
        expr: |
          sum by (stage) (increase(continuo_topology_stage_duration_seconds_bucket{le="+Inf", stage!~"resolve|candidate_upload|contract_generation|contract_validation|canonical_hashing|ontology"}[30m]))
            - sum by (stage) (increase(continuo_topology_stage_duration_seconds_bucket{le="30.0", stage!~"resolve|candidate_upload|contract_generation|contract_validation|canonical_hashing|ontology"}[30m]))
            > 0
        labels:
          severity: warning
        annotations:
          summary: "topology-controller's {{ $labels.stage }} stage took over 30 s; liveness restarts the pod about 80 s after its last heartbeat"
```

`WorkerOffline` fires when no execution-controller instance has held the worker's connection for 2 minutes, which rides out a reconnect during a rolling update of execution-controller. execution-controller's log names the worker's source address when its connection opens and closes, and the worker page in the ui shows when it disconnected. `WorkerFlapping` counts disconnects of every reason, `connection_max_age` included, which happens about once every 2 hours. `WorkerRefusal` fires on every recipe the worker refused for one of its rules, naming the tenant and the rule: a project released without its image's digest (`image_without_digest`), an image from a registry the worker's settings do not list (`image_not_allowed`), a deadline over the worker's maximum (`deadline_over_cap`), a node that asks for more memory or CPU than its project's maximum Job size, which an admin lowered after the release (`job_size_over_maximum`), a changed or foreign stamped file (`stamp_mismatch`), or a recipe continuo should never write, which is a bug or a break-in on continuo's side. The attempt's failure message, and the worker's own log line `recipe_refused`, say which container and image, which deadline and the setting that caps it (`WORKER_MAX_DEADLINE_SECONDS`), or what the node asks for, the maximum and its setting (`worker.maxJobSize`). `WorkerNotReady` fires when a connected worker has taken no work for 5 minutes: a start-up check that failed before every start-up check had passed at once since it started (its Kubernetes permissions, continuo's images, a warehouse login of a project, its namespace's quota, or a Job pod that reached the Kubernetes API server or the worker's status port, which says the cluster enforces no Job network policy: `deploy/JOB-NETWORK.md`), its customer's bucket, its file folder (90% of its limit or more, until it holds less than 75%), its policy file, a maximum Job size it cannot read, a clock more than 10 seconds off, or a pause its customer set (the check `pause`, `worker.paused`), which fires the alert too, since the worker takes no work; every Run it gets meanwhile fails `worker_not_ready`, which run-controller tries again. The worker page in the ui names the check and its problem (a warehouse login names its project and role, a missing share of the candidate schemas the grant of `deploy/WAREHOUSE-LOGINS.md`), and its button runs the checks again once the cause is mended; the worker also runs a failed one again every minute. `WorkerCheckFailed` fires when a start-up check of a worker that takes work failed again (the worker runs every check again every 4 hours, and when asked), naming the check: work goes on, and a Job that meets the same problem fails on its own. It fires too when the check `node_telemetry` failed: the worker cannot take node telemetry, so continuo shows less of what the nodes do, and every Job runs as before. A check the worker's settings switch off (the network policy check, with `networkPolicy.enabled` false) has no `continuo_worker_check` series, so it never fires. `WorkerTakenOver` fires on any takeover. execution-controller's log line `Worker taken over` names the source addresses of both connections. `WorkerKubernetesClientThrottled` fires when, for 15 minutes, more than 1 request in 20 of a worker's Kubernetes client waited over 50 ms at the client's own rate limit, which delays the start and the end of its attempts: raise `worker.kubeClientQPS` and `worker.kubeClientBurst` together (one attempt sends about 12 requests, so with short Jobs keep the QPS at least 1.5 times `worker.jobCapacity`), as far as the cluster's API server takes the load of every worker that shares it. `WorkerFileFolderFilling` fires when a worker's file folder has held over 75% of its limit for 5 minutes, before the worker stops taking work at 90% (at 90% it first gives back the copies of inputs it keeps, `cache`, until the folder holds less than 75%): its `part` series say what fills it, most often `logs` while the customer's bucket cannot be written (the check `log_bucket`), or `outputs` and `failed-logs` while many Jobs end at once; mend the bucket, or give the folder more room with `worker.files.diskSizeLimit`. `RemediationHasNoType` fires when a failing node of a rejected release was handed over with the reason `no_type`, so no fix was tried for it. Either no remediation type matches the node, and someone should add a type file that does, or the node is a dbt test, which is never a fix target and is handed over this way whichever types exist. The release page says which. `RemediationSystemFailure` fires when a remediation stopped because the runner could go no further, which leaves the release's failing nodes unattended until the dead-lettered trigger is redriven. The `or` in `ContinuoJobFailed` keeps the alert firing with the Job's name if the labels aren't exported. `CatalogBackupStale` applies only with `catalog.backup.enabled`. `CatalogLiveContractWriteFailed` fires when the object store refuses a write of the live contracts folder. That usually means catalog's role lacks one of the grants in the chart README's "S3 access" table. catalog retries the promotion until the folder is written. A rewrite that cannot read `_index.json` (not JSON, or another `schema_version`) writes nothing and logs an error naming the key: delete that `_index.json`, and the next rewrite puts every file again. `TopologyStageNearLivenessBudget` leaves out `resolve`, `rewrite`, `candidate_upload`, `contract_generation`, `contract_validation` and `canonical_hashing`: these per-node stages refresh the heartbeat after every node or contract, so their summed time says nothing about it. `dbt_parse` refreshes the heartbeat after every contract of a model, seed or snapshot and once more when the manifest's parse ends, and `python_parse` of a Python project after every contract. So the rule is a coarse near-budget heuristic over a stage's total time in one release. Python bucket labels are written `30.0`, not `30`.

## Datadog

**We haven't tested these settings against continuo.** They come from Datadog's documentation.

| Data | How Datadog gets it |
|---|---|
| `continuo_*` metrics | The Agent reads the `prometheus.io/*` pod annotations once `datadog.prometheusScrape.enabled` is true |
| Failed Jobs | Its Kubernetes State Core integration reports `kubernetes_state.job.completion.failed`, with no Prometheus involved |
| Job labels | Map them to tags under `datadog.kubeStateMetricsCore.labelsAsTags` |

```yaml
datadog:
  prometheusScrape:
    enabled: true
  kubeStateMetricsCore:
    labelsAsTags:
      job:
        schema_name: schema_name
        table_name: table_name
```

- **Network access:** add the Agent's namespace to `metrics.scrapeNamespaceSelector`. If the Agent uses host networking, a namespace selector may not admit it, so check that scrapes succeed.
- **Cost:** Datadog bills scraped metrics as custom metrics. Limit the check to the metrics you need.
- **Tags:** the key format of `labelsAsTags` depends on the chart version, so check that the tags appear on the metric.
- **Alerts:** Datadog doesn't read the rules above, so rebuild them as monitors.

## Logs

- **Component logs:** components write to their pod's output. `global.logLevel` sets the level for the Go components and `topology-controller`. The worker writes its local record (a line for every recipe it receives and every decision it takes) whatever the level.
- **Attempt logs:** `execution-controller` uploads each attempt's log to the bucket when the attempt ends. You can read them in the UI.
