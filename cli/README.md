# continuo CLI

A command-line client for continuo. Every command prints JSON, so people, scripts and the in-UI assistant use it the same way. `continuo describe` lists every command with its arguments, flags and output.

## Build

Run these from `cli/`:

```bash
make install           # puts continuo in $GOBIN (~/go/bin by default)
make build             # builds bin/continuo instead
make test              # unit tests
make test-integration  # runs the binary against an in-process gRPC stub
```

The `Dockerfile` builds a small image with the binary at `/usr/local/bin/continuo`.

## Connect

The CLI calls six components over gRPC. The default addresses are the host ports the
local compose stack (`docker-compose.yml`) publishes them on. On a Kubernetes install,
forward them to the same local ports:

```bash
kubectl -n continuo port-forward svc/run-controller 20051:50051 &
kubectl -n continuo port-forward svc/catalog 20052:50052 &
kubectl -n continuo port-forward svc/dead-letter-controller 20055:50055 &
kubectl -n continuo port-forward svc/release-controller 20056:50056 &
kubectl -n continuo port-forward svc/agent-remediation 20054:50054 &
kubectl -n continuo port-forward svc/execution-controller 20058:50058 &
```

Only the `erase` commands call agent-remediation and execution-controller's internal port.

| Flag | Environment variable | Default | What it sets |
|---|---|---|---|
| `--endpoint` | `CONTINUO_RUN_CONTROLLER_ADDR` | `localhost:20051` | run-controller: schedules, runs, nodes and failed-log erasures |
| `--catalog-endpoint` | `CONTINUO_CATALOG_ADDR` | `localhost:20052` | catalog: code versions, failure precedents and failed-log erasures |
| `--dead-letter-endpoint` | `CONTINUO_DEAD_LETTER_ADDR` | `localhost:20055` | dead-letter-controller: dead letters |
| `--release-endpoint` | `CONTINUO_RELEASE_CONTROLLER_ADDR` | `localhost:20056` | release-controller: seed reload notices and release check warnings of a candidate release, and failed-log erasures |
| `--agent-remediation-endpoint` | `CONTINUO_AGENT_REMEDIATION_ADDR` | `localhost:20054` | agent-remediation: failed-log erasures |
| `--execution-endpoint` | `CONTINUO_EXECUTION_CONTROLLER_ADDR` | `localhost:20058` | execution-controller's internal port: failed-log erasures |
| `--timeout` | `CONTINUO_TIMEOUT` | `10s` | Time limit for each call. A value that does not parse is ignored |
| `--human` | | off | Prints one short line on stderr instead of JSON on stdout |

A flag beats its environment variable, which beats the default.

```bash
continuo schedule list
continuo schedule run daily
continuo node history finance analytics fx_transactions_eur
```

## Output and exit codes

A command that works prints JSON on stdout and exits 0. A command that fails prints an error on stdout and exits with a code that says why:

```json
{"error":{"code":"conflict","message":"schedule already has an active run","retryable":true}}
```

`retryable` says whether sending the same command again can work.

| Exit | `code` | Meaning |
|--:|---|---|
| 0 | | It worked |
| 2 | `usage` | Wrong arguments or flags. Fix the command |
| 3 | `not_found` | The schedule, run, node or id does not exist |
| 4 | `conflict` | The request clashes with the current state, for example the schedule already has an active run |
| 5 | `unavailable` | A component is unreachable or too slow |
| 6 | `internal` | A bug or an unexpected server error |
| 7 | `maintenance` | continuo is in maintenance mode and refuses new work |
| 1 | | Any other error |

## Request ids

`schedule run`, `test`, `build` and `cancel`, `node run`, `test`, `build` and `full-refresh`, `run rerun` and `run rebase` send a request id: `CONTINUO_REQUEST_ID` (it must be a UUID) or a fresh one. Sending the same id with the same arguments again returns the first run and starts nothing, so a lost answer is safe to retry. The same id with other arguments is a `conflict`. The CLI tries these commands up to three times in all when run-controller is unavailable, with the same id.

The other commands that change state send no request id.

## Commands

The last column says whether the command changes state.

### Schedules

A schedule is a group of models that run together, picked by their first dbt tag.

| Command | What it does | Changes state |
|---|---|:--:|
| `schedule list` | Lists every schedule with its cron, whether it is paused, its model count, whether a run is active, and its last run. | |
| `schedule graph <name>` | Shows the nodes of a schedule and the dependencies between them. Each node says whether it is `dormant`: a node continuo builds that belongs to no schedule. A run started by hand runs it, and any run whose task creates the table of a seed or of a Python node again includes it only to rebuild it, as a view or materialized view below that node. An unknown name gives an empty graph. | |
| `schedule runs <name>` | Lists the schedule's finished runs, newest first. | |
| `schedule status <name>` | Shows the schedule's latest run and the status of each of its tasks. Prints `{"run":null,"tasks":[]}` if it never ran. | |
| `schedule run <name>` | Starts a manual run of the whole schedule and prints its `run_id`. Exits 4 if the schedule already has an active run, and 3 if no model carries the name. | yes |
| `schedule test <name>` | Starts a run that runs `dbt test` for every model of the schedule. | yes |
| `schedule build <name>` | Starts a run that runs `dbt build` for every model of the schedule. | yes |
| `schedule cancel <name> <reason>` | Cancels the schedule's active run. Exits 4 if there is none. | yes |
| `schedule set-cron <name> <cron> <timezone> [description]` | Sets when the schedule runs on its own. Give the five cron fields as one quoted argument. Prints the cron in words and the next three slots. | yes |
| `schedule remove-cron <name>` | Removes the cron. The schedule then runs only when someone starts it. | yes |
| `schedule pause <name>` | Stops the cron from starting runs. Prints `"changed":false` if it is already paused. Exits 3 if the schedule has no cron. | yes |
| `schedule resume <name>` | Lets the cron start runs again and prints the next slot. | yes |

`set-cron`, `pause` and `resume` read the schedule first. If someone else saved a change in between, `pause` and `resume` exit 4, and `set-cron` reads again and saves once more.

### Runs

| Command | What it does | Changes state |
|---|---|:--:|
| `run show <run-id>` | Shows one run and, for each task, its operation, why the planner chose it, its status, attempt, failure, and the run it waits for if another run holds its node. | |
| `run graph <run-id>` | Shows the run's nodes with their status, and the dependencies between them. | |
| `run attempts <run-id> [task-id]` | Lists the attempts of the run's tasks, or of one task: job name, status, exit code, times and log location, and where the time of each attempt went: waiting for continuo, waiting for Kubernetes, starting dbt or Python, waiting for the warehouse, or working. It also shows each attempt's pod and machine, its CPU time and memory peak, the memory limit it had (`memory peak 217.0 MiB of 1 GiB` with `--human`), and its queries added up per kind. For a task that was killed for its memory, a note says how much memory each try had and which setting to change (`memory_notes`; with `--human` under the task's last attempt). | |
| `run queries <task-id> <attempt>` | Lists the queries one attempt sent its warehouse, or the 300 slowest of them: kind, table, when it was sent, how long it took, rows, whether it was sent before the node's code started and whether it failed. Never the query's text. The list is kept for 90 days unless your admin set another number; the totals per kind stay. Exits 3 if there is no such attempt. | |
| `run cancel <run-id> <reason>` | Cancels a run. It shows `cancelling` until its Jobs stop, then `cancelled`. Cancelling again changes nothing. | yes |
| `run rerun <run-id>` | Starts a new run of what did not succeed in a failed or cancelled run, on the release that run used. | yes |
| `run rebase-preview <run-id> [with-changed-upstream]` | Shows, as counts, what a rebase on the live release would run again. Only for a failed or cancelled run, otherwise it exits 4. `with-changed-upstream` is `true` or `false` (default `false`) and adds changed nodes upstream. | |
| `run rebase <run-id> <release-id> [with-changed-upstream]` | Restarts a failed or cancelled run from its failure on the live release. `<release-id>` is the one `run rebase-preview` printed. If the live release has changed since, it exits 4 and starts nothing. Pass the same `with-changed-upstream` as in the preview. | yes |

### Nodes

A node is one model, seed or python script. Node commands take it as `<project> <schema> <table>`, and `node list` shows these three for every node the live release builds. `node data-contract`, `node data-contract-history` and `node data-contract-diff` take the node's `unique_id` instead: its schema and table joined by a dot, in lower case (`<schema>.<table>`). `node list` shows a schema declared with capitals in its declared spelling, and the data contract commands do not fold case.

| Command | What it does | Changes state |
|---|---|:--:|
| `node list` | Lists nodes with their task timeout and the statistics of their last 50 tasks: success rate, the median time and the 95th percentile (`median_duration_sec`, `p95_duration_sec`) and last status. Every node the live release builds is listed (never an `unknown-external` node or a dbt test), one that never ran included (`task_count` 0, no `last_run_at`), and each says its `node_type` and whether it is `dormant`. Filter with `--search` (an exact table name), `--project`, `--dormant` (only the dormant nodes, the ones that belong to no schedule; `node run` runs one by hand) and `--operation` (`run`, `test` or `build`, default `run`). Page with `--limit` (1 to 200, default 50) and `--offset`. | |
| `node history <project> <schema> <table>` | Lists the node's recent runs: status, image tag, times, log location, and the content hash and type the node had in each, and on a seed task whose load stopped with `unowned_dependents` the `blocking_objects` to name with `node full-refresh --acknowledge`. `--operation` picks `run`, `test` or `build` (default `run`). | |
| `node run <project> <schema> <table> [source-run-id]` | Starts a single-node run of one node (`dbt run`) and prints its `run_id`. With the id of a past run, it uses that run's image and manifest instead of the latest. When the run creates the node's table again (every run of a Python node whose mode is `replace`, and some loads of a seed), it also rebuilds the continuo views below that table. Exits 3 if the live release has no such node. | yes |
| `node test <project> <schema> <table> [source-run-id]` | The same, with `dbt test`. | yes |
| `node build <project> <schema> <table> [source-run-id]` | The same, with `dbt build`. | yes |
| `node full-refresh <project> <schema> <table> [source-run-id]` | The same, with `dbt --full-refresh`: rebuilds the model or seed from scratch. A seed's full refresh also rebuilds the continuo views that read it; `--acknowledge <schema>.<name>` (repeatable) names an object outside continuo that the refresh may drop. | yes |
| `node full-refresh-preview <project> <schema> <table> [source-run-id]` | Shows what `node full-refresh` with the same arguments would run, and creates nothing: each task with its operation and plan reason, the continuo views a seed's full refresh rebuilds, the nodes below the seed that refresh only on their own schedule, and, when the full refresh would be refused, why (`refused`, `refusal_code`, `refusal_message`). Takes the same `--acknowledge`. | |
| `node versions <project> <schema> <table>` | Lists the code versions continuo recorded for the node, newest first, with their hashes. `--include-code` adds the SQL, and `--limit` caps the list (default 20). | |
| `node diff <project> <schema> <table> <from> <to>` | Shows the SQL diff between two recorded versions, given by the `version_seq` numbers of `node versions`. | |
| `node upstream-changes <project> <schema> <table>` | Lists the latest code change of each ancestor of the node, with its distance (`depth`) and diff. `--depth` sets how far up to look (default 3, at most 10), and `--since` (a timestamp) hides older changes. | |
| `node code-units [<unit-id>]` | Lists the version history of shared-code units, by unit id or for one node with `--project`, `--schema` and `--table`. Empty for a node without shared code. Exits 3 for an unknown unit id. | |
| `node data-contract <unique_id>` | Shows the data contract a node has now: its version, hashes, the release that promoted it and its ODCS document (`document_yaml`, without the `servers` list). `<unique_id>` is `<schema>.<table>`, for example `analytics.orders`. Every dbt model, seed and snapshot has a data contract, and so has every Python node; a dbt test and an unknown-external table have none. Exits 3 if the node has no data contract. | |
| `node data-contract-history <unique_id> [limit]` | Lists the versions of the node's data contract, newest first: one for each promotion that changed it, with `is_current` on the one it has now and `same_as_version` on a revert. The optional `limit` caps the list (default 0, every version). A node with no history gives an empty list. | |
| `node data-contract-diff <unique_id> <from> <to>` | Lists the fields that differ between two versions of the node's data contract, given by the numbers of `node data-contract-history`: one row for each changed path, with its value in each version as JSON text. Exits 3 if the node has no promotion for a version, and 2 for a version below 1. | |

### Releases

| Command | What it does | Changes state |
|---|---|:--:|
| `release notices <release-id>` | Lists the seeds whose load a candidate release changes: what each load does, the views it rebuilds (a dormant one included), what refreshes on its schedule (a dormant node, whose `schedule` is empty, only when run by hand), what the warehouse holds outside continuo, and whether the load is predicted to go ahead or stop. A notice predicts, the run's dependents check decides. | |
| `release warnings <release-id>` | Lists what the check of a candidate release found that may fail a later run and did not stop the release: for each one the node and a sentence that names the column, the type its SQL gives, the type its enforced dbt contract allows and what to change. The last sentence of a node with many such columns only names the others. | |

### Failures and dead letters

A dead letter is a message a component gave up on.

| Command | What it does | Changes state |
|---|---|:--:|
| `precedents [signature]` | Looks up how earlier rejections with the same failure ended: release, node, stage, error excerpt, and whether and how it was fixed. Give a signature, or `--category` with `--reason`. `--include-code` adds the code, and `--limit` caps the list (default 5). | |
| `dlq list [source] [stream]` | Lists open dead letters, newest first, at most 50. `source` is `consumer`, `outbox`, `quarantine` or `all`, and `stream` filters by stream. `total_open` counts all open ones. | |
| `dlq show <id>` | Shows one dead letter with the message fields a redrive would send. | |
| `dlq redrive <ids> <reason>` | Sends dead letters back to the stream they came from, so their consumer tries again. `<ids>` is one id or several, comma separated: all are redriven or none. The reason is recorded. | yes |

### Failed-log erasure

Failed-log erasure removes, for good, continuo's failed-log copies and the failure messages and failure lines taken from them, for a whole tenant or for named attempts and failure precedents. It is an admin's command, for a tenant that leaves or a deletion request, and not one for the in-UI assistant. The customer's own bucket is never touched.

Each command takes a required `--reason` (such as the ticket of the deletion request), which every component logs with what it erased and the caller's identity (`CONTINUO_ACTOR`, sent as `x-continuo-user-id`). It first asks every component that holds such text for a dry run, in this order: execution-controller, catalog, release-controller, agent-remediation, run-controller. A component that refuses stops the command before anything is erased (exit 4, and the message names the component and what still runs). `--dry-run` prints those counts and stops. Otherwise the command then erases in the same order and stops at the first error, which names the component; stderr lists what the components before it erased, and running the same command again finishes the failed-log erasure. The output lists, per component, the `failed_log_copies`, `failure_messages` and `failure_lines` it erased (or would erase), a `total`, and `dry_run`.

| Command | What it does | Changes state |
|---|---|:--:|
| `erase tenant <tenant-id>` | Erases every failed-log copy of the tenant and the failure text taken from them, in all five components. Refused while a worker of the tenant is connected, an attempt of it has not ended, or a run of it has not ended. Failure precedents stay, marked erased, with their error signature and fix. | yes |
| `erase attempts <task-id>/<attempt>...` | Erases the failed-log copy and failure message of each named attempt, in execution-controller and run-controller. Give the task id and the attempt number (0 for the first try) as `run attempts` lists them. Refused while a named attempt has not ended. | yes |
| `erase precedents <release-id>/<node-id>...` | Erases the failure text of each named failure precedent, in execution-controller, catalog, release-controller and agent-remediation: the node's failed-log copies in that release's checks, the precedent's failure line and log address (it stays, marked erased), and the node's failure text in the release's checks and fixes. | yes |

### Help

| Command | What it does | Changes state |
|---|---|:--:|
| `describe` | Prints the catalog of every command with its arguments, flags (marking the ones the in-UI assistant may set and the ones that repeat), exit codes and output shape. It also marks the commands that change something, and the `erase` commands as not for the in-UI assistant. | |
