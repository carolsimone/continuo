# What continuo does

This page lists every feature continuo has, one row per feature: what it does, who uses it, how to turn it on, where it is documented and the first version that has it. A `—` under Since marks a feature that no released version has. [`AGENTS.md`](../AGENTS.md) and `docs/arch/` hold the detail.

## Releases and release checks

| Feature | What it does | Who uses it | How to turn it on | Docs | Since |
|---|---|---|---|---|---|
| Release API | A pipeline or a person posts a release with one HTTPS call and a login token, and reads its status until it ends. | data engineer, platform team | always on | [deploy README](../deploy/README.md#the-api) | 0.9.0 |
| Release from CI | A GitHub Actions workflow releases its project with the workflow's own token, so it needs no stored secret. | data engineer, platform team | `ciAuth.bindings` (default `{}`, so no CI access) | [deploy README](../deploy/README.md#releasing-from-ci-github-actions) | 0.9.0 |
| One topology across projects | continuo reads the tables each node's code reads and writes, and joins every project into one topology that no project has to declare. | data engineer | always on | [run-projects-in-continuo.md](run-projects-in-continuo.md#the-dependency-that-makes-this-interesting) | 0.1.0 |
| Release check | Each candidate release builds and checks its changed nodes and everything downstream in a temporary schema, and only a release that passes becomes the live release. | data engineer | always on | [run-projects-in-continuo.md](run-projects-in-continuo.md#6-add-a-model-watch-validation-work) | 0.1.0 |
| Only changed code is checked | A change to a model, a macro, a hook, a function or a seed's file counts as a change, and a release that changes nothing checks nothing. | data engineer | always on | [contracts.md](contracts.md#the-code-version-of-a-dbt-node) | 0.22.0 |
| Failing nodes named | A rejection names each node that failed and why, on the release page, in the release API and in CI. | data engineer | always on | [deploy README](../deploy/README.md#the-api) | 0.21.0 |
| Duplicate table check | A release in which two nodes write the same table is rejected (`duplicate_table`), and the rejection names both. | data engineer | always on | — | 0.3.0 |
| Tests checked against removed columns | A dbt test that reads a column the change removed rejects the release. | data engineer | always on | — | 0.5.0 |
| Upstream build failures named | When only the upstream nodes built empty from their production tables fail, the rejection (`upstream_build_from_prod_failed`) says which nodes to run first. | data engineer | always on | — | 0.23.0 |
| Bootstrap release | A release sent with `"bootstrap": true` becomes the live release without a release check. It is meant for a project's first release, but continuo accepts it for any release, so a CI binding should lose `allowBootstrap` once the project is live. | data engineer, platform team | an operator may send it; a CI token needs `allowBootstrap` on its binding (default `false`) | [deploy README](../deploy/README.md#the-api) | 0.1.0 |
| Rebaseline release | A bootstrap release that records every live seed as loaded, for an upgrade that changes the code fingerprint, so nothing is checked or loaded again. | platform team, operator | `"rebaseline": true` with `"bootstrap": true` | [deploy README](../deploy/README.md#re-baseline-after-a-fingerprint-change) | 0.22.0 |
| Python projects | A Python project is released with one ODCS data contract per node that its CI packs, as kind `python` from 0.25.0; 0.23.0 and 0.24.0 take the same release under the kind name their release notes give. | data engineer | always on | [contracts.md](contracts.md#the-ci-steps) | 0.23.0 |
| CSV loads | A `python-csv` node loads a CSV file from the bucket into a table, with no script. | data engineer | always on | [contracts.md](contracts.md#the-other-two-kinds) | 0.4.0 |
| API nodes | A `python-api` node fetches its own data and reads an API key from a Kubernetes Secret its data contract names. | data engineer, operator | the operator creates the Secret `continuo-api-<name>` | [deploy README](../deploy/README.md#api-credentials-for-python-api-nodes) | 0.8.0 |
| Your own dbt image | Each dbt project runs in its own team's image, built on any base: continuo asks of it only a user named by number, and copies its own programs into the pod. | data engineer, platform team | `global.teamImagePrefix` (default `""`) | [dbt-image-contract.md](../deploy/dbt-image-contract.md) | 0.1.0 |
| Outside tools read releases | A tool outside continuo reads the live release, its code and its topology from keys continuo keeps stable. | platform team | always on | [read-contract.md](read-contract.md) | 0.22.0 |

## Runs, schedules and nodes

| Feature | What it does | Who uses it | How to turn it on | Docs | Since |
|---|---|---|---|---|---|
| Crons in the ui and the CLI | An operator sets, pauses, resumes or removes a schedule's cron and sees it in words, with its next slots, before saving. | operator | always on (an install starts with no crons) | [CLI README](../cli/README.md#schedules) | 0.17.0 |
| One run per slot | Each slot of a cron gets at most one run, also across restarts, and after a downtime only the latest missed slot runs. | operator | always on | — | 0.17.0 |
| Cron backoff | A schedule whose slot keeps failing to start a run waits one minute before it tries again, twice as long each time, up to fifteen minutes. | operator | always on | — | 0.18.0 |
| Manual run | An operator starts a run of a whole schedule, to run, test or build it, from the ui, the CLI or the chat. | operator, data engineer | always on | [run-projects-in-continuo.md](run-projects-in-continuo.md#5-run-it) | 0.1.0 |
| Single-node run | An operator runs, tests or builds one node by hand, on the live release or with the image of an earlier run. | operator, data engineer | always on | [CLI README](../cli/README.md#nodes) | 0.1.0 |
| Full refresh | A full refresh drops a node's table and builds it again from nothing. | operator, data engineer | always on | [CLI README](../cli/README.md#nodes) | 0.8.0 |
| Full refresh plan | Before an operator confirms a full refresh, the ui, the CLI and the chat show the tasks the run would make, or why it would be refused. | operator | always on | [CLI README](../cli/README.md#nodes) | — |
| Rerun | A rerun runs again what a failed or cancelled run did not finish, on that run's own release. | operator | always on | [CLI README](../cli/README.md#runs) | 0.1.0 |
| Rebase | A rebase restarts a failed or cancelled run from its failure on the live release, and shows what it would run before you confirm. | operator | always on | [CLI README](../cli/README.md#runs) | 0.12.0 |
| A command sent twice starts one run | Each action that starts a run, or cancels a schedule's run, carries a request id, so a retry after a lost answer never starts a second run. | operator | always on | [CLI README](../cli/README.md#request-ids) | 0.17.0 |
| Cancelling run | A cancel stops the run's Jobs, shows `cancelling` until they stop, and keeps the schedule from starting a second run meanwhile. | operator | always on | [CLI README](../cli/README.md#runs) | 0.14.0 |
| Retry budget | A failed attempt is tried again at once while its task has retries left, unless it timed out or can never run. | operator, data engineer | `runs.taskMaxRetries` (default `2`) | — | 0.13.0 |
| Task timeout and start timeout | An attempt that runs past its node's timeout, or whose pod starts no container in time, fails without a retry. | data engineer, operator | `meta.timeout_minutes` on a dbt node or `timeoutMinutes` in a Python data contract, else `runs.taskTimeoutHours` (default `24`); `execution.startTimeoutMinutes` (default `15`) | [run-projects-in-continuo.md](run-projects-in-continuo.md#declare-the-task-timeout-of-a-node) | 0.13.0 |
| Stall | A run with nothing in flight and no progress for 5 minutes fails as `stalled`, so its schedule can run again. | operator | always on | — | 0.13.0 |
| Write lease | Two runs never write one node at once: a task waits, shown as "waiting for node", while another run writes it. | operator, data engineer | always on | — | 0.16.0 |
| Each attempt is a Kubernetes Job | Each attempt of a task runs as its own Kubernetes Job, in topology order across every project. | platform team | always on | [run-projects-in-continuo.md](run-projects-in-continuo.md#5-run-it) | 0.1.0 |
| Attempts and logs | The run page shows every attempt of every task, with its failure class, its reason and its log. | operator, data engineer | always on | [CLI README](../cli/README.md#runs) | 0.13.0 |
| Unknown-external nodes | A table that nodes read but no node builds shows as a grey node, which continuo never builds, checks or runs. | data engineer | always on | — | 0.22.0 |
| Dormant nodes | A dbt model or snapshot with an owner and no tag belongs to no schedule, and runs only when someone starts it by hand. | data engineer | always on | [CLI README](../cli/README.md#nodes) | 0.23.0 |
| Excluded models | A dbt model, seed or snapshot with no owner, tagged `local_stub`, or untagged from an installed package is left out of the topology. | data engineer | always on | [contracts.md](contracts.md#which-nodes-continuo-keeps) | 0.1.0 |
| Node list | The Nodes tab and `node list` show every node of the live release with its run statistics, nodes that never ran included. | data engineer, operator | always on | [CLI README](../cli/README.md#nodes) | 0.1.0 |
| Code versions | catalog keeps every code version of each node, so a person can see the diff of two and the latest change of each upstream node. | data engineer | always on | [CLI README](../cli/README.md#nodes) | 0.3.0 |
| Retired nodes | A node a release drops keeps its code versions, failures and fixes, and is live again when a later release adds it back. | data engineer | always on | — | 0.18.0 |

## Seeds

| Feature | What it does | Who uses it | How to turn it on | Docs | Since |
|---|---|---|---|---|---|
| Promote-seed run | When a promotion changes a seed, continuo starts a run by itself that loads it. | data engineer | always on | [run-projects-in-continuo.md](run-projects-in-continuo.md#seeds-that-change) | 0.1.0 |
| Views downstream of a reloaded seed are rebuilt | A seed load that drops or replaces the seed's table (on Trino every load replaces it) rebuilds, in the same run, the views and materialized views that read it, dormant ones included, so they are not left broken. | data engineer | always on | [run-projects-in-continuo.md](run-projects-in-continuo.md#seeds-that-change) | 0.22.0 |
| Dependents check on Postgres | On Postgres, a load that would drop the seed's table stops before the drop when an object outside continuo reads the table, unless an operator named that object. | data engineer, operator | `validation.engine: postgres` (the default); name objects with `--acknowledge <schema>.<name>` or in the Full refresh dialog | [run-projects-in-continuo.md](run-projects-in-continuo.md#when-a-load-stops) | 0.22.0 |
| View probe on Trino | On Trino, the dependents check only reports, and after each load continuo asks each view outside continuo whether it still answers. | data engineer, operator | `validation.engine: trino` | [run-projects-in-continuo.md](run-projects-in-continuo.md#seeds-that-change) | 0.22.0 |
| Seed load on Trino | On Trino, a seed load replaces the table in one commit and never drops it, so readers see the old rows or the new rows and views on the seed keep working; a load that is not a full refresh keeps the table's column types. The seed's catalog must be able to replace a table (Iceberg, Delta Lake); the team's image needs nothing of continuo's. | data engineer | `validation.engine: trino` | [run-projects-in-continuo.md](run-projects-in-continuo.md#seeds-that-change) | — |
| Full refresh setting kept | A load continuo starts by itself never drops a seed whose `+full_refresh` is false, so it refuses a change of columns (`seed_full_refresh_disabled`) before any container starts. | data engineer | `+full_refresh: false` on the seed in its dbt project | [run-projects-in-continuo.md](run-projects-in-continuo.md#seeds-that-change) | 0.22.0 |
| Operator's full refresh of a seed | An operator's full refresh creates a seed's table again even when its `+full_refresh` is false, for that one run: on Postgres dbt drops and creates it, on Trino the seed load replaces it, with no change to the image. | operator | always on | [run-projects-in-continuo.md](run-projects-in-continuo.md#seeds-that-change) | — |
| Seed reload notices | Before a candidate release is promoted, its page, the release API and `continuo release notices` say what each changed seed's load does and whether it is expected to stop. | data engineer, operator | always on | [run-projects-in-continuo.md](run-projects-in-continuo.md#where-to-look) | 0.22.0 |
| View outage | A view's node page says "Missing in production since …" on Postgres, or "Stale since …" on Trino, until its rebuild succeeds. | data engineer, operator | always on | [run-projects-in-continuo.md](run-projects-in-continuo.md#where-to-look) | 0.22.0 |
| Seed header check | A release is rejected when a seed's declared columns and its CSV header differ, and the rejection names each column. | data engineer | always on | [contracts.md](contracts.md#columns) | 0.25.0 |

## Contracts and the ontology

| Feature | What it does | Who uses it | How to turn it on | Docs | Since |
|---|---|---|---|---|---|
| Python data contracts | Each Python node has an ODCS file that says who owns its table, when it runs, what it reads and which columns it has. | data engineer | always on | [contracts.md](contracts.md) | 0.23.0 |
| Generated data contracts for dbt | continuo writes an ODCS data contract for every dbt model, seed and snapshot from the project and its tests. | data engineer | always on | [contracts.md](contracts.md#dbt-nodes) | 0.25.0 |
| Invalid data contracts rejected | A data contract that breaks a rule rejects the release (`invalid_contract`), naming each node and what is wrong. | data engineer | always on | [contracts.md](contracts.md#what-makes-a-dbt-contract-invalid) | 0.23.0 |
| Check a dbt project in CI | `continuo-contracts dbt check` tells a project's CI what continuo makes of the project, before any release. | data engineer | install `continuo-contracts` in the project's CI | [contracts.md](contracts.md#check-a-dbt-project-in-ci) | 0.25.0 |
| Read a node's data contract | The node page's Data contract tab and the CLI show a node's data contract, its versions and the diff of two. | data engineer | always on | [contracts.md](contracts.md#reading-a-contract-back) | 0.23.0 |
| Data contract history | catalog keeps every version of every data contract, and can delete the versions older than a number of days. | data engineer, operator | `catalog.contractHistory.retentionDays` (default `0`, which keeps every version) | [contracts.md](contracts.md#the-history-of-a-contract) | 0.23.0 |
| Live contracts | catalog writes the data contract of every live node to the bucket, so tools such as DataHub can read them, each naming its warehouse when one is set. | platform team | always on; the warehouse entry with `contracts.publish.server.host` (default empty, so no entry) | [contracts.md](contracts.md#the-live-folder) | 0.23.0 |
| Contract bundle | Each release that parses writes one file with all its data contracts to the bucket. | platform team | always on | [contracts.md](contracts.md#the-contract-bundle) | 0.23.0 |
| Company ontology | An install releases one ontology file, and continuo checks each binding in a data contract against it. | operator, data engineer | `contracts.ontology.enabled` (default `false`); links start with `contracts.ontology.baseUrl` (default empty) | [ontology.md](ontology.md) | 0.25.0 |
| Check bindings in CI | A project's CI runs the release's ontology rules over its data contracts before it releases. | data engineer | add the check to the project's CI | [ontology.md](ontology.md#checking-bindings-in-ci) | 0.25.0 |

## Remediation

| Feature | What it does | Who uses it | How to turn it on | Docs | Since |
|---|---|---|---|---|---|
| Classification | continuo decides, for each failing node of a rejected release, whether a fix is worth trying, and hands an unfixable node to a person with no model call. | data engineer | always on | — | 0.1.0 |
| Fixes from a model | A model drafts a fix for each group of failing nodes of a rejected release. | data engineer | `llm.apiKey` (default empty, so no fix is drafted) | [run-projects-in-continuo.md](run-projects-in-continuo.md#8-let-the-agent-propose-a-fix) | 0.1.0 |
| Every fix passes a release check | continuo offers a fix only after a release check of the code, as the fix leaves it, has passed. | data engineer | always on | [run-projects-in-continuo.md](run-projects-in-continuo.md#see-the-fix) | 0.3.0 |
| Try again | Try again on a rejected release starts another round of fixing. | data engineer | always on | — | 0.5.0 |
| Tries and drafts | A draft that fails its pre-flight goes back to the model with what was wrong, and each try is shown why the earlier tries failed. | data engineer | `tries` in the flow file and `drafts` in each type file (3 each in the built-in files) | [chart README](../deploy/continuo/README.md#7-remediation-files) | 0.23.0 |
| Edit scope | A fix may not change a CI file, a dependency list, the file that builds the project's image, a connection profile or a file continuo keeps for its release check. | security team, data engineer | always on | — | — |
| Check approval | Before a fix's release check runs code the model wrote, a person picks Run the check or Reject on the release page, and Reject hands the nodes over (`check_rejected`). | security team, operator | `agentRemediation.approveBeforeCheck` (default `false`) | [chart README](../deploy/continuo/README.md#4-values-reference) | — |
| Fix pull request | With a GitHub App, Create PR opens a pull request of the fix. | data engineer | `github.appId`, `github.installationId` and `github.appPrivateKey` (default empty, so Create PR answers 503) | [run-projects-in-continuo.md](run-projects-in-continuo.md#open-the-pr-github-app) | 0.1.0 |
| Pull requests keep newer code | Create PR refuses, naming the files, when a file the fix edits has changed on `main` since the release. | data engineer | always on | — | 0.25.0 |
| Owners review fixes | Create PR asks each node's owner to review the pull request, and the release page names the owner. | data engineer | always on; the owner is a dbt node's `meta.owner` or a Python data contract's team | — | 0.25.0 |
| Hand-over with a reason | Each node continuo does not fix goes to a person with a handover reason and a message on the release page. | data engineer | always on | — | 0.25.0 |
| Duplicate table fix | When a model a release adds writes a table another node already builds, the fix renames the model to the next free `<name>_v2`. | data engineer | always on | — | 0.25.0 |
| Redaction and data classes | continuo puts markers over credentials, keys and email addresses in the code it stores and the text it sends to the model, and the model sees only code and logs, never warehouse rows. | security team | always on; `model_may_see` in the `rejected-release` flow file (default `[code, logs]`) | [tenant-data.md](tenant-data.md#how-to-read-this-list) | 0.25.0 |
| Capped logs | Each log the model sees is cut to 64 KiB, and a long run of lines with the same shape, such as table rows, keeps only its first 5 lines. | security team | always on | — | — |
| Project repository map | continuo drafts fixes only for the projects mapped to a folder of their repository. | operator | `projectRepos` (default `{}`) | [chart README](../deploy/continuo/README.md#4-values-reference) | 0.7.0 |
| Remediation files | An install adds its own flow, type and fixture files, or replaces the built-in ones, and checks them in CI with `remediation-check files`. | platform team | `agentRemediation.files` (default `{}`) | [chart README](../deploy/continuo/README.md#7-remediation-files) | 0.25.0 |
| Remediation survives restarts | A remediation goes on from its last step after a restart, and one that keeps failing ends as a system failure that a redrive resumes. | operator | always on | [chart README](../deploy/continuo/README.md#7-remediation-files) | 0.23.0 |
| Failure precedents | catalog keeps how earlier failures ended, and the model and `continuo precedents` show the ones with the same error. | data engineer | always on | [CLI README](../cli/README.md#failures-and-dead-letters) | 0.3.0 |

## ui and chat

| Feature | What it does | Who uses it | How to turn it on | Docs | Since |
|---|---|---|---|---|---|
| Sign-in and roles | People sign in with OIDC, and an operator may act while a viewer may only read. | operator, security team | the bundled Dex by default, or `auth.issuerUrl` and `auth.clientId`; roles from `auth.operatorEmails`, `auth.viewerEmails` and `auth.roleMapping` (default empty) | [AUTH.md](../deploy/AUTH.md) | 0.1.0 |
| Runs tab and schedule page | Each schedule card shows its cron and latest run, and a schedule's page draws its topology coloured by status as a run goes. | operator, data engineer | always on | [run-projects-in-continuo.md](run-projects-in-continuo.md#5-run-it) | 0.1.0 |
| Release page | A release's page shows each step of its release check, the nodes that failed, its seed reload notices and its fixes. | data engineer | always on | [run-projects-in-continuo.md](run-projects-in-continuo.md#7-break-it-on-purpose) | 0.1.0 |
| Node page | A node's page shows its runs, its task timeout, its data contract and any view outage, and starts a single-node run. | data engineer, operator | always on | [contracts.md](contracts.md#reading-a-contract-back) | 0.1.0 |
| Remediation tab | The Remediation tab lists every fix by release, round and try, with its diff, its status and its pull request. | data engineer | always on | [run-projects-in-continuo.md](run-projects-in-continuo.md#see-the-fix) | 0.1.0 |
| Chat | A person asks about releases, runs and nodes in plain words, and the chat asks for approval before it changes anything. | data engineer, operator | `llm.apiKey` (default empty, so the chat answers with an error) | [instantiate-continuo.md](instantiate-continuo.md#3-optional-enable-the-assistant) | 0.1.0 |
| Choice of model provider | The chat and remediation use Anthropic, OpenAI or any server that speaks OpenAI's chat API. | platform team | `llm.provider` (default `anthropic`), `llm.model` (default `claude-haiku-5-5`) and `llm.baseUrl` (default empty) | [instantiate-continuo.md](instantiate-continuo.md#3-optional-enable-the-assistant) | 0.1.0 |

## CLI

| Feature | What it does | Who uses it | How to turn it on | Docs | Since |
|---|---|---|---|---|---|
| JSON output and `continuo describe` | Every command prints JSON and an exit code that names the kind of error, and `continuo describe` lists every command with its arguments, flags and output. | data engineer, operator | build it from the repository with `make -C cli install` | [CLI README](../cli/README.md#output-and-exit-codes) | 0.1.0 |
| Schedule commands | `schedule` lists schedules, shows their graph and runs, starts or cancels a run, and sets, pauses or removes a cron. | operator | always on | [CLI README](../cli/README.md#schedules) | 0.1.0 |
| Run commands | `run` shows one run, its graph and its attempts, and cancels, reruns or rebases it. | operator | always on | [CLI README](../cli/README.md#runs) | 0.17.0 |
| Node commands | `node` lists nodes, shows their history, code versions and data contracts, and starts single-node runs and full refreshes. | data engineer, operator | always on | [CLI README](../cli/README.md#nodes) | 0.1.0 |
| Dead letter commands | `dlq list`, `dlq show` and `dlq redrive` read the messages a component gave up on and redrive them. | operator | always on | [CLI README](../cli/README.md#failures-and-dead-letters) | 0.10.0 |

## Chart and operations

| Feature | What it does | Who uses it | How to turn it on | Docs | Since |
|---|---|---|---|---|---|
| One Helm chart | One published chart installs every component, and one version pins every image. | platform team | `helm install` from `oci://ghcr.io/carolsimone/charts/continuo` | [chart README](../deploy/continuo/README.md) | 0.1.0 |
| Bundled or your own datastores | The chart runs its own Postgres, Redis, Neo4j, MinIO and Dex for a trial, or uses the install's own for production. | platform team | `postgresql.enabled`, `redis.enabled`, `neo4j.enabled`, `minio.enabled` and `dex.enabled` (default `true`); set them to `false` and fill `externalDatabase.*`, `externalRedis.*`, `externalNeo4j.*`, `s3.*` and `auth.*` | [chart README](../deploy/continuo/README.md#2-production-bring-your-own-datastores) | 0.1.0 |
| Postgres and Trino warehouses | Nodes run, and releases are checked, on Postgres or Trino, and continuo refuses to start on any other engine. | platform team | `validation.engine` (default `postgres`) | [chart README](../deploy/continuo/README.md#4-values-reference) | 0.1.1 |
| Validation image | The image that runs Python nodes and the release check is pinned by tag or by digest, at `v0.17.0` or later. | platform team | `validation.imageTag` (default `v0.17.0`) | [chart README](../deploy/continuo/README.md#4-values-reference) | 0.2.0 |
| Maintenance mode | continuo starts no run, release, round or schedule change, and lets the work already running finish. | operator | `maintenance.enabled` (default `false`) | [chart README](../deploy/continuo/README.md#4-values-reference) | 0.10.0 |
| Metrics | Every component serves Prometheus metrics, and each Job carries labels that name its run, task and attempt. | operator, platform team | `metrics.port` (default `9464`); scrapers admitted by `metrics.scrapeNamespaceSelector` (default none) | [OBSERVABILITY.md](../deploy/OBSERVABILITY.md) | 0.10.0 |
| Catalog backup | catalog backs up each tenant's graph to the bucket on a schedule and keeps the newest ones, and `catalog-backup` restores one. | operator | `catalog.backup.enabled` (default `true`), `catalog.backup.schedule` (default `0 2 * * *`) and `catalog.backup.keep` (default `7`) | [chart README](../deploy/continuo/README.md#5-catalog-backup-and-restore) | 0.18.0 |
| Dead letters | Every message a component gives up on, or that a slow reader has not read in time, is kept, and an operator can redrive it within 30 days. | operator | always on; streams trimmed with `streamReaper.enabled` (default `true`) and `streamReaper.retention` (default `72h`) | [chart README](../deploy/continuo/README.md#4-values-reference) | 0.10.0 |
| Egress proxy | The chat and remediation reach outside hosts through a proxy that lets through only the hosts on its allowlist. With `networkPolicy.enabled`, every other outbound connection of the two is dropped, except the destinations in `egress.directDestinations` and URLs whose host is an IP address, which they reach directly. | security team | `egress.enabled` (default `true`); more hosts in `egress.allowedDomains` (default `[]`); direct routes in `egress.directDestinations` (default `[]`); the drop needs `networkPolicy.enabled` (default `true`) and a CNI that enforces it | [deploy README](../deploy/README.md#outbound-traffic) | 0.15.0 |
| Network policies | Each pod accepts only the connections the components need. | security team | `networkPolicy.enabled` (default `true`) | [chart README](../deploy/continuo/README.md#3-security-defaults) | 0.1.0 |
| Hardened containers | Every container runs as a user that is not root, with a read-only file system and no extra rights. | security team | always on | [chart README](../deploy/continuo/README.md#3-security-defaults) | 0.2.0 |
| No shell with the warehouse login | Every container of a Job that carries the warehouse login runs one plain command, never a shell, so what it runs is the team's own command or continuo's program. | security team | always on | [dbt image contract](../deploy/dbt-image-contract.md) | — |
| One login per component | Each component signs in to Postgres and Redis as its own login, which reaches only its own data. | security team, platform team | `credentials.postgres` and `credentials.redis.mode` (default `perComponent`) | [CREDENTIALS.md](../deploy/CREDENTIALS.md) | 0.19.0 |
| Credentials as files | Each credential can come from a file, such as one Vault puts in the pod, and a changed database password needs no restart. | security team, platform team | `credentials.delivery` (default `env`) and `credentials.files` (default `{}`) | [CREDENTIALS.md](../deploy/CREDENTIALS.md#hand-the-passwords-to-the-pods) | 0.19.0 |
| A ServiceAccount per component | Each component runs under its own ServiceAccount, which can carry a cloud role and pull secrets. | platform team, security team | `components[].serviceAccount.annotations` (default none) and `imagePullSecrets` (default `[]`) | [chart README](../deploy/continuo/README.md#4-values-reference) | 0.19.0 |
| Job capacity | continuo runs at most a set number of Jobs at once, and more work waits its turn. | operator, platform team | `execution.maxConcurrentJobs` (default `50`) | — | 0.10.0 |
| Finished Jobs deleted | Kubernetes deletes a finished Job and its pod after a set time, since the log is already in the bucket. | operator | `execution.jobTTLMinutes` (default `30`) | — | 0.19.0 |
| Ingress for the ui | The chart can put the ui behind an ingress, with TLS. | platform team | `ingress.enabled` (default `false`) | [chart README](../deploy/continuo/README.md#4-values-reference) | 0.1.0 |
