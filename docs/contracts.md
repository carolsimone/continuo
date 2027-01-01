# Python contracts

A Python node is a table that a script builds. A contract is the small file
that tells continuo everything about that table: who owns it, when it runs,
which script builds it, which tables the script reads, and which columns the
table has.

The file is YAML and follows the
[Open Data Contract Standard](https://bitol-io.github.io/open-data-contract-standard/)
(ODCS) version 3.2.0. That means other tools can read it too, and
[a live folder](#the-live-folder) in your bucket hands them every contract that
is in production.

This page is for the team that writes a Python project. A team that writes a
dbt project reads [dbt nodes](#dbt-nodes) at the end. It covers:

- [the file and its name](#the-file-and-its-name)
- [a full example](#a-full-example)
- [what continuo fills in](#what-continuo-fills-in) and [what it refuses](#what-continuo-refuses)
- [the other two kinds of Python node](#the-other-two-kinds)
- [the CI steps](#the-ci-steps) and [the library version](#the-library-version-ci-must-pin)
- [reading a contract back](#reading-a-contract-back) and [the history](#the-history-of-a-contract)
- [the live folder](#the-live-folder) and [a DataHub recipe](#a-datahub-recipe)
- [the contract bundle](#the-contract-bundle)
- [binding a contract to the company ontology](ontology.md)
- [moving from `contract.yaml`](#moving-from-contractyaml)
- [dbt nodes](#dbt-nodes),
  [the sizes of an enforced dbt contract](#the-sizes-of-an-enforced-dbt-contract),
  [what makes a dbt contract invalid](#what-makes-a-dbt-contract-invalid)
  and [how to check a dbt project in CI](#check-a-dbt-project-in-ci)

A dbt node has a contract too, but no contract file. continuo generates it from
the `manifest.json` of your dbt project and from the tests on the node.
[dbt nodes](#dbt-nodes) says what continuo reads there and what it does with
each part.

## The file and its name

Put one file per node in the `contracts/` folder of your project:

```
contracts/<table>.odcs.yaml
```

When two nodes of one project have the same table name in two schemas, use the
longer name for both:

```
contracts/<schema>.<table>.odcs.yaml
```

The name must match the contract. A contract with `id: analytics.py_daily_kpis`
lives in `py_daily_kpis.odcs.yaml` or in `analytics.py_daily_kpis.odcs.yaml`.
Any other name fails the check, and the message names the two that are allowed.

## A full example

```yaml
# contracts/py_daily_kpis.odcs.yaml
apiVersion: v3.2.0
kind: DataContract
id: analytics.py_daily_kpis
name: py_daily_kpis
version: "0"
description:
  purpose: Daily transaction count and total amount in EUR, rolled up from analytics.daily_transactions.
team:
  name: project-py
customProperties:
  - {vendor: continuo, property: schedule, value: daily}
  - {vendor: continuo, property: criticality, value: SECONDARY}
  - {vendor: continuo, property: script, value: scripts/py_daily_kpis.py}
  - vendor: continuo
    property: readQueries
    value:
      daily: select created_at, amount_eur from analytics.daily_transactions
schema:
  - name: py_daily_kpis
    physicalType: table
    properties:
      - {name: day, physicalType: DATE, required: true}
      - {name: tx_count, physicalType: INTEGER, required: true}
      - {name: total_amount, physicalType: "NUMERIC(12,2)", required: true}
```

What each part says:

| Part | Meaning |
|---|---|
| `apiVersion`, `kind` | Always `v3.2.0` and `DataContract`. |
| `id` | `<schema>.<table>`, in lower case. It is the node's name everywhere in continuo. |
| `name` | The table. You may leave it out. |
| `version` | Any text. continuo ignores it and numbers the versions itself. |
| `description.purpose` | Optional. A sentence about the table. |
| `team.name` | The owner of the node. |
| `schedule` | The schedule the node runs on. |
| `criticality` | `REGULATORY`, `CORE` or `SECONDARY`. |
| `script` | The path of the script that builds the table. |
| `readQueries` | The queries the script reads, by name. Each one is a single `SELECT`. |
| `schema` | One object, with `physicalType: table`, the table name and its columns. |
| `properties` | The columns. There is at least one. `physicalType` is the column's type. `required: true` means the column never holds NULL. |

A path in `script`, and in `assets` below, is relative to the folder you give
`pack` as `--repo-root`. That folder is the project's directory, such as
`projects/project-py`.

The same file may also carry these, when the node needs them:

| Property | Meaning |
|---|---|
| `timeoutMinutes` | How long a task of the node may run, a whole number from 1 to 10,080. Without it, the install's `runs.taskTimeoutHours` applies. |
| `memory`, `cpu` | The memory and the CPU of each Job of the node, such as `8Gi` and `2`. Without them, the size your platform team set applies. See [Memory and CPU for one node](#memory-and-cpu-for-one-node). |
| `modeType` | `replace` (the default), `append` or `upsert`. A `python-csv` node allows only `replace`. Every run of a `replace` node builds the table new from this contract, and continuo then builds the views below it again. See [Views on a Python node's table](#views-on-a-python-nodes-table). |
| `primaryKey: true` on columns, with `primaryKeyPosition` | The key of an `upsert` node. Each key column is `required: true` and is not `DOUBLE PRECISION`. On a `replace` or `append` node the key only describes the data. |
| `extraColumns` | `raise` (the default) or `warn`: what happens when the script returns a column the contract does not declare. |
| `assets` | The paths of files the script reads besides its own code. Your Dockerfile copies each one into the image at the same path. |
| `config` | Table layout, such as indexes. |

The runtime's README describes how each setting changes a run:
[continuo-python-runtime](https://github.com/carolsimone/continuo-python-runtime).

## Views on a Python node's table

Every run of a `replace` node builds a new table from the contract, loads the
rows and puts the table in the place of the old one. So a changed contract, such
as a bigger number or a new column, is in the table after the next run. This
needs an image built on `continuo-python-runtime` 0.26.0 or later. An older one
keeps the table and replaces only its rows.

dbt views on such a table keep working:

- The run of the node also builds the views and materialized views below it, and
  the views on those views. It does this whatever their schedule. Each view is
  built with the image and the login of its own project, so `select *` shows a
  new column.
- On Postgres these views do not exist from the moment the new table is in place
  until they are built again. Until then the page of a view says
  "Missing in production". On Trino and DuckDB the views stay, and can be stale
  until they are built again.
- On Postgres a view that is no node in continuo, such as one made by hand, is
  deleted with the old table. The log of the run names it. On Trino and DuckDB it
  stays.
- An `append` or `upsert` node keeps its table, so its runs build no view.

## Memory and CPU for one node

Each task of a node runs in a Kubernetes Job. Your platform team sets the size
of these Jobs, by the kind of work they do. When one node needs more, such as a
Python script that trains a model, ask for it in the node's own code. Both
settings are optional:

| Setting | What it does | Values |
|---|---|---|
| `memory` | The memory kept free for the Job, and the most it may use. A Job that uses more is killed, and [runs again with twice the memory](#when-a-node-needs-more-memory-than-it-has). | A whole number of `Mi` or `Gi`, from `64Mi` to `1Ti` (`1024Gi`) |
| `cpu` | The CPU kept free for the Job. The Job may use more while nobody else needs it. | A number of cores with at most three decimals (`2`, `0.5`), or thousandths of a core (`500m`), from `50m` to `64` |

In a Python contract they are two properties:

```yaml
customProperties:
  - {vendor: continuo, property: memory, value: 8Gi}
  - {vendor: continuo, property: cpu, value: 2}
```

The project's Dockerfile must then build on the image base of
`continuo-python-runtime` 0.25.0 or later
(`FROM ghcr.io/carolsimone/continuo-python-runtime-<engine>:v0.29.0`). An older
one does not know the two properties, and every run of the project fails when it
loads its contracts.

In a dbt project they are two keys of `meta`. Set them for the whole project, for
a folder or for one model. The model's own value wins:

```yaml
# dbt_project.yml
models:
  +meta:
    owner: finance
    memory: 2Gi
seeds:
  +meta:
    owner: finance
    memory: 2Gi
```

```sql
-- models/fx_transactions_eur.sql
{{ config(meta={'memory': '8Gi', 'cpu': 2}) }}
```

What follows from it:

- Every operation of the node gets the size: a run, its tests, a build and a full
  refresh. So does the build of a seed in a release check. The other Jobs of a
  release check keep the size your platform team set.
- Changing it does not change the node's code version. A release that changes
  nothing else goes live with no validation.
- Your platform team sets the most a team may ask for (`worker.maxJobSize` of
  the chart, `4` cores and `8Gi` by default), for each project. A release with a
  node over it is rejected as `job_size_over_maximum`. The message names every
  such node: `ml.churn_score asks for 32Gi of memory, the maximum for project ml
  is 8Gi. An admin can raise it (worker.maxJobSize)`.
- When the admin raises the maximum, send the same release again. When they
  lower it below what a live node asks for, the node's next task fails, and its
  message says the same.

### When a node needs more memory than it has

When a node's task is killed for its memory, continuo runs it again with twice
the memory. It doubles the memory after each such kill, as long as the task has
retries left, up to the most your platform team allows for the project. With the
default of two retries, a node of `1Gi` gets `2Gi` and then `4Gi`.

This only helps the run that goes on. The next run starts with the node's own size
again and is killed again first. So the run page, the node page and `continuo run
attempts` tell you what to set, also when the task succeeded in the end:

> Try 1 was killed at 1 GiB. Try 2 ran with 2 GiB and used 1.3 GiB. Set
> `memory: 2Gi` on this node.

A task that was killed with the most memory its project can get is not run again.
Its admin can raise the maximum:

> Killed at 8 GiB, the maximum for project ml. An admin can raise it
> (worker.maxJobSize).

A task that failed for another reason runs again with the same memory. A release
check does not run a killed Job again: the release is rejected as
`job_out_of_memory`.

## What continuo fills in

You do not write these. continuo adds them when it reads the file, and the
stored contract holds them:

| Added | Value |
|---|---|
| `project` | The project of the release. |
| `kind` | `python-node`, when you write none. |
| `status` | `active`. |
| `version` | `"0"`. The published files carry the number continuo counted. |
| `physicalName` | The table. |
| `logicalType` on each column | Derived from its `physicalType`: `date`, `integer`, `number`, `string` and so on. |
| `reads` | The tables your read queries name, each as `<schema>.<table>`. |

With the install's ontology switch on, the stored contract of a project the
ontology declares holds more: its `domain`, a link to each thing it is bound to
and what the ontology knows of each bound column. [The company
ontology](ontology.md#what-continuo-fills-in) says what. With the switch off,
continuo stores the contract without its bindings.

For `py_daily_kpis`, the stored contract holds this on top of what you wrote:

```yaml
customProperties:
  - {vendor: continuo, property: kind, value: python-node}
  - {vendor: continuo, property: project, value: project-py}
status: active
schema:
  - name: py_daily_kpis
    physicalName: py_daily_kpis
    properties:
      - {name: day, physicalType: DATE, logicalType: date, required: true}
    customProperties:
      - {vendor: continuo, property: reads, value: [analytics.daily_transactions]}
```

## What continuo refuses

Each row below rejects the release as `invalid_contract`, and the message names
the field. The last row is the one exception: it rejects the release as
`unqualified_reference`.

| Refused | Why |
|---|---|
| `servers`, `tenant`, `contractCreatedTs` | These are facts about the install and the clock. continuo writes `servers` itself, when the operator sets it. |
| A `provenance` property | continuo writes it into the published file. Inside your file it would freeze at the first release. |
| A `project` other than the release's | A contract belongs to one project. |
| A `name`, a `physicalName` or a column `physicalName` other than the real one | A table must not have two names. |
| An `id` with an upper case letter, a non-ASCII one (`Ö`) included | Table names in continuo are lower case. The contract library refuses an ASCII capital. continuo refuses any other, and the message names the file and the id continuo keys the node by. |
| `partitioned: true`, a `partitionKeyPosition` that is not the default | The runtime cannot honour them. |
| `filePath`, `materialization`, `contractEnforced`, `access`, `group`, `deprecationDate`, `freshnessBuildAfter`, `snapshot`, `quoteColumns` | These describe how dbt builds a node. Nothing reads them on a Python node, so a stored one would say something untrue. |
| A continuo property that does not exist | Most often a spelling mistake. |
| An ontology binding of the wrong shape, such as `entity` with a number | The ontology bindings are `entity`, `grain`, `fixed` and `filter` on the table, and `property`, `local` and `aggregate` on a column. continuo checks their shape whether the ontology is on or off. See [the company ontology](ontology.md#writing-a-binding). |
| `assets` on a `python-csv` node | A csv node has no script, so nothing reads the asset. |
| A `NUMERIC(12)` or any other type outside the runtime's list | The runtime must be able to create the column. |
| A read query with two statements | A read is one `SELECT`. |
| A read query that names a table without its schema | continuo must know which table you read to draw the edge. |

Two details of the last rule:

- Write `analytics.daily_transactions`, never `daily_transactions`.
- A name defined by `WITH` hides a table of the same name only inside the part
  of the query where that `WITH` is in scope. Outside it, the name is a real
  table again, and it needs its schema.

Two projects that each declare the same `id` are not refused here: the release
is rejected as `duplicate_table`, which names both projects, and the contract
bundle of that parse holds neither contract.

Everything else that ODCS allows, for example `description.usage`, `domain`,
`tags`, `quality` or a column's `description`, stays in the file as you wrote
it.

## The other two kinds

A `python-csv` node has no script. The runtime loads a csv file from object
storage and writes it as a table. Use `csvSource` and leave out `script`,
`readQueries` and `assets`:

```yaml
# contracts/demo_orders_csv.odcs.yaml
apiVersion: v3.2.0
kind: DataContract
id: analytics.demo_orders_csv
name: demo_orders_csv
version: "0"
description:
  purpose: "Contract-only csv node: loads the demo orders export from object storage"
team:
  name: project-py
customProperties:
  - {vendor: continuo, property: kind, value: python-csv}
  - {vendor: continuo, property: schedule, value: daily}
  - {vendor: continuo, property: criticality, value: SECONDARY}
  - {vendor: continuo, property: csvSource, value: "s3://continuo/static-files/demo/orders.csv"}
schema:
  - name: demo_orders_csv
    physicalType: table
    properties:
      - {name: order_id, physicalType: INTEGER, required: true}
      - {name: customer, physicalType: "VARCHAR(64)"}
      - {name: amount, physicalType: DOUBLE PRECISION}
```

A `python-api` node has a script that fetches its own data, so it has no
`readQueries`. It may name one Kubernetes Secret with `secretRef`. The name
starts with `continuo-api-`:

```yaml
# contracts/fx_eur_usd_rates.odcs.yaml
apiVersion: v3.2.0
kind: DataContract
id: analytics.fx_eur_usd_rates
version: "0"
team:
  name: data-team
customProperties:
  - {vendor: continuo, property: kind, value: python-api}
  - {vendor: continuo, property: schedule, value: daily}
  - {vendor: continuo, property: criticality, value: SECONDARY}
  - {vendor: continuo, property: script, value: scripts/fx_eur_usd_rates.py}
  - {vendor: continuo, property: secretRef, value: continuo-api-fx}
schema:
  - name: fx_eur_usd_rates
    physicalType: table
    properties:
      - {name: rate_date, physicalType: DATE, required: true}
      - {name: rate, physicalType: DOUBLE PRECISION, required: true}
```

| Kind | Needs | Refuses |
|---|---|---|
| `python-node` | `script`, `readQueries` | `csvSource`, `secretRef` |
| `python-csv` | `csvSource` | `script`, `readQueries`, `secretRef`, `assets` |
| `python-api` | `script` | `readQueries`, `csvSource` |

## The CI steps

Your pipeline does these steps, in this order.

1. **Check the contracts.** `continuo-runtime validate contracts --dialect postgres`
   reads the files with the same checks continuo runs at release time. Use
   `--dialect trino` on a Trino install and `--dialect duckdb` on a DuckDB one.
   The step stops at the first file that
   is not valid and prints every problem of that file. Fix the file, then run
   the step again to check the next one. A mistake fails the pull request and
   never reaches a release. A contract that binds to the company ontology is
   checked against it with `--project <name> --ontology <file>` (see
   [the company ontology](ontology.md#checking-bindings-in-ci)).
2. **Build the image** and push it. The image base is
   `ghcr.io/carolsimone/continuo-python-runtime-<engine>:v0.29.0`.
3. **Pack the contracts.** `pack` checks the files again, lints the scripts and
   writes one bundle:

   ```bash
   continuo-runtime pack contracts/ --project project-py --repo-root . \
     --image "$IMAGE" --dialect postgres --out odcs-bundle.json
   ```

   `pack` records which packages the image holds. `--image <ref>` reads the
   list from the image with `docker run`, so the image must exist on the
   machine. `--image-packages <file>` takes a list you saved for that image
   before. Give one of the two, not both.
4. **Upload the bundle** to `s3://<bucket>/<project>/<release_id>/odcs-bundle.json`.
5. **Post the release** with the kind `python`. The `image_tag` is the
   full image reference, used exactly as written.

   ```bash
   curl -s -X POST $API/releases \
     -H "Authorization: Bearer $TOKEN" \
     -H 'content-type: application/json' \
     -d '{
       "release_id": "rel-py-v1",
       "project": "project-py",
       "image_tag": "project-py:v1",
       "image_digest": "sha256:<the digest your registry reported for project-py:v1>",
       "kind": "python",
       "repo": "<your-username>/continuo-demo-docs",
       "commit_sha": "<sha>"
     }'
   ```

6. **Poll** `GET /api/v1/releases/<release_id>` until `terminal` is `true`.

If a contract is not valid, the release is rejected with the reason
`invalid_contract`. One rejection names every contract that failed. For each
one it gives the node, the file and every issue. Each issue reads
`<path>: <message>`, and `; ` joins them. The release page in the dashboard
lists them. continuo does not try to fix this rejection for you.

A read that names a table without its schema is rejected as
`unqualified_reference` instead, and continuo can propose a fix for that one.

## The library version CI must pin

The checks of `validate` and of continuo itself are the same code: the
`continuo-contracts` library. If your CI used a newer copy than your install,
a contract could pass in CI and fail in the release.

To prevent that, continuo refuses a bundle that a newer library wrote. The
release is rejected `invalid_artifact` with the detail
`the bundle was written by continuo-contracts <x> and this install runs <y>:
upgrade continuo, or pin an older runtime`. A bundle from an older library is
always safe.

So pin the runtime in CI to a version whose library is not newer than your
install's. Three places tell you the version:

- The chart's [CHANGELOG](../deploy/continuo/CHANGELOG.md) has a line that
  names `continuo-contracts <version>` every time topology-controller moves to
  another version. continuo's own CI fails a change of that version that has
  no such line.
- The runtime's own CHANGELOG names the library version each runtime release
  carries. `continuo-python-runtime` 0.29.0 carries `continuo-contracts` 0.6.0.
- `GET /api/v1/releases/<id>` has the field `continuo_contracts`: the version
  that read this release's contracts. It is `""` until the parse ends. It is set
  for a rejected release too, so a rejection tells you which version said no.

A part of such an answer, with the other fields left out:

```json
{"release_id": "rel-py-v2", "status": "rejected", "terminal": true,
 "reject_reason": "invalid_contract", "continuo_contracts": "0.6.0"}
```

A dbt project has no bundle from its CI: continuo generates its contracts. Its
CI uses the same library through `continuo-contracts dbt check` (see
[how to check a dbt project in CI](#check-a-dbt-project-in-ci)). Install the
version that the chart's CHANGELOG names for your install.

## Reading a contract back

Three read-only commands ask catalog. `<unique_id>` is `<schema>.<table>`, of a
Python node or of a dbt model, seed or snapshot:

```bash
continuo node data-contract analytics.py_daily_kpis
continuo node data-contract-history analytics.py_daily_kpis
continuo node data-contract-diff analytics.py_daily_kpis 1 3
```

`node data-contract` prints the data contract the node has now, with its ODCS document.
`node data-contract-history` lists the versions, newest first. `node data-contract-diff`
lists the fields where two versions differ.

The node page in the dashboard has a Data contract tab with the same three
views: the data contract as YAML, its versions and the diff of any two. Open it
with `?tab=data-contract`.

## The history of a contract

catalog keeps every version of every contract. Each time a promotion changes a
node's contract, the node gets the next number: 1, 2, 3 and so on. A promotion
that leaves the contract as it was adds nothing. A change back to an earlier
contract still gets a new number, and the history says "same as version N" for
it.

Each version records the release that made it current, the time, and the
version of `continuo-contracts` that read it.

By default catalog keeps every version. To bound it, set
`catalog.contractHistory.retentionDays` in your values file:

```yaml
catalog:
  contractHistory:
    retentionDays: 365
```

`0` (the default) keeps everything. A number above 0, up to 36500, deletes a
version once its promotion is older than that many days. catalog never deletes
the current contract of a node, or the one before it.

A node has a current contract while two things are true:

- the node is live, and
- the newest promotion the live folder was written for carried its contract.

When a node stops having a contract, for example because its model loses its
owner and continuo leaves it out, the next promotion carries no contract for
it. Its file leaves the live folder and the node has no current contract. Its
history stays.

## The live folder

catalog writes the contracts that are in production to your bucket:

```
tenants/<tenant>/contracts/live/<unique_id>.odcs.yaml
tenants/<tenant>/contracts/live/_index.json
```

There is one file for each live node that has a contract. A dbt node has one
too, except an ephemeral model: it makes no table, so it gets no file, but
catalog keeps its contract and its history. catalog rewrites a file only when
its text changes, deletes the file of a node that is no longer live, and writes
`_index.json` last. A promotion that is not newer than the
one the folder already shows rewrites nothing, so a late or repeated promotion
never puts an old contract back.

A published file is the stored contract with these changes:

- `version` is the number catalog counted, as text. It is `"3"` after the third
  change.
- A `servers` entry says where the table lives. It is there only when the
  operator set `contracts.publish.server.host`.
- A custom property `provenance` says which release made this version current:

```yaml
customProperties:
  - vendor: continuo
    property: provenance
    value: {contractHash: "sha256:3f1c...", contentHash: "sha256:91d4...",
            releaseId: rel-77aa0bc-230, promotionSeq: 52,
            promotedAt: "2026-11-27T16:40:12Z", continuoContracts: 0.5.0,
            sourcePath: contracts/py_daily_kpis.odcs.yaml}
```

- A contract that was filled in from the company ontology has one more key in
  `provenance`, `ontologyVersion`: the release of the ontology and the SHA-256 of
  its file, `<release id>@sha256:<hex>`. A contract that no ontology touched has
  no such key.
- When the operator sets `contracts.ontology.baseUrl`, each ontology link of the
  contract (`continuo-ontology:Order`) is the absolute address
  `<baseUrl>/Order`. With no `baseUrl` the links stay as stored. See
  [the company ontology](ontology.md#the-switch).

`_index.json` lists the files and the promotion they belong to:

```json
{"schema_version": 1, "tenant_id": "default", "promotion_seq": 52,
 "release_id": "rel-77aa0bc-230", "written_at": "2026-11-27T16:40:14Z",
 "settings_sha256": "1c9e...",
 "files": [{"unique_id": "analytics.py_daily_kpis",
            "key": "analytics.py_daily_kpis.odcs.yaml",
            "version": 3, "contract_hash": "sha256:3f1c..."}]}
```

An index entry whose file's `servers` entry names another schema than the id's,
such as `Analytics` for `analytics.orders`, also holds that schema as
`"physical_schema": "Analytics"`. The entry of every other file has no such key.
catalog puts a file again when the schema of its `servers` entry changes, even
when only the case changes and the contract does not.

While catalog is part way through a rewrite, the index lists each file it is
about to put or delete with `"version": 0` and an empty `contract_hash`. A file
at version 0 is one that no index vouches for, so wait for the final index.
A rewrite that stops part way leaves those entries, so the next rewrite puts
every one of them again or deletes it.

A rewrite needs the index. If `_index.json` cannot be read (it is not JSON, or
a newer catalog wrote another `schema_version`), every rewrite fails, and
catalog logs an error that names the key. Delete
`tenants/<tenant>/contracts/live/_index.json`: the next rewrite puts every file
again and writes a new index.

catalog does not start a rewrite while a backup or a restore of the tenant's
graph runs; it tries the promotion again once that ends.

### The `servers` entry

The operator sets three values, and every file gets the same entry:

```yaml
contracts:
  publish:
    server:
      host: warehouse.internal.example
      port: 5432
      database: continuo_dbt
```

The file then holds:

```yaml
servers:
  - {server: warehouse, type: postgres, host: warehouse.internal.example, port: 5432, database: continuo_dbt, schema: analytics}
```

- `type` is `postgres`, `trino` or `duckdb`. It comes from `validation.engine`, and you do
  not set it.
- `schema` is the schema the node is declared in, the one dbt and continuo
  build the table in, in the topology's spelling. A schema declared with
  capitals, such as `Analytics`, keeps them here, while the contract's `id` stays
  in lower case (`analytics.orders`). catalog reads it from the topology
  artifact of the promotion it rewrites the folder for, so a file names it from
  its first write, and a schema that changes only in case is published with the
  promotion that changes it. A node that no promotion's topology has reached has
  no declared schema, and its entry takes the part of the id before the table
  name. Where the two spellings are the same, as they are for
  every node declared in a lower-case schema, the entry reads as it would from
  the id.
- On Trino, `database` fills the field `catalog` of the entry. Set it
  explicitly. When it is empty, continuo uses `validation.warehouseDatabase`,
  and that is the name of a Postgres database.
- On DuckDB, `host`, `port` and `database` name the Postgres that holds the
  DuckLake catalog. ODCS's `duckdb` server takes no `host` or `port`, so the
  entry holds the three in its `database`, the path DuckDB attaches the lake
  with: `{server: warehouse, type: duckdb, database: "ducklake:postgres:dbname=lake host=lake-catalog.internal port=5432", schema: analytics}`.
- With no `host` (the default), no file has a `servers` entry.
- With a `host`, `port` must be a whole number from 1 to 65535. Otherwise the
  chart does not render and catalog does not start.

When catalog starts with other settings than it last used, it rewrites every
file. While the catalog pods roll after a change of these settings, a pod still
on the old settings can rewrite the folder after the new pod starts. Those
files keep the old entry. The next promotion, or the next catalog start,
rewrites every file again.

### Access

An outside tool needs read access only. Give it `s3:GetObject` and
`s3:ListBucket` on `tenants/<tenant>/contracts/live/`. catalog's own role needs
`s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` and `s3:ListBucket` on the
same prefix. The chart's README has the full table ("S3 access").

If catalog cannot write a file, the series
`continuo_catalog_live_contract_writes_total{outcome="failed"}` rises and
catalog tries the promotion again. [OBSERVABILITY.md](../deploy/OBSERVABILITY.md)
has an alert rule for it.

## A DataHub recipe

DataHub's `odcs` source reads ODCS files from `s3://` paths. Point it at the
live folder:

```yaml
source:
  type: odcs
  config:
    path: s3://<bucket>/tenants/default/contracts/live/*.odcs.yaml
    aws_connection:
      aws_region: eu-central-1   # the region of your bucket
```

What to expect:

- DataHub needs a version of its `odcs` source that accepts `apiVersion: v3.2.0`.
  The documentation of DataHub 1.8.0 says it does. A file whose version the
  source does not list is skipped with a warning.
- DataHub binds each schema entry to its table through `servers`. With no
  `servers` entry, DataHub leaves the file unbound. Set
  `contracts.publish.server.host` to bind them.
- DataHub shows its own `odcs.*` keys only. The continuo custom properties,
  such as `provenance`, do not reach it.
- A `quality` rule becomes an assertion in DataHub, and a link in
  `authoritativeDefinitions` becomes a link.
- DataHub reads the owner from team members. continuo writes `team.name` and no
  members, so DataHub shows no owner.
- DataHub skips a file above 5 MB.

## The contract bundle

Every release that passes also writes one document with all of its contracts:

```
tenants/default/topologies/<release_id>/contracts.json.gz
```

It holds the contract of every dbt model, seed and snapshot and of every Python
node of the release. It is canonical JSON, compressed with gzip. The events that
announce a release carry its URI and its SHA-256. It is written once and never
changes. Its `ontology` value is `null` unless the install's ontology switch is
on, and otherwise names the ontology the release used and lists what the check
found that did not reject the release (see
[the company ontology](ontology.md#where-to-read-the-result)).
[Reading releases from continuo](read-contract.md) says which of its fields a
tool may rely on.

## Moving from `contract.yaml`

A Python project releases with the kind `python`, one ODCS file per node.
continuo reads no `contract.yaml`, the one file for the whole project that
older projects kept.

To move a project, convert the files, change the CI steps above, and post with
the kind `python`. Every field of a `contract.yaml` has a place in the
`.odcs.yaml` file:

| In `contract.yaml` | In the `.odcs.yaml` file |
|---|---|
| `schema` and `table` | `id: <schema>.<table>` and the name of the schema object |
| `owner` | `team.name` |
| `kind` | the property `kind` |
| `schedule`, `criticality`, `script`, `secret_ref`, `assets`, `config` | the property with the same name, `secretRef` for `secret_ref` |
| `timeout_minutes` | the property `timeoutMinutes` |
| `mode_type`, `extra_columns` | the properties `modeType` and `extraColumns` |
| `reads` of a `python-node` | the property `readQueries` |
| `reads: {csv: <uri>}` of a `python-csv` node | the property `csvSource` |
| `output_columns`, with `type` and `nullable: false` | `properties`, with `physicalType` and `required: true` |
| `primary_key` | `primaryKey: true` and `primaryKeyPosition` on those columns |

Copy each read query, type and script path as it is. The code fingerprint of
a node does not change, so the move leaves it as it was.

## dbt nodes

Every dbt model, seed and snapshot that continuo keeps has an ODCS contract.
You do not write it. continuo generates it from your dbt project each time you
post a release, from the node's entry in `manifest.json` and from the dbt tests
on the node. A dbt test has no contract, and neither has an `unknown-external`
table.

Everything continuo knows about a dbt node comes from your dbt project. When
you post a release, continuo runs `dbt compile` in your
image and reads two files from that compile:

- `manifest.json`, which dbt writes. It holds every node of your project, its
  SQL, its config and its `meta`.
- `compile-extras.json`, which continuo's own script writes beside it in the
  same compile Job. It holds what the manifest leaves out: each seed's file
  hash, its CSV header and its column types, the `flags:` block of
  `dbt_project.yml`, and the versions of the dbt packages in your image.
  [deploy/dbt-image-contract.md](../deploy/dbt-image-contract.md) says what the
  compile Job needs from your image.

continuo uses what it reads in two ways:

- The **contract** of a node holds its facts: who owns it, when it runs, how
  long a task may take, how dbt builds it and which columns it has. The
  `continuo-contracts` library writes it from the node's `meta`, tags, config,
  columns and tests.
- The **code** of a node is its SQL, its config, the macros it uses and, for a
  seed, its file. continuo fingerprints it (see
  [the code version](#the-code-version-of-a-dbt-node)) and finds the edges of
  the graph in the compiled SQL.

The topology of a release says what the contracts say. A node's name, table,
relation, kind, project, schedule, task timeout, materialization and file come
from its contract, and so do the owner and the criticality it carries. Its SQL,
config, hashes and edges come from the manifest and the SQL.

The table below puts a Python contract next to a dbt node. Each row is one fact
continuo needs, and where it comes from for each kind of node.

| Fact | Python contract | dbt node |
|---|---|---|
| The node's name | `id` | `<schema>.<name>` of the manifest node, in lower case, which is the contract's `id` |
| The table it writes | the table of `id` | the node's `alias`, or its `name` when it has no alias: the `physicalName` of the contract's schema object |
| Owner | `team.name` | `meta.owner`, as `team.name` |
| Schedule | `schedule` | the first tag, as `schedule` |
| Criticality | `criticality` | `meta.criticality`, as `criticality` |
| Task timeout | `timeoutMinutes` | `meta.timeout_minutes`, as `timeoutMinutes` |
| Memory and CPU | `memory`, `cpu` | `meta.memory` and `meta.cpu`, as `memory` and `cpu` |
| The tables it reads | `readQueries` | the compiled SQL (`compiled_code`), and the reads you declare, as the property `reads` |
| Its columns | `properties` | the `columns` the node declares, as `properties` |
| The code continuo fingerprints | the script, its shared code and the contract's code fields | SQL, macros, config and seed files (see [the code version](#the-code-version-of-a-dbt-node)) |

`meta` here means the node's `config.meta`. dbt fills it from
`dbt_project.yml`, the folder and the model itself, so a key set on the model
wins over the same key set for the whole project.

### What the contract holds

The README of `continuo-contracts` (section `dbt`) lists every field. These are
the main ones:

| From the node | In the contract |
|---|---|
| `meta.owner` | `team.name` |
| `tags`, in the order dbt lists them | `tags`. The first tag is also the property `schedule`, which a dormant node does not have |
| `meta.criticality`, `meta.timeout_minutes`, `meta.memory`, `meta.cpu` | the properties `criticality`, `timeoutMinutes`, `memory` and `cpu` |
| `config.materialized`, with `unique_key` and `incremental_strategy` when set and `on_schema_change` when it is not `ignore` | the property `materialization`. The schema object's `physicalType` is `view` for a view, `ephemeral` for an ephemeral model and `table` for any other node |
| The project, `original_file_path` and the resource type | the properties `project`, `filePath` and `kind` (`dbt-model`, `dbt-seed` or `dbt-snapshot`) |
| `description` | `description.purpose` |
| `meta.continuo.readers` and `config.grants` | `roles` |
| `config.contract.enforced`, `access`, `group`, `deprecation_date` and `freshness.build_after` | the properties `contractEnforced`, `access`, `group`, `deprecationDate` and `freshnessBuildAfter` |
| A snapshot's `strategy`, `unique_key` and the like | the property `snapshot` |
| A seed's `quote_columns` | the property `quoteColumns` |
| `columns` | `properties`: the name, the description, the tags, the declared type (`physicalType`) with the logical type derived from it, and `classification` from `meta.continuo.classification`. A model's `primary_key` sets `primaryKey` on its columns |
| The dbt tests of the node | `quality` rules on the column or the table. A `not_null` test also marks its column `required`, and a `unique` test marks it `unique`, when the test is strict: severity `error`, no `where`, and dbt's default `warn_if`, `error_if` and `fail_calc`. A strict `relationships` test adds a relationship. Any other test is a `custom` rule |

A field with no value is left out. An empty `meta.timeout_minutes` (`""`, `[]`
or `{}`) is no timeout, an empty `meta.memory` or `meta.cpu` asks for nothing,
and an empty `meta.criticality` is `SECONDARY`.

A `relationships` test points at another node or a source. When the manifest
holds that target neither among its nodes nor among its sources, the test is a
`custom` rule that keeps its `to` and `field`, and the node is still valid. That
happens to a test that points at a `local_stub` model in a manifest stored
without its stubs, as the baseline uploader `dbt/dbt_upload` stores it. continuo
logs one warning per release with the number of such tests. A target the
manifest holds gives a relationship, even when continuo leaves that target out,
as it does a `local_stub` model.

### Which nodes continuo keeps

continuo looks at every entry of the manifest's `nodes`:

| dbt resource | In continuo |
|---|---|
| model | a `dbt-model` node |
| seed | a `dbt-seed` node |
| snapshot | a `dbt-snapshot` node |
| test | a `dbt-test` node, but only when it tests a model, seed or snapshot that continuo keeps |
| anything else, such as an analysis or a hook | no node |

continuo leaves out a model, seed or snapshot when one of these is true; it is
then an excluded model. It checks them in this order:

1. It has no `meta.owner`, or the owner is empty.
2. One of its tags is `local_stub`.
3. It comes from an installed dbt package (one your `packages.yml` names) and
   has no tag.

An excluded model does not fail the release, and it has no contract. continuo
logs it and counts it in `continuo_topology_release_excluded_models`, with the reason
`no_owner`, `local_stub` or `installed_package`.

Which project a node belongs to is the first part of its dbt `fqn`, with `_`
written as `-`. The release's project is the manifest's `metadata.project_name`,
written the same way, or the project the release names when the manifest has none.

A node of an installed package that has an owner and a tag is not left out.
It rejects the release as `invalid_artifact`, because a project's release
holds only its own nodes. A manifest where no node is kept
rejects the release as `invalid_artifact` too.

A model or snapshot with an owner and no tag is a dormant node. It has no
schedule, and you run it by hand. A release checks it like any other model. A
seed with no tag takes the schedule `seed`. Rule 4 of
[the four rules a dbt project must follow](run-projects-in-continuo.md#the-four-rules-a-dbt-project-must-follow)
explains dormant nodes, packages and `local_stub` in full.

A test writes no table. Its name in continuo is dbt's own `unique_id`, which
starts with `test.`. A test needs no owner and no tag, and no schedule runs
it. During validation, continuo checks the test's compiled SQL against the
release's new tables, so a test that names a column the release dropped
rejects the release. Each test also adds one to the `test_count` of each node
it tests, and so does each unit test of a model.

### The name and the table

A dbt node's name in continuo is `<schema>.<name>`, in lower case, and it is the
contract's `id`. `<schema>` is the schema dbt worked out for the node, after
your `generate_schema_name`. `<name>` is the node's `name`. A versioned model is
`<schema>.<name>.v<version>`, so each version is a node of its own.

A schema you declare with capitals, such as `Analytics`, is lower case in the
node's name and the contract's `id`, so the node is `analytics.orders`. The
topology's schema keeps your spelling, `Analytics`, because dbt builds the
table under it, and the release check builds its empty table from there. The SQL of the
readers names the schema the way dbt wrote it, and continuo finds the node. The
`servers` entry of the node's published file names `Analytics` too, so an
outside tool binds the file to the table that exists.

continuo writes the schema and the name in lower case one at a time, while the
library writes `<schema>.<name>` in lower case as one string, so the contract's
`id` must come out the same both ways. It does not for a capital Greek `Σ` in
the wrong place: a schema that ends in one, such as `DATAΣ` before the table
`Orders`, is `dataς` on its own and `dataσ.orders` as one string. Such a node
rejects the release as `invalid_contract`, and the rejection names both names.
Rename the schema or the table. The check you run in CI does not find it.

The table the node writes is its `alias` when it has one, and the contract keeps
it as the `physicalName`. Another node's SQL reaches it through that table. Two
nodes that write the same table are rejected as `duplicate_table`. So are two
nodes with one contract id, in one project or in two: the release is published
with neither contract in the bundle, and release-controller rejects it.

### Owner, schedule and the other `meta` keys

These keys of `meta`, and the tags, matter most:

| Key | What continuo does with it |
|---|---|
| `meta.owner` | It must be there and not empty, or the node is left out. It is the contract's `team.name`. |
| First tag | The schedule the node belongs to, with no whitespace and at most 50 characters. A schedule runs on its own only once you give it a cron. |
| `local_stub` tag | The node is left out. |
| `meta.timeout_minutes` | How long a task of the node may run: a whole number from 1 to 10,080. Any other value rejects the release as `invalid_contract` and names the node and the field. An empty value is no timeout. See [Declare the task timeout of a node](run-projects-in-continuo.md#declare-the-task-timeout-of-a-node). |
| `meta.memory`, `meta.cpu` | The memory and the CPU of each Job of the node. A value that cannot be read rejects the release as `invalid_contract` and names the node and the field. An empty value asks for nothing. See [Memory and CPU for one node](#memory-and-cpu-for-one-node). |
| `meta.criticality` | `REGULATORY`, `CORE` or `SECONDARY`. A missing or empty value is `SECONDARY`. Any other value rejects the release as `invalid_contract` and names the node and the field. |
| `meta.continuo.reads` | A list of tables the node reads that its SQL does not name, each `<schema>.<table>`. See [the tables a node reads](#the-tables-a-node-reads). |
| `meta.continuo.readers` | The roles that read the node. Each one is a role with read access in the contract. |

### Materialization

continuo reads the node's `config.materialized`, keeps it on the node and writes
it into the contract. dbt writes it for every node. A manifest entry without it
is an invalid contract that names the node.

- `ephemeral`: dbt writes no table. It pastes the model into each reader as a
  `WITH` part named `__dbt__cte__<name>`. continuo sees that part and makes the
  ephemeral model an upstream of the reader, when both are in the same project.
- `view` and `materialized_view`: when a seed load creates the seed's table again,
  continuo rebuilds the views and materialized views below that seed in the
  same run. It walks through ephemeral models on the way.
  [Seeds that change](run-projects-in-continuo.md#seeds-that-change) has the
  details, and it covers a seed's `full_refresh` setting, which continuo also
  reads.
  The same holds below a Python node whose `modeType` is `replace`, after each
  of its runs: see [Views on a Python node's table](#views-on-a-python-nodes-table).
- Every materialization is part of the node's config, so changing it changes
  the node's code version.

### The tables a node reads

continuo does not use dbt's `ref()` graph. It reads each node's compiled SQL
with sqlglot, in the SQL dialect of your warehouse, and lists every table the
SQL names. When some node builds that table, the reader depends on that node.
That is why a raw name such as `analytics.fx_transactions_eur` works across two
projects, where `ref()` cannot. The rules:

- Every table needs its schema. A table named without one rejects the release
  as `unqualified_reference`, and continuo can propose a fix. `ref()` and
  `source()` normally compile to a name with a schema.
- A name defined by `WITH` hides a table of the same name only where that
  `WITH` is in scope, as for a Python read query.
- A read of the node's own table is not a dependency.
- A function called with a schema, such as `pg_catalog.generate_series(1, 3)`,
  is not a table.
- continuo matches a table by schema and name. A catalog or database in front
  of them does not change which node it is.
- SQL that the parser cannot read rejects the release as `invalid_sql`.

A table that a node reads and no node builds becomes a node of type
`unknown-external`: `<schema>.<table>`, with no project, no schedule and no
code. A table you read with `source()` usually ends up as one. continuo never
runs it. The warehouse's own tables never become nodes: `information_schema`
and every `pg_` schema on Postgres, `information_schema` and the `system`
catalog on Trino, and `information_schema`, `pg_catalog` and the `system` and
`temp` catalogs on DuckDB. The table of a left-out model becomes an `unknown-external`
node when another node reads it. The table of a dormant model does not, because
a dormant model counts as built.

The contract lists the tables the node reads: the tables its compiled SQL
names, except the warehouse's own tables, and the tables you declare in
`meta.continuo.reads`. Each is written `<schema>.<table>` in lower case, sorted
and listed once, in the property `reads` of the contract's schema object. A
table or a declared read that cannot be written that way, such as a quoted name
with whitespace or a dot, makes the contract invalid and names the table.

### Columns

The contract of a model or snapshot lists the columns the node declares: the
`columns` of its YAML, in the order dbt gives them. A snapshot's contract also
lists the columns dbt adds to its table (`dbt_scd_id`, `dbt_updated_at`,
`dbt_valid_from` and `dbt_valid_to`, and `dbt_is_deleted` with `hard_deletes:
new_record`) unless the snapshot declares them. A node that declares no column
has none in its contract.

When a model enforces its dbt contract (`contract: {enforced: true}`), its
declared columns and its model constraints are also part of its code version.
Each declared column counts with its name, `data_type`, constraints and `quote`.
A release check also compares the declared sizes with the ones the model's SQL
gives (see [The sizes of an enforced dbt contract](#the-sizes-of-an-enforced-dbt-contract)).

A seed's contract lists the columns its YAML declares, with the type of
`config.column_types` when the seed sets one. The compile also writes the seed's
CSV header in file order and its column types to `compile-extras.json`.
continuo uses them to tell a change of columns from a change of rows, which
decides how the seed loads again (see
[Seeds that change](run-projects-in-continuo.md#seeds-that-change)). Without an
entry for the seed in `compile-extras.json`, the seed has no column list in the
topology.

**A seed's declared columns must be its CSV header.** The release compares the
two lists, in both directions, by exact name, and the order does not matter. A
column that is in the header and not declared, and a column that is declared and
not in the header, each reject the release as `invalid_contract`. The rejection
names the seed and each column:

```text
seed.shop.countries: name is in the CSV header but not declared; code is declared but not in the CSV header
```

- `ID` and `id` are two columns. A seed that declares no column is rejected for
  every column of its header.
- One rejection names every problem of a seed, the contract's own issues first.
- The release reads the header from `compile-extras.json`. The
  [check you run in CI](#check-a-dbt-project-in-ci) reads the CSV file of your
  project and words the same lines.
- A seed that `compile-extras.json` does not name has no known header, and the
  release does not compare it. That happens when the compile wrote no
  `compile-extras.json`, or when it leaves the seed out. continuo keeps the seed
  and logs one warning per release, with the number of such seeds in each
  project.

### The sizes of an enforced dbt contract

When a model enforces its dbt contract, dbt creates the model's table with the
types of the contract, not with the types the SQL gives. So a column can be too
small for its own SQL, and nothing fails until a run loads the first value that
does not fit. A release check finds such a column before the release goes live.
For each `table` and `incremental` model it builds from its code, it compares
what the SQL gives with what the contract has:

| The SQL gives | The contract has | Result |
|---|---|---|
| a larger size: `varchar(50)`, `decimal(12,2)` | `varchar(10)`, `decimal(5,2)` | the release is rejected |
| a text with no size, as `upper(code)` gives on Postgres | `varchar(10)` | a warning |
| a number with no known size, as the `sum()` of a decimal gives | `decimal(12,2)` | a warning |
| the same number | the largest size, `decimal(38,2)` | passes |
| a number that only has more decimals, as `amount * 0.19` gives on Trino | `decimal(12,2)` | a warning: the table keeps rounded values |
| an `integer` or a `double precision`, on Postgres | `smallint`, `real` | a warning |
| an equal or a smaller size: `varchar(2)` | `varchar(10)` | passes |

- A number is larger when it has more digits before the point. `decimal(12,2)`
  has ten, and `decimal(5,2)` has three.
- A number has no known size when its type has none, as a `sum()` on Postgres, or
  when it has 38 digits, as a `sum()` on Trino and DuckDB. Those engines store no
  number with more digits, so 38 says nothing about the values.
- A number with more decimals is rounded when it is loaded. Rounding gives the very
  largest values one more digit, so those still fail: in a `decimal(12,2)`,
  9999999999.9999 would become 10000000000.00.

**A rejection** has the reason `validation_failed`. The release page shows, at the
model that failed, one line for each column:

```text
payments.code: the SQL gives varchar(50), the contract allows varchar(10). Make the size in the contract 50, or remove the size. Do not cast: a cast cuts long values without an error.
```

**A warning** never stops a release. It says what may fail a later run and what
to change:

```text
by_country.total: the SQL gives a number with no size, the contract allows decimal(12,2). Write decimal(38,2) in the contract.
```

A rejected model, and a model with warnings, has 10 such lines at most. For more
columns, the last line only names the others, up to 50 of them.

You find the warnings of a release on its page, with
`continuo release warnings <release-id>`, and in `warnings` of
`GET /api/v1/releases/{id}`.

Change the contract as the message says. Do not cast a text to make it fit.
Postgres and Trino cut a long text in a cast and give no error, so the run
succeeds and the table holds wrong data.

What else to know:

- A release check also builds each node below a changed one, so it compares those
  too. When you make a column larger in one model, the release can be rejected for
  the contract of a model below it, which you did not change. The message names
  that model and its column.
- On DuckDB, dbt itself refuses each number whose size is not the one in the
  contract, a smaller one too. So the release is rejected for every number of the
  table above whose size differs. A line in front of dbt's message says what to do,
  such as `Write decimal(38,2) in the contract.` for a `sum()`.
- Iceberg and DuckLake keep no text size, so every text fits there.
- dbt itself refuses a column whose type is of another kind, such as a text for a
  number, on every warehouse.
- Dates, times, booleans, arrays and rows are not compared.
- A view, and a model that does not enforce its dbt contract, get the types of
  their own SQL, so there is nothing to compare.
- Some SQL only dbt's own session can read: SQL that needs a `sql_header`, the
  `search_path` of your profile, a database your profile attaches or a file of your
  project. continuo does not compare it, and the log of the node's check says so.
- continuo asks in a session of its own. When your SQL names a table without its
  schema, that session can find another table of the same name, with other sizes.
  `ref()` and `source()` always write the schema.

### The code version of a dbt node

Each node has a code version, its `content_hash`. continuo uses it to tell
which nodes a release changes. A changed node, and every node below it, is
built again in the release's validation. A seed whose code version changes is
loaded again after the release is promoted. catalog keeps the history of each
node's code versions.

These change a node's code version:

- The node's SQL file. Only line endings and blank space at the very start and
  end of the file are ignored.
- Its compiled SQL. So does anything that changes what `dbt compile` writes: a
  `var()`, an `env_var()`, a `ref()` that points somewhere else, or an
  ephemeral model it pastes in.
- A seed's CSV file, byte for byte.
- A macro that you or a package wrote and that the node's build reaches.
  dbt's own built-in macros do not count.
- A dbt function the node calls.
- A model's unit tests.
- The parts every build of your project runs: `on-run-start` and `on-run-end`
  hooks, your project's `generate_schema_name` and `generate_alias_name`, and
  the `flags:` block of `dbt_project.yml` when it is not empty.
- The schema and the table the node writes.
- Every key of the node's `config` except `access`, `description`, `docs`,
  `freshness`, `grants`, `group`, `meta` and `tags`. So `materialized`,
  `unique_key`, `full_refresh`, `pre_hook`, `post_hook` and the rest all count.
- The declared columns and constraints of a model whose dbt contract is
  enforced.

These do not change it:

- `meta` keys, `owner`, `criticality`, `timeout_minutes`, `memory` and `cpu`
  among them, and tags.
- `description`, `docs`, a column's description, `grants`, `access`, `group`
  and `freshness`.
- The values that change on every compile: dbt's invocation id, the time the
  compile started, and the node's database name. continuo replaces them with
  fixed text before it hashes.

So a node whose only change is a `meta` key or a tag is not built again in
validation. There are two exceptions. A `meta` value your SQL reads changes
the compiled SQL. A tag you set in the SQL file's own `config()` line changes
the SQL file. The contract of such a node does change: a new owner, tag or
`meta` value gives the node a new contract version in catalog.

The setting `contract: {enforced: true}` is a dbt setting, and it stays in the
node's config and in the contract as `contractEnforced`. Only a model folds its
declared columns and constraints into the code version, because dbt (1.12.0b1
with the postgres adapter) builds a model's table from them. dbt ignores the
setting on a seed. dbt does not support a contract on a snapshot: it enforces the
contract on the snapshot's first run and fails every later run. So a snapshot
with `contract.enforced: true` is an invalid contract (see
[What makes a dbt contract invalid](#what-makes-a-dbt-contract-invalid)), and the
code version never has to fold a snapshot's declared columns or constraints.

A seed's file hash comes from `compile-extras.json`. When that file has no
entry for the seed, continuo uses dbt's own checksum instead. For a seed over
1 MiB, dbt's checksum is only the file's path, so a change of rows does not
change the code version. continuo logs a warning for each such seed.

`compile-extras.json` must be valid. A file that is not JSON, has another
`version`, names another project, or holds a value of the wrong type rejects
the release as `invalid_artifact`.

The code bundle of each release (`code-bundles/<release>/bundle.json`) holds
each dbt node's SQL, compiled SQL, config and the four parts of its code
version. [Reading releases from continuo](read-contract.md) says which of its
fields a tool may rely on.

### Where a dbt contract goes

The contract bundle of a release holds the contract of each dbt node the release
keeps, with the family `dbt`, beside the Python ones. For a dbt node, `source.path`
is its `original_file_path`, and `source.sha256` is the SHA-256 of the manifest
fields the contract was generated from, not of a file.

catalog keeps every version of a dbt contract as it does for a Python one.
`continuo node data-contract <unique_id>` and the Data contract tab of the node page
show it. The [live folder](#the-live-folder) has one file for each dbt model, seed
and snapshot, except an ephemeral model. A dbt test and an `unknown-external`
table have no data contract. Their Data contract tab says `This node has no data
contract. A dbt test and an unknown-external table have none.`, and
`continuo node data-contract <unique_id>` answers `not_found` (exit 3).

Your dbt project, its YAML and its SQL, is where these facts live. To change a
contract, change the project and post a release.

### What makes a dbt contract invalid

A dbt contract is invalid when the library cannot generate it or when it fails
its checks. The release is then rejected as `invalid_contract`. One rejection
names every invalid contract of the release, dbt and Python together. For each
one it gives the node, its file and every problem, joined with `; `. A problem
of the contract itself reads `<path>: <message>`:

```text
customProperties[3].value: `criticality` is 'high', it must be one of REGULATORY, CORE, SECONDARY
```

The other problems read differently. A field the library cannot read starts
with the node's id (`model.shop.orders: tags must be a list of strings, got
str`). A table or a read that cannot be listed starts with `compiled SQL:` or
`reads:`. A seed-header problem reads like `name is in the CSV header but not
declared`, and the detail of such a seed starts with the seed's manifest id.

These make a dbt contract invalid:

- A `meta.criticality` other than `REGULATORY`, `CORE` or `SECONDARY`.
- A first tag with more than 50 characters or with whitespace in it.
- A `meta.timeout_minutes` that is not a whole number from 1 to 10,080, such as
  `30.0` or `"30"`.
- A `meta.memory` that is not a whole number of `Mi` or `Gi` from `64Mi` to
  `1Ti`, or a `meta.cpu` that is not a number of cores or thousandths of a core
  from `50m` to `64`.
- A `meta.owner` that holds only whitespace. An empty one leaves the node out.
- A schema with whitespace, a dot or a slash in it.
- A manifest entry with no `config.materialized` or no `original_file_path`. dbt
  always writes both.
- A field of the node in a shape the library cannot read, such as `tags` that is
  not a list of text, a `meta.owner` that is not text, a column's `data_type`
  that is not text, or a `deprecation_date` that is not written `YYYY-MM-DD`.
- A table that the compiled SQL names, or a read that the node declares, that
  cannot be written `<schema>.<table>`.
- A seed whose declared columns and CSV header differ (see
  [Columns](#columns)).
- A snapshot with `contract: {enforced: true}`. dbt does not support a contract
  on a snapshot: it enforces it on the first run and fails every later run.
  Remove the flag.
- An ontology binding of the wrong shape in a node's `meta.continuo` or in a
  column's, such as `entity: 42`. This is so whether the ontology is on or off
  (see [the company ontology](ontology.md#writing-a-binding)).

Other faults are not about one contract. A manifest that is not valid JSON, a
`metadata.project_name` that is not text, a test whose links to its nodes are
not lists of text, a kept node or test with no `fqn`, a node that is not an
object, a `compiled_code`, `raw_code` or `database` that is not text, a
`depends_on` that is not an object, a `nodes` that is null, a macro, function or
unit test entry that is not an object, and text that UTF-8 cannot encode, such as
a lone surrogate, reject the release as `invalid_artifact`. A
defect in the `continuo-contracts` library itself ends the release as
`internal`: continuo does not blame your project for it.

continuo does not try to fix an `invalid_contract` rejection for you.

### Check a dbt project in CI

Your CI can ask what continuo will make of a dbt project before a release does.
Install `continuo-contracts` in a Python 3.14 environment of its own (the version
your install's CHANGELOG names), and run the check on the project folder:

```bash
continuo-contracts dbt check projects/finance --dbt .venv-dbt/bin/dbt
```

The check never imports dbt. It runs the `dbt` program you name with
`--dbt` (the `dbt` on `PATH` when you name none) as a new process, so dbt can
run on another Python than the check does. It runs `dbt parse`, which needs no
warehouse. A profile that reads `env_var('NAME')` with no default gets the text
`continuo-lite-check` when `NAME` is not set.

With the manifest that `dbt parse` wrote, it does what the release does with each
model, seed and snapshot:

1. It leaves out the nodes that continuo leaves out.
2. It checks that each node it keeps belongs to the project (see `--project`
   below).
3. It generates the contract of each node it keeps, and checks it.
4. It compares each seed's declared columns with the first row of the seed's CSV
   file in your project folder.

With `--ontology <file>` it also reads the bindings of each contract against the
company's ontology file (see
[the company ontology](ontology.md#checking-bindings-in-ci)). Without it, it
checks no binding against an ontology.

It prints a line for each thing it finds. A line is `INFO` for a node that is
left out, for a dormant node and for a seed of an installed package, and `ERROR`
for a problem. A node with several problems gets one line for each, and a node
with nothing to say gets no line. The lines go to the error output. Each starts
with its level and then reads `<manifest node id>: <message>` (the message alone
for a line about the whole project):

```text
INFO LITE CHECK. Passing it does not guarantee that continuo will create this project's contracts at release time.
ERROR seed.finance.seed_operational_costs: cost_date is in the CSV header but not declared
INFO What only the release does:
INFO   dbt runs in the team's image: continuo compiles the project in the team's own image, and CI can run another dbt version.
...
INFO LITE CHECK. Passing it does not guarantee that continuo will create this project's contracts at release time.
```

The command exits with 0 when no line is an error. It exits with 1 when a line is
an error or `dbt parse` fails, and with 2 when it cannot run, for example when no
`dbt` program is found. With `--json`, the standard output holds one document:
`lite`, `ok`, `project`, `lines` and `contracts`, the `contract_hash` of each
valid contract by contract id. With `--manifest <file>`, it reads a
`manifest.json` you built already and runs no dbt, and it still reads the seeds'
CSV files from the project folder.

`--project` is the name of the project the release names. Without it, the
check takes the folder's name, with `_` written `-`. The check compares the
project of each node it keeps with it, as the release does, and a node of
another project is an error line: the release rejects such a manifest as
`invalid_artifact`. So when the folder is not named after the project, pass
`--project`:

```bash
continuo-contracts dbt check dbt/finance_project --project finance --dbt .venv-dbt/bin/dbt
```

`--project` is also the release's project when the manifest names no project.

The check is lite: a run with no error does not promise that the release
creates the project's contracts. It prints that sentence first and last, and it
lists what only the release does between them:

- dbt runs in your image at release time, and CI can run another dbt version.
- The release parses every project of the estate. The checks that need the
  contracts of other projects, such as duplicate relations, are not in the lite
  check.
- The release adds the tables that a node's compiled SQL names to the reads the
  node declares. `dbt parse` compiles nothing, so the contract of the lite check
  lists only the declared reads, and its hash differs from the release's for a
  node whose SQL names another table.
- The install runs the `continuo-contracts` version its chart names, and your CI
  can pin another.
- `servers` and absolute links exist only in published files.
- The list ends with the install's ontology. With the ontology switch on, the
  release checks each binding against the ontology the install runs. The lite
  check reads the file `--ontology` names, which can differ, and without
  `--ontology` it checks no binding.

Two more differences concern seeds. The lite check reads the CSV file, and the
release reads the header from `compile-extras.json`. The lite check does not
compare the header of a seed of an installed package. The release compares it
when `compile-extras.json` names the seed.

Run the check on every pull request of a dbt project, and fix every error line,
seed headers included, before you release.

Before you upgrade continuo, run the check with the version the new chart's
CHANGELOG names, and release and promote each fix on the version you run now.
A release parses the production manifest of every project, not only the one it
changes. So after the upgrade, one project with an invalid contract rejects the
release of every other project, and two such projects block each other's fix.
If you upgraded first, go back to the chart version you ran before, release and
promote the fixes, then upgrade again.
