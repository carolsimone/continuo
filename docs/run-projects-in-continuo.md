# Run dbt and Python projects in continuo

This guide assumes a running continuo on your laptop. If you do not have one
yet, start with [Instantiate the continuo platform](instantiate-continuo.md).

You will put four real projects on it — three dbt, one python — release them
into continuo, and watch it discover cross-project dependencies from the SQL
alone, validate a change against production before promoting it, and refuse a
change that would break another team's model. Everything runs on your machine;
no step needs a cloud account until the optional remediation chapter.

You release a project by calling continuo's release API, `/api/v1` on the `ui`.
Every call carries a bearer token: here, an ID token you mint from the bundled
Dex with the demo account ([Get a bearer token](#get-a-bearer-token), one
command); in a CD pipeline, the pipeline's GitHub Actions token.

---

## 1. Fork the example projects and read them

```bash
# Fork https://github.com/carolsimone/continuo-demo-docs on GitHub first,
# then clone your fork:
git clone https://github.com/<your-username>/continuo-demo-docs.git
cd continuo-demo-docs
```

**Fork rather than clone the original, because the code you release has to be
code you can change — and, in chapter 8, push.**

The repository holds seven projects under `projects/`. Three of them —
`project-1`, `project-2`, `project-3` — are test scaffolding lifted from
continuo's own end-to-end suite.

Four matter here. `core`, `finance`, and `marketing` are ordinary,
self-contained dbt projects: each with its own `dbt_project.yml`,
`profiles.yml`, models, seeds, and `Dockerfile`. `project-py` is different — it
is a **python-node project**, declaring `contracts/*.odcs.yaml` and `scripts/*.py`
instead of dbt models. Each contract file describes one table: who owns it, when
it runs, what it reads and which columns it has.
[Python contracts](contracts.md) explains every line. The project onboards
through the same `POST /api/v1/releases` call but a different artifact, which
chapter 4 covers.

You need all four. A dbt model in `core` reads a table `project-py` produces, so
releasing only the dbt projects leaves the graph with a node that cannot build.

### The dependency that makes this interesting

Open `projects/finance/models/fx_transactions_eur.sql`. It converts foreign
currency transactions into euros:

```sql
FROM analytics.seed_fx_transactions t
LEFT JOIN analytics.seed_fx_rates_eur r
```

`seed_fx_rates_eur` is finance's own seed. **`seed_fx_transactions` is not** —
it belongs to `core`.

Now open `projects/core/models/daily_transactions.sql`:

```sql
FROM {{ ref('seed_card_transactions') }}

UNION ALL

SELECT
    transaction_id,
    user_id,
    amount_eur,
    ...
FROM analytics.fx_transactions_eur
```

`seed_card_transactions` is core's own seed, referenced with `ref()`.
**`fx_transactions_eur` is finance's model**, referenced by its raw
schema-qualified name.

So the real dependency chain runs:

```
core.seed_fx_transactions  →  finance.fx_transactions_eur  →  core.daily_transactions
```

💡 It crosses the project boundary twice. No single `dbt run` can order it,
because dbt's `ref()` only resolves within one project — and neither project
declares the relationship anywhere. continuo infers the whole chain from the
SQL itself, which is the entire point of chapter 3.

### The four rules a dbt project must follow

That file also shows the one rule people get wrong. Both reference styles appear
in it, deliberately:

1. **Within a project, `{{ ref('name') }}` is optional.** Use it if you like —
   dbt resolves it and orders the intra-project build. continuo does not rely on
   it: it reads every dependency straight from the compiled SQL. The demo uses
   `ref()` here only because it is idiomatic dbt.
2. **Across projects, you cannot use `ref()`.** The other project's model is not
   in yours, so a `ref()` to it fails at `dbt compile` with `depends on a node
   named '…' which was not found`. Reference it by its raw schema-qualified name
   — `FROM analytics.fx_transactions_eur`. continuo finds that edge in the SQL
   and sequences the cross-project build itself.
3. **Every node needs `meta.owner`** (set once in `dbt_project.yml`). Nodes
   without it are skipped. `meta` also carries an optional per-node task
   timeout; see [Declare the task timeout of a node](#declare-the-task-timeout-of-a-node).
4. **A model's tag names its schedule** — `{{ config(tags=['daily'])
   }}`. continuo reads the **first tag as the schedule the node belongs to**.
   A model or snapshot with an owner and no tag is a *dormant* node: a release
   checks it like any other model, so a broken one rejects the release, but no
   cron runs it. You run it by hand from its node page (or with
   `continuo node run`). The one exception is a dormant view below a seed:
   a run whose load of the seed drops the seed's table rebuilds it (see
   [Seeds that change](#seeds-that-change)). Run a dormant node once before you
   release a change to any node below it: the release check builds the dormant
   node empty from its production table, and a table that does not exist yet rejects that
   release with `upstream_build_from_prod_failed`. Seeds are exempt and default to
   build-on-release.
   The tag decides which models a schedule runs, not when: a schedule runs on
   its own once you give it a cron in the UI (**Add cron** on its card) or with
   `continuo schedule set-cron daily "0 1 * * *" Europe/Paris` (the
   [`continuo` command line](#the-continuo-command-line)), and until then
   it runs only when someone starts it.

   A model, seed or snapshot of an installed dbt package (one your
   `packages.yml` names) is never a node of your project. dbt gives it the
   top-level `+meta` of your `dbt_project.yml`, so it has an owner when you set
   the owner there. continuo leaves out a package node that has no owner or is
   tagged `local_stub`. For any other package node, continuo looks at its tag.
   With no tag, continuo leaves it out. With a tag, continuo rejects the
   release as `invalid_artifact`, because a project's release may hold only its
   own nodes.

   A model that stands in for a table it does not really build (a stub with
   the same schema and name as another project's table, or as a table another
   system loads) needs the tag `local_stub`, or no owner, so that continuo
   leaves it out. With an owner and no tag it is a dormant node that claims
   the table: a stub of another project's table makes every release fail with
   `duplicate_table`, and a run of a stub of a loaded table replaces that
   table.

**One rule is about the image, not the project.** Each Dockerfile ends with
`USER 1000:1000`. continuo runs every Job as a user that is not root, named by
number, on a read-only root filesystem: an image whose user is root or a name
(`USER dbt`) fails every attempt as `image_user`. dbt writes its target and
logs into folders the Job gives it, so a plain dbt image needs nothing else.

The full contract, including the `generate_schema_name` macro each project
carries, is in
[deploy/dbt-image-contract.md](../deploy/dbt-image-contract.md).

### The `continuo` command line

The `continuo` CLI is optional: the UI does everything this guide asks of it. It
is not published as a download, so build it from a clone of the
[continuo repository](https://github.com/carolsimone/continuo) with Go
installed: `make -C cli install` puts it in `$GOBIN` (`~/go/bin` by default). It
reaches the `run-controller` and `catalog` components over gRPC, at
`localhost:20051` and `localhost:20052` unless you set
`CONTINUO_RUN_CONTROLLER_ADDR` and `CONTINUO_CATALOG_ADDR`, so forward both first:

```bash
kubectl -n continuo port-forward svc/run-controller 20051:50051 &
kubectl -n continuo port-forward svc/catalog 20052:50052 &

continuo schedule list
```

Every command prints JSON. `continuo describe` lists every command with its
arguments, flags and output, and [cli/README.md](../cli/README.md) covers the
build and the connection settings.

### Declare the task timeout of a node

A node can declare its task timeout in minutes. In a dbt project it is the
`timeout_minutes` key of the node's `meta`. Set it once for the whole project in
`dbt_project.yml`, and override it on a single model:

```yaml
# dbt_project.yml
models:
  +meta:
    owner: finance
    timeout_minutes: 60
```

```sql
-- models/fx_transactions_eur.sql
{{ config(meta={'timeout_minutes': 240}) }}
```

dbt resolves project, folder and model `meta` into each node's `config.meta`, so
a model inherits the project value and a model-level `timeout_minutes` replaces
it; the other `meta` keys, such as `owner`, still come from the project.

A python node declares it as the continuo property `timeoutMinutes` of its
contract. The image base the project's nodes run in reads it from
`continuo-python-runtime` 0.13.0 on
(`FROM ghcr.io/carolsimone/continuo-python-runtime-<engine>:v0.13.0` or later),
and the CLI that checks and packs the contracts must be 0.15.0 or later, the
first release whose contracts name their `project`.
With an older image base, every run of every node of that project fails when it
loads its contracts.

```yaml
# projects/project-py/contracts/py_daily_kpis.odcs.yaml (excerpt), with timeoutMinutes added
customProperties:
  - {vendor: continuo, property: schedule, value: daily}
  - {vendor: continuo, property: criticality, value: SECONDARY}
  - {vendor: continuo, property: script, value: scripts/py_daily_kpis.py}
  - {vendor: continuo, property: timeoutMinutes, value: 30}   # added: the demo declares none
  # ...
```

The value is an integer from 1 to 10,080 minutes (seven days). continuo
validates it at release time: anything else, a string such as `"2h"`, zero, a
negative number or a larger one, rejects the release, and the rejection names the
node and the key. A dbt node and a Python contract are both rejected as
`invalid_contract`. [What makes a dbt contract invalid](contracts.md#what-makes-a-dbt-contract-invalid)
lists what else does.

continuo records the timeout with each release, and a run keeps the timeouts of
the release it runs on. The timeout is not part of a node's content hash, so a
release that changes only timeouts promotes without validation. A node that
declares none gets the install's default, `runs.taskTimeoutHours` (24 hours
unless your operator changed it). The node page shows the timeout a node's tasks
get and whether it is declared or the default, and `continuo node list` reports
it as `timeout_seconds` with `timeout_declared`.

When a task runs past its timeout, Kubernetes stops its Job and the attempt fails
as `timeout deadline_exceeded`. A timed-out task is not retried: it fails, and
the tasks below it in the run are skipped. The deadline adds the time a pod may
take to start (`execution.startTimeoutMinutes`, 15 minutes unless your operator
changed it) to the timeout, so a container always gets at least its whole
timeout, however long its pod waited to be scheduled. A pod that starts no
container within that start time fails as `timeout start_timeout`, also without
a retry.

### Seeds that change

A seed is a CSV that dbt loads into a table. When you change the CSV, continuo
loads it again after the release is promoted. This section says what that load
does to the table and to the views that read it.

A seed's YAML must declare every column of its CSV header, and only those. When
the two differ, the release is rejected as `invalid_contract`, and the rejection
names each column ([Columns](contracts.md#columns) has the details).

What a load does depends on your warehouse.

- **Postgres.** A seed loads in one of two ways. Your seed's `+full_refresh`
  setting picks the way.
  - With `+full_refresh: true`, every load drops the table with `CASCADE` and
    creates it again from the CSV. Dropping the table also drops every view that
    reads it, so every load rebuilds those views.
  - With the setting unset, a load empties the table and inserts the rows. The
    views stay. If the CSV gets a new, removed or retyped column, continuo drops
    the table and creates it again for that load, so you do not need to set
    `+full_refresh: true` to land a column change.
  - With `+full_refresh: false`, a load empties the table and inserts the
    rows, and it never drops the table, so continuo refuses a change of columns.
    The seed's table stays as it is, and the reason is
    `seed_full_refresh_disabled`. A release's load starts its run, and the
    seed's task fails with that reason before any container starts; if you load
    the changed seed alone with `continuo node run`, no run starts and the CLI
    exits with code 2. A seed whose only change is its rows loads normally.
  - A full refresh you ask for yourself (the Full refresh button on the seed's
    node page, `continuo node full-refresh`, or the chat) always drops the table
    and creates it again, even with `+full_refresh: false`. Your request
    overrides the setting for that one run, and the run page says so:
    `full refresh requested by an operator; +full_refresh: false is overridden
    for this run, so the table is dropped and created again`. It also lands a
    change of columns that continuo refused. continuo runs your ordinary `seed`
    command, not `seed_full_refresh`, through `continuo-dbt`, continuo's own
    program, in a copy of your project to which the program adds one macro,
    `should_full_refresh`, for that seed only. You change nothing in your
    repository or your image: continuo copies the program into the pod from its
    own image ([dbt image contract](../deploy/dbt-image-contract.md)). dbt drops
    and creates the table in one transaction, so a load that fails leaves the
    old table and its views. The task fails without a retry in three cases: your
    project already defines its own `should_full_refresh`
    (`seed_full_refresh_macro_conflict`; remove it, or set
    `+full_refresh: true` on the seed), dbt would not load the copy that holds
    the macro (`seed_load_refused`: an image whose working directory is `/`, a
    `DBT_PROJECT_DIR` your image sets that names no directory or one outside
    its working directory, an unreadable `dbt_project.yml`, or a `macro-paths`
    entry outside that directory or written as Jinja), or dbt kept the table
    anyway (`seed_full_refresh_kept_table`, for example when your seed command
    does not pass the environment to dbt).
- **Trino.** continuo loads every seed with its own seed load, in place of
  dbt-trino's, which drops the table and creates it again on every load. Every
  seed task runs your ordinary `seed` command through `continuo-dbt` in a copy
  of your project to which the program adds one macro, a `seed`
  materialization for the `trino` adapter. You change nothing in your
  repository or your image: continuo copies the program into the pod from its
  own image ([dbt image contract](../deploy/dbt-image-contract.md)). The load
  puts the CSV in a staging table beside the seed
  (`<table>__continuo_load`) and then replaces the seed's table in one
  statement, `CREATE OR REPLACE TABLE ... AS SELECT`. It never drops the table:
  queries see the old rows or the new rows, never a missing or empty table,
  and views on the seed keep working while its columns and their types stay
  the same.
  - A load that is not a full refresh keeps the table's columns and their
    types, as on Postgres. A value that does not fit its column's type fails
    the load, and the table keeps its rows.
  - A full refresh, or the seed's first load, gives the table the CSV's
    columns with the types dbt chooses: your `column_types`, else what dbt
    infers from the CSV. A load whose CSV adds, removes or renames a column is
    a full refresh. On a seed set to `+full_refresh: false` such a load fails
    instead, and the table keeps its rows. A full refresh you ask for yourself
    overrides `+full_refresh: false` on Trino too, through the same
    `should_full_refresh` macro: the load replaces the table with the CSV's
    columns and types.
  - The seed's catalog must be one whose connector can replace a table, such as
    Iceberg or Delta Lake. On any other the task fails without a retry
    (`seed_table_replace_unsupported`), before it changes the table.
  - A value longer than a `varchar(n)` or `char(n)` column fails the load; it
    is never cut to fit.
  - Your project must not define its own `seed` materialization for `trino`
    (`seed_load_macro_conflict`, before dbt runs). Your seed command runs dbt in
    the copy, so it must not name an absolute `--project-dir` or one outside
    the image's working directory, its own `--target-path`, or
    `--no-write-json`; such a command fails the task `malformed_dispatch`. A
    command that runs dbt on another copy anyway fails the task after the load
    (`seed_load_macro_unused`), since dbt-trino's own load ran. Your image's
    working directory must be the dbt project's, not `/`, and a
    `DBT_PROJECT_DIR` it sets must lie inside it, as must every path of the
    project's `macro-paths`, written without Jinja; otherwise the task fails
    `seed_load_refused` before dbt runs.
  - A load the macro refuses on purpose (a column change of a
    `+full_refresh: false` seed, a value too long for its column) fails
    `seed_load_refused` without a retry.
  - Do not name a table `<seed>__continuo_load`: continuo stages each load
    there, and a table of that name it did not create stops the load.

After a load that drops the table, continuo rebuilds what the drop took away.
It does this in the same run, after the seed loads and in the order the views
read each other.

- continuo rebuilds the views and materialized views below the seed, dormant
  ones included. It follows the chain through `ephemeral` models. A rerun or
  rebase of the run rebuilds again a view whose rebuild did not finish.
- continuo does not rebuild tables, incremental models, snapshots or Python
  nodes. They keep their data until their own schedules run them. A dormant
  one has no schedule, so it keeps its data until you run it by hand.
- On Trino, a materialized view below the seed is rebuilt with a full refresh.
- On Trino, a view that continuo does not own can go stale after the load.
  continuo checks such views after the load and lists the ones it finds.

A release that only records the seeds as already loaded does not reload any seed.

#### Where to look

- The release page lists a notice for each seed whose load a release changes.
  It says what the load does and whether it is expected to go ahead or stop.
  `continuo release notices <release-id>` prints the same notices.
- `continuo run show <run-id>` gives the reason of each task of a run. A view
  that continuo rebuilds shows a reason that starts with `rebuild:`.
- The node page of a view says "Missing in production since ..." while the
  view is gone, and tells you when it is stale.

#### When a load stops

On Postgres, a load that would drop the table stops before it drops it when an
object that continuo does not own reads the seed. A view you made by hand is
such an object. The seed's task fails with `unowned_dependents` and lists the
objects. Nothing is dropped. You have two ways forward:

1. Run a full refresh and name each object it may drop. Repeat the flag for each
   object:

   ```bash
   continuo node full-refresh <project> <schema> <seed> \
     --acknowledge <schema>.<name> --acknowledge <schema>.<other-name>
   ```

   The full-refresh dialog on the seed's node page does the same. You tick
   the objects there.
2. Remove the object yourself, then run the seed again.

continuo does not recreate an object you named. If you still need it, create it
again after the load.

### If your project already has its own `generate_schema_name`

The four demo projects each ship continuo's `generate_schema_name` unchanged, so
you never meet this problem here. A real project often already defines its own —
a custom schema layout is one of the most common dbt overrides. dbt uses **the
project's** macro over any packaged one, so dropping continuo's file in next to
yours does nothing: yours still wins, and validation would materialize into your
production-computed schema instead of the isolated candidate schema.

Do not replace your macro. Add continuo's branch as the **first** check and
leave your existing logic untouched below it:

```jinja
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set override = env_var('DBT_TARGET_SCHEMA', '') -%}
    {%- if override | length > 0 -%}
        {{ override }}
    {%- else -%}
        {# your existing schema logic, unchanged #}
    {%- endif -%}
{%- endmacro %}
```

`DBT_TARGET_SCHEMA` is set only on continuo's validation leg. On your production
runs it is unset, control falls straight through to your logic, and your output
is exactly the same as today — you are only teaching the macro one new rule:
*when this variable is set, honour it.*

💡 The one thing to check: if you already use an env var named
`DBT_TARGET_SCHEMA` for your own purposes, rename one of them so the two don't
collide.

---

## 2. Build the images and push them to a local registry

continuo runs your project by running *your image* as a Kubernetes Job, so each
project needs an image the cluster can pull. That is true of the python project
too — it ships as an image exactly like the dbt ones.

continuo runs every image by its **digest**: the `sha256:…` a registry gives
the exact bytes you pushed, so a tag pushed again later cannot change what runs.
An image copied straight onto the node has no registry digest, so start a local
registry beside the cluster and push the images there:

```bash
# A registry on localhost:5001, on the kind network so the cluster's node reaches it
docker run -d --restart=always --name continuo-registry -p 127.0.0.1:5001:5000 registry:3
docker network connect kind continuo-registry

# The node pulls every image named localhost:5001/… from that registry
docker exec continuo-control-plane mkdir -p /etc/containerd/certs.d/localhost:5001
echo '[host."http://continuo-registry:5000"]' |
  docker exec -i continuo-control-plane cp /dev/stdin /etc/containerd/certs.d/localhost:5001/hosts.toml
```

Build each project's image and push it:

```bash
for p in core finance marketing project-py; do
  docker build -t "localhost:5001/${p}:v1" "projects/${p}"
  docker push "localhost:5001/${p}:v1"
done
```

Every release you post names its image's digest. This function asks the
registry for it. Keep this terminal open: the next chapters call it.

```bash
digest() {
  curl -sI "http://localhost:5001/v2/$1/manifests/$2" \
    -H 'Accept: application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json' |
    tr -d '\r' | awk 'tolower($1) == "docker-content-digest:" {print $2}'
}

digest core v1
```

It prints one line, `sha256:` and 64 hex digits. An empty answer means the
image is not in the registry: check the `docker push` above.

### Tell continuo about your projects

Three settings connect the install to these four projects. Write them into a
values file and upgrade:

```bash
cat > continuo-values.yaml <<'EOF'
global:
  # Where your projects' images live: a dbt release runs <prefix>/<project>:<image_tag>.
  teamImagePrefix: localhost:5001
worker:
  # The warehouse login each project's Jobs sign in with, named by the Secret
  # that holds it. Here every project uses the bundled Postgres's login.
  secretRoles:
    core:
      warehouse: {secret: continuo-warehouse-validation}
      warehouse_verify: {secret: continuo-warehouse-validation}
    finance:
      warehouse: {secret: continuo-warehouse-validation}
      warehouse_verify: {secret: continuo-warehouse-validation}
    marketing:
      warehouse: {secret: continuo-warehouse-validation}
      warehouse_verify: {secret: continuo-warehouse-validation}
    project-py:
      warehouse: {secret: continuo-warehouse-validation}
      warehouse_verify: {secret: continuo-warehouse-validation}
      # The store the python-csv node reads its CSV from: the bundled MinIO.
      csv_source:
        secret: continuo-minio
        keys: {AWS_ACCESS_KEY_ID: access-key-id, AWS_SECRET_ACCESS_KEY: secret-access-key}
        values: {S3_ENDPOINT_URL: "http://continuo-minio:9000", AWS_DEFAULT_REGION: us-east-1}
networkPolicy:
  jobs:
    # Job pods reach the bundled Postgres already. The python-csv node also
    # reads the bundled MinIO.
    destinations:
      - {podLabels: {app.kubernetes.io/name: minio, app.kubernetes.io/instance: continuo}, ports: [9000]}
EOF

helm upgrade continuo oci://ghcr.io/carolsimone/charts/continuo \
  --version 0.26.0 -n continuo --reuse-values -f continuo-values.yaml

kubectl -n continuo rollout status deploy/worker
```

What each setting does:

- **`global.teamImagePrefix`** names your registry. continuo runs a dbt
  release's image as `localhost:5001/core:v1@sha256:…`, and the worker runs no
  image from anywhere else but continuo's own repository.
- **`worker.secretRoles`** gives each project its warehouse login. A Job gets a
  login only through its project's roles, so a project you did not map has its
  Jobs refused (`unknown_secret_role`). `warehouse` runs the project's nodes and
  release checks. `warehouse_verify` runs the code of a fix the agent proposes
  (chapter 8); in a real install it is a second login that cannot write
  production ([deploy/WAREHOUSE-LOGINS.md](../deploy/WAREHOUSE-LOGINS.md)).
  `csv_source` is the store a python-csv node reads its CSV from.
- **`networkPolicy.jobs.destinations`** lists what a Job pod may connect to
  besides DNS, the worker and the bundled Postgres. Nothing else is reachable
  from a Job ([deploy/JOB-NETWORK.md](../deploy/JOB-NETWORK.md)).

The worker restarts with the new settings and checks each login before it
takes work. Open the **Workers** page in the UI: once the worker shows
**ready**, every check passed.

The tag `v1` is arbitrary — it just has to match what you send in the next
chapter. Real CD systems use the commit SHA. (The python project's release
body needs the *full* `localhost:5001/project-py:v1` reference rather than the
bare tag — chapter 4 explains why.)

---

## 3. Release first dbt project to platform: bootstrap

### Get a bearer token

continuo's release API is public: it is served by the `ui` at `/api/v1`, behind
the same login as the dashboard, so a pipeline needs nothing but the URL and a
token. Forward the `ui` and the identity provider (skip this if the port-forwards
from the install guide are still running), then ask the identity provider for
an ID token with the demo account's password:

```bash
kubectl -n continuo port-forward svc/ui 8090:8090 &
kubectl -n continuo port-forward svc/continuo-dex 5556:5556 &

CLIENT_SECRET=$(kubectl -n continuo get secret continuo-dex -o jsonpath='{.data.client-secret}' | base64 -d)
TOKEN=$(curl -s -u "continuo-ui:${CLIENT_SECRET}" http://localhost:5556/dex/token \
  -d grant_type=password -d scope="openid email profile" \
  -d username=admin@example.com -d password=password | jq -r .id_token)
export API=http://localhost:8090/api/v1
```

If `echo $TOKEN` prints `null`, the login failed: check that the Dex
port-forward is running and that the password is right.

That token is your own, as an operator, and it is valid for one hour: when a
call answers `401`, run the `TOKEN=...` command again. A CD pipeline does not
log in as a person; it presents its GitHub Actions token instead, as
[Releasing from CI](../deploy/README.md#releasing-from-ci-github-actions)
describes.

### Bootstrap the first project

One word before the first call. **Production**, here and everywhere in this
guide, is continuo's term for what the live release builds — the
set of tables the schedules serve, the thing a release is validated
against and promoted into. It is not a claim about where you are: on your
laptop, production is a schema in the bundled Postgres, and nothing in this
walkthrough leaves your machine. In a real install it is your warehouse, and
every mechanism below behaves identically — which is the point of trying them
here.

Ask production what it is currently running:

```bash
curl -s -H "Authorization: Bearer $TOKEN" $API/live-release | jq
```

```json
{
  "live_release_id": "",
  "node_count": 0,
  "updated_at": "0001-01-01T00:00:00Z"
}
```

An empty `live_release_id` means production has never been seeded, and
this first release must **bootstrap**: promote without validation. That is not a
shortcut — against an empty production, every cross-project dependency looks
like a new one, so normal validation would reject everything. Real CD detects
this the same way, by reading this endpoint.

```bash
curl -s -X POST $API/releases \
  -H "Authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' \
  -d '{
    "release_id": "rel-core-v1",
    "project": "core",
    "image_tag": "v1",
    "image_digest": "'"$(digest core v1)"'",
    "bootstrap": true,
    "repo": "<your-username>/continuo-demo-docs",
    "commit_sha": "'"$(git rev-parse HEAD)"'"
  }' | jq
```

```json
{"release_id": "rel-core-v1", "status": "received"}
```

💡 Note what you did *not* send: no manifest, no list of models, no topology, no S3
upload. One project, one image tag and its digest. continuo derives the rest. The `repo` and
`commit_sha` fields say where the release came from; with your own token you
supply them, while a GitHub Actions token carries them itself.

Watch it:

```bash
curl -s -H "Authorization: Bearer $TOKEN" $API/releases/rel-core-v1 | jq '{status, terminal}'
```

The answer carries the release's current `status` and a `terminal` flag that
turns `true` once the release is `promoted`, `rejected`, or `superseded`; a
pipeline polls until it does. Within about half a minute this release reaches
`promoted`, having walked:

```
received → compiling → parsing → validating → promoted
```

### What just happened

Those statuses are the whole release check, and each one is a different component:

**`compiling`** — `release-controller` published a request that
`execution-controller` handed to the **worker**, the part of continuo inside
your cluster. The worker created a Kubernetes Job running **your `core` image,
by its digest**. That Job ran `dbt compile` against your project, and the worker
stored the resulting `manifest.json` in the bundled MinIO. This is why the release body
carries no manifest: continuo compiles your project itself, using the same image
it will later run your models with, so what gets analysed is exactly what will
execute.

**`parsing`** — `topology-controller` read that manifest and worked out the
shape of your project: which nodes exist, what each one reads, and what its
content hashes to. Cross-project dependencies are resolved here by parsing the
compiled SQL with sqlglot — this is the step that discovers `FROM
analytics.fx_transactions_eur` is an edge in the graph.

**`validating` → `promoted`** — bootstrap skips the actual validation, so these
are the same instant. Chapter 6 is where validation happens for real.

Then, on promotion, continuo materialises the release's seeds into production.

Check the result in the UI: `core` now has eight nodes — three seeds and five
models — joined by four edges. Three of them are `{{ ref() }}` calls
(`seed_card_transactions` → `daily_transactions` → `revenue_per_user`, and
`seed_users` → `revenue_per_user`); the fourth, `read_order` → `read_order_v2`,
is a raw `FROM analytics.read_order`, which is rule 1 at work: inside a project
continuo reads the edge from the SQL whether or not you use `ref()`.

Every edge is inside `core`. The cross-project half of the chain is not there
yet, because `finance` doesn't exist yet, and `dbt_daily_kpis` and `read_order`
read tables from projects you have not released. Nothing is broken; the graph
simply reflects what has been released.

---

## 4. The remaining releases: bootstrap them all

The obvious next step — release `marketing` normally and let it validate — does
not work yet, and the reason teaches you how validation actually operates. Two
rules collide on a first install:

- **Validation builds what a change reads from production.** To prove a release
  against real structure, continuo builds a temporary candidate schema and
  builds each of the release's unchanged upstream tables in it, empty, with the
  columns of its production table — so those tables must already physically exist.
- **Promotion materialises only seeds.** Models become real tables when a *run*
  executes them (chapter 5), not at promotion.

You have promoted `core`, but nothing has run: core's *models* do not exist as
tables yet. Validate any project that reads them and the build from production fails with
`relation "analytics.daily_transactions" does not exist` — continuo refusing to
prove a change against tables that are not there. No release order escapes
this, because the demo's projects read from each other in both directions
(core ↔ finance, core ↔ project-py): whichever project you validate first needs
another one's models materialised, and that needs a run.

So a cold install is seeded the way production was born: **every project's
first release is a bootstrap.** Promote all four without validation, run the
graph once so every model physically exists, and from then on validation has a
production to build from. This chapter is the last time you will pass
`"bootstrap": true`; every release after it is validated for real.

💡 Order among the remaining three does not matter. Every release reparses the
*full* set of promoted manifests plus its own, so the edge between two projects
appears as soon as both have been released — whichever release comes last
completes the topology.

Releases run a **FIFO queue**: one is active at a time, and each terminal
outcome advances the next. Post them one at a time and wait for each to reach
`promoted`; a release that never finishes blocks everything behind it.

`marketing` first:

```bash
curl -s -X POST $API/releases \
  -H "Authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' \
  -d '{
    "release_id": "rel-marketing-v1",
    "project": "marketing",
    "image_tag": "v1",
    "image_digest": "'"$(digest marketing v1)"'",
    "bootstrap": true,
    "repo": "<your-username>/continuo-demo-docs",
    "commit_sha": "'"$(git rev-parse HEAD)"'"
  }' | jq
```

Like core's, it promotes in about half a minute. Release `finance` the same
way:

```bash
curl -s -X POST $API/releases \
  -H "Authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' \
  -d '{
    "release_id": "rel-finance-v1",
    "project": "finance",
    "image_tag": "v1",
    "image_digest": "'"$(digest finance v1)"'",
    "bootstrap": true,
    "repo": "<your-username>/continuo-demo-docs",
    "commit_sha": "'"$(git rev-parse HEAD)"'"
  }' | jq
```

Once it promotes, all three dbt projects are live — and the UI now shows the
cross-project edges from chapter 1, discovered from the SQL alone.

### The fourth project is a python runtime (no dbt)

`project-py` onboards differently in one way: **you upload its artifact
yourself.** In production, your CD pipeline does this.

A dbt project has a compile leg — the `compiling` stage above ran `dbt compile`
and produced the manifest for you. A python project has none. So you pack its
contracts into one bundle and upload it to object storage before you post the
release.

Here you do that by hand. It is the same sequence your own CD will run.

**One file first.** `project-py` declares two nodes. `py_daily_kpis` runs a
Python script against the warehouse. `demo_orders_csv` is a *python-csv* node:
no script at all — the runtime loads a CSV file straight from object storage
and writes it through as a table. Its contract points at that file by its
object-store URL, in your install's own bucket:

```yaml
# projects/project-py/contracts/demo_orders_csv.odcs.yaml
customProperties:
  - {vendor: continuo, property: csvSource, value: "s3://continuo/static-files/demo/orders.csv"}
```

`continuo` is the bucket the bundled MinIO creates, so the URL is right as
shipped; only the file is missing. Put one there. Your install's object store is
the bundled MinIO, which speaks the S3 API — so the standard AWS CLI drives it.
Install the CLI if you don't have it (`brew install awscli` on macOS, or the
[AWS CLI install guide](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html)),
then port-forward MinIO and point the CLI at it:

```bash
kubectl -n continuo port-forward svc/continuo-minio 9000:9000 &

export AWS_ACCESS_KEY_ID=$(kubectl -n continuo get secret continuo-minio \
  -o jsonpath='{.data.access-key-id}' | base64 -d)
export AWS_SECRET_ACCESS_KEY=$(kubectl -n continuo get secret continuo-minio \
  -o jsonpath='{.data.secret-access-key}' | base64 -d)
export AWS_DEFAULT_REGION=us-east-1

cat > /tmp/orders.csv <<'EOF'
order_id,customer,amount
1001,acme,120.50
1002,globex,80.00
1003,initech,42.25
EOF

aws --endpoint-url http://localhost:9000 \
  s3 cp /tmp/orders.csv s3://continuo/static-files/demo/orders.csv
```

Now check and pack the contracts of the project's `contracts/` directory, using
the runtime CLI the release gate uses. The image base and the CLI are the same
runtime release: the harness checks the image against the released hash when a
node starts, and a node whose image does not hash to it fails with
`image_contract_mismatch` and is not retried.

A node's `assets` lists the files its script reads besides its own code, such
as a lookup table or a trained model, as paths relative to the folder you give
`pack` as `--repo-root`: the project's directory, `projects/project-py` below.
Their bytes are part of the node's fingerprint, so editing one changes its
`content_hash`. Your Dockerfile must copy every listed file into the image, at
the same path under the app directory as under that folder: the harness hashes
what the image holds, and a file that is missing or different fails the node
with `image_contract_mismatch`.

[uv](https://docs.astral.sh/uv/) installs the CLI: `brew install uv` on macOS,
or the [uv install guide](https://docs.astral.sh/uv/getting-started/installation/).

```bash
uv tool install continuo-python-runtime==0.21.0

continuo-runtime validate projects/project-py/contracts --dialect postgres

continuo-runtime pack projects/project-py/contracts \
  --project project-py \
  --repo-root projects/project-py \
  --image localhost:5001/project-py:v1 \
  --dialect postgres \
  --out /tmp/odcs-bundle.json
```

`pack` checks the contracts again and lints the scripts. It writes one bundle
with the text of each contract and the list of packages the image holds.
`--image localhost:5001/project-py:v1` reads that list from the image you built in chapter 2,
with `docker run`. The [Python contracts](contracts.md#the-ci-steps) page
explains each step.

Then upload it to the canonical key, `<project>/<release_id>/odcs-bundle.json` —
the same `aws s3 cp` your CD runs, aimed at the MinIO you forwarded a moment
ago:

```bash
aws --endpoint-url http://localhost:9000 \
  s3 cp /tmp/odcs-bundle.json s3://continuo/project-py/rel-py-v1/odcs-bundle.json
```

Only now post the release, with one extra field — `"kind": "python"` —
telling continuo to skip the compile leg and read the bundle you just uploaded.
Note the `image_tag`. For a dbt release you pass the bare tag (`v1`) and continuo
builds the full image reference itself. **For a python release, `image_tag` *is*
the full image reference — continuo uses it exactly as written and adds
nothing.** So pass `localhost:5001/project-py:v1`, not `v1`, or the node
cannot be dispatched at run time. Its digest comes with it, as for a dbt
release:

```bash
curl -s -X POST $API/releases \
  -H "Authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' \
  -d '{
    "release_id": "rel-py-v1",
    "project": "project-py",
    "image_tag": "localhost:5001/project-py:v1",
    "image_digest": "'"$(digest project-py v1)"'",
    "bootstrap": true,
    "kind": "python",
    "repo": "<your-username>/continuo-demo-docs",
    "commit_sha": "'"$(git rev-parse HEAD)"'"
  }' | jq
```

If you post this before the upload, the release parks in `parsing` and stays
there: the parse is retrying against a 404 for an object that does not exist.

Read the release back with `GET $API/releases/rel-py-v1`. Its
`continuo_contracts` field names the version of the contract library that read
your files. If the release is rejected as `invalid_contract`,
[Troubleshooting](#troubleshooting) says what to do.

Open the platform UI and the new `project-py` node now appears in the topology.
Its page has a Data contract tab with the data contract as continuo stores it, and
`continuo node data-contract analytics.py_daily_kpis` prints it from the command
line.

### python-api nodes

A `python-api` node's script fetches its own data, usually over HTTP. It
declares no `readQueries`, so it has no upstream edges and runs first in its topology.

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
  - {vendor: continuo, property: secretRef, value: continuo-api-fx}   # optional
schema:
  - name: fx_eur_usd_rates
    physicalType: table
    properties:
      - {name: rate_date, physicalType: DATE, required: true}
      - {name: rate, physicalType: DOUBLE PRECISION, required: true}
```

If the API needs a key, name a Secret with `secretRef`. The name must start
with `continuo-api-`. Every key in that Secret reaches the script as an env var
(`os.environ["FX_API_KEY"]`). The contract holds only the Secret's name, never
a value. The Secret lives in the namespace the worker runs Jobs in (the
release namespace, `continuo` here), and its project lists it under
`api_secret` in `worker.secretRoles` (`api_secret: [continuo-api-fx]`): the
worker gives a node no Secret its project does not list. The API's address goes
in `networkPolicy.jobs.destinations` too, for example
`{cidr: 0.0.0.0/0, ports: [443]}` for any HTTPS API. Create the Secret with
one of:

- kubectl: `kubectl create secret generic continuo-api-fx --from-literal=FX_API_KEY=<key> -n <job-namespace>`
- External Secrets Operator: an `ExternalSecret` whose `spec.target.name` is `continuo-api-fx`.
- Vault Secrets Operator: a `VaultStaticSecret` whose `spec.destination.name` is `continuo-api-fx`.

If the Secret is missing when the node runs, the run fails at pod start with
`CreateContainerConfigError`. Validation never runs the script and never needs
the Secret. Warehouse credentials always win over a key of the same name in an
API Secret.

### The graph you have built

Four projects, stitched into one graph, from four API calls that each named a
single project — and the chain crosses both project *and* runtime boundaries:

```
core.seed_fx_transactions   →  finance.fx_transactions_eur   (dbt → dbt)
core.daily_transactions     →  project-py.py_daily_kpis      (dbt → python)
project-py.py_daily_kpis    →  core.dbt_daily_kpis           (python → dbt)
marketing.marketing_cost_per_user → finance.ltv_per_user     (dbt → dbt)
```

💡 The middle two are the interesting pair: a Python job reads a table dbt built,
and a dbt model reads the table that Python job wrote. Neither project declares
the other. continuo derived the ordering from the SQL and the contract.

---

## 5. Run it

Open the UI, pick the `daily` schedule, and press **Start run**.

![The daily schedule run in the continuo UI: every node green across all four projects after a successful run](img/daily-run-view.png)

You will see nodes move through the graph as continuo dispatches each one as its
own Kubernetes Job, in dependency order, across all four projects — including the
hop through the python one. Watch it
from the cluster side too if you like:

```bash
kubectl -n continuo get jobs -w
```

💡 Seeds build first, then `finance.fx_transactions_eur` (which needs core's
seeds), then `core.daily_transactions` (which needs finance's model). The
ordering crosses project boundaries in both directions — which is precisely the
ordering no single `dbt run` could have produced.

Click any node to see what it prints. While it runs, its page shows its output
line by line, as its containers print it. Once it ends, the page shows its log,
which the worker keeps in the bundled MinIO.

When the run finishes, every node should be green. Now look at the actual
result:

```bash
PGPW=$(kubectl -n continuo get secret continuo-postgresql -o jsonpath='{.data.password}' | base64 -d)
kubectl -n continuo exec continuo-postgresql-0 -- env PGPASSWORD="$PGPW" \
  psql -U continuo -d continuo_dbt -c \
  "select source, count(*) as rows, round(sum(amount_eur)) as total_eur
     from analytics.daily_transactions group by source order by source"
```

```
 source | rows | total_eur
--------+------+-----------
 card   | 7208 |   5091176
 fx     | 4786 |  38852881
```

💡 One table, two halves. The `card` rows came from core's own seed through a
`{{ ref() }}`. The `fx` rows arrived via finance's `fx_transactions_eur`, a model
in a different dbt project, built by a different image, released separately —
reached by nothing more than `FROM analytics.fx_transactions_eur`.

This run also unlocked validation. Every model in the graph now exists as a
real production table — which is exactly what chapter 6's release will be proven
against.

---

## 6. Add a model, watch validation work

Everything on the platform so far went in through the bootstrap door. Now do
what a team does on an ordinary Tuesday: add one model and release it — this
time with validation on.

The model computes each marketing channel's return on spend, and its input is
`ltv_per_user` — a model that belongs to **finance**. Create
`projects/marketing/models/channel_roi.sql`:

```sql
{{ config(materialized='table', tags=['daily']) }}

-- Per-channel return on marketing spend: lifetime contribution earned per
-- euro spent. analytics.ltv_per_user is produced by the finance project and
-- is referenced by its raw schema-qualified name (see "the four rules").
SELECT
    channel,
    COUNT(*)                                   AS users,
    ROUND(SUM(contribution_margin_eur), 2)     AS contribution_eur,
    ROUND(SUM(marketing_cost_eur), 2)          AS spend_eur,
    ROUND(SUM(contribution_margin_eur) / NULLIF(SUM(marketing_cost_eur), 0), 2)
        AS roi
FROM analytics.ltv_per_user
GROUP BY channel
```

Build it, push it, release it — from here on, `bootstrap` is `false`:

```bash
docker build -t localhost:5001/marketing:v2 projects/marketing
docker push localhost:5001/marketing:v2

curl -s -X POST $API/releases \
  -H "Authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' \
  -d '{
    "release_id": "rel-marketing-v2",
    "project": "marketing",
    "image_tag": "v2",
    "image_digest": "'"$(digest marketing v2)"'",
    "bootstrap": false,
    "repo": "<your-username>/continuo-demo-docs",
    "commit_sha": "'"$(git rev-parse HEAD)"'"
  }' | jq
```

The stages are the same ones every release walks — but this time `validating`
is not instant. It runs for a minute or two, and this is the
release check at work: continuo created a temporary candidate schema,
built the release's seeds into it, **built the unchanged upstream tables the
change reads, empty, from their production tables** — this is why chapter 4 had to bootstrap —
rewrote the in-scope models' compiled SQL to read from that schema instead of
production, and ran them there. Production was untouched throughout, and the
candidate schema was torn down afterwards. No data is copied — only
schema-level structure.

Look at what was in scope. The public API reports a release's outcome, not its
internals, so read it from the dashboard's own release route, which accepts the
same token:

```bash
curl -s -H "Authorization: Bearer $TOKEN" \
  http://localhost:8090/api/releases/rel-marketing-v2 | jq '.validation_node_ids'
```

```json
[
  "analytics.channel_roi",
  "analytics.daily_transactions",
  "analytics.fx_transactions_eur",
  "analytics.ltv_per_user",
  "analytics.marketing_cost_per_user",
  "analytics.marketing_spend_monthly",
  "analytics.operational_cost_per_user",
  "analytics.operational_costs_monthly",
  "analytics.revenue_per_user",
  "analytics.seed_card_transactions",
  "analytics.seed_fx_rates_eur",
  "analytics.seed_fx_transactions",
  "analytics.seed_marketing_spend",
  "analytics.seed_operational_costs",
  "analytics.seed_user_acquisition",
  "analytics.seed_users"
]
```

💡 **Read that list again.** You added one model to marketing. continuo put
sixteen of the graph's twenty-two nodes in scope: your new node and its entire
upstream topology — `ltv_per_user` from finance, `revenue_per_user` and
`daily_transactions` from core, and the seeds under all of them. You changed
marketing; continuo worked out from the SQL that proving the change requires
two other teams' models, built them empty from their production tables, and ran your model
against it. Nobody declared those relationships anywhere.

Only because all of that passed did `marketing:v2` become marketing's
production image. In the UI, the graph now shows `channel_roi` downstream of
finance's `ltv_per_user` — a node that exists but has never run.

![The happy path: `rel-marketing-v2` walks compiling → parsing → validating → promoted, validation passing against production before promotion](img/happy-path-release.png)

---

## 7. Break it on purpose

Everything so far has worked. The point of continuo is what happens when
something doesn't.

`core.daily_transactions` selects `amount_eur` from finance's table. Take that
column away by renaming it. Edit
`projects/finance/models/fx_transactions_eur.sql` and change the one `amount_eur`
line — **keep the trailing comma**, because you are swapping a column expression,
not deleting a line:

```sql
-- before
    ROUND((t.amount * r.rate_to_eur)::numeric, 2)     AS amount_eur,
-- after
    r.rate_to_eur AS unused_placeholder,
```

⚠️ The comma matters. Drop it — or comment the old line out and add a new one
without it — and the SELECT becomes invalid SQL. That is caught at the *parse*
stage instead (`reject_reason: invalid_sql`), which is healable too — continuo
proposes a fix for it — but it is a duller failure than the one this chapter is
about. With the comma kept, the model still compiles: it is valid SQL, finance's
own tests pass, and the damage lands entirely in another team's project.

Build and release it:

```bash
docker build -t localhost:5001/finance:v2 projects/finance
docker push localhost:5001/finance:v2

curl -s -X POST $API/releases \
  -H "Authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' \
  -d '{"release_id":"rel-finance-v2","project":"finance","image_tag":"v2",
       "image_digest":"'"$(digest finance v2)"'",
       "bootstrap":false,"repo":"<your-username>/continuo-demo-docs",
       "commit_sha":"'"$(git rev-parse HEAD)"'"}' | jq
```

This time it ends differently:

![`rel-finance-v2` rejected with `validation_failed`: production is untouched and the failing nodes are flagged across all four projects](img/validation-rejected.png)

💡 The release was rejected, and look at where the damage landed: models in
**core**, the `channel_roi` you added to **marketing** in the previous
chapter, finance's own `ltv_per_user`, and even **project-py**'s python node —
everything downstream of the column you removed, across all four projects and
both runtimes. You touched one file in finance.

Now check production:

```bash
curl -s -H "Authorization: Bearer $TOKEN" $API/live-release | jq '.live_release_id'
```

Still `rel-marketing-v2`, the release chapter 6 promoted. Production never saw
`finance:v2`. The `daily` schedule will keep running the last version that
passed, indefinitely, and its next run, started by hand or fired by its cron, will
produce correct data.

💡 This is the part that is hard to get any other way. In a conventional setup this
change merges, deploys, and breaks `core` the next time it runs — and the person
who gets paged is on the core team, looking at a model they did not change.
Here, the failure surfaced against the person who made the change, before it
reached production, in another team's model they had never heard of.

---

## 8. Let the agent propose a fix

*This chapter needs credentials chapters 1–7 did not.*

A rejected release tells you something broke. continuo can also try to fix it.

💡 `remediation` classifies the rejection, and for a fixable one `agent-remediation`
reads the failing model's source, asks an LLM for a fix, and surfaces
the fix for a human to approve. It never writes to your repository on its
own — the output is a diff you review, and a pull request you choose to open.

![The rejected release's detail view with no LLM credentials configured: the failure is classified but no fix is offered](img/validation-rejected-details-remediation-absent.png)

**Where the agent reads your source.** For a dbt model that failed validation —
this chapter's case — it reads the code continuo captured when it compiled the
release, so nothing has to be on GitHub to get a fix. For failures caught
before validation (compile errors, seeds, duplicate tables) and for python
nodes, it reads your fork through the GitHub API at `repo@commit_sha`. That read
works without a token on a public fork; a read-only token is what lets it read
a private one.

There are **two credential tiers**, and they unlock two different things:

| You provide | You get | Value keys |
|---|---|---|
| LLM API key (plus a read-only GitHub PAT for a private fork) | **See** the proposed fix in the UI | `llm.apiKey`, `github.token` |
| GitHub App (id, installation id, private key) | **Open the PR** from the UI | `github.appId`, `github.installationId`, `github.appPrivateKey` |

Do the first tier now. The second is its own section below, and you can stop
after the first if you only want to see the fix.

### See the fix

The fix is anchored to a commit in your repository, and the pull request in
the next section is opened against it, so commit and push your broken change to
your fork:

```bash
git add projects/finance && git commit -m "break amount_eur" && git push
```

**Optional: create a read-only PAT.** Skip this on a public fork. `github.token`
is a GitHub fine-grained personal access token that `agent-remediation` uses for
the GitHub reads above. Create one once:

1. **Open the token page.** GitHub → your avatar → **Settings → Developer
   settings → Personal access tokens → Fine-grained tokens → Generate new
   token**.
2. **Name and scope it.** Give it any name, set an expiration, and under
   **Repository access** choose **Only select repositories → your
   `continuo-demo-docs` fork**.
3. **Grant read-only contents.** Under **Repository permissions**, set
   **Contents: Read-only**. Leave every other permission at **No access** —
   that is all continuo needs.
4. **Generate and copy it.** Click **Generate token** and copy the value; GitHub
   shows it once. That string is your `github.token`.

Then set the LLM key (and the PAT, if you made one), map each project to its
folder in your fork, and upgrade. `projectRepos` is how `agent-remediation`
finds a project's source in its repository: a project it does not name gets no
fix.

This command, like every `helm upgrade --reuse-values` in this guide, is for an
install already on chart 0.26.0. An install on an earlier chart upgrades first,
by the [0.26.0 upgrade steps](../deploy/continuo/CHANGELOG.md#0260---2026-12-21):
`--reuse-values` would carry the earlier chart's defaults, which 0.26.0
refuses.

```bash
helm upgrade continuo oci://ghcr.io/carolsimone/charts/continuo \
  --version 0.26.0 -n continuo --reuse-values \
  --set-string projectRepos.core=projects/core \
  --set-string projectRepos.finance=projects/finance \
  --set-string projectRepos.marketing=projects/marketing \
  --set-string projectRepos.project-py=projects/project-py \
  --set llm.apiKey='<your-api-key>' \
  --set github.token='<your-read-only-PAT>'   # drop this line without a PAT
```

`llm.provider` defaults to `anthropic` and `llm.model` to `claude-haiku-5-5`. For
OpenAI, add `--set llm.provider=openai --set llm.model=<model>`.

`--reuse-values` keeps everything you set before, the values file of chapter 2
included.

**Then restart the agent so it picks the credentials up — the upgrade changes only
the Secret, and a Secret change alone does not restart the pod that reads it at
startup**:

```bash
kubectl -n continuo rollout restart deploy/agent-remediation
```

Re-release the broken finance under a new `release_id`, carrying the commit you
just pushed:

```bash
curl -s -X POST $API/releases \
  -H "Authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' \
  -d '{"release_id":"rel-finance-v3","project":"finance","image_tag":"v2",
       "image_digest":"'"$(digest finance v2)"'",
       "bootstrap":false,"repo":"<your-username>/continuo-demo-docs",
       "commit_sha":"'"$(git rev-parse HEAD)"'"}' | jq
```

The release must fail on **valid** SQL to exercise the *validation* classifier —
the one this chapter is about. Invalid SQL never reaches validation: it is
rejected earlier, at the parse stage as `invalid_sql`, and healed by the parse
lane instead (this is the comma trap from chapter 7). About a minute after
`rel-finance-v3` is rejected, the proposed fix appears in the UI against it: a
diff that restores `amount_eur`, already proven by a real release check.
`rel-finance-v2` from chapter 7 gets a fix too — its rejection was waiting
for the agent to have a key.

![The agent's proposed fix on the rejected release: a diff verified by a real validation run, ready for a human to review and open as a PR](img/llm-remediation-succesful-and-validated.png)

### Open the PR (GitHub App)

Seeing the fix needs only the read PAT above. **Creating** the PR from the UI
needs a GitHub App: the UI's *Open PR* action returns 503 until one is configured.
A PAT cannot do this — the PR is opened as an App installation, not as you.

Set one up once:

1. **Create the App.** GitHub → your avatar → **Settings → Developer settings →
   GitHub Apps → New GitHub App**. Give it any name (e.g. `continuo-remediation`)
   and any Homepage URL (your fork's URL is fine). Under **Repository
   permissions**, grant **Contents: Read and write** and **Pull requests: Read and
   write**. Untick **Webhook → Active** (continuo receives no webhooks). Click
   **Create GitHub App**.
2. **Copy the App ID.** On the app's page, the **App ID** is your
   `github.appId`.
3. **Generate a private key.** Same page → **Private keys → Generate a private
   key**. A `.pem` file downloads — that file is your `github.appPrivateKey`.
4. **Install the App on your fork.** App page → **Install App** → install on your
   account → **Only select repositories → your `continuo-demo-docs` fork**.
5. **Copy the Installation ID.** After installing, the browser URL ends in
   `/installations/<number>` — that number is your `github.installationId`.

Then upgrade with all three. The App ID and installation ID are numbers, but the
chart takes them as strings, so pass them with `--set-string` (plain `--set` turns
them into numbers and the upgrade fails schema validation). The private key is a
file, not a flag value (a PEM has newlines that `--set` mangles), so pass it with
`--set-file`:

```bash
helm upgrade continuo oci://ghcr.io/carolsimone/charts/continuo \
  --version 0.26.0 -n continuo --reuse-values \
  --set-string github.appId='<app-id>' \
  --set-string github.installationId='<installation-id>' \
  --set-file github.appPrivateKey=/path/to/downloaded-key.pem
```

The App credentials are read by the **ui**, which creates the PR — so restart that
deployment, not the agent:

```bash
kubectl -n continuo rollout restart deploy/ui
```

The **Open PR** button on the fix now opens a real pull request against your
fork.

---

## 9. Run it again

One green run proved the graph you bootstrapped. Close the loop by proving the
graph as it stands now — new node included, broken release excluded.

Open the UI, pick the `daily` schedule, and press **Start run** again.

The run picks up `channel_roi` as just another node: downstream of finance's
`ltv_per_user`, so it is dispatched after it, across the same four projects.
The rejected `finance:v2` is nowhere in it — production still runs the finance
that passed.

When it finishes green, read your new model's answer:

```bash
PGPW=$(kubectl -n continuo get secret continuo-postgresql -o jsonpath='{.data.password}' | base64 -d)
kubectl -n continuo exec continuo-postgresql-0 -- env PGPASSWORD="$PGPW" \
  psql -U continuo -d continuo_dbt -c \
  "select channel, users, spend_eur, roi from analytics.channel_roi order by roi desc"
```

```
  channel   | users | spend_eur | roi
------------+-------+-----------+------
 organic    |   310 |      0.00 |
 referral   |   390 |   9750.00 | 3.38
 google_ads |   709 |  18585.46 | 3.03
 meta_ads   |   324 |  11248.70 | 2.35
 tiktok_ads |   190 |   7888.94 | 2.08
 email      |    39 |   1591.56 | 1.75
 affiliate  |    38 |   7939.07 | 0.41
```

💡 That is the whole loop: four projects released independently, one graph derived
from their SQL, a new model validated against production before it could touch
it, a bad change stopped at the same gate, and a run that crosses team
boundaries in the right order every time.

---

## 10. Clean up

```bash
kind delete cluster --name continuo
docker rm -f -v continuo-registry
```

That removes everything: the cluster, all continuo components, both databases,
and the registry with every image you pushed. The only thing left on your
machine is the images in your local Docker daemon, which this clears:

```bash
docker image rm localhost:5001/core:v1 localhost:5001/finance:v1 localhost:5001/finance:v2 \
  localhost:5001/marketing:v1 localhost:5001/marketing:v2 localhost:5001/project-py:v1
```

---

## Troubleshooting

**`ErrImagePull` on a node's Job.** The image in your release body is not in
the local registry, or the node cannot reach the registry. Check that the
registry holds the tag, and that the node pulls from it:

```bash
curl -s http://localhost:5001/v2/<project>/tags/list
docker exec continuo-control-plane crictl pull localhost:5001/<project>:<tag>
```

A failed `crictl pull` means the node does not use the registry: check the
`hosts.toml` step of chapter 2, and that the cluster was created with the
registry patch of the install guide. A rebuilt image has a new digest: push it,
and release again with a new `release_id` and `$(digest <project> <tag>)`.

**A release answers `400` and names `image_digest`.** The body has no
`image_digest`, or not one of the form `sha256:` and 64 hex digits. Check that
`digest <project> <tag>` prints a digest in this terminal: the function exists
only in the shell where you defined it (chapter 2).

**Every attempt of a project fails `image_user`.** The project's image runs as
root or names its user by name. Its Dockerfile needs `USER 1000:1000` (or
another number that is not 0). Rebuild, push and release again.

**A Job fails `recipe_refused` with `unknown_secret_role`.** The project is not
in `worker.secretRoles`, or is there under another name. The name must be the
`project` your release sends. Add it to `continuo-values.yaml` and upgrade
again, as in chapter 2.

**The Workers page shows the worker not ready.** The page names the check that
failed and why. A `warehouse` check that fails names the Secret of a
`worker.secretRoles` entry that does not exist or holds the wrong login.

**An API call answers `401` with `"code": "invalid_token"`.** Your `TOKEN` is
older than one hour and has expired. Run the `TOKEN=...` command from chapter 3
again.

**A release sits in `received` and never moves.** Releases run a FIFO queue —
one release is active at a time, and each terminal outcome advances the next. A
release stuck earlier in the queue therefore blocks every release behind it.
Open the **Releases** page in the UI: it lists every release with its status, and
the oldest one that is not terminal is the one holding the queue.

**A python node fails at run time with `carries no explicit tag or digest`,
and the run never finishes.** The python release was posted with a bare
`image_tag` like `"v1"`. A python release's `image_tag` is used exactly as
written as the full image reference (`localhost:5001/project-py:v1`); with a
bare tag continuo cannot build the Job and the node fails without ever
creating one.
Cancel the run, re-release the python project with the full reference (a new
`release_id`, and re-upload its bundle under that id), and run again.

**A python release sits in `parsing` and never moves.** Its `odcs-bundle.json` is
not where continuo expects it. Unlike a dbt project — whose manifest continuo
compiles itself — a python project's bundle is uploaded by the *caller*, and
a missing object leaves the parse retrying against a 404. Confirm the object
exists at the canonical key:

```bash
aws --endpoint-url http://localhost:9000 s3 ls \
  s3://continuo/<project>/<release_id>/odcs-bundle.json
```

**A python release is rejected with `invalid_contract`.** At least one contract
file is not valid. The release page names each failed node with its problems,
as `<path>: <message>`. On your machine, `continuo-runtime validate` on the
`contracts/` folder shows the problems one file at a time. It stops at the first
file that fails, while the release names every failed contract. Fix each file
and release again with a new `release_id`. The
[Python contracts](contracts.md#what-continuo-refuses) page lists what continuo
refuses and why.

**A dbt release is rejected with `invalid_contract`.** At least one dbt node's
contract is not valid, or a seed's declared columns and CSV header differ. The
release page names each failed node with its problems. On your machine,
`continuo-contracts dbt check` on the project folder shows the problems it can
find without compiling the SQL: `dbt parse` compiles nothing, so it cannot see a
table that only the compiled SQL names. Fix each one and release again with a
new `release_id`.
[What makes a dbt contract invalid](contracts.md#what-makes-a-dbt-contract-invalid)
lists them.

**A python release is rejected with `invalid_artifact` and a detail that starts
`the bundle was written by continuo-contracts`.** The runtime that packed your
contracts carries a newer contract library than the one your install runs.
Pin an older `continuo-python-runtime` in CI, or upgrade continuo. See
[the library version CI must pin](contracts.md#the-library-version-ci-must-pin).

**A release is refused with a `400` that says `unknown manifest kind`.**
The post names a kind continuo does not read: the kinds are `dbt`, `python` and
`ontology`. A Python project is released with
`"kind": "python"` and the bundle that `continuo-runtime pack` writes from the
project's `contracts/*.odcs.yaml` files. Change the kind in your CI and post the
same bundle again.

**A release sits in `compiling` and then rejects with `compile_failed`.** Your
dbt project does not compile. The most common cause is a `{{ ref() }}` pointing
at a model in a *different* project — see the cross-project rule in chapter 1.

**A validated release is rejected with `relation "analytics.…" does not
exist`.** The release was validated before the tables it reads physically
existed — usually a cold install where a project was released with
`"bootstrap": false` before the first full run. Bootstrap every project first
(chapter 4), run the schedule once (chapter 5), then re-release with a new
`release_id`.

---

## Where to go next

You now have the whole model in your hands: a project is onboarded by publishing
an image and calling `POST /api/v1/releases`, and everything after that — the graph, the
ordering, the validation, the rejection — is derived.

Running it for real changes three things. Your images come from your
company's registry rather than a local one, which is the
`global.teamImagePrefix` value. Your warehouse is your warehouse rather than
the bundled Postgres, which is the `validation.*` block. And each project signs
in with logins of its own, which is `worker.secretRoles`
([deploy/WAREHOUSE-LOGINS.md](../deploy/WAREHOUSE-LOGINS.md)). All three are
covered in [deploy/README.md](../deploy/README.md), and the full image
contract your projects must satisfy is in
[deploy/dbt-image-contract.md](../deploy/dbt-image-contract.md).

To write the contracts of a Python project, and to read them from another tool,
see [Python contracts](contracts.md).
