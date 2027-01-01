# dbt image contract

What a team's dbt image must provide to run under continuo.
continuo runs your image as Kubernetes Jobs for scheduled runs, for the compile of
a release, and to create the empty tables of its changed seeds, models and snapshots: execution-controller writes the recipe of each Job,
and the worker creates it; this page is the contract those Jobs assume. The reference implementation is the
[`continuo-demo`](https://github.com/carolsimone/continuo-demo)
repository.

For `python-node` nodes, whose images are resolved and configured differently,
see [`python-image-contract.md`](python-image-contract.md).

## Image resolution

execution-controller composes your image reference as
`<teamImagePrefix>/<project-name>:<IMAGE_TAG>` — e.g. Docker Hub user +
repository named after the project. `global.teamImagePrefix` in the chart
feeds the prefix; with an empty prefix the reference is the bare
`<project-name>:<tag>`. The tag is always explicit;
there is no `:latest` fallback.

The release names the image's digest too (`image_digest` on
`POST /api/v1/releases`, `sha256:` followed by 64 lowercase hex digits, as your
registry reports it after the push), and every Job of the release that runs your
image runs `<teamImagePrefix>/<project-name>@<digest>`: those of its release check,
every task of a run on the release and a fix's release check of it. A digest
names the image's content, so a tag pushed again after the release cannot
change what runs. A release without it is refused (`400`), so the image must
live in a registry the cluster pulls from: an image side-loaded onto the nodes
has no digest a Job can pull it by. Only a stored release that names no digest runs its image by tag.

## What your container must do

The Job runs a command resolved from the chart's `dbt-commands.yaml`
(ConfigMap, see `deploy/continuo/files/dbt-commands.yaml`). The built-in default
is plain dbt — e.g. `dbt run --select <node>`. You can also override these
commands with your own — say, a CLI that wraps dbt inside an internal tool — so a
non-standard dbt container runs under continuo without change.

The worker runs a command with the project's login only when the customer's
policy file (`worker.policy`) lists it for the project's image: the chart's
starting file lists the commands of its own `dbt-commands.yaml`, so a file of
your own whose commands start with other words lists them there too, or the
Job is refused with `policy_refused`, naming the command.

The contract is **fail-closed**: an override block must define all eight
operations (`run`, `seed`, `snapshot`, `seed_build`, `test`, `build`,
`compile`, `parse`) or execution-controller refuses to boot. `{{ node }}` and
`{{ target_schema }}` placeholders are substituted at dispatch time.

Your `run` and `snapshot` commands also run in each release check, on every
changed model and snapshot, with no rows (see "What a release check runs of
your project" below).

Your `seed` command is the plain load, plain `dbt seed`, not `--full-refresh`.
It is what execution-controller runs for every automatic, scheduled or
promoted-release seed load. On Postgres and DuckDB it truncates the table and
inserts the rows, or drops the table (with cascade on Postgres) and creates it again when the seed sets
`+full_refresh: true`. On Trino execution-controller runs it through
`continuo-dbt` with continuo's seed load macro, which replaces the table in one
commit and never drops it.
When a load drops or replaces the table, continuo rebuilds the views and
materialized views that read it in the same run.

Your image should also provide a model-rebuild verb (backs the `full_refresh`
command, e.g. `dbt run --full-refresh --select <node>`) and a seed-rebuild verb
(backs the `seed_full_refresh` command, e.g. `dbt seed --full-refresh --select
<node>`). Unlike the required operations above, `full_refresh` and
`seed_full_refresh` are both optional — a block that omits either still boots —
but a project missing the one an operation needs fails that task with
`full_refresh_undefined` or `seed_full_refresh_undefined` before any container
starts, with no fallback to another block's command. continuo runs them for an
operator's single-node full refresh, for a seed (on any warehouse) whose columns change
while it leaves `+full_refresh` unset (`seed_full_refresh`), and for a Trino
materialized view below a seed or a Python node whose table was created again
(`full_refresh`).

Your image must therefore contain a working dbt project (or a wrapper that
behaves like one) at the path your commands assume, with a `profiles.yml`
that connects using the environment below.

## The user your image runs as

Your image names its user by number, a number other than 0 (`USER 1000:1000`),
so Kubernetes can check that the container is not root. That is all continuo
asks of your image beyond your own dbt and your project: it needs nothing of
continuo's, no program and no base image.

Every container of your image runs under Kubernetes' Restricted settings: as
the user your image names (continuo never picks one), with `runAsNonRoot`,
every capability dropped, no privilege escalation and the `RuntimeDefault`
seccomp profile, in the working folder your image names. The kubelet refuses to
start an image whose user is a name (`USER dbt`), which it cannot check is not
root, or root (`USER 0`, or no `USER` at all). Every attempt of such an image
then fails as `start` `image_user`, with a message that names the container and
the user and says to name the user by number.

Your container's root filesystem is read-only. dbt writes into two scratch
folders the pod gives it, named in variables that win over the paths your image
or `dbt_project.yml` sets: its target (`DBT_TARGET_PATH`, the directory of your
project's `partial_parse.msgpack`, where continuo puts the release's parse
cache, or the copy's under `continuo-dbt`) and its log (`DBT_LOG_PATH`). Your
container also gets a `/tmp` of its own, an empty folder for temporary files.

Install dbt with its Python files compiled. Python compiles a file the first time
it loads it, and on a read-only filesystem it cannot keep the result, so an image
without the compiled files compiles all of dbt again in every pod. dbt then takes
more than twice as long to load. `pip install` compiles them unless you pass
`--no-compile`. `uv` does not, so set `UV_COMPILE_BYTECODE=1` in the Dockerfile.

A command in the dbt-commands file that names `--target-path` or `--log-path`
would send dbt's writes elsewhere, and one that names
`--partial-parse-file-path` would make dbt read another parse cache than the
release's, so execution-controller refuses to start on one.

In the pod of a task (a node of a run, not of a release check) dbt's log file
belongs to continuo: it lies in `/continuo/telemetry`, the pod's telemetry
folder, and continuo reads from it when your node's code starts and what each
query took ("What continuo measures in the pod" in
[where-a-nodes-time-goes.md](../docs/where-a-nodes-time-goes.md)). So continuo
also sets its level (`DBT_LOG_LEVEL_FILE=debug`), its format
(`DBT_LOG_FORMAT_FILE=json`) and its size (`DBT_LOG_FILE_MAX_BYTES=10485760`,
dbt's own default: a new file every 10 MiB, with the five files before it
kept). Each variable is there under dbt's newer name too
(`DBT_ENGINE_LOG_PATH` and so on), which dbt reads first, so no setting of your
image or of `dbt_project.yml` takes its place. A node command that names
`--log-level-file`, `--log-format-file` or `--log-file-max-bytes` would win over
them, so execution-controller refuses to start on one. What dbt prints, which
is the attempt's log, keeps the level and the format you chose.

Your project may write nothing else inside the image while it runs, and that
includes your image's home folder: a tool that caches files under `~` needs its
cache moved to `/tmp` (for example `ENV XDG_CACHE_HOME=/tmp/.cache` in your
image). dbt's own write there, its anonymous usage cookie (`.user.yml`), fails
without stopping dbt.

Some containers run `continuo-dbt`, continuo's own program, as their one plain
command, never through a shell. It is a static program in continuo's own
`continuo-dbt` image: an init container of that image copies it into the pod,
at `/continuo-bin/continuo-dbt`, before your container starts, so your image
needs neither the program nor a Python of continuo's. These containers run it:

- an operator's full refresh of a seed whose `+full_refresh` is false:
  `/continuo-bin/continuo-dbt --workdir=/work --full-refresh=<schema>.<table> -- <your seed command>`.
  It copies your project into a scratch folder, adds continuo's full refresh
  macro there, runs your `seed` command in the copy and checks that dbt
  created the table again (on Postgres and DuckDB it drops it, on Trino the
  seed load replaces it);
- every seed load on Trino:
  `/continuo-bin/continuo-dbt --workdir=/work --seed-load=trino -- <your seed command>`
  (with `--full-refresh=<schema>.<table>` too for an operator's full refresh of
  a seed whose `+full_refresh` is false). It adds continuo's seed load macro, a
  `seed` materialization for the `trino` adapter, to a copy of your project,
  runs your `seed` command there and checks that the macro loaded the seed;
- every seed build of a release check:
  `/continuo-bin/continuo-dbt --workdir=/work --empty-seed=<engine> -- <your seed_build command>`
  (with `--overlay=/shared/overlay --delete-list=/shared/overlay-delete-paths`
  too in the release check of a fix). It adds continuo's empty seed load to a copy
  of your project (on Postgres and DuckDB a `postgres__load_csv_rows` or
  `duckdb__load_csv_rows` macro that inserts no row, on Trino the seed load
  macro) and runs your `seed_build` command there with
  `CONTINUO_SEED_LOAD_ROWS=none`, so your dbt creates the seed's table in the
  candidate schema with the types your production load gives it and no row.
  Your project must not define that `load_csv_rows` macro itself, and your
  `seed_build` command must name no `--project-dir` that is absolute or leaves
  the image's working folder and, on Trino, where continuo-dbt reads dbt's run
  results after the load, no `--no-write-json`. The seed's check then confirms
  the table holds no row, so a seed `post-hook` that inserts rows rejects the
  release;
- every changed model and snapshot of a release check:
  `/continuo-bin/continuo-dbt --workdir=/work --empty-run=/empty-run/node.sql --node=<dbt's unique id> --node-file=<the node's file> -- <your run or snapshot command>`
  (with `--overlay=/shared/overlay --delete-list=/shared/overlay-delete-paths`
  too in the release check of a fix). It runs your command in a copy of your
  project, on SQL that returns no row (see "What a release check runs of your
  project" below);
- every team-image container of the compile Job of a fix's release check:
  `/continuo-bin/continuo-dbt --workdir=/work --overlay=/shared/overlay --delete-list=/shared/overlay-delete-paths -- <your command>`.
  It lays the fix's files over a copy of your project and runs your
  `compile` or `parse` command, or the compile extras script, there.

It starts your command in that copy as your container's own process, so the
command runs as your image would run it: your `dbt`, your Python, your user.
It removes `CONTINUO_SEED_LOAD_ROWS` from the environment of every other
command, so a value your image sets never empties a production load.

## Environment your container receives

Database (every Job that signs in): the login Secret `worker.secretRoles` maps
your project's role to is attached to your container verbatim via `envFrom`, so
your `profiles.yml` reads the deployment engine's native keys and your image
bakes that engine's dbt adapter. It is your project's `warehouse` login, or,
when a fix's release check runs the fix's code, its `warehouse_verify` login,
which reads what the project reads and creates only in the candidate schemas; give both the same keys, so one
profile serves both. It carries the company's login, never a login of
continuo's own components (see `deploy/WAREHOUSE-LOGINS.md`).

| Variable (postgres engine) | Meaning |
|---|---|
| `POSTGRES_HOST` / `POSTGRES_PORT` | warehouse Postgres endpoint |
| `POSTGRES_DB` | warehouse database (`continuo_dbt`) |
| `POSTGRES_USER` / `POSTGRES_PASSWORD` | the warehouse login and its password |

On a non-postgres deployment the Secret carries that engine's keys instead
(e.g. trino: `TRINO_HOST`, `TRINO_CATALOG`, optional `TRINO_PORT`/`TRINO_USER`/
`TRINO_HTTP_SCHEME`/`TRINO_PASSWORD`; duckdb: `DUCKDB_CATALOG_HOST`,
`DUCKDB_CATALOG_DB`, `DUCKDB_CATALOG_USER`, `DUCKDB_DATA_PATH`, optional
`DUCKDB_CATALOG_PORT`/`DUCKDB_CATALOG_PASSWORD`/`DUCKDB_S3_*`).

Run context (scheduled runs only): `TASK_ID`, `SCHEDULE_ID`,
`SCHEDULE_NAME`, `PROJECT_NAME`, `SCHEMA`, `TABLE_NAME`, `JOB_NAME`.

The seed build and the empty run of a release check receive `PROJECT_NAME`, `SCHEMA`, `TABLE_NAME`,
`JOB_NAME` — not `TASK_ID`/`SCHEDULE_ID`/`SCHEDULE_NAME` — plus
`RELEASE_ID`, `NODE_ID`, and `DBT_TARGET_SCHEMA` (the candidate schema for
the release check).

In a run, not in a release check, your container also holds the pod token: a
short-lived token for continuo's worker alone, as a file in the read-only
folder `/continuo/pod-token`. Your image needs nothing for it, and when your
code prints it, the log shows `[MASKED]`.

Your image never receives S3 credentials. The compile Job runs your `compile`
and `parse` commands as they are, as plain commands, with dbt's target path
set to a scratch folder of the pod (`DBT_TARGET_PATH=/compile-target`, and
`/parse-prod-target` or `/parse-candidate-target` for the parse cache). The
`compile` command runs through continuo-dbt, continuo's own program, which a
first container of continuo's image copies into the pod: once dbt compiled
your project, in your image's own project directory, it writes each node's
compiled code into one archive beside the manifest. Your image needs nothing
for it but a user named by number. continuo's worker stages out what was
written there: the manifest is stored at
`s3://<bucket>/<project>/<release-id>/manifest.json`, and each node's compiled
code beside it under `compiled/<unique_id>.sql`. The parse command runs twice,
the second time with dbt's whole debug log in one file (`DBT_LOG_PATH`,
`DBT_LOG_LEVEL_FILE=debug`, `DBT_LOG_FILE_MAX_BYTES=0`), which a continuo
container reads. So your image's dbt must be dbt-core 1.5.5 or later, which reads
those variables, and the `compile` and `parse` commands must let dbt write where
they say: execution-controller refuses to boot on a dbt-commands file whose
`compile` command names `--target-path` or `--log-path`, or whose `parse` command names
`--target-path`, `--partial-parse-file-path`, `--log-path`, `--log-level-file`
or `--log-file-max-bytes`. `compile.manifest_path` names your project's own
target directory, where a run pod finds the parse cache.

## What the compile Job needs from your image

After `dbt compile`, the compile Job runs continuo's `compile_extras.py` with
your image's `python3`, in a container of your image of its own that gets no
warehouse login, and the worker stages the `compile-extras.json` it writes
out beside `manifest.json`. The file carries the inputs a node's code fingerprint
needs and the manifest lacks: raw seed bytes and headers, the `flags:` block
and library versions. The script also writes one seed check file per seed
(its CSV text, delimiter and declared column types), which the release
check's seed check reads and continuo deletes when the check ends. A seed
whose check file would hold more than 64 MiB, or that would take the
project's seed check files past 1 GiB in all, gets a file with only its CSV
header: its release check then confirms that its candidate table is empty
but checks none of its values, and the compile log names it. So:

- `python3` must be on the image's `PATH`, and must be the Python that runs
  dbt, so that it imports the same dbt packages your project uses. An image
  without `python3` fails its compile: the container runtime cannot start the
  `compile-extras` container.
- The script reads the dbt project the `compile` command reads: the
  command's own `--project-dir` when it has one (a relative one under the
  directory the command runs in), otherwise the directory the command runs in,
  your image's `WORKDIR`. It reads `dbt_project.yml` and the seed files there
  as your image ships them (with a fix's files laid over them), not as the
  `compile` container leaves them: install dbt packages and write seed files
  when you build the image, never in the `compile` command.
- Every command runs with the container runtime's umask (0022), and continuo's
  containers that read what dbt wrote (the manifest, the parse cache, the
  rehearsal's log) run as another user. A command that sets a stricter umask
  leaves those files unreadable to them, and the compile leg fails.
- Every run command (`run`, `seed`, `snapshot`, `seed_build`, `test`, `build`,
  and the optional `full_refresh` and `seed_full_refresh`) must parse with the
  same `--vars`, `--target`, `--profile`, `--profiles-dir` and `--project-dir`
  values as the `compile` command, because the fingerprint is computed from
  the compiled project and a run that parsed another project would execute
  code the hash does not cover. execution-controller refuses to boot when they
  differ; `--profiles-dir /project` and `--project-dir /project` count as the
  image default, equal to leaving the flag out, and `-t` counts as `--target`.

## What a release check runs of your project

A release check creates the table of each changed model and snapshot with your
own dbt, in your own image, with your project's login. So the table has exactly
the columns, types and sizes your project gives it in production, and your
materializations, your settings and your macros all take part. It holds no row,
and it lies in the release's candidate schema, which is deleted after the check.

This holds for a snapshot and for a model whose `materialized` is `table`,
`view`, `incremental` or `materialized_view`. continuo builds the check's table of
every other model itself, from the model's compiled SQL: an `ephemeral` model has no
table in production, and `external` and `table_function` on DuckDB, or a
materialization you wrote under a name of its own, can write outside the candidate
schema. The types of such a table can differ from production's.

For each of these nodes, continuo runs your `run` or `snapshot` command in a copy
of your project, in which it changed these things:

- **The SQL returns no row.** dbt runs the node's compiled SQL on the tables of
  the candidate schema, inside a select that returns nothing. Your node's own text
  is read only for its settings, so no query in it runs.
- **No hook runs.** A node's `pre-hook` and `post-hook`, and the `on-run-start`
  and `on-run-end` of your project and its packages, are off.
- **No grant runs.**
- **A snapshot starts from production's columns.** When production has the
  snapshot's table, dbt finds an empty copy of it.
- **The table goes to the candidate schema, and to no other place.** A node set to
  another database is built in the database of your profile. On Trino the settings
  that name a folder for the rows (`location`, `external_location` and
  `storage_schema` of `properties`, and `storage_uri`) are left out.
- **No foreign key is made.** The tables of the check hold no key a foreign key
  could name. The other constraints of a contract stay.

What this asks of your project:

- It must not define a macro named `run_hooks` or `apply_grants`. With one of its
  own, continuo cannot switch hooks or grants off, and the release is rejected
  with a message that names the file.
- Its `generate_schema_name` macro must use `DBT_TARGET_SCHEMA`, as the next
  section says. A node your project still puts in another schema stops the check
  before anything is created there. A snapshot's own `target_schema` is replaced for
  the check. When your project has a `create_schema` macro of its own, dbt can create
  that other schema, empty, before the check stops.
- Your `dbt_project.yml` must set no `target_schema` or `target_database` for a snapshot
  of a package. dbt puts your settings over the package's, and over the ones of the
  check, so the check stops before it builds that snapshot.
- Write `macro-paths` and `packages-install-path` in `dbt_project.yml` as plain
  paths, not as Jinja, and keep both folders inside your image's working folder.
- What your project has dbt do besides, while it creates a table, it does in the check
  too: a `sql_header`, or a macro or materialization of dbt's that you replaced under
  its own name. continuo cannot tell what such code writes, so when it writes to
  another table, have it write nothing while `DBT_TARGET_SCHEMA` is set.
- Your `run` and `snapshot` commands must run dbt on the project in the folder they
  start in, or on a relative `--project-dir` inside it. continuo refuses an absolute
  one before it starts the command, and a command of your own that runs dbt on another
  copy of the project fails the check. continuo sees that with dbt 1.7 or later; with an
  older one the node is built from your own code, in the candidate schema.
- They must let dbt write its run results, so they must not name `--no-write-json`.
  Without them continuo cannot tell whether dbt built the node, and rejects the release.
- A changed model must be written in SQL. A dbt model written in Python cannot be
  checked, and its release is rejected.

When dbt cannot create the table, the release is rejected with dbt's own message,
for example the one of an enforced dbt contract that does not match the SQL. On
DuckDB, where dbt also compares the sizes of numbers, a line in front of that message
says what to change.

When dbt created the table of a model with an enforced dbt contract, continuo compares
the declared sizes with the ones the model's SQL gives. A column that is too small for
its SQL rejects the release or gives a warning: see
[The sizes of an enforced dbt contract](../docs/contracts.md#the-sizes-of-an-enforced-dbt-contract).

The check builds one node at a time. continuo cuts the `--select` you give `dbt` down
to that node. It cannot do so inside a script or a program of your own. When that selects
more nodes, the others are stopped before they create anything, and the check does not count
them, but dbt runs the queries in their Jinja first, as the compile of the release does.
A materialization of dbt's that you replaced must call dbt's `run_hooks` to be stopped
so, as dbt's own do.

## The `generate_schema_name` macro required for validation/releases

Your dbt project MUST route schema resolution through a `generate_schema_name`
that honours `DBT_TARGET_SCHEMA`. dbt has no `--target-schema` flag, so
continuo's release check passes the candidate schema through
that variable; the macro must materialize into it when it is set. Without this,
validation runs would write into production schemas.

A project with no schema customization can ship the reference macro verbatim
from `dbt/base/macros/generate_schema_name.sql`:

```sql
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set override = env_var('DBT_TARGET_SCHEMA', '') -%}
    {%- if override | length > 0 -%}
        {{ override }}
    {%- elif custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ target.schema }}_{{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
```

When `DBT_TARGET_SCHEMA` is unset, behavior is byte-identical to a project
without the macro, so production runs are unaffected.

A project that **already defines its own** `generate_schema_name` must not
replace it — dbt prefers the project's macro over any packaged one anyway. Add
the override as the first branch and keep the existing logic below it:

```sql
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set override = env_var('DBT_TARGET_SCHEMA', '') -%}
    {%- if override | length > 0 -%}
        {{ override }}
    {%- else -%}
        {# the project's existing schema logic, unchanged #}
    {%- endif -%}
{%- endmacro %}
```

The walkthrough in
[docs/run-projects-in-continuo.md](../docs/run-projects-in-continuo.md) covers
this case, including the caveat that a project already using a `DBT_TARGET_SCHEMA`
env var for another purpose must rename one of the two.

## Base image

`dbt/base` in this repo (`FROM python:3.12-slim`) is the base the in-repo e2e
fixture images build from; continuo does not publish it. It pins
`dbt-core==1.12.0b1`, `dbt-postgres==1.10.0`, `dbt-adapters==1.24.5` and
`dbt-common==1.39.0` (an unpinned install now resolves to dbt Fusion, which
dropped the Postgres adapter; dbt-adapters and dbt-common hold dbt's built-in
macros, which a node's code fingerprint leaves out, so an unpinned upgrade of
either would change what runs with no change to any hash), bakes the
macro above into `/project/macros/` and runs as user 1000. A team image meets
this contract on any base of its own.
