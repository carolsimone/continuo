# The schema check test

`tests/e2e/schema_check_test.go` sends releases through continuo, the way a
team's CI does, and checks how each one ends against a result written by hand.
It runs on the three warehouse engines continuo supports.

It is one of the two tests of the schema check.
[`tests/empty-table-identity`](../../../empty-table-identity/README.md) compares
the empty tables of a release check with production's, with no continuo running.
This one runs the whole stack.

## What it does

1. It builds one base image for the stack's engine
   (`tests/empty-table-identity/Dockerfile`): the engine's runtime, and a dbt of
   the team's own.
2. It loads the tables no project builds, in `e2e_raw`.
3. It releases the dbt project (`schema-check-dbt`) and the Python project
   (`schema-check-python`). Both go through a release check. Then the whole
   schedule `schema-check` runs, and every node must be green. The dbt models in
   `models/tables` are on that schedule. Those in `models/views` are on
   `schema-check-views`, which the test never runs: they are views below a Python
   node's table, so each run that builds that table new builds them again. No run
   has a task for a model in `models/inlined`: it is `ephemeral`, so dbt puts its
   SQL into the models that read it and builds nothing for it.
4. It goes through the cases below, in order. Each is one release of one project:
   the live files with the files of `releases/<case>` on top, in an image of its
   own.
5. After each release that goes live without a warning, the whole schedule runs
   again, and every node must be green. A rejected release changes nothing. Each
   release builds on the ones before it, so the first case that fails ends the
   test.

A warning is an entry of the list `warnings` in the answer of
`GET /api/v1/releases/{id}`. The API has no such list until #1437, so until then
the test sees no warning.

## The cases

| Case (`releases/<case>`) | The release | Expected result | Waits for |
|---|---|---|---|
| `enforced-contract` | A model with an enforced contract, and a model that reads it through an `ephemeral` model | goes live | — |
| `snapshot` | A changed snapshot, and a model that reads `dbt_valid_to` | goes live | — |
| `hooks` | The project gets hooks | goes live, and no hook ran in the check | — |
| `contract-too-small` | The SQL gives a larger size than the contract | rejected; the message names the column and both sizes | #1437 |
| `text-without-size` | Text with no size, and the contract has a size | Postgres: goes live with a warning. The other two engines keep no size of a text, so the case is skipped there. | #1437 |
| `sum-in-a-small-number` | A `sum()`, and the contract says `decimal(7,2)` | Postgres and Trino: goes live with a warning. DuckDB: rejected. The message says to write `decimal(38,2)`. | #1437 |
| `sum-in-the-largest-number` | A `sum()`, and the contract says `decimal(38,2)` | goes live, no warning; the next run stores a sum over 99,999.99 | #1437 |
| `node-below-too-small` | A number gets bigger, and an unchanged node below still allows the old size | rejected; the message names that node, its column and the size it needs | #1437 |
| `filter` | Only a filter changes, in a table and in an incremental table | goes live, no schema warning; after the next run the table has no `TEST` row, and the incremental table keeps its old one | #1438 |
| `new-column-in-an-incremental-table` | A new column in an incremental table | goes live with a warning that the table needs a backfill and names the column | #1438 |
| `views-on-a-python-table` | The dbt project gets a view on the table of a Python node that replaces all its rows, and a view on that view. Both are on another schedule. | goes live; after each run of the Python node both views return the new rows | |
| `python-replace` | The same Python node gets a bigger number and a new column | goes live, no warning; the next run's table has the columns written in the test, and both views return its rows, the first one with the new column | |
| `longer-text-during-a-run` | A Python contract gets a longer text, while a run of the old code is in progress | goes live; the old run finishes, and the next run loads a long value | #1439 |
| `view-made-by-hand` | A column gets bigger, and a person made a view on the table by hand | goes live; on Postgres the view is deleted and the log names it, on Trino and DuckDB it still works | #1439 |

A case that waits for an issue is skipped, and the skip names the issue. The
issue that makes a case pass removes the case's `waitsFor` in
`schemaCheckCases`, which turns it on for every engine, and its entry in the
last column here.

## Run it

The test runs on the engine the stack was set up for. Name it when you set the
stack up:

```bash
WAREHOUSE_ENGINE=trino bash scripts/setup.sh    # or duckdb
bash tests/e2e/start-components.sh
docker compose up -d ui
bash tests/e2e/deploy-worker.sh
docker exec e2e-runner go test -v -count=1 -timeout 100m -run '^TestE2E_SchemaCheck_' /app/tests/e2e/...
```

`setup.sh` writes the engine into `.env`, so the later commands use it too, and
so does the next `setup.sh` that names none. Name `postgres` to go back. On Trino
and DuckDB run only this test: the SQL of every other test's project is
Postgres's.

| Engine | The stack's warehouse | How a Job reaches it |
|---|---|---|
| `postgres` | the database `continuo_dbt` of the compose Postgres | port 5432 of the docker bridge's gateway |
| `trino` | Trino over Iceberg (`seed-load-trino`): its catalog is `seed-load-iceberg-rest`, its files are in MinIO | port 28080 |
| `duckdb` | a DuckLake: its catalog is the database `e2e_lake` of the compose Postgres, its files are in MinIO (`s3://continuo/e2e-lake/`) | ports 5432 and 9000 |

In CI the test runs on Postgres with the rest of the e2e suite, on every pull
request (`ci-sharded.yml`). `warehouse-e2e.yml` runs it on Trino and DuckDB every
night, before a release of continuo (`release.yml`), and on a pull request that
changes the test, its projects, their base image or a script that only prepares
the warehouse (`paths` in that file). A change of the rest of the stack, such as
`docker-compose.yml`, is tested there the next night.

## The files

- `dbt/`: the dbt project of the first release. `profiles.yml` has one target per
  engine, and reads what the warehouse Secret holds. A model's folder,
  `models/tables` or `models/views`, sets how dbt builds it and its schedule.
- `python/`: the contracts and scripts of the Python project of the first release.
- `releases/<case>/`: only the files a case changes, under `dbt/` or `python/`.
- `Dockerfile`: the image of one release, one target per project.
- `warehouse.py`: runs the test's own SQL on any of the three engines.

## Add a case

1. Put the files the release changes under `releases/<case>/dbt` or
   `releases/<case>/python`. A case changes one project.
2. Add the case to `schemaCheckCases` in `schema_check_test.go`, with the result
   you expect, written by hand.
3. Add its row to the table above.
