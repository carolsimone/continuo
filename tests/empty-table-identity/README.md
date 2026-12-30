# The identity test

A release check builds each changed node's table empty, in the candidate schema,
and copies there, empty, the production tables that the changed nodes read.
This test holds the rule those tables must keep: their columns, types, sizes and
required columns are the ones a production run creates, for every kind of node
and on every warehouse engine.

## Run it

```bash
make test-empty-table-identity ENGINE=postgres   # or trino, duckdb
```

It needs Docker alone. It starts what the engine needs of `docker-compose.yml`
and leaves it running for the next run; `make test-deps-down` stops it. CI runs
the three engines at the same time, in the `empty-table-identity` job of
`ci-sharded.yml`, on every pull request that changes more than documentation.

| Engine | Warehouse | Compose service |
|---|---|---|
| `postgres` | the stack's Postgres 16 | `empty-table-identity-postgres` |
| `trino` | Trino 476 with an Iceberg REST catalog | `empty-table-identity-trino` |
| `duckdb` | DuckDB over a DuckLake whose catalog is in Postgres 18 | `empty-table-identity-duckdb` |

## What it does

1. `production.py` builds both projects with rows, twice: `dbt seed` (on Trino
   through `continuo-dbt --seed-load=trino`) and `dbt build` of the team's dbt,
   and `continuo-runtime run` for each Python node. New rows arrive between the
   two runs.
2. `check.py` builds both projects empty with the commands of a release check's
   Jobs: `continuo-dbt` with `dbt compile`, `continuo-dbt --empty-seed` with
   `dbt seed`, and `continuo-runtime validation-op` for each model, snapshot and
   Python node. It also copies every production table, as a check does for a node
   the release does not change.
3. `comparison.py` compares every column's name, type, size and whether it is
   required, and words each difference:

   ```text
   t_contract.code: production varchar(10), check varchar(2)
   ```

The image starts from the runtime image that a release check runs on the engine,
at the version the install runs (`scripts/check-validation-image-pin.sh` holds
the two together). It adds the team's dbt and `continuo-dbt`.

## The projects

- `dbt-project/`: a view, tables, incremental models with and without a key, a
  snapshot, a seed, an enforced contract on a table, a view and an incremental
  model, a pivot, and models that read the seed, the snapshot, the pivot and the
  table with a contract.
- `python_project.py`: `python-node` and `python-api` in the modes `replace`,
  `append` and `upsert`, and `python-csv`, with a column of every type a contract
  may name.

## Known differences

`known_differences.yaml` lists, per engine, where the two differ today. The test
fails on a difference that is not in the list, and on a line of the list that it
no longer finds. A change that removes a difference also removes its line.

The list is about the tables built from the nodes' own code. A table copied from
production has one difference, the same on every engine: a required column is no
longer required. `test_identity.py` holds it.

## Add a warehouse engine

`TestEveryWarehouseEngineRunsTheIdentityTest` in `pkg/deploycheck` fails until an
engine of `pkg/warehouse` has all of these:

1. A service `empty-table-identity-<engine>` in `docker-compose.yml`.
2. Its place in the matrix of the `empty-table-identity` job of `ci-sharded.yml`.
3. A list in `known_differences.yaml`, empty when the engine has no difference.

It also needs a class in `warehouse.py`, a target in `dbt-project/profiles.yml`,
a dependency group with its dbt adapter in `pyproject.toml`, and its name in the
`test-empty-table-identity` target of the `Makefile`.
