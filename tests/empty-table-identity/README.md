# The identity test

A release check builds, empty and in the candidate schema, the table of each
changed node and of each node below one from the node's own code. The other
tables those nodes read it builds there from their production shape. This test
compares the columns, types, sizes and required columns of both kinds of table
with the ones a production run creates, for every kind of node and on every
warehouse engine, and holds that they are the same but for the known differences
below.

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
   `dbt seed`, and `continuo-runtime validation-op` for each Python node. For each
   model and snapshot it runs the steps of their Job: `continuo-runtime
   validation-op` writes the SQL that returns no row and, for a snapshot, copies
   production's table with no rows; `continuo-dbt --empty-run` runs the team's
   `dbt run` or `dbt snapshot` on it; and `continuo-runtime validation-op` reads the
   new table's columns. It then builds every table from its production shape too, as a
   check does for the other tables its nodes read.
3. `comparison.py` compares every column's name, type, size and whether it is
   required, and words each difference:

   ```text
   t_contract.code: production varchar(10), check varchar(2)
   ```

The image starts from the runtime image that a release check runs on the engine,
at the version the install runs (`scripts/check-validation-image-pin.sh` holds
the two together). It adds the team's dbt and `continuo-dbt`. The projects of the
schema check test ([`tests/e2e/fixtures/schema-check`](../e2e/fixtures/schema-check/README.md))
and the fix contract test ([`tests/e2e/fixtures/fix-contract`](../e2e/fixtures/fix-contract/README.md))
build on it too.

## The projects

- `dbt-project/`: a view, a materialized view (on Postgres), tables, incremental
  models with and without a key and one whose rows are in a folder the project
  names (on Trino), a snapshot, a seed, an enforced contract on a table, a view and an incremental
  model, a pivot, and models that read the seed, the snapshot, the pivot and the
  table with a contract. Four models hold the check to the team's own SQL:
  - `t_own_text`: columns whose name or type changes when a parser prints the SQL
    again, and a comment at its end.
  - `t_by_table`: columns written with their table, beside a relation with the name
    of its schema.
  - `v_semicolon`: a view whose SQL ends in a `;` on Trino, where dbt builds it.
  - `t_semicolon`: a table whose SQL ends in a `;`. No engine creates it, so
    `production.py` leaves it out, and a test of its own holds that it fails in
    production and in the check.
  One more model, `c_other_type`, has an enforced contract that names another type
  than its SQL gives. No engine creates it either: the project's own dbt refuses it,
  and a test holds that it does so in production and in the check.
- `python_project.py`: `python-node` and `python-api` in the modes `replace`,
  `append` and `upsert`, and `python-csv`, with a column of every type a contract
  may name.

## Known differences

`known_differences.yaml` lists, per engine, where the two differ. The three lists
are empty. The test fails on a difference that is not in the list, and on a line
of the list that it no longer finds. A change that removes a difference also
removes its line.

The list is about the tables built from the nodes' own code. A table built from
its production shape has one difference, the same on every engine: a column that
production requires is not required there. `test_identity.py` holds it.

## Add a warehouse engine

`TestEveryWarehouseEngineRunsTheIdentityTest` in `pkg/deploycheck` fails until an
engine of `pkg/warehouse` has all of these:

1. A service `empty-table-identity-<engine>` in `docker-compose.yml`.
2. Its place in the matrix of the `empty-table-identity` job of `ci-sharded.yml`.
3. A list in `known_differences.yaml`, empty when the engine has no difference.

It also needs a class in `warehouse.py`, the command of its seed load in
`production.py` (`_load_seeds`), a target in `dbt-project/profiles.yml`,
a dependency group with its dbt adapter in `pyproject.toml`, and its name in the
`test-empty-table-identity` target of the `Makefile`.
