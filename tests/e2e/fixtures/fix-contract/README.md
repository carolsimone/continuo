# The fix contract test

A dbt model's YAML and a Python node's data contract hold the type and the size of
each column. When an upstream column changes, they stay as they were. "Fix
contract" finds the type and the size that each SQL file gives, and writes them
into the contracts.

This folder holds one example of it and the result of each case, written by hand
before any code ran. `tests/e2e/fix_contract_test.go` holds continuo against it on
the three warehouse engines continuo supports.

"Fix contract" is not built. So the test runs one case, which proves the types,
and skips the others. Each skipped case names the issue that builds its step.

## The example

Two dbt projects and one Python project, all on the schedule `fix-contract`:

```
e2e_raw.fix_contract_orders
└─ fc_level_1              core      incremental
   ├─ fc_own_rows          core      incremental, reads its own rows too
   ├─ fc_snapshot          core      snapshot
   ├─ fc_arrow_script      python    calculates with pyarrow
   │  └─ fc_reads_script   finance   a table downstream of the Python node
   ├─ fc_plain_script      python    calculates with a plain Python list
   └─ fc_level_2           core      incremental
      ├─ fc_view           core      view, whose YAML has no types
      ├─ fc_calculation    core      a product, a sum of two columns, a joined text
      ├─ fc_sum            core      sums and a count
      ├─ fc_union          finance   two columns in one
      └─ fc_level_3        finance   incremental
```

The release `upstream-column-changes` changes one file, `fc_level_1.sql`. Each
column is named after its change:

| Column | Before, and in every contract | After |
|---|---|---|
| `bigger_number` | `decimal(3,0)` | `decimal(10,0)` |
| `longer_text` | `varchar(5)` | `varchar(50)` |
| `more_decimals` | `decimal(6,2)` | `decimal(10,4)` |
| `integer_to_bigint` | `integer` | `bigint` |
| `number_to_text` | `integer` | `varchar(20)` |
| `date_to_timestamp` | `date` | `timestamp(6)` |
| `smaller_number` | `decimal(10,0)` | `decimal(5,0)` |

[`types.yaml`](types.yaml) has the type each column of each node then gets, on each
engine, with the reason where it is not obvious.

## The case that runs

`production-built-new-has-the-types-written-by-hand` proves `types.yaml`. The
warehouse holds none of the tables. The test releases `core`, `python` and
`finance` with the change in place, adds the orders 3 and 4, runs the schedule once,
and compares every column of production with `types.yaml`. Each release goes through
a release check.

Two of the four rows:

| `id` | `bigger_number` | `longer_text` | `more_decimals` | `number_to_text` |
|---|---|---|---|---|
| 1 | 7 | `ab` | 1.25 | `10` |
| 3 | 9999999999 | `a text that only the new size has room for` | 1.2345 | `A-30` |

The orders 1 and 2 fit the old and the new types, so the projects run green on them
before the change too. Every case that waits starts with these two. The orders 3 and 4
fit only the new types, so a green run proves that the tables have room for them. The
old contracts do not stop that run, because none of them is enforced: dbt then only
reads them. A Python node's table always has the types of its data contract. So here
the release `script-type-in-the-contract` gives `fc_arrow_script` the types its script
gives.

## The cases that wait

[`cases.yaml`](cases.yaml) has the expected result of each. Its header explains the
fields.

The first six cases are one press of the button, on the schedule. Each of the four
cases that add nodes of their own is a press on one of these nodes (`pressedOn`). Other
contracts are out of date there too, so a press on the project `core` would also open a
pull request for `fc_sum` and `fc_view`.

| Case | Example | Expected result | Waits for |
|---|---|---|---|
| `an-upstream-column-changes` | `fc_level_3.bigger_number`, in the other dbt project and two levels downstream of the change, says `decimal(3,0)` | to fix: `decimal(10,0)`. The contract of `longer_text` is to fix on Postgres alone: `varchar(5)` makes a text with no size on Trino and DuckDB, as the SQL file does. | #1510 |
| `a-sum` | `fc_sum.total_decimals` says `decimal(12,2)` | to fix: `decimal(38,4)` on Trino and DuckDB, `numeric` on Postgres | #1510 |
| `no-types-in-the-yaml` | `fc_view` names its columns and no type | to fix: the three types are added. The model has no `enforced` before or after. | #1510 |
| `right-in-another-spelling` | `fc_level_1` says `int` and, on Postgres, `text`. The table has `integer` and `character varying`. | right: nobody touches the contract | #1510 |
| `a-script-that-says-its-type` | `arrow_script.py` gives `multiplied` the type `decimal128(21, 4)` with no rows and with one | to fix: `decimal(21,4)` in the data contract | #1510 |
| `a-script-that-does-not` | `plain_script.py` returns `sum(numbers)`: the integer 0 with no rows, a decimal with one | please check | #1510 |
| `reads-a-removed-column` | `fc_regions` reads `manager`, which the ingestion tool has dropped. `fc_region_names` reads `fc_regions`. | `fc_regions` cannot be built, with dbt's message. `fc_region_names` gets no answer. | #1510 |
| `waits-for-a-table-that-is-behind` | `fc_enforced` has an enforced contract with `decimal(3,0)`. `fc_level_1.sql` gives `decimal(10,0)`, and production's table still has `decimal(3,0)`. | waiting: `fc_level_1` must be altered first. No pull request. | #1510 |
| `two-projects-must-change-together` | `fc_stock` in `core` and `fc_stock_report` in `finance` have enforced contracts with `integer`. The column becomes a `bigint`. | both are waiting, and both are named. No pull request. | #1510 |
| `the-pull-request-is-merged` | The contracts have the types of `types.yaml`, and an order with 9999999998 arrives | the release of each project passes, the next run is green, and a second press finds nothing to fix. Then one more release of `core` and of `finance` enforces the contracts, and it and its run are green too. | #1511 |
| `two-projects-go-live-together` | `fc_stock` and `fc_stock_report` again | both go live at once, and the next run is green with 3000000000 pieces | #1506 |

When a step is built, take `waitsFor` away from its cases and give the test the code
that runs them.

## The files

- `core/`, `finance/`, `python/`: the projects before the change. The test adds the
  dbt profile and the schema macro of [`../schema-check/dbt`](../schema-check/dbt).
- `releases/<name>/<project>/`: only the files a release changes.
- `types.yaml`: the right type of each column, on each engine.
- `cases.yaml`: the state of each column in each case.

The test reads both YAML files before it starts, and fails when a case names a
node, a project or a state that does not exist, or when a type or a message is missing
on one of the engines.

## Run it

It runs on the same stack as the schema check test, whose
[README](../schema-check/README.md#run-it) says how to set it up for an engine:

```bash
docker exec e2e-runner go test -v -count=1 -timeout 100m -run '^TestE2E_FixContract_' /app/tests/e2e/...
```

In CI it runs on Postgres with the rest of the e2e suite (`ci-sharded.yml`), and on
Trino and DuckDB in `warehouse-e2e.yml`, as the schema check test does.
