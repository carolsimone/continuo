# The backfill test

A run only adds rows to an incremental table. So a new column, another type or a new
formula does not reach the rows that are there. A backfill repairs that: it fills a new
version of the table with all rows beside production, and swaps it in at the end. Runs
use the old table until then. The words are in [`GLOSSARY.md`](../../../../GLOSSARY.md),
"Changing a table in production".

This folder holds one example of it, and the rows that each table must have after each
case, written by hand before any code ran. `tests/e2e/backfill_test.go` holds continuo
against them on the three warehouse engines continuo supports.

No part of continuo does a backfill. So the test proves the rows of production, runs
the three cases that need none, and skips the others. Each skipped case names the issue
that builds what it needs.

## The example

Two dbt projects and one Python project. The shop is on the schedule `backfill-shop`.
Finance and the Python project are on `backfill-finance`.

```
e2e_raw.backfill_payments
└─ bf_payments               shop      incremental by key
   ├─ bf_payment_list        shop      view
   ├─ bf_payment_history     shop      snapshot
   ├─ bf_fees                finance   view, so another login owns it
   ├─ bf_invoices            finance   table with an enforced contract
   └─ bf_ledger              finance   incremental by key
e2e_raw.backfill_events
└─ bf_events                 shop      incremental, appends
e2e_raw.backfill_visits
└─ bf_visits                 shop      incremental, microbatch in every run
   └─ bf_visits_per_country  shop      table, reads the seed bf_countries too
e2e_raw.backfill_rates
└─ bf_rates                  python    replaces its rows
e2e_raw.backfill_new_clicks
└─ bf_clicks                 python    appends
e2e_raw.backfill_accounts
└─ bf_accounts               python    upserts
```

**Two ways in one file.** `bf_payments` and `bf_events` hold a normal way and a way for a
backfill. The dbt variable `backfill` chooses. Without it, a run loads what changed since
the last one. With it, dbt fills one slice at a time. `bf_visits` needs no second way,
and `bf_ledger` has none yet.

**The time.** The value of `backfill` is one day before the backfill started. A slice
loads only rows that changed up to then. So the catch-up, a normal run near the end,
finds every row that changed later. The case `corrected-between-two-slices` shows what
goes wrong without it.

**A slice is a year**, from 2024 to now. So a backfill has few Jobs, on whatever day the
test runs.

## Where every case starts

The ingestion tool loads [`source/first.sql`](source/first.sql), and both schedules run.
Then it loads [`source/second.sql`](source/second.sql), and both run again. Now each
table has the rows of [`rows/start`](rows/start). `bf_payments`:

| `id` | `amount` | `fee` | `reference` | Created | |
|---|---|---|---|---|---|
| 1 | 10.00 | 1.00 | 1001 | 2024-03-01 | |
| 2 | 25.00 | 2.50 | 1002 | 2025-12-31 23:59:59 | 20.00 in the first run, then corrected |
| 3 | 30.00 | 3.00 | 1003 | 2026-01-01 00:00:00 | one second after payment 2, so in the next slice |
| 4 | 40.00 | 4.00 | 1004 | 2026-04-01 | came in the second run; 40.0012 in the source |

And `bf_events`, which has one late row, and `bf_visits`:

| Event | Kind | Code | Created | Loaded | | Visit | Country | Created |
|---|---|---|---|---|---|---|---|---|
| 1 | signup | 11 | 2024 | 2024 | | 1 | IT | 2024 |
| 2 | login | 12 | 2025 | 2025 | | 2 | DE | 2025 |
| 3 | login | 13 | 2026 | 2026 | | 3 | DE | the day of the test |
| 4 | order | 14 | **2024** | 2026 | | | | |

The test proves this start first, through continuo. Every table below that no case
names keeps its rows of the start.

## The cases that run

| Case | What happens | Afterwards |
|---|---|---|
| `a-view-no-longer-works` | `bf_payments` loses `fee`, which the view `bf_fees` of finance reads | rejected, and the message names the view |
| `only-the-backfill-lines` | `bf_ledger` gets the lines for a backfill, and nothing else changes | goes live. No row changes, and no backfill starts. |
| `a-smaller-size` | `amount` of `bf_payments` becomes `decimal(7,2)`, then payment 5 arrives | goes live, and the next run is green. The table keeps `decimal(9,2)`. Payment 5 is `50.00, 5.00, 1005`. |

## The cases that wait

[`cases.yaml`](cases.yaml) has the steps of each case and what must be true after each
step. Its header explains the fields.

### #1443: a person starts the backfill of a dbt model

In most of these cases the release `twice-the-fee` goes live first: the fee becomes 20%.
Only new rows get it. After the backfill all have it:

| `id` | `amount` | `fee` before | `fee` after the swap |
|---|---|---|---|
| 1 | 10.00 | 1.00 | 2.00 |
| 2 | 25.00 | 2.50 | 5.00 |
| 3 | 30.00 | 3.00 | 6.00 |
| 4 | 40.00 | 4.00 | 8.00 |

| Case | What happens | Rows afterwards |
|---|---|---|
| `only-a-formula-changed` | `Start backfill…` on `bf_payments` | the table above. Both views return the new fees, `bf_payment_list` of the same project and `bf_fees` of the other one. Nobody found an empty table. |
| `rows-added-and-corrected-meanwhile` | after the last slice, payment 1 becomes 99.00 and payment 5 arrives | payment 1 is `99.00, 19.80`, payment 5 is `50.00, 10.00` |
| `corrected-between-two-slices` | the slices of 2024 and 2025 are filled. Payment 1, of 2024, becomes 99.00. Then payment 5 arrives, with a date of 2026. | the same rows. Without the time, the slice of 2026 brings payment 5, the catch-up looks only for newer rows, and payment 1 stays 10.00. |
| `late-rows` | `bf_events` and `bf_visits` are filled. In the middle, event 5 arrives with a date of 2024, and visit 4 with one of 2026. | event 5 is `refund, 15`, once: its slice was filled already, so the catch-up brings it. Visit 4 is `ES`, once: its own slice brings it. |
| `a-job-dies` | the Job of one slice of `bf_events` dies after it wrote its rows | the rows of the start, each once |
| `a-job-that-looked-dead-writes-again` | a slice of `bf_events` was given to another Job, and the first one wakes up and writes | the rows of the start, each once |
| `a-slice-fails-once` | the slice of 2025 fails once | the rows of the start. Only that slice ran twice. |
| `a-restart-during-the-swap` | continuo and its worker restart during the swap | the new fees. At no moment a mix of old and new. |
| `a-double-row` | the new table holds payment 1 twice | no swap. Production goes on: payment 5 arrives with the new fee, `50.00, 10.00`, and the old rows keep theirs. |
| `a-view-made-by-hand` | a person made the view `bf_by_hand` on `bf_payments` | on Trino and DuckDB it returns the new fees. On Postgres it is deleted, and the log names it. |
| `another-change-of-the-project-meanwhile` | in the middle, a release gives `bf_visits_per_country` the country's code | live at once: `IT, Italy, 1` and `DE, Germany, 2`. The backfill goes on. |
| `the-schedules-run-meanwhile` | both schedules run again and again | every run is green |

### #1444: a person stops a backfill, or lets it go on

| Case | What happens | Rows afterwards |
|---|---|---|
| `a-cancelled-backfill` | `Cancel backfill` in the middle | as for `a-double-row`: production goes on with its table |
| `a-new-filter-drops-a-row` | a release adds `country` and the filter `amount > 15`. The swap waits, and the page names 1 missing row, `id 1`. Then `Go live anyway`. | payments 2, 3 and 4, with `DE`, `FR` and `ES`. `bf_ledger` and `bf_payment_history` keep payment 1, since a run only adds to them. |

### #1442: a release starts the backfills it needs

| Case | What happens | Rows afterwards |
|---|---|---|
| `a-new-column` | `bf_payments` gets `country` | every old row has it: `IT`, `DE`, `FR`, `ES` |
| `a-waiting-node-keeps-its-image` | the same, and both schedules run again and again | every run is green. Until the swap `bf_payments` runs with the old image, and every other node of the shop with the new one. |
| `a-new-node-needs-the-new-column` | the same, and the new table `bf_country_totals` reads `country` | live after the swap: `Italy 10.00`, `Germany 25.00`, `France 30.00`, `Spain 40.00` |
| `another-type-all-values-fit` | the code of `bf_events` becomes a number | the same values, and the column is an integer |
| `another-type-one-value-does-not-fit` | the same, and event 5 has the code `A-15` | the backfill fails and names the value. Production keeps the text, event 5 too. |
| `a-removed-column` | `bf_events` loses `code` | the table has no `code`. `bf_events__old` keeps it until a person deletes that table. |
| `a-view-made-by-hand-reads-another-type` | a person made the view `bf_codes_by_hand`, and the code becomes a number | on DuckDB it returns the same values. On Postgres it is deleted. On Trino it fails until the person creates it again. |
| `a-reader-breaks-until-its-fix` | `reference` of `bf_payments` becomes a `bigint`. The contract of `bf_invoices` says `integer`. | the swap waits, and the message names `bf_invoices`, `reference` and `bigint`. After the release that fixes the contract it follows by itself. |
| `go-live-anyway-although-a-reader-breaks` | the same, with `Go live anyway`. Then payment 5 arrives, with the reference 3000000005. | `bf_invoices` fails and keeps payments 1 to 4. Every other node has payment 5. After the fix `bf_invoices` has it too. |
| `no-backfill-lines`, `the-time-is-not-used`, `the-normal-filter-stays-on`, `a-filter-by-the-clock` | `bf_ledger` gets `fee`, and its way for a backfill is missing or wrong | each release is rejected, and the message holds the line to write |
| `the-right-backfill-lines` | the same column with the right lines | every row of `bf_ledger` has its fee: 1.00, 2.50, 3.00, 4.00 |
| `two-projects-swap-together` | `bf_payments` renames `changed_at` to `updated_at`, and so does `bf_ledger`, which reads it. Each new one breaks on the other's old table. | both have `updated_at` after one swap. The backfill of `bf_ledger` has read the new table of `bf_payments` before it was live. |

### #1445 and #1446: a Python node

| Case | What happens | Rows afterwards |
|---|---|---|
| `a-python-node-that-appends-gets-a-column` (#1445) | `bf_clicks` gets `seconds`. Its history is filled year by year. In the middle, click 4 arrives with a date of 2024. | `home 5`, `cart 8`, `home 13`, `cart 21`, each once |
| `a-python-node-that-upserts-gets-a-column` (#1445) | `bf_accounts` gets `country`. Its normal script fills all in one Job. Then account 1 gets another name. | `Anna IT`, `Bobby DE`, `Cleo FR` |
| `only-a-python-formula-changed` (#1446) | `bf_clicks` writes its pages in capitals, then `Start backfill…` | `HOME`, `CART`, `HOME` |
| `a-full-refresh-of-a-python-node` (#1446) | `Full refresh` of `bf_accounts` | the rows of the start. Nobody found an empty table. |

### #1513: a snapshot

`a-snapshot-downstream-of-a-changed-type`: `amount` of `bf_payments` becomes
`decimal(12,4)`. `bf_payment_history` gets a new table from its own history:

| `id` | `amount` | Current | |
|---|---|---|---|
| 1 | 10.0000 | yes | |
| 2 | 20.0000 | no | |
| 2 | 25.0000 | yes | |
| 3 | 30.0000 | yes | |
| 4 | 40.0000 | no | |
| 4 | 40.0012 | yes | the one real change, so the one new row |

One more run adds no row.

### #1447: the LLM names how to load a history

`a-python-node-names-no-way`: `bf_clicks` gets `seconds`, and its contract does not say how
to load the old clicks. The release is rejected. The LLM opens a pull request that says
it, and the next release goes live: `home 5`, `cart 8`, `home 13`.

## The files

- `shop/`, `finance/`, `python/`: the projects as every case starts. The test adds the
  dbt profile and the schema macro of [`../schema-check/dbt`](../schema-check/dbt).
- `source/`: what the ingestion tool loads before the first run, before the second run
  and after each run.
- `rows/<name>/<table>.csv`: all rows of one table. The first line names the columns, as
  the query selects them. An empty value is a NULL. The order of the rows does not
  matter. A table with no file has its rows of `rows/start`.
- `releases/<name>/<project>/`: only the files that a release changes.
- `cases.yaml`: the steps of each case, and what must be true after each.

`TestBackfillExample_ItsPartsFitEachOther` needs no stack. It fails when a case names a
release, a table or a folder that does not exist, and when a release, a folder of rows
or a load belongs to no case.

## Turn a case on

1. Take `waitsFor` away from the case.
2. Teach `playBackfillStep` in `backfill_test.go` the steps that the case needs.
3. Bring production back to its start before the case. No case needs that yet, because
   the three that run leave the rows of the start, but for the last one.

When a row is not as it is written, the test names it: `bf_payments: id 1: amount is
10.00, expected 99.00`.

## Run it

It runs on the same stack as the schema check test, whose
[README](../schema-check/README.md#run-it) says how to set it up for an engine:

```bash
docker exec e2e-runner go test -v -count=1 -timeout 100m -run '^TestE2E_Backfill_' /app/tests/e2e/...
```

In CI it runs on Postgres with the rest of the e2e suite (`ci-sharded.yml`), and on
Trino and DuckDB in `warehouse-e2e.yml`, as the schema check test does.
