"""A group whose nodes belong to two projects: how does the second node's backfill read the first one's backfill table?

payments (project shop) renames its column amount to amount_eur. ledger (project finance) reads payments. The old ledger
breaks on the new payments and the new ledger breaks on the old one, so both must swap together, and the backfill of
ledger must read payments__backfill, whose rows exist nowhere else.

usage: twoprojects.py <postgres|trino|duckdb> <way>
  macro     the copy of the second project gets a macro named source (and ref), which gives dbt's own relation another name
  yaml      the copy of the second project gets `identifier: payments__backfill` in its sources file
  nothing   the second project is not told: the control
  literal   macro, and the second model names the table itself instead of source()
  own       macro, and the team's project has a macro named source already
"""
import sys
import time
from concurrent.futures import ThreadPoolExecutor

from engines import HERE, Engine

ENGINE, WAY = sys.argv[1:3]
STARTED = time.time()
SCHEMA, RAW = f"two_{WAY}", f"two_{WAY}_raw"
WORK = HERE / f"two-{ENGINE}-{WAY}"
E = Engine(ENGINE, HERE / "lake")
ON_POSTGRES = ENGINE == "postgres"
SHOP, FINANCE = ("shop_login", "finance_login") if ON_POSTGRES else ("postgres", "postgres")
TIME = E.timestamp
START = "2026-06-10 10:00:00"  # one day before the backfill started
SLICES = [(f"{year}-01-01", f"{year + 1}-01-01") for year in (2024, 2025, 2026)]
wrong = []


def say(good: bool, text: str) -> None:
    if not good:
        wrong.append(text)
    print(f"{ENGINE:8} {WAY:8} | {'ok ' if good else 'BAD'} {text}", flush=True)


def model(columns: str, source: str) -> str:
    """One incremental model with its normal way and its backfill way."""
    key = "none if backfill else 'id'" if ENGINE == "duckdb" else "'id'"
    return f"""{{% set backfill = var('backfill', none) %}}
{{{{ config(
    materialized='incremental',
    incremental_strategy='microbatch' if backfill else 'delete+insert',
    unique_key={key},
    event_time='created_at', batch_size='year', begin='2024-01-01'
) }}}}
select {columns}
from {source}
{{% if backfill %}}
where changed_at <= cast('{{{{ backfill }}}}' as {TIME})
{{% elif is_incremental() %}}
where changed_at > (select max(changed_at) from {{{{ this }}}})
{{% endif %}}
"""


def project(name: str, files: dict[str, str]):
    folder = WORK / name
    for path, text in (files | {"profiles.yml": E.profile(SCHEMA),
                                "dbt_project.yml": "name: p\nversion: '1.0.0'\nprofile: p\nflags: {send_anonymous_usage_stats: false}\n"}).items():
        (folder / path).parent.mkdir(parents=True, exist_ok=True)
        (folder / path).write_text(text)
    return folder


def sources(name: str, schema: str, table: str, identifier: str = "") -> str:
    database = "    database: lake\n" if ENGINE == "duckdb" else ""
    extra = f", identifier: {identifier}" if identifier else ""
    return f"sources:\n  - name: {name}\n{database}    schema: {schema}\n    tables:\n      - {{name: {table}{extra}, config: {{event_time: created_at}}}}\n"


# What continuo-dbt adds to the copy of the second project. `own` is the name the team's own macro gets in the copy.
REDIRECT = """{%% macro source(source_name, table_name) %%}
    {%%- set relation = %s(source_name, table_name) -%%}
    {%%- set names = {'%s.payments': 'payments__backfill'} -%%}
    {%%- set name = (relation.schema ~ '.' ~ relation.identifier) | lower -%%}
    {{- return(relation.replace_path(identifier=names[name]) if name in names else relation) -}}
{%% endmacro %%}
"""
TEAMS_OWN = "{% macro %s(source_name, table_name) %}{{ return(builtins.source(source_name, table_name)) }}{% endmacro %}\n"
ALIAS = "{{{{ config(alias='{0}__backfill') }}}}\n"

READS = f"{'lake.' if ENGINE == 'duckdb' else ''}{SCHEMA}.payments" if WAY == "literal" else "{{ source('shop', 'payments') }}"
OLD_PAYMENTS, NEW_PAYMENTS = (model(f"id, amount{name}, created_at, changed_at", "{{ source('raw', 'orders') }}") for name in ("", " as amount_eur"))
OLD_LEDGER, NEW_LEDGER = (model(f"id, {name}, created_at, changed_at", READS) for name in ("amount", "amount_eur"))
BY_ID = "{{ config(materialized='table') }}\nselect count(*) as payments, sum(amount_eur) as total from {{ ref('payments') }}\n"
shop_files = {"models/s.yml": sources("raw", RAW, "orders")}
finance_files = {"models/s.yml": sources("shop", SCHEMA, "payments")}
if WAY == "own":
    finance_files["macros/own.sql"] = TEAMS_OWN.replace("%s", "source")
old_shop = project("old-shop", shop_files | {"models/payments.sql": OLD_PAYMENTS})
new_shop = project("new-shop", shop_files | {"models/payments.sql": NEW_PAYMENTS, "models/totals.sql": BY_ID})
old_finance = project("old-finance", finance_files | {"models/ledger.sql": OLD_LEDGER})
new_finance = project("new-finance", finance_files | {"models/ledger.sql": NEW_LEDGER})
fill_shop = project("fill-shop", shop_files | {"models/payments.sql": NEW_PAYMENTS + ALIAS.format("payments"), "models/totals.sql": BY_ID + ALIAS.format("totals")})
copy = finance_files | {"models/ledger.sql": NEW_LEDGER + ALIAS.format("ledger")}
if WAY in ("macro", "literal"):
    copy["macros/continuo_backfill.sql"] = REDIRECT % ("builtins.source", SCHEMA)
if WAY == "own":
    copy["macros/own.sql"] = TEAMS_OWN.replace("%s", "continuo_own_source")
    copy["macros/continuo_backfill.sql"] = REDIRECT % ("continuo_own_source", SCHEMA)
if WAY == "yaml":
    copy["models/s.yml"] = sources("shop", SCHEMA, "payments", "payments__backfill")
fill_finance = project("fill-finance", copy)


def run(folder, select: str, login: str, *flags: str, tag: str = "x", tries: int = 4) -> str:
    """One Job. Trino and DuckLake may refuse one of two writers at the same moment, and continuo tries that slice again."""
    for attempt in range(tries):
        ended = E.dbt(folder, "run", "--select", select, *flags, tag=tag, LOGIN=login)
        if ended.returncode == 0:
            return "green"
        if "onflict" not in ended.stdout:
            break
    # dbt's run results say only ERROR for a batch that failed; the reason is in its output.
    said = [line[10:] if line[2:3] == ":" else line for line in ended.stdout.splitlines()]
    reasons = [n for n, line in enumerate(said) if any(word in line for word in ("Database Error", "Runtime Error", "Compilation Error", "TrinoUserError"))]
    return "RED " + " ".join(" ".join(said[reasons[0]:reasons[0] + 3] if reasons else said[-6:]).split())[:300]


def rows(table: str, columns: str) -> str:
    try:
        return "; ".join(" ".join(str(value) for value in row) for row in sorted(E.sql(f"select {columns} from {SCHEMA}.{table}")))
    except Exception as problem:
        return f"no such table or column: {str(problem).splitlines()[0][:80]}"


def insert(*orders: tuple) -> None:
    values = ", ".join(f"({i}, {amount}, timestamp '{created}', timestamp '{changed}')" for i, amount, created, changed in orders)
    E.sql(f"insert into {RAW}.orders values {values}")


def fill(folder, select: str, login: str) -> list[str]:
    """Every slice, two at a time, with the same time for all."""
    def one(part: tuple[str, str]) -> str:
        return run(folder, select, login, "--vars", f"{{backfill: '{START}'}}", "--event-time-start", part[0], "--event-time-end", part[1], tag=part[0])
    with ThreadPoolExecutor(2) as pool:
        return list(pool.map(one, SLICES))


def normal_runs(when: str) -> None:
    ended = [run(old_shop, "payments", SHOP), run(old_finance, "ledger", FINANCE)]
    say(ended == ["green", "green"], f"{when}: the normal runs of both projects use the old code and are green" + ("" if ended == ["green", "green"] else f" {ended}"))


# ---- production, with a login for each project on Postgres
for schema in (SCHEMA, RAW):
    E.drop_schema(schema)
if ON_POSTGRES:
    for login in (SHOP, FINANCE):
        E.sql(f"do $$ begin create role {login} login password 'x'; exception when duplicate_object or unique_violation then null; end $$")
for schema in (SCHEMA, RAW):
    E.sql(f"create schema {schema}")
E.sql(f"create table {RAW}.orders (id integer, amount integer, created_at {TIME}, changed_at {TIME})")
if ON_POSTGRES:
    E.sql(f"grant usage, create on schema {SCHEMA} to {SHOP}, {FINANCE}; grant usage on schema {RAW} to {SHOP}; grant select on {RAW}.orders to {SHOP}")
insert((1, 10, "2024-03-01 09:00:00", "2024-03-01 09:00:00"), (2, 20, "2025-12-31 23:59:59", "2025-12-31 23:59:59"), (3, 30, "2026-01-01 00:00:00", "2026-01-01 00:00:00"))
first = run(old_shop, "payments", SHOP)
if ON_POSTGRES:
    E.sql(f"grant select on {SCHEMA}.payments to {FINANCE}", SHOP)
say((first, run(old_finance, "ledger", FINANCE)) == ("green", "green"), f"production: payments {rows('payments', 'id, amount')} | ledger {rows('ledger', 'id, amount')}")

# ---- the two nodes need each other
old_on_new = "the old ledger reads amount, the new payments has amount_eur"
broken = run(new_finance, "ledger", FINANCE, tag="broken")
say(broken.startswith("RED") and "amount_eur" in broken, f"the new ledger breaks on production's payments ({old_on_new}), so the two are one group")

# ---- the first node: its empty table, its rights, its slices, its first catch-up
E.sql(f"create table {SCHEMA}.payments__backfill as select id, amount as amount_eur, created_at, changed_at from {SCHEMA}.payments where 1 = 0", SHOP)
ended = fill(fill_shop, "payments", SHOP)
say(ended == ["green"] * 3, f"payments__backfill is filled: {rows('payments__backfill', 'id, amount_eur')}")
E.sql(f"update {RAW}.orders set amount = 99, changed_at = timestamp '2026-06-11 11:00:00' where id = 1")
normal_runs("payment 1 becomes 99 meanwhile")
say(run(fill_shop, "payments", SHOP) == "green", f"the first catch-up of payments: {rows('payments__backfill', 'id, amount_eur')}")

# ---- the second node
E.sql(f"create table {SCHEMA}.ledger__backfill as select id, amount as amount_eur, created_at, changed_at from {SCHEMA}.ledger where 1 = 0", FINANCE)
if ON_POSTGRES and WAY == "macro":
    refused = fill(fill_finance, "ledger", FINANCE)
    say(all("permission denied" in text for text in refused), "without the rights of payments on payments__backfill the login of finance is refused: " + refused[0][4:])
if ON_POSTGRES:
    E.sql(f"grant select on {SCHEMA}.payments__backfill to {FINANCE}", SHOP)
if WAY in ("nothing", "literal"):
    compiled = E.dbt(fill_finance, "compile", "--select", "ledger", "--vars", f"{{backfill: '{START}'}}", tag="look", LOGIN=FINANCE)
    text = (fill_finance.parent / "target-fill-finance-look/compiled/p/models/ledger.sql")
    sql = text.read_text() if text.exists() else compiled.stdout
    say("payments__backfill" not in sql and "payments" in sql, "the compiled SQL still names production's payments, so continuo can see it before it starts: " + " ".join(sql.split())[:150])
ended = fill(fill_finance, "ledger", FINANCE)
if WAY in ("nothing", "literal"):
    say(all(text.startswith("RED") for text in ended), "its slices read production's payments and fail: " + ended[0][4:])
    print(f"{ENGINE:8} {WAY:8} | {'AS EXPECTED' if not wrong else 'NOT AS EXPECTED'} {time.time() - STARTED:.0f} s")
    sys.exit(1 if wrong else 0)
say(ended == ["green"] * 3 and rows("ledger__backfill", "id, amount_eur") == "2 20; 3 30", f"ledger__backfill is filled from payments__backfill, each slice with its own year alone: {rows('ledger__backfill', 'id, amount_eur')}; payment 1 changed after the start, so the catch-up brings it" + ("" if ended == ["green"] * 3 else f" {ended}"))
ended = run(fill_shop, "totals", SHOP)
say(ended == "green" and rows("totals__backfill", "payments, total") == "3 149", f"a second node of the same project reads payments__backfill through ref() without any macro: {rows('totals__backfill', 'payments, total')}")

# ---- a Job can start with the parse another slice's Job saved, because all slices make the same copy and pass the same time
ended = run(fill_finance, "ledger", FINANCE, "--vars", f"{{backfill: '{START}'}}", "--event-time-start", "2025-01-01", "--event-time-end", "2026-01-01", tag="2024-01-01")
log = (WORK / "log-fill-finance-2024-01-01/dbt.log").read_text()
said = [line.split("]: ")[-1] for line in log.splitlines() if "artial pars" in line][-1]
say(ended == "green" and "no changes found" in said and rows("ledger__backfill", "id, amount_eur") == "2 20; 3 30", f"slice 2025 again, with the saved parse of slice 2024: {said}; ledger__backfill: {rows('ledger__backfill', 'id, amount_eur')}")

# ---- more changes, then the last catch-ups, upstream first
insert((4, 40, "2026-06-11 12:00:00", "2026-06-11 12:00:00"), (5, 50, "2024-07-01 09:00:00", "2026-06-11 13:00:00"))
normal_runs("payment 4 and the late payment 5 arrive meanwhile")
say([run(fill_shop, "payments", SHOP), run(fill_finance, "ledger", FINANCE)] == ["green", "green"], "the last catch-ups, payments first")
WANT = "1 99; 2 20; 3 30; 4 40; 5 50"
say((rows("payments__backfill", "id, amount_eur"), rows("ledger__backfill", "id, amount_eur")) == (WANT, WANT), f"before the swap: payments__backfill {rows('payments__backfill', 'id, amount_eur')} | ledger__backfill {rows('ledger__backfill', 'id, amount_eur')}")

# ---- the swap: one step per project, because a table has one owner
if ON_POSTGRES:
    try:
        E.rename(SCHEMA, "ledger", "ledger__old", SHOP)
        say(False, "the login of shop could rename the table of finance")
    except Exception as problem:
        say("must be owner" in str(problem), f"one login cannot swap the tables of both projects: {str(problem).strip()}")
for table, login in (("payments", SHOP), ("ledger", FINANCE)):
    E.rename(SCHEMA, table, f"{table}__old", login)
    E.rename(SCHEMA, f"{table}__backfill", table, login)
    if table == "payments":
        between = run(old_finance, "ledger", FINANCE)
        say(between.startswith("RED"), "between the two steps a run of ledger would fail, so the runs of both nodes wait until the last step")

# ---- the next runs, with the new code of both projects
E.sql(f"update {RAW}.orders set amount = 25, changed_at = timestamp '2026-06-12 09:00:00' where id = 2")
ended = [run(new_shop, "payments", SHOP), run(new_finance, "ledger", FINANCE)]
WANT = WANT.replace("2 20", "2 25")
say(ended == ["green", "green"] and (rows("payments", "id, amount_eur"), rows("ledger", "id, amount_eur")) == (WANT, WANT), f"payment 2 becomes 25, the next runs: {ended} payments {rows('payments', 'id, amount_eur')} | ledger {rows('ledger', 'id, amount_eur')}")
print(f"{ENGINE:8} {WAY:8} | {'ALL RIGHT' if not wrong else 'NOT RIGHT'} {time.time() - STARTED:.0f} s")
sys.exit(1 if wrong else 0)
