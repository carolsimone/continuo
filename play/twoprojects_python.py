"""The second node of a group is a Python node of another project: it reads payments in its read query.

Real continuo-python-runtime. payments__backfill is filled already and holds amount_eur. The node stats (upsert) is
filled with its normal script in one Job, into stats__backfill.

usage: twoprojects_python.py <postgres|trino|duckdb>
"""
import json
import os
import subprocess
import sys
import time

from engines import HERE, LAKE_PORT, PG_PORT, TRINO_PORT, Engine

ENGINE = sys.argv[1]
STARTED = time.time()
SCHEMA = "two_python"
E = Engine(ENGINE, HERE / "lake")
CODE = HERE / f"two-python-{ENGINE}"
wrong = []
os.environ.update({
    "POSTGRES_HOST": "127.0.0.1", "POSTGRES_PORT": PG_PORT, "POSTGRES_DB": "postgres", "POSTGRES_USER": "postgres", "POSTGRES_PASSWORD": "x",
    "TRINO_HOST": "127.0.0.1", "TRINO_PORT": TRINO_PORT, "TRINO_CATALOG": "iceberg", "TRINO_USER": "t",
    "DUCKDB_CATALOG_HOST": "127.0.0.1", "DUCKDB_CATALOG_PORT": LAKE_PORT, "DUCKDB_CATALOG_DB": "postgres", "DUCKDB_CATALOG_USER": "postgres",
    "DUCKDB_CATALOG_PASSWORD": "x", "DUCKDB_DATA_PATH": f"{HERE}/lake/", "DUCKDB_EXTENSION_DIRECTORY": f"{HERE}/duckdb-ext"})
QUERIES = {
    "plain": "select id, amount_eur from two_python.payments",
    "alias": "select p.id, p.amount_eur from two_python.payments as p where p.id > 0",
    "quoted": 'select id, amount_eur from "two_python"."payments"',
    "column written with its table": "select two_python.payments.id, two_python.payments.amount_eur from two_python.payments",
    "a CTE of the same name": "with payments as (select id, amount_eur from two_python.payments) select id, amount_eur from payments",
}


def say(good: bool, text: str) -> None:
    if not good:
        wrong.append(text)
    print(f"{ENGINE:8} python   | {'ok ' if good else 'BAD'} {text}", flush=True)


def write(query: str) -> None:
    (CODE / "contracts").mkdir(parents=True, exist_ok=True)
    (CODE / "scripts").mkdir(exist_ok=True)
    (CODE / "scripts/copy_rows.py").write_text("def run(ctx):\n    return ctx.read('rows')\n")
    (CODE / "contracts/stats.odcs.yaml").write_text(f"""apiVersion: v3.2.0
kind: DataContract
id: {SCHEMA}.stats
name: stats
version: "0"
team: {{name: science}}
customProperties:
  - {{vendor: continuo, property: kind, value: python-node}}
  - {{vendor: continuo, property: script, value: scripts/copy_rows.py}}
  - {{vendor: continuo, property: modeType, value: upsert}}
  - {{vendor: continuo, property: schedule, value: daily}}
  - {{vendor: continuo, property: criticality, value: CORE}}
  - vendor: continuo
    property: readQueries
    value: {json.dumps({"rows": query})}
schema:
  - name: stats
    physicalType: table
    properties:
      - {{name: id, physicalType: INTEGER, required: true, primaryKey: true, primaryKeyPosition: 1}}
      - {{name: amount_eur, physicalType: INTEGER}}
""")


def job(into: str, reads: dict[str, str]) -> str:
    asked = json.dumps({"code": str(CODE), "node": "stats", "schema": SCHEMA, "into": into, "reads": reads, "engine": ENGINE})
    ended = subprocess.run([str(HERE / f"rt-{ENGINE}/bin/python"), str(HERE / "rt_node.py"), asked], capture_output=True, text=True)
    return "green" if ended.returncode == 0 else "RED " + " ".join((ended.stdout + ended.stderr).split())[-260:]


E.drop_schema(SCHEMA)
E.sql(f"create schema {SCHEMA}")
E.sql(f"create table {SCHEMA}.payments (id integer, amount integer)")
E.sql(f"insert into {SCHEMA}.payments values (1, 10), (2, 20)")
E.sql(f"create table {SCHEMA}.payments__backfill (id integer, amount_eur integer)")
E.sql(f"insert into {SCHEMA}.payments__backfill values (1, 99), (2, 20), (3, 30)")
write(QUERIES["plain"])
control = job("stats__backfill", {})
say(control.startswith("RED") and "amount_eur" in control, f"not told, its query reads production's payments and fails: {control[-170:]}")
for n, (name, query) in enumerate(QUERIES.items()):
    write(query)
    into = f"stats__backfill{n}"
    ended = job(into, {f"{SCHEMA}.payments": "payments__backfill"})
    found = "; ".join(f"{i} {a}" for i, a in sorted(E.sql(f"select id, amount_eur from {SCHEMA}.{into}"))) if ended == "green" else ended
    say(found == "1 99; 2 20; 3 30", f"{name}: with the table's name replaced in the query's text: {found}")
print(f"{ENGINE:8} python   | {'ALL RIGHT' if not wrong else 'NOT RIGHT'} {time.time() - STARTED:.0f} s")
sys.exit(1 if wrong else 0)
