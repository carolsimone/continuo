"""Plays the cases of continuo's backfill example (tests/e2e/fixtures/backfill) by hand, without continuo.

It does what the backfill design says a release, a backfill and a swap do, with dbt's own commands and the real
continuo-python-runtime on real engines, and compares every table with the rows that were written by hand.

usage: play.py <postgres|trino|duckdb> <case ...>        EXAMPLE names the folder of the example
"""
import csv
import json
import os
import re
import shutil
import subprocess
import sys
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml

from engines import HERE, LAKE_PORT, PG_PORT, TRINO_PORT, Engine

EXAMPLE = Path(os.environ["EXAMPLE"])
SCHEMA_CHECK = EXAMPLE.parent / "schema-check/dbt"
ENGINE = sys.argv[1]
E = Engine(ENGINE, HERE / "lake")
YEAR = datetime.now(timezone.utc).year
SLICES = list(range(2024, YEAR + 1))
LOGINS = {"shop": "bf_shop", "finance": "bf_finance", "python": "bf_python"}
# The tables that each release gives a backfill, upstream first. continuo finds them by comparing the tables (#1495).
NEEDS = {
    "payments-with-a-country": ["bf_payments"], "a-country-and-a-new-node": ["bf_payments"],
    "codes-as-numbers": ["bf_events"], "events-without-the-code": ["bf_events"], "a-bigger-reference": ["bf_payments"],
    "ledger-with-a-fee": ["bf_ledger"], "payments-with-updated-at": ["bf_payments"], "ledger-with-updated-at": ["bf_ledger"],
    "clicks-with-seconds": ["bf_clicks"], "accounts-with-a-country": ["bf_accounts"],
    "amounts-with-four-decimals": ["bf_payments", "bf_payment_history"], "invoices-with-a-bigger-reference": [],
}
PROJECT_OF = {"bf_payments": "shop", "bf_events": "shop", "bf_visits": "shop", "bf_payment_history": "shop", "bf_ledger": "finance",
              "bf_clicks": "python", "bf_accounts": "python"}
SNAPSHOT_COLUMNS = {"bf_payment_history": "id, cast(amount as decimal(12,4)) as amount, dbt_scd_id, dbt_updated_at, dbt_valid_from, dbt_valid_to"}


class Wrong(Exception):
    """The case does not end as it is written."""


def read_folder(folder: Path) -> dict[str, str]:
    return {str(file.relative_to(folder)): file.read_text() for file in sorted(folder.rglob("*")) if file.is_file() and ".claude" not in file.parts}


def read_rows(folders: list[str]) -> dict[str, tuple[list[str], list[tuple]]]:
    tables = {}
    for folder in folders:
        for file in sorted((EXAMPLE / "rows" / folder).glob("*.csv")):
            header, *rows = csv.reader(file.open())
            tables[file.stem] = (header, sorted(tuple(row) for row in rows))
    return tables


class Play:
    def __init__(self, case: dict, loads: dict[str, str]) -> None:
        self.name, self.case, self.loads = case["case"], case, loads
        tag = re.sub(r"\W", "_", self.name)[:34].lower()
        self.schema, self.raw = f"b_{tag}", f"b_{tag}_raw"
        self.work = HERE / f"play-{ENGINE}" / self.name
        shutil.rmtree(self.work, ignore_errors=True)
        self.live = {part: read_folder(EXAMPLE / part) for part in ("shop", "finance", "python")}
        self.folders = ["start"]
        self.waiting = None
        self.count = 0
        self.said = []

    def note(self, text: str) -> None:
        self.said.append(text)
        print(f"{ENGINE:8} {self.name} | {text}", flush=True)

    # ---- the warehouse
    def here(self, text: str) -> str:
        return text.replace("e2e_schema", self.schema).replace("e2e_raw", self.raw)

    def sql(self, script: str, login: str = "postgres") -> list[tuple]:
        rows = []
        for statement in script.split(";"):
            if statement.strip():
                rows = E.sql(self.here(statement), login)
        return rows

    def columns(self, table: str) -> dict[str, str]:
        if ENGINE == "postgres":
            return dict(self.sql(f"select attname, format_type(atttypid, atttypmod) from pg_attribute where attrelid = 'e2e_schema.{table}'::regclass and attnum > 0 and not attisdropped"))
        return dict(self.sql(f"select column_name, data_type from information_schema.columns where table_schema = 'e2e_schema' and table_name = '{table}'"))

    def exists(self, table: str) -> bool:
        return bool(self.sql(f"select 1 from information_schema.tables where table_schema = 'e2e_schema' and table_name = '{table}'"))

    # ---- the projects
    def folder(self, part: str, files: dict[str, str], kind: str) -> Path:
        """The files of one project on disk, in the schemas of this case, as an image holds them."""
        self.count += 1
        folder = self.work / f"{self.count:02}-{kind}-{part}"
        files = {path: self.here(text) for path, text in files.items()}
        if part != "python":
            files["profiles.yml"] = E.profile(self.schema).replace("p:\n", "schema_check:\n", 1)
            files["macros/generate_schema_name.sql"] = (SCHEMA_CHECK / "macros/generate_schema_name.sql").read_text()
        for path, text in files.items():
            (folder / path).parent.mkdir(parents=True, exist_ok=True)
            (folder / path).write_text(text)
        return folder

    def dbt(self, folder: Path, part: str, *args: str, tag: str = "x", tries: int = 4) -> tuple[bool, str, dict]:
        """One dbt command: whether all is green, what dbt says, and the status of each node."""
        for _ in range(tries):
            ended = E.dbt(folder, *args, tag=tag, LOGIN=LOGINS[part])
            if ended.returncode == 0 or "onflict" not in ended.stdout:
                break
        results = folder.parent / f"target-{folder.name}-{tag}/run_results.json"
        nodes = {r["unique_id"].split(".")[-1]: r["status"] for r in json.loads(results.read_text())["results"]} if results.exists() else {}
        said = [line[10:] if line[2:3] == ":" else line for line in ended.stdout.splitlines()]
        at = next((n for n, line in enumerate(said) if any(word in line for word in ("Database Error", "Runtime Error", "Compilation Error", "TrinoUserError", "contract"))), max(len(said) - 12, 0))
        return ended.returncode == 0, "\n".join(said[at:at + 16]), nodes

    def python(self, folder: Path, node: str, into: str | None = None, query: str | None = None) -> tuple[bool, str]:
        """One Job of a Python node. into and query are what a backfill would pass."""
        if query:
            path = folder / f"contracts/{node}.odcs.yaml"
            copy = folder.parent / f"{folder.name}-{into}-{abs(hash(query)) % 10**8}"
            shutil.copytree(folder, copy, dirs_exist_ok=True)
            (copy / f"contracts/{node}.odcs.yaml").write_text(re.sub(r"(      rows: ).*", lambda m: m[1] + json.dumps(self.here(query)), path.read_text()))
            folder = copy
        job = json.dumps({"code": str(folder), "node": node, "schema": self.schema, "into": into or node, "engine": ENGINE})
        env = dict(os.environ, POSTGRES_HOST="127.0.0.1", POSTGRES_PORT=PG_PORT, POSTGRES_DB="postgres", POSTGRES_USER=LOGINS["python"], POSTGRES_PASSWORD="x",
                   TRINO_HOST="127.0.0.1", TRINO_PORT=TRINO_PORT, TRINO_CATALOG="iceberg", TRINO_USER="t", DUCKDB_CATALOG_HOST="127.0.0.1",
                   DUCKDB_CATALOG_PORT=LAKE_PORT, DUCKDB_CATALOG_DB="postgres", DUCKDB_CATALOG_USER="postgres", DUCKDB_CATALOG_PASSWORD="x",
                   DUCKDB_DATA_PATH=f"{HERE}/lake/", DUCKDB_EXTENSION_DIRECTORY=f"{HERE}/duckdb-ext")
        for _ in range(4):
            ended = subprocess.run([str(HERE / f"rt-{ENGINE}/bin/python"), str(HERE / "rt_node.py"), job], capture_output=True, text=True, env=env)
            if ended.returncode == 0 or "onflict" not in ended.stdout + ended.stderr:
                break
        return ended.returncode == 0, " ".join((ended.stdout + ended.stderr).split())[-500:]

    # ---- a run of both schedules, the shop's first
    def run(self, red: list[str] = ()) -> None:
        folders = {part: self.folder(part, files, "live") for part, files in self.live.items()}
        _, said, nodes = self.dbt(folders["shop"], "shop", "build")
        _, more, others = self.dbt(folders["finance"], "finance", "build")
        for node in ("bf_rates", "bf_clicks", "bf_accounts"):
            ok, why = self.python(folders["python"], node)
            others[node], more = "success" if ok else "error", more if ok else why
        self.sql((EXAMPLE / "source/after-each-run.sql").read_text())
        failed = sorted(node for node, status in (nodes | others).items() if status not in ("success", "pass"))
        if failed != sorted(red) or len(nodes) < 7 or len(others) < 6:
            raise Wrong(f"red nodes {failed}, expected {sorted(red)}: {nodes} {others}\n{said}\n{more}")

    def start(self) -> None:
        for schema in (self.schema, self.raw):
            E.drop_schema(schema)
        if ENGINE == "postgres":
            for login in LOGINS.values():
                E.sql(f"do $$ begin create role {login} login password 'x'; exception when duplicate_object or unique_violation then null; end $$")
        for schema in ("e2e_schema", "e2e_raw"):
            self.sql(f"create schema {schema}")
        if ENGINE == "postgres":
            everyone = ", ".join(LOGINS.values())
            self.sql(f"grant usage, create on schema e2e_schema to {everyone}; grant usage on schema e2e_raw to {everyone}; alter default privileges in schema e2e_raw grant select on tables to {everyone}")
            self.sql("alter default privileges for role bf_shop in schema e2e_schema grant select on tables to bf_finance")
        for file in ("first.sql", "second.sql"):
            self.sql((EXAMPLE / "source" / file).read_text())
            self.run()
        self.compare("production")

    # ---- what must be true
    def compare(self, when: str, folders: list[str] | None = None, leave: list[str] = ()) -> None:
        wrong = []
        for table, (header, expected) in read_rows(folders or self.folders).items():
            if table in leave:
                continue
            try:
                found = sorted(tuple("" if value is None else str(value) for value in row) for row in self.sql(f"select {', '.join(header)} from e2e_schema.{table}"))
            except Exception as problem:
                found = [("cannot be read: " + str(problem).splitlines()[0],)]
            if found != expected:
                wrong.append(f"{table}: expected {expected}, found {found}")
        if wrong:
            raise Wrong(f"{when}: " + "\n".join(wrong))

    def check(self, step: dict, when: str) -> None:
        if "rows" in step:
            self.folders = ["start", *step["rows"]]
        gone, stale = (step.get(key, {}).get(ENGINE, []) for key in ("gone", "stale"))
        self.compare(when, leave=[*gone, *stale])
        for table in gone:
            if self.exists(table):
                raise Wrong(f"{when}: {table} still exists")
        for view in stale:
            try:
                self.sql(f"select * from e2e_schema.{view}")
            except Exception as problem:
                self.note(f"{view} fails: {str(problem)[:170]}")
            else:
                raise Wrong(f"{when}: {view} can be read")
        for table, types in step.get("types", {}).items():
            found = self.columns(table)
            for column, on in types.items():
                if found[column] != on[ENGINE]:
                    raise Wrong(f"{when}: {table}.{column} is {found[column]}, expected {on[ENGINE]}")

    def load(self, step: dict) -> None:
        for name in step.get("load", []):
            self.sql(self.loads[name])

    # ---- the steps
    def play(self) -> None:
        self.start()
        for number, step in enumerate(self.case["steps"], 1):
            what = next((f"{key} {step[key]}" for key in ("release", "backfill", "press") if key in step), "load " + ", ".join(step.get("load", [])))
            when = f"step {number} ({what})"
            ends = step.get("ends")
            if "release" in step:
                self.release(step, ends)
            elif "backfill" in step:
                self.backfill(step, {part: {} for part in self.live}, step["backfill"], ends)
            elif step.get("press") == "Full refresh":
                self.backfill(step, {part: {} for part in self.live}, [step["table"]], ends)
            elif step.get("press") == "Go live anyway":
                self.waiting.go_live()
            elif step.get("press") == "Delete old table":
                self.sql(f"drop table e2e_schema.{step['table']}__old")
            self.load(step)
            if ends != "rejected":
                self.run(step.get("red", []))
            if self.waiting and self.waiting.swapped:
                self.waiting.drop_old_tables()
                self.waiting = None
            self.check(step, when)
            self.note(f"ok {when}{' ends ' + ends if ends else ''}")

    def release(self, step: dict, ends: str) -> None:
        folder = EXAMPLE / "releases" / step["release"]
        part = next(path.name for path in folder.iterdir())
        changed = {part: read_folder(folder / part)}
        if ends == "live":
            self.live[part] = self.live[part] | changed[part]
        elif ends == "rejected":
            self.refused(step, part, changed[part])
        elif self.waiting:
            self.waiting.join(step, changed, ends)
        else:
            self.backfill(step, changed, NEEDS[step["release"]], ends)

    def refused(self, step: dict, part: str, changed: dict[str, str]) -> None:
        """What a release check must find. The wrong backfill ways are found as the design says, from two compiles."""
        if "models/tables/bf_ledger.sql" in changed:
            found = findings(self, part, self.live[part] | changed)
            if len(found) != (3 if step["release"] == "a-fee-and-no-backfill-lines" else 1):
                raise Wrong(f"findings {found}")
            self.note(f"refused: {found}")
        elif part == "shop":
            folder = self.folder("shop", self.live["shop"] | changed, "candidate")
            ok, said, _ = self.dbt(folder, "shop", "compile")
            sql = (folder.parent / f"target-{folder.name}-x/compiled/backfill_shop/models/tables/bf_payments.sql").read_text()
            try:
                self.sql(f"select id, fee from ({sql}) as payments")
            except Exception as problem:
                self.note(f"the view fails on the new table: {str(problem).splitlines()[0][:150]}")
            else:
                raise Wrong("the view works on the new table")

    def backfill(self, step: dict, changed: dict[str, dict[str, str]], tables: list[str], ends: str) -> None:
        self.waiting = Backfill(self, changed, tables)
        self.waiting.go(step, ends)


def findings(play: Play, part: str, files: dict[str, str], model: str = "bf_ledger") -> list[str]:
    """Why a model has no right way for a backfill, from one compile as a normal run and one as a backfill."""
    time_passed = "2026-06-10 10:00:00"
    folder, manifests = play.folder(part, files, "ways"), {}
    for tag, flags in (("normal", ()), ("backfill", ("--vars", f"{{backfill: '{time_passed}'}}"))):
        ok, said, _ = play.dbt(folder, part, "compile", *flags, tag=tag)
        if not ok:
            raise Wrong(f"{model} does not compile: {said}")
        manifests[tag] = json.loads((folder.parent / f"target-{folder.name}-{tag}/manifest.json").read_text())
    normal, back = (next(node for name, node in manifests[tag]["nodes"].items() if name.endswith("." + model)) for tag in ("normal", "backfill"))
    found = []
    if back["config"].get("incremental_strategy") != "microbatch" or not all(back["config"].get(key) for key in ("event_time", "batch_size", "begin")):
        found.append("the backfill is not microbatch")
    if time_passed not in back["compiled_code"]:
        found.append("the time that continuo passes is not used")
    if re.search(rf"\b{model}\b", back["compiled_code"]):
        found.append("the backfill reads its own table")
    if not re.search(rf"\b{model}\b", normal["compiled_code"]):
        found.append("a normal run does not read its own table")
    return found


class Backfill:
    """One backfill of tables, upstream first, with the files that a release changes in each project."""

    def __init__(self, play: Play, changed: dict[str, dict[str, str]], tables: list[str]) -> None:
        self.play, self.changed, self.tables = play, {part: dict(files) for part, files in changed.items()}, list(tables)
        self.swapped = False
        self.time = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S")
        self.filled: list[str] = []
        self.keep: list[str] = []
        self.copies: dict[str, Path] = {}

    def code(self, part: str) -> dict[str, str]:
        return self.play.live[part] | self.changed.get(part, {})

    def copy(self, part: str, ending: str) -> Path:
        """The copy continuo-dbt makes of a project: each table of the group gets its other name, and a second project reads it by that name."""
        files = self.code(part)
        for table in self.tables:
            path = next((p for p in files if p.endswith(f"/{table}.sql")), None)
            if path and not path.startswith("snapshots/"):
                files[path] += f"\n{{{{ config(alias='{table}{ending}') }}}}\n"
        names = {f"{self.play.schema}.{table}": f"{table}{ending}" for table in self.tables}
        files["macros/continuo_backfill.sql"] = (
            "{% macro source(source_name, table_name) %}{%- set relation = builtins.source(source_name, table_name) -%}{%- set names = " + repr(names) +
            " -%}{%- set name = (relation.schema ~ '.' ~ relation.identifier) | lower -%}"
            "{{- return(relation.replace_path(identifier=names[name]) if name in names else relation) -}}{% endmacro %}\n")
        return self.play.folder(part, files, "fill" + ending.strip("_"))

    # ---- the slices
    def fill(self, tables: list[str], step: dict) -> None:
        """Fill tables side by side: the first two slices of each, what happens then, and the others."""
        moments = {at: [m for m in step.get("meanwhile", []) if m["at"] == at] for at in ("in a slice", "between the slices", "after the slices", "in the swap", "all the time")}
        dbt = [table for table in tables if table not in SNAPSHOT_COLUMNS and PROJECT_OF[table] != "python"]
        for table in tables:
            if table in SNAPSHOT_COLUMNS:
                self.play.sql(f"create table e2e_schema.{table}__backfill as select {SNAPSHOT_COLUMNS[table]} from e2e_schema.{table}", LOGINS["shop"] if ENGINE == "postgres" else "postgres")
            elif table not in dbt:
                self.fill_python(table, f"{table}__backfill", moments)
        for table in dbt:
            self.prepare(table)
        for moment in moments["all the time"]:
            self.play.run()
        for table in dbt:
            self.slices(table, SLICES[:2])
        if dbt:
            for moment in moments["in a slice"]:
                self.play.note(f"slice 2025 once more: {self.slice(dbt[0], 2025)[0]}")
            for moment in moments["between the slices"]:
                self.meanwhile(moment)
        for table in dbt:
            self.slices(table, SLICES[2:])

    def passed(self, table: str) -> tuple[str, ...]:
        """What a backfill passes to dbt. A model that is microbatch in normal runs too needs nothing."""
        text = next(text for path, text in self.code(PROJECT_OF[table]).items() if path.endswith(f"/{table}.sql"))
        return ("--vars", f"{{backfill: '{self.time}'}}") if "if backfill" in text else ()

    def prepare(self, table: str) -> None:
        part = PROJECT_OF[table]
        self.copies[part] = self.copy(part, "__backfill")
        ok, said, _ = self.play.dbt(self.copies[part], part, "run", "--select", table, *self.passed(table), "--empty", "--event-time-start", "2024-01-01", "--event-time-end", "2025-01-01", tag=f"{table}-empty")
        if not ok or self.play.sql(f"select count(*) from e2e_schema.{table}__backfill")[0][0]:
            raise Wrong(f"the empty table {table}__backfill could not be made: {said}")

    def slice(self, table: str, year: int) -> tuple[bool, str]:
        part = PROJECT_OF[table]
        return self.play.dbt(self.copies[part], part, "run", "--select", table, *self.passed(table), "--event-time-start", f"{year}-01-01", "--event-time-end", f"{year + 1}-01-01", tag=f"{table}-{year}")[:2]

    def slices(self, table: str, years: list[int]) -> None:
        with ThreadPoolExecutor(2) as pool:
            for year, (ok, said) in zip(years, pool.map(lambda year: self.slice(table, year), years)):
                if not ok:
                    raise SliceFailed(f"slice {year}: {said}")

    def fill_python(self, table: str, new: str, moments: dict) -> None:
        play, folder = self.play, self.play.folder("python", self.code("python"), "fill")
        query = re.search(r"      rows: (.*)", self.code("python")[f"contracts/{table}.odcs.yaml"])[1]
        if table == "bf_accounts":
            parts = [[None]]
        else:  # one slice for each year, with the clicks that were loaded before the backfill started
            history = query.replace("backfill_new_clicks", "backfill_clicks")
            sliced = [f"{history} where created_at >= timestamp '{y}-01-01 00:00:00' and created_at < timestamp '{y + 1}-01-01 00:00:00' and loaded_at <= timestamp '{self.time}'" for y in SLICES]
            self.later = f"{history} where loaded_at > timestamp '{self.time}'"
            parts = [sliced[:1], sliced[1:2], sliced[2:]]
        for number, queries in enumerate(parts):
            if number == len(parts) - 1:
                for moment in moments["between the slices"]:
                    self.meanwhile(moment)
            for query in queries:
                ok, said = play.python(folder, table, new, query)
                if not ok:
                    raise Wrong(f"{new}: {said}")

    def meanwhile(self, moment: dict) -> None:
        play = self.play
        if moment.get("press") == "Cancel backfill":
            raise Cancelled
        if "release" in moment:
            play.release(moment, moment["ends"])
        play.load(moment)
        play.run()
        if "rows" in moment:
            play.compare("meanwhile", ["start", *moment["rows"]])

    def catch_up(self, table: str) -> None:
        play, part = self.play, PROJECT_OF[table]
        new = f"{table}__new"
        if table in SNAPSHOT_COLUMNS:
            return
        if part == "python":
            ok, said = play.python(play.folder("python", self.code("python"), "catchup"), table, new, None if table == "bf_accounts" else self.later)
        else:
            dates = () if self.passed(table) else ("--event-time-start", f"{YEAR - 1}-01-01", "--event-time-end", f"{YEAR + 1}-01-01")
            ok, said, _ = play.dbt(self.copy(part, "__new"), part, "run", "--select", table, *dates, tag=f"{table}-catchup")
        if not ok:
            raise Wrong(f"the catch-up of {table}: {said}")

    # ---- the checks before the swap
    def problems(self) -> list[str]:
        play, found = self.play, []
        for table in self.tables:
            if table in SNAPSHOT_COLUMNS:
                continue
            old, new = ([row[0] for row in play.sql(f"select id from e2e_schema.{name}")] for name in (table, f"{table}__new"))
            missing, twice = sorted(set(old) - set(new)), sorted({key for key in new if new.count(key) > 1})
            if missing:
                found.append(f"e2e_schema.{table}: {len(missing)} missing row, id {missing[0]}")
            if twice:
                found.append(f"e2e_schema.{table}: id {twice[0]} is there twice")
        if "bf_payments" in self.tables:  # every live node that reads it, run empty on the new table; here the two that can break
            files = play.live["finance"] | self.changed.get("finance", {})
            files["macros/continuo_backfill.sql"] = (
                "{% macro source(source_name, table_name) %}{{- return(builtins.source(source_name, table_name).replace_path(identifier='bf_payments__new')) -}}{% endmacro %}\n")
            for node in ("bf_invoices", "bf_ledger"):
                if node in self.tables:
                    continue
                path = f"models/tables/{node}.sql"
                folder = play.folder("finance", files | {path: files[path] + f"\n{{{{ config(alias='{node}__check') }}}}\n"}, "check")
                ok, said, _ = play.dbt(folder, "finance", "run", "--select", node, "--empty", "--full-refresh")
                play.sql(f"drop table if exists e2e_schema.{node}__check")
                if not ok:
                    found.append(f"e2e_schema.{node}: {said}")
        return found

    def go(self, step: dict, ends: str) -> None:
        play = self.play
        try:
            # The tables of one press are filled side by side, the nodes of a group one after the other, upstream first.
            for tables in [self.tables] if "backfill" in step else [[table] for table in self.tables]:
                if tables[0] not in self.filled:
                    self.fill(tables, step)
                    self.filled += tables
        except SliceFailed as problem:
            return self.end(step, ends, "failed", str(problem))
        except Cancelled:
            return self.end(step, ends, "cancelled", "")
        for table in self.tables:  # the table gets another name, so a forgotten Job cannot find it
            E.rename(play.schema, f"{table}__backfill", f"{table}__new")
        for moment in (m for m in step.get("meanwhile", []) if m["at"] == "after the slices"):
            if "twice" in moment.get("fault", ""):
                play.sql("insert into e2e_schema.bf_payments__new select * from e2e_schema.bf_payments__new where id = 1")
            elif "writes its rows again" in moment.get("fault", ""):
                folder = self.copy("shop", "__backfill")
                ok, said, _ = play.dbt(folder, "shop", "run", "--select", "bf_events", "--vars", f"{{backfill: '{self.time}'}}", "--event-time-start", "2024-01-01", "--event-time-end", "2025-01-01")
                play.note(f"the forgotten Job writes again, green {ok}, into {[t for t in ('bf_events__backfill',) if play.exists(t)]}")
                play.sql("drop table if exists e2e_schema.bf_events__backfill")
            else:
                self.meanwhile(moment)
        for table in self.tables:
            self.catch_up(table)
        found = self.problems()
        if any("twice" in text for text in found):
            return self.end(step, ends, "failed", "\n".join(found))
        if found:
            return self.end(step, ends, "waiting", "\n".join(found))
        self.go_live(restart=any("restart" in m.get("fault", "") for m in step.get("meanwhile", [])))
        self.end(step, ends, "swapped", "")

    def join(self, step: dict, changed: dict[str, dict[str, str]], ends: str) -> None:
        """A second release whose node waits for the same swap."""
        for part, files in changed.items():
            self.changed[part] = self.changed.get(part, {}) | files
        for table in self.tables:
            E.rename(self.play.schema, f"{table}__new", f"{table}__backfill")
        self.tables += NEEDS[step["release"]]
        self.go(step, ends)

    def end(self, step: dict, expected: str, found: str, said: str) -> None:
        if said:
            self.play.note(f"{found}: {' '.join(said.split())[:420]}")
        said = said.replace("LONGINTEGER", "bigint")  # what dbt-postgres calls it
        if expected != found:
            raise Wrong(f"the backfill ends {found}, expected {expected}: {said}")
        missing = [text for text in step.get("says", []) if text.lower() not in " ".join(said.split()).lower()]
        if missing:
            raise Wrong(f"the message does not say {missing}: {said}")
        if found in ("failed", "cancelled"):
            for table in self.tables:
                for ending in ("__backfill", "__new"):
                    self.play.sql(f"drop table if exists e2e_schema.{table}{ending}")
            self.play.waiting = None

    # ---- the swap
    def go_live(self, restart: bool = False) -> None:
        for stop_after in ([1] if restart else []) + [99]:
            done = 0
            for table in self.tables:
                for old, new in ((table, f"{table}__old"), (f"{table}__new", table)):
                    if done < stop_after and self.play.exists(old) and not self.play.exists(new):
                        E.rename(self.play.schema, old, new)
                        done += 1
        for part, files in self.changed.items():
            self.play.live[part] = self.play.live[part] | files
        for table in self.tables:
            if set(self.play.columns(f"{table}__old")) - set(self.play.columns(table)):
                self.keep.append(table)
        for part, view in (("shop", "bf_payment_list"), ("finance", "bf_fees")) if "bf_payments" in self.tables else ():
            ok, said, _ = self.play.dbt(self.play.folder(part, self.play.live[part], "view"), part, "run", "--select", view)
            if not ok:
                raise Wrong(f"{view} could not be made again: {said}")
        self.swapped = True

    def drop_old_tables(self) -> None:
        """After the first good run of the new code. A table whose column was removed stays."""
        for table in self.tables:
            if table not in self.keep:
                self.play.sql(f"drop table e2e_schema.{table}__old" + (" cascade" if ENGINE == "postgres" else ""))


class SliceFailed(Exception):
    pass


class Cancelled(Exception):
    pass


def main() -> None:
    document = yaml.safe_load((EXAMPLE / "cases.yaml").read_text())
    for name in sys.argv[2:]:
        case = next(c for c in document["cases"] if c["case"] == name)
        started, play = time.time(), Play(case, document["loads"])
        try:
            play.play()
            print(f"{ENGINE:8} {name} | RIGHT {time.time() - started:.0f} s", flush=True)
            for schema in (play.schema, play.raw):
                E.drop_schema(schema)
        except Wrong as wrong:
            print(f"{ENGINE:8} {name} | WRONG {time.time() - started:.0f} s: {wrong}", flush=True)
        except Exception:
            print(f"{ENGINE:8} {name} | BROKE {time.time() - started:.0f} s: {traceback.format_exc()}", flush=True)


main()
