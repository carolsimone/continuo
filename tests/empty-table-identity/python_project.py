"""The small Python project: one node per kind and mode, all with the same
columns, one of every type a contract may name."""
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import yaml

SCHEMA = "identity_production"
CSV_BUCKET, CSV_KEY = "continuo", "empty-table-identity/rows.csv"

COLUMNS: Mapping[str, str] = {
    "whole": "INTEGER",
    "big": "BIGINT",
    "ratio": "DOUBLE PRECISION",
    "free": "TEXT",
    "code": "VARCHAR(10)",
    "currency": "CHAR(3)",
    "amount": "NUMERIC(14,2)",
    "units": "DECIMAL(5,0)",
    "ok": "BOOLEAN",
    "day": "DATE",
    "seen_at": "TIMESTAMP",
}

CSV = ("id,whole,big,ratio,free,code,currency,amount,units,ok,day,seen_at\n"
       "1,1,2,1.5,free,abc,EUR,1.25,7,true,2024-01-01,2024-01-01 10:00:00\n")

SCRIPT = '''import datetime
import decimal

import pyarrow as pa


def run(ctx):
    return pa.table({
        "id": pa.array([1], pa.int32()),
        "whole": pa.array([1], pa.int32()),
        "big": pa.array([2], pa.int64()),
        "ratio": [1.5],
        "free": ["free"],
        "code": ["abc"],
        "currency": ["EUR"],
        "amount": pa.array([decimal.Decimal("1.25")], pa.decimal128(14, 2)),
        "units": pa.array([decimal.Decimal("7")], pa.decimal128(5, 0)),
        "ok": [True],
        "day": [datetime.date(2024, 1, 1)],
        "seen_at": pa.array([datetime.datetime(2024, 1, 1, 10)], pa.timestamp("us")),
    })
'''


@dataclass(frozen=True)
class Node:
    kind: str
    mode: str

    @property
    def table(self) -> str:
        return f"{self.kind.replace('-', '_')}_{self.mode}"


NODES = [Node(kind, mode) for kind in ("python-node", "python-api") for mode in ("replace", "append", "upsert")] + [
    Node("python-csv", "replace")]


def contract(node: Node, columns: Mapping[str, str] = COLUMNS) -> str:
    """The node's data contract, as a team writes it."""
    values = {"kind": node.kind, "schedule": "daily", "criticality": "SECONDARY"}
    if node.kind == "python-csv":
        values["csvSource"] = f"s3://{CSV_BUCKET}/{CSV_KEY}"
    else:
        values |= {"script": "scripts/rows.py", "modeType": node.mode}
    if node.kind == "python-node":
        values["readQueries"] = {"orders": f"select id from {SCHEMA}.v_orders"}
    key = {"primaryKey": True, "primaryKeyPosition": 1} if node.mode == "upsert" else {}
    return yaml.safe_dump({
        "apiVersion": "v3.2.0",
        "kind": "DataContract",
        "id": f"{SCHEMA}.{node.table}",
        "name": node.table,
        "version": "0",
        "team": {"name": "identity"},
        "customProperties": [{"vendor": "continuo", "property": name, "value": value} for name, value in values.items()],
        "schema": [{
            "name": node.table,
            "physicalType": "table",
            "properties": [{"name": "id", "physicalType": "INTEGER", "required": True, **key},
                           *({"name": name, "physicalType": kind} for name, kind in columns.items())],
        }],
    }, sort_keys=False)


def write(folder: Path) -> Path:
    """Lay the project out in folder as a team's image holds it under /app."""
    (folder / "contracts").mkdir(parents=True)
    (folder / "scripts").mkdir()
    (folder / "scripts" / "rows.py").write_text(SCRIPT)
    for node in NODES:
        (folder / "contracts" / f"{node.table}.odcs.yaml").write_text(contract(node))
    return folder
