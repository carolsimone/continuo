"""Writes release-controller/domain/release/testdata/candidate_sql_cases.json from the topology golden files.

Each case is one dbt node of a golden release with compiled SQL whose SQL topology-controller's rewriter
(service/rewriter.py) pointed at the candidate schema: the engine, the candidate schema, the
node's compiled SQL as dbt wrote it, the node's upstreams in the topology (each upstream's
unique_id, node_type and resolved_relation_id), the table list a validation pod is given for it
(each upstream but an unknown-external table, as a [schema, relation] pair split from its
resolved_relation_id) and the SQL the rewriter wrote. Equal cases are kept once.

The validation runtime must write that same SQL from the compiled SQL and the table list, byte
for byte, and release-controller must build that same table list from the upstreams.

    uv run --frozen python -m tests.candidate_sql_cases
"""
from __future__ import annotations

import json
from pathlib import Path
import logging
import sys
from typing import Any

from tests.topology_golden import FIXTURES, GOLDEN, RELEASE_ID, TRINO_RELEASES, golden_path

logger = logging.getLogger(__name__)

CASES_PATH = Path(__file__).resolve().parents[2] / "release-controller" / "domain" / "release" / "testdata" / "candidate_sql_cases.json"
CANDIDATE_SCHEMA = "_candidate_" + RELEASE_ID.replace("-", "_")
UNKNOWN_EXTERNAL = "unknown-external"


def candidate_tables(upstreams: list[dict[str, str]]) -> list[list[str]]:
    """The [schema, relation] pairs of the upstreams that have a table in the candidate schema."""
    pairs = {
        tuple(up["resolved_relation_id"].split(".", 1))
        for up in upstreams
        if up["node_type"] != UNKNOWN_EXTERNAL
    }
    return [list(pair) for pair in sorted(pairs)]


def compiled_code(code_bundle: dict[str, Any], unique_id: str) -> str:
    """The compiled SQL dbt wrote for a node, or for a dbt test (the bundle's `tests` map)."""
    entry = code_bundle["nodes"].get(unique_id) or code_bundle["tests"][unique_id]
    return entry["compiled_code"]


def cases() -> list[dict[str, Any]]:
    """Every case of every golden release, in release and node order, each kept once."""
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for name in GOLDEN:
        golden = json.loads(golden_path(name).read_text(encoding="utf-8"))
        by_id = {node["unique_id"]: node for node in golden["topology_nodes"]}
        engine = "trino" if name in TRINO_RELEASES else "postgres"
        for unique_id, rewritten in sorted(golden["candidate_sql"].items()):
            if not rewritten:
                # A node with no SQL (a seed) gets no candidate object.
                continue
            node = by_id[unique_id]
            upstreams = [
                {
                    "unique_id": by_id[up]["unique_id"],
                    "node_type": by_id[up]["node_type"],
                    "resolved_relation_id": by_id[up]["resolved_relation_id"],
                }
                for up in node["upstream_unique_ids"]
            ]
            case = {
                "release": name,
                "unique_id": unique_id,
                "engine": engine,
                "candidate_schema": CANDIDATE_SCHEMA,
                "compiled_sql": compiled_code(golden["code_bundle"], unique_id),
                "upstreams": upstreams,
                "tables": candidate_tables(upstreams),
                "rewritten_sql": rewritten,
            }
            key = json.dumps({k: v for k, v in case.items() if k != "release"}, sort_keys=True)
            if key not in seen:
                seen.add(key)
                out.append(case)
    return out


def main() -> None:
    logging.basicConfig(stream=sys.stderr, level=logging.INFO, format="%(levelname)s %(message)s")
    written = cases()
    CASES_PATH.write_text(json.dumps({"cases": written}, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    logger.info("wrote %d cases to %s", len(written), CASES_PATH)


if __name__ == "__main__":
    main()
