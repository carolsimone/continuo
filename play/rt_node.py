"""One Job of a Python node, with the real harness of continuo-python-runtime.

usage: rt_node.py <json>  {code, node, schema, into, reads: {"schema.table": "other table"}, engine}
`reads` is what a backfill would pass: the runtime then reads another table in place of the one the contract names.
"""
import json
import sys

import sqlglot
from continuo_python_runtime import harness
from sqlglot import exp

job = json.loads(sys.argv[1])
names = {tuple(name.split(".")): other for name, other in job.get("reads", {}).items()}


def redirected(sql: str) -> str:
    """sql with the name of each listed table replaced where the text writes it, and no other character changed."""
    query = sqlglot.parse_one(sql, dialect=job["engine"])
    places = []
    for table in query.find_all(exp.Table):
        if (other := names.get((table.db.lower(), table.name.lower()))):
            places.append((table.this.meta["start"], table.this.meta["end"], other))
    for column in query.find_all(exp.Column):  # schema.table.column
        parts = column.parts
        if len(parts) >= 3 and (other := names.get((parts[-3].name.lower(), parts[-2].name.lower()))):
            places.append((parts[-2].meta["start"], parts[-2].meta["end"], other))
    for start, end, other in sorted(set(places), reverse=True):
        sql = sql[:start] + other + sql[end + 1:]
    return sql


adapter = harness.build_adapter()
Base = type(adapter)


class Job(Base):
    def fetch(self, sql):
        return super().fetch(redirected(sql) if names else sql)


adapter.__class__ = Job
sys.exit(harness.run_node({"NODE_ID": f"{job['schema']}.{job['node']}", "TABLE_NAME": job["into"], "TARGET_SCHEMA": job["schema"],
                           "CONTRACT_DIR": f"{job['code']}/contracts", "APP_ROOT": job["code"]}, adapter=adapter))
