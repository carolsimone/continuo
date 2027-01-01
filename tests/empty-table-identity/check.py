"""Builds both projects as a release check does today: every table empty, in a
candidate schema, with the commands execution-controller writes into the Jobs of
a release check (execution-controller/adapters/recipes) and the operation
release-controller chooses for each kind of node (ValidationOpFor)."""
import json
import tarfile
from collections.abc import Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from graphlib import TopologicalSorter
from pathlib import Path

import python_project
from commands import CommandFailed, dbt, runtime, runtime_python


class ReleaseCheck:
    def __init__(self, engine: str, folder: Path, schema: str = "_candidate_identity") -> None:
        self._engine = engine
        self._folder = folder
        self.schema = schema
        # Why each node that did not pass was rejected.
        self.failed: dict[str, str] = {}
        # What the check warns about each model and snapshot that passed.
        self.warnings: dict[str, list[str]] = {}
        self._schema_operation("drop_schema")
        self._schema_operation("ensure_schema")

    def drop_schema(self) -> None:
        self._schema_operation("drop_schema")

    def run(self) -> None:
        """Build every node of both projects, each after the nodes it reads. A
        node whose Job fails is in failed, and the next node is built."""
        for node, compiled in self._compile():
            self._attempt(node["alias"], self._build_seed if node["resource_type"] == "seed" else self._build_from_sql, node, compiled)
        for python_node in python_project.NODES:
            self._attempt(python_node.table, self.build_python_node, python_node)

    def build_from_production_shape(self, tables: Iterable[str]) -> None:
        """Build tables as a release check builds a table that one of its nodes
        reads and that it does not build from its code: empty, with the columns
        of production's table."""
        with ThreadPoolExecutor(max_workers=4) as workers:
            list(workers.map(lambda table: self._validation("build_from_prod", table, {"PROD_SCHEMA": python_project.SCHEMA}, []), tables))

    def build_python_node(self, node: python_project.Node, columns: Mapping[str, str] = python_project.COLUMNS) -> None:
        contract = self._folder / f"{node.table}.odcs.yaml"
        contract.write_text(python_project.contract(node, columns))
        spec = self._folder / f"{node.table}.spec.json"
        spec.write_text(runtime_python(Path(__file__).parent / "validation_spec.py", str(contract)))
        reads = [(python_project.SCHEMA, "v_orders")] if node.kind == "python-node" else []
        self._validation("build_from_columns", node.table, {"CANDIDATE_SPEC_PATH": str(spec)}, reads)

    def _compile(self) -> list[tuple[dict, str]]:
        """Compile the project against production, and return its nodes with their
        compiled code, each after the nodes it reads."""
        folder = self._folder / "compile"
        manifest, archive = folder / "target" / "manifest.json", folder / "target" / "compiled-code.tar"
        dbt(["continuo-dbt", f"--manifest={manifest}", f"--compiled-code={archive}", "--", "dbt", "compile"], folder)
        nodes = json.loads(manifest.read_text())["nodes"]
        self._relations = {name: (node["schema"], node["alias"]) for name, node in nodes.items()}
        with tarfile.open(archive) as members:
            code = {member.name.removesuffix(".sql"): members.extractfile(member).read().decode() for member in members}
        order = TopologicalSorter({name: [up for up in node["depends_on"].get("nodes", []) if up in nodes] for name, node in nodes.items()})
        return [(nodes[name], code.get(name, "")) for name in order.static_order()]

    def _build_seed(self, node: dict, _: str) -> None:
        folder = self._folder / f"seed-{node['alias']}"
        work = folder / "work"
        dbt(["continuo-dbt", f"--workdir={work}", f"--empty-seed={self._engine}", "--", "dbt", "seed", "--select", node["alias"]],
            folder, {"DBT_TARGET_SCHEMA": self.schema})

    def _build_from_sql(self, node: dict, compiled: str) -> None:
        """Build a model or a snapshot with the steps of its Job
        (execution-controller/adapters/recipes/empty_run.go): the SQL that returns
        no row, for a snapshot the copy of production's table, the team's dbt, and
        the read of the new table's columns, which a model's Job compares with the
        ones its SQL gives."""
        table, folder, snapshot = node["alias"], self._folder / f"empty-run-{node['alias']}", node["resource_type"] == "snapshot"
        folder.mkdir()
        sql, empty_sql = folder / "compiled.sql", folder / "node.sql"
        sql.write_text(compiled)
        self._validation("write_empty_sql", table, {"CANDIDATE_SQL_PATH": str(sql), "EMPTY_SQL_PATH": str(empty_sql)},
                         [self._relations[up] for up in node["depends_on"]["nodes"] if up in self._relations])
        if snapshot:
            self._validation("copy_if_exists", table, {"PROD_SCHEMA": python_project.SCHEMA}, [])
        dbt(["continuo-dbt", f"--workdir={folder / 'work'}", f"--empty-run={empty_sql}", f"--node={node['unique_id']}",
             f"--node-file={node['original_file_path']}", "--", "dbt", "snapshot" if snapshot else "run", "--select", node["name"]],
            folder, {"DBT_TARGET_SCHEMA": self.schema})
        block = self._validation("read_columns", table, {} if snapshot else {"EMPTY_SQL_PATH": str(empty_sql)}, [])
        self.warnings[table] = block["warnings"]

    def _attempt(self, table: str, build, *arguments) -> None:
        try:
            build(*arguments)
        except CommandFailed as failure:
            self.failed[table] = str(failure).strip()

    def _validation(self, operation: str, table: str, staged: Mapping[str, str], reads: Sequence[tuple[str, str]]) -> dict:
        return runtime(["validation-op"], {
            "VALIDATION_OP": operation, "DBT_TARGET_SCHEMA": self.schema, "NODE_ID": f"{python_project.SCHEMA}.{table}",
            "TABLE_NAME": table, "CANDIDATE_TABLES": json.dumps(reads), **staged})

    def _schema_operation(self, operation: str) -> None:
        runtime(["validation-op"], {"VALIDATION_OP": operation, "DBT_TARGET_SCHEMA": self.schema})
