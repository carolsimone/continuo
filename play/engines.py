"""What the prototypes of #1440 share: one connection and one dbt profile per engine.

Every address comes from the environment, so a script names no port. HERE is the folder of the
environments venv-<engine> (dbt) and rt-<engine> (continuo-python-runtime), and of everything a run writes.
"""
import os
import subprocess
from pathlib import Path

HERE = Path(os.environ.get("PROTO_HOME", Path(__file__).parent))
PG_PORT, LAKE_PORT, TRINO_PORT = (os.environ.get(name, "0") for name in ("PG_PORT", "LAKE_PORT", "TRINO_PORT"))
for proxy in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "all_proxy"):
    os.environ.pop(proxy, None)  # every engine is on this machine


class Engine:
    """One warehouse engine, as its superuser unless a login is named."""

    def __init__(self, name: str, lake: Path) -> None:
        self.name, self.lake = name, lake
        lake.mkdir(parents=True, exist_ok=True)
        self.timestamp = "timestamp(6)" if name == "trino" else "timestamp"
        self.numeric = "numeric" if name == "postgres" else "decimal"

    def connect(self, login: str = "postgres"):
        if self.name == "postgres":
            import psycopg2
            connection = psycopg2.connect(host="127.0.0.1", port=PG_PORT, user=login, password="x", dbname="postgres")
            connection.autocommit = True
            return connection.cursor()
        if self.name == "trino":
            import trino
            return trino.dbapi.connect(host="127.0.0.1", port=int(TRINO_PORT), user=login, catalog="iceberg").cursor()
        import duckdb
        connection = duckdb.connect(config={"extension_directory": str(HERE / "duckdb-ext")})
        connection.execute("load ducklake")
        connection.execute("load postgres_scanner")
        connection.execute(f"attach 'ducklake:postgres:dbname=postgres host=127.0.0.1 port={LAKE_PORT} user=postgres password=x' as lake (data_path '{self.lake}/')")
        connection.execute("use lake")
        return connection

    def sql(self, statement: str, login: str = "postgres") -> list[tuple]:
        for _ in range(8):  # DuckLake may refuse one of two writers at the same moment
            try:
                return self._sql(statement, login)
            except Exception as problem:
                if "onflict" not in str(problem):
                    raise
        return self._sql(statement, login)

    def _sql(self, statement: str, login: str) -> list[tuple]:
        cursor = self.connect(login)
        cursor.execute(statement)
        if self.name == "postgres" and not cursor.description:
            return []
        try:
            return [tuple(row) for row in cursor.fetchall()]
        except Exception as problem:
            if "no results to fetch" in str(problem) or "No open result set" in str(problem):
                return []
            raise

    def profile(self, schema: str) -> str:
        """The outputs of a dbt profile named p, whose login and schema the environment may name."""
        outputs = {
            "postgres": f"{{type: postgres, host: 127.0.0.1, port: {PG_PORT}, user: \"{{{{ env_var('LOGIN', 'postgres') }}}}\", password: x, dbname: postgres, schema: {schema}, threads: 1}}",
            "trino": f"{{type: trino, method: none, user: t, host: 127.0.0.1, port: {TRINO_PORT}, catalog: iceberg, schema: {schema}, threads: 1}}",
            "duckdb": f"{{type: duckdb, path: ':memory:', config_options: {{extension_directory: '{HERE}/duckdb-ext'}}, extensions: [ducklake, postgres_scanner], "
                      f"attach: [{{path: 'ducklake:postgres:dbname=postgres host=127.0.0.1 port={LAKE_PORT} user=postgres password=x', alias: lake, options: {{data_path: '{self.lake}/'}}}}], "
                      f"database: lake, schema: {schema}, threads: 1}}",
        }
        return f"p:\n  target: t\n  outputs:\n    t: {outputs[self.name]}\n"

    def dbt(self, project: Path, *args: str, tag: str = "x", **env: str) -> subprocess.CompletedProcess:
        """Run dbt on project, in UTC as a Job does, with a target folder of its own."""
        return subprocess.run(
            [str(HERE / f"venv-{self.name}/bin/dbt"), "--no-use-colors", *args, "--project-dir", str(project), "--profiles-dir", str(project),
             "--target-path", str(project.parent / f"target-{project.name}-{tag}"), "--log-path", str(project.parent / f"log-{project.name}-{tag}")],
            capture_output=True, text=True, env=dict(os.environ, TZ="UTC", DBT_SEND_ANONYMOUS_USAGE_STATS="false", **env))

    def rename(self, schema: str, old: str, new: str, login: str = "postgres") -> None:
        target = f"{schema}.{new}" if self.name == "trino" else new
        self.sql(f"alter table {schema}.{old} rename to {target}", login)

    def drop_schema(self, schema: str) -> None:
        if self.name != "trino":
            self.sql(f"drop schema if exists {schema} cascade")
            return
        if [schema] in [list(row) for row in self.sql("show schemas")]:
            for table, kind in self.sql(f"select table_name, table_type from information_schema.tables where table_schema = '{schema}' order by table_type desc"):
                self.sql(f"drop {'view' if kind == 'VIEW' else 'table'} {schema}.{table}")
            self.sql(f"drop schema {schema}")
