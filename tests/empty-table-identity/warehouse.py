"""The warehouse of each engine, as the tests read it: its tables' columns and
row counts, and plain SQL for the raw data."""
import os
import re
import time
from abc import ABC, abstractmethod
from contextlib import contextmanager

from comparison import Column, Tables

# How long a database that has just started has to answer.
READY_SECONDS = 60


class Warehouse(ABC):
    """One warehouse. double is the engine's name of a double precision number."""

    double = "double"

    @abstractmethod
    def query(self, sql: str) -> list[tuple]:
        """Run one statement and return its rows, if it has any."""

    @abstractmethod
    def close(self) -> None: ...

    def tables(self, schema: str) -> Tables:
        """The columns of every table and view of schema."""
        found: dict[str, list[Column]] = {}
        for table, name, kind, required in self.query(self._columns_sql(schema)):
            found.setdefault(table, []).append(Column(name, self._type(kind), bool(required)))
        return found

    def rows(self, schema: str, table: str) -> int:
        return self.query(f'SELECT count(*) FROM {schema}."{table}"')[0][0]

    def drop_schema(self, schema: str) -> None:
        self.query(f"DROP SCHEMA IF EXISTS {schema} CASCADE")

    def create_schema(self, schema: str) -> None:
        self.query(f"CREATE SCHEMA {schema}")

    def _columns_sql(self, schema: str) -> str:
        return ("SELECT table_name, column_name, data_type, is_nullable = 'NO' FROM information_schema.columns "
                f"WHERE table_schema = '{schema}' ORDER BY table_name, ordinal_position")

    def _type(self, printed: str) -> str:
        return printed.lower()


class Postgres(Warehouse):
    double = "double precision"

    def __init__(self) -> None:
        import psycopg2

        self._connection = _once_ready(lambda: psycopg2.connect(
            host=os.environ["POSTGRES_HOST"], port=os.environ.get("POSTGRES_PORT", "5432"), dbname=os.environ["POSTGRES_DB"],
            user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"]), psycopg2.OperationalError)
        self._connection.autocommit = True

    def query(self, sql: str) -> list[tuple]:
        with self._connection.cursor() as cursor:
            cursor.execute(sql)
            return cursor.fetchall() if cursor.description else []

    def close(self) -> None:
        self._connection.close()

    def _columns_sql(self, schema: str) -> str:
        # information_schema prints a type without its size; format_type with it.
        return ("SELECT c.relname, a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull FROM pg_attribute a "
                "JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace "
                f"WHERE n.nspname = '{schema}' AND a.attnum > 0 AND NOT a.attisdropped AND c.relkind IN ('r', 'v', 'm') "
                "ORDER BY c.relname, a.attnum")

    def _type(self, printed: str) -> str:
        return re.sub(r"^character\b", "char", printed.replace("character varying", "varchar"))


class Trino(Warehouse):
    def __init__(self) -> None:
        import trino

        self._connection = trino.dbapi.connect(
            host=os.environ["TRINO_HOST"], port=int(os.environ.get("TRINO_PORT", "8080")), user=os.environ["TRINO_USER"],
            catalog=os.environ["TRINO_CATALOG"])

    def query(self, sql: str) -> list[tuple]:
        cursor = self._connection.cursor()
        cursor.execute(sql)
        return [tuple(row) for row in cursor.fetchall()]

    def close(self) -> None:
        self._connection.close()


class DuckLake(Warehouse):
    """A DuckLake whose catalog is a database of its own on the Postgres server
    DUCKDB_CATALOG_HOST, made here: a catalog keeps the data path it was first
    attached with, so it is never shared with another suite."""

    def __init__(self) -> None:
        import duckdb
        import psycopg2

        host, user = os.environ["DUCKDB_CATALOG_HOST"], os.environ["DUCKDB_CATALOG_USER"]
        password, database = os.environ["DUCKDB_CATALOG_PASSWORD"], os.environ["DUCKDB_CATALOG_DB"]
        server = _once_ready(lambda: psycopg2.connect(host=host, dbname="postgres", user=user, password=password),
                             psycopg2.OperationalError)
        server.autocommit = True
        with server.cursor() as cursor:
            cursor.execute(f"DROP DATABASE IF EXISTS {database} WITH (FORCE)")
            cursor.execute(f"CREATE DATABASE {database}")
        server.close()
        os.makedirs(os.environ["DUCKDB_DATA_PATH"], exist_ok=True)
        self._connection = duckdb.connect(config={"extension_directory": os.environ["DUCKDB_EXTENSION_DIRECTORY"]})
        for extension in ("ducklake", "postgres_scanner"):
            self._connection.execute(f"LOAD {extension}")
        self._connection.execute(
            f"ATTACH 'ducklake:postgres:dbname={database} host={host} user={user} password={password}' AS lake "
            f"(DATA_PATH '{os.environ['DUCKDB_DATA_PATH']}')")
        self._connection.execute("USE lake")

    def query(self, sql: str) -> list[tuple]:
        return self._connection.execute(sql).fetchall()

    def close(self) -> None:
        self._connection.close()


_ENGINES = {"postgres": Postgres, "trino": Trino, "duckdb": DuckLake}


@contextmanager
def warehouse_of(engine: str):
    opened = _ENGINES[engine]()
    try:
        yield opened
    finally:
        opened.close()


def _once_ready(connect, not_ready: type[Exception]):
    deadline = time.monotonic() + READY_SECONDS
    while True:
        try:
            return connect()
        except not_ready:
            if time.monotonic() > deadline:
                raise
            time.sleep(1)
