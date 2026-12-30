"""Runs SQL on the warehouse of the end-to-end stack, for schema_check_test.go.

Reads a JSON list of statements from standard input, runs them in order, each
in a transaction of its own, and prints one JSON list on standard output: the
rows of each statement, every value as text. ENGINE names the warehouse engine,
and the login comes from the variables that engine's runtime reads.
"""
import json
import os
import sys
from collections.abc import Callable

Run = Callable[[str], list[tuple]]


def postgres() -> Run:
    import psycopg2

    connection = psycopg2.connect(
        host=os.environ["POSTGRES_HOST"], port=os.environ["POSTGRES_PORT"], dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"])
    connection.autocommit = True
    cursor = connection.cursor()

    def run(sql: str) -> list[tuple]:
        cursor.execute(sql)
        return cursor.fetchall() if cursor.description else []

    return run


def trino() -> Run:
    import trino as client

    connection = client.dbapi.connect(host=os.environ["TRINO_HOST"], port=int(os.environ["TRINO_PORT"]),
                                      user=os.environ["TRINO_USER"], catalog=os.environ["TRINO_CATALOG"])

    def run(sql: str) -> list[tuple]:
        cursor = connection.cursor()
        cursor.execute(sql)
        return [tuple(row) for row in cursor.fetchall()]

    return run


def duckdb() -> Run:
    import duckdb as client

    connection = client.connect(config={"extension_directory": os.environ["DUCKDB_EXTENSION_DIRECTORY"]})
    for extension in ("ducklake", "postgres_scanner", "httpfs"):
        connection.execute(f"LOAD {extension}")
    connection.execute(
        f"CREATE SECRET (TYPE s3, PROVIDER config, KEY_ID '{os.environ['DUCKDB_S3_ACCESS_KEY_ID']}', "
        f"SECRET '{os.environ['DUCKDB_S3_SECRET_ACCESS_KEY']}', ENDPOINT '{os.environ['DUCKDB_S3_ENDPOINT']}', "
        f"URL_STYLE '{os.environ['DUCKDB_S3_URL_STYLE']}', USE_SSL {os.environ['DUCKDB_S3_USE_SSL']})")
    catalog = " ".join(f"{name}={os.environ[f'DUCKDB_CATALOG_{key}']}" for name, key in (
        ("dbname", "DB"), ("host", "HOST"), ("port", "PORT"), ("user", "USER"), ("password", "PASSWORD")))
    connection.execute(f"ATTACH 'ducklake:postgres:{catalog}' AS lake (DATA_PATH '{os.environ['DUCKDB_DATA_PATH']}')")
    connection.execute("USE lake")
    return lambda sql: connection.execute(sql).fetchall()


ENGINES = {"postgres": postgres, "trino": trino, "duckdb": duckdb}


def main() -> None:
    run = ENGINES[os.environ["ENGINE"]]()
    rows = [[[None if value is None else str(value) for value in row] for row in run(sql)] for sql in json.load(sys.stdin)]
    json.dump(rows, sys.stdout)


if __name__ == "__main__":
    main()
