"""Runs SQL on the Postgres the real-dbt tests use, and the profile that points
dbt at it."""
import json
import os
import shutil
import subprocess

_PARAMS = dict(
    host=os.getenv("POSTGRES_HOST", "postgres"),
    port=int(os.getenv("POSTGRES_PORT", "5432")),
    dbname=os.getenv("POSTGRES_DB", "continuo_dbt"),
    user=os.getenv("POSTGRES_USER", "continuo_svc"),
    password=os.getenv("POSTGRES_PASSWORD", "continuo"),
)

_QUERY = """
import json, sys
import psycopg2
params, sql, args = json.loads(sys.argv[1]), sys.argv[2], json.loads(sys.argv[3])
conn = psycopg2.connect(**params)
try:
    with conn, conn.cursor() as cur:
        cur.execute(sql, args)
        print(json.dumps(cur.fetchall() if cur.description else None, default=str))
finally:
    conn.close()
"""


def _dbt_python():
    """The Python that runs dbt, from the shebang of the dbt script: it has the
    Postgres driver dbt-postgres installs, which the test's own venv lacks."""
    with open(shutil.which("dbt")) as f:
        shebang = f.readline()
    assert shebang.startswith("#!"), f"dbt is not a Python script: {shebang!r}"
    return shebang[2:].strip().split()[0]


def query(sql, *args):
    """The rows sql gives, None for a statement that gives none."""
    r = subprocess.run([_dbt_python(), "-c", _QUERY, json.dumps(_PARAMS), sql, json.dumps(list(args))],
                       capture_output=True, text=True)
    assert r.returncode == 0, f"query failed: {r.stderr}"
    return json.loads(r.stdout)


def profile(name, schema):
    """A profiles.yml of the profile name that builds in schema, which may be
    Jinja."""
    return f"""{name}:
  target: dev
  outputs:
    dev:
      type: postgres
      host: {_PARAMS['host']}
      port: {_PARAMS['port']}
      dbname: {_PARAMS['dbname']}
      user: {_PARAMS['user']}
      password: {_PARAMS['password']}
      schema: "{schema}"
      threads: 1
"""
