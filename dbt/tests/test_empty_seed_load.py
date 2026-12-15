"""Pins, against a REAL dbt and Postgres, continuo-dbt's empty seed load: a
release check's seed build creates the seed's candidate table with the types a
production load gives it, and no row.

execution-controller runs, in the team container of every seed build,
`/continuo-bin/continuo-dbt --workdir /work --empty-seed=postgres -- <the
project's seed_build command>`: the program copies the project, adds its
postgres__load_csv_rows macro, which inserts nothing, and runs the command with
CONTINUO_SEED_LOAD_ROWS=none. These tests run the same command with the
continuo-dbt on PATH (the dbt-compile-and-load image copies it from the
continuo-dbt image), or the file CONTINUO_DBT names, and compare each column's
type with a plain `dbt seed` of the same project.

Run inside the dbt-compile-and-load image, with Postgres reachable:

  docker exec dbt-compile-and-load uv run --with pytest pytest tests/test_empty_seed_load.py -v
"""
import json
import os
import shutil
import subprocess
import uuid

import pytest

PROGRAM = os.environ.get("CONTINUO_DBT") or shutil.which("continuo-dbt")
REFUSED_EXIT = 3


def _pg_params():
    return dict(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "continuo_dbt"),
        user=os.getenv("POSTGRES_USER", "continuo_svc"),
        password=os.getenv("POSTGRES_PASSWORD", "continuo"),
    )


def _dbt_python():
    """The Python that runs dbt, from the shebang of the dbt script: it has the
    Postgres driver dbt-postgres installs, which the test's own venv lacks."""
    with open(shutil.which("dbt")) as f:
        shebang = f.readline()
    assert shebang.startswith("#!"), f"dbt is not a Python script: {shebang!r}"
    return shebang[2:].strip().split()[0]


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


def _query(sql, *args):
    r = subprocess.run([_dbt_python(), "-c", _QUERY, json.dumps(_pg_params()), sql, json.dumps(list(args))],
                       capture_output=True, text=True)
    assert r.returncode == 0, f"query failed: {r.stderr}"
    return json.loads(r.stdout)


def _column_types(schema, table):
    """(name, type) of each column of schema.table, in order, as format_type names it."""
    return [tuple(row) for row in _query(
        "SELECT a.attname, format_type(a.atttypid, a.atttypmod) FROM pg_attribute a "
        "WHERE a.attrelid = to_regclass(%s) AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum",
        f'"{schema}"."{table}"')]


def _rows(schema, table):
    return _query(f'SELECT count(*) FROM "{schema}"."{table}"')[0][0]


PROJECT = {
    "dbt_project.yml": """name: es_fixture
version: '1.0.0'
config-version: 2
profile: es_fixture
seeds:
  es_fixture:
    declared:
      +column_types:
        code: varchar(3)
        amount: numeric(10,2)
""",
    "profiles.yml": """es_fixture:
  target: dev
  outputs:
    dev:
      type: postgres
      host: "{{ env_var('POSTGRES_HOST', 'postgres') }}"
      port: "{{ env_var('POSTGRES_PORT', '5432') | int }}"
      dbname: "{{ env_var('POSTGRES_DB', 'continuo_dbt') }}"
      user: "{{ env_var('POSTGRES_USER', 'continuo_svc') }}"
      password: "{{ env_var('POSTGRES_PASSWORD', 'continuo') }}"
      schema: "{{ env_var('ES_SCHEMA') }}"
      threads: 1
""",
    # Integers, decimals, text, booleans, dates and timestamps, typed by dbt's guess.
    "seeds/mixed.csv": "id,ratio,label,flag,day,at\n"
                       "1,1.5,a,true,2024-01-31,2024-01-31 10:00:00\n"
                       "2,2.25,b,false,2024-02-01,2024-02-01 11:30:00\n",
    # Columns the seed declares.
    "seeds/declared.csv": "code,amount\nEUR,10.50\nUSD,3\n",
}

SEEDS = ("mixed", "declared")


@pytest.fixture
def project(tmp_path):
    """The fixture project in tmp_path/image/project, and a schema of its own
    for each load, dropped after."""
    assert PROGRAM and os.path.isfile(PROGRAM), "continuo-dbt is not on PATH and CONTINUO_DBT names no file"
    root = tmp_path / "image" / "project"
    for name, body in PROJECT.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(body)
    schemas = []

    def schema():
        s = "es_" + uuid.uuid4().hex[:10]
        schemas.append(s)
        return s

    env = dict(os.environ)
    env.pop("DBT_TARGET_PATH", None)
    yield {"root": root, "tmp": tmp_path, "env": env, "schema": schema}
    for s in schemas:
        _query(f'DROP SCHEMA IF EXISTS "{s}" CASCADE')


def _plain_seed(p, schema):
    r = subprocess.run(["dbt", "seed", "--profiles-dir", "."], cwd=str(p["root"]),
                       env=dict(p["env"], ES_SCHEMA=schema), capture_output=True, text=True)
    assert r.returncode == 0, f"dbt seed failed:\n{r.stdout}\n{r.stderr}"


def _through_continuo_dbt(p, schema, options, extra_env=None):
    """Runs `dbt seed` through continuo-dbt with options, as the team container
    does. Returns (exit status, termination message, output)."""
    work = p["tmp"] / ("work-" + schema)
    copy = work / str(p["root"]).lstrip(os.sep)
    termination = p["tmp"] / ("termination-" + schema)
    env = dict(p["env"], ES_SCHEMA=schema, DBT_TARGET_PATH=str(copy / "target"),
               CONTINUO_DBT_TERMINATION_LOG=str(termination), **(extra_env or {}))
    r = subprocess.run([PROGRAM, "--workdir=" + str(work), *options, "--", "dbt", "seed", "--profiles-dir", "."],
                       cwd=str(p["root"]), env=env, capture_output=True, text=True)
    msg = termination.read_text() if termination.exists() else ""
    return r.returncode, msg, r.stdout + r.stderr


@pytest.mark.integration
def test_the_empty_seed_load_gives_each_column_the_type_of_a_full_load_and_no_row(project):
    full, empty = project["schema"](), project["schema"]()
    _plain_seed(project, full)

    code, msg, out = _through_continuo_dbt(project, empty, ["--empty-seed=postgres"])

    assert code == 0, out + msg
    for seed in SEEDS:
        assert _column_types(empty, seed) == _column_types(full, seed), seed
        assert _column_types(full, seed), f"{seed} has columns"
        assert _rows(full, seed) == 2, seed
        assert _rows(empty, seed) == 0, seed
    assert ("ratio", "double precision") in _column_types(empty, "mixed"), "dbt guessed from the values, as in production"
    assert ("code", "character varying(3)") in _column_types(empty, "declared")


@pytest.mark.integration
def test_without_the_empty_seed_load_the_same_image_loads_every_row(project):
    schema = project["schema"]()

    code, msg, out = _through_continuo_dbt(project, schema, [], {"CONTINUO_SEED_LOAD_ROWS": "none"})

    assert code == 0, out + msg
    assert _rows(schema, "mixed") == 2, "a value the image sets never empties a load"


@pytest.mark.integration
def test_a_project_with_its_own_postgres_load_csv_rows_is_refused_before_dbt_runs(project):
    (project["root"] / "macros").mkdir()
    (project["root"] / "macros" / "fast_seed.sql").write_text(
        "{% macro postgres__load_csv_rows(model, agate_table) %}{{ return('') }}{% endmacro %}\n")
    schema = project["schema"]()

    code, msg, out = _through_continuo_dbt(project, schema, ["--empty-seed=postgres"])

    assert code == REFUSED_EXIT, out
    assert msg.startswith("seed_load_macro_conflict: the project already defines a macro named postgres__load_csv_rows"), msg
    assert _query("SELECT to_regclass(%s)::text", f'"{schema}"."mixed"') == [[None]], "dbt never ran"
