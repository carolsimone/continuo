"""Pins, against a REAL dbt-duckdb and a DuckLake whose catalog is in Postgres,
continuo-dbt's empty seed load: a release check's seed build creates the seed's
candidate table with the types a production load gives it, and no row.

execution-controller runs, in the team container of every seed build on a
DuckDB warehouse, `continuo-dbt --workdir=/work --empty-seed=duckdb -- <the
project's seed_build command>`: the program copies the project, adds its
duckdb__load_csv_rows macro, which inserts nothing in place of dbt-duckdb's own
load, and runs the command with CONTINUO_SEED_LOAD_ROWS=none. These tests run
the same command with the continuo-dbt the file CONTINUO_DBT names (the tests'
image copies it from continuo's continuo-dbt image) and compare each column's
type with a plain `dbt seed` of the same project.

Run from the repository root, with the duckdb-seed-load profile of its
docker-compose.yml, once continuo-dbt:latest is built:

  docker build -t continuo-dbt:latest -f execution-controller/Dockerfile.continuo-dbt .
  docker compose --profile duckdb-seed-load run --rm --build duckdb-seed-load-tests
"""
import os
import subprocess
import uuid

import duckdb
import pytest

PROGRAM = os.getenv("CONTINUO_DBT", "/usr/local/bin/continuo-dbt")
REFUSED_EXIT = 3
# The lake's data folder, one for every test: the catalog keeps the data path it
# was first attached with. Each test loads into schemas of its own.
DATA_PATH = "/tmp/ducklake-data/"


def _catalog():
    host = os.getenv("CATALOG_HOST", "localhost")
    return f"ducklake:postgres:dbname=ducklake host={host} user=postgres password=postgres"


PROJECT = {
    "dbt_project.yml": """name: dl_fixture
version: '1.0.0'
config-version: 2
profile: dl_fixture
seeds:
  dl_fixture:
    declared:
      +column_types:
        code: varchar(3)
        amount: decimal(10,2)
""",
    "profiles.yml": """dl_fixture:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: ":memory:"
      extensions: [ducklake, postgres]
      attach:
        - path: "{{ env_var('LAKE_CATALOG') }}"
          alias: lake
          options:
            data_path: "{{ env_var('LAKE_DATA_PATH') }}"
      database: lake
      schema: "{{ env_var('LAKE_SCHEMA') }}"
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
    """The fixture project in tmp_path/image/project; each load goes into a
    schema of its own."""
    assert os.path.isfile(PROGRAM), f"{PROGRAM} is missing: build the tests' image (tests/duckdb-seed-load/Dockerfile)"
    root = tmp_path / "image" / "project"
    for name, body in PROJECT.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(body)
    os.makedirs(DATA_PATH, exist_ok=True)
    env = dict(os.environ, LAKE_CATALOG=_catalog(), LAKE_DATA_PATH=DATA_PATH, DBT_SEND_ANONYMOUS_USAGE_STATS="false")
    env.pop("DBT_TARGET_PATH", None)
    return {"root": root, "tmp": tmp_path, "env": env}


def _lake(p):
    con = duckdb.connect()
    for extension in ("ducklake", "postgres"):
        con.execute(f"INSTALL {extension}; LOAD {extension}")
    con.execute(f"ATTACH '{_catalog()}' AS lake (DATA_PATH '{DATA_PATH}')")
    return con


def _column_types(p, schema, table):
    with _lake(p) as con:
        return con.execute(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_catalog = 'lake' AND table_schema = ? AND table_name = ? ORDER BY ordinal_position",
            [schema, table]).fetchall()


def _rows(p, schema, table):
    with _lake(p) as con:
        return con.execute(f'SELECT count(*) FROM lake."{schema}"."{table}"').fetchone()[0]


def _plain_seed(p, schema):
    r = subprocess.run(["dbt", "seed", "--profiles-dir", "."], cwd=str(p["root"]),
                       env=dict(p["env"], LAKE_SCHEMA=schema), capture_output=True, text=True)
    assert r.returncode == 0, f"dbt seed failed:\n{r.stdout}\n{r.stderr}"


def _through_continuo_dbt(p, schema, options, extra_env=None):
    """Runs `dbt seed` through continuo-dbt with options, as the team container
    does. Returns (exit status, termination message, output)."""
    work = p["tmp"] / ("work-" + schema)
    copy = work / str(p["root"]).lstrip(os.sep)
    termination = p["tmp"] / ("termination-" + schema)
    env = dict(p["env"], LAKE_SCHEMA=schema, DBT_TARGET_PATH=str(copy / "target"),
               CONTINUO_DBT_TERMINATION_LOG=str(termination), **(extra_env or {}))
    r = subprocess.run([PROGRAM, "--workdir=" + str(work), *options, "--", "dbt", "seed", "--profiles-dir", "."],
                       cwd=str(p["root"]), env=env, capture_output=True, text=True)
    msg = termination.read_text() if termination.exists() else ""
    return r.returncode, msg, r.stdout + r.stderr


def _schema():
    return "dl_" + uuid.uuid4().hex[:10]


def test_the_empty_seed_load_gives_each_column_the_type_of_a_full_load_and_no_row(project):
    full, empty = _schema(), _schema()
    _plain_seed(project, full)

    code, msg, out = _through_continuo_dbt(project, empty, ["--empty-seed=duckdb"])

    assert code == 0, out + msg
    for seed in SEEDS:
        assert _column_types(project, empty, seed) == _column_types(project, full, seed), seed
        assert _column_types(project, full, seed), f"{seed} has columns"
        assert _rows(project, full, seed) == 2, seed
        assert _rows(project, empty, seed) == 0, seed
    assert ("amount", "DECIMAL(10,2)") in _column_types(project, empty, "declared")


def test_without_the_empty_seed_load_the_same_image_loads_every_row(project):
    schema = _schema()

    code, msg, out = _through_continuo_dbt(project, schema, [], {"CONTINUO_SEED_LOAD_ROWS": "none"})

    assert code == 0, out + msg
    assert _rows(project, schema, "mixed") == 2, "a value the image sets never empties a load"


def test_a_project_with_its_own_duckdb_load_csv_rows_is_refused_before_dbt_runs(project):
    (project["root"] / "macros").mkdir()
    (project["root"] / "macros" / "fast_seed.sql").write_text(
        "{% macro duckdb__load_csv_rows(model, agate_table) %}{{ return('') }}{% endmacro %}\n")
    schema = _schema()

    code, msg, out = _through_continuo_dbt(project, schema, ["--empty-seed=duckdb"])

    assert code == REFUSED_EXIT, out
    assert msg.startswith("seed_load_macro_conflict: the project already defines a macro named duckdb__load_csv_rows"), msg
    with _lake(project) as con:
        assert con.execute("SELECT count(*) FROM information_schema.tables WHERE table_catalog = 'lake' AND table_schema = ?",
                           [schema]).fetchone()[0] == 0, "dbt never ran"
