"""Pins, against a REAL dbt and Postgres, what continuo-dbt's full refresh does
for a seed whose +full_refresh: false keeps its table on every other load.

execution-controller runs, in the team container, `/continuo-bin/continuo-dbt
--workdir /work --full-refresh <schema>.<table> -- <the team's plain seed
command>`, the program a setup init container copies from continuo's
continuo-dbt image: it copies the project, adds its full refresh macro to the
copy, runs the seed command there and checks that dbt created the table. These
tests run the same command with the continuo-dbt on PATH (the
dbt-compile-and-load image copies it from the continuo-dbt image), or the file
CONTINUO_DBT names.

The fixture seed declares an alias, so its relation (<schema>.fx_rates_eur) is not
its dbt name (fx_rates): the macro must match the relation, the name the dispatch
carries, not dbt's unique_id.

Run inside the dbt-compile-and-load image, with Postgres reachable:

  docker exec dbt-compile-and-load uv run --with pytest pytest tests/test_full_refresh_macro.py -v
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
        print(json.dumps(cur.fetchone()[0] if cur.description else None))
finally:
    conn.close()
"""


def _query(sql, *args):
    r = subprocess.run([_dbt_python(), "-c", _QUERY, json.dumps(_pg_params()), sql, json.dumps(list(args))],
                       capture_output=True, text=True)
    assert r.returncode == 0, f"query failed: {r.stderr}"
    return json.loads(r.stdout)


def _oid(relation):
    return _query("SELECT to_regclass(%s)::oid", relation)


PROJECT = {
    "dbt_project.yml": """name: fr_fixture
version: '1.0.0'
config-version: 2
profile: fr_fixture
macro-paths: ["custom_macros", "macros"]
seeds:
  fr_fixture:
    +full_refresh: false
    fx_rates:
      +alias: fx_rates_eur
      +column_types:
        id: integer
models:
  fr_fixture:
    +materialized: view
""",
    "profiles.yml": """fr_fixture:
  target: dev
  outputs:
    dev:
      type: postgres
      host: "{{ env_var('POSTGRES_HOST', 'postgres') }}"
      port: "{{ env_var('POSTGRES_PORT', '5432') | int }}"
      dbname: "{{ env_var('POSTGRES_DB', 'continuo_dbt') }}"
      user: "{{ env_var('POSTGRES_USER', 'continuo_svc') }}"
      password: "{{ env_var('POSTGRES_PASSWORD', 'continuo') }}"
      schema: "{{ env_var('FR_SCHEMA') }}"
      threads: 1
""",
    "seeds/fx_rates.csv": "id\n1\n2\n",
    "models/fx_rates_view.sql": "select id from {{ ref('fx_rates') }}\n",
}


@pytest.fixture
def project(tmp_path):
    """The fixture project in tmp_path/image/project, loaded once with a plain
    dbt seed and its view built, in a schema of its own that is dropped after."""
    assert PROGRAM and os.path.isfile(PROGRAM), "continuo-dbt is not on PATH and CONTINUO_DBT names no file"
    schema = "fr_" + uuid.uuid4().hex[:10]
    root = tmp_path / "image" / "project"
    for name, body in PROJECT.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(body)
    env = dict(os.environ, FR_SCHEMA=schema)
    # The image points DBT_TARGET_PATH elsewhere; dbt here writes target/ in the
    # project.
    env.pop("DBT_TARGET_PATH", None)
    p = {"root": root, "schema": schema, "env": env, "tmp": tmp_path}
    _dbt(p, root, "seed")
    _dbt(p, root, "run")
    yield p
    _query(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


def _dbt(p, cwd, *args, check=True):
    r = subprocess.run(["dbt", *args, "--profiles-dir", "."], cwd=str(cwd), env=p["env"], capture_output=True, text=True)
    if check:
        assert r.returncode == 0, f"dbt {' '.join(args)} failed:\n{r.stdout}\n{r.stderr}"
    return r


def _overridden_load(p, relation):
    """Runs continuo-dbt's full refresh of relation around the plain dbt seed, as
    the team container does. Returns (exit status, termination message, the
    copy of the project dbt loaded, continuo-dbt's and dbt's output)."""
    work = p["tmp"] / "work"
    if work.exists():
        shutil.rmtree(work)
    copy = work / str(p["root"]).lstrip(os.sep)
    termination = p["tmp"] / "termination-log"
    termination.unlink(missing_ok=True)
    env = dict(p["env"], DBT_TARGET_PATH=str(copy / "target"), CONTINUO_DBT_TERMINATION_LOG=str(termination))
    r = subprocess.run([PROGRAM, "--workdir=" + str(work), "--full-refresh=" + relation, "--",
                        "dbt", "seed", "--profiles-dir", "."],
                       cwd=str(p["root"]), env=env, capture_output=True, text=True)
    msg = termination.read_text() if termination.exists() else ""
    return r.returncode, msg, copy, r.stdout + r.stderr


@pytest.mark.integration
def test_the_macro_drops_and_creates_the_table_of_the_named_seed(project):
    relation = f"{project['schema']}.fx_rates_eur"
    before = _oid(relation)
    assert before is not None
    assert _oid(f"{project['schema']}.fx_rates_view") is not None

    code, msg, copy, out = _overridden_load(project, relation)

    assert code == 0, out + msg
    assert (copy / "custom_macros" / "continuo_full_refresh.sql").is_file(), "written into the first macro path"
    assert not (project["root"] / "custom_macros").exists(), "the project the image holds is never changed"
    assert _oid(relation) != before, "dbt dropped the table and created a new one"
    assert _oid(f"{project['schema']}.fx_rates_view") is None, "the cascade dropped the view, which continuo rebuilds"


@pytest.mark.integration
def test_a_plain_seed_of_a_false_seed_keeps_the_table(project):
    relation = f"{project['schema']}.fx_rates_eur"
    before = _oid(relation)

    _dbt(project, project["root"], "seed", "--full-refresh")

    assert _oid(relation) == before, "+full_refresh: false wins over --full-refresh, so the table is kept"


@pytest.mark.integration
def test_the_macro_keeps_the_table_of_another_seed_and_the_check_refuses(project):
    relation = f"{project['schema']}.fx_rates_eur"
    before = _oid(relation)

    code, msg, _, out = _overridden_load(project, f"{project['schema']}.fx_rates")

    assert code == REFUSED_EXIT, out
    assert msg.startswith("seed_full_refresh_kept_table: dbt's run results hold no result for the seed"), msg
    assert _oid(relation) == before
    assert _oid(f"{project['schema']}.fx_rates_view") is not None


@pytest.mark.integration
def test_a_load_that_fails_after_the_drop_keeps_the_old_table_and_its_view(project):
    relation = f"{project['schema']}.fx_rates_eur"
    before = _oid(relation)

    (project["root"] / "seeds" / "fx_rates.csv").write_text("id\n1\nnot-a-number\n")

    code, msg, _, out = _overridden_load(project, relation)

    assert code not in (0, REFUSED_EXIT), out
    assert msg == "", "a failed load names no reason, so the task is retried like any failed load"
    assert _oid(relation) == before, "dbt rolled the drop back"
    assert _oid(f"{project['schema']}.fx_rates_view") is not None


@pytest.mark.integration
def test_a_project_with_its_own_should_full_refresh_stops_before_dbt(project):
    relation = f"{project['schema']}.fx_rates_eur"
    before = _oid(relation)
    (project["root"] / "macros").mkdir(exist_ok=True)
    (project["root"] / "macros" / "mine.sql").write_text(
        "{% macro should_full_refresh() %}{{ return(false) }}{% endmacro %}\n")

    code, msg, _, out = _overridden_load(project, relation)

    assert code == REFUSED_EXIT, out
    assert msg.startswith("seed_full_refresh_macro_conflict: the project already defines a macro named should_full_refresh (macros/mine.sql)"), msg
    assert _oid(relation) == before
