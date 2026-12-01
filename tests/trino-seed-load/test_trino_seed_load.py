"""Pins, against a REAL Trino and dbt-trino, what execution-controller's seed
load macro does for every seed task on a Trino warehouse.

execution-controller embeds the macro, the full refresh macro and the step
script (execution-controller/adapters/k8s/seedload/, mounted read-only at
SEED_LOAD_DIR) and runs, in a writable copy of the project: `python seed_load.py
prepare`, the team's seed command, then `python seed_load.py verify` after a
load dbt finished or `python seed_load.py explain` after one it failed. These
tests run the same steps, with dbt-trino's own `dbt seed`.

Each test loads the fixture seed (relation <schema>.fx_rates_eur, an alias of
the seed fx_rates) into an Iceberg schema of its own, builds a dbt view on it,
and adds a view outside dbt, as a team or a BI tool would. Iceberg keeps a
table's snapshot history while the table lives, so a history that grows across
a load shows the load kept the table; Trino's query history shows that no
statement dropped it.

Run from the repository root, with the trino-seed-load profile of its
docker-compose.yml:

  docker compose --profile trino-seed-load run --rm seed-load-tests
"""
import json
import os
import shutil
import subprocess
import threading
import time
import uuid

import pytest
import trino

SEED_LOAD_DIR = os.getenv("SEED_LOAD_DIR", "/seed-load")
REFUSED_EXIT = 3
SEED = "fx_rates_eur"


def _connect(catalog="iceberg"):
    return trino.dbapi.connect(host=os.getenv("TRINO_HOST", "localhost"), port=int(os.getenv("TRINO_PORT", "8080")),
                               user="continuo-test", catalog=catalog)


def _query(sql, catalog="iceberg"):
    conn = _connect(catalog)
    try:
        cur = conn.cursor()
        cur.execute(sql)
        return cur.fetchall()
    finally:
        conn.close()


def _read(path):
    with open(os.path.join(SEED_LOAD_DIR, path), encoding="utf-8") as f:
        return f.read()


PROJECT = {
    "dbt_project.yml": """name: trino_fixture
version: '1.0.0'
config-version: 2
profile: trino_fixture
seeds:
  trino_fixture:
    fx_rates:
      +alias: fx_rates_eur
models:
  trino_fixture:
    +materialized: view
""",
    "profiles.yml": """trino_fixture:
  target: dev
  outputs:
    dev:
      type: trino
      method: none
      user: continuo-test
      host: "{{ env_var('TRINO_HOST', 'localhost') }}"
      port: "{{ env_var('TRINO_PORT', '8080') | int }}"
      catalog: "{{ env_var('FIXTURE_CATALOG', 'iceberg') }}"
      schema: "{{ env_var('FIXTURE_SCHEMA') }}"
      threads: 1
""",
    "seeds/fx_rates.csv": "id,currency,rate\n1,usd,1.10\n2,gbp,0.85\n",
    "models/fx_rates_view.sql": "select id, currency, rate from {{ ref('fx_rates') }}\n",
}


def _csv(rows):
    return "id,currency,rate\n" + "".join(f"{i},{c},{r}\n" for i, c, r in rows)


@pytest.fixture
def project(tmp_path):
    """The fixture project in tmp_path/image/project, in a schema of its own,
    its seed loaded once with the seed load macro, its dbt view built and a view
    outside dbt on the seed; the schema is dropped after."""
    for name in ("trino_seed_load.sql", "should_full_refresh.sql", "seed_load.py"):
        assert os.path.isfile(os.path.join(SEED_LOAD_DIR, name)), (
            f"{SEED_LOAD_DIR}/{name} is missing: mount execution-controller/adapters/k8s/seedload there")
    schema = "sl_" + uuid.uuid4().hex[:10]
    root = tmp_path / "image" / "project"
    for name, body in PROJECT.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(body)
    env = dict(os.environ, FIXTURE_SCHEMA=schema, DBT_SEND_ANONYMOUS_USAGE_STATS="false")
    p = {"root": root, "schema": schema, "env": env, "tmp": tmp_path}
    stopped, code, msg = _load(p)
    assert stopped is None, f"the first load stopped at {stopped} ({code}): {msg}"
    _dbt(p, root, "run")
    _query(f"CREATE VIEW iceberg.{schema}.outside_view AS SELECT id, currency FROM iceberg.{schema}.{SEED}")
    yield p
    _query(f"DROP SCHEMA IF EXISTS iceberg.{schema} CASCADE")


def _dbt(p, cwd, *args, env=None):
    r = subprocess.run(["dbt", *args, "--profiles-dir", "."], cwd=str(cwd), env=env or p["env"], capture_output=True, text=True)
    assert r.returncode == 0, f"dbt {' '.join(args)} failed:\n{r.stdout}\n{r.stderr}"


def _load(p, *dbt_args, csv=None, full_refresh_relation=None, seed_load=True, project=None, catalog=None):
    """Runs the steps of the team container of a seed task in a copy of the
    project, as the pod does: prepare, `dbt seed` with dbt_args, then verify
    after a load dbt finished or explain after one it failed. Returns (the step
    that stopped or None, its exit code, the termination message)."""
    work = p["tmp"] / "work" / "project"
    if work.exists():
        shutil.rmtree(work)
    shutil.copytree(project or p["root"], work)
    if csv is not None:
        (work / "seeds" / "fx_rates.csv").write_text(csv)
    termination = p["tmp"] / "termination-log"
    termination.unlink(missing_ok=True)
    env = dict(p["env"],
               DBT_TARGET_PATH=str(work / "target"),
               CONTINUO_SEED_LOAD_RUN_RESULTS=json.dumps([str(work / "target" / "run_results.json")]),
               CONTINUO_SEED_LOAD_TERMINATION_LOG=str(termination))
    if seed_load:
        env["CONTINUO_SEED_LOAD_MACRO"] = _read("trino_seed_load.sql")
    if full_refresh_relation:
        env["CONTINUO_FULL_REFRESH_RELATION"] = full_refresh_relation
        env["CONTINUO_FULL_REFRESH_MACRO"] = _read("should_full_refresh.sql")
    if catalog:
        env["FIXTURE_CATALOG"] = catalog
    script = _read("seed_load.py")

    def step(argv):
        r = subprocess.run(argv, cwd=str(work), env=env, capture_output=True, text=True)
        return r.returncode, r.stdout + r.stderr

    code, out = step(["python", "-c", script, "prepare"])
    if code != 0:
        return "prepare", code, termination.read_text() if termination.exists() else out
    code, out = step(["dbt", "seed", *dbt_args, "--profiles-dir", "."])
    if code != 0:
        explained, _ = step(["python", "-c", script, "explain"])
        msg = termination.read_text() if termination.exists() else ""
        return "load", explained if explained != 0 else code, msg or out
    code, out = step(["python", "-c", script, "verify"])
    if code != 0:
        return "verify", code, termination.read_text() if termination.exists() else out
    return None, 0, ""


def _snapshots(p):
    return _query(f'SELECT count(*) FROM iceberg.{p["schema"]}."{SEED}$snapshots"')[0][0]


def _types(p, table=SEED):
    rows = _query(f"SELECT column_name, data_type FROM iceberg.information_schema.columns "
                  f"WHERE table_schema = '{p['schema']}' AND table_name = '{table}' ORDER BY ordinal_position")
    return dict(rows)


def _rows(p, relation):
    return sorted(tuple(r) for r in _query(f"SELECT id, currency FROM iceberg.{p['schema']}.{relation}"))


def _drops_of_the_seed(p):
    """Every statement Trino ran that drops the seed's table (its staging table
    aside)."""
    rows = _query("SELECT query FROM system.runtime.queries WHERE lower(query) LIKE '%drop table%'", catalog="system")
    return [q for (q,) in rows if p["schema"] in q and SEED in q and SEED + "__continuo_load" not in q]


def _tables(p):
    return sorted(t for (t,) in _query(f"SHOW TABLES FROM iceberg.{p['schema']}"))


def test_a_normal_load_keeps_the_table_and_both_views_read_the_new_rows(project):
    before = _snapshots(project)
    types = _types(project)

    stopped, code, msg = _load(project, csv=_csv([(1, "usd", "1.20"), (2, "gbp", "0.80"), (3, "chf", "0.95")]))

    assert stopped is None, f"{stopped} ({code}): {msg}"
    assert _drops_of_the_seed(project) == []
    assert _snapshots(project) == before + 1, "the table's history goes on: the load replaced its rows, not the table"
    assert _types(project) == types, "a normal load keeps the column types"
    want = [(1, "usd"), (2, "gbp"), (3, "chf")]
    assert _rows(project, "fx_rates_view") == want
    assert _rows(project, "outside_view") == want, "a view outside continuo keeps working"
    assert SEED + "__continuo_load" not in _tables(project), "the staging table is dropped"


def test_a_normal_load_whose_values_no_longer_fit_fails_and_keeps_the_table(project):
    before = _snapshots(project)

    stopped, code, msg = _load(project, csv=_csv([("abc", "usd", "1.20"), (2, "gbp", "0.80")]))

    assert stopped == "load" and code not in (0, REFUSED_EXIT), (stopped, code, msg)
    assert "INVALID_CAST_ARGUMENT" in msg and "abc" in msg, "the value does not fit the integer column the table keeps"
    assert _snapshots(project) == before
    assert _rows(project, "fx_rates_view") == [(1, "usd"), (2, "gbp")], "the old rows stay"
    assert _rows(project, "outside_view") == [(1, "usd"), (2, "gbp")]
    assert _drops_of_the_seed(project) == []


def test_a_normal_load_keeps_the_csv_text_of_true_and_false_in_a_varchar_column(project):
    # dbt reads a column of only true and false as booleans; the varchar
    # column the table keeps holds the CSV's text, not Python's True and False.
    assert _types(project)["currency"] == "varchar"

    stopped, code, msg = _load(project, csv=_csv([(1, "true", "1.20"), (2, "false", "0.80")]))

    assert stopped is None, f"{stopped} ({code}): {msg}"
    assert _rows(project, SEED) == [(1, "true"), (2, "false")]


def test_a_full_refresh_recreates_the_table_with_the_new_types_without_dropping_it(project):
    before = _snapshots(project)
    assert _types(project)["id"] == "integer"

    stopped, code, msg = _load(project, "--full-refresh", csv=_csv([("A1", "usd", "1.20"), ("B2", "gbp", "0.80")]))

    assert stopped is None, f"{stopped} ({code}): {msg}"
    assert _types(project)["id"] == "varchar", "a full refresh takes the types dbt infers"
    assert _snapshots(project) == before + 1, "the table's history goes on"
    assert _drops_of_the_seed(project) == []


def test_a_column_change_is_a_full_refresh_and_leaves_the_outside_view_stale(project):
    before = _snapshots(project)

    # The plain seed command, as run-controller dispatches a column change on Trino.
    stopped, code, msg = _load(project, csv="code,currency,rate\nA1,usd,1.20\n")

    assert stopped is None, f"{stopped} ({code}): {msg}"
    assert _types(project) == {"code": "varchar", "currency": "varchar", "rate": "double"}, "the CSV's columns, with dbt's types"
    assert _snapshots(project) == before + 1, "the table's history goes on"
    assert _drops_of_the_seed(project) == []
    with pytest.raises(trino.exceptions.TrinoUserError):
        _rows(project, "outside_view")


def test_a_load_without_a_column_removes_it_from_the_table(project):
    stopped, code, msg = _load(project, csv="id,currency\n1,usd\n2,gbp\n3,chf\n")

    assert stopped is None, f"{stopped} ({code}): {msg}"
    assert list(_types(project)) == ["id", "currency"]
    assert _rows(project, "outside_view") == [(1, "usd"), (2, "gbp"), (3, "chf")], "the view reads no removed column"


def test_a_column_change_of_a_false_full_refresh_seed_fails_and_keeps_the_table(project):
    (project["root"] / "dbt_project.yml").write_text(PROJECT["dbt_project.yml"].replace(
        "      +alias: fx_rates_eur\n", "      +alias: fx_rates_eur\n      +full_refresh: false\n"))
    before = _snapshots(project)

    stopped, code, msg = _load(project, csv="code,currency,rate\nA1,usd,1.20\n")

    assert (stopped, code) == ("load", REFUSED_EXIT), msg
    assert msg.startswith("seed_load_refused: the CSV of "), msg
    assert "the seed sets +full_refresh: false, which keeps the table, so a load cannot change its columns" in msg
    assert _snapshots(project) == before
    assert _rows(project, "outside_view") == [(1, "usd"), (2, "gbp")]


def test_a_reader_never_finds_the_table_missing_or_empty_during_a_load(project):
    def rows(n):
        return [(i, "c" + str(i), "0.5") for i in range(1, n + 1)]

    # 2,500 rows take three of dbt-trino's 1,000-row batches into the staging table.
    stopped, code, msg = _load(project, csv=_csv(rows(2500)))
    assert stopped is None, f"{stopped} ({code}): {msg}"

    seen, errors, stop = [], [], threading.Event()

    def read():
        conn = _connect()
        cur = conn.cursor()
        while not stop.is_set():
            try:
                cur.execute(f"SELECT count(*) FROM iceberg.{project['schema']}.outside_view")
                seen.append(cur.fetchall()[0][0])
            except Exception as e:  # noqa: BLE001 - every failed read is a finding
                errors.append(repr(e))
            time.sleep(0.05)
        conn.close()

    reader = threading.Thread(target=read)
    reader.start()
    try:
        loads = [_load(project, csv=_csv(rows(3000))), _load(project, "--full-refresh", csv=_csv(rows(3500)))]
    finally:
        stop.set()
        reader.join()

    assert [s for s, _, _ in loads] == [None, None], loads
    assert errors == []
    assert len(seen) > 10, "the reader read while the loads ran"
    assert set(seen) <= {2500, 3000, 3500}, sorted(set(seen))
    assert seen[-1] == 3500


def test_a_connector_that_cannot_replace_a_table_fails_with_its_reason(project):
    memory_schema = project["schema"]

    try:
        stopped, code, msg = _load(project, catalog="memory")

        assert (stopped, code) == ("load", REFUSED_EXIT), msg
        assert msg.startswith(f"seed_table_replace_unsupported: the catalog of {memory_schema}.{SEED} cannot replace a table"), msg
        assert _query(f"SHOW TABLES FROM memory.{memory_schema}", catalog="memory") == [], "nothing was created or dropped"
    finally:
        _query(f"DROP SCHEMA IF EXISTS memory.{memory_schema}", catalog="memory")


def test_a_project_with_its_own_trino_seed_materialization_stops_before_dbt(project):
    before = _snapshots(project)
    (project["root"] / "macros").mkdir(exist_ok=True)
    (project["root"] / "macros" / "seeds.sql").write_text(
        "{% materialization seed, adapter='trino' %}{{ return({'relations': []}) }}{% endmaterialization %}\n")

    stopped, code, msg = _load(project)

    assert (stopped, code) == ("prepare", REFUSED_EXIT), msg
    assert msg.startswith("seed_load_macro_conflict: the project already defines a seed materialization for the trino adapter"
                          " (macros/seeds.sql)"), msg
    assert _snapshots(project) == before


def test_an_override_of_a_false_full_refresh_setting_recreates_the_table_on_trino(project):
    (project["root"] / "dbt_project.yml").write_text(PROJECT["dbt_project.yml"].replace(
        "      +alias: fx_rates_eur\n", "      +alias: fx_rates_eur\n      +full_refresh: false\n"))
    before = _snapshots(project)
    new_types = _csv([("A1", "usd", "1.20"), ("B2", "gbp", "0.80")])

    stopped, code, msg = _load(project, "--full-refresh", csv=new_types)
    assert stopped == "load", "+full_refresh: false wins over --full-refresh, so the load keeps the integer id"
    assert _types(project)["id"] == "integer"

    stopped, code, msg = _load(project, csv=new_types, full_refresh_relation=f"{project['schema']}.{SEED}")

    assert stopped is None, f"{stopped} ({code}): {msg}"
    assert _types(project)["id"] == "varchar", "the full refresh macro made the load a full refresh"
    assert _snapshots(project) == before + 1, "the table's history goes on"
    assert _drops_of_the_seed(project) == []


def test_a_value_longer_than_its_bounded_varchar_fails_the_load_and_keeps_the_table(project):
    # Spelled in capitals, as column_types may spell it.
    (project["root"] / "dbt_project.yml").write_text(PROJECT["dbt_project.yml"].replace(
        "      +alias: fx_rates_eur\n", "      +alias: fx_rates_eur\n      +column_types:\n        currency: VARCHAR(2)\n"))
    before = _snapshots(project)

    stopped, code, msg = _load(project, "--full-refresh", csv=_csv([(1, "usd", "1.20")]))

    assert (stopped, code) == ("load", REFUSED_EXIT), msg
    assert msg.startswith("seed_load_refused: "), msg
    assert "is longer than 2 characters, the length of its varchar(2) column" in msg, "the value is not cut to fit"
    assert _snapshots(project) == before
    assert _rows(project, "outside_view") == [(1, "usd"), (2, "gbp")]


def test_a_table_with_the_staging_name_that_continuo_did_not_create_stops_the_load(project):
    schema = project["schema"]
    _query(f"CREATE TABLE iceberg.{schema}.{SEED}__continuo_load AS SELECT 'theirs' AS owner")
    before = _snapshots(project)

    stopped, code, msg = _load(project, csv=_csv([(1, "usd", "1.20"), (2, "gbp", "0.80"), (3, "chf", "0.95")]))

    assert (stopped, code) == ("load", REFUSED_EXIT), msg
    assert msg.startswith("seed_load_refused: "), msg
    assert "already exists and is not a staging table continuo created" in msg
    assert _query(f"SELECT owner FROM iceberg.{schema}.{SEED}__continuo_load") == [["theirs"]], "the other table is untouched"
    assert _snapshots(project) == before


def test_a_load_replaces_the_staging_table_an_earlier_load_left(project):
    failed, _, _ = _load(project, csv=_csv([("abc", "usd", "1.20")]))
    assert failed == "load"
    assert SEED + "__continuo_load" in _tables(project), "the failed load left its staging table"

    stopped, code, msg = _load(project, csv=_csv([(1, "usd", "1.20"), (2, "gbp", "0.80"), (3, "chf", "0.95")]))

    assert stopped is None, f"{stopped} ({code}): {msg}"
    assert SEED + "__continuo_load" not in _tables(project)


def test_a_normal_load_takes_a_whole_number_written_with_a_decimal_point_into_an_integer_column(project):
    assert _types(project)["id"] == "integer"

    stopped, code, msg = _load(project, csv=_csv([("1.0", "usd", "1.20"), ("2.0", "gbp", "0.80")]))

    assert stopped is None, f"{stopped} ({code}): {msg}"
    assert _types(project)["id"] == "integer", "the table keeps its type"
    assert _rows(project, SEED) == [(1, "usd"), (2, "gbp")]


def test_a_load_gives_the_table_the_seeds_properties(project):
    (project["root"] / "dbt_project.yml").write_text(PROJECT["dbt_project.yml"].replace(
        "      +alias: fx_rates_eur\n", "      +alias: fx_rates_eur\n      +properties:\n        format: \"'ORC'\"\n"))

    stopped, code, msg = _load(project, csv=_csv([(1, "usd", "1.20"), (2, "gbp", "0.80")]))

    assert stopped is None, f"{stopped} ({code}): {msg}"
    assert _query(f"SELECT value FROM iceberg.{project['schema']}.\"{SEED}$properties\" WHERE key = 'write.format.default'") == [["ORC"]]
