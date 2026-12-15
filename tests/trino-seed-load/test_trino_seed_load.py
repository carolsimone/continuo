"""Pins, against a REAL Trino and dbt-trino, what continuo-dbt's seed load
macro does for every seed task on a Trino warehouse.

execution-controller runs, in the team container of every seed task on Trino,
`continuo-dbt --workdir=/work --seed-load=trino [--full-refresh=<relation>]
-- <the team's seed command>`: the program copies the project, adds the seed
load macro (and, for an operator's full refresh of a +full_refresh: false
seed, the full refresh macro) to the copy, runs the seed command there and
checks dbt's run results. These tests run the same command with the
continuo-dbt the file CONTINUO_DBT names (the tests' image copies it from
continuo's continuo-dbt image) and dbt-trino's own `dbt seed`.

Each test loads the fixture seed (relation <schema>.fx_rates_eur, an alias of
the seed fx_rates) into an Iceberg schema of its own, builds a dbt view on it,
and adds a view outside dbt, as a team or a BI tool would. Iceberg keeps a
table's snapshot history while the table lives, so a history that grows across
a load shows the load kept the table; Trino's query history shows that no
statement dropped it.

Run from the repository root, with the trino-seed-load profile of its
docker-compose.yml, once continuo-dbt:latest is built:

  docker build -t continuo-dbt:latest -f execution-controller/Dockerfile.continuo-dbt .
  docker compose --profile trino-seed-load run --rm --build seed-load-tests
"""
import os
import shutil
import subprocess
import threading
import time
import uuid

import pytest
import trino

PROGRAM = os.getenv("CONTINUO_DBT", "/usr/local/bin/continuo-dbt")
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
    assert os.path.isfile(PROGRAM), f"{PROGRAM} is missing: build the tests' image (tests/trino-seed-load/Dockerfile)"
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


def _load(p, *dbt_args, csv=None, full_refresh_relation=None, catalog=None, empty_seed=False, extra_env=None):
    """Runs the team container's command of a seed task, as the pod does:
    continuo-dbt with the seed load macro (and the full refresh macro for
    full_refresh_relation) around `dbt seed` with dbt_args, in an image's
    project that holds the fixture project and csv; with empty_seed, continuo-dbt
    with the empty seed load of a release check's seed build instead, and
    extra_env on top of the pod's environment. Returns (where it stopped:
    None when it succeeded, "before dbt" when dbt wrote no run results, "load"
    otherwise; its exit status; the termination message, else its output)."""
    image = p["tmp"] / "image-load" / "project"
    work = p["tmp"] / "work"
    for d in (image.parent, work):
        if d.exists():
            shutil.rmtree(d)
    shutil.copytree(p["root"], image)
    # Run results a dbt command left in the project, such as the fixture's
    # dbt run, would read as this load's: only dbt's own run of this load
    # writes them.
    (image / "target" / "run_results.json").unlink(missing_ok=True)
    if csv is not None:
        (image / "seeds" / "fx_rates.csv").write_text(csv)
    termination = p["tmp"] / "termination-log"
    termination.unlink(missing_ok=True)
    target = work / str(image).lstrip(os.sep) / "target"
    env = dict(p["env"], DBT_TARGET_PATH=str(target), CONTINUO_DBT_TERMINATION_LOG=str(termination))
    if catalog:
        env["FIXTURE_CATALOG"] = catalog
    env.update(extra_env or {})
    argv = [PROGRAM, "--workdir=" + str(work), "--empty-seed=trino" if empty_seed else "--seed-load=trino"]
    if full_refresh_relation:
        argv.append("--full-refresh=" + full_refresh_relation)
    argv += ["--", "dbt", "seed", *dbt_args, "--profiles-dir", "."]
    r = subprocess.run(argv, cwd=str(image), env=env, capture_output=True, text=True)
    if r.returncode == 0:
        return None, 0, ""
    stopped = "load" if (target / "run_results.json").exists() else "before dbt"
    msg = termination.read_text() if termination.exists() else r.stdout + r.stderr
    return stopped, r.returncode, msg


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
    assert types["rate"] == "double"

    # Whole rates, which dbt alone would type integer: only a load that keeps
    # the table's types leaves rate a double.
    stopped, code, msg = _load(project, csv=_csv([(1, "usd", "1"), (2, "gbp", "2"), (3, "chf", "3")]))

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


def test_a_column_change_in_a_full_refresh_recreates_the_table_and_leaves_the_outside_view_stale(project):
    before = _snapshots(project)

    # run-controller plans a column change as a full refresh, which runs the
    # project's seed_full_refresh command.
    stopped, code, msg = _load(project, "--full-refresh", csv="code,currency,rate\nA1,usd,1.20\n")

    assert stopped is None, f"{stopped} ({code}): {msg}"
    assert _types(project) == {"code": "varchar", "currency": "varchar", "rate": "double"}, "the CSV's columns, with dbt's types"
    assert _snapshots(project) == before + 1, "the table's history goes on"
    assert _drops_of_the_seed(project) == []
    with pytest.raises(trino.exceptions.TrinoUserError):
        _rows(project, "outside_view")


def test_a_load_that_is_not_a_full_refresh_never_changes_the_columns(project):
    # A plain load keeps the table and its columns: a CSV whose columns are not
    # the table's (one the planner took for a change of rows) stops the load
    # before it changes anything, so no view breaks without a dependents
    # check and a rebuild.
    before = _snapshots(project)

    for csv in ("code,currency,rate\nA1,usd,1.20\n", "id,currency\n1,usd\n2,gbp\n3,chf\n"):
        stopped, code, msg = _load(project, csv=csv)

        assert (stopped, code) == ("load", REFUSED_EXIT), msg
        assert msg.startswith("seed_load_refused: the CSV of "), msg
        assert "a load that is not a full refresh keeps the table's columns, so run a full refresh of the seed" in msg
    assert _snapshots(project) == before, "the table is as it was"
    assert list(_types(project)) == ["id", "currency", "rate"]
    assert _rows(project, "outside_view") == [(1, "usd"), (2, "gbp")]


def test_a_true_full_refresh_seed_takes_a_column_change_on_its_plain_load(project):
    # +full_refresh: true makes every load a full refresh, so the plain seed
    # command run-controller dispatches for it gives the table the new columns.
    (project["root"] / "dbt_project.yml").write_text(PROJECT["dbt_project.yml"].replace(
        "      +alias: fx_rates_eur\n", "      +alias: fx_rates_eur\n      +full_refresh: true\n"))
    before = _snapshots(project)

    stopped, code, msg = _load(project, csv="code,currency,rate\nA1,usd,1.20\n")

    assert stopped is None, f"{stopped} ({code}): {msg}"
    assert _types(project) == {"code": "varchar", "currency": "varchar", "rate": "double"}, "the CSV's columns, with dbt's types"
    assert _snapshots(project) == before + 1, "the table's history goes on"
    assert _drops_of_the_seed(project) == []


def test_a_full_refresh_without_a_column_removes_it_from_the_table(project):
    stopped, code, msg = _load(project, "--full-refresh", csv="id,currency\n1,usd\n2,gbp\n3,chf\n")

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

        # A seed table that already exists there, as after an upgrade, keeps its rows.
        _query(f"CREATE TABLE memory.{memory_schema}.{SEED} AS SELECT * FROM (VALUES (1, 'usd', 1.1e0)) AS t(id, currency, rate)",
               catalog="memory")
        stopped, code, msg = _load(project, catalog="memory")

        assert (stopped, code) == ("load", REFUSED_EXIT), msg
        assert msg.startswith(f"seed_table_replace_unsupported: the catalog of {memory_schema}.{SEED} cannot replace a table"), msg
        assert _query(f"SELECT id, currency FROM memory.{memory_schema}.{SEED}", catalog="memory") == [[1, "usd"]]
    finally:
        _query(f"DROP TABLE IF EXISTS memory.{memory_schema}.{SEED}", catalog="memory")
        _query(f"DROP SCHEMA IF EXISTS memory.{memory_schema}", catalog="memory")


def test_a_project_with_its_own_trino_seed_materialization_stops_before_dbt(project):
    before = _snapshots(project)
    (project["root"] / "macros").mkdir(exist_ok=True)
    (project["root"] / "macros" / "seeds.sql").write_text(
        "{% materialization seed, adapter='trino' %}{{ return({'relations': []}) }}{% endmaterialization %}\n")

    stopped, code, msg = _load(project)

    assert (stopped, code) == ("before dbt", REFUSED_EXIT), msg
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


def test_a_seed_whose_alias_holds_an_apostrophe_loads_and_reloads(project):
    # Trino quotes the alias as an identifier, and continuo's metadata queries
    # name it inside string literals, so the apostrophe must be escaped there.
    (project["root"] / "dbt_project.yml").write_text(PROJECT["dbt_project.yml"].replace(
        "      +alias: fx_rates_eur\n", "      +alias: \"fx'rates\"\n"))
    table = f"iceberg.{project['schema']}.\"fx'rates\""

    for rows in ([(1, "usd", "1.20")], [(1, "usd", "1.20"), (2, "gbp", "0.80")]):
        stopped, code, msg = _load(project, csv=_csv(rows))
        assert stopped is None, f"{stopped} ({code}): {msg}"

    assert sorted(tuple(r) for r in _query(f"SELECT id, currency FROM {table}")) == [(1, "usd"), (2, "gbp")]
    assert _query(f"SELECT data_type FROM iceberg.information_schema.columns WHERE table_schema = '{project['schema']}'"
                  f" AND table_name = 'fx''rates' AND column_name = 'id'") == [["integer"]], "the reload kept the types"


# The seeds a release check's seed build is compared on, beside fx_rates: one
# whose integers, decimals, text, booleans, dates and timestamps dbt types by
# its guess, and one whose columns the seed declares.
TYPED_SEEDS = {
    "seeds/mixed.csv": "id,ratio,label,flag,day,at\n"
                       "1,1.5,a,true,2024-01-31,2024-01-31 10:00:00\n"
                       "2,2.25,b,false,2024-02-01,2024-02-01 11:30:00\n",
    "seeds/declared.csv": "code,amount\nEUR,10.50\nUSD,3\n",
}
DECLARED_TYPES = """    declared:
      +column_types:
        code: varchar(3)
        amount: decimal(10,2)
"""


def _with_typed_seeds(p):
    """Adds TYPED_SEEDS to the fixture project, the declared seed's column
    types in its dbt_project.yml."""
    for name, body in TYPED_SEEDS.items():
        (p["root"] / name).write_text(body)
    project_yml = p["root"] / "dbt_project.yml"
    project_yml.write_text(project_yml.read_text().replace("      +alias: fx_rates_eur\n",
                                                           "      +alias: fx_rates_eur\n" + DECLARED_TYPES))


def _in_schema(p, schema):
    return dict(p, schema=schema, env=dict(p["env"], FIXTURE_SCHEMA=schema))


def _count(p, table):
    return _query(f"SELECT count(*) FROM iceberg.{p['schema']}.{table}")[0][0]


def test_the_empty_seed_load_creates_the_table_with_the_types_of_a_full_load_and_no_row(project):
    # A release check's seed build: the seed load macro in its no-rows mode, in
    # a schema of its own, beside a full load of the same seeds in another.
    _with_typed_seeds(project)
    full = _in_schema(project, "sl_" + uuid.uuid4().hex[:10])
    empty = _in_schema(project, "sl_" + uuid.uuid4().hex[:10])
    tables = (SEED, "mixed", "declared")
    try:
        stopped, code, msg = _load(full)
        assert stopped is None, f"the full load stopped at {stopped} ({code}): {msg}"
        stopped, code, msg = _load(empty, empty_seed=True)
        assert stopped is None, f"stopped at {stopped} ({code}): {msg}"

        for table in tables:
            assert _types(full, table), f"{table} has columns"
            assert _types(empty, table) == _types(full, table), table
            assert _count(full, table) == 2, table
            assert _count(empty, table) == 0, table
        # Iceberg keeps no length of a string, so the declared varchar(3) is a
        # varchar in both tables, and a seed's check takes the length from the
        # seed's declared type.
        assert _types(empty, "declared") == {"code": "varchar", "amount": "decimal(10,2)"}
        assert _tables(empty) == sorted(tables), "no staging table is left"
    finally:
        for schema in (full["schema"], empty["schema"]):
            _query(f"DROP SCHEMA IF EXISTS iceberg.{schema} CASCADE")


def test_without_the_empty_seed_load_a_load_takes_every_row_whatever_the_image_sets(project):
    stopped, code, msg = _load(project, csv=_csv([(1, "usd", 1.2), (2, "gbp", 0.9), (3, "chf", 1.0)]),
                               extra_env={"CONTINUO_SEED_LOAD_ROWS": "none"})

    assert stopped is None, f"stopped at {stopped} ({code}): {msg}"
    assert _rows(project, SEED) == [(1, "usd"), (2, "gbp"), (3, "chf")]

