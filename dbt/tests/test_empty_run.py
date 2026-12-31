"""Pins, against a REAL dbt and Postgres, continuo-dbt's empty run: a release
check has the team's own dbt build a changed model or snapshot, so its table is
the one a production run gives, with no row, and the check changes nothing but
its own tables.

execution-controller runs, in the team container of such a node,
`/continuo-bin/continuo-dbt --workdir /work --empty-run=<file> --node=<unique_id>
--node-file=<path> -- <the project's run or snapshot command>` with
DBT_TARGET_SCHEMA=<the candidate schema>. The file holds the node's compiled SQL
inside a select that returns no row, as the step before it wrote it. These tests
run the same command with the continuo-dbt on PATH (the dbt-compile-and-load
image copies it from the continuo-dbt image), or the file CONTINUO_DBT names.

Run inside the dbt-compile-and-load image, with Postgres reachable:

  docker exec dbt-compile-and-load uv run --with pytest pytest tests/test_empty_run.py -v
"""
import json
import os
import re
import shutil
import subprocess
import uuid

import pytest

from tests.postgres import dbt_python, profile, query

PROGRAM = os.environ.get("CONTINUO_DBT") or shutil.which("continuo-dbt")
REFUSED_EXIT = 3

# Writes into <production schema>.trace, which so tells every hook and query of
# the project that ran.
TRACE = "insert into {{ var('prod') }}.trace values ('%s')"

PROJECT = {
    "dbt_project.yml": f"""name: finance
version: '1.0.0'
config-version: 2
profile: finance
on-run-start: ["{TRACE % 'project on-run-start'}"]
on-run-end:
  - "{TRACE % 'project on-run-end'}"
models:
  finance:
    +materialized: view
    +pre-hook: "{TRACE % 'pre-hook'}"
    +post-hook: "{TRACE % 'post-hook'}"
    +grants:
      select: ['public']
snapshots:
  finance:
    +post-hook: "{TRACE % 'snapshot post-hook'}"
""",
    "profiles.yml": profile("finance", "{{ env_var('DBT_TARGET_SCHEMA', var('prod')) }}"),
    "macros/team.sql": """{% macro team_kind() %}{{ return('table') }}{% endmacro %}
{% macro generate_schema_name(custom, node) %}{{ return(target.schema) }}{% endmacro %}
{% macro traced(what) %}insert into {{ var('prod') }}.trace values ('{{ what }}'){% endmacro %}
""",
    # A setting from a macro (the kind of table), a contract, a query dbt runs
    # while it compiles, and text that holds Jinja's own marks.
    "models/payments.sql": "{{ config(materialized=team_kind()) }}{% if execute %}{% do run_query(traced('query while compiling')) %}{% endif %}"
                           "select cast(1 as bigint) as id, 'EUR' as code, cast(9.5 as numeric) as amount,"
                           " '{{ \"{{ x }} {% y %}\" }}' as marks",
    "models/payments.yml": """models:
  - name: payments
    config: {contract: {enforced: true}}
    columns:
      - {name: id, data_type: bigint, constraints: [{type: not_null}]}
      - {name: code, data_type: varchar(10)}
      - {name: amount, data_type: "numeric(12,2)"}
      - {name: marks, data_type: text}
""",
    "snapshots/payments_snap.sql": "{% snapshot payments_snap %}{{ config(target_schema=var('prod'), unique_key='id',"
                                   " strategy='check', check_cols='all') }}select id, code from {{ ref('payments') }}{% endsnapshot %}",
    # `dbt deps` links a package of the project's own folder into dbt_packages.
    "packages.yml": "packages:\n  - local: packages/audit\n",
    "packages/audit/dbt_project.yml": f"""name: audit
version: '1.0.0'
config-version: 2
on-run-start: "{TRACE % 'package on-run-start'}"
on-run-end: ["{TRACE % 'package on-run-end'}"]
""",
    "packages/audit/models/audit_log.sql": "select 1 as id",
}

# Puts each node named moved in another database, whatever its settings say.
OWN_DATABASES = """{%- macro generate_database_name(custom_database_name=none, node=none) -%}
  {{ return('elsewhere' if node and node.name == 'moved' else custom_database_name or target.database) }}
{%- endmacro -%}"""


class Lab:
    """A dbt project in an image's folder, its production schema, and the
    candidate schema of one release check."""

    def __init__(self, folder):
        self.root = folder / "image" / "project"
        self._folder = folder
        self.prod, self.candidate = ("er_" + kind + uuid.uuid4().hex[:8] for kind in ("prod_", "cand_"))
        self.write(PROJECT)
        subprocess.run(["dbt", "deps", "--profiles-dir", "."], cwd=self.root, env=self._env(DBT_TARGET_SCHEMA=self.prod), check=True, capture_output=True)
        for schema in (self.prod, self.candidate):
            query(f'CREATE SCHEMA "{schema}"')
        query(f'CREATE TABLE "{self.prod}".trace (what text)')

    def write(self, files):
        for name, body in files.items():
            (self.root / name).parent.mkdir(parents=True, exist_ok=True)
            (self.root / name).write_text(body)

    def drop(self):
        for schema in (self.prod, self.candidate):
            query(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')

    def _env(self, **more):
        env = dict(os.environ, DBT_TARGET_PATH=str(self._folder / "target"), DBT_LOG_PATH=str(self._folder / "logs"), **more)
        return env

    def _vars(self):
        return ["--profiles-dir", ".", "--vars", f"{{prod: {self.prod}}}"]

    def production(self, *command):
        """Runs a dbt command as a production run does."""
        r = subprocess.run(["dbt", *command, *self._vars()], cwd=self.root, env=self._env(), capture_output=True, text=True)
        assert r.returncode == 0, r.stdout + r.stderr

    def parse_for_the_check(self):
        """Leaves dbt's parse of the project for the candidate schema in the
        target folder, as the compile of a release does."""
        subprocess.run(["dbt", "parse", *self._vars()], cwd=self.root, env=self._env(DBT_TARGET_SCHEMA=self.candidate), check=True, capture_output=True)

    def empty_run(self, node, file, sql, command=None):
        """Builds node, which file declares, as a release check does, from sql.
        Returns (exit status, termination message, output)."""
        kind, _, name = node.split(".", 2)
        node_sql, termination = self._folder / "node.sql", self._folder / "termination"
        node_sql.write_text(f"select * from (\n{sql}\n) as continuo_no_rows where 1 = 0\n")
        command = command or ["dbt", {"model": "run", "snapshot": "snapshot"}[kind], "--select", name]
        r = subprocess.run(
            [PROGRAM, "--workdir=" + str(self._folder / "work"), "--empty-run=" + str(node_sql), "--node=" + node,
             "--node-file=" + file, "--", *command, *self._vars()],
            cwd=self.root, env=self._env(DBT_TARGET_SCHEMA=self.candidate, CONTINUO_DBT_TERMINATION_LOG=str(termination)),
            capture_output=True, text=True)
        return r.returncode, termination.read_text() if termination.exists() else "", r.stdout + r.stderr

    def trace(self):
        """What ran of the hooks and the queries of the project."""
        return sorted({what for (what,) in query(f'SELECT what FROM "{self.prod}".trace')})

    @staticmethod
    def columns(schema, table):
        """(name, type, required) of each column of schema.table, in order."""
        return [tuple(row) for row in query(
            "SELECT a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull FROM pg_attribute a "
            "WHERE a.attrelid = to_regclass(%s) AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum",
            f'"{schema}"."{table}"')]

    @staticmethod
    def rows(schema, table):
        return query(f'SELECT count(*) FROM "{schema}"."{table}"')[0][0]

    @staticmethod
    def tables(schema):
        return sorted(name for (name,) in query("SELECT relname FROM pg_class WHERE relkind IN ('r', 'v', 'm') AND relnamespace = %s::regnamespace", schema))

    @staticmethod
    def has_schema(schema):
        return query("SELECT to_regnamespace(%s) IS NOT NULL", schema)[0][0]


PAYMENTS = "select cast(1 as bigint) as id, 'EUR' as code, cast(9.5 as numeric) as amount, '{{ x }} {% y %}' as marks"


@pytest.fixture
def lab(tmp_path):
    assert PROGRAM and os.path.isfile(PROGRAM), "continuo-dbt is not on PATH and CONTINUO_DBT names no file"
    lab = Lab(tmp_path)
    yield lab
    lab.drop()


@pytest.mark.integration
def test_the_empty_run_gives_a_model_its_production_columns_no_row_and_runs_no_hook(lab):
    lab.production("run", "--select", "payments")
    assert lab.trace() == ["package on-run-end", "package on-run-start", "post-hook", "pre-hook",
                           "project on-run-end", "project on-run-start", "query while compiling"]
    query(f'TRUNCATE "{lab.prod}".trace')

    # The target folder holds production's parse cache, which dbt reads first.
    code, msg, out = lab.empty_run("model.finance.payments", "models/payments.sql", PAYMENTS)

    assert code == 0, out + msg
    want = [("id", "bigint", True), ("code", "character varying(10)", False), ("amount", "numeric(12,2)", False), ("marks", "text", False)]
    assert lab.columns(lab.prod, "payments") == want
    assert lab.columns(lab.candidate, "payments") == want
    assert lab.rows(lab.candidate, "payments") == 0
    assert lab.trace() == [], "no hook, and no query of the model's own text, ran"
    grants = "SELECT relacl::text FROM pg_class WHERE oid = to_regclass(%s)"
    assert "=r/" in query(grants, f'"{lab.prod}"."payments"')[0][0], "production grants select to public"
    assert query(grants, f'"{lab.candidate}"."payments"') == [[None]], "the check grants nothing"
    assert lab.tables(lab.candidate) == ["payments"]


@pytest.mark.integration
def test_the_empty_run_adds_a_snapshots_new_column_to_the_copy_of_productions_table(lab):
    lab.production("build", "--select", "payments", "payments_snap")
    query(f'TRUNCATE "{lab.prod}".trace')
    before = lab.columns(lab.prod, "payments_snap")
    # The step before copies production's columns; the changed code adds amount.
    query(f'CREATE TABLE "{lab.candidate}".payments_snap AS SELECT * FROM "{lab.prod}".payments_snap WHERE false')

    code, msg, out = lab.empty_run("snapshot.finance.payments_snap", "snapshots/payments_snap.sql",
                                   "select cast(1 as bigint) as id, cast('EUR' as varchar(10)) as code, cast(1 as numeric(12,2)) as amount")

    assert code == 0, out + msg
    assert lab.columns(lab.candidate, "payments_snap") == [*before, ("amount", "numeric(12,2)", False)]
    assert lab.rows(lab.candidate, "payments_snap") == 0
    assert lab.columns(lab.prod, "payments_snap") == before, "production's table stays as it is"
    assert lab.rows(lab.prod, "payments_snap") == 1
    assert lab.trace() == []


@pytest.mark.integration
def test_the_empty_run_creates_a_new_snapshot_with_dbts_own_columns(lab):
    # The snapshot's target_schema names production; the check still builds it
    # in the candidate schema.
    code, msg, out = lab.empty_run("snapshot.finance.payments_snap", "snapshots/payments_snap.sql", "select 1 as id, 'EUR' as code")

    assert code == 0, out + msg
    assert [name for name, _, _ in lab.columns(lab.candidate, "payments_snap")] == [
        "id", "code", "dbt_scd_id", "dbt_updated_at", "dbt_valid_from", "dbt_valid_to"]
    assert lab.rows(lab.candidate, "payments_snap") == 0
    assert lab.tables(lab.prod) == ["trace"]


@pytest.mark.integration
def test_the_empty_run_builds_a_snapshot_declared_in_yaml(lab):
    lab.write({"models/snaps.yml": "snapshots:\n  - name: yaml_snap\n    relation: ref('payments')\n    config:\n"
                                   "      unique_key: id\n      strategy: check\n      check_cols: [code]\n"
                                   "      dbt_valid_to_current: \"cast('9999-12-31' as timestamp)\"\n"})

    code, msg, out = lab.empty_run("snapshot.finance.yaml_snap", "models/snaps.yml", "select 1 as id, 'EUR' as code")

    assert code == 0, out + msg
    assert "dbt_valid_to" in [name for name, _, _ in lab.columns(lab.candidate, "yaml_snap")]
    assert lab.tables(lab.candidate) == ["yaml_snap"]


@pytest.mark.integration
def test_the_empty_run_builds_a_microbatch_model_in_one_batch(lab):
    lab.write({"models/events.sql": "{{ config(materialized='incremental', incremental_strategy='microbatch', event_time='at',"
                                    " batch_size='day', begin='2020-01-01', unique_key='id') }}select 1 as id, now() as at"})

    code, msg, out = lab.empty_run("model.finance.events", "models/events.sql", "select 1 as id, cast(now() as timestamp) as at")

    assert code == 0, out + msg
    assert "Batch 1 of 1" in out, out
    assert lab.columns(lab.candidate, "events") == [("id", "integer", False), ("at", "timestamp without time zone", False)]


@pytest.mark.integration
def test_the_empty_run_builds_a_model_of_a_package(lab):
    code, msg, out = lab.empty_run("model.audit.audit_log", "models/audit_log.sql", "select 1 as id")

    assert code == 0, out + msg
    assert lab.columns(lab.candidate, "audit_log") == [("id", "integer", False)]
    assert lab.trace() == []


@pytest.mark.integration
def test_the_empty_run_builds_only_its_node_when_a_folder_has_the_nodes_name(lab):
    """`dbt run --select customers` selects every model of models/customers/."""
    lab.write({"models/customers/raw_customers.sql": "select 1 as id",
               "models/customers/customers.sql": "select id from {{ ref('raw_customers') }}"})
    lab.production("run", "--select", "customers")
    assert lab.tables(lab.prod) == ["customers", "raw_customers", "trace"]

    code, msg, out = lab.empty_run("model.finance.customers", "models/customers/customers.sql", "select 1 as id")

    assert code == 0, out + msg
    assert lab.tables(lab.candidate) == ["customers"]


@pytest.mark.integration
def test_the_empty_run_builds_only_its_node_when_a_package_has_one_of_its_name(lab):
    lab.write({"packages/audit/models/shared.sql": f"""{{{{ config(alias='audit_shared') }}}}{{% if execute %}}
                                                       {{% do run_query("insert into {lab.prod}.trace values ('package'); commit") %}}{{% endif %}}select 1 as id""",
               "models/shared.sql": "select id from {{ ref('audit', 'shared') }}"})

    code, msg, out = lab.empty_run("model.finance.shared", "models/shared.sql", "select 1 as id")

    assert code == 0, out + msg
    assert lab.tables(lab.candidate) == ["shared"]
    assert lab.trace() == []


@pytest.mark.integration
@pytest.mark.parametrize("command", [lambda: [dbt_python(), "-m", "dbt.cli.main"], lambda: ["env", "-u", "dbt", "dbt"]], ids=["python", "env"])
def test_the_empty_run_starts_dbt_through_another_program(lab, command):
    lab.write({"models/other.sql": "select 1 as id"})

    code, msg, out = lab.empty_run("model.finance.payments", "models/payments.sql", PAYMENTS, [*command(), "run", "-m", "payments", "other"])

    assert code == 0, out + msg
    assert "finance.other" not in out
    assert lab.tables(lab.candidate) == ["payments"]


@pytest.mark.integration
def test_a_snapshot_whose_failure_a_script_hides_fails(lab):
    query(f'CREATE TABLE "{lab.candidate}".payments_snap (id bigint)')

    code, msg, out = lab.empty_run("snapshot.finance.payments_snap", "snapshots/payments_snap.sql", "select no_such_column as id",
                                   ["sh", "-c", 'dbt snapshot --select payments_snap "$@"; echo done', "sh"])

    assert code == 1, out + msg
    assert "no_such_column" in out


@pytest.mark.integration
@pytest.mark.parametrize("selection", [["payments other"], ["payments", "other"], ["payments+"]])
def test_the_empty_run_runs_no_sql_of_another_node_the_command_selects(lab, selection):
    # It commits, since Postgres takes back what a stopped node wrote and the
    # other engines do not.
    lab.write({"models/other.sql": f"""{{% if execute %}}{{% do run_query("insert into {lab.prod}.trace values ('other'); commit") %}}{{% endif %}}
                                       select * from {{{{ ref('payments') }}}}"""})

    code, msg, out = lab.empty_run("model.finance.payments", "models/payments.sql", PAYMENTS, ["dbt", "run", "--select", *selection])

    assert code == 0, out + msg
    assert lab.tables(lab.candidate) == ["payments"]
    assert lab.trace() == [], "dbt never rendered the other node"


@pytest.mark.integration
def test_the_empty_run_stops_any_other_node_a_script_selects(lab):
    lab.write({"models/other.sql": "select 1 as id"})

    code, msg, out = lab.empty_run("model.finance.payments", "models/payments.sql", PAYMENTS,
                                   ["sh", "-c", 'exec dbt run --select "payments other" "$@"', "sh"])

    assert code == 0, out + msg
    assert "continuo stopped model.finance.other before dbt built it" in out
    assert lab.tables(lab.candidate) == ["payments"]


@pytest.mark.integration
def test_a_node_the_warehouse_refuses_fails_with_what_the_warehouse_said(lab):
    code, msg, out = lab.empty_run("model.audit.audit_log", "models/audit_log.sql", "select no_such_column as id")

    assert (code, msg) == (1, ""), out
    block = out.split("===CONTINUO_VALIDATION_RESULT_BEGIN===")[1].split("===CONTINUO_VALIDATION_RESULT_END===")[0]
    result = json.loads(block)
    assert (result["status"], result["unique_id"]) == ("error", "model.audit.audit_log")
    assert 'column "no_such_column" does not exist' in result["message"]
    assert lab.tables(lab.candidate) == []


@pytest.mark.integration
def test_a_command_that_selects_no_node_is_refused(lab):
    code, msg, out = lab.empty_run("model.finance.payments", "models/payments.sql", PAYMENTS, ["dbt", "run", "--select", "tag:daily"])

    assert code == REFUSED_EXIT, out
    assert msg.startswith("empty_run_refused: dbt ran without an error and did not build model.finance.payments"), msg


@pytest.mark.integration
def test_a_snapshot_no_dbt_ran_is_refused_when_dbt_writes_no_results(lab):
    # The step before this one made the table the last one reads.
    query(f'CREATE TABLE "{lab.candidate}".payments_snap (id bigint)')

    code, msg, out = lab.empty_run("snapshot.finance.payments_snap", "snapshots/payments_snap.sql", "select 1 as id, 'EUR' as code",
                                   ["dbt", "--no-write-json", "snapshot", "--select", "tag:daily"])

    assert code == REFUSED_EXIT, out
    assert msg.startswith("empty_run_refused: dbt ran without an error, and continuo cannot tell whether it built snapshot.finance.payments_snap"), msg


@pytest.mark.integration
def test_a_project_that_ignores_the_candidate_schema_stops_before_it_writes(lab):
    lab.write({"macros/team.sql": PROJECT["macros/team.sql"].replace("return(target.schema)", "return(var('prod'))")})

    code, msg, out = lab.empty_run("model.finance.payments", "models/payments.sql", PAYMENTS)

    assert code == 1, out + msg
    assert re.search(rf"the project puts it in \w+\.{lab.prod}, not in \w+\.{lab.candidate}, the candidate schema", out), out
    assert lab.tables(lab.prod) == ["trace"]
    assert lab.tables(lab.candidate) == []


@pytest.mark.integration
def test_the_empty_run_creates_no_schema_but_the_candidate_schema(lab):
    """dbt creates the schema of each node it selects before it renders one."""
    new = lab.prod + "_new"
    lab.write({"macros/team.sql": PROJECT["macros/team.sql"].replace("return(target.schema)", f"return('{new}')")})
    try:
        code, msg, out = lab.empty_run("model.finance.payments", "models/payments.sql", PAYMENTS)

        assert code == 1, out + msg
        assert f".{new}, not in " in out, out
        assert not lab.has_schema(new)
    finally:
        query(f'DROP SCHEMA IF EXISTS "{new}" CASCADE')


@pytest.mark.integration
def test_the_empty_run_creates_a_candidate_schema_that_is_not_there(lab):
    query(f'DROP SCHEMA "{lab.candidate}"')

    code, msg, out = lab.empty_run("model.finance.payments", "models/payments.sql", PAYMENTS)

    assert code == 0, out + msg
    assert lab.tables(lab.candidate) == ["payments"]


@pytest.mark.integration
@pytest.mark.parametrize("node, files", [
    ("model.finance.moved", {"models/moved.sql": "{{ config(database='elsewhere') }}select 1 as id"}),
    # Each adapter has names of its own for database: dbname on Postgres,
    # catalog on Trino. dbt refuses two of them in one model.
    ("model.finance.moved", {"models/moved.sql": "{{ config(dbname='elsewhere') }}select 1 as id"}),
    ("snapshot.finance.moved", {"snapshots/moved.sql": "{% snapshot moved %}{{ config(target_database='elsewhere', target_schema='s',"
                                " unique_key='id', strategy='check', check_cols='all') }}select 1 as id{% endsnapshot %}"}),
    # The project's settings win over those of a package's own model.
    ("model.audit.moved", {"packages/audit/models/moved.sql": "select 1 as id",
                           "dbt_project.yml": PROJECT["dbt_project.yml"].replace("models:\n", "models:\n  audit:\n    moved:\n      +database: elsewhere\n")}),
    ("model.finance.moved", {"models/moved.sql": "select 1 as id", "macros/databases.sql": OWN_DATABASES}),
    ("model.audit.moved", {"packages/audit/models/moved.sql": "select 1 as id", "packages/audit/macros/databases.sql": OWN_DATABASES}),
], ids=["a model", "a model, by the adapter's own name", "a snapshot", "a package's model, by the project",
        "by the project's macro", "by the package's macro"])
def test_the_empty_run_builds_a_node_of_another_database_in_the_projects_own(lab, node, files):
    lab.write(files)
    file = next(iter(files)).removeprefix("packages/audit/")

    code, msg, out = lab.empty_run(node, file, "select 1 as id")

    assert code == 0, out + msg
    assert lab.tables(lab.candidate) == ["moved"]


@pytest.mark.integration
def test_the_empty_run_builds_a_node_of_another_database_when_the_project_has_the_adapters_version_of_the_macro(lab):
    """dbt asks an adapter's version of generate_database_name before the default one."""
    lab.write({"models/moved.sql": "select 1 as id",
               "macros/databases.sql": OWN_DATABASES.replace("generate_database_name", "postgres__generate_database_name")})

    code, msg, out = lab.empty_run("model.finance.moved", "models/moved.sql", "select 1 as id")

    assert code == 0, out + msg
    assert lab.tables(lab.candidate) == ["moved"]


@pytest.mark.integration
def test_the_empty_run_keeps_the_saved_parse_of_the_project(lab):
    """A release check gives each Job the parse of the release's compile. dbt parses
    a large project again for every node of the check when it cannot use it."""
    lab.write({name: "".join(line for line in PROJECT[name].splitlines(keepends=True) if not re.match(r"on-run|  - ", line))
               for name in ("dbt_project.yml", "packages/audit/dbt_project.yml")})
    lab.parse_for_the_check()

    code, msg, out = lab.empty_run("model.finance.payments", "models/payments.sql", PAYMENTS)

    assert code == 0, out + msg
    assert "Unable to do partial parsing" not in out, out


@pytest.mark.integration
def test_the_empty_run_leaves_every_other_node_in_its_own_database(lab):
    """Two tables of one name in two databases would lie at one place otherwise,
    and dbt loads no project with two nodes there."""
    lab.write({"models/payments_elsewhere.sql": "{{ config(database='elsewhere', alias='payments') }}select 1 as id",
               "macros/databases.sql": OWN_DATABASES})

    # dbt on Postgres stops when it looks for the tables of another database.
    code, msg, out = lab.empty_run("model.finance.payments", "models/payments.sql", PAYMENTS,
                                   ["dbt", "--no-populate-cache", "run", "--select", "payments"])

    assert code == 0, out + msg
    assert lab.tables(lab.candidate) == ["payments"]


@pytest.mark.integration
def test_no_hook_and_no_grant_runs_in_a_materialization_of_the_projects_own(lab):
    """One that takes the place of dbt's may run both itself, with none of the
    macros continuo turns off."""
    lab.write({"macros/table.sql": """{% materialization table, adapter='postgres' %}
{% for hook in pre_hooks + post_hooks %}{% do run_query(render(hook.sql)) %}{% endfor %}
{% call statement('main') %}create table {{ this }} as ({{ sql }}){% endcall %}
{% for who in (config.get('grants') or {}).get('select', []) %}{% do run_query('grant select on ' ~ this ~ ' to ' ~ who) %}{% endfor %}
{% do adapter.commit() %}{{ return({'relations': [this.incorporate(type='table')]}) }}
{% endmaterialization %}"""})
    lab.production("run", "--select", "payments")
    assert {"pre-hook", "post-hook"} <= set(lab.trace())
    query(f'TRUNCATE "{lab.prod}".trace')

    code, msg, out = lab.empty_run("model.finance.payments", "models/payments.sql", PAYMENTS)

    assert code == 0, out + msg
    assert lab.trace() == []
    grants = "SELECT relacl::text FROM pg_class WHERE oid = to_regclass(%s)"
    assert "=r/" in query(grants, f'"{lab.prod}"."payments"')[0][0], "production grants select to public"
    assert query(grants, f'"{lab.candidate}"."payments"') == [[None]]


@pytest.mark.integration
def test_the_empty_run_builds_a_materialized_view(lab):
    lab.write({"models/stored.sql": "{{ config(materialized='materialized_view') }}select 1 as id"})

    code, msg, out = lab.empty_run("model.finance.stored", "models/stored.sql", "select 1 as id")

    assert code == 0, out + msg
    assert lab.columns(lab.candidate, "stored") == [("id", "integer", False)]
    assert lab.rows(lab.candidate, "stored") == 0


@pytest.mark.integration
def test_the_empty_run_leaves_foreign_keys_out(lab):
    """The table a foreign key names is a copy with no primary key when the
    release does not change it, and production's own when the key names it in
    plain text."""
    query(f'CREATE TABLE "{lab.prod}".payments (id bigint PRIMARY KEY)')
    query(f'CREATE TABLE "{lab.candidate}".payments (id bigint)')
    lab.write({"models/lines.sql": "{{ config(materialized='table') }}select 1::bigint as id, 1::bigint as payment, 2::bigint as other",
               "models/lines.yml": f"""models:
  - name: lines
    config: {{contract: {{enforced: true}}}}
    constraints:
      - {{type: primary_key, columns: [id]}}
      - {{type: foreign_key, columns: [other], expression: '"{lab.prod}".payments (id)'}}
    columns:
      - {{name: id, data_type: bigint, constraints: [{{type: not_null}}]}}
      - {{name: payment, data_type: bigint, constraints: [{{type: foreign_key, to: ref('payments'), to_columns: [id]}}, {{type: not_null}}]}}
      - {{name: other, data_type: bigint}}
"""})

    code, msg, out = lab.empty_run("model.finance.lines", "models/lines.sql", "select 1::bigint as id, 1::bigint as payment, 2::bigint as other")

    assert code == 0, out + msg
    assert lab.columns(lab.candidate, "lines") == [("id", "bigint", True), ("payment", "bigint", True), ("other", "bigint", False)]
    kinds = query("SELECT contype::text FROM pg_constraint WHERE conrelid = to_regclass(%s) AND contype <> 'n'", f'"{lab.candidate}"."lines"')
    assert kinds == [["p"]], "the primary key stays and no foreign key is made"


@pytest.mark.integration
@pytest.mark.parametrize("settings, left", [
    ("""properties={'location': "'s3://lake/placed'", 'format': "'ORC'"}""", """{'format': "'ORC'"}, None"""),
    ("""properties={'location': "'s3://lake/placed'"}, storage_uri='s3://lake/placed'""", "None, None"),
], ids=["with another property", "alone"])
def test_the_empty_run_leaves_out_the_settings_that_name_a_place(lab, settings, left):
    """On Trino a model's settings can name the folder or the schema its rows go
    to, which is production's. An empty list of properties is SQL Trino refuses,
    so a list that held nothing else goes too."""
    lab.write({"models/placed.sql": "{{ config(materialized='table', " + settings + ") }}select 1 as id",
               "macros/shown.sql": "{% macro get_create_table_as_sql(temporary, relation, sql) %}"
                                   "{{ log('settings: ' ~ config.get('properties') ~ ', ' ~ config.get('storage_uri'), info=True) }}"
                                   "{{ return(adapter.dispatch('get_create_table_as_sql', 'dbt')(temporary, relation, sql)) }}{% endmacro %}"})

    code, msg, out = lab.empty_run("model.finance.placed", "models/placed.sql", "select 1 as id")

    assert code == 0, out + msg
    assert f"settings: {left}" in out, out


@pytest.mark.integration
def test_a_command_that_changes_to_the_images_own_folder_runs_the_copy(lab):
    lab.production("run", "--select", "payments")
    query(f'TRUNCATE "{lab.prod}".trace')

    code, msg, out = lab.empty_run("model.finance.payments", "models/payments.sql", PAYMENTS,
                                   ["sh", "-c", f'cd "{lab.root}" && exec dbt run --select payments "$@"', "sh"])

    assert code == 0, out + msg
    assert lab.trace() == []
    assert lab.rows(lab.candidate, "payments") == 0


@pytest.mark.integration
def test_a_command_that_runs_the_images_own_project_is_refused(lab):
    code, msg, out = lab.empty_run("model.finance.payments", "models/payments.sql", PAYMENTS,
                                   ["sh", "-c", f'exec dbt run --project-dir "{lab.root}" --select payments "$@"', "sh"])

    assert code == REFUSED_EXIT, out
    assert msg.startswith("empty_run_refused: the project's command ran dbt on another project than the copy continuo made"), msg


@pytest.mark.integration
def test_a_project_with_its_own_run_hooks_is_refused_before_dbt_runs(lab):
    lab.write({"macros/hooks/own.sql": "{% macro run_hooks(hooks, inside_transaction=True) %}{% endmacro %}"})

    code, msg, out = lab.empty_run("model.finance.payments", "models/payments.sql", PAYMENTS)

    assert code == REFUSED_EXIT, out
    assert msg.startswith("empty_run_refused: the project defines a macro named run_hooks (macros/hooks/own.sql)"), msg
    assert lab.tables(lab.candidate) == [], "dbt never ran"
