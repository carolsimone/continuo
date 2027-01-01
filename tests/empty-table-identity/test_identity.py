"""The empty tables a release check builds, compared with the tables a production
run creates: the columns, types, sizes and required columns, for every kind of
node, on the warehouse engine ENGINE names.

production.py builds both projects twice with rows, as runs do. check.py builds
them empty with the images and commands a release check uses.
known_differences.yaml lists where the tables built from the nodes' own code
differ, and a test below where the ones built from their production shape do."""
import os
import re
from pathlib import Path

import pytest
import yaml

import python_project
from check import ReleaseCheck
from commands import CommandFailed
from comparison import differences, judge
from production import PRODUCTION_SCHEMA, Production
from warehouse import warehouse_of

ENGINE = os.environ["ENGINE"]
KNOWN = yaml.safe_load((Path(__file__).parent / "known_differences.yaml").read_text())[ENGINE]

# The models whose enforced dbt contract gives a number another size than their
# SQL. dbt-duckdb refuses them itself, in production and in the check.
OTHER_SIZES = {"c_too_small", "c_size_unknown", "c_view"}
# The models that this engine does not create.
REFUSED = {"t_semicolon", "c_other_type"} | (OTHER_SIZES if ENGINE == "duckdb" else set())
DBT_TABLES = {
    "v_orders", "t_plain", "t_expr", "t_agg", "t_union", "t_contract", "v_contract", "i_plain", "i_key", "i_contract",
    "i_located", "mv_agg", "snap", "countries", "r_snap", "r_seed", "r_contract", "pivot", "r_pivot",
    "t_own_text", "t_by_table", "t_header", "v_semicolon", "c_sum_largest",
} | (OTHER_SIZES - REFUSED)
PYTHON_TABLES = {
    "python_node_replace", "python_node_append", "python_node_upsert",
    "python_api_replace", "python_api_append", "python_api_upsert", "python_csv_replace",
}


@pytest.fixture(scope="module")
def warehouse():
    with warehouse_of(ENGINE) as opened:
        yield opened


@pytest.fixture(scope="module")
def production(warehouse, tmp_path_factory):
    built = Production(ENGINE, warehouse, tmp_path_factory.mktemp("production"))
    built.run()
    built.add_rows()
    built.run()
    yield built
    built.drop()


@pytest.fixture(scope="module")
def check(warehouse, production, tmp_path_factory):
    built = ReleaseCheck(ENGINE, tmp_path_factory.mktemp("check"))
    built.run()
    yield built
    built.drop_schema()


def test_production_holds_a_table_of_every_node_with_the_rows_of_two_runs(warehouse, production):
    tables = warehouse.tables(PRODUCTION_SCHEMA)
    assert set(tables) == DBT_TABLES | PYTHON_TABLES
    rows = {table: warehouse.rows(PRODUCTION_SCHEMA, table) for table in ("i_plain", "i_key", "i_located", "snap", "python_node_append")}
    # The second run brings two new orders and changes the country of one.
    assert rows == {"i_plain": 5, "i_key": 5, "i_located": 5, "snap": 6, "python_node_append": 2}
    required = {column.name for column in tables["python_node_replace"] if column.required}
    assert required == {"id"}, "the comparison sees which columns are required"


def test_every_table_of_the_check_is_empty(warehouse, check):
    tables = warehouse.tables(check.schema)
    assert {table: warehouse.rows(check.schema, table) for table in tables} == dict.fromkeys(tables, 0)


def test_the_empty_tables_are_productions_but_for_the_known_differences(warehouse, production, check):
    found = differences(warehouse.tables(PRODUCTION_SCHEMA), warehouse.tables(check.schema))
    wrong = judge(found, KNOWN)
    assert not wrong, "\n".join([f"{ENGINE}: the check's empty tables are not what known_differences.yaml says:", *wrong,
                                 *(f"the check could not build {table}: {why}" for table, why in check.failed.items())])


def test_the_check_rejects_no_node_that_production_can_always_build(check):
    assert {table: why for table, why in check.failed.items() if table not in REFUSED | {"c_too_small"}} == {}


def test_a_dbt_contract_that_is_smaller_than_the_sql_is_rejected(check):
    price = "c_too_small.price: the SQL gives decimal(10,2), the contract allows decimal(8,2). Make the contract decimal(10,2)."
    said = check.failed["c_too_small"]
    if ENGINE == "duckdb":
        # dbt-duckdb also refuses a size that is large enough.
        assert said.startswith(
            "c_too_small.discount: the SQL gives decimal(5,2), the contract allows decimal(12,2). "
            f"dbt takes only the same size on DuckDB. Cast the column in the SQL to decimal(12,2).\n{price}\n\n"
            "Compilation Error in model c_too_small")
        return
    # Iceberg keeps no text sizes.
    city = ["c_too_small.city: the SQL gives varchar(20), the contract allows varchar(10). Make the size in the contract 20, "
            "or remove the size. Do not cast: a cast cuts long values without an error."] if ENGINE == "postgres" else []
    assert said == "\n".join([*city, price])


def test_a_size_that_the_engine_does_not_know_only_warns(check):
    total = ("c_size_unknown.total: the SQL gives a number with no size, the contract allows decimal(7,2). "
             "Write decimal(38,2) in the contract.")
    if ENGINE == "duckdb":
        assert check.failed["c_size_unknown"].startswith(f"{total}\n\nCompilation Error in model c_size_unknown")
        return
    code = ["c_size_unknown.code: the SQL gives text with no size, the contract allows varchar(10). Make the size in the contract "
            "bigger, or remove the size. Do not cast: a cast cuts long values without an error."] if ENGINE == "postgres" else []
    assert check.warnings["c_size_unknown"] == [*code, total]


def test_the_check_warns_of_no_other_model(check):
    """Not of a dbt contract that fits (t_contract, i_contract, c_sum_largest), of a
    view, whatever its dbt contract (c_view), of a model with none, or of one
    whose SQL only dbt's own session can read (t_header)."""
    models = DBT_TABLES - {"countries", "c_too_small", "c_size_unknown"}
    assert {table: check.warnings[table] for table in models} == dict.fromkeys(models, [])


def test_a_dbt_contract_with_another_type_is_refused_by_dbt_alone(production, check):
    with pytest.raises(CommandFailed, match="data type mismatch"):
        production.run_model("c_other_type")
    assert check.failed["c_other_type"].startswith("Compilation Error in model c_other_type")
    assert "data type mismatch" in check.failed["c_other_type"]


def test_a_table_whose_sql_ends_in_a_semicolon_fails_in_production_and_in_the_check(production, check):
    at_the_semicolon = r"""at or near ";"|mismatched input ';'"""
    with pytest.raises(CommandFailed, match=at_the_semicolon):
        production.run_model("t_semicolon")
    assert re.search(at_the_semicolon, check.failed.get("t_semicolon", "the check built it"))


def test_a_table_built_from_its_production_shape_differs_only_in_its_required_columns(warehouse, production, tmp_path):
    """The check builds each table that a node of the check reads, and that it does
    not build from its code, with a CREATE TABLE AS SELECT, which keeps no
    required column on any engine."""
    required = sorted({"t_contract", "i_contract"} | PYTHON_TABLES)
    shapes = ReleaseCheck(ENGINE, tmp_path, schema="_candidate_identity_shapes")
    try:
        shapes.build_from_production_shape(sorted(DBT_TABLES | PYTHON_TABLES))
        tables = warehouse.tables(shapes.schema)
        assert {table: warehouse.rows(shapes.schema, table) for table in tables} == dict.fromkeys(DBT_TABLES | PYTHON_TABLES, 0)
        found = differences(warehouse.tables(PRODUCTION_SCHEMA), tables)
        wrong = judge(found, [f"{table}.id: production integer required, check integer" for table in required])
        assert not wrong, "\n".join([f"{ENGINE}: a table built from its production shape is not production's with no required column:", *wrong])
    finally:
        shapes.drop_schema()


def test_the_python_tables_and_the_seed_are_identical(warehouse, production, check):
    def only(tables):
        return {name: columns for name, columns in tables.items() if name in PYTHON_TABLES | {"countries"}}

    assert differences(only(warehouse.tables(PRODUCTION_SCHEMA)), only(warehouse.tables(check.schema))) == []


def test_a_changed_size_is_named_with_its_column_and_both_types(warehouse, production, tmp_path):
    """The contract the check reads gives one number another size than the one
    production ran with. Iceberg and DuckLake keep no text sizes, so a number."""
    changed = python_project.COLUMNS | {"amount": "NUMERIC(16,2)"}
    other = ReleaseCheck(ENGINE, tmp_path, schema="_candidate_identity_changed_size")
    try:
        other.build_python_node(python_project.Node("python-csv", "replace"), columns=changed)
        table = "python_csv_replace"
        found = differences({table: warehouse.tables(PRODUCTION_SCHEMA)[table]}, warehouse.tables(other.schema))
    finally:
        other.drop_schema()
    number = "numeric" if ENGINE == "postgres" else "decimal"
    assert found == [f"python_csv_replace.amount: production {number}(14,2), check {number}(16,2)"]
