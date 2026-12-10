import pytest

from config.config import _SYSTEM_RELATIONS
from domain.contract_vocabulary import NodeRuntime, NodeType
from domain.external import SystemRelations, unknown_external_nodes
from domain.model import ManifestNode, TableRef, UpstreamDep
from service.table_refs import referenced_tables

PG = _SYSTEM_RELATIONS["postgres"]
TRINO = _SYSTEM_RELATIONS["trino"]


def _model(table, schema="analytics", *, alias="", node_type=NodeType.DBT_MODEL, project="service-1", sql="",
           schedule="daily"):
    """A node that builds schema.table (under alias when it has one), and when
    sql is given, one that reads what the sql names."""
    return ManifestNode(
        table_name=table, schema_name=schema, project_name=project, owner="team-a",
        schedule_name=schedule, criticality="CORE", node_type=node_type,
        resolved_relation=alias, dependency_sqls=[sql] if sql else [],
    )


def _ref(key):
    schema, table = key.split(".")
    return TableRef(schema=schema, table=table)


@pytest.mark.parametrize("engine,ref,system", [
    ("postgres", TableRef("information_schema", "tables"), True),
    ("postgres", TableRef("pg_catalog", "pg_class"), True),
    ("postgres", TableRef("pg_toast", "pg_toast_1"), True),
    ("postgres", TableRef("pg_temp_3", "scratch"), True),
    ("postgres", TableRef("raw", "orders"), False),
    ("postgres", TableRef("pgx", "orders"), False),
    ("trino", TableRef("information_schema", "tables"), True),
    ("trino", TableRef("information_schema", "tables", catalog="hive"), True),
    ("trino", TableRef("runtime", "nodes", catalog="system"), True),
    ("trino", TableRef("raw", "orders", catalog="hive"), False),
    ("trino", TableRef("raw", "orders"), False),
    # Checked on DuckDB 1.4.2 and 1.5.6: information_schema and pg_catalog are
    # schemas of the system catalog that no one can create a table in, and
    # system and temp are DuckDB's own catalogs.
    ("duckdb", TableRef("information_schema", "tables"), True),
    ("duckdb", TableRef("pg_catalog", "pg_class"), True),
    ("duckdb", TableRef("main", "duckdb_tables", catalog="system"), True),
    ("duckdb", TableRef("main", "scratch", catalog="temp"), True),
    ("duckdb", TableRef("main", "orders"), False),
    ("duckdb", TableRef("main", "orders", catalog="lake"), False),
    # main.duckdb_tables reads DuckDB's built-in view only while the
    # warehouse's own main schema holds no table of that name: a table there
    # takes its place, so the name is not one DuckDB keeps for itself.
    ("duckdb", TableRef("main", "duckdb_tables"), False),
    ("duckdb", TableRef("pg_catalog", "pg_class", catalog="lake"), True),
])
def test_system_relations_per_engine(engine, ref, system):
    assert _SYSTEM_RELATIONS[engine].matches(ref) is system


def test_a_catalog_only_matches_for_an_engine_that_lists_it():
    """Postgres lists no catalog, so a catalog name never makes a relation a
    system one there."""
    assert not _SYSTEM_RELATIONS["postgres"].matches(TableRef("raw", "orders", catalog="system"))


def test_a_relation_matches_on_any_one_of_the_three_rules():
    relations = SystemRelations(
        schemas=frozenset({"meta"}), schema_prefixes=("sys_",), catalogs=frozenset({"admin"}),
    )
    assert relations.matches(TableRef("meta", "t"))
    assert relations.matches(TableRef("sys_stats", "t"))
    assert relations.matches(TableRef("anything", "t", catalog="admin"))
    assert not relations.matches(TableRef("raw", "t", catalog="warehouse"))


def test_a_table_no_node_builds_becomes_one_unknown_external_node_with_an_edge_per_reader():
    a, b = _model("probe_reads_source"), _model("probe_reads_raw_name")
    out = unknown_external_nodes(
        [a, b], {a.node_key: [_ref("raw.external_probe")], b.node_key: [_ref("raw.external_probe")]}, system=PG,
    )
    assert [n.unique_id for n in out] == ["raw.external_probe"]
    n = out[0]
    assert (
        n.node_type, n.runtime, n.project_name, n.schedule_name, n.content_hash,
        n.image_tag, n.original_file_path, n.test_count, n.upstream_deps,
    ) == (NodeType.UNKNOWN_EXTERNAL, NodeRuntime.EXTERNAL, "", "", "", "", "", 0, [])
    assert n.resolved_relation_id == "raw.external_probe"
    assert [d.unique_id for d in a.upstream_deps] == ["raw.external_probe"] == [d.unique_id for d in b.upstream_deps]


def test_a_table_a_dormant_model_writes_is_not_unknown_external():
    """A model with no schedule tag is built by the release, so a table it
    writes is a table a node builds: its reader gets no unknown-external node."""
    dormant = _model("dormant", schedule="")
    reader = _model("reader")
    assert unknown_external_nodes([dormant, reader], {reader.node_key: [_ref("analytics.dormant")]}, system=PG) == []
    assert reader.upstream_deps == []


def test_an_unknown_external_node_carries_no_owner_criticality_or_sql():
    a = _model("reader")
    (n,) = unknown_external_nodes([a], {a.node_key: [_ref("raw.ext")]}, system=PG)
    assert (n.owner, n.criticality, n.dependency_sqls, n.compiled_code, n.raw_code, n.code_unit_ids) == ("", "", [], "", "", [])
    assert (n.table_name, n.schema_name) == ("ext", "raw")


def test_the_edge_an_unknown_external_table_gives_its_reader_names_no_project():
    a = _model("reader")
    unknown_external_nodes([a], {a.node_key: [_ref("raw.ext")]}, system=PG)
    (dep,) = a.upstream_deps
    assert (dep.schema_name, dep.table_name, dep.project_name) == ("raw", "ext", "")


def test_one_node_for_every_spelling_of_a_table():
    """referenced_tables lower-cases what it reads, and a catalog prefix does
    not make a second table."""
    a = _model("reader_a", sql='SELECT * FROM "continuo_dbt"."RAW"."External_Probe"')
    b = _model("reader_b", sql="SELECT * FROM raw.external_probe")
    c = _model("reader_c", sql='SELECT * FROM "other_db".raw."EXTERNAL_PROBE"')
    reads = {n.node_key: referenced_tables(n, dialect="postgres") for n in (a, b, c)}
    out = unknown_external_nodes([a, b, c], reads, system=PG)
    assert [(n.unique_id, n.schema_name, n.table_name) for n in out] == [("raw.external_probe", "raw", "external_probe")]
    for reader in (a, b, c):
        assert [d.unique_id for d in reader.upstream_deps] == ["raw.external_probe"]


def test_a_reader_gets_one_edge_for_two_reads_of_the_same_table():
    a = _model("reader")
    out = unknown_external_nodes([a], {a.node_key: [_ref("raw.ext"), TableRef("raw", "ext", catalog="other")]}, system=PG)
    assert [n.unique_id for n in out] == ["raw.ext"]
    assert [d.unique_id for d in a.upstream_deps] == ["raw.ext"]


def test_a_system_read_before_or_after_a_real_one_gives_the_same_node_and_edge():
    """Trino's system relations are a catalog, and system.runtime.nodes and
    warehouse.runtime.nodes share a schema and a table: the real table is
    unknown-external whichever of the two reads comes first."""
    system_ref, real_ref = TableRef("runtime", "nodes", catalog="system"), TableRef("runtime", "nodes", catalog="warehouse")
    results = []
    for reads in ([system_ref, real_ref], [real_ref, system_ref]):
        reader = _model("reader")
        out = unknown_external_nodes([reader], {reader.node_key: reads}, system=TRINO)
        results.append(([n.unique_id for n in out], [d.unique_id for d in reader.upstream_deps]))
    assert results == [(["runtime.nodes"], ["runtime.nodes"])] * 2


def test_a_reader_of_only_a_system_catalog_table_gets_no_node_and_no_edge():
    reader = _model("reader")
    reads = {reader.node_key: [TableRef("runtime", "nodes", catalog="system")]}
    assert unknown_external_nodes([reader], reads, system=TRINO) == []
    assert reader.upstream_deps == []


def test_one_table_read_under_two_non_system_catalogs_is_one_node_and_one_edge():
    reader = _model("reader")
    reads = {reader.node_key: [TableRef("raw", "orders", catalog="hive"), TableRef("raw", "orders", catalog="other")]}
    out = unknown_external_nodes([reader], reads, system=TRINO)
    assert [n.unique_id for n in out] == ["raw.orders"]
    assert [d.unique_id for d in reader.upstream_deps] == ["raw.orders"]


def test_the_real_table_is_an_unknown_external_node_from_the_sql_in_either_order_of_the_two_reads():
    results = []
    for sql in (
        "SELECT * FROM system.runtime.nodes JOIN warehouse.runtime.nodes ON 1=1",
        "SELECT * FROM warehouse.runtime.nodes JOIN system.runtime.nodes ON 1=1",
    ):
        reader = _model("reader", sql=sql)
        out = unknown_external_nodes([reader], {reader.node_key: referenced_tables(reader, dialect="trino")}, system=TRINO)
        results.append(([n.unique_id for n in out], [d.unique_id for d in reader.upstream_deps]))
    assert results == [(["runtime.nodes"], ["runtime.nodes"])] * 2


@pytest.mark.parametrize("system_first", [True, False], ids=["system-first", "system-last"])
@pytest.mark.parametrize("split", [False, True], ids=["one-sql", "two-sqls"])
@pytest.mark.parametrize("real_read", ["runtime.nodes", "warehouse.runtime.nodes"], ids=["no-catalog", "catalog"])
def test_the_real_table_is_one_unknown_external_node_beside_a_system_read_however_the_reads_are_written(
    system_first, split, real_read,
):
    """The reads come in one SQL or split over two (a python node's shape), in
    either order, with or without a catalog on the real read: one unknown-external node
    and one edge, whichever."""
    reads = ["system.runtime.nodes", real_read]
    if not system_first:
        reads.reverse()
    sqls = [f"SELECT * FROM {r}" for r in reads] if split else [
        f"SELECT * FROM {reads[0]} JOIN {reads[1]} ON 1=1"
    ]
    reader = _model("reader", node_type=NodeType.PYTHON_NODE)
    reader.dependency_sqls = sqls
    out = unknown_external_nodes([reader], {reader.node_key: referenced_tables(reader, dialect="trino")}, system=TRINO)
    assert [n.unique_id for n in out] == ["runtime.nodes"]
    assert [d.unique_id for d in reader.upstream_deps] == ["runtime.nodes"]


def test_a_reader_keeps_the_edges_it_already_has():
    reader = _model("reader")
    reader.upstream_deps = [UpstreamDep(table_name="orders", schema_name="analytics", project_name="service-1")]
    unknown_external_nodes([reader], {reader.node_key: [_ref("raw.ext")]}, system=PG)
    assert [d.unique_id for d in reader.upstream_deps] == ["analytics.orders", "raw.ext"]


def test_a_table_a_node_builds_is_not_unknown_external():
    reader, builder = _model("reader"), _model("x", schema="raw")
    assert unknown_external_nodes([reader, builder], {reader.node_key: [_ref("raw.x")]}, system=PG) == []
    assert reader.upstream_deps == []


def test_a_table_is_built_under_the_name_its_builder_declares_in_any_case():
    reader, builder = _model("reader"), _model("Orders", schema="RAW")
    assert unknown_external_nodes([reader, builder], {reader.node_key: [_ref("raw.orders")]}, system=PG) == []


def test_a_table_written_under_an_alias_is_not_unknown_external():
    reader, builder = _model("reader"), _model("orders_v2", alias="orders")
    assert unknown_external_nodes([reader, builder], {reader.node_key: [_ref("analytics.orders")]}, system=PG) == []
    assert reader.upstream_deps == []


def test_a_table_read_under_the_declared_name_of_an_aliased_node_is_not_unknown_external():
    reader, builder = _model("reader"), _model("orders_v2", alias="orders")
    assert unknown_external_nodes([reader, builder], {reader.node_key: [_ref("analytics.orders_v2")]}, system=PG) == []


def test_a_test_does_not_build_the_table_it_is_named_after():
    """A dbt test writes no relation, so a table that only a test's name
    matches is still read from outside."""
    reader = _model("reader")
    test = _model("probe", schema="raw", node_type=NodeType.DBT_TEST)
    out = unknown_external_nodes([reader, test], {reader.node_key: [_ref("raw.probe")]}, system=PG)
    assert [n.unique_id for n in out] == ["raw.probe"]


def test_system_tables_never_make_a_node():
    reader = _model("reader")
    reads = {reader.node_key: [_ref("pg_catalog.pg_class"), _ref("information_schema.tables")]}
    assert unknown_external_nodes([reader], reads, system=PG) == []
    assert reader.upstream_deps == []


def test_a_system_table_beside_an_outside_table_leaves_only_the_outside_one():
    reader = _model("reader")
    reads = {reader.node_key: [_ref("pg_catalog.pg_class"), _ref("raw.ext")]}
    assert [n.unique_id for n in unknown_external_nodes([reader], reads, system=PG)] == ["raw.ext"]
    assert [d.unique_id for d in reader.upstream_deps] == ["raw.ext"]


def test_a_test_reading_an_outside_table_makes_nothing():
    """The handler records no reads for a dbt test, so a test beside a model
    that reads nothing outside yields no node and keeps its upstreams."""
    model = _model("orders")
    test = _model("not_null_orders_id", schema="analytics_audit", node_type=NodeType.DBT_TEST)
    assert unknown_external_nodes([model, test], {model.node_key: []}, system=PG) == []
    assert test.upstream_deps == []


def test_a_test_with_reads_still_gets_no_edge_and_makes_no_node():
    """A test that reaches the function with reads is ignored all the same: the
    function never gives a test an edge."""
    test = _model("probe", schema="analytics_audit", node_type=NodeType.DBT_TEST)
    assert unknown_external_nodes([test], {test.node_key: [_ref("raw.ext")]}, system=PG) == []
    assert test.upstream_deps == []


def test_two_projects_reading_one_table_share_one_node():
    a, b = _model("reader_a", project="service-1"), _model("reader_b", project="service-2")
    out = unknown_external_nodes([a, b], {a.node_key: [_ref("raw.ext")], b.node_key: [_ref("raw.ext")]}, system=PG)
    assert [n.unique_id for n in out] == ["raw.ext"]
    assert [d.unique_id for d in a.upstream_deps] == ["raw.ext"] == [d.unique_id for d in b.upstream_deps]


def test_nodes_come_out_sorted_by_unique_id():
    a = _model("reader")
    out = unknown_external_nodes([a], {a.node_key: [_ref("raw.z"), _ref("raw.a"), _ref("raw.m")]}, system=PG)
    assert [n.unique_id for n in out] == ["raw.a", "raw.m", "raw.z"]


def test_the_output_does_not_depend_on_the_order_of_the_readers():
    a, b = _model("reader_a"), _model("reader_b")
    reads = {a.node_key: [_ref("raw.z")], b.node_key: [_ref("raw.a")]}
    forward = [n.unique_id for n in unknown_external_nodes([a, b], reads, system=PG)]
    c, d = _model("reader_a"), _model("reader_b")
    backward = [n.unique_id for n in unknown_external_nodes([d, c], reads, system=PG)]
    assert forward == backward == ["raw.a", "raw.z"]


def test_a_python_csv_node_makes_nothing():
    """A python-csv node has no SQL, so the handler records no table for it."""
    csv = _model("prices", schema="raw", node_type=NodeType.PYTHON_CSV)
    csv.csv_source = "s3://bucket/prices.csv"
    reads = {csv.node_key: referenced_tables(csv, dialect="postgres")}
    assert reads == {csv.node_key: []}
    assert unknown_external_nodes([csv], reads, system=PG) == []
    assert csv.upstream_deps == []


def test_a_python_node_reading_an_outside_table_behaves_like_a_dbt_model():
    py = _model("scores", node_type=NodeType.PYTHON_NODE, sql="SELECT id FROM raw.ext")
    reads = {py.node_key: referenced_tables(py, dialect="postgres")}
    out = unknown_external_nodes([py], reads, system=PG)
    assert [n.unique_id for n in out] == ["raw.ext"]
    assert [d.unique_id for d in py.upstream_deps] == ["raw.ext"]


def test_a_node_with_no_reads_entry_gets_no_edge():
    a, b = _model("reader"), _model("silent")
    unknown_external_nodes([a, b], {a.node_key: [_ref("raw.ext")]}, system=PG)
    assert b.upstream_deps == []


def test_no_outside_table_means_no_node_and_no_change():
    a = _model("reader")
    assert unknown_external_nodes([a], {a.node_key: []}, system=PG) == []
    assert unknown_external_nodes([], {}, system=PG) == []
    assert a.upstream_deps == []
