from unittest.mock import MagicMock

from domain.model import ManifestNode, NodeType, Runtime
from service.python_spec import PythonSpecBuilder
from service.release_timings import ReleaseTimings, Stage
from tests.fakes import FakeClock, ScriptedMemoryProbe


def _timings(clock=None, memory=None) -> ReleaseTimings:
    return ReleaseTimings("rel-1", clock or FakeClock(), memory or ScriptedMemoryProbe(0))


def _python_node(**overrides) -> ManifestNode:
    fields = dict(
        table_name="py_metrics", schema_name="test_schema", project_name="service-py",
        owner="team-py", schedule_name="daily", criticality="SECONDARY",
        dependency_sqls=["select 1"],
        output_columns=[{"name": "a", "type": "INTEGER", "nullable": True}],
        node_type=NodeType.PYTHON_NODE, runtime=Runtime.PYTHON,
    )
    fields.update(overrides)
    return ManifestNode(**fields)


def _uploaded_spec(node: ManifestNode) -> dict:
    uploader = MagicMock()
    uploader.upload.return_value = "s3://x"
    PythonSpecBuilder(uploader).build(node, tenant_id="acme", release_id="rel-1", timings=_timings())
    return uploader.upload.call_args.kwargs["spec"]


def test_the_spec_carries_the_declared_reads_as_written_the_columns_and_the_config():
    """The spec is the python node's whole validation input: every declared read
    query as its contract writes it (a read of a table another node builds and a
    self-reference included), plus the declared output shape and physical layout."""
    uploader = MagicMock()
    uploader.upload.return_value = "s3://continuo/tenants/acme/candidate-sql/rel-1/candidate_test_schema.py_metrics.json"
    node = _python_node(
        dependency_sqls=[
            "select id from test_schema.users",
            "SELECT count(*) FROM test_schema.py_metrics",
        ],
        output_columns=[{"name": "id", "type": "INTEGER", "nullable": False}],
        config={"indexes": [{"columns": ["id"], "unique": True}]},
    )

    assert PythonSpecBuilder(uploader).build(node, tenant_id="acme", release_id="rel-1", timings=_timings()) is None

    called = uploader.upload.call_args.kwargs
    assert (called["tenant_id"], called["release_id"], called["unique_id"]) == ("acme", "rel-1", "test_schema.py_metrics")
    assert called["spec"] == {
        "reads": ["select id from test_schema.users", "SELECT count(*) FROM test_schema.py_metrics"],
        "output_columns": [{"name": "id", "type": "INTEGER", "nullable": False}],
        "config": {"indexes": [{"columns": ["id"], "unique": True}]},
    }


def test_the_spec_keeps_the_order_of_the_reads():
    """dependency_sqls is already ordered by read name, and the runner
    bind-checks in list order: keep it stable so the object is reproducible."""
    spec = _uploaded_spec(_python_node(dependency_sqls=["select 1 as a", "select 2 as b", "select 3 as c"]))
    assert spec["reads"] == ["select 1 as a", "select 2 as b", "select 3 as c"]


def test_a_csv_nodes_spec_includes_its_csv_source():
    """A csv node's spec carries csv_source so the runner knows to
    range-fetch the header rather than run a SELECT."""
    spec = _uploaded_spec(_python_node(
        table_name="orders_csv", dependency_sqls=[], node_type=NodeType.PYTHON_CSV,
        csv_source="s3://drops/orders.csv",
    ))
    assert spec["reads"] == []
    assert spec["csv_source"] == "s3://drops/orders.csv"


def test_a_model_nodes_spec_has_no_csv_source_key():
    assert "csv_source" not in _uploaded_spec(_python_node())


def test_the_builder_times_the_upload_without_reading_memory():
    memory = ScriptedMemoryProbe(0)
    timings = _timings(clock=FakeClock(step=1.0), memory=memory)
    PythonSpecBuilder(MagicMock()).build(_python_node(), tenant_id="acme", release_id="rel-1", timings=timings)
    upload = timings.stages[Stage.CANDIDATE_UPLOAD]
    assert (upload.runs, upload.seconds, upload.counts) == (1, 1.0, {"nodes": 1})
    assert memory.calls == 0
