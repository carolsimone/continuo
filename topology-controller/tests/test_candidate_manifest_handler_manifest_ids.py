"""Each dbt node of the topology names where its compiled code is.

The compile Job stores each dbt node's compiled SQL beside its project's manifest,
named by the node's id in that manifest. The topology artifact carries both facts, so
release-controller can name the object a node's validation Job reads.
"""
from pathlib import Path
from unittest.mock import MagicMock

from domain.model import ManifestFile, Runtime
from service.candidate_artifacts import DbtSqlArtifactBuilder, PythonSpecArtifactBuilder
from tests.fakes import RecordingArtifactWriter, dispatch_handler, make_uploader, source_of
from tests.odcs_fixtures import bundle_file, demo_nodes

FIXTURES = Path(__file__).parent / "fixtures"


def _artifact_nodes(*files) -> dict[str, dict]:
    writer = RecordingArtifactWriter()
    publisher = MagicMock()
    builders = {
        Runtime.DBT: DbtSqlArtifactBuilder(make_uploader()),
        Runtime.PYTHON: PythonSpecArtifactBuilder(make_uploader("s3://x.json")),
    }
    dispatch_handler(
        source_of(*files), publisher, artifact_builders=builders, artifact_writer=writer,
    ).handle(release_id="rel-2")
    assert publisher.publish_ok.call_count == 1, publisher.publish_failed.call_args_list
    return {node["unique_id"]: node for node in writer.writes[0]["nodes"]}


def test_a_dbt_node_names_its_manifest_id_and_the_release_that_wrote_its_manifest():
    nodes = _artifact_nodes(ManifestFile(
        path=str(FIXTURES / "manifest_with_test.json"), declared_project="service-1", release_id="rel-1",
    ))

    model = next(n for n in nodes.values() if n["node_type"] == "dbt-model")
    test = next(n for n in nodes.values() if n["node_type"] == "dbt-test")
    assert (model["manifest_unique_id"], model["manifest_release_id"]) == ("model.service-1.users", "rel-1")
    assert (test["manifest_unique_id"], test["manifest_release_id"]) == (
        "test.service-1.not_null_users_id.9f3a1b2c", "rel-1",
    )


def test_a_python_node_names_no_manifest_id(tmp_path):
    nodes = _artifact_nodes(bundle_file(tmp_path, demo_nodes()))

    assert nodes
    assert all("manifest_unique_id" not in n and "manifest_release_id" not in n for n in nodes.values())
