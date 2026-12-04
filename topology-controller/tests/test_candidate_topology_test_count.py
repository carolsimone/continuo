import json
from pathlib import Path
from unittest.mock import MagicMock, create_autospec

from adapters.redis.error_class import is_infrastructure
from config.config import _SYSTEM_RELATIONS
from domain.model import ManifestFile, Runtime
from service.candidate_artifacts import DbtSqlArtifactBuilder
from service.candidate_manifest_handler import CandidateManifestHandler
from service.contract_validation import ContractValidator
from service.ports import ManifestSourcePort
from tests.fakes import FakeClock, RecordingArtifactWriter, RecordingContractBundleWriter, ScriptedMemoryProbe


def _write(tmp_path, manifest: dict) -> str:
    p = tmp_path / "manifest.json"
    p.write_text(json.dumps(manifest))
    return str(p)


def _model(name):
    return {
        "resource_type": "model", "name": name, "schema": "analytics",
        "fqn": ["svc_a", name], "tags": ["daily"], "original_file_path": f"models/{name}.sql",
        "config": {"materialized": "table", "meta": {"owner": "team@x.com"}},
        "checksum": {"checksum": "abc"}, "compiled_code": "select 1",
    }


def _test(name, *, attached=None, targets):
    return {
        "resource_type": "test", "name": name, "schema": "analytics_dbt_test__audit",
        "fqn": ["svc_a", name], "attached_node": attached,
        "depends_on": {"nodes": targets, "macros": []},
        "original_file_path": "models/schema.yml", "config": {},
        "checksum": {"checksum": ""}, "compiled_code": "select 1",
    }


def test_candidate_topology_carries_test_count(tmp_path):
    """The node dict published into the candidate topology carries test_count,
    forwarding the count resolved by parse_manifest (task 1) so downstream
    projects (release-controller, catalog) can consume it. Each tracked
    data test is itself published as a dbt-test node alongside the model it
    tests, so the topology holds three entries: the model plus its two data
    tests. Its unit test adds to test_count and publishes no node."""
    manifest = {"macros": {}, "nodes": {
        "model.svc_a.orders": _model("orders"),
        # generic test attached via attached_node
        "test.svc_a.not_null_orders_id": _test(
            "not_null_orders_id", attached="model.svc_a.orders", targets=["model.svc_a.orders"],
        ),
        # singular test attached via depends_on only
        "test.svc_a.assert_orders_positive": _test(
            "assert_orders_positive", targets=["model.svc_a.orders"],
        ),
    }, "unit_tests": {
        # a unit test counts toward its model but is published as no node of its own
        "unit_test.svc_a.orders_one": {
            "unique_id": "unit_test.svc_a.orders_one", "resource_type": "unit_test", "checksum": "cd" * 32,
            "depends_on": {"macros": [], "nodes": ["model.svc_a.orders"]},
        },
    }}

    source = create_autospec(ManifestSourcePort)
    source.list_manifests.return_value = [
        ManifestFile(path=_write(tmp_path, manifest), image_tag="")
    ]
    publisher = MagicMock()
    uploader = MagicMock()
    uploader.upload.return_value = ""
    bundle_uploader = MagicMock()
    bundle_uploader.upload.return_value = ""
    writer = RecordingArtifactWriter()

    handler = CandidateManifestHandler(
        source=source, publisher=publisher, bundle_uploader=bundle_uploader,
        artifact_writer=writer, contract_bundle_writer=RecordingContractBundleWriter(),
        is_infrastructure_error=is_infrastructure,
        artifact_builders={Runtime.DBT: DbtSqlArtifactBuilder(uploader)},
        dialect="postgres",
        system_relations=_SYSTEM_RELATIONS["postgres"],
        image_tags={}, image_digests={},
        clock=FakeClock(), memory=ScriptedMemoryProbe(0), validator=ContractValidator(),
        ontology_enabled=False,
    )
    handler.handle(release_id="rel-1")

    publisher.publish_ok.assert_called_once()
    topology = writer.nodes
    assert len(topology) == 3
    by_id = {n["unique_id"]: n for n in topology}
    assert by_id["analytics.orders"]["test_count"] == 3
    tests = [n for n in topology if n["node_type"] == "dbt-test"]
    assert len(tests) == 2
    assert all(t["test_count"] == 0 for t in tests)
