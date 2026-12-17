import json
from unittest.mock import MagicMock

from adapters.candidate_spec_uploader import CandidateSpecUploader
from adapters.sealed_object import SealedObjects

_OBJECTS = SealedObjects(bytes([9]) * 32)


def test_uploads_the_spec_under_the_shared_candidate_prefix():
    """The spec lives under the release's candidate prefix, in its tenant's folder, on
    purpose: release-controller's retention job and the bucket lifecycle rule both prune
    by that prefix."""
    s3 = MagicMock()
    uri = CandidateSpecUploader(s3, "continuo", _OBJECTS).upload(
        tenant_id="acme", release_id="rel-1", unique_id="test_schema.py_metrics",
        spec={"reads": ["select 1"], "output_columns": [], "config": {}},
    )

    assert uri == "s3://continuo/tenants/acme/candidate-sql/rel-1/candidate_test_schema.py_metrics.json"
    kwargs = s3.put_object.call_args.kwargs
    assert kwargs["Key"] == "tenants/acme/candidate-sql/rel-1/candidate_test_schema.py_metrics.json"
    assert json.loads(_OBJECTS.open(kwargs["Key"], kwargs["Body"]).decode()) == {
        "reads": ["select 1"], "output_columns": [], "config": {},
    }, "the spec is stored sealed with the tenant's key"
    assert b"select 1" not in kwargs["Body"]


def test_the_serialized_body_is_deterministic():
    """Two uploads of equal content serialize to identical text; each is sealed
    with a salt of its own."""
    s3 = MagicMock()
    uploader = CandidateSpecUploader(s3, "continuo", _OBJECTS)
    spec_a = {"config": {"b": 1, "a": 2}, "reads": ["x"], "output_columns": []}
    spec_b = {"reads": ["x"], "output_columns": [], "config": {"a": 2, "b": 1}}

    uploader.upload(tenant_id="acme", release_id="r", unique_id="s.t", spec=spec_a)
    first = s3.put_object.call_args.kwargs
    uploader.upload(tenant_id="acme", release_id="r", unique_id="s.t", spec=spec_b)
    second = s3.put_object.call_args.kwargs

    assert _OBJECTS.open(second["Key"], second["Body"]) == _OBJECTS.open(first["Key"], first["Body"])
