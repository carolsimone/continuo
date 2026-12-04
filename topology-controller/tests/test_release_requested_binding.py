"""The release.requested:v1 wire message is decoded and validated by the
adapter, not the composition root. Every malformed message raises the permanent
error the consumer dead-letters at once; a well-formed one parses into the
value the use case consumes."""

import json
from pathlib import Path

import pytest

from adapters.redis.error_class import ErrorClass, classify
from adapters.redis.release_requested_binding import ReleaseRequested, parse_release_requested
from domain.model import ManifestKind, ManifestRequest
from service.errors import PermanentMessageError
from streams_contract import RELEASE_REQUESTED_V1

_DEFAULT_BUCKET = "default-bucket"


def _fields(payload: dict) -> dict:
    return {b"payload": json.dumps(payload).encode()}


def test_a_well_formed_payload_parses_into_a_release_requested():
    got = parse_release_requested(
        _fields({
            "release_id": "rel-77",
            "manifest_keys": [
                {"project": "service-1", "s3_uri": "s3://continuo/service-1/rel-77/manifest.json"},
                {"project": "service-2", "s3_uri": "s3://continuo/service-2/rel-77/manifest.json"},
            ],
        }),
        _DEFAULT_BUCKET,
    )

    assert got == ReleaseRequested(
        release_id="rel-77",
        requests=[
            ManifestRequest(project="service-1", key="service-1/rel-77/manifest.json"),
            ManifestRequest(project="service-2", key="service-2/rel-77/manifest.json"),
        ],
        bucket="continuo",
    )


def test_the_payload_field_is_read_under_a_str_key_too():
    got = parse_release_requested(
        {"payload": json.dumps({
            "release_id": "r",
            "manifest_keys": [{"project": "s", "s3_uri": "s3://b/s/r/manifest.json"}],
        })},
        _DEFAULT_BUCKET,
    )

    assert got.release_id == "r"
    assert got.bucket == "b"


def test_an_empty_manifest_list_falls_back_to_the_default_bucket():
    got = parse_release_requested(_fields({"release_id": "r", "manifest_keys": []}), _DEFAULT_BUCKET)

    assert got == ReleaseRequested(release_id="r", requests=[], bucket=_DEFAULT_BUCKET)


def test_the_object_key_loses_the_trailing_slash_a_prefix_uri_gains():
    got = parse_release_requested(
        _fields({
            "release_id": "r",
            "manifest_keys": [{"project": "s", "s3_uri": "s3://b/s/r/dir"}],
        }),
        _DEFAULT_BUCKET,
    )

    assert [r.key for r in got.requests] == ["s/r/dir"]


def test_kind_defaults_to_dbt_and_is_threaded_when_present():
    """release-controller does not send kind yet, so an entry without it must
    parse as dbt; an entry that carries it must reach the source verbatim."""
    got = parse_release_requested(
        _fields({
            "release_id": "rel-1",
            "manifest_keys": [
                {"project": "service-1", "s3_uri": "s3://continuo/service-1/rel-1/manifest.json"},
                {"project": "marketing-py", "kind": "python",
                 "s3_uri": "s3://continuo/marketing-py/rel-1/odcs-bundle.json"},
            ],
        }),
        _DEFAULT_BUCKET,
    )

    assert [(r.project, r.kind) for r in got.requests] == [
        ("service-1", ManifestKind.DBT), ("marketing-py", ManifestKind.PYTHON),
    ]


def test_the_ontology_kind_reaches_the_source_verbatim():
    got = parse_release_requested(
        _fields({
            "release_id": "rel-1",
            "manifest_keys": [
                {"project": "company-ontology", "kind": "ontology",
                 "s3_uri": "s3://continuo/company-ontology/rel-1/ontology.yaml"},
            ],
        }),
        _DEFAULT_BUCKET,
    )

    assert [(r.project, r.key, r.kind) for r in got.requests] == [
        ("company-ontology", "company-ontology/rel-1/ontology.yaml", ManifestKind.ONTOLOGY),
    ]


def test_an_explicitly_empty_kind_is_not_defaulted_to_dbt():
    """Only an absent kind defaults. A producer that set the field to "" chose a
    value, and it is not a kind this build can parse — passing it through lets
    the handler report it as a permanent invalid_artifact failure. Defaulting it
    would parse another kind's artifact with the dbt parser and misreport it as
    an unreadable manifest, pointing the operator at the wrong artifact."""
    got = parse_release_requested(
        _fields({
            "release_id": "rel-1",
            "manifest_keys": [
                {"project": "service-1", "kind": "",
                 "s3_uri": "s3://continuo/service-1/rel-1/manifest.json"},
            ],
        }),
        _DEFAULT_BUCKET,
    )

    assert [r.kind for r in got.requests] == [""]


def test_image_tags_are_parsed_when_present():
    """release-controller assembles one image tag per project when it activates
    the release; the handler joins them onto the nodes."""
    got = parse_release_requested(
        _fields({
            "release_id": "rel-1",
            "manifest_keys": [],
            "image_tags": {"service-1": "reg/service-1:abc", "service-2": "reg/service-2:def"},
        }),
        _DEFAULT_BUCKET,
    )

    assert got.image_tags == {"service-1": "reg/service-1:abc", "service-2": "reg/service-2:def"}


@pytest.mark.parametrize("payload", [
    {"release_id": "r", "manifest_keys": []},
    {"release_id": "r", "manifest_keys": [], "image_tags": None},
], ids=["absent", "null"])
def test_absent_or_null_image_tags_parse_as_none(payload):
    """No tags is not malformed: the handler turns it into a rejected release
    the operator sees, rather than a dead letter that leaves it parsing."""
    assert parse_release_requested(_fields(payload), _DEFAULT_BUCKET).image_tags is None


def test_image_digests_are_parsed_when_present():
    """A project whose release named its image's digest carries it beside its
    tag; the handler joins it onto the project's nodes."""
    digest = "sha256:" + "ab12" * 16
    got = parse_release_requested(
        _fields({
            "release_id": "rel-1",
            "manifest_keys": [],
            "image_tags": {"service-1": "abc", "service-2": "def"},
            "image_digests": {"service-1": digest},
        }),
        _DEFAULT_BUCKET,
    )

    assert got.image_digests == {"service-1": digest}


@pytest.mark.parametrize("payload", [
    {"release_id": "r", "manifest_keys": [], "image_tags": {}},
    {"release_id": "r", "manifest_keys": [], "image_tags": {}, "image_digests": None},
], ids=["absent", "null"])
def test_absent_or_null_image_digests_parse_as_no_digest(payload):
    """A release-controller that names no digest leaves every image named by
    its tag."""
    assert parse_release_requested(_fields(payload), _DEFAULT_BUCKET).image_digests == {}


def test_an_empty_image_tags_object_is_kept_as_an_empty_mapping():
    got = parse_release_requested(
        _fields({"release_id": "r", "manifest_keys": [], "image_tags": {}}), _DEFAULT_BUCKET,
    )

    assert got.image_tags == {}


_MALFORMED_PAYLOADS = {
    "missing payload": {},
    "invalid json": {b"payload": b"not json {{{"},
    "missing release_id": {b"payload": json.dumps({"manifest_keys": []}).encode()},
    "missing manifest_keys": {b"payload": json.dumps({"release_id": "x"}).encode()},
    "entry without project": {b"payload": json.dumps({
        "release_id": "x",
        "manifest_keys": [{"s3_uri": "s3://continuo/s1/x/manifest.json"}],
    }).encode()},
    "entry with an invalid s3_uri": {b"payload": json.dumps({
        "release_id": "x",
        "manifest_keys": [{"project": "s1", "s3_uri": "http://continuo/s1/x/manifest.json"}],
    }).encode()},
    "entry without s3_uri": {b"payload": json.dumps({
        "release_id": "x",
        "manifest_keys": [{"project": "s1"}],
    }).encode()},
    "entry with a non-string s3_uri": {b"payload": json.dumps({
        "release_id": "x",
        "manifest_keys": [{"project": "s1", "s3_uri": 42}],
    }).encode()},
    "entry with a non-string project": {b"payload": json.dumps({
        "release_id": "x",
        "manifest_keys": [{"project": ["s1"], "s3_uri": "s3://continuo/s1/x/manifest.json"}],
    }).encode()},
    "entry that is not an object": {b"payload": json.dumps({
        "release_id": "x",
        "manifest_keys": ["s3://continuo/s1/x/manifest.json"],
    }).encode()},
    "payload that is a JSON array": {b"payload": b"[1, 2]"},
    "payload that is a JSON string": {b"payload": b'"release"'},
    "payload that is JSON null": {b"payload": b"null"},
    "manifest_keys that is not iterable": {b"payload": json.dumps({
        "release_id": "x", "manifest_keys": 5,
    }).encode()},
    "manifest_keys that is an object": {b"payload": json.dumps({
        "release_id": "x", "manifest_keys": {"project": "s1"},
    }).encode()},
    "release_id that is not a string": {b"payload": json.dumps({
        "release_id": 7, "manifest_keys": [],
    }).encode()},
    "payload that is not UTF-8": {b"payload": b"\xff\xfe{}"},
    "image_tags that is a list": {b"payload": json.dumps({
        "release_id": "x", "manifest_keys": [], "image_tags": ["reg/s1:abc"],
    }).encode()},
    "image_tags with a non-string tag": {b"payload": json.dumps({
        "release_id": "x", "manifest_keys": [], "image_tags": {"s1": 7},
    }).encode()},
    "image_digests that is a list": {b"payload": json.dumps({
        "release_id": "x", "manifest_keys": [], "image_tags": {}, "image_digests": ["sha256:00"],
    }).encode()},
    "image_digests that is an empty list": {b"payload": json.dumps({
        "release_id": "x", "manifest_keys": [], "image_tags": {}, "image_digests": [],
    }).encode()},
    "image_digests with a non-string digest": {b"payload": json.dumps({
        "release_id": "x", "manifest_keys": [], "image_tags": {}, "image_digests": {"s1": 7},
    }).encode()},
    "entries spanning buckets": {b"payload": json.dumps({
        "release_id": "x",
        "manifest_keys": [
            {"project": "s1", "s3_uri": "s3://bucket-a/s1/x/manifest.json"},
            {"project": "s2", "s3_uri": "s3://bucket-b/s2/x/manifest.json"},
        ],
    }).encode()},
}


@pytest.mark.parametrize("fields", _MALFORMED_PAYLOADS.values(), ids=_MALFORMED_PAYLOADS.keys())
def test_malformed_release_requested_is_a_permanent_error(fields):
    """No redelivery can repair a malformed payload, so the parser raises the
    error the consumer dead-letters at once."""
    with pytest.raises(PermanentMessageError) as raised:
        parse_release_requested(fields, _DEFAULT_BUCKET)
    assert classify(raised.value) is ErrorClass.PERMANENT


@pytest.mark.parametrize("fields", _MALFORMED_PAYLOADS.values(), ids=_MALFORMED_PAYLOADS.keys())
def test_every_error_message_names_the_stream_through_the_contract_constant(fields):
    """The message lands in the dead letter's error field, so it must carry the
    stream name the contract declares now, not a spelling that can go stale."""
    with pytest.raises(PermanentMessageError) as raised:
        parse_release_requested(fields, _DEFAULT_BUCKET)
    assert str(raised.value).startswith(f"{RELEASE_REQUESTED_V1} ")


@pytest.mark.parametrize("fields, fragment", [
    ({}, "missing payload"),
    ({b"payload": b"not json {{{"}, "not valid JSON"),
    ({b"payload": json.dumps({"manifest_keys": []}).encode()}, "missing release_id or manifest_keys"),
    ({b"payload": json.dumps({"release_id": "x"}).encode()}, "missing release_id or manifest_keys"),
    ({b"payload": json.dumps({
        "release_id": "x",
        "manifest_keys": [{"s3_uri": "s3://continuo/s1/x/manifest.json"}],
    }).encode()}, "missing or empty 'project' field"),
    ({b"payload": b"\xff\xfe{}"}, "not valid UTF-8"),
])
def test_the_message_says_what_is_wrong_with_the_payload(fields, fragment):
    with pytest.raises(PermanentMessageError, match=fragment):
        parse_release_requested(fields, _DEFAULT_BUCKET)


_FIXTURES = Path(__file__).parent / "fixtures"


def _release_requested_fixture(name: str) -> dict:
    return json.loads((_FIXTURES / name).read_text(encoding="utf-8"))["payload"]


def test_the_payload_release_controller_writes_parses_into_a_release_requested():
    """release_requested_v1.json is the payload release-controller's Go test
    renders from its input; this decodes the identical copy."""
    payload = _release_requested_fixture("release_requested_v1.json")

    got = parse_release_requested(_fields(payload), _DEFAULT_BUCKET)

    assert got == ReleaseRequested(
        release_id=payload["release_id"],
        requests=[
            ManifestRequest(project="service-1", key="service-1/rel-2026-10-28-0001/manifest.json", kind=ManifestKind.DBT),
            ManifestRequest(
                project="service-py", key="service-py/rel-2026-10-28-0001/odcs-bundle.json",
                kind=ManifestKind.PYTHON),
        ],
        bucket="continuo",
        image_tags={"service-1": "0.16.0", "service-py": "0.16.0"},
        image_digests={"service-1": "sha256:" + "3c9a" * 16},
    )


def test_the_empty_payload_release_controller_writes_parses_into_the_default_bucket():
    payload = _release_requested_fixture("release_requested_v1_empty.json")

    got = parse_release_requested(_fields(payload), _DEFAULT_BUCKET)

    assert got == ReleaseRequested(
        release_id=payload["release_id"], requests=[], bucket=_DEFAULT_BUCKET, image_tags={}, image_digests={},
    )
