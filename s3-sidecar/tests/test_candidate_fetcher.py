"""Unit tests for candidate_fetcher.main: staging the file a validation Job reads.

No S3 access required: boto3 is patched with a MagicMock.
"""
import io
from unittest import mock

import botocore.exceptions
import pytest

import candidate_fetcher  # pythonpath="." (sidecar root) in pyproject
import s3_common

URI = "s3://continuo/svc/rel-1/compiled/model.svc.orders.sql"


def _env(monkeypatch, tmp_path, uri=URI):
    dest = tmp_path / "candidate" / "compiled.sql"
    term = tmp_path / "term"
    monkeypatch.setenv("CANDIDATE_OBJECT_URI", uri)
    monkeypatch.setenv("CANDIDATE_DEST", str(dest))
    monkeypatch.setattr(candidate_fetcher, "TERMINATION_LOG", str(term))
    return dest, term


def _client(monkeypatch, get_object):
    fake = mock.MagicMock()
    fake.get_object.side_effect = get_object
    monkeypatch.setattr(s3_common.boto3, "client", lambda *a, **k: fake)
    return fake


def test_stages_the_object_at_the_destination(tmp_path, monkeypatch):
    dest, _ = _env(monkeypatch, tmp_path)
    fake = _client(monkeypatch, lambda **_: {"Body": io.BytesIO(b'select 1 from "analytics"."orders"')})

    candidate_fetcher.main()

    fake.get_object.assert_called_once_with(Bucket="continuo", Key="svc/rel-1/compiled/model.svc.orders.sql")
    assert dest.read_bytes() == b'select 1 from "analytics"."orders"'


def test_a_missing_object_fails_naming_it_and_how_to_store_it(tmp_path, monkeypatch):
    _, term = _env(monkeypatch, tmp_path)
    missing = botocore.exceptions.ClientError({"Error": {"Code": "NoSuchKey", "Message": "nope"}}, "GetObject")

    def _raise(**_):
        raise missing

    _client(monkeypatch, _raise)

    with pytest.raises(SystemExit) as exc:
        candidate_fetcher.main()

    assert exc.value.code == candidate_fetcher.EXIT_MISSING
    message = term.read_text()
    assert message.startswith("candidate_object_missing: ")
    assert URI in message
    assert "release the project again" in message


def test_a_failed_read_fails_the_job(tmp_path, monkeypatch):
    _, term = _env(monkeypatch, tmp_path)

    def _raise(**_):
        raise botocore.exceptions.EndpointConnectionError(endpoint_url="http://minio:9000")

    _client(monkeypatch, _raise)

    with pytest.raises(SystemExit) as exc:
        candidate_fetcher.main()

    assert exc.value.code == candidate_fetcher.EXIT_FETCH
    assert term.read_text().startswith("candidate_fetch_failed: ")


@pytest.mark.parametrize("uri", ["", "not-an-s3-uri", "s3://bucket-only"])
def test_a_missing_or_malformed_setting_fails_the_job(tmp_path, monkeypatch, uri):
    _env(monkeypatch, tmp_path, uri=uri)

    with pytest.raises(SystemExit) as exc:
        candidate_fetcher.main()

    assert exc.value.code == candidate_fetcher.EXIT_CONFIG


def test_a_destination_that_cannot_be_written_fails_naming_it(tmp_path, monkeypatch):
    blocker = tmp_path / "candidate"
    blocker.write_text("a file where the folder should be")
    dest = blocker / "compiled.sql"
    term = tmp_path / "term"
    monkeypatch.setenv("CANDIDATE_OBJECT_URI", URI)
    monkeypatch.setenv("CANDIDATE_DEST", str(dest))
    monkeypatch.setattr(candidate_fetcher, "TERMINATION_LOG", str(term))
    _client(monkeypatch, lambda **_: {"Body": io.BytesIO(b"select 1")})

    with pytest.raises(SystemExit) as exc:
        candidate_fetcher.main()

    assert exc.value.code == candidate_fetcher.EXIT_STAGE
    message = term.read_text()
    assert message.startswith("candidate_stage_failed: ")
    assert str(dest) in message
