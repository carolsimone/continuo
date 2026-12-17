"""FakeS3 answers the calls of the S3 adapters as a real S3 store answers them.

Each case runs twice with the same assertions: against FakeS3, and against a boto3
client of the S3 store the environment names, which in the topology-controller
container is the local stack's MinIO (S3_ENDPOINT_URL and S3_BUCKET, AWS_DEFAULT_REGION,
and AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY read through read_secret).

With S3_ENDPOINT_URL or S3_BUCKET unset the store's run is skipped, and it fails
instead when REQUIRE_TEST_DEPS is set to anything but "" or "0":
`make test-topology-controller` sets it, so CI never passes the suite without the
store's run. The store's run writes under a key prefix of its own and deletes every
key it wrote.
"""

import botocore.exceptions
import pytest


def _error(raised: pytest.ExceptionInfo) -> tuple[str, int]:
    """The code and the HTTP status of a ClientError."""
    response = raised.value.response
    return response["Error"]["Code"], response["ResponseMetadata"]["HTTPStatusCode"]


def test_a_missing_key_answers_no_such_key(store):
    with pytest.raises(botocore.exceptions.ClientError) as raised:
        store.get(store.key("missing"))

    assert _error(raised) == ("NoSuchKey", 404)


def test_a_put_then_a_get_returns_the_body(store):
    key = store.key("object")

    store.put(key, b"the body", ContentType="application/json")

    assert store.get(key) == b"the body"


def test_a_put_on_a_key_that_holds_an_object_replaces_its_body(store):
    key = store.key("rewritten")
    store.put(key, b"first", ContentType="application/gzip")

    store.put(key, b"second", ContentType="application/gzip")

    assert store.get(key) == b"second"


def test_a_conditional_put_on_a_key_that_holds_an_object_answers_412_and_stores_nothing(store):
    key = store.key("created-once")
    store.put(key, b"first", ContentType="application/gzip", IfNoneMatch="*")

    with pytest.raises(botocore.exceptions.ClientError) as raised:
        store.put(key, b"second", ContentType="application/gzip", IfNoneMatch="*")

    assert _error(raised) == ("PreconditionFailed", 412)
    assert store.get(key) == b"first"


def test_a_download_writes_the_objects_body_to_the_file(store, tmp_path):
    key = store.key("downloaded")
    store.put(key, b"the downloaded body")
    path = tmp_path / "object"

    store.client.download_file(store.bucket, key, str(path))

    assert path.read_bytes() == b"the downloaded body"


def test_a_download_of_a_missing_key_answers_not_found(store, tmp_path):
    with pytest.raises(botocore.exceptions.ClientError) as raised:
        store.client.download_file(store.bucket, store.key("missing"), str(tmp_path / "object"))

    assert _error(raised)[1] == 404
