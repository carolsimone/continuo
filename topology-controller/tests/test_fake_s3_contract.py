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
import os
import uuid
from collections.abc import Iterator

import boto3
import botocore.exceptions
import pytest

from config.secrets import read_secret
from tests.fakes import FakeS3

_REQUIRE_TEST_DEPS = "REQUIRE_TEST_DEPS"

# The bucket the FakeS3 run writes in: FakeS3 holds any bucket.
_FAKE_BUCKET = "continuo"


class Store:
    """A client of one S3 store, the bucket the cases write in, and every key they wrote."""

    def __init__(self, client, bucket: str) -> None:
        self.client = client
        self.bucket = bucket
        self.written: list[str] = []
        self._prefix = f"tests/fake-s3-contract/{uuid.uuid4().hex}/"

    def key(self, name: str) -> str:
        """The key of `name` under this run's prefix, recorded so the run can delete it."""
        key = self._prefix + name
        self.written.append(key)
        return key

    def put(self, key: str, body: bytes, **kwargs) -> None:
        self.client.put_object(Bucket=self.bucket, Key=key, Body=body, **kwargs)

    def get(self, key: str) -> bytes:
        return self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read()


def _required() -> bool:
    """Whether a store the environment does not name fails the store's run instead of skipping it."""
    return os.environ.get(_REQUIRE_TEST_DEPS, "") not in ("", "0")


def _s3_store() -> Iterator[Store]:
    unset = [name for name in ("S3_ENDPOINT_URL", "S3_BUCKET") if not os.environ.get(name)]
    if unset:
        verb = "is" if len(unset) == 1 else "are"
        reason = f"{' and '.join(unset)} {verb} not set, so no S3 store holds FakeS3 to its answers"
        if _required():
            pytest.fail(f"{_REQUIRE_TEST_DEPS} is set and {reason}")
        pytest.skip(reason)
    client = boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT_URL"],
        aws_access_key_id=read_secret("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=read_secret("AWS_SECRET_ACCESS_KEY"),
        region_name=os.environ.get("AWS_DEFAULT_REGION") or None,
    )
    store = Store(client, os.environ["S3_BUCKET"])
    try:
        yield store
    finally:
        for key in store.written:
            client.delete_object(Bucket=store.bucket, Key=key)


@pytest.fixture(params=["fake-s3", "s3-store"])
def store(request) -> Iterator[Store]:
    if request.param == "fake-s3":
        yield Store(FakeS3(), _FAKE_BUCKET)
    else:
        yield from _s3_store()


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
