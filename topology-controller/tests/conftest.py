"""The S3 stores and the Redis the tests that need one run against.

The store fixture runs a test twice: against FakeS3, and against a boto3 client of
the S3 store the environment names, which in the topology-controller-tests container
is the local stack's MinIO (S3_ENDPOINT_URL and S3_BUCKET, AWS_DEFAULT_REGION, and
AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY read through read_secret).

With S3_ENDPOINT_URL or S3_BUCKET unset the store's run is skipped, and it fails
instead when REQUIRE_TEST_DEPS is set to anything but "" or "0":
`make test-topology-controller` sets it, so CI never passes the suite without the
store's run. The store's run writes under a key prefix of its own and deletes every
key it wrote.

The real_redis fixture is the Redis TEST_REDIS_URL names, and it is skipped or fails under
the same rule. The URL carries the login of a user who may create streams, and it must name
a database other than 0 (redis://default:<password>@redis:6379/9): database 0 holds the
streams of the running stack, and the fixture deletes the streams of the component before
and after each test.
"""
import os
import uuid
from collections.abc import Iterator

import boto3
import pytest
import redis

from adapters.redis.keys import key
from config.secrets import read_secret
from streams_contract import CONSUMER_DEAD_LETTER_V1, RELEASE_PARSED_V1, RELEASE_REQUESTED_V1
from tests.fakes import FakeRedisStreams, FakeS3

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

    def key(self, name: str, *, under: str = "") -> str:
        """The key of `name` under this run's prefix, recorded so the run can delete it;
        `under` places the run's prefix in a folder of its own, such as a tenant's."""
        key = under + self._prefix + name
        self.written.append(key)
        return key

    def put(self, key: str, body: bytes, **kwargs) -> None:
        self.client.put_object(Bucket=self.bucket, Key=key, Body=body, **kwargs)

    def get(self, key: str) -> bytes:
        return self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read()


def _required() -> bool:
    """Whether a store the environment does not name fails the store's run instead of skipping it."""
    return os.environ.get(_REQUIRE_TEST_DEPS, "") not in ("", "0")


def _need(names: tuple[str, ...], without: str) -> None:
    """Skip the test, or fail it when the stores are required, unless the environment sets
    every one of names. `without` says what the test run lacks then."""
    unset = [name for name in names if not os.environ.get(name)]
    if not unset:
        return
    reason = f"{' and '.join(unset)} {'is' if len(unset) == 1 else 'are'} not set, so {without}"
    if _required():
        pytest.fail(f"{_REQUIRE_TEST_DEPS} is set and {reason}")
    pytest.skip(reason)


def _s3_store() -> Iterator[Store]:
    _need(("S3_ENDPOINT_URL", "S3_BUCKET"), "no S3 store holds FakeS3 to its answers")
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


@pytest.fixture
def s3_store() -> Iterator[Store]:
    """The S3 store the environment names, alone, for a test FakeS3 cannot serve."""
    yield from _s3_store()


@pytest.fixture
def real_redis() -> Iterator[redis.Redis]:
    """A client of the Redis the environment names, holding none of the component's streams."""
    _need(("TEST_REDIS_URL",), "no Redis answers the test")
    client = redis.from_url(os.environ["TEST_REDIS_URL"])
    if not client.get_connection_kwargs().get("db"):
        pytest.fail("TEST_REDIS_URL names database 0, which holds the running stack's streams: name another one")
    streams = [key(name) for name in (RELEASE_REQUESTED_V1, RELEASE_PARSED_V1, CONSUMER_DEAD_LETTER_V1)]
    client.delete(*streams)
    try:
        yield client
    finally:
        client.delete(*streams)
        client.close()


@pytest.fixture(params=["fake-redis", "redis"])
def redis_streams(request):
    """Runs a test twice: over FakeRedisStreams, and over the Redis the environment names."""
    return FakeRedisStreams() if request.param == "fake-redis" else request.getfixturevalue("real_redis")
