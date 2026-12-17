"""continuo sealed object v1, held to Go's by the shared test vectors.

tests/fixtures/sealed_object_vectors.json is a copy of the file
pkg/objectstore/sealed's Go tests write and read (testdata/), kept identical
by TestSharedFixtures_PythonCopiesAreIdentical: each vector here must seal to the exact bytes Go
sealed, open to its plaintext, and each refused vector must be refused.
"""

import base64
import hashlib
import json
import pathlib
import random

import pytest

from adapters.sealed_object import (
    HEADER_BYTES,
    SEGMENT_BYTES,
    SEGMENT_PLAIN_BYTES,
    NotATenantKey,
    SealedObjects,
    Unreadable,
    is_sealed_key,
    plain_size,
    sealed_size,
    tenant_of,
)

SEALED_KEYS = json.loads((pathlib.Path(__file__).parent / "fixtures" / "sealed_keys_v1.json").read_text())
VECTORS = json.loads((pathlib.Path(__file__).parent / "fixtures" / "sealed_object_vectors.json").read_text())
ACME_LOG = "tenants/acme/logs/task-executions/sales/analytics/fct_orders/d1.log"


def pattern(n: int) -> bytes:
    return bytes(i % 251 for i in range(n))


def keys_of(b: int) -> SealedObjects:
    return SealedObjects(bytes([b]) * 32)


@pytest.mark.parametrize("vector", VECTORS["sealed"], ids=lambda v: v["name"])
def test_each_vector_seals_to_the_bytes_go_sealed_and_opens_to_its_plaintext(vector):
    keys = SealedObjects.from_base64(VECTORS["install_key"])
    sealed = keys.seal(
        vector["key"],
        pattern(vector["plain_size"]),
        salt=bytes.fromhex(vector["salt"]),
        nonce_prefix=bytes.fromhex(vector["nonce_prefix"]),
    )
    assert hashlib.sha256(sealed).hexdigest() == vector["sealed_sha256"]
    assert len(sealed) == vector["sealed_size"]
    if "sealed" in vector:
        assert sealed == base64.b64decode(vector["sealed"])
    assert keys.open(vector["key"], sealed) == pattern(vector["plain_size"])


@pytest.mark.parametrize("vector", VECTORS["refused"], ids=lambda v: v["name"])
def test_each_refused_vector_is_refused(vector):
    keys = SealedObjects.from_base64(vector.get("install_key") or VECTORS["install_key"])
    with pytest.raises(Unreadable):
        keys.open(vector["key"], base64.b64decode(vector["sealed"]))


@pytest.mark.parametrize("size", [0, 1, SEGMENT_PLAIN_BYTES, SEGMENT_PLAIN_BYTES + 1, 3 * SEGMENT_PLAIN_BYTES - 7, 5 << 20])
def test_a_sealed_file_reads_back_as_its_bytes(size):
    keys = keys_of(1)
    plain = random.Random(size).randbytes(size)
    sealed = keys.seal(ACME_LOG, plain)
    assert keys.open(ACME_LOG, sealed) == plain
    assert len(sealed) == sealed_size(size)
    assert plain_size(len(sealed)) == size
    if size >= 32:
        assert plain[:32] not in sealed


def test_swapped_or_dropped_segments_are_refused():
    keys = keys_of(1)
    sealed = keys.seal(ACME_LOG, random.Random(3).randbytes(3 * SEGMENT_PLAIN_BYTES + 10))
    body = sealed[HEADER_BYTES:]
    first, second, rest = body[:SEGMENT_BYTES], body[SEGMENT_BYTES : 2 * SEGMENT_BYTES], body[2 * SEGMENT_BYTES :]
    with pytest.raises(Unreadable):
        keys.open(ACME_LOG, sealed[:HEADER_BYTES] + second + first + rest)
    with pytest.raises(Unreadable):
        keys.open(ACME_LOG, sealed[:HEADER_BYTES] + first + rest)
    with pytest.raises(Unreadable):
        keys.open(ACME_LOG, sealed[: HEADER_BYTES + 3 * SEGMENT_BYTES])


@pytest.mark.parametrize("key", ["logs/task-executions/x.log", "tenants/", "tenants//x.log", "tenants/acme", "tenants/acme/", ""])
def test_only_a_key_in_a_tenants_folder_is_sealed(key):
    keys = keys_of(1)
    with pytest.raises(NotATenantKey):
        keys.seal(key, b"x")
    with pytest.raises(NotATenantKey):
        keys.open(key, b"x")


def test_the_tenant_is_read_from_the_key():
    assert tenant_of(ACME_LOG) == "acme"


@pytest.mark.parametrize("encoded", ["", "AQEB", "not base64!", base64.b64encode(bytes(33)).decode()])
def test_the_install_key_is_thirty_two_bytes(encoded):
    with pytest.raises(ValueError):
        SealedObjects.from_base64(encoded)


@pytest.mark.parametrize("case", SEALED_KEYS, ids=lambda c: c["key"] or "empty")
def test_only_the_files_of_a_tenants_sealed_folders_are_sealed(case):
    """The rule pkg/tenantfiles.Sealed follows: the fixture is a copy of the one its
    Go test reads."""
    assert is_sealed_key(case["key"]) is case["sealed"]
