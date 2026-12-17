"""continuo sealed object v1: a tenant's files, encrypted with its own key.

The format is pkg/objectstore/sealed's (Go), and the shared test vectors
(tests/fixtures/sealed_object_vectors.json) hold both to the same bytes. An object is a header and then segments:

    header   b"CSO1" | segment size, big-endian uint32 | salt (32) | nonce prefix (7)   47 bytes
    segment  AES-256-GCM(file key, nonce = prefix | index, big-endian uint32 | last, plaintext, AAD = header)

Every segment is SEGMENT_BYTES of ciphertext (SEGMENT_PLAIN_BYTES of plaintext
and a 16-byte tag) but the last, which is shorter or as long, and is the only
one whose last byte of nonce is 1; an empty file is one empty last segment.
The tenant key is HKDF-SHA256 of the install key with the tenant in its info,
and the file key HKDF-SHA256 of the tenant key with the object's salt and its
key (never its bucket) in its info. Only a key in a tenant's folder,
tenants/<tenant>/<rest>, is sealed.

dbt/dbt_upload/sealed_object.py is a copy of this file, which
TestSealedObjectPythonCopiesMatch in pkg/deploycheck keeps identical.
"""

import base64
import binascii
import os
import struct

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

MAGIC = b"CSO1"
SALT_BYTES = 32
PREFIX_BYTES = 7
TAG_BYTES = 16
KEY_BYTES = 32
HEADER_BYTES = len(MAGIC) + 4 + SALT_BYTES + PREFIX_BYTES
SEGMENT_BYTES = 1 << 16
SEGMENT_PLAIN_BYTES = SEGMENT_BYTES - TAG_BYTES
TENANT_INFO = b"continuo tenant key v1\x00"
OBJECT_INFO = b"continuo object v1\x00"
TENANTS_ROOT = "tenants/"
# The folders, in a tenant's folder, whose files are kept sealed
# (pkg/tenantfiles.Sealed): the failed-log copies, the run results, the files of
# the tenant's projects, the seed check files and the Python candidate specs.
SEALED_FOLDERS = ("logs", "run-results", "projects", "seed-checks", "candidate-sql")


class Unreadable(Exception):
    """The object is no sealed object of its key: changed, cut off, out of
    order, or sealed for another key, tenant or install key."""


class NotATenantKey(ValueError):
    """The key is in no tenant's folder."""


def tenant_of(key: str) -> str:
    """The tenant whose folder key is in: key is tenants/<tenant>/<rest>, neither empty."""
    if not key.startswith(TENANTS_ROOT):
        raise NotATenantKey(f"the key {key!r} is in no tenant's folder")
    tenant, sep, inside = key[len(TENANTS_ROOT) :].partition("/")
    if not sep or not tenant or not inside:
        raise NotATenantKey(f"the key {key!r} is in no tenant's folder")
    return tenant


def is_sealed_key(key: str) -> bool:
    """Whether the object at key is kept sealed: a file in one of a tenant's sealed
    folders, tenants/<tenant>/<folder>/<rest>. Every other key is kept as it is."""
    try:
        tenant_of(key)
    except NotATenantKey:
        return False
    inside = key[len(TENANTS_ROOT):].partition("/")[2]
    folder, sep, rest = inside.partition("/")
    return bool(sep) and bool(rest) and folder in SEALED_FOLDERS


def sealed_size(plain: int) -> int:
    """The stored size of a file of plain bytes."""
    segments = max(1, -(-plain // SEGMENT_PLAIN_BYTES))
    return HEADER_BYTES + plain + TAG_BYTES * segments


def plain_size(size: int) -> int:
    """The plaintext size of a sealed object stored as size bytes."""
    body = size - HEADER_BYTES
    if body < TAG_BYTES:
        raise Unreadable(f"{size} bytes hold no segment")
    segments = -(-body // SEGMENT_BYTES)
    if body - (segments - 1) * SEGMENT_BYTES < TAG_BYTES:
        raise Unreadable(f"{size} bytes end in a segment shorter than its tag")
    return body - TAG_BYTES * segments


def _nonce(prefix: bytes, index: int, last: bool) -> bytes:
    return prefix + struct.pack(">I", index) + (b"\x01" if last else b"\x00")


def _hkdf(secret: bytes, salt: bytes | None, info: bytes) -> bytes:
    return HKDF(algorithm=hashes.SHA256(), length=KEY_BYTES, salt=salt, info=info).derive(secret)


class SealedObjects:
    """Seals and opens the objects of every tenant's folder with keys derived
    from one install key."""

    def __init__(self, install_key: bytes):
        if len(install_key) != KEY_BYTES:
            raise ValueError(f"the install key is {len(install_key)} bytes, not {KEY_BYTES}")
        self._install = bytes(install_key)

    @classmethod
    def from_base64(cls, encoded: str) -> "SealedObjects":
        """The keys of the install key encoded, standard base64 of 32 bytes."""
        try:
            install = base64.b64decode(encoded.strip(), validate=True)
        except (binascii.Error, ValueError) as exc:
            raise ValueError("the install key is no base64") from exc
        return cls(install)

    def _aead(self, key: str, salt: bytes) -> AESGCM:
        tenant = tenant_of(key)
        tenant_key = _hkdf(self._install, None, TENANT_INFO + tenant.encode())
        return AESGCM(_hkdf(tenant_key, salt, OBJECT_INFO + key.encode()))

    def seal(self, key: str, plaintext: bytes, *, salt: bytes | None = None, nonce_prefix: bytes | None = None) -> bytes:
        """The sealed object of plaintext at key. salt and nonce_prefix are
        random unless given, which only test vectors do."""
        salt = os.urandom(SALT_BYTES) if salt is None else salt
        prefix = os.urandom(PREFIX_BYTES) if nonce_prefix is None else nonce_prefix
        aead = self._aead(key, salt)
        header = MAGIC + struct.pack(">I", SEGMENT_BYTES) + salt + prefix
        count = max(1, -(-len(plaintext) // SEGMENT_PLAIN_BYTES))
        out = [header]
        for index in range(count):
            chunk = plaintext[index * SEGMENT_PLAIN_BYTES : (index + 1) * SEGMENT_PLAIN_BYTES]
            out.append(aead.encrypt(_nonce(prefix, index, index == count - 1), chunk, header))
        return b"".join(out)

    def open(self, key: str, sealed: bytes) -> bytes:
        """The plaintext of the sealed object at key; Unreadable when it is
        no sealed object of key."""
        tenant_of(key)
        if len(sealed) < HEADER_BYTES:
            raise Unreadable(f"{key} ends inside its header")
        header = sealed[:HEADER_BYTES]
        if header[: len(MAGIC)] != MAGIC:
            raise Unreadable(f"{key} is no sealed object")
        (size,) = struct.unpack(">I", header[len(MAGIC) : len(MAGIC) + 4])
        if size != SEGMENT_BYTES:
            raise Unreadable(f"{key} has segments of {size} bytes, not {SEGMENT_BYTES}")
        salt = header[len(MAGIC) + 4 : len(MAGIC) + 4 + SALT_BYTES]
        prefix = header[len(MAGIC) + 4 + SALT_BYTES :]
        aead = self._aead(key, salt)
        body = sealed[HEADER_BYTES:]
        count = max(1, -(-len(body) // SEGMENT_BYTES))
        out = []
        for index in range(count):
            segment = body[index * SEGMENT_BYTES : (index + 1) * SEGMENT_BYTES]
            if len(segment) < TAG_BYTES:
                raise Unreadable(f"{key} ends before its last segment")
            try:
                out.append(aead.decrypt(_nonce(prefix, index, index == count - 1), segment, header))
            except InvalidTag as exc:
                raise Unreadable(f"segment {index} of {key} does not open") from exc
        return b"".join(out)
