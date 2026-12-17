"""topology-controller reads a release's files from a tenant's sealed folders as
their plaintext, over FakeS3 and over the stack's S3 store (the store fixture,
tests/conftest.py): a dbt manifest and the compile extras beside it, which the
compile stores sealed in the folder of the tenant's projects. A file outside the
sealed folders, such as a contract bundle a team's CI uploads, is read as it is.
"""
import pytest

from adapters.sealed_object import SealedObjects
from adapters.sources.s3 import S3Source
from domain.model import ManifestKind, ManifestRequest
from service.errors import UnreadableStoredFileError

_OBJECTS = SealedObjects(bytes([9]) * 32)
_MANIFEST = b'{"nodes": {"model.sales.fct_orders": {"compiled_code": "select 1"}}}'
_EXTRAS = b'{"python_nodes": {}}'


def _source(store, request: ManifestRequest) -> S3Source:
    return S3Source(bucket=store.bucket, env="local", s3_client=store.client, keys=[request], objects=_OBJECTS)


def test_a_sealed_manifest_and_its_extras_are_read_as_their_plaintext(store):
    manifest_key = store.key("sales/r42/manifest.json", under="tenants/default/projects/")
    extras_key = store.key("sales/r42/compile-extras.json", under="tenants/default/projects/")
    store.put(manifest_key, _OBJECTS.seal(manifest_key, _MANIFEST))
    store.put(extras_key, _OBJECTS.seal(extras_key, _EXTRAS))

    source = _source(store, ManifestRequest(project="sales", key=manifest_key, kind=ManifestKind.DBT))
    [manifest] = source.list_manifests()

    with open(manifest.path, "rb") as f:
        assert f.read() == _MANIFEST
    with open(manifest.extras_path, "rb") as f:
        assert f.read() == _EXTRAS
    assert manifest.size_bytes == len(_MANIFEST), "the size is the plaintext's"
    assert manifest.release_id == "r42"
    source.cleanup()


def test_a_sealed_manifest_that_does_not_open_is_an_unreadable_stored_file(store):
    manifest_key = store.key("sales/r42/manifest.json", under="tenants/default/projects/")
    store.put(manifest_key, _MANIFEST)

    source = _source(store, ManifestRequest(project="sales", key=manifest_key, kind=ManifestKind.DBT))
    with pytest.raises(UnreadableStoredFileError, match="manifest.json"):
        source.list_manifests()
    source.cleanup()


def test_a_file_outside_the_sealed_folders_is_read_as_it_is(store):
    bundle_key = store.key("ledger/r42/odcs-bundle.json")
    store.put(bundle_key, b'{"contracts": []}')

    source = _source(store, ManifestRequest(project="ledger", key=bundle_key, kind=ManifestKind.PYTHON))
    [bundle] = source.list_manifests()

    with open(bundle.path, "rb") as f:
        assert f.read() == b'{"contracts": []}'
    source.cleanup()
