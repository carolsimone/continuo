"""ReleaseStore reads back what the bucket holds, whatever writes it took to store it."""
from tests.fakes import FakeS3, ReleaseStore, client_error

_DOCUMENT = {"contracts": {}, "release_id": "rel-1", "summary": {"by_family": {"dbt": 0}}, "tenant_id": "default"}


def test_an_object_stored_by_a_retried_write_reads_back():
    # The first conditional put meets another writer's put still in progress (409),
    # so the contract bundle writer puts again, and the second put stores the bundle.
    store = ReleaseStore(FakeS3(put_errors=[client_error("ConditionalRequestConflict", 409, "PutObject")]))

    store.contract_bundle_writer.write(tenant_id="default", release_id="rel-1", document=_DOCUMENT)

    assert store.put_order == ["contract_bundle", "contract_bundle"]
    assert store.contract_bundle == _DOCUMENT
    assert store.contract_bundle_ref.uri == "s3://continuo/tenants/default/topologies/rel-1/contracts.json.gz"


def test_an_object_the_bucket_already_holds_reads_back():
    # Another parse of the release stored the bundle before this one: the writer
    # keeps it and puts nothing.
    first = ReleaseStore()
    first.contract_bundle_writer.write(tenant_id="default", release_id="rel-1", document=_DOCUMENT)
    store = ReleaseStore(FakeS3())
    store.s3.objects.update(first.s3.objects)

    store.contract_bundle_writer.write(tenant_id="default", release_id="rel-1", document=_DOCUMENT)

    assert store.put_order == []
    assert store.contract_bundle == _DOCUMENT
