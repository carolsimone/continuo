"""Test doubles and handler builders shared by the candidate-handler test modules."""
import gzip
import hashlib
import io
import json
import sys
import time
from dataclasses import dataclass, field
from unittest.mock import MagicMock, create_autospec

import botocore.exceptions
import redis.exceptions

from adapters.code_bundle_uploader import CodeBundleUploader
from adapters.contract_bundle_writer import ContractBundleWriter
from adapters.redis.error_class import is_infrastructure
from adapters.topology_artifact_writer import TopologyArtifactWriter
from config.config import _SYSTEM_RELATIONS
from domain.model import ContractBundleRef, ManifestFile, TopologyArtifactRef
from service.candidate_manifest_handler import CandidateManifestHandler
from service.contract_validation import ContractValidator
from service.parser import parse_manifest as _parse_manifest
from service.ports import ManifestSourcePort, NoReleaseObserver
from service.python_spec import PythonSpecBuilder
from service.release_timings import ReleaseTimings

# The bucket the S3 adapters of a ReleaseStore write to.
BUCKET = "continuo"

# The kind of each object the handler stores for a release, by the end of its key: the code
# bundle at code-bundles/<release>/bundle.json, and the contract bundle and the topology artifact
# under tenants/<tenant>/topologies/<release>/.
_KINDS_BY_KEY_END = {
    "/bundle.json": "code_bundle",
    "/contracts.json.gz": "contract_bundle",
    "/topology.json.gz": "topology_artifact",
}


def _kind(key: str) -> str:
    """The kind of the object at `key`: "code_bundle", "contract_bundle" or "topology_artifact"."""
    for end, kind in _KINDS_BY_KEY_END.items():
        if key.endswith(end):
            return kind
    raise AssertionError(f"{key} is no object the handler stores")


class ReleaseStore:
    """Three of the four S3 adapters main.py gives the handler, CodeBundleUploader,
    ContractBundleWriter and TopologyArtifactWriter, over one FakeS3, and what they stored there,
    read back as a reader of the bucket reads it: the topology artifact and the contract bundle
    gunzipped and decoded, the code bundle decoded. The fourth, the Python spec uploader, is not
    here: build_handler takes it as spec_uploader.

    Each reader reads the one object of its kind the bucket holds. The order of the writes is
    read from FakeS3.puts, the writes the adapters sent to the bucket, since what the bucket holds
    does not show it. The contract bundle writer waits no time between its conditional puts."""

    def __init__(self, s3: FakeS3 | None = None) -> None:
        self.s3 = s3 if s3 is not None else FakeS3()
        self.bundle_uploader = CodeBundleUploader(self.s3, BUCKET)
        self.contract_bundle_writer = ContractBundleWriter(self.s3, BUCKET, sleep=lambda _seconds: None)
        self.artifact_writer = TopologyArtifactWriter(self.s3, BUCKET)

    @property
    def put_order(self) -> list[str]:
        """The kind of the object of each put the adapters sent, in the order they sent them."""
        return [_kind(put["Key"]) for put in self.s3.puts]

    @property
    def stored(self) -> set[str]:
        """The kinds of the objects the bucket holds."""
        return {_kind(key) for bucket, key in self.s3.objects if bucket == BUCKET}

    @property
    def artifact_bytes(self) -> bytes:
        """The stored bytes of the topology artifact: its gzipped canonical JSON."""
        return self._body("topology_artifact")

    @property
    def artifact(self) -> dict:
        """The document of the topology artifact stored."""
        return json.loads(gzip.decompress(self.artifact_bytes))

    @property
    def nodes(self) -> list[dict]:
        """The nodes of the topology artifact stored, in its order: by unique_id."""
        return self.artifact["nodes"]

    @property
    def artifact_ref(self) -> TopologyArtifactRef:
        """The reference of the topology artifact stored: its URI, the SHA-256 of its stored bytes
        and the number of its nodes."""
        return TopologyArtifactRef(
            uri=self._uri("topology_artifact"),
            sha256=hashlib.sha256(self.artifact_bytes).hexdigest(),
            node_count=len(self.nodes),
        )

    @property
    def contract_bundle(self) -> dict:
        """The document of the contract bundle stored."""
        return json.loads(gzip.decompress(self._body("contract_bundle")))

    @property
    def contract_bundle_ref(self) -> ContractBundleRef:
        """The reference of the contract bundle stored: its URI, the SHA-256 of its stored bytes
        and its `summary.by_family`."""
        return ContractBundleRef(
            uri=self._uri("contract_bundle"),
            sha256=hashlib.sha256(self._body("contract_bundle")).hexdigest(),
            by_family=self.contract_bundle["summary"]["by_family"],
        )

    @property
    def code_bundle(self) -> dict:
        """The code bundle stored."""
        return json.loads(self._body("code_bundle"))

    @property
    def code_bundle_uri(self) -> str:
        """The URI of the code bundle stored."""
        return self._uri("code_bundle")

    def _key(self, kind: str) -> str:
        """The key of the one object of `kind` the bucket holds."""
        keys = [key for bucket, key in self.s3.objects if bucket == BUCKET and _kind(key) == kind]
        assert len(keys) == 1, f"expected the bucket to hold one {kind}, it holds {len(keys)}"
        return keys[0]

    def _body(self, kind: str) -> bytes:
        return self.s3.objects[(BUCKET, self._key(kind))]

    def _uri(self, kind: str) -> str:
        return f"s3://{BUCKET}/{self._key(kind)}"


def make_uploader(uri=""):
    uploader = MagicMock()
    uploader.upload.return_value = uri
    return uploader


# The URI the spec uploader of build_handler answers when a test gives none.
_SPEC_URI = "s3://continuo/tenants/default/candidate-sql/rel-1/candidate_test_schema.py_metrics.json"


def build_handler(source, publisher, *, spec_uploader=None, store=None, dialect="postgres",
                  image_tags=None, system_relations=_SYSTEM_RELATIONS["postgres"], clock=None, memory=None,
                  observer=None, validator=None, ontology_enabled=False, progress=None,
                  image_digests=None) -> CandidateManifestHandler:
    """Build a handler pinned to the postgres dialect and its system relations, the S3 adapters of
    `store` (a ReleaseStore of its own unless a test passes one to read what was stored), empty
    image-tag and image-digest maps, no release observer and the ontology switch off unless a test
    names otherwise. Outages are recognised by the consumer's own classifier.

    `spec_uploader` stores each Python node's validation spec; a test that
    asserts on the specs passes its own, else a mock that answers a canned URI.
    """
    store = store if store is not None else ReleaseStore()
    return CandidateManifestHandler(
        source=source,
        publisher=publisher,
        bundle_uploader=store.bundle_uploader,
        artifact_writer=store.artifact_writer,
        contract_bundle_writer=store.contract_bundle_writer,
        spec_builder=PythonSpecBuilder(spec_uploader if spec_uploader is not None else make_uploader(_SPEC_URI)),
        dialect=dialect,
        system_relations=system_relations,
        image_tags=image_tags if image_tags is not None else {},
        image_digests=image_digests if image_digests is not None else {},
        is_infrastructure_error=is_infrastructure,
        clock=clock or FakeClock(),
        memory=memory or ScriptedMemoryProbe(0),
        validator=validator if validator is not None else ContractValidator(),
        ontology_enabled=ontology_enabled,
        progress=progress or (lambda: None),
        observer=observer if observer is not None else NoReleaseObserver(),
    )


def parse_manifest(manifest_path, *args, validator=None, timings=None, **kwargs):
    """`service.parser.parse_manifest` for the parse cases: each call gets a fresh validator and a
    fresh timing record unless the test passes its own."""
    return _parse_manifest(
        manifest_path, *args,
        validator=validator if validator is not None else ContractValidator(),
        timings=timings if timings is not None else ReleaseTimings("rel-1", FakeClock(), ScriptedMemoryProbe(0)),
        **kwargs,
    )


def dbt_node(name, *, original_file_path=""):
    """A minimal valid dbt model node, for manifests built inline where a test
    needs more than one node or a node of its own. It carries the
    `config.materialized` and `original_file_path` dbt writes for every node
    (`models/<name>.sql` unless the test names another path)."""
    return {
        "unique_id": f"model.service-1.{name}",
        "name": name,
        "schema": "test_schema",
        "fqn": ["service-1", name],
        "tags": ["daily"],
        "resource_type": "model",
        "original_file_path": original_file_path or f"models/{name}.sql",
        "config": {"materialized": "table", "meta": {"owner": "team-a", "criticality": "CORE"}},
        "compiled_code": "SELECT 1 AS id",
        "checksum": {"name": "sha256", "checksum": f"hash-{name}"},
    }


def source_with_nodes(tmp_path, *nodes):
    """A source whose one manifest holds `nodes`. The manifest carries the
    compile-extras.json in tmp_path when that file exists at the moment
    list_manifests() is called, so a test may write it after building the source."""
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"nodes": {n["unique_id"]: n for n in nodes}}))
    extras = tmp_path / "compile-extras.json"
    source = create_autospec(ManifestSourcePort)
    source.list_manifests.side_effect = lambda: [
        ManifestFile(path=str(manifest), image_tag="", extras_path=str(extras) if extras.exists() else "")
    ]
    source.manifest_count.return_value = 1
    return source


def source_of(*files):
    source = create_autospec(ManifestSourcePort)
    source.list_manifests.return_value = list(files)
    source.manifest_count.return_value = len(files)
    return source


class FakeClock:
    """A ClockPort whose time the test controls. `now()` returns `t`, then adds
    `step` to it, so a `step` of 1.0 makes every pair of reads (a stage's entry
    and exit) one second apart. No contract test holds it to the real adapter,
    MonotonicClock (adapters/process.py), because a test cannot control the time
    that clock reads."""

    def __init__(self, step: float = 0.0) -> None:
        self.t = 0.0
        self._step = step

    def now(self) -> float:
        reading = self.t
        self.t += self._step
        return reading


class ScriptedMemoryProbe:
    """A MemoryProbePort that returns its readings in turn, then repeats the
    last one. `calls` counts the readings taken. No contract test holds it to the
    real adapter, ResidentMemoryProbe (adapters/process.py), because a test cannot
    control the resident memory of its own process that probe reads."""

    def __init__(self, *readings: int) -> None:
        assert readings, "a probe needs at least one reading"
        self._readings = readings
        self.calls = 0

    def resident_bytes(self) -> int:
        reading = self._readings[min(self.calls, len(self._readings) - 1)]
        self.calls += 1
        return reading


def client_error(code: str, status: int, operation: str) -> botocore.exceptions.ClientError:
    return botocore.exceptions.ClientError(
        {"Error": {"Code": code, "Message": code}, "ResponseMetadata": {"HTTPStatusCode": status}}, operation)


class FakeS3:
    """The calls the S3 adapters make, put_object, get_object and download_file, over a dict.
    A key that is not there answers the way S3 does: a ClientError whose code is
    NoSuchKey (404). A put stores its body, replacing what the key held, and a put
    with IfNoneMatch="*" on a key that is there answers 412 PreconditionFailed and
    stores nothing. tests/test_fake_s3_contract.py holds these answers to a real S3
    store's. before_put runs before each put is applied, so a test can store another
    writer's bytes between the writer's read and its put; put_error is raised by every
    put, or only by the puts to put_error_key when a test names one; put_errors are
    raised by the puts in order, one each; each of these is raised before anything
    is stored. These error settings are outside the contract test: a real store cannot be
    made to fail on demand."""

    def __init__(
        self,
        *,
        get_error: Exception | None = None,
        put_error: Exception | None = None,
        put_error_key: str | None = None,
        put_errors: list[Exception] | None = None,
        before_put=None,
    ) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.puts: list[dict] = []
        self.gets: list[dict] = []
        self._get_error = get_error
        self._put_error = put_error
        self._put_error_key = put_error_key
        self._put_errors = list(put_errors or [])
        self._before_put = before_put

    def get(self, bucket: str, key: str) -> bytes:
        return self.objects[(bucket, key)]

    def get_object(self, *, Bucket: str, Key: str) -> dict:
        self.gets.append({"Bucket": Bucket, "Key": Key})
        if self._get_error is not None:
            raise self._get_error
        if (Bucket, Key) not in self.objects:
            raise client_error("NoSuchKey", 404, "GetObject")
        return {"Body": io.BytesIO(self.objects[(Bucket, Key)])}

    def download_file(self, Bucket: str, Key: str, Filename: str) -> None:
        """Write the object's body to the file Filename, as boto3 does; a key that is
        not there answers 404 and writes nothing."""
        self.gets.append({"Bucket": Bucket, "Key": Key})
        if self._get_error is not None:
            raise self._get_error
        if (Bucket, Key) not in self.objects:
            raise client_error("404", 404, "HeadObject")
        with open(Filename, "wb") as f:
            f.write(self.objects[(Bucket, Key)])

    def put_object(self, *, Bucket: str, Key: str, Body: bytes, **kwargs) -> dict:
        self.puts.append({"Bucket": Bucket, "Key": Key, "Body": Body, **kwargs})
        if self._before_put is not None:
            self._before_put(self)
        if self._put_error is not None and self._put_error_key in (None, Key):
            raise self._put_error
        if self._put_errors:
            raise self._put_errors.pop(0)
        if kwargs.get("IfNoneMatch") == "*" and (Bucket, Key) in self.objects:
            raise client_error("PreconditionFailed", 412, "PutObject")
        self.objects[(Bucket, Key)] = Body
        return {}


@dataclass
class _Pending:
    """One entry of a group's pending list."""
    consumer: str
    delivered_at: float
    deliveries: int = 1

    @property
    def idle_ms(self) -> int:
        return int((time.monotonic() - self.delivered_at) * 1000)


@dataclass
class _Group:
    last_delivered: int = 0
    pending: dict[bytes, _Pending] = field(default_factory=dict)


@dataclass
class _Stream:
    entries: dict[bytes, dict[bytes, bytes]] = field(default_factory=dict)
    groups: dict[str, _Group] = field(default_factory=dict)


class FakeRedisStreams:
    """The stream commands the consumer and the producers send, over dicts, answering as
    redis-py answers with decode_responses=False. tests/test_fake_redis_contract.py holds
    these answers to a real Redis's. An entry's idle time runs with the real clock, and a
    test ages an entry with xclaim(idle=...), as it would on a real Redis."""

    def __init__(self) -> None:
        self._streams: dict[str, _Stream] = {}

    def _group(self, name: str, group: str) -> _Group:
        stream = self._streams.get(name)
        if stream is None or group not in stream.groups:
            raise redis.exceptions.ResponseError(f"NOGROUP No such key '{name}' or consumer group '{group}'")
        return stream.groups[group]

    def _claim(self, entry: _Pending, consumer: str, *, counted: bool, idle_ms: int = 0) -> None:
        entry.consumer = consumer
        entry.delivered_at = time.monotonic() - idle_ms / 1000
        entry.deliveries += counted

    def xgroup_create(self, name: str, groupname: str, id: str = "$", mkstream: bool = False) -> bool:
        assert mkstream and id == "0", "the fake creates a group with its stream, from the first entry on"
        groups = self._streams.setdefault(name, _Stream()).groups
        if groupname in groups:
            raise redis.exceptions.ResponseError("BUSYGROUP Consumer Group name already exists")
        groups[groupname] = _Group()
        return True

    def xadd(self, name: str, fields: dict, nomkstream: bool = False) -> bytes | None:
        if name not in self._streams:
            if nomkstream:
                return None
            self._streams[name] = _Stream()
        entries = self._streams[name].entries
        msg_id = f"{len(entries) + 1}-0".encode()
        entries[msg_id] = {k.encode(): v if isinstance(v, bytes) else str(v).encode() for k, v in fields.items()}
        return msg_id

    def xinfo_groups(self, name: str) -> list[dict]:
        if name not in self._streams:
            raise redis.exceptions.ResponseError("no such key")
        return [
            {"name": group_name.encode(), "pending": len(group.pending),
             "last-delivered-id": f"{group.last_delivered}-0".encode()}
            for group_name, group in self._streams[name].groups.items()
        ]

    def xreadgroup(self, groupname: str, consumername: str, streams: dict[str, str], count: int, block: int) -> list:
        [(name, start)] = streams.items()
        assert start == ">", "the fake serves only entries no consumer was given yet"
        group = self._group(name, groupname)
        new = list(self._streams[name].entries.items())[group.last_delivered:][:count]
        if not new:
            time.sleep(min(block, 10) / 1000)
            return []
        for msg_id, _ in new:
            group.pending[msg_id] = _Pending(consumername, time.monotonic())
        group.last_delivered += len(new)
        return [[name.encode(), new]]

    def xack(self, name: str, groupname: str, *ids: bytes) -> int:
        stream = self._streams.get(name)
        if stream is None or groupname not in stream.groups:
            return 0
        pending = stream.groups[groupname].pending
        return sum(pending.pop(msg_id, None) is not None for msg_id in ids)

    def xpending_range(self, name: str, groupname: str, min: bytes | str, max: bytes | str, count: int) -> list[dict]:
        first, last = (_sequence(bound, open_end) for bound, open_end in ((min, 0), (max, sys.maxsize)))
        return [
            {"message_id": msg_id, "consumer": entry.consumer.encode(), "time_since_delivered": entry.idle_ms,
             "times_delivered": entry.deliveries}
            for msg_id, entry in self._group(name, groupname).pending.items() if first <= _sequence(msg_id) <= last
        ][:count]

    def xclaim(self, name: str, groupname: str, consumername: str, min_idle_time: int, message_ids: list[bytes],
               idle: int = 0, justid: bool = False) -> list:
        pending = self._group(name, groupname).pending
        claimed = [i for i in message_ids if i in pending and pending[i].idle_ms >= min_idle_time]
        for msg_id in claimed:
            self._claim(pending[msg_id], consumername, counted=not justid, idle_ms=idle)
        return claimed if justid else [(i, self._streams[name].entries[i]) for i in claimed]

    def xautoclaim(self, name: str, groupname: str, consumername: str, min_idle_time: int, start_id: bytes | str,
                   count: int) -> list:
        pending = self._group(name, groupname).pending
        claimed: list[bytes] = []
        for msg_id, entry in pending.items():
            if _sequence(msg_id) < _sequence(start_id):
                continue
            if len(claimed) == count:
                cursor = msg_id
                break
            if entry.idle_ms >= min_idle_time:
                self._claim(entry, consumername, counted=True)
                claimed.append(msg_id)
        else:
            cursor = b"0-0"
        return [cursor, [(i, self._streams[name].entries[i]) for i in claimed], []]


def _sequence(msg_id: bytes | str, open_end: int = 0) -> int:
    """The number of an id of FakeRedisStreams, `<number>-0`, or open_end for the open ends
    "-" and "+" of a range."""
    text = msg_id.decode() if isinstance(msg_id, bytes) else msg_id
    return open_end if text in ("-", "+") else int(text.split("-")[0])
