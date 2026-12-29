import logging
import json
import signal
import socket
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import redis

import adapters.health.server as health_server_module
import main
from adapters.contract_bundle_writer import ContractBundleWriter
from adapters.metrics.prometheus import TopologyMetrics
from adapters.process import MonotonicClock, ResidentMemoryProbe
from adapters.redis.error_class import ErrorClass, classify, is_infrastructure
from adapters.redis.fence import PermissionFenceError
from adapters.topology_artifact_writer import TopologyArtifactWriter
from config.config import _SYSTEM_RELATIONS, COMPONENT_NAME
from config.secrets import EnvOrFileCredentialProvider
from domain.model import ManifestNode, ManifestRequest, NodeType, Runtime
from service.contract_validation import ContractValidator
from service.contracts_library import LIBRARY_VERSION
from service.errors import PermanentMessageError
from service.release_timings import ReleaseTimings
from streams_contract import (
    RELEASE_REQUESTED_V1,
    RELEASE_PARSED_V1,
    TOPOLOGY_CONTROLLER_RELEASE_REQUESTED,
)
from tests.fakes import FakeClock, ScriptedMemoryProbe


class _RecordingConsumer:
    instances = []

    def __init__(self, redis_client, stream_name, group_name, message_handler, component_name, observer=None):
        self.stream_name = stream_name
        self.observer = observer
        self.component_name = component_name
        self.group_name = group_name
        self.message_handler = message_handler
        _RecordingConsumer.instances.append(self)

    def start(self):
        pass

    def stop(self):
        pass

    def refresh_heartbeat(self):
        pass


class _NoopThread:
    """A consumer thread that ended as soon as it started, so main() returns."""

    def __init__(self, target, daemon, name=None):
        self.target = target
        self.daemon = daemon
        self.name = name

    def start(self):
        pass

    def is_alive(self):
        return False


@pytest.fixture(autouse=True)
def _signal_handlers_stay_pytests_own():
    """main() installs handlers of its own for SIGTERM and SIGINT; pytest needs its own
    back, or Ctrl-C would no longer end the tests."""
    handlers = {s: signal.getsignal(s) for s in (signal.SIGTERM, signal.SIGINT)}
    yield
    for stop_signal, handler in handlers.items():
        signal.signal(stop_signal, handler)


def _common_monkeypatches(monkeypatch):
    monkeypatch.setattr(main, "validate", lambda: None)
    monkeypatch.setattr(main, "S3_ENDPOINT_URL", "http://localhost:9000")
    monkeypatch.setattr(main, "S3_BUCKET", "continuo")
    monkeypatch.setattr(main, "S3_ENV", "local")
    monkeypatch.setattr(main, "REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setattr(main, "RELEASE_REQUESTED_STREAM", RELEASE_REQUESTED_V1)
    monkeypatch.setattr(main, "RELEASE_REQUESTED_GROUP", TOPOLOGY_CONTROLLER_RELEASE_REQUESTED)
    monkeypatch.setattr(main, "RELEASE_PARSED_STREAM", RELEASE_PARSED_V1)
    monkeypatch.setattr(main, "CandidateManifestPublisher", lambda *a, **kw: object())
    monkeypatch.setattr(main, "CandidateSpecUploader", lambda *a, **kw: object())
    monkeypatch.setattr(main, "CodeBundleUploader", lambda *a, **kw: object())
    monkeypatch.setattr(main.redis, "from_url", lambda *a, **kw: object())
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "key")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")
    monkeypatch.setenv("OBJECT_ENCRYPTION_KEY", "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=")
    # The fake Redis client answers no command, so the permission fence stays
    # off whatever REDIS_ACL_MODE the test process inherits (the compose
    # container sets perComponent); the fence's own test sets it.
    monkeypatch.setenv("REDIS_ACL_MODE", "shared")
    monkeypatch.setitem(
        sys.modules, "boto3",
        SimpleNamespace(client=lambda *a, **kw: object()),
    )
    _RecordingConsumer.instances = []
    monkeypatch.setattr(main, "Consumer", _RecordingConsumer)
    monkeypatch.setattr(main.threading, "Thread", _NoopThread)
    # The real health server binds a socket; these wiring tests only care about
    # the candidate-consumer wiring, so stub it out rather than open a real
    # port per test run. tests/test_health_server.py covers the health server
    # itself.
    monkeypatch.setattr(main, "bind_health_server", lambda *a, **kw: _BOUND_HEALTH_SERVER)
    monkeypatch.setattr(main, "start_health_server", lambda *a, **kw: None)
    # Same for the metrics listener: tests/test_metrics_server.py covers it, and
    # METRICS_PORT is cleared so the default port is what the wiring asks for.
    monkeypatch.delenv("METRICS_PORT", raising=False)
    monkeypatch.setattr(main, "start_metrics_server", lambda *a, **kw: None)


# What the stubbed bind_health_server returns, so a test can check main()
# serves the server it bound.
_BOUND_HEALTH_SERVER = object()


class _InlineThread(_NoopThread):
    """Runs its target when started, so main() sees the consumer's outcome."""

    def start(self):
        self.target()


def test_main_exits_non_zero_and_logs_when_the_consumer_cannot_start(monkeypatch, caplog):
    _common_monkeypatches(monkeypatch)
    monkeypatch.setattr(main.threading, "Thread", _InlineThread)

    def _failing_start(self):
        raise RuntimeError("consumer group does not exist")

    monkeypatch.setattr(_RecordingConsumer, "start", _failing_start)

    with caplog.at_level(logging.ERROR), pytest.raises(SystemExit) as exited:
        main.main()

    assert exited.value.code == 1
    assert any(
        record.exc_info and "consumer group does not exist" in str(record.exc_info[1])
        for record in caplog.records
    )


def test_main_configures_json_logging_at_the_log_level(monkeypatch):
    _common_monkeypatches(monkeypatch)
    monkeypatch.setenv("LOG_LEVEL", "debug")
    levels = []
    monkeypatch.setattr(main, "configure_logging", lambda level: levels.append(level))

    main.main()

    assert levels == [logging.DEBUG]


def test_main_returns_when_the_consumer_ends_cleanly(monkeypatch):
    _common_monkeypatches(monkeypatch)
    monkeypatch.setattr(main.threading, "Thread", _InlineThread)

    main.main()


def test_main_starts_one_candidate_consumer(monkeypatch):
    _common_monkeypatches(monkeypatch)
    main.main()
    streams = [c.stream_name for c in _RecordingConsumer.instances]
    assert streams == [RELEASE_REQUESTED_V1]


def test_main_starts_health_server_wired_to_the_candidate_consumer(monkeypatch):
    """main() must wire the health server to the *same* consumer + thread it
    starts, not a disconnected/default one — otherwise /health can't detect
    this consumer's loop going stale."""
    _common_monkeypatches(monkeypatch)
    calls = []
    monkeypatch.setattr(
        main, "start_health_server",
        lambda server, consumer, thread: calls.append((server, consumer, thread)),
    )
    main.main()
    assert len(calls) == 1
    server, consumer, thread = calls[0]
    assert server is _BOUND_HEALTH_SERVER
    assert consumer is _RecordingConsumer.instances[0]
    assert isinstance(thread, _NoopThread)


def test_main_binds_the_health_port_before_it_connects_to_redis_or_s3(monkeypatch):
    """Linux hands an outgoing connection a local port from 32768-60999, so a
    connection opened before the health port is bound could hold it.

    main() runs with the real health server on a free port and a Redis URL
    that refuses connections, so nothing reaches a real Redis. The Redis and S3 client factories are wrapped,
    not replaced: the order of main()'s calls is the behaviour, and only a
    wrapper sees whether the health port already accepts a connection at the
    moment each client is made.
    """
    _common_monkeypatches(monkeypatch)
    monkeypatch.setattr(main, "HTTP_PORT", 0)
    monkeypatch.setattr(main, "REDIS_URL", "redis://127.0.0.1:1/0")
    bound = []
    real_bind = health_server_module.bind_health_server

    def bind(port):
        server = real_bind(port)
        bound.append(server)
        return server

    monkeypatch.setattr(main, "bind_health_server", bind)

    def health_port_accepts() -> bool:
        if not bound:
            return False
        with socket.create_connection(("127.0.0.1", bound[0].server_address[1]), timeout=2):
            return True

    seen = {}
    real_from_url = redis.from_url

    def from_url(*args, **kwargs):
        seen["redis"] = health_port_accepts()
        return real_from_url(*args, **kwargs)

    monkeypatch.setattr(main.redis, "from_url", from_url)

    def s3_client(*args, **kwargs):
        seen["s3"] = health_port_accepts()
        return object()

    monkeypatch.setitem(sys.modules, "boto3", SimpleNamespace(client=s3_client))
    try:
        main.main()
    finally:
        for server in bound:
            server.server_close()
    assert seen == {"redis": True, "s3": True}


def test_main_exits_non_zero_when_the_health_port_is_taken(monkeypatch, caplog):
    _common_monkeypatches(monkeypatch)

    def taken(port):
        raise OSError(98, "Address already in use")

    monkeypatch.setattr(main, "bind_health_server", taken)
    with caplog.at_level(logging.ERROR), pytest.raises(SystemExit) as exited:
        main.main()
    assert exited.value.code == 1
    assert _RecordingConsumer.instances == []
    assert any(r.getMessage() == "cannot listen on the health port" and r.port == main.HTTP_PORT for r in caplog.records)


def test_main_binds_the_metrics_port_before_the_consumer_starts(monkeypatch):
    _common_monkeypatches(monkeypatch)
    events = []
    monkeypatch.setattr(main, "start_metrics_server", lambda port, registry: events.append(("metrics", port)))

    class _RecordingThread(_NoopThread):
        def start(self):
            events.append(("thread", self.name))

    monkeypatch.setattr(main.threading, "Thread", _RecordingThread)
    main.main()
    assert events[0] == ("metrics", 9464)
    assert ("thread", "consumer-release-requested") in events[1:]


def test_main_wires_one_metrics_object_to_the_listener_the_handler_and_the_consumer(monkeypatch):
    _common_monkeypatches(monkeypatch)
    captured = {}
    served = []
    monkeypatch.setattr(main, "start_metrics_server", lambda port, registry: served.append(registry))

    class FakeCandidateHandler:
        def __init__(self, **kw):
            captured.update(kw)

        def handle(self, release_id):
            captured["release_id"] = release_id

    monkeypatch.setattr(main, "CandidateManifestHandler", FakeCandidateHandler)
    monkeypatch.setattr(main, "S3Source", lambda **kw: SimpleNamespace(cleanup=lambda: None, kwargs=kw))

    main.main()
    _RecordingConsumer.instances[0].message_handler({b"payload": json.dumps({
        "release_id": "rel-1", "manifest_keys": [], "image_tags": {},
    }).encode()})

    assert isinstance(captured["observer"], TopologyMetrics)
    assert served == [captured["observer"].registry]
    assert _RecordingConsumer.instances[0].observer is captured["observer"]


def test_main_exits_non_zero_when_the_metrics_port_is_taken(monkeypatch, caplog):
    _common_monkeypatches(monkeypatch)

    def taken(port, registry):
        raise OSError(98, "Address already in use")

    monkeypatch.setattr(main, "start_metrics_server", taken)
    with caplog.at_level(logging.ERROR), pytest.raises(SystemExit) as exited:
        main.main()
    assert exited.value.code == 1
    assert _RecordingConsumer.instances == []
    assert any(r.getMessage() == "cannot listen on the metrics port" and r.port == 9464 for r in caplog.records)


def test_main_consumer_group_correct(monkeypatch):
    _common_monkeypatches(monkeypatch)
    main.main()
    assert len(_RecordingConsumer.instances) == 1
    consumer = _RecordingConsumer.instances[0]
    assert consumer.stream_name == RELEASE_REQUESTED_V1
    assert consumer.group_name == TOPOLOGY_CONTROLLER_RELEASE_REQUESTED


def test_main_candidate_handler_dispatches_with_manifest_keys(monkeypatch):
    """handle_release_requested builds S3Source from manifest_keys list."""
    _common_monkeypatches(monkeypatch)
    captured = {}

    class FakeCandidateHandler:
        def __init__(self, **kw):
            captured.update(kw)

        def handle(self, release_id):
            captured["release_id"] = release_id

    monkeypatch.setattr(main, "CandidateManifestHandler", FakeCandidateHandler)
    monkeypatch.setattr(main, "S3Source", lambda **kw: SimpleNamespace(cleanup=lambda: None, kwargs=kw))

    main.main()
    candidate_consumer = next(
        c for c in _RecordingConsumer.instances if c.stream_name == RELEASE_REQUESTED_V1
    )
    payload = json.dumps({
        "release_id": "rel-77",
        "manifest_keys": [
            {"project": "service-1", "s3_uri": "s3://continuo/service-1/rel-77/manifest.json"},
            {"project": "service-2", "s3_uri": "s3://continuo/service-2/rel-77/manifest.json"},
        ],
    })
    candidate_consumer.message_handler({b"payload": payload.encode()})

    assert captured["release_id"] == "rel-77"
    src = captured["source"]
    assert src.kwargs["bucket"] == "continuo"
    assert src.kwargs["keys"] == [
        ManifestRequest(project="service-1", key="service-1/rel-77/manifest.json"),
        ManifestRequest(project="service-2", key="service-2/rel-77/manifest.json"),
    ]
    assert captured["bundle_uploader"] is not None
    assert captured["dialect"] == "postgres"
    assert captured["system_relations"] is _SYSTEM_RELATIONS["postgres"]
    assert isinstance(captured["clock"], MonotonicClock)
    assert isinstance(captured["memory"], ResidentMemoryProbe)
    assert captured["progress"] == candidate_consumer.refresh_heartbeat


def test_main_passes_the_configured_engines_dialect_to_the_handler(monkeypatch):
    """main resolves WAREHOUSE_ENGINE once and injects the dialect.

    The composition root owns engine selection so the SQL stages never read
    config themselves; this pins that a non-default engine actually reaches the
    handler rather than every install silently running postgres.
    """
    _common_monkeypatches(monkeypatch)
    monkeypatch.setenv("WAREHOUSE_ENGINE", "trino")
    captured = {}

    class FakeCandidateHandler:
        def __init__(self, **kw):
            captured["dialect"] = kw["dialect"]
            captured["system_relations"] = kw["system_relations"]

        def handle(self, release_id):
            pass

    monkeypatch.setattr(main, "CandidateManifestHandler", FakeCandidateHandler)
    monkeypatch.setattr(main, "S3Source", lambda **kw: SimpleNamespace(cleanup=lambda: None))

    main.main()
    candidate_consumer = next(
        c for c in _RecordingConsumer.instances if c.stream_name == RELEASE_REQUESTED_V1
    )
    payload = json.dumps({
        "release_id": "rel-78",
        "manifest_keys": [
            {"project": "service-1", "s3_uri": "s3://continuo/service-1/rel-78/manifest.json"},
        ],
    })
    candidate_consumer.message_handler({b"payload": payload.encode()})

    assert captured["dialect"] == "trino"
    assert captured["system_relations"] is _SYSTEM_RELATIONS["trino"]


def test_the_handler_gets_a_spec_builder_over_the_spec_uploader(monkeypatch):
    """The composition root gives every handler the python spec builder, over
    the spec uploader of the install's bucket."""
    _common_monkeypatches(monkeypatch)
    spec_uploader = MagicMock()
    monkeypatch.setattr(main, "CandidateSpecUploader", lambda *a, **kw: spec_uploader)
    captured = {}
    monkeypatch.setattr(main, "S3Source", lambda **kw: object())

    def _fake_handler(**kw):
        captured["spec_builder"] = kw["spec_builder"]
        return SimpleNamespace(handle=lambda release_id: None)

    monkeypatch.setattr(main, "CandidateManifestHandler", _fake_handler)
    monkeypatch.setattr(main, "Consumer", _RecordingConsumer)
    monkeypatch.setattr(main.threading, "Thread", _NoopThread)
    monkeypatch.setattr(main, "bind_health_server", lambda *a, **kw: _BOUND_HEALTH_SERVER)
    monkeypatch.setattr(main, "start_health_server", lambda *a, **kw: None)
    _RecordingConsumer.instances = []

    main.main()
    _RecordingConsumer.instances[0].message_handler({b"payload": json.dumps({
        "release_id": "rel-1",
        "manifest_keys": [
            {"project": "s1", "s3_uri": "s3://continuo/s1/rel-1/manifest.json"},
        ],
    }).encode()})

    node = ManifestNode(
        table_name="py", schema_name="s", project_name="p", owner="o", schedule_name="daily",
        criticality="CORE", node_type=NodeType.PYTHON_NODE, runtime=Runtime.PYTHON,
    )
    timings = ReleaseTimings("rel-1", FakeClock(), ScriptedMemoryProbe(0))
    captured["spec_builder"].build(node, tenant_id="default", release_id="rel-1", timings=timings)
    assert spec_uploader.upload.call_args.kwargs["unique_id"] == "s.py"


def test_main_names_the_component_on_the_consumer(monkeypatch):
    """The consumer stamps COMPONENT_NAME as the producer of its dead letters."""
    _common_monkeypatches(monkeypatch)
    main.main()
    assert _RecordingConsumer.instances[0].component_name == COMPONENT_NAME == "topology-controller"


def test_the_handler_surfaces_the_parsers_permanent_error_without_building_a_source(monkeypatch):
    """Decoding lives in the release.requested binding; the handler only runs
    it first, so a malformed message reaches the consumer as the permanent
    error it dead-letters and nothing downstream is built."""
    _common_monkeypatches(monkeypatch)
    built = []
    monkeypatch.setattr(main, "S3Source", lambda **kw: built.append(kw))
    monkeypatch.setattr(main, "CandidateManifestHandler", lambda **kw: built.append(kw))
    main.main()

    handler = _RecordingConsumer.instances[0].message_handler
    with pytest.raises(PermanentMessageError) as raised:
        handler({b"payload": b"not json {{{"})

    assert classify(raised.value) is ErrorClass.PERMANENT
    assert built == []


def test_the_handler_gives_the_parser_the_configured_bucket_as_the_default(monkeypatch):
    """A release that lists no manifests names no bucket, so the source reads
    from the install's configured one."""
    _common_monkeypatches(monkeypatch)
    captured = {}
    monkeypatch.setattr(main, "S3Source", lambda **kw: captured.update(kw) or object())
    monkeypatch.setattr(main, "CandidateManifestHandler",
                        lambda **kw: SimpleNamespace(handle=lambda release_id: None))
    main.main()

    _RecordingConsumer.instances[0].message_handler(
        {b"payload": json.dumps({"release_id": "rel-1", "manifest_keys": []}).encode()}
    )

    assert captured["bucket"] == "continuo"


def test_main_logs_at_the_level_log_level_names(monkeypatch):
    _common_monkeypatches(monkeypatch)
    monkeypatch.setenv("LOG_LEVEL", "debug")
    root = logging.getLogger()
    previous = root.level
    try:
        main.main()
        assert root.level == logging.DEBUG
    finally:
        root.setLevel(previous)


def test_main_refuses_an_unknown_log_level(monkeypatch):
    _common_monkeypatches(monkeypatch)
    monkeypatch.setenv("LOG_LEVEL", "verbose")
    with pytest.raises(RuntimeError, match="LOG_LEVEL"):
        main.main()


@pytest.mark.parametrize("payload_tags, handed", [
    ({"service-1": "reg/service-1:abc"}, {"service-1": "reg/service-1:abc"}),
    (None, None),
], ids=["present", "absent"])
def test_main_hands_the_handler_the_requests_image_tags(monkeypatch, payload_tags, handed):
    _common_monkeypatches(monkeypatch)
    captured = {}
    monkeypatch.setattr(main, "S3Source", lambda **kw: SimpleNamespace(cleanup=lambda: None))
    monkeypatch.setattr(main, "CandidateManifestHandler",
                        lambda **kw: captured.update(kw) or SimpleNamespace(handle=lambda release_id: None))
    main.main()
    payload = {"release_id": "rel-1", "manifest_keys": []}
    if payload_tags is not None:
        payload["image_tags"] = payload_tags

    _RecordingConsumer.instances[0].message_handler({b"payload": json.dumps(payload).encode()})

    assert captured["image_tags"] == handed


@pytest.mark.parametrize("payload_digests, handed", [
    ({"service-1": "sha256:" + "0c" * 32}, {"service-1": "sha256:" + "0c" * 32}),
    (None, {}),
], ids=["present", "absent"])
def test_main_hands_the_handler_the_requests_image_digests(monkeypatch, payload_digests, handed):
    _common_monkeypatches(monkeypatch)
    captured = {}
    monkeypatch.setattr(main, "S3Source", lambda **kw: SimpleNamespace(cleanup=lambda: None))
    monkeypatch.setattr(main, "CandidateManifestHandler",
                        lambda **kw: captured.update(kw) or SimpleNamespace(handle=lambda release_id: None))
    main.main()
    payload = {"release_id": "rel-1", "manifest_keys": [], "image_tags": {}}
    if payload_digests is not None:
        payload["image_digests"] = payload_digests

    _RecordingConsumer.instances[0].message_handler({b"payload": json.dumps(payload).encode()})

    assert captured["image_digests"] == handed


def test_main_hands_each_handler_the_artifact_writer_and_the_outage_test(monkeypatch):
    """The handler writes the artifact through the composition root's writer and
    re-raises an S3 outage only when the consumer's own classifier calls it one."""
    _common_monkeypatches(monkeypatch)
    captured = {}
    monkeypatch.setattr(main, "S3Source", lambda **kw: SimpleNamespace(cleanup=lambda: None))
    monkeypatch.setattr(main, "CandidateManifestHandler",
                        lambda **kw: captured.update(kw) or SimpleNamespace(handle=lambda release_id: None))
    main.main()

    _RecordingConsumer.instances[0].message_handler({b"payload": json.dumps({
        "release_id": "rel-1", "manifest_keys": [], "image_tags": {},
    }).encode()})

    assert isinstance(captured["artifact_writer"], TopologyArtifactWriter)
    assert captured["is_infrastructure_error"] is is_infrastructure


def test_main_hands_each_handler_the_contract_bundle_writer_over_the_installs_bucket(monkeypatch):
    _common_monkeypatches(monkeypatch)
    captured = {}
    monkeypatch.setattr(main, "S3Source", lambda **kw: SimpleNamespace(cleanup=lambda: None))
    monkeypatch.setattr(main, "CandidateManifestHandler",
                        lambda **kw: captured.update(kw) or SimpleNamespace(handle=lambda release_id: None))
    main.main()

    _RecordingConsumer.instances[0].message_handler({b"payload": json.dumps({
        "release_id": "rel-1", "manifest_keys": [], "image_tags": {},
    }).encode()})

    writer = captured["contract_bundle_writer"]
    assert isinstance(writer, ContractBundleWriter)
    assert writer._bucket == "continuo"


def test_main_hands_every_handler_the_one_validator_of_the_process(monkeypatch):
    """A handler is built for each release. They share one validator, so a contract unchanged
    since an earlier release is answered from its memory, and no other validator exists to
    forget it."""
    _common_monkeypatches(monkeypatch)
    built = []
    monkeypatch.setattr(main, "S3Source", lambda **kw: SimpleNamespace(cleanup=lambda: None))
    monkeypatch.setattr(main, "CandidateManifestHandler",
                        lambda **kw: built.append(kw) or SimpleNamespace(handle=lambda release_id: None))
    main.main()
    release = {b"payload": json.dumps({"release_id": "rel-1", "manifest_keys": [], "image_tags": {}}).encode()}

    _RecordingConsumer.instances[0].message_handler(release)
    _RecordingConsumer.instances[0].message_handler(release)

    first, second = (kwargs["validator"] for kwargs in built)
    assert isinstance(first, ContractValidator)
    assert first is second


def test_main_publishes_parse_results_on_the_v2_stream_as_this_component(monkeypatch):
    _common_monkeypatches(monkeypatch)
    built = []
    monkeypatch.setattr(main, "CandidateManifestPublisher",
                        lambda *a, **kw: built.append((a, kw)) or object())

    main.main()

    ((args, kwargs),) = built
    assert args[1] == RELEASE_PARSED_V1
    assert kwargs["producer"] == COMPONENT_NAME


def test_main_announces_the_library_version_the_handler_writes_its_bundle_with(monkeypatch):
    """The version on release.parsed:v1 is the installed one, the same
    the contract bundle's `continuo_contracts` and the producer check use."""
    _common_monkeypatches(monkeypatch)
    built = []
    monkeypatch.setattr(main, "CandidateManifestPublisher",
                        lambda *a, **kw: built.append(kw) or object())

    main.main()

    (kwargs,) = built
    assert kwargs["continuo_contracts"] == LIBRARY_VERSION


def test_main_signs_in_to_redis_through_the_credential_provider(monkeypatch):
    """The Redis client takes its credentials from the provider, which reads
    them on every connection, and the URL carries none."""
    _common_monkeypatches(monkeypatch)
    calls = []
    monkeypatch.setattr(main.redis, "from_url", lambda *a, **kw: calls.append((a, kw)) or object())

    main.main()

    ((args, kwargs),) = calls
    assert args == ("redis://localhost:6379/0",)
    assert isinstance(kwargs["credential_provider"], EnvOrFileCredentialProvider)


def test_main_hands_boto3_the_keys_read_through_read_secret(monkeypatch, tmp_path):
    _common_monkeypatches(monkeypatch)
    key_file = tmp_path / "AWS_ACCESS_KEY_ID"
    key_file.write_text("file-key\n")
    monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID_FILE", str(key_file))
    clients = []
    monkeypatch.setitem(
        sys.modules, "boto3",
        SimpleNamespace(client=lambda *a, **kw: clients.append(kw) or object()),
    )

    main.main()

    assert clients[0]["aws_access_key_id"] == "file-key"
    assert clients[0]["aws_secret_access_key"] == "secret"


def test_main_runs_the_permission_fence_on_its_redis_client_before_consuming(monkeypatch):
    """main checks the Redis login it signs in as, in the REDIS_ACL_MODE the
    install declares, before any consumer starts."""
    _common_monkeypatches(monkeypatch)
    client = object()
    monkeypatch.setattr(main.redis, "from_url", lambda *a, **kw: client)
    monkeypatch.setenv("REDIS_ACL_MODE", "perComponent")
    calls = []

    def _fence(redis_client, mode):
        calls.append((redis_client, mode, len(_RecordingConsumer.instances)))

    monkeypatch.setattr(main, "check_permission_fence", _fence)
    main.main()
    assert calls == [(client, "perComponent", 0)]


def test_main_stops_when_the_permission_fence_refuses_the_login(monkeypatch):
    _common_monkeypatches(monkeypatch)

    def _fence(redis_client, mode):
        raise PermissionFenceError("redis login keywide can read keys outside its own")

    monkeypatch.setattr(main, "check_permission_fence", _fence)
    with pytest.raises(PermissionFenceError):
        main.main()
    assert _RecordingConsumer.instances == []


@pytest.mark.parametrize("raw, enabled", [(None, False), ("", False), ("false", False), ("true", True)])
def test_main_passes_the_switch_to_the_handler(monkeypatch, raw, enabled):
    """main reads ONTOLOGY_ENABLED once and hands the handler the answer, so the switch the
    chart renders reaches the code that acts on it."""
    _common_monkeypatches(monkeypatch)
    if raw is None:
        monkeypatch.delenv("ONTOLOGY_ENABLED", raising=False)
    else:
        monkeypatch.setenv("ONTOLOGY_ENABLED", raw)
    captured = {}

    class FakeCandidateHandler:
        def __init__(self, **kw):
            captured.update(kw)

        def handle(self, release_id):
            pass

    monkeypatch.setattr(main, "CandidateManifestHandler", FakeCandidateHandler)
    monkeypatch.setattr(main, "S3Source", lambda **kw: SimpleNamespace(cleanup=lambda: None))

    main.main()
    _RecordingConsumer.instances[0].message_handler({b"payload": json.dumps({
        "release_id": "rel-1", "manifest_keys": [], "image_tags": {},
    }).encode()})

    assert captured["ontology_enabled"] is enabled


def test_main_refuses_an_unreadable_ontology_switch(monkeypatch):
    _common_monkeypatches(monkeypatch)
    monkeypatch.setenv("ONTOLOGY_ENABLED", "yes")
    with pytest.raises(RuntimeError, match="ONTOLOGY_ENABLED"):
        main.main()
