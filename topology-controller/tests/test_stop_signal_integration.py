"""main.py, run as a process of its own, ends with exit code 0 on a stop signal.

The exit code is the check, not only the end: outside a container the process is not
process 1, so a process with no handler of its own ends on SIGTERM too, with -15.

The tests need the Redis and the S3 store the environment names (tests/conftest.py).
"""
import base64
import json
import os
import pathlib
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from urllib.parse import urlsplit

import pytest

from adapters.redis.keys import key
from streams_contract import RELEASE_PARSED_V1, RELEASE_REQUESTED_V1, TOPOLOGY_CONTROLLER_RELEASE_REQUESTED

_ROOT = pathlib.Path(__file__).resolve().parents[1]
_KEY = key(RELEASE_REQUESTED_V1)
_GROUP = TOPOLOGY_CONTROLLER_RELEASE_REQUESTED

_INSTALL_KEY = base64.b64encode(bytes(32)).decode()

# The start of the process takes about 2 s, mostly its imports.
_START_LIMIT_S = 20.0
# main.py with a shorter limit for the message in progress, so no test waits the real one.
_WITH_A_SHORT_LIMIT = ("-c", "import functools, main; "
                             "main.wait_for_end = functools.partial(main.wait_for_end, limit_s=0.5); main.main()")
# A process with nothing in progress ends within the second its blocking read lasts.
_EXIT_WITHIN_S = 5.0


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_until(condition: Callable[[], bool], limit_s: float, what: str) -> None:
    deadline = time.monotonic() + limit_s
    while not condition():
        assert time.monotonic() < deadline, f"{what}: not within {limit_s:.0f}s"
        time.sleep(0.05)


class Component:
    """main.py running as a process of its own, with the environment of the tests, free
    ports, an install key of its own and what env adds."""

    def __init__(self, log_path: pathlib.Path, command: tuple[str, ...], env: dict[str, str]) -> None:
        self._log_path = log_path
        with log_path.open("wb") as log:
            self.process = subprocess.Popen(
                [sys.executable, *command], cwd=_ROOT, stderr=log,
                env={**os.environ, "HTTP_PORT": str(_free_port()), "METRICS_PORT": str(_free_port()),
                     "OBJECT_ENCRYPTION_KEY": _INSTALL_KEY, **env},
            )

    @property
    def log(self) -> str:
        return self._log_path.read_text()

    def wait_for_log(self, text: str) -> None:
        def logged() -> bool:
            assert self.process.poll() is None, f"the process ended early:\n{self.log}"
            return text in self.log

        _wait_until(logged, _START_LIMIT_S, f"the log line {text!r}")

    def exit_code(self, limit_s: float) -> int:
        """The exit code of the process, which must end within limit_s."""
        try:
            return self.process.wait(timeout=limit_s)
        except subprocess.TimeoutExpired:
            pytest.fail(f"the process still runs {limit_s:.0f}s after the signal:\n{self.log}")


class HeldStore:
    """A relay in front of the S3 store that holds every connection until open() is called,
    so a release stays in its download for as long as the test wants. The bytes pass
    through unchanged: the store itself answers."""

    def __init__(self, store_url: str) -> None:
        target = urlsplit(store_url)
        self._target = (target.hostname, target.port or 80)
        self._listener = socket.create_server(("127.0.0.1", 0))
        self._open = threading.Event()
        self._sockets = [self._listener]
        self.reached = threading.Event()
        self.url = f"http://127.0.0.1:{self._listener.getsockname()[1]}"
        threading.Thread(target=self._accept, daemon=True).start()

    def open(self) -> None:
        self._open.set()

    def close(self) -> None:
        self._open.set()
        for s in self._sockets:
            s.close()

    def _accept(self) -> None:
        while True:
            try:
                client, _ = self._listener.accept()
            except OSError:  # close() closed the listener
                return
            self.reached.set()
            threading.Thread(target=self._serve, args=(client,), daemon=True).start()

    def _serve(self, client: socket.socket) -> None:
        self._open.wait()
        store = socket.create_connection(self._target)
        self._sockets += [client, store]
        threading.Thread(target=self._pipe, args=(client, store), daemon=True).start()
        self._pipe(store, client)

    @staticmethod
    def _pipe(source: socket.socket, sink: socket.socket) -> None:
        try:
            while chunk := source.recv(65536):
                sink.sendall(chunk)
            sink.shutdown(socket.SHUT_WR)
        except OSError:  # one side is closed
            pass


@pytest.fixture
def held_store(s3_store) -> Iterator[HeldStore]:
    held = HeldStore(os.environ["S3_ENDPOINT_URL"])
    yield held
    held.close()


@pytest.fixture
def start_component(tmp_path, s3_store, real_redis) -> Iterator[Callable[..., Component]]:
    """Starts components that read the Redis of real_redis, with its login."""
    started: list[Component] = []
    server = real_redis.get_connection_kwargs()
    redis_env = {
        "REDIS_URL": f"redis://{server['host']}:{server['port']}/{server['db']}",
        "REDIS_USERNAME": server["username"], "REDIS_PASSWORD": server["password"],
        # The login may create streams, which the permission fence refuses.
        "REDIS_ACL_MODE": "shared",
    }

    def start(command: tuple[str, ...] = ("main.py",), **env: str) -> Component:
        started.append(Component(tmp_path / f"component-{len(started)}.log", command, {**redis_env, **env}))
        return started[-1]

    yield start

    for component in started:
        component.process.kill()
        component.process.wait()


def _create_group(real_redis) -> None:
    real_redis.xgroup_create(_KEY, _GROUP, id="0", mkstream=True)


def _wait_until_reading(real_redis) -> None:
    """Redis lists a consumer of the group from its first read on."""
    _wait_until(lambda: bool(real_redis.xinfo_consumers(_KEY, _GROUP)), _START_LIMIT_S, "a consumer reads the group")


@pytest.mark.parametrize("stop", [signal.SIGTERM, signal.SIGINT], ids=lambda s: s.name)
def test_a_stop_signal_ends_a_component_that_waits_for_messages(real_redis, start_component, stop):
    _create_group(real_redis)
    component = start_component()
    _wait_until_reading(real_redis)

    component.process.send_signal(stop)

    assert component.exit_code(_EXIT_WITHIN_S) == 0, component.log


def test_a_stop_signal_ends_a_component_that_still_imports_its_code(start_component):
    """-X importtime writes a line for each module as it is imported, and redis is the
    first of the large ones."""
    component = start_component(command=("-X", "importtime", "main.py"))
    component.wait_for_log("redis.exceptions")

    component.process.send_signal(signal.SIGTERM)

    assert component.exit_code(_EXIT_WITHIN_S) == 0, component.log


def test_a_stop_signal_ends_a_component_that_waits_for_its_group(real_redis, start_component):
    component = start_component()
    # The third poll of the group starts a wait of 4 s, which the limit below is shorter than.
    component.wait_for_log("retry_in=4s")

    component.process.send_signal(signal.SIGTERM)

    assert component.exit_code(3.0) == 0, component.log


def test_a_stop_signal_ends_a_component_that_waits_for_redis_to_answer(start_component):
    component = start_component(REDIS_URL=f"redis://127.0.0.1:{_free_port()}", REDIS_ACL_MODE="perComponent")
    component.wait_for_log("Redis not reachable yet")

    component.process.send_signal(signal.SIGTERM)

    assert component.exit_code(_EXIT_WITHIN_S) == 0, component.log


def _request_release(real_redis, s3_store, release_id: str) -> bytes:
    """Ask for a release whose one bundle is no JSON, which the component answers with one
    failed result on release.parsed, and return the id of the request."""
    bundle = s3_store.key(f"{release_id}/odcs-bundle.json")
    s3_store.put(bundle, b"no JSON")
    return real_redis.xadd(_KEY, {"payload": json.dumps({
        "release_id": release_id,
        "manifest_keys": [{"project": "p", "s3_uri": f"s3://{s3_store.bucket}/{bundle}", "kind": "python"}],
        "image_tags": {"p": "v1"},
    })})


def _parsed_releases(real_redis) -> list[str]:
    return [json.loads(fields[b"payload"])["release_id"]
            for _, fields in real_redis.xrange(key(RELEASE_PARSED_V1))]


def test_a_stop_signal_lets_the_message_in_progress_finish_and_reads_no_other(
        real_redis, s3_store, held_store, start_component):
    _create_group(real_redis)
    real_redis.xgroup_create(key(RELEASE_PARSED_V1), "test", mkstream=True)
    component = start_component(S3_ENDPOINT_URL=held_store.url)
    in_progress = _request_release(real_redis, s3_store, "rel-in-progress")
    assert held_store.reached.wait(_START_LIMIT_S), component.log

    component.process.send_signal(signal.SIGTERM)
    _request_release(real_redis, s3_store, "rel-after-the-signal")
    held_store.open()

    assert component.exit_code(_EXIT_WITHIN_S) == 0, component.log
    assert _parsed_releases(real_redis) == ["rel-in-progress"]
    [group] = real_redis.xinfo_groups(_KEY)
    assert group["pending"] == 0, "the message in progress is acknowledged"
    assert group["last-delivered-id"] == in_progress, "the message that came after the signal is unread"


def test_a_message_that_the_waiting_read_brings_right_after_the_signal_is_not_started(
        real_redis, s3_store, start_component):
    _create_group(real_redis)
    real_redis.xgroup_create(key(RELEASE_PARSED_V1), "test", mkstream=True)
    component = start_component()
    _wait_until_reading(real_redis)

    component.process.send_signal(signal.SIGTERM)
    _request_release(real_redis, s3_store, "rel-after-the-signal")

    assert component.exit_code(_EXIT_WITHIN_S) == 0, component.log
    assert _parsed_releases(real_redis) == []


def test_a_download_that_hangs_does_not_keep_the_process_alive(real_redis, s3_store, held_store, start_component):
    _create_group(real_redis)
    component = start_component(command=_WITH_A_SHORT_LIMIT, S3_ENDPOINT_URL=held_store.url)
    _request_release(real_redis, s3_store, "rel-hanging")
    assert held_store.reached.wait(_START_LIMIT_S), component.log

    component.process.send_signal(signal.SIGTERM)

    assert component.exit_code(_EXIT_WITHIN_S) == 0, component.log
    [group] = real_redis.xinfo_groups(_KEY)
    assert group["pending"] == 1, "the message is delivered again to the next process"
