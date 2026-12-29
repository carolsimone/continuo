"""exit_on_stop_signal, which holds while the process starts, and wait_for_end, which the
main thread runs while the consumer's thread works.

The tests of wait_for_end run a real Consumer over FakeRedisStreams, and give it a function
of their own to end the process with: os._exit would end the tests."""
import pathlib
import signal
import subprocess
import sys
import threading
from collections.abc import Callable, Iterator

import pytest

from adapters.redis.consumer import Consumer
from adapters.redis.keys import key
from adapters.stop_signal import StopRequest, wait_for_end
from config.config import COMPONENT_NAME
from streams_contract import RELEASE_REQUESTED_V1, TOPOLOGY_CONTROLLER_RELEASE_REQUESTED
from tests.fakes import FakeRedisStreams

_ROOT = pathlib.Path(__file__).resolve().parents[1]
_KEY = key(RELEASE_REQUESTED_V1)
_GROUP = TOPOLOGY_CONTROLLER_RELEASE_REQUESTED


class _Work:
    """A message in progress that ends when the test calls finish()."""

    def __init__(self) -> None:
        self.started = threading.Event()
        self.finish = threading.Event()

    def __call__(self, _fields: dict) -> None:
        self.started.set()
        self.finish.wait()


@pytest.fixture
def server() -> FakeRedisStreams:
    fake = FakeRedisStreams()
    fake.xgroup_create(_KEY, _GROUP, id="0", mkstream=True)
    fake.xadd(_KEY, {"payload": "a"})
    return fake


@pytest.fixture
def work() -> _Work:
    return _Work()


@pytest.fixture
def consumer(server, work) -> Consumer:
    return Consumer(server, RELEASE_REQUESTED_V1, _GROUP, work, component_name=COMPONENT_NAME)


@pytest.fixture
def thread(consumer, work) -> Iterator[threading.Thread]:
    """The consumer's thread, with the message in progress. It ends with the test."""
    running = threading.Thread(target=consumer.start, daemon=True)
    running.start()
    assert work.started.wait(timeout=5)
    yield running
    work.finish.set()
    consumer.stop()
    running.join(timeout=5)


def _pending(server) -> int:
    return server.xinfo_groups(_KEY)[0]["pending"]


@pytest.fixture
def send_stop_signal(consumer) -> Iterator[Callable[[], StopRequest]]:
    """Sends this process a SIGTERM the consumer listens to, and returns what received it."""
    before = {s: signal.getsignal(s) for s in (signal.SIGTERM, signal.SIGINT)}
    request = StopRequest()
    request.listen(consumer.stop)

    def send() -> StopRequest:
        signal.raise_signal(signal.SIGTERM)
        return request

    yield send

    for stop_signal, handler in before.items():
        signal.signal(stop_signal, handler)


def test_a_stop_signal_ends_the_process_where_python_drops_an_exception():
    """Python prints an exception that a weakref callback raises and goes on, and the import
    of a module runs such callbacks."""
    process = subprocess.run([sys.executable, "-c", """
import os, signal, weakref
from adapters.stop_signal import exit_on_stop_signal

class Module: pass

exit_on_stop_signal()
module = Module()
ref = weakref.ref(module, lambda _: os.kill(os.getpid(), signal.SIGTERM))
del module
raise SystemExit("the process went on after the signal")
"""], cwd=_ROOT, capture_output=True, text=True, timeout=30)

    assert process.returncode == 0, process.stderr


def test_a_message_that_outlives_the_limit_stays_pending_and_the_process_ends(server, thread, send_stop_signal):
    exit_codes = []

    wait_for_end(thread, send_stop_signal(), limit_s=0.05, end_process=exit_codes.append)

    assert exit_codes == [0]
    assert _pending(server) == 1


def test_a_message_that_finishes_within_the_limit_is_acknowledged_and_main_goes_on(server, thread, work, send_stop_signal):
    request = send_stop_signal()
    work.finish.set()
    exit_codes = []

    wait_for_end(thread, request, limit_s=5, end_process=exit_codes.append)

    assert not thread.is_alive()
    assert _pending(server) == 0
    assert exit_codes == [], "the process ends by itself once main() returns"


def test_the_signal_itself_stops_the_consumer(server, thread, work, send_stop_signal):
    """No message is started in the time wait_for_end takes to see the signal."""
    server.xadd(_KEY, {"payload": "b"})

    send_stop_signal()
    work.finish.set()
    thread.join(timeout=5)

    assert not thread.is_alive()
    assert server.xinfo_groups(_KEY)[0]["last-delivered-id"] == b"1-0", "the second message is unread"
