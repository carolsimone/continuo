"""What Consumer.stop() leaves behind: the message in progress settles, and nothing else
is started, so every other message stays unread or pending for the next process.

Each test runs over FakeRedisStreams and over the Redis the environment names (the
redis_streams fixture of tests/conftest.py)."""
import threading

import pytest

import adapters.redis.consumer as consumer_mod
from adapters.redis.consumer import _RECLAIM_MIN_IDLE_MS, Consumer
from adapters.redis.keys import key
from config.config import COMPONENT_NAME
from service.errors import PermanentMessageError
from streams_contract import (
    CONSUMER_DEAD_LETTER_V1,
    RELEASE_REQUESTED_V1,
    TOPOLOGY_CONTROLLER_RELEASE_REQUESTED,
)

_KEY = key(RELEASE_REQUESTED_V1)
_DEAD_LETTERS = key(CONSUMER_DEAD_LETTER_V1)
_GROUP = TOPOLOGY_CONTROLLER_RELEASE_REQUESTED
_OVER_A_MINUTE_MS = 61_000


@pytest.fixture
def server(redis_streams):
    redis_streams.xgroup_create(_KEY, _GROUP, id="0", mkstream=True)
    return redis_streams


def _stop_in_a_moment(consumer: Consumer) -> None:
    threading.Timer(0.1, consumer.stop).start()


class _StopOn:
    """A ConsumerObserver that stops the consumer when it hears of `event`: at once, so the
    stop comes before the consumer goes on, or a moment later, so it comes in the wait that
    follows a "paused"."""

    def __init__(self, event: str) -> None:
        self._event = event
        self.consumer: Consumer | None = None

    def _hear(self, event: str) -> None:
        if event != self._event:
            return
        if event == "paused":
            _stop_in_a_moment(self.consumer)
        else:
            self.consumer.stop()

    def handled(self, stream, group, result, seconds) -> None:
        self._hear(result)

    def dead_lettered(self, stream, group, kind) -> None:
        self._hear("dead_lettered")

    def paused(self, stream, group) -> None:
        self._hear("paused")


def _consumer(server, handler, stop_on: str = "never") -> Consumer:
    observer = _StopOn(stop_on)
    observer.consumer = Consumer(server, RELEASE_REQUESTED_V1, _GROUP, handler, component_name=COMPONENT_NAME,
                                 observer=observer)
    return observer.consumer


def _run_to_its_end(consumer: Consumer) -> None:
    """Run start(), which must return within 2 s: a read blocks for 1 s, and the waits a
    stop ends are longer."""
    thread = threading.Thread(target=consumer.start, daemon=True)
    thread.start()
    thread.join(timeout=2)
    assert not thread.is_alive(), "start() did not return after stop()"


def _add(server, *payloads: str) -> list[bytes]:
    return [server.xadd(_KEY, {"payload": payload}) for payload in payloads]


def _pending(server) -> dict[bytes, int]:
    """The deliveries of each message still pending, by its id."""
    return {entry["message_id"]: entry["times_delivered"]
            for entry in server.xpending_range(_KEY, _GROUP, min="-", max="+", count=100)}


def _taken_at_once_by_the_next_process(server) -> list[bytes]:
    """The messages the first sweep of a new consumer takes, with no time passing."""
    _, claimed, _ = server.xautoclaim(_KEY, _GROUP, "next", min_idle_time=_RECLAIM_MIN_IDLE_MS, start_id="0-0", count=100)
    return [msg_id for msg_id, _ in claimed]


def _last_read(server) -> bytes:
    return server.xinfo_groups(_KEY)[0]["last-delivered-id"]


def _raising(exc: Exception):
    def handler(_fields):
        raise exc
    return handler


def test_a_consumer_stopped_before_it_starts_reads_nothing(server):
    _add(server, "a")
    consumer = _consumer(server, _raising(AssertionError("no message may be handled")))
    consumer.stop()

    _run_to_its_end(consumer)

    assert _last_read(server) == b"0-0"


def test_the_message_in_progress_is_acknowledged_and_the_rest_of_its_batch_is_given_back(server):
    _, second, third = _add(server, "a", "b", "c")
    handled = []
    consumer = _consumer(server, lambda fields: handled.append(fields[b"payload"]), stop_on="ok")

    _run_to_its_end(consumer)

    assert handled == [b"a"]
    assert _pending(server) == {second: 1, third: 1}
    assert _taken_at_once_by_the_next_process(server) == [second, third]


def test_a_message_that_a_read_brings_after_the_stop_is_given_back(server):
    """The stop can come while the read waits for messages."""
    [message] = _add(server, "a")
    consumer = _consumer(server, _raising(AssertionError("no message may be handled")))
    read = server.xreadgroup

    def read_after_the_stop(*args, **kwargs):
        consumer.stop()
        return read(*args, **kwargs)

    server.xreadgroup = read_after_the_stop

    _run_to_its_end(consumer)

    assert _pending(server) == {message: 1}
    assert _taken_at_once_by_the_next_process(server) == [message]


def test_a_consumer_stopped_in_its_sweep_claims_no_other_page_and_reads_no_new_message(server):
    left_pending = _add(server, *(f"left by a dead consumer {n}" for n in range(11)))
    server.xreadgroup(_GROUP, "dead", {_KEY: ">"}, count=11, block=1)
    server.xclaim(_KEY, _GROUP, "dead", min_idle_time=0, message_ids=left_pending, idle=_OVER_A_MINUTE_MS, justid=True)
    _add(server, "new")
    handled = []
    consumer = _consumer(server, lambda fields: handled.append(fields[b"payload"]), stop_on="ok")

    _run_to_its_end(consumer)

    assert handled == [b"left by a dead consumer 0"]
    assert _pending(server) == {**dict.fromkeys(left_pending[1:10], 2), left_pending[10]: 1}
    assert _last_read(server) == left_pending[-1], "the new message is unread"


def test_a_stop_ends_the_wait_after_a_failed_pass(server):
    def unreachable(*_args, **_kwargs):
        raise ConnectionError("Redis is away")

    server.xautoclaim = unreachable
    consumer = _consumer(server, _raising(AssertionError("no message may be handled")))
    _stop_in_a_moment(consumer)

    _run_to_its_end(consumer)


def test_a_stop_ends_the_pause_of_an_outage_and_the_message_stays_pending(server, monkeypatch):
    monkeypatch.setattr(consumer_mod, "_INFRA_BACKOFF_BASE_S", 30.0)
    [message] = _add(server, "a")
    calls = []

    def handler(fields):
        calls.append(fields)
        raise ConnectionError("S3 is away")

    _run_to_its_end(_consumer(server, handler, stop_on="paused"))

    assert len(calls) == 1, "the handler is not run again"
    assert _pending(server) == {message: 1}


def test_a_stop_ends_the_retries_of_a_dead_letter_and_the_message_stays_pending(server):
    """The dead-letter stream does not exist, so no append succeeds."""
    [message] = _add(server, "a")

    _run_to_its_end(_consumer(server, _raising(PermanentMessageError("bad")), stop_on="permanent"))

    assert _pending(server) == {message: 1}


def test_a_message_that_fails_for_good_after_the_stop_is_still_dead_lettered(server):
    server.xgroup_create(_DEAD_LETTERS, "readers", id="0", mkstream=True)
    _add(server, "a")

    _run_to_its_end(_consumer(server, _raising(PermanentMessageError("bad")), stop_on="permanent"))

    assert len(server.xreadgroup("readers", "reader", {_DEAD_LETTERS: ">"}, count=10, block=1)[0][1]) == 1
    assert _pending(server) == {}
