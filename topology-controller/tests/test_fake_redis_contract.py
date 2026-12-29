"""FakeRedisStreams answers the stream commands of the component as a real Redis does.

Each case runs twice with the same assertions: over the fake, and over the Redis the
environment names (the redis_streams fixture of tests/conftest.py).
"""
import pytest
import redis.exceptions

from adapters.redis.keys import key
from streams_contract import RELEASE_REQUESTED_V1

_KEY = key(RELEASE_REQUESTED_V1)
_GROUP = "group"
_A_MINUTE_MS = 60_000


@pytest.fixture
def group(redis_streams):
    """The server under test, holding the stream _KEY with the group _GROUP."""
    redis_streams.xgroup_create(_KEY, _GROUP, id="0", mkstream=True)
    return redis_streams


def _add(server, *payloads: str) -> list[bytes]:
    return [server.xadd(_KEY, {"payload": payload}) for payload in payloads]


def _read(server, count: int = 10):
    return server.xreadgroup(_GROUP, "reader", {_KEY: ">"}, count=count, block=10)


def _pending(server) -> list[tuple[bytes, bytes, int]]:
    return [(entry["message_id"], entry["consumer"], entry["times_delivered"])
            for entry in server.xpending_range(_KEY, _GROUP, min="-", max="+", count=100)]


def _age(server, *ids: bytes) -> None:
    server.xclaim(_KEY, _GROUP, "reader", min_idle_time=0, message_ids=list(ids), idle=_A_MINUTE_MS, justid=True)


def test_the_groups_of_a_missing_key_answer_no_such_key(redis_streams):
    with pytest.raises(redis.exceptions.ResponseError, match="no such key"):
        redis_streams.xinfo_groups(_KEY)


def test_a_group_that_exists_is_not_created_again(group):
    with pytest.raises(redis.exceptions.ResponseError, match="BUSYGROUP"):
        group.xgroup_create(_KEY, _GROUP, id="0", mkstream=True)


def test_an_acknowledgement_on_a_missing_group_counts_nothing(redis_streams):
    assert redis_streams.xack(_KEY, _GROUP, b"1-0") == 0


def test_an_append_that_may_not_create_the_stream_answers_nothing_on_a_missing_key(redis_streams):
    assert redis_streams.xadd(_KEY, {"payload": "a"}, nomkstream=True) is None

    with pytest.raises(redis.exceptions.ResponseError, match="no such key"):
        redis_streams.xinfo_groups(_KEY)


def test_a_read_of_a_missing_group_answers_nogroup(redis_streams):
    with pytest.raises(redis.exceptions.ResponseError, match="NOGROUP"):
        _read(redis_streams)


def test_a_read_gives_the_next_entries_in_order_and_makes_them_pending(group):
    first, second, third = _add(group, "a", "b", "c")

    [[name, entries]] = _read(group, count=2)

    assert name == _KEY.encode()
    assert [tuple(entry) for entry in entries] == [(first, {b"payload": b"a"}), (second, {b"payload": b"b"})]
    assert _pending(group) == [(first, b"reader", 1), (second, b"reader", 1)]
    [info] = group.xinfo_groups(_KEY)
    assert (info["name"], info["pending"], info["last-delivered-id"]) == (_GROUP.encode(), 2, second)
    [[_, entries]] = _read(group)
    assert [msg_id for msg_id, _ in entries] == [third]
    assert not _read(group)


def test_an_acknowledged_entry_is_no_longer_pending(group):
    first, second = _add(group, "a", "b")
    _read(group)

    assert group.xack(_KEY, _GROUP, first) == 1
    assert group.xack(_KEY, _GROUP, first) == 0

    assert _pending(group) == [(second, b"reader", 1)]
    assert group.xpending_range(_KEY, _GROUP, min=first, max=first, count=1) == []
    [entry] = group.xpending_range(_KEY, _GROUP, min=second, max=second, count=1)
    assert entry["message_id"] == second


def test_a_claim_with_justid_gives_the_ids_and_counts_no_delivery(group):
    first, second = _add(group, "a", "b")
    _read(group)
    group.xack(_KEY, _GROUP, first)

    claimed = group.xclaim(_KEY, _GROUP, "other", min_idle_time=0, message_ids=[first, second], justid=True)

    assert claimed == [second], "an entry that is not pending is not claimed"
    assert _pending(group) == [(second, b"other", 1)]


def test_a_sweep_claims_the_idle_entries_page_by_page_and_counts_a_delivery(group):
    first, second, third, fresh = _add(group, "a", "b", "c", "d")
    _read(group)
    _age(group, first, second, third)

    def sweep(start_id):
        return group.xautoclaim(_KEY, _GROUP, "sweeper", min_idle_time=_A_MINUTE_MS, start_id=start_id, count=2)

    cursor, page = sweep("0-0")[:2]
    assert (cursor, [tuple(entry) for entry in page]) == (
        third, [(first, {b"payload": b"a"}), (second, {b"payload": b"b"})])
    cursor, page = sweep(cursor)[:2]
    assert (cursor, [tuple(entry) for entry in page]) == (b"0-0", [(third, {b"payload": b"c"})])
    assert _pending(group) == [(first, b"sweeper", 2), (second, b"sweeper", 2), (third, b"sweeper", 2),
                               (fresh, b"reader", 1)]
