import logging
import threading
import time
import uuid
from collections.abc import Callable
from datetime import datetime, timezone
from typing import Protocol, runtime_checkable

from redis import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError as RedisResponseError
from redis.exceptions import TimeoutError as RedisTimeoutError

from adapters.redis import keys
from adapters.redis.dead_letter import as_text, build_fields, tenant_of
from adapters.redis.error_class import ErrorClass, classify
from adapters.redis.redrive import route
from domain.contract_vocabulary import DeadLetterKind
from streams_contract import CONSUMER_DEAD_LETTER_V1

logger = logging.getLogger(__name__)

# Only reclaim messages that have been pending longer than this. A live peer
# may legitimately hold a message for the duration of an S3 download + sqlglot
# resolve, which the window comfortably covers. A Python handler has no
# deadline, so with several replicas a handler that outlives the window can have
# its message reclaimed and run a second time by another replica.
_RECLAIM_MIN_IDLE_MS = 60_000

# How long start() waits for the consumer group to exist, polling XINFO GROUPS
# with a delay that starts at _STARTUP_INITIAL_DELAY_S and doubles up to
# _STARTUP_MAX_DELAY_S. The streams-init deploy step creates every group, and a
# process can win the race against it, or against its own Redis (on Kubernetes
# the Service DNS name may not resolve yet, under compose the server may not be
# accepting connections). Both clear themselves within seconds to minutes, and
# giving up on them ends the process, which costs far more than the wait:
# CrashLoopBackOff then holds the pod down on an exponential delay long after
# Redis is ready. The wait is bounded because a group that never appears is a
# deployment fault the process must signal by failing.
_STARTUP_TIMEOUT_S = 300.0
_STARTUP_INITIAL_DELAY_S = 1.0
_STARTUP_MAX_DELAY_S = 10.0

# The error replies that end the wait for the consumer group at once: the key
# holds another type, or the server does not have the command. Every other
# reply, a NOPERM included, is waited out within the startup window.
# redis-py drops the ERR code from the text of the error it raises.
_PERMANENT_BOOTSTRAP_PREFIXES = ("WRONGTYPE", "unknown command", "unknown subcommand")


def _is_permanent_bootstrap_reply(exc: RedisResponseError) -> bool:
    text = str(exc).removeprefix("ERR ")
    return text.startswith(_PERMANENT_BOOTSTRAP_PREFIXES)


# A message whose handler still fails transiently on this delivery is
# dead-lettered. The count is the pending entry's delivery counter.
_MAX_DELIVERIES = 5
# After an infrastructure error the consumer waits 1s, doubling to 60s, and
# refreshes its heartbeat and the idle time of the messages it has in hand every
# 5s while it waits.
_INFRA_BACKOFF_BASE_S = 1.0
_INFRA_BACKOFF_CAP_S = 60.0
_PAUSE_SLICE_S = 5.0
# Logged once per abandoned message, after its dead letter is written.
LOG_DEAD_LETTERED = "Message dead-lettered — ACKing to drop from PEL"


@runtime_checkable
class ConsumerObserver(Protocol):
    """What the consumer reports about the messages it handles, for an adapter
    that turns it into metrics. Only adapters use it: the consumer is itself an
    adapter, so the protocol stays here."""

    def handled(self, stream: str, group: str, result: str, seconds: float) -> None:
        """One handler call ended: result is "ok" or the name of its ErrorClass,
        seconds the time the call took."""
        ...

    def dead_lettered(self, stream: str, group: str, kind: str) -> None:
        """A message's dead letter was written, kind being its DeadLetterKind."""
        ...

    def paused(self, stream: str, group: str) -> None:
        """The consumer began waiting out an infrastructure error."""
        ...


class _NoConsumerObserver:
    """The observer of a consumer nobody measures: it ignores everything."""

    def handled(self, stream: str, group: str, result: str, seconds: float) -> None:
        pass

    def dead_lettered(self, stream: str, group: str, kind: str) -> None:
        pass

    def paused(self, stream: str, group: str) -> None:
        pass


class Consumer:
    def __init__(
        self,
        redis_client: Redis,
        stream_name: str,
        group_name: str,
        message_handler: Callable[[dict], None],
        *,
        component_name: str,
        clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
        observer: ConsumerObserver = _NoConsumerObserver(),
    ) -> None:
        # The name is the producer of every dead letter this consumer writes;
        # refuse to run unnamed rather than stamp an empty producer.
        if not component_name:
            raise ValueError(
                f"consumer of {stream_name!r}/{group_name!r} has an empty component_name: "
                "name the component that produces its dead letters"
            )
        self._redis = redis_client
        self._stream = stream_name
        # The prefixed key of the stream, the one key the consumer reads.
        self._key = keys.key(stream_name)
        self._group = group_name
        self._name = f"consumer-{uuid.uuid4().hex[:8]}"
        self._message_handler = message_handler
        # Names this component as the producer of the dead letters it writes.
        self._component = component_name
        self._now = clock
        self._observer = observer
        # The messages of the batch being read or the page being claimed that
        # have not settled yet, by (key, text id), in delivery order. The key is
        # the one the message came from. Settling means
        # being ACKed, dead-lettered and ACKed, or left pending for a retry. A
        # pause holds exactly these (see _hold).
        self._in_hand: dict[tuple[str, str], object] = {}
        # Stamped at the end of every start() loop pass (success or handled
        # failure) so a health check can tell "retrying through a Redis
        # outage" (heartbeat keeps advancing) apart from "the loop stopped
        # running" (heartbeat goes and stays stale) — see adapters/health.
        self.last_heartbeat = time.monotonic()
        # Set once by stop(), which another thread calls.
        self._stopping = threading.Event()

    def stop(self) -> None:
        """Make start() return once the message in progress, if any, is over.

        No other message is started: the others of its batch or page are given
        back (see _give_back), and so is what a read that already waits for
        messages, for one second at most, still brings. A message in progress
        that waits out an outage or a failing dead-letter write stays pending."""
        self._stopping.set()

    def _wait(self, seconds: float) -> None:
        """Wait, but no longer once stop() is called."""
        self._stopping.wait(seconds)

    def refresh_heartbeat(self) -> None:
        """Mark the consumer alive now. A message handler calls it between the
        units of a long message, so the health check sees a handler that is
        working through its nodes as running, and one that stopped as stale."""
        self.last_heartbeat = time.monotonic()

    def _await_group(self) -> None:
        """Return once the consumer group exists on the prefixed key, or once
        stop() is called.

        The consumer never creates the group. It polls until the prefixed key
        of its stream holds the group, advancing the heartbeat on every poll.
        A Redis it cannot reach, or any other error reply (a NOPERM while the
        login's rule is still being applied), is waited out like a missing
        group, and that error is raised once the window is spent. A reply no amount of waiting will fix (a key
        of the wrong type, a command the server does not have) is raised on the
        first attempt instead of burning the window, as in pkg/redis's
        StreamConsumer. A group still missing at the end raises RuntimeError.
        """
        deadline = time.monotonic() + _STARTUP_TIMEOUT_S
        delay = _STARTUP_INITIAL_DELAY_S
        attempt = 0
        while not self._stopping.is_set():
            attempt += 1
            self.last_heartbeat = time.monotonic()
            unreachable = None
            try:
                found = self._holds_group(self._key)
            except (RedisConnectionError, RedisTimeoutError) as e:
                found, unreachable = False, e
            except RedisResponseError as e:
                if _is_permanent_bootstrap_reply(e):
                    raise
                found, unreachable = False, e
            if found:
                return
            if time.monotonic() + delay > deadline:
                if unreachable is not None:
                    logger.error(
                        "Could not read the consumer groups after %.0fs and %d attempts; giving up: %s",
                        _STARTUP_TIMEOUT_S, attempt, unreachable,
                    )
                    raise unreachable
                raise RuntimeError(
                    f'consumer group "{self._group}" on "{self._key}" does not exist; '
                    "the streams-init step creates it"
                )
            if unreachable is not None:
                logger.warning(
                    "Could not read the consumer groups (attempt %d), retrying in %.0fs: %s",
                    attempt, delay, unreachable,
                )
            else:
                logger.warning(
                    "Consumer group does not exist yet, waiting for the streams-init step: "
                    "group=%s key=%s retry_in=%.0fs", self._group, self._key, delay,
                )
            self._wait(delay)
            delay = min(delay * 2, _STARTUP_MAX_DELAY_S)

    def _holds_group(self, key: str) -> bool:
        """Whether key holds the consumer group. A missing key holds none."""
        try:
            groups = self._redis.xinfo_groups(key)
        except RedisResponseError as e:
            if "no such key" in str(e).lower():
                return False
            raise
        return any(as_text(g.get("name")) == self._group for g in groups)

    def _process_message(self, msg_id: str, fields: dict) -> None:
        self._message_handler(fields)

    def _dispatch_in_hand(self, batch: list[tuple]) -> None:
        """Dispatch each (key, id, fields) of a batch this consumer has just read
        or a page it has just claimed, key being the one the message came from. Every message is in hand from now until it
        settles, so a pause on one of them holds the ones still waiting behind it
        and none that already settled. The set is empty again when the batch
        ends, also when it ends on an exception. Once stop() is called the
        messages not started yet are given back."""
        self._in_hand = {(key, as_text(msg_id)): msg_id for key, msg_id, _ in batch}
        try:
            for key, msg_id, msg_fields in batch:
                if self._stopping.is_set():
                    self._give_back()
                    break
                self._dispatch(key, msg_id, msg_fields)
        finally:
            self._in_hand.clear()

    def _dispatch(self, key: str, msg_id, msg_fields: dict) -> None:
        """Handle one message read from key and settle it (see _settle). An entry with no
        fields, and a redriven entry addressed to another group, are ACKed
        without reaching the handler. Whatever the outcome, the message is out
        of the in-hand set when this returns."""
        try:
            if not msg_fields:
                # An entry trimmed from the stream while it was pending has no
                # fields left; there is nothing to handle.
                logger.warning("Pending entry no longer in the stream — acknowledging: message_id=%s", as_text(msg_id))
                self._ack(key, msg_id)
                return
            for_us, msg_fields = route(msg_fields, self._group)
            if not for_us:
                self._ack(key, msg_id)
                return
            self._settle(key, msg_id, msg_fields)
        finally:
            self._in_hand.pop((key, as_text(msg_id)), None)

    def _settle(self, key: str, msg_id, msg_fields: dict) -> None:
        """Run the handler for one message and settle it. On success it is
        ACKed. On a permanent error, or a transient error on its
        _MAX_DELIVERIES-th delivery, it is dead-lettered and then ACKed.
        Otherwise it stays pending for the next sweep. An infrastructure error
        is retried in place, without counting a delivery (see _pause), until
        stop() is called, which leaves the message pending. A failed ACK leaves
        the message pending and never aborts the batch."""
        text_id = as_text(msg_id)
        pauses = 0
        while True:
            started = time.monotonic()
            try:
                self._process_message(msg_id, msg_fields)
            except Exception as exc:
                cls = classify(exc)
                self._observer.handled(self._stream, self._group, cls.value, time.monotonic() - started)
                if cls is ErrorClass.INFRASTRUCTURE:
                    pauses += 1
                    delay = self._backoff(pauses)
                    logger.warning(
                        "Infrastructure error — pausing consumer: message_id=%s pause=%d retry_in=%.0fs: %s",
                        text_id, pauses, delay, exc,
                    )
                    self._observer.paused(self._stream, self._group)
                    self._pause(msg_id, delay)
                    if self._stopping.is_set():
                        return
                    continue
                deliveries = self._deliveries(key, msg_id)
                if cls is ErrorClass.PERMANENT:
                    # The message has been delivered at least once, so a count
                    # of 0 (Redis could not tell) is recorded as 1.
                    self._dead_letter_and_ack(key, msg_id, msg_fields, DeadLetterKind.PERMANENT, exc,
                                              max(deliveries, 1))
                elif deliveries >= _MAX_DELIVERIES:
                    self._dead_letter_and_ack(
                        key, msg_id, msg_fields, DeadLetterKind.TRANSIENT_EXHAUSTED, exc, deliveries,
                    )
                else:
                    # Render the cause into the message and attach the
                    # traceback via exc_info, so the line names the failure on
                    # its own: a fatal misconfig (e.g. an S3
                    # SignatureDoesNotMatch) repeats on every redelivery until
                    # the message is dead-lettered, and a reader of one line
                    # must see why.
                    logger.exception(
                        "Failed to process message %s, not ACKing (delivery %d of %d): %s",
                        text_id, deliveries, _MAX_DELIVERIES, exc,
                    )
                return
            self._observer.handled(self._stream, self._group, "ok", time.monotonic() - started)
            if self._ack(key, msg_id):
                logger.info("Message ACKed", extra={"msg_id": text_id})
            return

    def _ack(self, key: str, msg_id) -> bool:
        """XACK msg_id on key, the one it was read from. A failure is logged and leaves the message pending, so
        the reclaim sweep redelivers it instead of the failure aborting the
        batch the message came from."""
        try:
            self._redis.xack(key, self._group, msg_id)
        except Exception as exc:
            logger.error("Could not ACK message %s — it stays pending for the reclaim sweep: %s",
                         as_text(msg_id), exc)
            return False
        return True

    @staticmethod
    def _backoff(attempt: int) -> float:
        """Seconds to wait after the attempt-th consecutive failure: the base
        delay, doubling each time, never above the cap."""
        delay = _INFRA_BACKOFF_BASE_S
        for _ in range(attempt - 1):
            delay *= 2
            if delay >= _INFRA_BACKOFF_CAP_S:
                break
        return min(delay, _INFRA_BACKOFF_CAP_S)

    def _deliveries(self, key: str, msg_id) -> int:
        """Times msg_id was delivered to this group on key. 0 when Redis cannot tell,
        which never dead-letters a transient failure."""
        try:
            entries = self._redis.xpending_range(key, self._group, min=msg_id, max=msg_id, count=1)
        except Exception as exc:
            logger.warning("Could not read the delivery count of %s: %s", as_text(msg_id), exc)
            return 0
        return int(entries[0]["times_delivered"]) if entries else 0

    def _pause(self, msg_id, seconds: float) -> None:
        """Wait out an infrastructure error, or a failing dead-letter write, on
        msg_id, but no longer once stop() is called. Every _PAUSE_SLICE_S it
        refreshes the heartbeat and holds the messages in hand (see _hold), so a
        peer's reclaim sweep takes none of them mid-wait."""
        remaining = seconds
        while remaining > 0 and not self._stopping.is_set():
            self.last_heartbeat = time.monotonic()
            self._hold(msg_id)
            step = min(remaining, _PAUSE_SLICE_S)
            self._wait(step)
            remaining -= step

    def _hold(self, paused_id) -> None:
        """Re-claim the messages in hand for this consumer with one XCLAIM
        JUSTID per key they came from: the message paused on and the batch or page siblings still
        waiting for their turn. JUSTID resets each entry's idle time without
        counting a delivery, so none of them grows idle enough for a peer's
        reclaim sweep to take it. A message that already settled is not in hand:
        one left pending for a retry keeps aging until the sweep takes it, however
        often later messages pause. XCLAIM skips an id that is no longer pending.
        A failure only shortens the protection, so it is logged."""
        self._claim_in_hand(idle_ms=0, reason=f"paused on {as_text(paused_id)}")

    def _give_back(self) -> None:
        """Leave the messages in hand, none of them started, to the next
        process: they stay pending with an idle time of the whole reclaim
        window, so its first sweep takes them at once. A failure is logged, and
        they are taken once the window has passed."""
        logger.info("Consumer stopping: giving back %d messages it did not start", len(self._in_hand))
        self._claim_in_hand(idle_ms=_RECLAIM_MIN_IDLE_MS, reason="stopping")

    def _claim_in_hand(self, *, idle_ms: int, reason: str) -> None:
        """Set the idle time of every message in hand, without counting a delivery."""
        by_key: dict[str, list] = {}
        for (key, _text_id), msg_id in self._in_hand.items():
            by_key.setdefault(key, []).append(msg_id)
        for key, ids in by_key.items():
            try:
                self._redis.xclaim(key, self._group, self._name, min_idle_time=0,
                                   message_ids=ids, idle=idle_ms, justid=True)
            except Exception as exc:
                logger.warning("Could not set the idle time of %d messages in hand on %s (%s): %s",
                               len(ids), key, reason, exc)

    def _dead_letter_and_ack(self, key: str, msg_id, msg_fields: dict, kind: DeadLetterKind, exc: Exception,
                             deliveries: int) -> None:
        """Write the dead letter, then ACK. While the write fails the message
        stays pending and the consumer pauses, retrying the write, never the
        handler. Once stop() is called a failed write is not retried."""
        text_id = as_text(msg_id)
        # The exception type stays in the text: str(KeyError("s3_uri")) alone
        # is just "'s3_uri'".
        error = f"{type(exc).__name__}: {exc}"
        fields = build_fields(tenant_id=tenant_of(msg_fields), producer=self._component, occurred_at=self._now(),
                              stream=self._stream, group=self._group, message_id=text_id, key=key, fields=msg_fields,
                              failure_kind=kind, error=error, delivery_count=deliveries)
        writes = 0
        while True:
            try:
                keys.xadd_existing(self._redis, CONSUMER_DEAD_LETTER_V1, fields)
                break
            except Exception as write_exc:
                writes += 1
                delay = self._backoff(writes)
                logger.error("Dead-letter write failed — message stays pending: message_id=%s retry_in=%.0fs: %s",
                             text_id, delay, write_exc)
                self._pause(msg_id, delay)
                if self._stopping.is_set():
                    return
        logger.error("%s: stream=%s group=%s message_id=%s failure_kind=%s deliveries=%d dead_letter_event_id=%s error=%s",
                     LOG_DEAD_LETTERED, self._stream, self._group, text_id, kind, deliveries, fields["event_id"], error)
        self._observer.dead_lettered(self._stream, self._group, kind.value)
        self._ack(key, msg_id)

    def _consume_once(self) -> None:
        messages = self._redis.xreadgroup(
            self._group,
            self._name,
            {self._key: ">"},
            count=10,
            block=1000,
        )
        if not messages:
            return
        self._dispatch_in_hand([
            (as_text(stream), msg_id, msg_fields)
            for stream, msgs in messages for msg_id, msg_fields in msgs
        ])

    def _reclaim_stale_pending(self) -> None:
        """Claim messages left pending by a previous failure or a dead consumer
        and re-dispatch them.

        Consumer names are random per process start, so a message that was read
        but not ACKed (transient handler error) would otherwise sit in the group
        PEL forever — `>` only ever returns never-delivered messages. XAUTOCLAIM
        sweeps the PEL across all consumers, re-delivering anything idle past the
        reclaim window so a transient failure is retried instead of stranding the
        release. Messages that still fail are left pending for the next sweep.
        Once stop() is called no further page is claimed.
        """
        cursor = "0-0"
        while not self._stopping.is_set():
            result = self._redis.xautoclaim(
                self._key,
                self._group,
                self._name,
                min_idle_time=_RECLAIM_MIN_IDLE_MS,
                start_id=cursor,
                count=10,
            )
            cursor, claimed = result[0], result[1]
            self._dispatch_in_hand([(self._key, msg_id, msg_fields) for msg_id, msg_fields in claimed])
            if cursor in (b"0-0", "0-0"):
                break

    def start(self) -> None:
        """Handle the stream's messages until stop() is called."""
        logger.info("Consumer starting", extra={"consumer_name": self._name, "stream": self._stream})
        self._await_group()
        if self._stopping.is_set():
            return
        logger.info("Consumer reading", extra={"stream": self._stream, "key": self._key, "group": self._group})
        while not self._stopping.is_set():
            try:
                self._reclaim_stale_pending()
                if not self._stopping.is_set():
                    self._consume_once()
            except Exception as e:
                if "NOGROUP" in str(e):
                    # The group was removed while the consumer ran. Only the
                    # streams-init step creates groups, so the loop ends and
                    # the process restarts to wait for it again.
                    logger.error("Consumer group no longer exists, stopping the consumer: stream=%s group=%s: %s",
                                 self._stream, self._group, e)
                    raise
                # Broad by design: a transient Redis outage (ConnectionError,
                # TimeoutError, or any other RedisError) must never escape
                # this loop and end it — that would leave the process
                # "1/1 Running" with a dead consumer and nothing to signal
                # it, exactly the failure mode this loop exists to avoid.
                # Match the Go stream consumer's read-loop idiom (see
                # pkg/redis/streamconsumer.go Start()): log, retry, flat
                # backoff, no distinction between error types at this level.
                logger.exception("Consumer loop error: %s", e)
                self._wait(3)
            finally:
                # Every pass through the loop — whether it succeeded or hit a
                # handled error above — proves the loop is still alive and
                # cycling. Only a pass that hangs inside a call without ever
                # returning or raising (not a handled Redis error) leaves
                # this stale.
                self.last_heartbeat = time.monotonic()
