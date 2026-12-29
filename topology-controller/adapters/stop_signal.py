"""How the process ends when it is told to stop, by SIGTERM (Kubernetes, Docker) or
SIGINT (a terminal).

Python is process 1 of the component's container, and Linux drops a signal process 1 has
no handler for: without the handlers installed here a stop would last the pod's whole
grace period and end in a kill.
"""
import logging
import os
import signal
import threading
from collections.abc import Callable
from types import FrameType

logger = logging.getLogger(__name__)

_STOP_SIGNALS = (signal.SIGTERM, signal.SIGINT)

# How long the message in progress may take to finish after a stop signal. The chart
# accepts a grace period (global.terminationGracePeriodSeconds) of 20 s or more, 30 s by
# default, after which Kubernetes kills the process: 15 s leaves the process the time to
# end by itself under every value the chart accepts.
STOP_LIMIT_S = 15.0

# How often wait_for_end looks for a stop signal. Python runs a signal handler on the main
# thread only, and a signal the system hands to another thread does not wake the main one.
_POLL_S = 0.5


def exit_on_stop_signal() -> None:
    """Make a stop signal end the process at once, with exit code 0. For the start of the
    process, which imports its code for a second or more and can wait minutes for Redis: no
    message is in progress then. The process ends with os._exit, since Python drops an
    exception, SystemExit too, that the handler raises inside a weakref callback, and an
    import runs such callbacks."""
    def end(_signum: int, _frame: FrameType | None) -> None:
        os._exit(0)

    _handle_stop_signals(end)


class StopRequest:
    """The stop signal the process received, None until one arrives."""

    def __init__(self) -> None:
        self.signal_name: str | None = None

    def listen(self, stop_consumer: Callable[[], None]) -> None:
        """From now on, note a stop signal and call stop_consumer instead of ending the
        process on it. The handler stops the consumer itself, so no message is started from
        the moment it runs, up to _POLL_S before wait_for_end sees the signal. It can
        interrupt the main thread anywhere, another handler included, so stop_consumer may
        take no lock, and it writes no log line."""
        def stop(signum: int, _frame: FrameType | None) -> None:
            self.signal_name = signal.Signals(signum).name
            stop_consumer()

        _handle_stop_signals(stop)


def _handle_stop_signals(handler: Callable[[int, FrameType | None], None]) -> None:
    for stop_signal in _STOP_SIGNALS:
        signal.signal(stop_signal, handler)


def wait_for_end(
    thread: threading.Thread,
    request: StopRequest,
    *,
    limit_s: float = STOP_LIMIT_S,
    end_process: Callable[[int], None] = os._exit,
) -> None:
    """Return once thread, which runs the consumer, has ended: by itself, or because request
    received a stop signal.

    A message still in progress limit_s after the signal was seen here stays pending, and
    end_process ends the process with exit code 0. That is os._exit, since a normal exit
    first waits for the threads of an S3 transfer, which can hang as long as the message."""
    while thread.is_alive() and request.signal_name is None:
        thread.join(timeout=_POLL_S)
    if request.signal_name is None:
        return
    logger.info("stopping: no further message is started", extra={"signal": request.signal_name, "limit_s": limit_s})
    thread.join(timeout=limit_s)
    if thread.is_alive():
        logger.warning("stopped: the message in progress did not finish in time and stays pending",
                       extra={"limit_s": limit_s})
        end_process(0)
        return
    logger.info("stopped")
