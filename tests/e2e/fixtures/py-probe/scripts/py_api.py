"""python-api e2e node: makes no network call. It reports whether the Secret's
PROBE_API_KEY reached the pod as an env var, and logs the pod token, which its
log must hold masked. When the Secret holds PROBE_HOLD_MIB, the script first
takes that many MiB of memory: more than its container's memory limit gets the
container killed."""
import logging
import os
from pathlib import Path

import pyarrow as pa

logger = logging.getLogger(__name__)


def run(ctx):
    logger.info("pod token: %s", Path("/continuo/pod-token/token").read_text())
    hold = int(os.environ.get("PROBE_HOLD_MIB", "0"))
    # Every byte is written, so the memory is in use and not only reserved.
    held = b"x" * (hold << 20)
    logger.info("holds %d MiB", len(held) >> 20)
    present = 1 if os.environ.get("PROBE_API_KEY") else 0
    return pa.table(
        {
            "id": pa.array([1], type=pa.int32()),
            "key_present": pa.array([present], type=pa.int32()),
        }
    )
