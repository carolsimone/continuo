"""python-api e2e node: makes no network call. It reports whether the Secret's
PROBE_API_KEY reached the pod as an env var, and logs the pod token, which its
log must hold masked."""
import logging
import os
from pathlib import Path

import pyarrow as pa

logger = logging.getLogger(__name__)


def run(ctx):
    logger.info("pod token: %s", Path("/continuo/pod-token/token").read_text())
    present = 1 if os.environ.get("PROBE_API_KEY") else 0
    return pa.table(
        {
            "id": pa.array([1], type=pa.int32()),
            "key_present": pa.array([present], type=pa.int32()),
        }
    )
