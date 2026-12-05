#!/usr/bin/env python3
"""Stage the file a validation Job's runtime container reads.

Runs as the `candidate-fetch` initContainer (s3-sidecar image) of a validation
Job. Downloads CANDIDATE_OBJECT_URI (a dbt node's compiled SQL, which its
project's compile Job stored, or a Python node's validation spec) into
CANDIDATE_DEST, a file in an emptyDir the runtime container mounts read-only.
The runtime container holds no storage credentials for it.

Every failure exits nonzero, fails the Job and writes a termination message
the attempt's failure carries:

- EXIT_CONFIG (2): CANDIDATE_OBJECT_URI or CANDIDATE_DEST is missing or
  malformed.
- EXIT_MISSING (3): the object does not exist, `candidate_object_missing: ...`.
  A compiled SQL file is missing when the release that wrote the project's
  manifest ran before its compile Job stored each node's compiled SQL, so the
  message says to release the project again.
- EXIT_FETCH (4): the object could not be read, `candidate_fetch_failed: ...`.
- EXIT_STAGE (5): the object could not be written to CANDIDATE_DEST,
  `candidate_stage_failed: ...`.
"""
import logging
import os
import sys
from typing import NoReturn

import botocore.exceptions

import s3_common

logging.basicConfig(stream=sys.stderr, level=logging.INFO, format="candidate_fetcher: %(message)s")
log = logging.getLogger(__name__)

TERMINATION_LOG = os.environ.get("TERMINATION_LOG_PATH", "/dev/termination-log")

EXIT_CONFIG = 2
EXIT_MISSING = 3
EXIT_FETCH = 4
EXIT_STAGE = 5

_MISSING_CODES = {"NoSuchKey", "404", "NotFound"}


def _fail(code: int, message: str) -> NoReturn:
    log.error("%s", message)
    try:
        with open(TERMINATION_LOG, "w") as f:
            f.write(message[:4000])
    except OSError as exc:
        log.error("cannot write the termination message: %s", exc)
    sys.exit(code)


def main() -> None:
    uri = os.environ.get("CANDIDATE_OBJECT_URI", "")
    dest = os.environ.get("CANDIDATE_DEST", "")
    if not uri or not dest:
        _fail(EXIT_CONFIG, "candidate_fetch_failed: CANDIDATE_OBJECT_URI and CANDIDATE_DEST must both be set")
    try:
        bucket, key = s3_common.parse_s3_uri(uri)
    except ValueError as exc:
        _fail(EXIT_CONFIG, f"candidate_fetch_failed: invalid CANDIDATE_OBJECT_URI: {exc}")
    try:
        body = s3_common.make_s3_client().get_object(Bucket=bucket, Key=key)["Body"].read()
    except botocore.exceptions.ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in _MISSING_CODES:
            _fail(EXIT_MISSING, (
                f"candidate_object_missing: {uri} does not exist. A dbt node's compiled SQL is stored by its "
                "project's compile Job; release the project again so its compile stores it."
            ))
        _fail(EXIT_FETCH, f"candidate_fetch_failed: cannot read {uri}: {exc}")
    except Exception as exc:  # noqa: BLE001 - every other read failure fails the Job the same way
        _fail(EXIT_FETCH, f"candidate_fetch_failed: cannot read {uri}: {exc}")
    try:
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        with open(dest, "wb") as f:
            f.write(body)
    except OSError as exc:
        _fail(EXIT_STAGE, f"candidate_stage_failed: cannot write {uri} to {dest}: {exc}")
    log.info("staged %s (%d bytes) at %s", uri, len(body), dest)


if __name__ == "__main__":
    main()
