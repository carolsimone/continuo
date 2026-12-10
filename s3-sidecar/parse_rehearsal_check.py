#!/usr/bin/env python3
"""Check the parse-export leg of a compile Job in one connection context.

The compile Job runs the project's parse command twice in each context (prod,
and candidate with the release's candidate schema), both times with dbt's
target path in the same scratch folder: the first run exports the parse cache
there, and the second, the rehearsal, reads it as a run pod would and writes
its debug log to a file. This script runs after the rehearsal, in continuo's
own image, and fails the pod before the worker stages out a cache the run pods
could never use. It reads three settings:

  PARSE_CONTEXT        the context, prod or candidate, named in each message
  PARSE_CACHE_PATH     the partial_parse.msgpack dbt wrote in its target path
  PARSE_REHEARSAL_LOG  the dbt.log the rehearsal wrote in its log path

It reads three markers in the rehearsal's log, which dbt/tests/test_parse_rehearsal.py
pins against the dbt the base image installs:

  "Partial parsing not enabled"   partial parsing is disabled in the project
  "Unable to do partial parsing"  the rehearsal could not use the cache
  "skipping partial parsing"      the rehearsal used the cache and parsed nothing

Exit status: 0 when the cache exists and the rehearsal used it; 46 when dbt
wrote no cache, or one this check cannot read; 47 when the rehearsal wrote no
log, or one this check cannot read; 43 when partial parsing is
disabled; 42 when the rehearsal re-parsed the project; 45 when the log shows
no clean partial-parse hit for another reason; 2 when a setting is missing.
Each failure logs what is wrong and the log lines that mention partial parsing.
"""
import logging
import os
import sys

logger = logging.getLogger("parse_rehearsal_check")

DISABLED_MARKER = "Partial parsing not enabled"
REPARSE_MARKER = "Unable to do partial parsing"
CLEAN_HIT_MARKER = "skipping partial parsing"

NO_CACHE_EXIT = 46
NO_LOG_EXIT = 47
DISABLED_EXIT = 43
REPARSE_EXIT = 42
NO_CLEAN_HIT_EXIT = 45
USAGE_EXIT = 2

NOT_SQL = " This is not a SQL error."
UNREADABLE = ("the parse command left it readable only to its own user, as a umask stricter than 022 does, and "
              "this check runs as another user.")
MAX_QUOTED_LINES = 20


def _setting(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        logger.error("missing required env var %s", name)
        sys.exit(USAGE_EXIT)
    return value


def _partial_parse_lines(log: str) -> list[str]:
    """The lines of log that mention partial parsing, at most MAX_QUOTED_LINES
    of them, without dbt's color codes."""
    lines = [line.replace("\x1b[0m", "").strip() for line in log.splitlines() if "partial pars" in line.lower()]
    return lines[:MAX_QUOTED_LINES]


def check(context: str, cache_path: str, log_path: str) -> int:
    """The exit status of the parse-export leg in context, logging why it failed."""
    if not os.path.isfile(cache_path):
        logger.error(
            "continuo parse-export (%s): the parse command completed without writing partial_parse.msgpack in %s, "
            "the target path continuo gives dbt (DBT_TARGET_PATH); a parse command that writes elsewhere, with a "
            "--target-path of its own given directly or through a wrapper, leaves the run pods without a parse cache.%s",
            context, os.path.dirname(cache_path), NOT_SQL)
        return NO_CACHE_EXIT
    if not os.access(cache_path, os.R_OK):
        logger.error("continuo parse-export (%s): cannot read the parse cache at %s: %s%s",
                     context, cache_path, UNREADABLE, NOT_SQL)
        return NO_CACHE_EXIT
    try:
        with open(log_path, encoding="utf-8", errors="replace") as f:
            log = f.read()
    except PermissionError:
        logger.error("continuo parse-rehearsal FAILED (%s): cannot read the rehearsal's debug log at %s: %s%s",
                     context, log_path, UNREADABLE, NOT_SQL)
        return NO_LOG_EXIT
    except OSError as e:
        logger.error(
            "continuo parse-rehearsal FAILED (%s): dbt wrote no debug log at %s (%s), the log path continuo gives the "
            "rehearsal (DBT_LOG_PATH); a parse command that names its own --log-path writes it elsewhere.%s",
            context, log_path, e.strerror or e, NOT_SQL)
        return NO_LOG_EXIT

    if DISABLED_MARKER in log:
        status, why = DISABLED_EXIT, (
            "partial parsing is DISABLED in this project (flags: partial_parse: false or --no-partial-parse in the "
            "parse command), so the run pods can never use the exported cache.")
    elif REPARSE_MARKER in log:
        status, why = REPARSE_EXIT, (
            "the project re-parses under run-pod conditions, typically an env_var() read at parse time whose value "
            "differs between compile and run pods.")
    elif CLEAN_HIT_MARKER not in log:
        status, why = NO_CLEAN_HIT_EXIT, "the second parse did not report a clean partial-parse hit."
    else:
        return 0
    quoted = _partial_parse_lines(log)
    logger.error("continuo parse-rehearsal FAILED (%s): %s%s%s", context, why, NOT_SQL,
                 "".join("\n  " + line for line in quoted) if quoted else "\n  (the log mentions no partial parsing)")
    return status


def main() -> int:
    context = _setting("PARSE_CONTEXT")
    cache_path = _setting("PARSE_CACHE_PATH")
    log_path = _setting("PARSE_REHEARSAL_LOG")
    return check(context, cache_path, log_path)


if __name__ == "__main__":
    logging.basicConfig(stream=sys.stderr, level=logging.INFO, format="%(name)s: %(message)s")
    sys.exit(main())
