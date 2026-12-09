#!/usr/bin/env bash
# Prints the Go test failures of one GitHub Actions job: each failed test's
# line, its testify error block (Error Trace, Error, Messages and the expected
# and actual lines) and any panic, without the log's timestamps and colour
# codes.
#
#   scripts/ci-failed-tests.sh <job id or job URL>
#
# The job is read through the logs API (`gh api …/actions/jobs/<id>/logs`),
# which answers as soon as the job ends, while `gh run view --log-failed`
# answers nothing until every job of its run has ended. The API refuses a log
# holding terminal escape sequences unless asked, so the script asks and
# strips them itself. A job URL is read for its trailing /job/<id>.
#
# Exit status: 0 when it printed at least one failure, 1 when the job's log
# holds none (the job failed in a step that runs no Go test: read the whole
# log), 2 when the job id is missing or the log cannot be read.
set -uo pipefail

if [ $# -ne 1 ] || [ -z "$1" ]; then
  echo "usage: $0 <job id or job URL>" >&2
  exit 2
fi
job="${1##*/job/}"
job="${job%%[/?#]*}"
case "$job" in
  '' | *[!0-9]*)
    echo "ci-failed-tests: \"$1\" names no job id" >&2
    exit 2
    ;;
esac

if ! log="$(gh api --allow-escape-sequences "repos/{owner}/{repo}/actions/jobs/${job}/logs" 2>&1)"; then
  echo "ci-failed-tests: cannot read the log of job ${job}: ${log}" >&2
  exit 2
fi

failures="$(printf '%s\n' "$log" |
  sed -E $'s/\x1b\\[[0-9;]*[A-Za-z]//g; s/^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z //' |
  grep -E -- '--- FAIL|^FAIL[[:space:]]|panic:|Error Trace:|Error:|Messages:|expected:|actual  :|Test:')"

if [ -z "$failures" ]; then
  echo "ci-failed-tests: job ${job}'s log holds no Go test failure; read it whole" >&2
  exit 1
fi
printf '%s\n' "$failures"
