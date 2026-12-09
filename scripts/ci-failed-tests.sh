#!/usr/bin/env bash
# Prints the Go test failures of one GitHub Actions job: each failed test's
# and package's line, each testify assertion block whole (from its Error Trace
# through every indented line after it: further trace frames, the error, its
# diff, the messages and the test's name) and any panic, without the log's
# timestamps and colour codes.
#
#   scripts/ci-failed-tests.sh <job id or job URL>
#
# The job is read through the logs API (`gh api …/actions/jobs/<id>/logs`),
# which answers as soon as the job ends, while `gh run view --log-failed`
# answers nothing until every job of its run has ended. The API refuses a log
# holding terminal escape sequences unless asked, so the script asks and
# strips them itself. A job URL (https://<host>/<owner>/<repo>/actions/runs/
# <run>/job/<id>) is read on its own host and repository; a bare job id is read
# in the repository of the current checkout.
#
# Exit status: 0 when the log holds a Go test failure (a `--- FAIL` line, a
# `FAIL <package>` line or a panic), 1 when it holds none (the job failed in a
# step that runs no Go test: read the whole log), 2 when the argument names no
# job or the log cannot be read.
set -uo pipefail

if [ $# -ne 1 ] || [ -z "$1" ]; then
  echo "usage: $0 <job id or job URL>" >&2
  exit 2
fi
url_re='^https://([^/]+)/([^/]+)/([^/]+)/actions/runs/[0-9]+/job/([0-9]+)([/?#].*)?$'
if [[ "$1" =~ $url_re ]]; then
  job="${BASH_REMATCH[4]}"
  api=(--hostname "${BASH_REMATCH[1]}" "repos/${BASH_REMATCH[2]}/${BASH_REMATCH[3]}/actions/jobs/${job}/logs")
elif [[ "$1" =~ ^[0-9]+$ ]]; then
  job="$1"
  api=("repos/{owner}/{repo}/actions/jobs/${job}/logs")
else
  echo "ci-failed-tests: \"$1\" names no job id" >&2
  exit 2
fi

if ! log="$(gh api --allow-escape-sequences "${api[@]}" 2>&1)"; then
  echo "ci-failed-tests: cannot read the log of job ${job}: ${log}" >&2
  exit 2
fi

# The awk program prints each failure line and each assertion block, and exits
# 1 when no line marks a Go test failure.
failures="$(printf '%s\n' "$log" |
  sed -E $'s/\x1b\\[[0-9;]*[A-Za-z]//g; s/^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z //' |
  awk '
    /--- FAIL|^FAIL[[:space:]]|panic:/ { print; failed = 1; block = 0; next }
    /^[[:space:]]+\tError Trace:/      { print; block = 1; next }
    block && /^[[:space:]]+\t/         { print; next }
                                       { block = 0 }
    END                                { exit failed ? 0 : 1 }
  ')"
status=$?

if [ "$status" -ne 0 ]; then
  echo "ci-failed-tests: job ${job}'s log holds no Go test failure; read it whole" >&2
  exit 1
fi
printf '%s\n' "$failures"
