#!/usr/bin/env bash
# Prints why one GitHub Actions job failed, without the log's timestamps and
# colour codes:
# - when its log holds Go test failures: each failed test's and package's line,
#   each testify assertion block whole (from its Error Trace through every
#   indented line after it: further trace frames, the error, its diff, the
#   messages and the test's name) and any panic;
# - otherwise: the failed step, the first step whose conclusion is failure in
#   the jobs API (`gh api …/actions/jobs/<id>`), then the last 30 lines before
#   the log's first `##[error]` line and that line, or the log's last 30 lines
#   when it holds no `##[error]` line. A job whose steps cannot be read prints
#   the step as unknown, with gh's answer.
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
# step that runs no Go test, which the output names), 2 when the argument
# names no job or the log cannot be read.
set -uo pipefail

if [ $# -ne 1 ] || [ -z "$1" ]; then
  echo "usage: $0 <job id or job URL>" >&2
  exit 2
fi
url_re='^https://([^/]+)/([^/]+)/([^/]+)/actions/runs/[0-9]+/job/([0-9]+)([/?#].*)?$'
if [[ "$1" =~ $url_re ]]; then
  job="${BASH_REMATCH[4]}"
  host=(--hostname "${BASH_REMATCH[1]}")
  job_path="repos/${BASH_REMATCH[2]}/${BASH_REMATCH[3]}/actions/jobs/${job}"
elif [[ "$1" =~ ^[0-9]+$ ]]; then
  job="$1"
  host=()
  job_path="repos/{owner}/{repo}/actions/jobs/${job}"
else
  echo "ci-failed-tests: \"$1\" names no job id" >&2
  exit 2
fi

if ! log="$(gh api --allow-escape-sequences ${host[@]+"${host[@]}"} "${job_path}/logs" 2>&1)"; then
  echo "ci-failed-tests: cannot read the log of job ${job}: ${log}" >&2
  exit 2
fi
log="$(printf '%s\n' "$log" |
  sed -E $'s/\x1b\\[[0-9;]*[A-Za-z]//g; s/^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z //')"

# The awk program prints each failure line and each assertion block, and exits
# 1 when no line marks a Go test failure.
failures="$(printf '%s\n' "$log" |
  awk '
    /--- FAIL|^FAIL[[:space:]]|panic:/ { print; failed = 1; block = 0; next }
    /^[[:space:]]+\tError Trace:/      { print; block = 1; next }
    block && /^[[:space:]]+\t/         { print; next }
                                       { block = 0 }
    END                                { exit failed ? 0 : 1 }
  ')"
status=$?

if [ "$status" -ne 0 ]; then
  # The awk program keeps the last 30 lines in a ring and, at the first
  # ##[error] line, prints them and that line. A log with no such line gets
  # its last 30 lines, and status 1.
  if window="$(printf '%s\n' "$log" | awk -v n=30 '
    /^##\[error\]/ { for (i = NR - n; i < NR; i++) if (i >= 1) print ring[i % n]; print; found = 1; exit }
                   { ring[NR % n] = $0 }
    END            { if (found) exit 0
                     for (i = NR - n + 1; i <= NR; i++) if (i >= 1) print ring[i % n]
                     exit 1 }
  ')"; then
    shown="its failed step and the lines up to its first error follow"
  else
    shown="it holds no ##[error] line either; its failed step and last 30 lines follow"
  fi
  echo "ci-failed-tests: job ${job}'s log holds no Go test failure; ${shown}" >&2
  # The failed step is the first step of the job whose conclusion is failure:
  # a post step that ran after it, such as a checkout's cleanup, can fail too.
  if ! step="$(gh api ${host[@]+"${host[@]}"} "$job_path" --jq '[.steps[]? | select(.conclusion == "failure") | .name][0] // empty' 2>&1)"; then
    step="unknown (cannot read job ${job}: ${step})"
  elif [ -z "$step" ]; then
    step="none of the job's steps reports a failure"
  fi
  echo "Failed step: ${step}"
  printf '%s\n' "$window"
  exit 1
fi
printf '%s\n' "$failures"
