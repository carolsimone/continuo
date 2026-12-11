#!/usr/bin/env bash
# Prints why one GitHub Actions job failed, without the log's timestamps and
# colour codes:
# - when its log holds Go test failures: each failed test's and package's line,
#   each testify assertion block whole (from its Error Trace through every
#   indented line after it: further trace frames, the error, its diff, the
#   messages and the test's name) and any panic;
# - otherwise: the failed step, the first step whose conclusion is failure in
#   the jobs API (`gh api …/actions/jobs/<id>`), then the last 30 lines before
#   the error that ended it, and that error: the last `##[error]` line stamped
#   between the step's start and end. A step that may fail without failing the
#   job writes its own `##[error]` line before the failed step, often in the
#   second the failed step starts, and a post step can fail after it; the
#   failed step's last error is the one that ended it. When the failed step's
#   times are unknown (the job's steps cannot be read, which prints the step as
#   unknown with gh's answer, or none of them reports a failure), the lines end
#   at the log's first `##[error]` line. With no such line, the log's last 30
#   lines.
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
  host_flag=(--hostname "${BASH_REMATCH[1]}")
  job_path="repos/${BASH_REMATCH[2]}/${BASH_REMATCH[3]}/actions/jobs/${job}"
elif [[ "$1" =~ ^[0-9]+$ ]]; then
  job="$1"
  host_flag=()
  job_path="repos/{owner}/{repo}/actions/jobs/${job}"
else
  echo "ci-failed-tests: \"$1\" names no job id" >&2
  exit 2
fi

# gh_api <path> [flag...] calls the GitHub API on the job's host.
gh_api() { gh api "${@:2}" ${host_flag[@]+"${host_flag[@]}"} "$1"; }

if ! log="$(gh_api "${job_path}/logs" --allow-escape-sequences 2>&1)"; then
  echo "ci-failed-tests: cannot read the log of job ${job}: ${log}" >&2
  exit 2
fi
# Each log line starts with its timestamp, such as 2026-12-09T16:55:30.5588515Z.
# stamped keeps it, for the failed step's window; plain drops it too.
stamp_re='^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9:.]+Z '
stamped="$(printf '%s\n' "$log" | sed -E $'s/\x1b\\[[0-9;]*[A-Za-z]//g')"
plain="$(printf '%s\n' "$stamped" | sed -E "s/${stamp_re}//")"

# The awk program prints each failure line and each assertion block, and exits
# 1 when no line marks a Go test failure.
failures="$(printf '%s\n' "$plain" |
  awk '
    /--- FAIL|^FAIL[[:space:]]|panic:/ { print; failed = 1; block = 0; next }
    /^[[:space:]]+\tError Trace:/      { print; block = 1; next }
    block && /^[[:space:]]+\t/         { print; next }
                                       { block = 0 }
    END                                { exit failed ? 0 : 1 }
  ')"
status=$?

if [ "$status" -ne 0 ]; then
  # The failed step is the first step of the job whose conclusion is failure:
  # a post step that ran after it, such as a checkout's cleanup, can fail too.
  # The jobs API answers its start, its end and its name, one tab apart. gh's
  # error output goes to its own file, so a message beside a good answer stays
  # out of the name.
  gh_err="$(mktemp "${TMPDIR:-/tmp}/ci-failed-tests.XXXXXX")"
  trap 'rm -f "$gh_err"' EXIT
  started=""; ended=""
  if ! failed_step="$(gh_api "$job_path" \
      --jq '[.steps[]? | select(.conclusion == "failure")][0] // empty | "\(.started_at // "")\t\(.completed_at // "")\t\(.name)"' 2>"$gh_err")"; then
    step_line="Failed step unknown: cannot read job ${job}: $(cat "$gh_err")"
  elif [ -z "$failed_step" ]; then
    step_line="No step of the job reports a failure"
  else
    started="${failed_step%%$'\t'*}"
    times_and_name="${failed_step#*$'\t'}"
    ended="${times_and_name%%$'\t'*}"
    step_line="Failed step: ${times_and_name#*$'\t'}"
  fi

  # The awk program picks the ##[error] line the window ends at: with the
  # failed step's start known, the last one stamped between its start and end
  # (to the second, as the jobs API gives them); otherwise the log's first. It
  # prints the 30 lines before that one and that one, without their
  # timestamps, and exits 0; with no such line, it prints the log's last 30
  # lines and exits 1. It reads the log to its end, to find the last error,
  # which also keeps the pipe that feeds it a long log from breaking.
  if window="$(printf '%s\n' "$stamped" | awk -v n=30 -v stamp_re="$stamp_re" \
      -v started="${started:0:19}" -v ended="${ended:0:19}" '
    {
      stamp = ""; text = $0
      if (match($0, stamp_re)) { stamp = substr($0, 1, 19); text = substr($0, RLENGTH + 1) }
      line[NR] = text
      if (text !~ /^##\[error\]/) next
      if (started == "") { if (!pick) pick = NR }
      else if (stamp != "" && stamp >= started && (ended == "" || stamp <= ended)) pick = NR
    }
    END {
      if (pick) { from = pick - n; to = pick } else { from = NR - n + 1; to = NR }
      for (i = from; i <= to; i++) if (i >= 1) print line[i]
      exit (pick ? 0 : 1)
    }
  ')"; then
    if [ -n "$started" ]; then
      what_follows="its failed step and the lines up to the error that ended it follow"
    else
      what_follows="the lines up to its first ##[error] line follow"
    fi
  elif [ -n "$started" ]; then
    what_follows="its failed step wrote no ##[error] line; the log's last 30 lines follow"
  else
    what_follows="it holds no ##[error] line either; the log's last 30 lines follow"
  fi
  echo "ci-failed-tests: job ${job}'s log holds no Go test failure; ${what_follows}" >&2
  echo "$step_line"
  printf '%s\n' "$window"
  exit 1
fi
printf '%s\n' "$failures"
