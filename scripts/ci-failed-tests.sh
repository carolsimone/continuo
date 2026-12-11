#!/usr/bin/env bash
# Prints why one GitHub Actions job failed, without the log's timestamps and
# colour codes:
# - when its log holds Go test failures: each failed test's and package's line,
#   each testify assertion block whole (from its Error Trace through every
#   indented line after it: further trace frames, the error, its diff, the
#   messages and the test's name) and any panic;
# - otherwise: the failed step, the first step whose conclusion is failure in
#   the jobs API (`gh api …/actions/jobs/<id>`), then the 30 lines before its
#   first `##[error]` line, and that line. The failed step's lines start at its
#   opening line: the first `##[group]Run …` line (`Post job cleanup.` for a
#   post step) stamped at or after its start. The jobs API gives the start only
#   to the second, which the step before can share, and a step that may fail
#   without failing the job writes its own `##[error]` line before the failed
#   step opens. A failed step with no opening line, such as "Set up job",
#   takes the first `##[error]` line stamped at or after its start. With the
#   failed step or its start unknown (the job's steps cannot be read, which
#   prints the step as unknown with gh's answer, or none of them reports a
#   failure), the lines end at the log's first `##[error]` line. With no such
#   line, the log's last 30 lines.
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
# step that runs no Go test), 2 when the argument names no job or the log
# cannot be read.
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
# Each log line starts with its timestamp, such as 2026-12-09T16:55:30.5588515Z,
# and the first line with a UTF-8 byte order mark before it. stamped drops the
# mark and the colour codes and keeps the timestamp, for the failed step's
# window; plain drops the timestamp too.
stamp_re='^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9:.]+Z '
stamped="$(printf '%s\n' "$log" | sed -E $'1s/^\xef\xbb\xbf//; s/\x1b\\[[0-9;]*[A-Za-z]//g')"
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
  # The jobs API answers its start and its name, one tab apart. gh's error
  # output goes to its own file, so a message beside a good answer stays out
  # of the name. The start counts only in the form the jobs API gives it, in
  # UTC, such as 2026-12-09T16:55:48Z; any other form leaves it unknown.
  gh_err="$(mktemp "${TMPDIR:-/tmp}/ci-failed-tests.XXXXXX")"
  trap 'rm -f "$gh_err"' EXIT
  started=""
  if ! failed_step="$(gh_api "$job_path" \
      --jq '[.steps[]? | select(.conclusion == "failure")][0] // empty | "\(.started_at // "")\t\(.name)"' 2>"$gh_err")"; then
    step_line="Failed step unknown: cannot read job ${job}: $(cat "$gh_err")"
  elif [ -z "$failed_step" ]; then
    step_line="No step of the job reports a failure"
  else
    started="${failed_step%%$'\t'*}"
    step_line="Failed step: ${failed_step#*$'\t'}"
    utc_re='^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?Z$'
    [[ "$started" =~ $utc_re ]] || started=""
  fi

  # The awk program picks the ##[error] line the window ends at: with the
  # failed step's start known, the first one after the step's opening line
  # (the first `##[group]Run …` or `Post job cleanup.` line stamped at or after
  # the start, to the second), or, with no opening line, the first one stamped
  # at or after the start; with the start unknown, the log's first. It prints
  # the lines before that one and that one, without their timestamps, and
  # exits 0; with no such line, it prints the log's last lines and exits 1. It
  # reads the log to its end, which also keeps the pipe that feeds it a long
  # log from breaking.
  lines=30
  if window="$(printf '%s\n' "$stamped" | awk -v n="$lines" -v stamp_re="$stamp_re" -v started="${started:0:19}" '
    {
      stamp = ""; text = $0
      if (match($0, stamp_re)) { stamp = substr($0, 1, 19); text = substr($0, RLENGTH + 1) }
      line[NR] = text
      if (started != "" && !opened && stamp >= started && (text ~ /^##\[group\]Run / || text == "Post job cleanup.")) opened = NR
      if (text !~ /^##\[error\]/) next
      if (!first_error) first_error = NR
      if (opened && !first_after_opening) first_after_opening = NR
      if (started != "" && stamp >= started && !first_after_start) first_after_start = NR
    }
    END {
      if (started == "") pick = first_error
      else if (opened) pick = first_after_opening
      else pick = first_after_start
      if (pick) { from = pick - n; to = pick } else { from = NR - n + 1; to = NR }
      for (i = from; i <= to; i++) if (i >= 1) print line[i]
      exit (pick ? 0 : 1)
    }
  ')"; then
    if [ -n "$started" ]; then
      what_follows="its failed step and up to ${lines} lines before its first error follow"
    else
      what_follows="up to ${lines} lines before its first ##[error] line follow"
    fi
  elif [ -n "$started" ]; then
    what_follows="its failed step wrote no ##[error] line; the log's last ${lines} lines follow"
  else
    what_follows="it holds no ##[error] line either; the log's last ${lines} lines follow"
  fi
  echo "ci-failed-tests: job ${job}'s log holds no Go test failure; ${what_follows}" >&2
  echo "$step_line"
  printf '%s\n' "$window"
  exit 1
fi
printf '%s\n' "$failures"
