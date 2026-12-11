#!/usr/bin/env bash
# Prints why one GitHub Actions job failed, without the log's timestamps and
# colour codes:
# - when its log holds Go test failures: each failed test's and package's line,
#   each testify assertion block whole (from its Error Trace through every
#   indented line after it: further trace frames, the error, its diff, the
#   messages and the test's name) and any panic;
# - otherwise: the failed step, the first step whose conclusion is failure or
#   cancelled (a shutdown signal, a job timeout) in the jobs API
#   (`gh api …/actions/jobs/<id>`), then up to 30 lines before the failed
#   step's first `##[error]` line, and that line; when the failed step wrote no
#   `##[error]` line, the log's last 30 lines. The GitHub runner writes an
#   `##[error]` line for every step that fails: its exit code, a timeout or a
#   cancellation.
#
#   The failed step's first error is the first `##[error]` line after the
#   step's opening line, a `##[group]Run …` line (`Post job cleanup.` for a post
#   step). The jobs API gives a step's start only to the second, and
#   neighbouring steps share seconds: a step that may fail without failing the
#   job can write its own `##[error]` line in the second the failed step
#   starts, and a step that runs even after a failure can open in the second it
#   ends. So the log's order decides: of the opening lines stamped at or after
#   the failed step's start, the script passes over one for each step that
#   started in that same second before it and wrote an opening line. A log with
#   no such opening line takes the first `##[error]` line stamped at or after
#   the start; that covers a failed step that writes no opening line, such as
#   "Set up job", when no step runs after it. With the failed step or its start
#   unknown (the job's steps cannot be read, which prints the step as unknown
#   with gh's answer, or none of them failed or was cancelled), the lines end
#   at the log's first `##[error]` line.
#
#   This rests on each opening line being stamped in the second the jobs API
#   gives as its step's start, and on one opening line per step. Cases outside
#   it, none of which occurs in continuo's workflows, include a failed step
#   with no opening line followed by other steps (a job with `services:` or
#   `container:`), and a composite action, which writes one opening line per
#   inner step, with an inner step opening in the failed step's first second
#   and writing an `##[error]` line.
#
# Usage: scripts/ci-failed-tests.sh <job id or job URL>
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
# sed and awk treat each byte as one character, so a byte that is not valid
# UTF-8 cannot stop sed partway through the log.
export LC_ALL=C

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

# gh_api <path> [flag...] calls the GitHub API on the job's host. gh's error
# output goes to its own file, so a message beside a good answer stays out of
# the answer; where no temporary file can be made, it is dropped. gh_failure
# <answer> prints what gh said on a failed call: the error body it answered,
# then its error output.
if ! gh_err="$(mktemp "${TMPDIR:-/tmp}/ci-failed-tests.XXXXXX" 2>/dev/null)"; then
  gh_err=/dev/null
fi
trap '[ "$gh_err" = /dev/null ] || rm -f "$gh_err"' EXIT
gh_api() { gh api "${@:2}" ${host_flag[@]+"${host_flag[@]}"} "$1" 2>"$gh_err"; }
gh_failure() { printf '%s' "${1:+$1 }$(cat "$gh_err")"; }

if ! log="$(gh_api "${job_path}/logs" --allow-escape-sequences)"; then
  echo "ci-failed-tests: cannot read the log of job ${job}: $(gh_failure "$log")" >&2
  exit 2
fi
# Each log line starts with its timestamp, such as 2026-12-09T16:55:30.5588515Z,
# and the first line with a UTF-8 byte order mark before it. stamped drops the
# mark and the colour codes and keeps the timestamp, for the failed step's
# window; plain drops the timestamp too. A timestamp's first second_len
# characters, such as 2026-12-09T16:55:30, name its second: the precision of a
# step's start in the jobs API.
stamp_re='^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9:.]+Z '
second_len=19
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
  # The failed step is the first step of the job whose conclusion is failure
  # or cancelled: a post step that ran after it, such as a checkout's cleanup,
  # can fail too. The jq filter answers its start, the number of steps that
  # started in that same second before it and wrote an opening line (not "Set
  # up job", which writes none, nor a skipped step, which writes nothing), and
  # its name, tab-separated; none of the three is ever empty. The start counts
  # only in the form the jobs API gives it, in UTC, such as
  # 2026-12-09T16:55:48Z; any other form leaves it unknown.
  started=""; same_second_steps=0
  # shellcheck disable=SC2016  # $steps and $failed are jq variables, not the shell's
  if ! step_record="$(gh_api "$job_path" --jq '
      .steps as $steps
      | ([$steps[] | select(.conclusion == "failure" or .conclusion == "cancelled")][0]) as $failed
      | if $failed == null then empty else
          [$steps[] | select(.number < $failed.number and .started_at == $failed.started_at
                             and .conclusion != "skipped" and .name != "Set up job")]
          | "\($failed.started_at)\t\(length)\t\($failed.name)"
        end')"; then
    step_line="Failed step unknown: cannot read job ${job}: $(gh_failure "$step_record")"
  elif [ -z "$step_record" ]; then
    step_line="No step of the job reports a failure or a cancellation"
  else
    IFS=$'\t' read -r started same_second_steps step_name <<<"$step_record"
    step_line="Failed step: ${step_name}"
    utc_re='^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$'
    [[ "$started" =~ $utc_re ]] || started=""
  fi

  # The awk program picks the ##[error] line the window ends at. With the
  # failed step's start known: the first one after the failed step's opening
  # line (of the opening lines stamped at or after the start, the one after the
  # first same_second_steps), or, with no such opening line, the first one
  # stamped at or after the start. With the start unknown: the log's first. It
  # prints up to window_lines lines before that one and that one, without their
  # timestamps, and exits 0; with no such line, it prints the log's last
  # window_lines lines and exits 1.
  # It reads the log to its end, which also keeps the pipe that feeds it a
  # long log from breaking.
  window_lines=30
  if window="$(printf '%s\n' "$stamped" | awk -v n="$window_lines" -v stamp_re="$stamp_re" -v second_len="$second_len" \
      -v started="${started:0:$second_len}" -v same_second_steps="$same_second_steps" '
    {
      stamp = ""; text = $0
      if (match($0, stamp_re)) { stamp = substr($0, 1, second_len); text = substr($0, RLENGTH + 1) }
      line[NR] = text
      if (started != "" && !opening_line && stamp >= started && (text ~ /^##\[group\]Run / || text == "Post job cleanup.")) {
        if (++openings > same_second_steps) opening_line = NR
      }
      if (text !~ /^##\[error\]/) next
      if (!first_error) first_error = NR
      if (opening_line && !first_after_opening) first_after_opening = NR
      if (started != "" && stamp >= started && !first_after_start) first_after_start = NR
    }
    END {
      if (started == "") pick = first_error
      else if (opening_line) pick = first_after_opening
      else pick = first_after_start
      if (pick) { from = pick - n; to = pick } else { from = NR - n + 1; to = NR }
      for (i = from; i <= to; i++) if (i >= 1) print line[i]
      exit (pick ? 0 : 1)
    }
  ')"; then
    if [ -n "$started" ]; then
      what_follows="its failed step and up to ${window_lines} lines before its first error follow"
    else
      what_follows="up to ${window_lines} lines before its first ##[error] line follow"
    fi
  elif [ -n "$started" ]; then
    what_follows="its failed step wrote no ##[error] line; the log's last ${window_lines} lines follow"
  else
    what_follows="it holds no ##[error] line either; the log's last ${window_lines} lines follow"
  fi
  echo "ci-failed-tests: job ${job}'s log holds no Go test failure; ${what_follows}" >&2
  echo "$step_line"
  printf '%s\n' "$window"
  exit 1
fi
printf '%s\n' "$failures"
