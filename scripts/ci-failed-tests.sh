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
#   The failed step's lines run from its opening line, a `##[group]Run …` line
#   (`Post job cleanup.` for a post step), to its end; its first error is the
#   first `##[error]` line among them. The jobs API gives a step's start and
#   end only to the second, when it gives them, and neighbouring steps share
#   seconds: a step that may fail without failing the job can write its own
#   `##[error]` line in the second the failed step starts, and a step that
#   runs even after a failure can open, and write one, in the second it ends.
#   So the log's order decides. Of the opening lines stamped at or after the
#   failed step's start, the script passes over one for each step that started
#   in that same second before it and wrote an opening line. An `##[error]`
#   line stamped after the failed step's end is a later step's; one stamped in
#   the second it ends is its own only if an opening line follows it for each
#   step that started in that second after it. A log with no such opening line
#   takes the first `##[error]` line stamped from the step's start to its end;
#   that covers a failed step that writes no opening line, such as "Set up
#   job", when no step runs after it. With the failed step or its start
#   unknown (the job's steps cannot be read, which prints the step as unknown
#   with gh's answer, or none of them failed or was cancelled), the lines end
#   at the log's first `##[error]` line.
#
#   This rests on each opening line being stamped in the second the jobs API
#   gives as its step's start, and on one opening line per step. Cases outside
#   it, none of which occurs in continuo's workflows, include a failed step
#   with no opening line followed by other steps (a job with `services:` or
#   `container:`), and a composite action, which writes one opening line per
#   inner step, running beside the failed step in its first or last second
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
# and the first line with a UTF-8 byte order mark before it. stamped_lines
# prints the log without the mark and the colour codes, timestamps kept, for
# the failed step's window; the Go failures are read with the timestamps
# dropped too. The log is held once, in log, and streamed through sed for each
# pass: a long log costs one copy, not one per pass. A timestamp's first
# second_len characters, such as 2026-12-09T16:55:30, name its second: the
# precision of a step's start and end in the jobs API.
stamp_re='^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9:.]+Z '
second_len=19
stamped_lines() { printf '%s\n' "$log" | sed -E $'1s/^\xef\xbb\xbf//; s/\x1b\\[[0-9;]*[A-Za-z]//g'; }

# The awk program prints each failure line and each assertion block, and exits
# 1 when no line marks a Go test failure.
failures="$(stamped_lines | sed -E "s/${stamp_re}//" |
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
  # can fail too. The jq filter answers its start; its end; the number of
  # steps that started in the second it starts, before it, and the number that
  # started in the second it ends, after it, counting only steps that write an
  # opening line (not "Set up job" or "Complete job", which write none, nor a
  # skipped step, which writes nothing); and its name, tab-separated. None of
  # the five is ever empty. A time counts only in the form the jobs API gives
  # it, in UTC, such as 2026-12-09T16:55:48Z; any other form leaves it unknown.
  started=""; ended=""; steps_before=0; steps_after=0
  # shellcheck disable=SC2016  # $steps and $failed are jq variables, not the shell's
  if ! step_record="$(gh_api "$job_path" --jq '
      .steps as $steps
      | ([$steps[] | select(.conclusion == "failure" or .conclusion == "cancelled")][0]) as $failed
      | if $failed == null then empty else
          [$steps[] | select(.conclusion != "skipped" and .name != "Set up job" and .name != "Complete job")] as $opening
          | ([$opening[] | select(.number < $failed.number and .started_at == $failed.started_at)] | length) as $before
          | ([$opening[] | select(.number > $failed.number and .started_at == $failed.completed_at)] | length) as $after
          | "\($failed.started_at)\t\($failed.completed_at)\t\($before)\t\($after)\t\($failed.name)"
        end')"; then
    step_line="Failed step unknown: cannot read job ${job}: $(gh_failure "$step_record")"
  elif [ -z "$step_record" ]; then
    step_line="No step of the job reports a failure or a cancellation"
  else
    IFS=$'\t' read -r started ended steps_before steps_after step_name <<<"$step_record"
    step_line="Failed step: ${step_name}"
    utc_re='^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$'
    [[ "$started" =~ $utc_re ]] || started=""
    [[ "$ended" =~ $utc_re ]] || ended=""
  fi

  # The awk program picks the ##[error] line the window ends at. With the
  # failed step's start known: the first one after the failed step's opening
  # line (of the opening lines stamped at or after the start, the one after the
  # first steps_before), or, with no such opening line, the first one stamped
  # at or after the start. Either way it is stamped no later than the step's
  # end, when that is known; and one stamped in the second the step ends
  # counts only when at least steps_after opening lines stamped in that second
  # come after it, one for each step that starts in that second after the
  # failed one: a step that runs even after a failure writes its own errors
  # after its opening line. With the start unknown: the log's first. It keeps
  # the last window_lines lines and the current one in a ring, and when it
  # meets a candidate it copies them out, with the number of end-second
  # opening lines seen so far, so its memory does not grow with the log. It
  # prints the window kept for the picked line, without timestamps, and exits
  # 0; with no such line, it prints the log's last window_lines lines and
  # exits 1. It reads the log to its end, which also keeps the pipe that feeds
  # it a long log from breaking.
  window_lines=30
  if window="$(stamped_lines | awk -v n="$window_lines" -v stamp_re="$stamp_re" -v second_len="$second_len" \
      -v started="${started:0:$second_len}" -v ended="${ended:0:$second_len}" \
      -v steps_before="$steps_before" -v steps_after="$steps_after" '
    function keep(name,   i, k) {
      k = 0
      for (i = NR - n; i <= NR; i++) if (i >= 1) copy[name, ++k] = ring[i % (n + 1)]
      kept[name] = k
      in_end_second[name] = stamp == ended
      end_openings_seen[name] = end_openings
    }
    {
      stamp = ""; text = $0
      if (match($0, stamp_re)) { stamp = substr($0, 1, second_len); text = substr($0, RLENGTH + 1) }
      ring[NR % (n + 1)] = text
      if (text ~ /^##\[group\]Run / || text == "Post job cleanup.") {
        if (started != "" && !opening_line && stamp >= started) {
          if (++openings > steps_before) opening_line = NR
        } else if (ended != "" && stamp == ended) end_openings++
      }
      if (text !~ /^##\[error\]/) next
      if (!("first" in kept)) keep("first")
      in_step = started != "" && stamp >= started && (ended == "" || stamp <= ended)
      if (in_step && opening_line && !("after_opening" in kept)) keep("after_opening")
      if (in_step && !("after_start" in kept)) keep("after_start")
    }
    END {
      if (started == "") pick = "first"
      else if (opening_line) pick = "after_opening"
      else pick = "after_start"
      if (pick == "after_opening" && pick in kept && in_end_second[pick] && end_openings - end_openings_seen[pick] < steps_after) delete kept[pick]
      if (pick in kept) {
        for (k = 1; k <= kept[pick]; k++) print copy[pick, k]
        exit 0
      }
      for (i = NR - n + 1; i <= NR; i++) if (i >= 1) print ring[i % (n + 1)]
      exit 1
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
