#!/usr/bin/env bash
# Waits on a pull request until its checks end or a review comment arrives that
# is not handled yet, and says which.
#
# Each poll reads the checks (`gh pr checks --json`), then the comments of the
# three places a reviewer writes: reviews with a body, inline comments and
# conversation comments. An approval, a review with an empty body, is no comment
# to handle. A comment is handled when its "<kind> <id>" line is in the handled
# file; the caller appends that line once it has handled the comment, and the
# line of every comment it posts itself. This script only reads the file, and a
# missing file is an empty one, so the first poll reports every comment already
# there, however late it runs. Since the comments are read after the checks, a
# comment that lands as the checks end is reported.
#
# Every passed or skipped check is green once every check REQUIRED_CHECKS names
# is among them and GitHub reports the pull request MERGEABLE; a failed or
# cancelled check is red. A pull request with no check yet, a required check
# not reported yet, any check still pending, or a mergeability GitHub has not
# worked out yet (UNKNOWN), is still waiting: workflows start at different
# moments, so the first checks can all pass before the required one exists. A
# pull request that conflicts with its base branch never gets its
# pull_request workflows, so each poll also reads its mergeability and ends
# the wait on CONFLICTING. It reads the pull request's state too: a merged or
# closed pull request (whose mergeability GitHub reports as UNKNOWN) ends the
# wait, since its checks no longer decide anything. The default required
# check, ci-sharded, runs on a pull request into main; for another base, set
# REQUIRED_CHECKS. The lines of red or green checks come first, also when the
# wait then ends on a new comment, a conflict or a closed pull request.
#
# A failed gh call is retried after RETRY_SECONDS; MAX_ERRORS failed calls in a
# row end the wait. gh's stderr never reaches the output, except, when the wait
# gives up, the first line of the last call's stderr that is not part of a hint
# (a "hint:" line and the indented lines after it).
#
# Output, one line each:
#   checks green: <n> passed, <n> skipped
#   checks red: <check> (<fail|cancel>)          one line per red check
#   new comment: <review|inline|conversation> <id> <url>
#   conflict: the pull request conflicts with its base branch, ...
#   closed: the pull request is <MERGED|CLOSED>, so its checks no longer decide anything
#   waiting: no checks yet | waiting: <n> checks pending[, <check>... not
#     reported yet] | waiting: <check>... not reported yet
#     | waiting: GitHub has not reported whether the pull request merges
#                                                when the state changes
#   gh failed <n> times in a row (last error: <first line>); giving up
#
# Exit codes:
#   0  the checks are green
#   1  a check is red
#   2  usage error, or a handled file that cannot be read or written (a folder too)
#   3  a comment that is not handled arrived (the checks may have ended too)
#   4  gh failed MAX_ERRORS times in a row
#   5  the pull request conflicts with its base branch
#   6  the pull request is merged or closed
#
# Usage: wait-for-pr.sh <pull-request-number> <handled-file>
#   Run it inside a clone of the repository, with gh signed in; gh resolves
#   {owner}/{repo} from the clone, or from GH_REPO.
#
# Environment (defaults in brackets; the tests set them):
#   GH             the gh executable [gh]
#   POLL_SECONDS   the pause between polls while checks are pending [120]
#   RETRY_SECONDS  the pause before a failed gh call is tried again [15]
#   MAX_ERRORS     failed gh calls in a row that end the wait [5]
#   REQUIRED_CHECKS  the names of the checks that must be reported before the
#                  checks are green, separated by spaces, so a name holds
#                  no space; empty requires none [ci-sharded, the check
#                  main's ruleset requires]
set -uo pipefail

usage="usage: wait-for-pr.sh <pull-request-number> <handled-file>"
if [ "$#" -ne 2 ] || ! [[ "$1" =~ ^[0-9]+$ ]]; then
  echo "$usage" >&2
  exit 2
fi
PR="$1"
HANDLED="$2"
GH="${GH:-gh}"
POLL_SECONDS="${POLL_SECONDS:-120}"
RETRY_SECONDS="${RETRY_SECONDS:-15}"
MAX_ERRORS="${MAX_ERRORS:-5}"
read -r -a required_checks <<<"${REQUIRED_CHECKS-ci-sharded}"
export GH_PROMPT_DISABLED=1 GH_NO_UPDATE_NOTIFIER=1 NO_COLOR=1
# refuse_handled: ends the script with exit code 2 because the handled file
# cannot be read or written.
refuse_handled() {
  echo "cannot read or write the handled file ${HANDLED}" >&2
  exit 2
}
# The caller appends to the file, so one it cannot write is refused at the start.
if [ -d "$HANDLED" ] || { [ -e "$HANDLED" ] && ! { [ -r "$HANDLED" ] && [ -w "$HANDLED" ]; }; } ||
  { ! [ -e "$HANDLED" ] && ! [ -w "$(dirname "$HANDLED")" ]; }; then
  refuse_handled
fi

work="$(mktemp -d "${TMPDIR:-/tmp}/wait-for-pr.XXXXXX")"
trap 'rm -rf "$work"' EXIT
errfile="$work/err"
errors=0

# call OUT ARGS...: runs gh with ARGS until it answers, and writes its stdout
# to OUT. Each failure is counted, and MAX_ERRORS in a row end the script with
# exit code 4. `gh pr checks` exits 8 while a check is pending and 1 when one
# failed, so for it an exit code of 1 or 8 is an answer too when every line of
# its output is a check ("<bucket><tab><name>"); a pull request with no checks
# yet makes it fail with "no checks reported", which is an empty answer.
call() {
  local out="$1" rc
  shift
  while :; do
    "$GH" "$@" >"$out" 2>"$errfile"
    rc=$?
    if [ "$rc" -eq 0 ] || { [ "$1 $2" = "pr checks" ] && { [ "$rc" -eq 8 ] || [ "$rc" -eq 1 ]; } && [ -s "$out" ] &&
      ! grep -qvE $'^(pass|fail|pending|skipping|cancel)\t' "$out"; }; then
      errors=0
      return 0
    fi
    if [ "$1 $2" = "pr checks" ] && grep -q "no checks reported" "$errfile"; then
      errors=0
      : >"$out"
      return 0
    fi
    errors=$((errors + 1))
    if [ "$errors" -ge "$MAX_ERRORS" ]; then
      echo "gh failed ${errors} times in a row (last error: $(grep -m1 -v -e '^hint:' -e '^[[:space:]]' -e '^$' "$errfile")); giving up"
      exit 4
    fi
    sleep "$RETRY_SECONDS"
  done
}

# read_comments OUT: writes "<kind> <id> <url>" to OUT for every comment on
# the pull request.
read_comments() {
  local r="repos/{owner}/{repo}"
  call "$work/reviews" api --paginate "$r/pulls/$PR/reviews" --jq '.[] | select(.body != "") | "review \(.id) \(.html_url)"'
  call "$work/inline" api --paginate "$r/pulls/$PR/comments" --jq '.[] | "inline \(.id) \(.html_url)"'
  call "$work/conversation" api --paginate "$r/issues/$PR/comments" --jq '.[] | "conversation \(.id) \(.html_url)"'
  cat "$work/reviews" "$work/inline" "$work/conversation" | grep . >"$1"
}

last=""
while :; do
  call "$work/mergeable" pr view "$PR" --json state,mergeable --jq '"\(.state) \(.mergeable)"'
  read -r pr_state mergeable <"$work/mergeable"
  call "$work/checks" pr checks "$PR" --json name,bucket --jq '.[] | "\(.bucket)\t\(.name)"'
  checks="$(grep . "$work/checks")"
  missing=""
  for required in ${required_checks[@]+"${required_checks[@]}"}; do
    printf '%s\n' "$checks" | awk -F '\t' -v name="$required" '$2 == name { found = 1 } END { exit !found }' ||
      missing="${missing:+$missing }$required"
  done
  read_comments "$work/comments"
  found="$(cat "$work/comments")"

  handled_source="$HANDLED"
  [ -e "$HANDLED" ] || handled_source=/dev/null
  new="$(printf '%s\n' "$found" | awk -v handled="$handled_source" '
    BEGIN { while ((status = (getline line < handled)) > 0) { split(line, f, " "); seen[f[1] " " f[2]] = 1 }
            if (status < 0) exit 2 }
    NF && !(($1 " " $2) in seen) { print }')" || refuse_handled

  state=waiting
  pending=""
  if [ -n "$checks" ]; then
    red="$(printf '%s\n' "$checks" | awk -F '\t' '$1 == "fail" || $1 == "cancel" { print "checks red: " $2 " (" $1 ")" }')"
    pending="$(printf '%s\n' "$checks" | awk -F '\t' '$1 != "pass" && $1 != "skipping" && $1 != "fail" && $1 != "cancel"' | grep -c .)"
    if [ -n "$red" ]; then
      state=red
      printf '%s\n' "$red"
    elif [ "$pending" -eq 0 ] && [ -z "$missing" ] && [ "$mergeable" = MERGEABLE ]; then
      state=green
      echo "checks green: $(printf '%s\n' "$checks" | grep -c '^pass') passed, $(printf '%s\n' "$checks" | grep -c '^skipping') skipped"
    fi
  fi

  if [ -n "$new" ]; then
    printf '%s\n' "$new" | sed 's/^/new comment: /'
    exit 3
  fi
  if [ "$pr_state" = MERGED ] || [ "$pr_state" = CLOSED ]; then
    echo "closed: the pull request is ${pr_state}, so its checks no longer decide anything"
    exit 6
  fi
  if [ "$mergeable" = CONFLICTING ]; then
    echo "conflict: the pull request conflicts with its base branch, so its workflows cannot start; merge the base branch and push"
    exit 5
  fi
  case "$state" in
    green) exit 0 ;;
    red) exit 1 ;;
  esac

  summary="waiting: no checks yet"
  if [ -n "$checks" ] && [ "$pending" -gt 0 ]; then
    summary="waiting: ${pending} checks pending${missing:+, ${missing} not reported yet}"
  elif [ -n "$checks" ] && [ -n "$missing" ]; then
    summary="waiting: ${missing} not reported yet"
  elif [ -n "$checks" ]; then
    summary="waiting: GitHub has not reported whether the pull request merges"
  fi
  if [ "$summary" != "$last" ]; then
    echo "$summary"
    last="$summary"
  fi
  sleep "$POLL_SECONDS"
done
