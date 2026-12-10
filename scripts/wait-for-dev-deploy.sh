#!/usr/bin/env bash
# Waits until dev runs a continuo commit, or a later one that includes it, and
# says why it stopped waiting.
#
# Dev runs the commit of the newest deploy run of continuo-infra's deploy.yml
# that succeeded. That workflow deploys one continuo commit per run and names
# the run "deploy <full sha>"; continuo's own deploy workflow dispatches it
# once per commit of main, and the owner may dispatch it by hand. Its runs
# share one concurrency group, so they deploy one at a time, in order, and a
# run still queued is cancelled when a newer one queues behind it.
#
# Each poll reads the newest 30 deploy runs (`gh run list`), newest first, and
# leaves out a run whose title is not "deploy <full sha>". A run's commit
# includes the commit waited for when the two are the same commit or the
# commit waited for is an ancestor of the run's commit. GitHub's compare API
# answers that (status identical or ahead), once per commit, so the commits
# merged while the wait runs need no fetch into the local clone. A commit
# GitHub does not know includes nothing.
#
# - The newest successful run decides what dev runs: when its commit includes
#   the commit waited for, the wait ends 0. The runs older than it decide
#   nothing, so a commit deployed and then replaced by an earlier commit, as a
#   redeploy by hand does, is no longer run on dev.
# - Of the runs newer than that one, only those whose commit includes the
#   commit waited for count. While one of them is queued or running, the wait
#   goes on, since it may still succeed.
# - Otherwise the newest of them that failed (failure, timed_out or
#   startup_failure) ends the wait 1, and the newest that was skipped ends it
#   3: the deploy job runs only while continuo-infra's repository variable
#   DEV_APPLY_ENABLED is true. A cancelled run decides nothing: a run cancelled
#   while it queued is replaced by the newer run that queued behind it.
# - Nothing of that within the timeout ends the wait 2.
#
# A failed gh call is retried after RETRY_SECONDS; MAX_ERRORS failed calls in a
# row end the wait. A gh api call that GitHub answers with HTTP 404 or 422 (no
# such commit) is an answer, not a failure. gh's stderr never reaches the
# output, except, when the wait gives up, the first line of the last call's
# stderr that is not part of a hint (a "hint:" line and the indented lines
# after it).
#
# Output on stdout, one line each:
#   waiting: the deploy of <commit> is <status> (<run url>)
#     | waiting: no deploy that includes <sha> has succeeded or is running
#                                                when the state changes
#   deployed: dev runs <sha> (<run url>)
#     | deployed: dev runs <commit>, which includes <sha> (<run url>)
#   failed: the deploy of <commit> ended <conclusion> (<run url>), and no later
#     deploy that includes <sha> succeeded
#   skipped: the deploy of <commit> was skipped (<run url>): continuo-infra
#     deploys nothing while its variable DEV_APPLY_ENABLED is not true
#   timed out: no deploy that includes <sha> succeeded within <n> minutes
#   gh failed <n> times in a row (last error: <first line>); giving up
# <sha> in these lines is the full sha of the commit waited for. A usage error
# goes to stderr.
#
# Exit codes:
#   0  dev runs the commit, or a later commit that includes it
#   1  a deploy that includes the commit failed, and none since succeeded or
#      is still queued or running
#   2  the timeout passed
#   3  a deploy that includes the commit was skipped: dev deploys are off
#   4  gh failed MAX_ERRORS times in a row
#   5  usage error, or a sha that is no commit of continuo on GitHub
#
# Usage: wait-for-dev-deploy.sh <sha> [<timeout-minutes>]
#   <sha> is 7 to 40 lowercase hexadecimal characters of a commit of continuo,
#   such as a pull request's merge commit; <timeout-minutes> is a whole number
#   [45], and 0 polls once. Run it inside a clone of continuo, with gh signed
#   in; gh resolves {owner}/{repo} from the clone, or from GH_REPO.
#
# Environment (defaults in brackets; the tests set them):
#   GH             the gh executable [gh]
#   POLL_SECONDS   the pause between polls [60]
#   RETRY_SECONDS  the pause before a failed gh call is tried again [15]
#   MAX_ERRORS     failed gh calls in a row that end the wait [5]
#   INFRA_REPO     the repository whose deploy.yml deploys dev
#                  [carolsimone/continuo-infra]
set -uo pipefail

usage="usage: wait-for-dev-deploy.sh <sha> [<timeout-minutes>]"
if [ "$#" -lt 1 ] || [ "$#" -gt 2 ] || ! [[ "$1" =~ ^[0-9a-f]{7,40}$ ]] || ! [[ "${2:-45}" =~ ^[0-9]+$ ]]; then
  echo "$usage" >&2
  exit 5
fi
TIMEOUT_MINUTES="${2:-45}"
GH="${GH:-gh}"
POLL_SECONDS="${POLL_SECONDS:-60}"
RETRY_SECONDS="${RETRY_SECONDS:-15}"
MAX_ERRORS="${MAX_ERRORS:-5}"
INFRA_REPO="${INFRA_REPO:-carolsimone/continuo-infra}"
export GH_PROMPT_DISABLED=1 GH_NO_UPDATE_NOTIFIER=1 NO_COLOR=1

work="$(mktemp -d "${TMPDIR:-/tmp}/wait-for-dev-deploy.XXXXXX")"
trap 'rm -rf "$work"' EXIT
errfile="$work/err"
errors=0

# call OUT ARGS...: runs gh with ARGS until it answers, and writes its stdout
# to OUT. It returns 1 when GitHub answers a gh api call with HTTP 404 or 422,
# which says the commit asked for does not exist. Each other failure is
# counted, and MAX_ERRORS in a row end the script with exit code 4.
call() {
  local out="$1"
  shift
  while :; do
    if "$GH" "$@" </dev/null >"$out" 2>"$errfile"; then
      errors=0
      return 0
    fi
    if [ "$1" = api ] && grep -qE '\(HTTP (404|422)\)$' "$errfile"; then
      errors=0
      return 1
    fi
    errors=$((errors + 1))
    if [ "$errors" -ge "$MAX_ERRORS" ]; then
      echo "gh failed ${errors} times in a row (last error: $(grep -m1 -v -e '^hint:' -e '^[[:space:]]' -e '^$' "$errfile")); giving up"
      exit 4
    fi
    sleep "$RETRY_SECONDS"
  done
}

if ! call "$work/sha" api "repos/{owner}/{repo}/commits/$1" --jq .sha; then
  echo "$1 is no commit of continuo on GitHub" >&2
  exit 5
fi
read -r SHA <"$work/sha"

# includes COMMIT: succeeds when COMMIT is SHA or has SHA as an ancestor. Each
# answer is kept in $work/includes, so GitHub is asked once per commit.
touch "$work/includes"
includes() {
  local commit="$1" answer
  if [ "$commit" = "$SHA" ]; then
    return 0
  fi
  answer="$(awk -v c="$commit" '$1 == c { print $2 }' "$work/includes")"
  if [ -z "$answer" ]; then
    answer=no
    if call "$work/compare" api "repos/{owner}/{repo}/compare/${SHA}...${commit}?per_page=1" --jq .status; then
      case "$(cat "$work/compare")" in
        ahead | identical) answer=yes ;;
      esac
    fi
    echo "$commit $answer" >>"$work/includes"
  fi
  [ "$answer" = yes ]
}

deadline=$((SECONDS + TIMEOUT_MINUTES * 60))
last=""
while :; do
  call "$work/runs" run list --repo "$INFRA_REPO" --workflow deploy.yml --limit 30 \
    --json number,displayTitle,status,conclusion,url \
    --jq 'sort_by(-.number) | .[] | select(.displayTitle | test("^deploy [0-9a-f]{40}$"))
      | "\(.displayTitle | ltrimstr("deploy ")) \(.status) \(if (.conclusion // "") == "" then "-" else .conclusion end) \(.url)"'
  # running: the newest unfinished run whose commit includes SHA; ended: the
  # newest failed or skipped one. Both only among the runs newer than the
  # newest successful run, where the loop stops.
  running=""
  ended=""
  while read -r commit status conclusion url <&3; do
    if [ "$status" = completed ] && [ "$conclusion" = success ]; then
      if includes "$commit"; then
        if [ "$commit" = "$SHA" ]; then
          echo "deployed: dev runs ${commit} (${url})"
        else
          echo "deployed: dev runs ${commit}, which includes ${SHA} (${url})"
        fi
        exit 0
      fi
      break
    fi
    includes "$commit" || continue
    if [ "$status" != completed ]; then
      [ -n "$running" ] || running="waiting: the deploy of ${commit} is ${status} (${url})"
      continue
    fi
    [ -z "$ended" ] || continue
    case "$conclusion" in
      failure | timed_out | startup_failure)
        ended="failed: the deploy of ${commit} ended ${conclusion} (${url}), and no later deploy that includes ${SHA} succeeded" ;;
      skipped)
        ended="skipped: the deploy of ${commit} was skipped (${url}): continuo-infra deploys nothing while its variable DEV_APPLY_ENABLED is not true" ;;
    esac
  done 3<"$work/runs"
  if [ -z "$running" ] && [ -n "$ended" ]; then
    echo "$ended"
    case "$ended" in
      failed:*) exit 1 ;;
      skipped:*) exit 3 ;;
    esac
  fi
  summary="${running:-waiting: no deploy that includes ${SHA} has succeeded or is running}"
  if [ "$summary" != "$last" ]; then
    echo "$summary"
    last="$summary"
  fi
  if [ "$SECONDS" -ge "$deadline" ]; then
    echo "timed out: no deploy that includes ${SHA} succeeded within ${TIMEOUT_MINUTES} minutes"
    exit 2
  fi
  sleep "$POLL_SECONDS"
done
