#!/usr/bin/env bash
# Waits until dev runs a continuo commit, or a later one that includes it, and
# says why it stopped waiting.
#
# Dev runs the commit of the newest deploy run of continuo-infra's deploy.yml
# that succeeded. That workflow deploys one continuo commit per run and names
# the run "deploy <full sha>". continuo's own deploy workflow dispatches it
# from a run for a commit of main (a push, or a run started by hand) when a
# release path changed since the last commit it deployed and the commit's
# images published. A push whose run finds no such change, or whose run was
# cancelled while it waited behind another push's run, gets no deploy run of
# its own: its commit reaches dev with the next deploy of a later commit. The
# owner may also dispatch or re-run a deploy run by hand. The deploy runs
# share one concurrency group with continuo-infra's apply runs, so they run
# one at a time, and a queued run is cancelled when another run queues behind
# it. A person can cancel a run too. When nothing newer replaced a run that
# continuo's deploy workflow dispatched and that was cancelled, the workflow
# dispatches the commit once more, and only once.
#
# Each poll reads two lists of deploy runs (`gh run list`): the 30 created
# last, and the 30 successful ones created last. So a successful run is read
# however many runs failed, were skipped or were cancelled since; a run whose
# re-run did not succeed is read only while it is among the 30 created last.
# It leaves out a run whose title is not "deploy <full sha>". Each attempt of
# a run is a deploy of its own: gh lists only a run's latest attempt, so the
# attempts a re-run replaced are read from GitHub, once each. The deploys go
# newest first by the time they started, so a re-run moves ahead of the runs
# created after its run. A deploy's commit includes the commit waited for when
# the two are the same commit or the commit waited for is an ancestor of the
# deploy's commit. GitHub's compare API answers that (status identical or
# ahead), once per commit, so the commits merged while the wait runs need no
# fetch into the local clone. A commit GitHub does not know includes nothing.
# The decision below names a deploy a run.
#
# When none of those deploys ends the wait or is running, the poll also reads
# the 30 runs of continuo's own deploy workflow for main created last, newest
# first, down to the first whose commit does not include the commit waited for:
# main only moves forward, so no run before that one includes it either. It
# leaves out a run started with force_publish, which publishes images and never
# deploys: deploy.yml's run-name gives it the title "publish images, no deploy".
# It reads the jobs of each run that has not ended, that failed or that was
# cancelled. A run with a failed job starts no deploy, since its deploy job
# needs every image job to succeed, so it has failed while its other jobs still
# run.
#
# - The newest successful run decides what dev runs: when its commit includes
#   the commit waited for, the wait ends 0. The runs older than it decide
#   nothing, so a commit deployed and then replaced by an earlier commit, as a
#   redeploy or a re-run by hand does, is no longer run on dev.
# - Of the runs newer than that one, only those whose commit includes the
#   commit waited for count. While one of them is queued or running, the wait
#   goes on, since it may still succeed.
# - Otherwise the newest of them that ended decides. A failed run (failure,
#   timed_out or startup_failure) ends the wait 1. A skipped run ends it 3:
#   the deploy job runs only while continuo-infra's repository variable
#   DEV_APPLY_ENABLED is true. A run that ended any other way (cancelled,
#   neutral, action_required or stale) ends nothing: the wait goes on, for the
#   run that replaces it, for the deploy workflow below or for the timeout, and
#   its waiting line names it.
# - Otherwise continuo's own deploy workflow decides. While one of its runs that
#   includes the commit has neither ended nor failed, the wait goes on. When
#   there is none and one failed, or one has a job that failed before the run
#   was cancelled, the wait ends 1: no deploy will start. A run that ended any
#   other way decides nothing: one that succeeded has started its deploy or had
#   nothing to deploy.
# - Nothing of that by the timeout ends the wait 2. Each pause between polls
#   ends at the timeout, and the poll that follows it is the last. A timeout
#   of 0 polls once.
#
# A failed gh call is retried after RETRY_SECONDS, past the timeout too, and
# MAX_ERRORS failed calls in a row end the wait; a call that answers resets
# the count. So gh failures that come and go at the timeout make the last
# poll longer: each of its gh calls can wait up to MAX_ERRORS - 1 times
# RETRY_SECONDS. A gh api call that GitHub answers with HTTP 404 or 422 (no
# such commit or attempt) is an answer, not a failure. gh's stderr never
# reaches the output,
# except, when the wait gives up, the first line of the last call's stderr
# that is not part of a hint (a "hint:" line and the indented lines after it).
#
# Output on stdout, one line each:
#   waiting: the deploy of <commit> is <status> (<run url>)
#     | waiting: the deploy of <commit> ended <conclusion> (<run url>); no
#       deploy that includes <sha> is queued or running
#     | waiting: no deploy that includes <sha> is queued or running[; the deploy
#       workflow of <commit> is <status> (<run url>)][; dev runs <commit> (<run
#       url>)]     the first part in brackets while that workflow can still start
#                  a deploy, the second when one of the runs read succeeded; a
#                  waiting line is printed when the state changes
#   deployed: dev runs <sha> (<run url>)
#     | deployed: dev runs <commit>, which includes <sha> (<run url>)
#   failed: the deploy of <commit> ended <conclusion> (<run url>), and no later
#     deploy that includes <sha> succeeded
#     | failed: the deploy workflow of <commit> failed in <job>[, <job>...]
#       (<run url>), and no deploy that includes <sha> is queued or running
#     | failed: the deploy workflow of <commit> ended <conclusion> (<run url>),
#       and no deploy that includes <sha> is queued or running     when no job of
#                                                                  it failed
#   skipped: the deploy of <commit> was skipped (<run url>): continuo-infra
#     deploys nothing while its variable DEV_APPLY_ENABLED is not true
#   timed out: dev runs no commit that includes <sha> after <n> minutes|seconds
#   gh failed <n> times in a row (last error: <first line>); giving up
# <sha> in these lines is the full sha of the commit waited for.
# On stderr, one line, for exit code 5:
#   usage: wait-for-dev-deploy.sh <sha> [<timeout>]
#     | <sha> is no commit of continuo on GitHub
#
# Exit codes:
#   0  dev runs the commit, or a later commit that includes it
#   1  of the deploys newer than the newest successful one, the newest that
#      includes the commit and ended failed, and none that includes it is
#      queued or running
#      or: the image jobs, or another job, of continuo's own deploy workflow
#      failed, and no deploy that includes the commit is on its way
#   2  the timeout passed
#   3  the same, but that deploy was skipped: dev deploys are off
#   4  gh failed MAX_ERRORS times in a row
#   5  usage error, or a sha that is no commit of continuo on GitHub
#
# Usage: wait-for-dev-deploy.sh <sha> [<timeout>]
#   <sha> is 7 to 40 lowercase hexadecimal characters of a commit of continuo,
#   such as a pull request's merge commit. <timeout> is a whole number of
#   minutes, with or without an "m" after it [45], or of seconds with an "s"
#   after it (90s). Run it inside a clone of continuo, with gh signed in; gh
#   resolves {owner}/{repo} from the clone, or from GH_REPO.
#
# Environment (defaults in brackets; the tests set them):
#   GH             the gh executable [gh]
#   POLL_SECONDS   the pause between polls [60]
#   RETRY_SECONDS  the pause before a failed gh call is tried again [15]
#   MAX_ERRORS     failed gh calls in a row that end the wait [5]
set -uo pipefail

usage="usage: wait-for-dev-deploy.sh <sha> [<timeout>]"
timeout="${2:-45}"
if [ "$#" -lt 1 ] || [ "$#" -gt 2 ] || ! [[ "$1" =~ ^[0-9a-f]{7,40}$ ]] || ! [[ "$timeout" =~ ^([0-9]+)([ms]?)$ ]]; then
  echo "$usage" >&2
  exit 5
fi
timeout_count=$((10#${BASH_REMATCH[1]}))
if [ "${BASH_REMATCH[2]}" = s ]; then
  timeout_seconds="$timeout_count"
  timeout_text="${timeout_count} seconds"
else
  timeout_seconds=$((timeout_count * 60))
  timeout_text="${timeout_count} minutes"
fi
GH="${GH:-gh}"
POLL_SECONDS="${POLL_SECONDS:-60}"
RETRY_SECONDS="${RETRY_SECONDS:-15}"
MAX_ERRORS="${MAX_ERRORS:-5}"
infra_repo=carolsimone/continuo-infra
export GH_PROMPT_DISABLED=1 GH_NO_UPDATE_NOTIFIER=1 NO_COLOR=1

work="$(mktemp -d "${TMPDIR:-/tmp}/wait-for-dev-deploy.XXXXXX")"
trap 'rm -rf "$work"' EXIT
errfile="$work/err"
errors=0
deadline=$((SECONDS + timeout_seconds))

# pause SECONDS: sleeps SECONDS, or until the deadline when that comes first.
pause() {
  local left=$((deadline - SECONDS))
  if [ "$left" -lt "$1" ]; then
    sleep "$((left > 0 ? left : 0))"
  else
    sleep "$1"
  fi
}

# call OUT ARGS...: runs gh with ARGS until it answers, and writes its stdout
# to OUT. It returns 1 when GitHub answers a gh api call with HTTP 404 or 422,
# which says the commit or attempt asked for does not exist. Each other
# failure is counted, and MAX_ERRORS in a row end the script with exit code 4.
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

# earlier_attempt ID K: sets attempt to "<conclusion> <started>" of attempt K
# of run ID, an attempt a re-run has replaced. Each answer is kept in
# $work/attempts, an attempt GitHub does not hold as "none", so GitHub is
# asked once per attempt. It fails when GitHub holds no such attempt.
touch "$work/attempts"
earlier_attempt() {
  attempt="$(awk -v id="$1" -v k="$2" '$1 == id && $2 == k { print $3 (NF > 3 ? " " $4 : "") }' "$work/attempts")"
  if [ -z "$attempt" ]; then
    if call "$work/attempt" api "repos/${infra_repo}/actions/runs/$1/attempts/$2" \
      --jq '"\(if (.conclusion // "") == "" then "-" else .conclusion end) \(.run_started_at)"'; then
      attempt="$(cat "$work/attempt")"
    else
      attempt=none
    fi
    echo "$1 $2 $attempt" >>"$work/attempts"
  fi
  [ "$attempt" != none ]
}

# failed_jobs ID: sets jobs to the names of the jobs of run ID of continuo's own
# deploy workflow that failed, separated by ", ", or to nothing. An image job
# is named by its image alone: "build-publish (ui)".
failed_jobs() {
  jobs=""
  if call "$work/jobs" api "repos/{owner}/{repo}/actions/runs/$1/jobs?per_page=100" \
    --jq '[.jobs[] | select(.conclusion == "failure" or .conclusion == "timed_out") | .name | sub(", .*\\)$"; ")")] | join(", ")'; then
    jobs="$(cat "$work/jobs")"
  fi
}

# read_workflow: reads the runs of continuo's own deploy workflow whose commit
# includes SHA, newest first, without those that only publish images. It sets
# publishing to "<commit> <status> <url>" of the newest that has neither ended
# nor failed, and broken to "<commit> <url> <what failed>" of the newest that
# failed or has a failed job.
read_workflow() {
  local id commit status conclusion url failure
  publishing=""
  broken=""
  call "$work/own" run list --workflow deploy.yml --branch main --limit 30 \
    --json databaseId,number,headSha,status,conclusion,displayTitle,url \
    --jq 'sort_by(-.number)[] | select(.displayTitle != "publish images, no deploy") | "\(.databaseId) \(.headSha) \(.status) \(if (.conclusion // "") == "" then "-" else .conclusion end) \(.url)"'
  while read -r id commit status conclusion url <&5; do
    includes "$commit" || break
    failure=""
    case "$status:$conclusion" in
      completed:failure | completed:timed_out | completed:startup_failure) failure="ended ${conclusion}" ;;
      completed:cancelled) ;;
      completed:*) continue ;;
    esac
    failed_jobs "$id"
    [ -z "$jobs" ] || failure="failed in ${jobs}"
    if [ -n "$failure" ]; then
      broken="${broken:-${commit} ${url} ${failure}}"
    elif [ "$status" != completed ]; then
      publishing="${publishing:-${commit} ${status} ${url}}"
    fi
  done 5<"$work/own"
}

# The fields each list of runs reads, and the line each run becomes:
# "<started> <number> <id> <attempt> <commit> <status> <conclusion, or - while
# unfinished> <url>". A run GitHub gives no start time starts when it was
# created.
fields=databaseId,number,attempt,displayTitle,status,conclusion,startedAt,createdAt,url
format='def started: if (.startedAt // "") == "" or (.startedAt | startswith("0001-")) then .createdAt else .startedAt end;
  .[] | select(.displayTitle | test("^deploy [0-9a-f]{40}$"))
  | "\(started) \(.number) \(.databaseId) \(.attempt // 1) \(.displayTitle | ltrimstr("deploy ")) \(.status) \(if (.conclusion // "") == "" then "-" else .conclusion end) \(.url)"'
last=""
while :; do
  call "$work/created" run list --repo "$infra_repo" --workflow deploy.yml --limit 30 --json "$fields" --jq "$format"
  call "$work/succeeded" run list --repo "$infra_repo" --workflow deploy.yml --status success --limit 30 \
    --json "$fields" --jq "$format"
  # A successful run is in both lists. Its two copies, and those of its earlier
  # attempts, sort side by side, and the decision stops at the first copy of
  # the newest successful run, so a second copy changes nothing. Each attempt
  # a re-run replaced becomes a line of its own, "<started> <number> <commit>
  # completed <conclusion> <url>/attempts/<k>", like the run's latest attempt.
  # Then the lines go newest first, by start time and then by number.
  cat "$work/succeeded" "$work/created" >"$work/merged"
  : >"$work/attempt-lines"
  while read -r started number id attempts commit status conclusion url <&4; do
    echo "$started $number $commit $status $conclusion $url" >>"$work/attempt-lines"
    for ((k = 1; k < attempts; k++)); do
      earlier_attempt "$id" "$k" || continue
      read -r attempt_conclusion attempt_started <<<"$attempt"
      echo "$attempt_started $number $commit completed $attempt_conclusion $url/attempts/$k" >>"$work/attempt-lines"
    done
  done 4<"$work/merged"
  sort -k1,1r -k2,2nr "$work/attempt-lines" >"$work/runs"
  # Each kept as "<commit> <status or conclusion> <url>": running, the newest
  # unfinished run whose commit includes SHA; ended, the newest one that ended,
  # both among the runs newer than the newest successful run; deployed, that
  # successful run, where the loop stops.
  running=""
  ended=""
  deployed=""
  while read -r _ _ commit status conclusion url <&3; do
    if [ "$status" = completed ] && [ "$conclusion" = success ]; then
      if includes "$commit"; then
        if [ "$commit" = "$SHA" ]; then
          echo "deployed: dev runs ${commit} (${url})"
        else
          echo "deployed: dev runs ${commit}, which includes ${SHA} (${url})"
        fi
        exit 0
      fi
      deployed="${commit} ${conclusion} ${url}"
      break
    fi
    includes "$commit" || continue
    if [ "$status" != completed ]; then
      [ -n "$running" ] || running="${commit} ${status} ${url}"
    else
      [ -n "$ended" ] || ended="${commit} ${conclusion} ${url}"
    fi
  done 3<"$work/runs"

  if [ -z "$running" ] && [ -n "$ended" ]; then
    read -r commit conclusion url <<<"$ended"
    case "$conclusion" in
      failure | timed_out | startup_failure)
        echo "failed: the deploy of ${commit} ended ${conclusion} (${url}), and no later deploy that includes ${SHA} succeeded"
        exit 1 ;;
      skipped)
        echo "skipped: the deploy of ${commit} was skipped (${url}): continuo-infra deploys nothing while its variable DEV_APPLY_ENABLED is not true"
        exit 3 ;;
    esac
  fi
  if [ -n "$running" ]; then
    read -r commit status url <<<"$running"
    summary="waiting: the deploy of ${commit} is ${status} (${url})"
  else
    read_workflow
    if [ -z "$publishing" ] && [ -n "$broken" ]; then
      read -r commit url what <<<"$broken"
      echo "failed: the deploy workflow of ${commit} ${what} (${url}), and no deploy that includes ${SHA} is queued or running"
      exit 1
    fi
    summary="no deploy that includes ${SHA} is queued or running"
    if [ -n "$ended" ]; then
      read -r commit conclusion url <<<"$ended"
      summary="the deploy of ${commit} ended ${conclusion} (${url}); ${summary}"
    fi
    summary="waiting: ${summary}"
    if [ -n "$publishing" ]; then
      read -r commit status url <<<"$publishing"
      summary="${summary}; the deploy workflow of ${commit} is ${status} (${url})"
    fi
    if [ -z "$ended" ] && [ -n "$deployed" ]; then
      read -r commit conclusion url <<<"$deployed"
      summary="${summary}; dev runs ${commit} (${url})"
    fi
  fi
  if [ "$summary" != "$last" ]; then
    echo "$summary"
    last="$summary"
  fi
  if [ "$SECONDS" -ge "$deadline" ]; then
    echo "timed out: dev runs no commit that includes ${SHA} after ${timeout_text}"
    exit 2
  fi
  pause "$POLL_SECONDS"
done
