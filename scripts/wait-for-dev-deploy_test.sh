#!/usr/bin/env bash
# Test for wait-for-dev-deploy.sh. The real deploy runs of continuo-infra cannot
# be replayed in a test, so a stub gh stands in for GitHub, and no network is
# touched. It answers six kinds of call:
#   - `run list` of continuo-infra (the deploy runs) from a line of $STUB/runs, every deploy run
#     there is at that poll: a call without --status reads the next line,
#     repeating the last one once the file runs out, and a call with --status
#     reads the line the last call without it read. Like GitHub, it keeps the
#     runs --status names, then the --limit newest by number. A line "fail"
#     makes the call fail;
#   - `run list` of continuo's own deploy workflow, on its branch main, from a line
#     of $STUB/own, read the same way: the next line each call, the last one
#     repeated;
#   - `api .../actions/runs/<id>/jobs` of continuo from $STUB/jobs, one line per
#     call: "<id> <list of jobs>", the next line of that id each call, the last
#     one repeated, and no jobs for an id it does not hold;
#   - `api .../commits/<sha>` from $STUB/history, the commits of continuo's main
#     branch, oldest first: the full sha of the one commit <sha> starts, or
#     HTTP 422 as GitHub answers for no such commit;
#   - `api .../compare/<base>...<head>` from the same history: identical, ahead
#     when head comes after base, behind when it comes before, and HTTP 404 for
#     a head that is no commit of continuo;
#   - `api .../actions/runs/<id>/attempts/<k>` from $STUB/attempts, one line per
#     earlier attempt of a re-run run: "<id> <k> <conclusion> <started minute>";
#     HTTP 404 for an attempt it does not hold.
# It applies the real --jq filter with jq, and every call prints gh's hint text
# on stderr.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; S="${HERE}/wait-for-dev-deploy.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/wait-for-dev-deploy_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }

mkdir -p "$tmp/bin"
cat > "$tmp/bin/gh" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "gh $*" >> "$STUB_LOG"
# hint: the shape of gh's hint, a "hint:" line and indented lines, on stderr.
hint(){
  printf '%s\n' "hint: HINT if you need to wait for this run, use this instead of polling:" \
    "    HINT gh run watch" "  - HINT line 3" >&2
}
# next FILE: prints FILE's next unread line, repeating the last one once it runs out.
next(){
  local count="$1.count" n
  n="$(cat "$count" 2>/dev/null || echo 0)"; n=$((n + 1)); echo "$n" > "$count"
  sed -n "${n}p" "$1" | grep . || tail -n 1 "$1"
}
# current FILE: prints the line of FILE that next printed last.
current(){
  local n
  n="$(cat "$1.count" 2>/dev/null || echo 1)"
  sed -n "${n}p" "$1" | grep . || tail -n 1 "$1"
}
# position SHA: the line number of SHA in the history, or nothing.
position(){ grep -n -x -- "$1" "$STUB/history" | cut -d: -f1 || true; }
filter=""; limit=""; status=""
for ((i = 1; i <= $#; i++)); do
  j=$((i + 1))
  case "${!i}" in
    --jq) filter="${!j}" ;;
    --limit) limit="${!j}" ;;
    --status) status="${!j}" ;;
  esac
done
hint
case "$*" in
  "run list --repo carolsimone/continuo-infra --workflow deploy.yml "*)
    if [ -n "$status" ]; then line="$(current "$STUB/runs")"; else line="$(next "$STUB/runs")"; fi
    [ "$line" != fail ] || { echo "error connecting to api.github.com"; hint; exit 1; } >&2
    line="$(printf "%s" "$line" | jq -c --arg s "$status" --argjson n "$limit" 'sort_by(-.number) | map(select($s == "" or .conclusion == $s)) | .[:$n]')"
    ;;
  "run list --workflow deploy.yml --branch main "*)
    line="$(next "$STUB/own" | jq -c --argjson n "$limit" 'sort_by(-.number) | .[:$n]')"
    ;;
  "api repos/{owner}/{repo}/actions/runs/"*"/jobs?per_page=100 "*)
    id="${2#repos/\{owner\}/\{repo\}/actions/runs/}"; id="${id%%/*}"
    grep -- "^${id} " "$STUB/jobs" 2>/dev/null | cut -d' ' -f2- > "$STUB/jobs-${id}" || true
    line="$(next "$STUB/jobs-${id}")"
    line="{\"jobs\":${line:-[]}}"
    ;;
  "api repos/{owner}/{repo}/commits/"*)
    sha="${2#repos/\{owner\}/\{repo\}/commits/}"
    full="$(grep -m1 -- "^${sha}" "$STUB/history" || true)"
    [ -n "$full" ] || { echo "gh: No commit found for SHA: ${sha} (HTTP 422)" >&2; exit 1; }
    line="{\"sha\":\"${full}\"}"
    ;;
  "api repos/carolsimone/continuo-infra/actions/runs/"*)
    path="${2#repos/carolsimone/continuo-infra/actions/runs/}"; id="${path%%/*}"; k="${path##*/}"
    read -r _ _ c m < <(grep -m1 -- "^${id} ${k} " "$STUB/attempts" 2>/dev/null || true) || true
    [ -n "${c:-}" ] || { echo "gh: Not Found (HTTP 404)" >&2; exit 1; }
    line="$(printf '{"conclusion":"%s","run_started_at":"2026-12-10T10:%02d:00Z"}' "$c" "$m")"
    ;;
  "api repos/{owner}/{repo}/compare/"*)
    range="${2#repos/\{owner\}/\{repo\}/compare/}"; range="${range%%\?*}"
    base="$(position "${range%%...*}")"; head="$(position "${range##*...}")"
    [ -n "$base" ] && [ -n "$head" ] || { echo "gh: Not Found (HTTP 404)" >&2; exit 1; }
    if [ "$head" -eq "$base" ]; then st=identical; elif [ "$head" -gt "$base" ]; then st=ahead; else st=behind; fi
    line="{\"status\":\"${st}\"}"
    ;;
  *) echo "unexpected gh call: $*" >&2; exit 2 ;;
esac
printf '%s' "$line" | jq -r "$filter"
STUB
chmod +x "$tmp/bin/gh"

# The commits of continuo's main branch, oldest first. B is the commit waited
# for: A comes before it, C and D after it, so they include it.
A=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
B=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
C=cccccccccccccccccccccccccccccccccccccccc
D=dddddddddddddddddddddddddddddddddddddddd

# scenario: resets the stub with no deploy runs.
scenario(){
  rm -rf "$tmp/stub"; mkdir -p "$tmp/stub"
  printf '%s\n' "$A" "$B" "$C" "$D" > "$tmp/stub/history"
  echo '[]' > "$tmp/stub/runs"
  echo '[]' > "$tmp/stub/own"
}
# runs ANSWER...: one answer of `gh run list` per poll, each a list of runs.
runs(){ printf '%s\n' "$@" > "$tmp/stub/runs"; }
# run NUMBER COMMIT STATUS [CONCLUSION [STARTED [ATTEMPT]]]: one deploy run, as
# gh run list prints it, its id the same as its NUMBER. It was created in
# minute NUMBER of an hour, and its latest attempt, ATTEMPT [1], started in
# minute STARTED [NUMBER]: a re-run keeps its number and starts again.
run(){
  printf '{"databaseId":%s,"number":%s,"attempt":%s,"displayTitle":"deploy %s","status":"%s","conclusion":"%s","startedAt":"2026-12-10T10:%02d:00Z","createdAt":"2026-12-10T10:%02d:00Z","url":"https://x/runs/%s"}' \
    "$1" "$1" "${6:-1}" "$2" "$3" "${4:-}" "${5:-$1}" "$1" "$1"
}
# own ANSWER...: one answer per poll of the runs of continuo's deploy workflow.
own(){ printf '%s\n' "$@" > "$tmp/stub/own"; }
# own_run NUMBER COMMIT STATUS [CONCLUSION [TITLE]]: one run of continuo's deploy
# workflow, as gh run list prints it. TITLE is the commit's title when left out.
own_run(){
  printf '{"databaseId":%s,"number":%s,"headSha":"%s","status":"%s","conclusion":"%s","displayTitle":"%s","url":"https://y/runs/%s"}' \
    "$1" "$1" "$2" "$3" "${4:-}" "${5:-fix: a change}" "$1"
}
# jobs NUMBER NAME=CONCLUSION...: one answer to the call for the jobs of run
# NUMBER of continuo's deploy workflow; an empty conclusion is a job not ended.
jobs(){
  local number="$1" job list=""; shift
  for job in "$@"; do list="${list:+$list,}{\"name\":\"${job%=*}\",\"conclusion\":\"${job##*=}\"}"; done
  echo "${number} [${list}]" >> "$tmp/stub/jobs"
}
# earlier NUMBER K CONCLUSION STARTED: attempt K of run NUMBER, re-run since,
# ended CONCLUSION and started in minute STARTED.
earlier(){ echo "$1 $2 $3 $4" >> "$tmp/stub/attempts"; }

# wait_for ARGS...: runs the script with ARGS; exit code in $rc. A script that
# never ends is killed, which fails the scenario's assertions.
wait_for(){
  : > "$tmp/log"
  PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" STUB="$tmp/stub" \
    POLL_SECONDS="${POLL_SECONDS:-0}" RETRY_SECONDS="${RETRY_SECONDS:-0}" MAX_ERRORS="${MAX_ERRORS:-3}" bash "$S" "$@" >"$tmp/out" 2>&1 &
  local pid=$!
  ( sleep 20; kill "$pid" ) >/dev/null 2>&1 &
  local watchdog=$!
  wait "$pid"
  rc=$?
  kill "$watchdog" 2>/dev/null
  wait "$watchdog" 2>/dev/null
}
# shellcheck disable=SC2329 # called inside assert's eval
polls(){ grep '^gh run list --repo carolsimone/continuo-infra' "$tmp/log" | grep -c -v -e '--status'; }

scenario
runs "[$(run 7 "$B" queued)]" "[$(run 7 "$B" in_progress)]" "[$(run 7 "$B" completed success)]"
wait_for "$B"
assert "a deploy of the commit that succeeds after two pending answers ends the wait" "[ $rc -eq 0 ] && [ \"\$(polls)\" -eq 3 ] && grep -qx 'deployed: dev runs $B (https://x/runs/7)' \"$tmp/out\""

scenario
runs "[$(run 6 "$A" completed success)]" "[$(run 9 "$D" completed success), $(run 8 "$B" completed cancelled), $(run 6 "$A" completed success)]"
wait_for "$B"
assert "a deploy of a later commit that includes the commit ends the wait" "[ $rc -eq 0 ] && [ \"\$(polls)\" -eq 2 ] && grep -qx 'deployed: dev runs $D, which includes $B (https://x/runs/9)' \"$tmp/out\""

scenario
runs "[$(run 6 "$A" completed success)]"
wait_for "$B" 0
assert "a deploy of an earlier commit is no deploy of the commit" "[ $rc -eq 2 ] && grep -qx 'waiting: no deploy that includes $B is queued or running; dev runs $A (https://x/runs/6)' \"$tmp/out\" && grep -qx 'timed out: dev runs no commit that includes $B after 0 minutes' \"$tmp/out\""

scenario
runs "[$(run 9 "$A" completed success), $(run 8 "$B" completed success)]"
wait_for "$B" 0
assert "dev runs the commit of the newest successful deploy, so an earlier commit deployed after the commit ends nothing" "[ $rc -eq 2 ] && grep -qx 'waiting: no deploy that includes $B is queued or running; dev runs $A (https://x/runs/9)' \"$tmp/out\""

scenario
runs "[$(run 9 "$C" completed success)]"
wait_for "${B:0:9}"
assert "a short sha names the commit it starts" "[ $rc -eq 0 ] && grep -qx 'deployed: dev runs $C, which includes $B (https://x/runs/9)' \"$tmp/out\""

scenario
runs "[$(run 7 "$B" queued)]" "[$(run 7 "$B" completed failure)]"
wait_for "$B"
assert "a failed deploy of the commit ends the wait, naming the run" "[ $rc -eq 1 ] && grep -qx 'failed: the deploy of $B ended failure (https://x/runs/7), and no later deploy that includes $B succeeded' \"$tmp/out\""

for conclusion in timed_out startup_failure; do
  scenario
  runs "[$(run 7 "$B" completed "$conclusion")]"
  wait_for "$B"
  assert "a deploy that ended ${conclusion} has failed" "[ $rc -eq 1 ] && grep -q '^failed: the deploy of $B ended ${conclusion} ' \"$tmp/out\""
done

scenario
runs "[$(run 8 "$C" completed skipped), $(run 7 "$B" completed failure)]"
wait_for "$B"
assert "a skipped deploy newer than a failed one decides" "[ $rc -eq 3 ] && grep -q '^skipped: the deploy of $C ' \"$tmp/out\""

scenario
runs "[$(run 8 "$C" completed failure), $(run 7 "$B" completed skipped)]"
wait_for "$B"
assert "a failed deploy newer than a skipped one decides" "[ $rc -eq 1 ] && grep -q '^failed: the deploy of $C ' \"$tmp/out\""

scenario
runs "[$(run 8 "$A" in_progress), $(run 7 "$B" completed failure)]"
wait_for "$B"
assert "a running deploy of an earlier commit does not keep a failed deploy waiting" "[ $rc -eq 1 ] && grep -q '^failed: the deploy of $B ' \"$tmp/out\""

scenario
runs "[$(run 8 "$C" completed cancelled), $(run 7 "$B" completed failure)]"
wait_for "$B" 0
assert "a cancelled deploy newer than a failed one waits, naming the cancelled run" "[ $rc -eq 2 ] && grep -qx 'waiting: the deploy of $C ended cancelled (https://x/runs/8); no deploy that includes $B is queued or running' \"$tmp/out\""

scenario
runs "[$(run 8 "$B" completed success), $(run 5 "$A" completed success 9)]"
wait_for "$B" 0
assert "a re-run of an earlier commit's deploy after the commit's own replaces it on dev" "[ $rc -eq 2 ] && grep -qx 'waiting: no deploy that includes $B is queued or running; dev runs $A (https://x/runs/5)' \"$tmp/out\""

scenario
runs "[{\"number\":9,\"displayTitle\":\"deploy main\",\"status\":\"completed\",\"conclusion\":\"success\",\"startedAt\":\"2026-12-10T10:09:00Z\",\"url\":\"https://x/runs/9\"}, $(run 8 "$B" completed success)]"
wait_for "$B"
assert "a run whose title names no full sha is left out" "[ $rc -eq 0 ] && grep -qx 'deployed: dev runs $B (https://x/runs/8)' \"$tmp/out\""

scenario
runs "[$(run 8 "$C" in_progress), $(run 7 "$B" completed failure)]" "[$(run 8 "$C" completed success), $(run 7 "$B" completed failure)]"
wait_for "$B"
assert "a failed deploy of the commit waits for a later deploy that includes it and still runs" "[ $rc -eq 0 ] && [ \"\$(polls)\" -eq 2 ] && grep -qx 'deployed: dev runs $C, which includes $B (https://x/runs/8)' \"$tmp/out\" && ! grep -q '^failed' \"$tmp/out\""

scenario
runs "[$(run 8 "$C" completed failure), $(run 7 "$B" completed success)]"
wait_for "$B"
assert "a failed deploy of a later commit leaves dev on the commit" "[ $rc -eq 0 ] && grep -qx 'deployed: dev runs $B (https://x/runs/7)' \"$tmp/out\""

scenario
runs "[$(run 6 "$A" completed failure)]"
wait_for "$B" 0
assert "a failed deploy of an earlier commit ends nothing" "[ $rc -eq 2 ] && grep -qx 'waiting: no deploy that includes $B is queued or running' \"$tmp/out\""

scenario
runs "[$(run 7 "$B" completed skipped)]"
wait_for "$B"
assert "a skipped deploy of the commit ends the wait with its own exit code" "[ $rc -eq 3 ] && grep -qx \"skipped: the deploy of $B was skipped (https://x/runs/7): continuo-infra deploys nothing while its variable DEV_APPLY_ENABLED is not true\" \"$tmp/out\""

scenario
runs "[$(run 8 "$B" completed cancelled)]" "[$(run 9 "$D" queued), $(run 8 "$B" completed cancelled)]" "[$(run 9 "$D" in_progress), $(run 8 "$B" completed cancelled)]" "[$(run 9 "$D" completed success), $(run 8 "$B" completed cancelled)]"
wait_for "$B"
assert "a cancelled deploy of the commit waits for a later one" "[ $rc -eq 0 ] && grep -qx 'deployed: dev runs $D, which includes $B (https://x/runs/9)' \"$tmp/out\""
assert "GitHub is asked once per commit whether it includes the commit, over every poll" "[ \"\$(grep -c 'compare/$B...$D' \"$tmp/log\")\" -eq 1 ]"
assert "a waiting line is printed once each time the state changes" "[ \"\$(grep -c '^waiting' \"$tmp/out\")\" -eq 3 ] && grep -qx 'waiting: the deploy of $B ended cancelled (https://x/runs/8); no deploy that includes $B is queued or running' \"$tmp/out\" && grep -qx 'waiting: the deploy of $D is queued (https://x/runs/9)' \"$tmp/out\" && grep -qx 'waiting: the deploy of $D is in_progress (https://x/runs/9)' \"$tmp/out\""

scenario
wait_for "$B" 0
assert "nothing within the timeout ends the wait with its own exit code" "[ $rc -eq 2 ] && [ \"\$(polls)\" -eq 1 ] && grep -qx 'timed out: dev runs no commit that includes $B after 0 minutes' \"$tmp/out\""

scenario
runs "[$(run 7 "$B" in_progress)]"
POLL_SECONDS=1 wait_for "$B" 3s
assert "a timeout in seconds ends the wait after the polls that fit in it" "[ $rc -eq 2 ] && [ \"\$(polls)\" -ge 2 ] && [ \"\$(polls)\" -le 6 ] && grep -qx 'timed out: dev runs no commit that includes $B after 3 seconds' \"$tmp/out\""

scenario
runs "[$(run 7 "$B" in_progress)]"
POLL_SECONDS=60 wait_for "$B" 3s
assert "a pause between polls ends at the timeout, for one last poll" "[ $rc -eq 2 ] && [ \"\$(polls)\" -ge 2 ] && [ \"\$(polls)\" -le 3 ] && grep -qx 'timed out: dev runs no commit that includes $B after 3 seconds' \"$tmp/out\""

scenario
runs fail "[$(run 7 "$B" completed success)]"
# shellcheck disable=SC2034 # read inside assert's eval
started_at="$(date +%s)"
RETRY_SECONDS=2 wait_for "$B" 0
assert "with a timeout of 0, a failed gh call is still retried" "[ $rc -eq 0 ] && grep -qx 'deployed: dev runs $B (https://x/runs/7)' \"$tmp/out\""
assert "a retry past the timeout still waits RETRY_SECONDS first" "[ $rc -eq 0 ] && [ \"\$(($(date +%s) - started_at))\" -ge 2 ]"

scenario
runs "[{\"databaseId\":9,\"number\":9,\"attempt\":1,\"displayTitle\":\"deploy $A\",\"status\":\"completed\",\"conclusion\":\"success\",\"startedAt\":\"0001-01-01T00:00:00Z\",\"createdAt\":\"2026-12-10T10:09:00Z\",\"url\":\"https://x/runs/9\"}, $(run 8 "$B" completed success)]"
wait_for "$B" 0
assert "a run GitHub gives no start time starts when it was created" "[ $rc -eq 2 ] && grep -qx 'waiting: no deploy that includes $B is queued or running; dev runs $A (https://x/runs/9)' \"$tmp/out\""

scenario
runs "[$(run 8 "$B" completed startup_failure 12 2)]"
earlier 8 1 success 8
wait_for "$B"
assert "an earlier successful attempt of a re-run run is a deploy" "[ $rc -eq 0 ] && grep -qx 'deployed: dev runs $B (https://x/runs/8/attempts/1)' \"$tmp/out\""

scenario
runs "[$(run 9 "$A" completed success 10), $(run 8 "$B" completed startup_failure 12 2)]"
earlier 8 1 success 8
wait_for "$B"
assert "an earlier attempt counts at the time it started" "[ $rc -eq 1 ] && grep -q '^failed: the deploy of $B ended startup_failure (https://x/runs/8)' \"$tmp/out\""

scenario
runs "[$(run 9 "$C" in_progress), $(run 8 "$B" completed startup_failure 12 2)]" "[$(run 9 "$C" completed success), $(run 8 "$B" completed startup_failure 12 2)]"
earlier 8 1 cancelled 8
wait_for "$B"
assert "GitHub is asked once for each attempt a re-run replaced, over every poll" "[ $rc -eq 0 ] && [ \"\$(polls)\" -eq 2 ] && [ \"\$(grep -c 'actions/runs/8/attempts/1' \"$tmp/log\")\" -eq 1 ]"

# The wait ends on the third poll's deploy, never on the clock: a deploy of D
# started in minute 10 is the newest success only while the earlier attempt of
# run 8 keeps its start in minute 8, not its re-run's in minute 12.
scenario
runs "[$(run 9 "$C" in_progress), $(run 8 "$A" completed startup_failure 12 2), $(run 7 "$B" completed success)]" \
  "[$(run 9 "$C" completed cancelled), $(run 8 "$A" completed startup_failure 12 2), $(run 7 "$B" completed success)]" \
  "[$(run 10 "$D" completed success), $(run 9 "$C" completed cancelled), $(run 8 "$A" completed startup_failure 12 2), $(run 7 "$B" completed success)]"
earlier 8 1 success 8
wait_for "$B"
assert "an earlier attempt keeps the time it started on every poll" "[ $rc -eq 0 ] && [ \"\$(polls)\" -eq 3 ] && grep -qx 'waiting: the deploy of $C ended cancelled (https://x/runs/9); no deploy that includes $B is queued or running' \"$tmp/out\" && grep -qx 'deployed: dev runs $D, which includes $B (https://x/runs/10)' \"$tmp/out\""

scenario
runs "[$(run 9 "$C" in_progress), $(run 8 "$B" completed startup_failure 12 2)]" "[$(run 9 "$C" completed success), $(run 8 "$B" completed startup_failure 12 2)]"
wait_for "$B"
assert "an attempt GitHub does not hold is asked for once" "[ $rc -eq 0 ] && [ \"\$(polls)\" -eq 2 ] && [ \"\$(grep -c 'actions/runs/8/attempts/1' \"$tmp/log\")\" -eq 1 ] && grep -qx 'waiting: the deploy of $C is in_progress (https://x/runs/9)' \"$tmp/out\""

scenario
runs "[{\"databaseId\":9,\"number\":9,\"attempt\":1,\"displayTitle\":\"deploy $A\",\"status\":\"completed\",\"conclusion\":\"success\",\"createdAt\":\"2026-12-10T10:07:00Z\",\"url\":\"https://x/runs/9\"}, $(run 8 "$B" completed success)]"
wait_for "$B" 0
assert "a run with no startedAt starts when it was created" "[ $rc -eq 0 ] && grep -qx 'deployed: dev runs $B (https://x/runs/8)' \"$tmp/out\""

scenario
newer=""
for n in $(seq 10 40); do newer="$(run "$n" "$C" completed skipped), ${newer}"; done
runs "[${newer}$(run 9 "$B" completed success)]"
wait_for "$B"
assert "a successful deploy older than the 30 runs created last still says what dev runs" "[ $rc -eq 0 ] && grep -qx 'deployed: dev runs $B (https://x/runs/9)' \"$tmp/out\""

# The runs of continuo's own deploy workflow, which publishes a commit's images
# and then starts its deploy.
UI='build-publish (ui, true, ui/Dockerfile, ui)'
TOPOLOGY='build-publish (topology-controller, true, topology-controller/Dockerfile.prod, topology-controller)'

scenario
runs "[$(run 6 "$A" completed success)]"
own "[$(own_run 11 "$B" completed failure), $(own_run 10 "$A" completed success)]"
jobs 11 detect-changes=success "$UI=failure" "$TOPOLOGY=failure" deploy=skipped
wait_for "$B"
assert "failed image jobs of the commit end the wait on the first poll, named with their run" "[ $rc -eq 1 ] && [ \"\$(polls)\" -eq 1 ] && grep -qx 'failed: the deploy workflow of $B failed in build-publish (ui), build-publish (topology-controller) (https://y/runs/11), and no deploy that includes $B is queued or running' \"$tmp/out\""

scenario
own "[$(own_run 11 "$B" in_progress)]"
jobs 11 detect-changes=success "$UI=" "$TOPOLOGY="
jobs 11 detect-changes=success "$UI=" "$TOPOLOGY=failure"
wait_for "$B"
assert "one failed image job ends the wait while the others still run" "[ $rc -eq 1 ] && [ \"\$(polls)\" -eq 2 ] && grep -q '^failed: the deploy workflow of $B failed in build-publish (topology-controller) ' \"$tmp/out\""
assert "while the images are built the wait names the run" "grep -qx 'waiting: no deploy that includes $B is queued or running; the deploy workflow of $B is in_progress (https://y/runs/11)' \"$tmp/out\""

scenario
own "[$(own_run 11 "$B" completed cancelled)]"
jobs 11 "$UI=failure" "$TOPOLOGY=cancelled"
wait_for "$B"
assert "an image job that failed before its run was cancelled ends the wait" "[ $rc -eq 1 ] && grep -q '^failed: the deploy workflow of $B failed in build-publish (ui) ' \"$tmp/out\""

scenario
own "[$(own_run 11 "$B" completed cancelled)]"
jobs 11 "$UI=success" "$TOPOLOGY=cancelled"
wait_for "$B" 0
assert "a cancelled deploy workflow with no failed job ends nothing" "[ $rc -eq 2 ] && grep -qx 'waiting: no deploy that includes $B is queued or running' \"$tmp/out\""

scenario
own "[$(own_run 11 "$B" in_progress)]"
jobs 11 build-base=timed_out
wait_for "$B"
assert "a base image job that timed out ends the wait" "[ $rc -eq 1 ] && grep -q '^failed: the deploy workflow of $B failed in build-base ' \"$tmp/out\""

scenario
own "[$(own_run 11 "$B" completed startup_failure)]"
wait_for "$B"
assert "a deploy workflow that failed before any job ends the wait" "[ $rc -eq 1 ] && grep -qx 'failed: the deploy workflow of $B ended startup_failure (https://y/runs/11), and no deploy that includes $B is queued or running' \"$tmp/out\""

scenario
runs "[]" "[$(run 7 "$C" in_progress)]" "[$(run 7 "$C" completed success)]"
own "[$(own_run 12 "$C" queued), $(own_run 11 "$B" completed failure)]" "[$(own_run 12 "$C" in_progress), $(own_run 11 "$B" completed failure)]"
jobs 11 "$UI=failure"
wait_for "$B"
assert "failed image jobs wait for a later commit's deploy workflow that has not failed" "[ $rc -eq 0 ] && [ \"\$(polls)\" -eq 3 ] && grep -qx 'waiting: no deploy that includes $B is queued or running; the deploy workflow of $C is queued (https://y/runs/12)' \"$tmp/out\" && grep -qx 'deployed: dev runs $C, which includes $B (https://x/runs/7)' \"$tmp/out\""

scenario
own "[$(own_run 12 "$C" completed failure), $(own_run 11 "$B" completed failure)]"
jobs 11 "$UI=failure"
jobs 12 "$TOPOLOGY=failure"
wait_for "$B"
assert "when the images of a later commit fail too, the newest failure is named" "[ $rc -eq 1 ] && grep -q '^failed: the deploy workflow of $C failed in build-publish (topology-controller) ' \"$tmp/out\""

scenario
runs "[$(run 7 "$B" in_progress)]" "[$(run 7 "$B" completed success)]"
own "[$(own_run 11 "$B" completed failure)]"
jobs 11 deploy=failure
wait_for "$B"
assert "a deploy that runs decides, whatever the deploy workflow says" "[ $rc -eq 0 ] && [ \"\$(polls)\" -eq 2 ]"

scenario
runs "[$(run 7 "$B" completed cancelled)]"
own "[$(own_run 11 "$B" completed failure)]"
jobs 11 "$UI=success" deploy=failure
wait_for "$B"
assert "a deploy cancelled for good ends the wait once its deploy workflow has failed" "[ $rc -eq 1 ] && grep -q '^failed: the deploy workflow of $B failed in deploy ' \"$tmp/out\""

PUBLISH_ONLY='publish images, no deploy'
scenario
own "[$(own_run 12 "$C" completed failure "$PUBLISH_ONLY"), $(own_run 11 "$B" completed success)]"
jobs 12 "$UI=failure"
wait_for "$B" 0
assert "a failed run that only publishes images ends nothing" "[ $rc -eq 2 ] && grep -qx 'waiting: no deploy that includes $B is queued or running' \"$tmp/out\""

scenario
own "[$(own_run 12 "$C" in_progress "" "$PUBLISH_ONLY"), $(own_run 11 "$B" completed failure)]"
jobs 11 "$UI=failure"
wait_for "$B"
assert "a running one that only publishes images hides no failure" "[ $rc -eq 1 ] && [ \"\$(polls)\" -eq 1 ] && grep -q '^failed: the deploy workflow of $B failed in build-publish (ui) ' \"$tmp/out\""

scenario
own "[$(own_run 12 "$B" completed success), $(own_run 11 "$A" completed failure)]"
jobs 11 "$UI=failure"
wait_for "$B" 0
assert "failed image jobs of an earlier commit end nothing" "[ $rc -eq 2 ] && grep -qx 'waiting: no deploy that includes $B is queued or running' \"$tmp/out\" && ! grep -q 'runs/11/jobs' \"$tmp/log\""

scenario
wait_for "$B" 0m
assert "a timeout in minutes may carry an m" "[ $rc -eq 2 ] && grep -qx 'timed out: dev runs no commit that includes $B after 0 minutes' \"$tmp/out\""

scenario
runs fail fail "[$(run 7 "$B" completed success)]"
wait_for "$B"
assert "a failed gh call is retried" "[ $rc -eq 0 ] && [ \"\$(polls)\" -eq 3 ] && grep -qx 'deployed: dev runs $B (https://x/runs/7)' \"$tmp/out\""
assert "gh's hint text never reaches the output" "! grep -q 'HINT' \"$tmp/out\""

scenario
runs fail fail fail
MAX_ERRORS=3 wait_for "$B"
assert "failures in a row past the limit end the wait with their own exit code" "[ $rc -eq 4 ] && grep -qx 'gh failed 3 times in a row (last error: error connecting to api.github.com); giving up' \"$tmp/out\""

scenario
runs fail fail "[]" fail fail "[$(run 7 "$B" completed success)]"
MAX_ERRORS=3 wait_for "$B"
assert "a call that works resets the count of failures in a row" "[ $rc -eq 0 ]"

scenario
runs "[$(run 9 eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee completed success), $(run 8 "$B" completed success)]"
wait_for "$B" 0
assert "a deploy of a sha that is no commit of continuo is no deploy of the commit" "[ $rc -eq 2 ] && grep -qx 'waiting: no deploy that includes $B is queued or running; dev runs eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee (https://x/runs/9)' \"$tmp/out\" && grep -q '^timed out' \"$tmp/out\""

scenario
runs "[$(run 9 "$C" completed success)]"
wait_for 0123456789
assert "a sha that is no commit of continuo is a usage error" "[ $rc -eq 5 ] && grep -qx '0123456789 is no commit of continuo on GitHub' \"$tmp/out\" && [ \"\$(polls)\" -eq 0 ]"

for args in "" "$B 45 extra" "not-a-sha" "abc12" "$B soon" "$B 5h" "$B 5ms"; do
  scenario
  # shellcheck disable=SC2086 # each case splits into its arguments
  wait_for $args
  assert "'${args}' is a usage error" "[ $rc -eq 5 ] && grep -q '^usage:' \"$tmp/out\""
done

exit "$fail"
