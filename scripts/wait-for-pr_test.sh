#!/usr/bin/env bash
# Test for wait-for-pr.sh. A stub gh answers each kind of call from the next
# line of its own file under $STUB ("checks", "reviews", "inline",
# "conversation"), repeating the last line once the file runs out, and applies
# the real --jq filter with jq, so no network is touched. A line "fail" makes
# the call fail, and every call prints gh's hint text on stderr. Like gh, `pr
# checks` exits 1 when a check failed and 8 while one is pending, and a line
# "none" answers as gh does for a pull request with no checks. "mergeable"
# answers `pr view --json state,mergeable`.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; S="${HERE}/wait-for-pr.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/wait-for-pr_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }

mkdir -p "$tmp/bin"
cat > "$tmp/bin/gh" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "gh $*" >> "$STUB_LOG"
# hint: the shape of gh's hint, a "hint:" line and indented lines, on stderr.
hint(){
  printf '%s\n' "hint: HINT if you need to wait for this pull request, use this instead of polling:" \
    "    HINT gh event listen --resource x" "  - HINT line 3" "  - HINT line 4" \
    "  - HINT line 5" "  - HINT line 6" "  - HINT line 7" "  - HINT line 8" >&2
}
# next FILE: prints FILE's next unread line, repeating the last one once it runs out.
next(){
  local count="$1.count" n
  n="$(cat "$count" 2>/dev/null || echo 0)"; n=$((n + 1)); echo "$n" > "$count"
  sed -n "${n}p" "$1" | grep . || tail -n 1 "$1"
}
filter=""
for ((i = 1; i <= $#; i++)); do
  if [ "${!i}" = "--jq" ]; then j=$((i + 1)); filter="${!j}"; fi
done
case "$*" in
  "pr checks 7 "*) kind=checks ;;
  "pr view 7 --json state,mergeable "*) kind=mergeable ;;
  "api --paginate repos/{owner}/{repo}/pulls/7/reviews "*) kind=reviews ;;
  "api --paginate repos/{owner}/{repo}/pulls/7/comments "*) kind=inline ;;
  "api --paginate repos/{owner}/{repo}/issues/7/comments "*) kind=conversation ;;
  *) echo "unexpected gh call: $*" >&2; exit 2 ;;
esac
line="$(next "$STUB/$kind")"
hint
[ "$line" != fail ] || { echo "GraphQL: Something went wrong"; hint; exit 1; } >&2
[ "$line" != none ] || { echo "no checks reported on the 'feature' branch" >&2; exit 1; }
printf '%s' "$line" | jq -r "$filter"
if [ "$kind" = checks ]; then
  if printf '%s' "$line" | jq -e 'any(.[]; .bucket == "fail" or .bucket == "cancel")' >/dev/null; then exit 1; fi
  if printf '%s' "$line" | jq -e 'any(.[]; .bucket == "pending")' >/dev/null; then exit 8; fi
fi
STUB
chmod +x "$tmp/bin/gh"

PENDING='[{"name":"go-tests","bucket":"pass"},{"name":"e2e (1/6)","bucket":"pending"}]'
GREEN='[{"name":"go-tests","bucket":"pass"},{"name":"e2e (1/6)","bucket":"pass"},{"name":"deploy","bucket":"skipping"}]'
FAILED='[{"name":"go-tests","bucket":"fail"},{"name":"e2e (1/6)","bucket":"pass"}]'
CANCELLED='[{"name":"go-tests","bucket":"pass"},{"name":"e2e (2/6)","bucket":"cancel"}]'
NONE=none

# scenario: resets the stub; then checks/reviews/inline/conversation LINE... set
# the answers of each kind of call. A kind left unset answers an empty list.
scenario(){
  rm -rf "$tmp/stub"; mkdir -p "$tmp/stub"
  for kind in checks reviews inline conversation; do echo '[]' > "$tmp/stub/$kind"; done
  echo '{"state":"OPEN","mergeable":"MERGEABLE"}' > "$tmp/stub/mergeable"
  rm -f "$tmp/handled"
}
checks(){ printf '%s\n' "$@" > "$tmp/stub/checks"; }
reviews(){ printf '%s\n' "$@" > "$tmp/stub/reviews"; }
inline(){ printf '%s\n' "$@" > "$tmp/stub/inline"; }
conversation(){ printf '%s\n' "$@" > "$tmp/stub/conversation"; }
mergeable(){ for m in "$@"; do printf '{"state":"OPEN","mergeable":"%s"}\n' "$m"; done > "$tmp/stub/mergeable"; }
state(){ for st in "$@"; do printf '{"state":"%s","mergeable":"UNKNOWN"}\n' "$st"; done > "$tmp/stub/mergeable"; }
review(){ printf '{"id":%s,"body":"%s","html_url":"https://x/r%s"}' "$1" "$2" "$1"; }
comment(){ printf '{"id":%s,"body":"a finding","html_url":"https://x/c%s"}' "$1" "$1"; }

# wait_for: runs the script on pull request 7; exit code in $rc. A script that
# never ends is killed, which fails the scenario's assertions. The required
# check is go-tests unless REQUIRED_CHECKS says otherwise; REQUIRED_CHECKS=unset
# runs the script with the variable unset, so it takes its own default.
wait_for(){
  : > "$tmp/log"
  local required=(env "REQUIRED_CHECKS=${REQUIRED_CHECKS-go-tests}")
  if [ "${REQUIRED_CHECKS-}" = unset ]; then required=(env -u REQUIRED_CHECKS); fi
  PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" STUB="$tmp/stub" "${required[@]}" \
    POLL_SECONDS=0 RETRY_SECONDS=0 MAX_ERRORS="${MAX_ERRORS:-3}" bash "$S" 7 "$tmp/handled" >"$tmp/out" 2>&1 &
  local pid=$!
  ( sleep 20; kill "$pid" ) >/dev/null 2>&1 &
  local watchdog=$!
  wait "$pid"
  rc=$?
  kill "$watchdog" 2>/dev/null
  wait "$watchdog" 2>/dev/null
}
# shellcheck disable=SC2329 # called inside assert's eval
polls(){ grep -c '^gh pr checks' "$tmp/log"; }

scenario
checks "$PENDING" "$PENDING" "$GREEN"
wait_for
assert "every check passed or skipped ends the wait green" "[ $rc -eq 0 ] && [ \"\$(polls)\" -eq 3 ] && grep -q '^checks green' \"$tmp/out\""

scenario
checks "$NONE" "$GREEN"
wait_for
assert "a pull request with no checks yet is still waiting" "[ $rc -eq 0 ] && [ \"\$(polls)\" -eq 2 ] && grep -qx 'waiting: no checks yet' \"$tmp/out\""

scenario
checks '[]' "$PENDING" "$GREEN"
wait_for
assert "an empty list of checks is still waiting" "[ $rc -eq 0 ] && [ \"\$(polls)\" -eq 3 ] && grep -qx 'waiting: 1 checks pending' \"$tmp/out\""

scenario
checks "$PENDING" "$FAILED"
wait_for
assert "a failed check ends the wait red, naming the check" "[ $rc -eq 1 ] && grep -q '^checks red: go-tests (fail)' \"$tmp/out\""

scenario
checks "$CANCELLED"
wait_for
assert "a cancelled check ends the wait red, naming the check" "[ $rc -eq 1 ] && grep -q '^checks red: e2e (2/6) (cancel)' \"$tmp/out\" && ! grep -q 'go-tests' \"$tmp/out\""

scenario
checks "$PENDING"
reviews '[]' '[]' "[$(review 11 'Two findings')]"
wait_for
assert "a new review with a body ends the wait, naming its kind and id" "[ $rc -eq 3 ] && grep -q '^new comment: review 11 https://x/r11' \"$tmp/out\""

scenario
checks "$PENDING"
inline '[]' "[$(comment 21)]"
wait_for
assert "a new inline comment ends the wait, naming its kind and id" "[ $rc -eq 3 ] && grep -q '^new comment: inline 21 ' \"$tmp/out\""

scenario
checks "$PENDING"
conversation '[]' "[$(comment 31)]"
wait_for
assert "a new conversation comment ends the wait, naming its kind and id" "[ $rc -eq 3 ] && grep -q '^new comment: conversation 31 ' \"$tmp/out\""

scenario
checks "$PENDING" "$GREEN"
reviews '[]' "[$(review 12 '')]"
wait_for
assert "an approval with no body is no comment to handle" "[ $rc -eq 0 ] && ! grep -q 'new comment' \"$tmp/out\""

scenario
printf '%s\n' 'inline 22' 'review 13' > "$tmp/handled"
checks "$PENDING" "$PENDING" "$GREEN"
inline '[]' "[$(comment 22)]"
reviews '[]' '[]' "[$(review 13 'Handled')]"
wait_for
assert "an id in the handled file is not reported" "[ $rc -eq 0 ] && ! grep -q 'new comment' \"$tmp/out\""

scenario
checks "$GREEN"
reviews "[$(review 14 'A finding')]"
inline "[$(comment 23)]"
conversation "[$(comment 32)]"
wait_for
assert "with no handled file, the first poll reports every comment already there, also when the checks are green" "[ $rc -eq 3 ] && [ \"\$(polls)\" -eq 1 ] && grep -q '^checks green' \"$tmp/out\" && grep -qx 'new comment: review 14 https://x/r14' \"$tmp/out\" && grep -qx 'new comment: inline 23 https://x/c23' \"$tmp/out\" && grep -qx 'new comment: conversation 32 https://x/c32' \"$tmp/out\""
assert "a missing handled file is not created" "[ ! -e \"$tmp/handled\" ]"

scenario
checks "$GREEN"
wait_for
assert "with no handled file and no comment, green checks end the wait green" "[ $rc -eq 0 ] && grep -q '^checks green' \"$tmp/out\" && [ ! -e \"$tmp/handled\" ]"

scenario
printf '%s\n' 'inline 28' > "$tmp/handled"
checks "$GREEN"
inline "[$(comment 28), $(comment 29)]"
wait_for
assert "a reported comment is not written into the handled file" "[ $rc -eq 3 ] && [ \"\$(grep -c '^new comment' \"$tmp/out\")\" -eq 1 ] && grep -q '^new comment: inline 29 ' \"$tmp/out\" && [ \"\$(cat \"$tmp/handled\")\" = 'inline 28' ]"

scenario
checks "$PENDING" "$GREEN"
inline '[]' "[$(comment 24)]"
wait_for
assert "a comment that arrives as the checks end is reported" "[ $rc -eq 3 ] && grep -q '^new comment: inline 24 ' \"$tmp/out\" && grep -q '^checks green' \"$tmp/out\""

scenario
checks "$PENDING" fail fail "$GREEN"
reviews '[]' fail '[]'
wait_for
assert "a failed gh call is retried" "[ $rc -eq 0 ] && grep -q '^checks green' \"$tmp/out\""
assert "gh's hint text never reaches the output" "! grep -q 'HINT' \"$tmp/out\""

scenario
checks "$PENDING" fail fail fail
MAX_ERRORS=3 wait_for
assert "failures in a row past the limit end the wait with their own exit code" "[ $rc -eq 4 ] && grep -q '^gh failed 3 times in a row' \"$tmp/out\" && grep -q 'GraphQL: Something went wrong' \"$tmp/out\" && ! grep -q 'HINT' \"$tmp/out\""

scenario
checks "$PENDING" fail fail "$PENDING" fail fail "$GREEN"
MAX_ERRORS=3 wait_for
assert "a call that works resets the count of failures in a row" "[ $rc -eq 0 ]"

scenario
checks "$GREEN"
PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" STUB="$tmp/stub" bash "$S" 7 "$tmp/no/such/folder/handled" >"$tmp/out" 2>&1; rc=$?
assert "a handled file that cannot be written is a usage error" "[ $rc -eq 2 ] && grep -q 'cannot read or write' \"$tmp/out\""

scenario
checks "$GREEN"
mkdir -p "$tmp/a-folder"
PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" STUB="$tmp/stub" bash "$S" 7 "$tmp/a-folder" >"$tmp/out" 2>&1; rc=$?
assert "a handled path that is a folder is a usage error" "[ $rc -eq 2 ] && grep -q 'cannot read or write' \"$tmp/out\""

scenario
checks "$GREEN" "$GREEN" '[{"name":"go-tests","bucket":"pass"},{"name":"ci-sharded","bucket":"pass"},{"name":"pr-title","bucket":"pass"}]'
REQUIRED_CHECKS='ci-sharded pr-title' wait_for
assert "green checks wait until every required check is reported" "[ $rc -eq 0 ] && [ \"\$(polls)\" -eq 3 ] && grep -qx 'waiting: ci-sharded pr-title not reported yet' \"$tmp/out\" && [ \"\$(grep -c '^checks green' \"$tmp/out\")\" -eq 1 ]"

scenario
checks '[{"name":"CodeQL","bucket":"pass"}]'
mergeable UNKNOWN CONFLICTING
REQUIRED_CHECKS=ci-sharded wait_for
assert "a pull request that conflicts with its base ends the wait with its own exit code" "[ $rc -eq 5 ] && grep -qx 'conflict: the pull request conflicts with its base branch, so its workflows cannot start; merge the base branch and push' \"$tmp/out\""

scenario
checks '[{"name":"CodeQL","bucket":"pass"}]'
inline "[$(comment 25)]"
mergeable CONFLICTING
REQUIRED_CHECKS=ci-sharded wait_for
assert "with no handled file, a comment already there is reported before a conflict on the first poll" "[ $rc -eq 3 ] && grep -q '^new comment: inline 25 ' \"$tmp/out\""

scenario
printf '%s\n' 'inline 26' > "$tmp/handled"
checks '[{"name":"CodeQL","bucket":"pass"}]'
inline "[$(comment 26), $(comment 27)]"
mergeable CONFLICTING
REQUIRED_CHECKS=ci-sharded wait_for
assert "a comment that arrives while the pull request conflicts is reported before the conflict" "[ $rc -eq 3 ] && grep -q '^new comment: inline 27 ' \"$tmp/out\""

scenario
checks '[{"name":"CodeQL","bucket":"pass"}]'
REQUIRED_CHECKS='' wait_for
assert "an empty REQUIRED_CHECKS requires no check" "[ $rc -eq 0 ] && grep -q '^checks green' \"$tmp/out\""

scenario
checks '[{"name":"CodeQL","bucket":"pass"}]'
mergeable UNKNOWN UNKNOWN MERGEABLE
REQUIRED_CHECKS='' wait_for
assert "green checks wait until GitHub reports the pull request mergeable" "[ $rc -eq 0 ] && [ \"\$(polls)\" -eq 3 ] && grep -qx 'waiting: GitHub has not reported whether the pull request merges' \"$tmp/out\""

scenario
checks "$PENDING" "$GREEN" '[{"name":"go-tests","bucket":"pass"},{"name":"ci-sharded","bucket":"pass"}]'
REQUIRED_CHECKS='unset' wait_for
assert "with REQUIRED_CHECKS unset, ci-sharded is required" "[ $rc -eq 0 ] && [ \"\$(polls)\" -eq 3 ] && grep -qx 'waiting: 1 checks pending, ci-sharded not reported yet' \"$tmp/out\" && grep -qx 'waiting: ci-sharded not reported yet' \"$tmp/out\""

scenario
checks "$PENDING" "$GREEN"
mergeable UNKNOWN MERGEABLE
wait_for
assert "a mergeability GitHub has not worked out yet is no conflict" "[ $rc -eq 0 ] && grep -q '^checks green' \"$tmp/out\""

scenario
checks "$PENDING"
state OPEN MERGED
wait_for
assert "a pull request merged while the wait runs ends it with its own exit code" "[ $rc -eq 6 ] && grep -qx 'closed: the pull request is MERGED, so its checks no longer decide anything' \"$tmp/out\""

scenario
checks "$GREEN"
state CLOSED
wait_for
assert "a closed pull request ends the wait, naming its state" "[ $rc -eq 6 ] && grep -qx 'closed: the pull request is CLOSED, so its checks no longer decide anything' \"$tmp/out\""

scenario
checks "$PENDING" "$GREEN"
mergeable fail MERGEABLE
wait_for
assert "a failed mergeability call is retried" "[ $rc -eq 0 ] && grep -q '^checks green' \"$tmp/out\""

if [ "$(id -u)" -ne 0 ]; then
  scenario
  checks "$GREEN"
  : > "$tmp/unreadable"; chmod 000 "$tmp/unreadable"
  PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" STUB="$tmp/stub" bash "$S" 7 "$tmp/unreadable" >"$tmp/out" 2>&1; rc=$?
  chmod 600 "$tmp/unreadable"
  assert "a handled file that cannot be read is a usage error" "[ $rc -eq 2 ] && grep -q 'cannot read or write' \"$tmp/out\""
fi

: > "$tmp/log"
bash "$S" >"$tmp/out" 2>&1; rc=$?
assert "a call without its arguments is a usage error" "[ $rc -eq 2 ] && grep -q '^usage:' \"$tmp/out\""

exit "$fail"
