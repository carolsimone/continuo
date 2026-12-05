#!/usr/bin/env bash
# Runs scripts/ci-sharded-gate.sh, the pass rule of ci-sharded's final job,
# against the `needs` context of runs it must pass and fail:
#   * every job succeeded: it passes;
#   * any job failed, was cancelled or was skipped on a pull request that
#     changes code: it fails;
#   * on a docs-only pull request (the changes job succeeded and says so) it
#     passes when changes and checks succeeded and every other job was skipped,
#     and fails when changes or checks did not succeed, or another job failed
#     or was cancelled;
#   * a docs-only flag from a changes job that did not succeed, a needs
#     context that is empty or not JSON, a job entry it cannot read, and a
#     needs context without changes or checks: it fails and says why.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; G="${HERE}/ci-sharded-gate.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/ci-sharded-gate_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0

# needs <docs-only> <changes> <checks> <plan> <go-tests> <tc-image> <trino> <e2e>:
# a needs context with each job's result, and the changes job's output.
needs(){
  jq -n --arg d "$1" --arg c "$2" --arg k "$3" --arg p "$4" --arg g "$5" --arg t "$6" --arg s "$7" --arg e "$8" '{
    changes: {result: $c, outputs: (if $d == "" then {} else {"docs-only": $d} end)},
    checks: {result: $k, outputs: {}},
    plan: {result: $p, outputs: {}},
    "go-tests": {result: $g, outputs: {}},
    "topology-controller-image": {result: $t, outputs: {}},
    "trino-seed-load": {result: $s, outputs: {}},
    e2e: {result: $e, outputs: {}}
  }'
}
# expect <pass|fail> <name> <needs json>
expect(){
  local rc
  NEEDS="$3" bash "$G" > "$tmp/out" 2>&1; rc=$?
  if { [ "$1" = pass ] && [ "$rc" -eq 0 ]; } || { [ "$1" = fail ] && [ "$rc" -eq 1 ]; }; then
    echo "ok - $1s: $2"
  else
    echo "NOT OK - $1s: $2 (exit $rc)"; sed 's/^/    /' "$tmp/out"; fail=1
  fi
}

S=success; F=failure; K=skipped; X=cancelled

expect pass 'every job succeeded on a code pull request' "$(needs false $S $S $S $S $S $S $S)"
expect pass 'every job succeeded on a push, whose changes job sets no flag' "$(needs '' $S $S $S $S $S $S $S)"
expect fail 'e2e failed' "$(needs false $S $S $S $S $S $S $F)"
expect fail 'go-tests was cancelled' "$(needs false $S $S $S $X $S $S $S)"
expect fail 'plan was skipped on a code pull request' "$(needs false $S $S $K $K $S $S $K)"
expect fail 'checks failed on a code pull request' "$(needs false $S $F $S $S $S $S $S)"
expect fail 'changes failed and the rest was skipped' "$(needs '' $F $S $K $K $K $K $K)"

expect pass 'docs-only: changes and checks succeeded, the rest skipped' "$(needs true $S $S $K $K $K $K $K)"
expect pass 'docs-only: a job that ran anyway succeeded' "$(needs true $S $S $K $K $S $K $K)"
expect fail 'docs-only: checks failed' "$(needs true $S $F $K $K $K $K $K)"
expect fail 'docs-only: checks was skipped' "$(needs true $S $K $K $K $K $K $K)"
expect fail 'docs-only: checks was cancelled' "$(needs true $S $X $K $K $K $K $K)"
expect fail 'docs-only: a job that ran anyway failed' "$(needs true $S $S $K $K $F $K $K)"
expect fail 'docs-only: e2e was cancelled' "$(needs true $S $S $K $K $K $K $X)"
expect fail 'docs-only flag from a changes job that failed' "$(needs true $F $S $K $K $K $K $K)"

# expect_error <name> <needs json> <message>: it fails and prints the message.
expect_error(){
  local rc
  NEEDS="$2" bash "$G" > "$tmp/out" 2>&1; rc=$?
  if [ "$rc" -eq 1 ] && grep -qF "$3" "$tmp/out"; then
    echo "ok - fails and says why: $1"
  else
    echo "NOT OK - fails and says why: $1 (exit $rc, want '$3')"; sed 's/^/    /' "$tmp/out"; fail=1
  fi
}

expect_error 'an empty needs context' '{}' '::error::NEEDS holds no jobs'
expect_error 'no needs context at all' '' '::error::NEEDS holds no jobs'
expect_error 'a needs context that is not JSON' 'not json' '::error::NEEDS holds no jobs'
expect_error 'a job whose entry is not an object' '{"changes":{"result":"success","outputs":{}},"checks":"success"}' \
  "::error::could not read the jobs' results from NEEDS"
expect_error 'a changes job whose outputs are not an object' '{"changes":{"result":"success","outputs":"x"},"checks":{"result":"success"}}' \
  "::error::could not read the jobs' results from NEEDS"
expect_error 'docs-only, and checks is missing from the needs context' \
  "$(needs true $S $S $K $K $K $K $K | jq 'del(.checks)')" '::error::these jobs did not pass: checks'
expect_error 'a code pull request, and checks is missing from the needs context' \
  "$(needs false $S $S $S $S $S $S $S | jq 'del(.checks)')" '::error::these jobs did not pass: checks'

NEEDS="$(needs true $S $S $K $K $K $K $K)" bash "$G" > "$tmp/out" 2>&1
if grep -qx 'e2e=skipped' "$tmp/out" && grep -q 'docs-only' "$tmp/out"; then
  echo "ok - prints each job's result and says the pull request is docs-only"
else
  echo "NOT OK - prints each job's result and says the pull request is docs-only"; sed 's/^/    /' "$tmp/out"; fail=1
fi
NEEDS="$(needs false $S $S $S $S $S $S $F)" bash "$G" > "$tmp/out" 2>&1
if grep -q '::error::.*e2e' "$tmp/out"; then
  echo "ok - a failure names the job that did not pass"
else
  echo "NOT OK - a failure names the job that did not pass"; sed 's/^/    /' "$tmp/out"; fail=1
fi

exit "$fail"
