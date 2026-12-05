#!/usr/bin/env bash
# Runs scripts/run-with-deadline.sh: it passes the command's exit status on,
# returns as soon as the command ends, and at the deadline kills every process
# the command started, a background child that outlives it included.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; S="${HERE}/run-with-deadline.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/run-with-deadline_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out" 2>/dev/null; fi; }
alive(){ kill -0 "$1" 2>/dev/null; }

bash "$S" 30 "a passing command" -- true >"$tmp/out" 2>&1; rc=$?
assert "a command that passes exits 0" "[ $rc -eq 0 ]"

bash "$S" 30 "a failing command" -- bash -c 'exit 3' >"$tmp/out" 2>&1; rc=$?
assert "a command's exit status is passed on" "[ $rc -eq 3 ]"

start=$SECONDS
bash "$S" 30 "a quick command" -- true >"$tmp/out" 2>&1
assert "the script returns when the command ends, not at the deadline" "[ $((SECONDS - start)) -lt 10 ]"

bash "$S" 30 "a command with arguments" -- bash -c 'printf "%s|" "$@"' _ "a b" c >"$tmp/out" 2>&1
assert "the command's arguments reach it unchanged" "[ \"\$(cat '$tmp/out')\" = 'a b|c|' ]"

# The command starts a background child that would outlive it, the shape of
# setup.sh's `kind create cluster &`, and records both process ids.
start=$SECONDS
bash "$S" 2 "a hung command" -- bash -c "sleep 60 & echo \$! > '$tmp/child'; echo \$\$ > '$tmp/parent'; sleep 60" >"$tmp/out" 2>&1; rc=$?
elapsed=$((SECONDS - start))
assert "a command past its deadline exits 124" "[ $rc -eq 124 ]"
assert "the deadline ends the script within seconds" "[ $elapsed -lt 15 ]"
assert "the deadline names the label in an error annotation" "grep -q '::error::a hung command exceeded 2s' '$tmp/out'"
sleep 1
assert "the deadline kills the command" "! alive \"\$(cat '$tmp/parent')\""
assert "the deadline kills the command's background child" "! alive \"\$(cat '$tmp/child')\""

bash "$S" 30 "a label" true >"$tmp/out" 2>&1; rc=$?
assert "a call without -- is refused" "[ $rc -eq 2 ]"
bash "$S" 1m "a label" -- true >"$tmp/out" 2>&1; rc=$?
assert "a deadline that is not whole seconds is refused" "[ $rc -eq 2 ]"

if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
