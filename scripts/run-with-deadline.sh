#!/usr/bin/env bash
# Runs a command with a deadline that stops every process the command started.
#
# A plain `timeout` stops only the command itself. A command that starts a
# background child, as scripts/setup.sh starts `kind create cluster &`, leaves
# that child running after `timeout` fires; the child keeps the step's output
# open, so the CI step never ends. This script runs the command in a process
# group of its own and, at the deadline, kills the whole group.
#
# Exits with the command's status. At the deadline it prints an error (a
# GitHub Actions annotation) naming the label and exits 124.
#
# Usage: scripts/run-with-deadline.sh <seconds> <label> -- <command> [args...]
set -uo pipefail

usage(){ echo "usage: $0 <seconds> <label> -- <command> [args...]" >&2; exit 2; }
[ "$#" -ge 4 ] || usage
deadline=$1 label=$2
shift 2
[ "$1" = "--" ] || usage
shift
case "$deadline" in ''|*[!0-9]*) echo "$0: the deadline must be a whole number of seconds, got '${deadline}'" >&2; exit 2 ;; esac

marker="$(mktemp "${TMPDIR:-/tmp}/run-with-deadline.XXXXXX")"
trap 'rm -f "$marker"' EXIT

# Monitor mode puts each background job in a process group of its own, whose
# id is the job's process id, so `kill -- -<pid>` reaches every process the
# job started.
set -m
"$@" &
cmd_pid=$!
(
  sleep "$deadline"
  echo timeout > "$marker"
  echo "::error::${label} exceeded ${deadline}s; killing its process group" >&2
  kill -KILL -- "-${cmd_pid}" 2>/dev/null
) &
watchdog_pid=$!
set +m

wait "$cmd_pid"
rc=$?
kill -KILL -- "-${watchdog_pid}" 2>/dev/null
wait "$watchdog_pid" 2>/dev/null

if [ -s "$marker" ]; then
  exit 124
fi
exit "$rc"
