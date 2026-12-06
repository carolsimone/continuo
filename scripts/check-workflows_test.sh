#!/usr/bin/env bash
# Test for check-workflows.sh: a workflow actionlint finds wrong fails the
# check, naming the file and the line, a correct one passes, and so do this
# repository's workflows. The fixtures sit in a throwaway folder; the check
# runs the pinned actionlint, as make guards does.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; S="${HERE}/check-workflows.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/check-workflows_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }

mkdir -p "$tmp/.github/workflows"
cat > "$tmp/.github/workflows/good.yml" <<'YAML'
name: good
on: push
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - run: echo "hello"
YAML
# needs names a job that does not exist; actionlint reports it at the job, line 4.
cat > "$tmp/.github/workflows/bad.yml" <<'YAML'
name: bad
on: push
jobs:
  build:
    runs-on: ubuntu-latest
    needs: missing
    steps:
      - run: echo "hello"
YAML

bash "$S" "$tmp/.github/workflows/good.yml" >"$tmp/out" 2>&1; rc=$?
assert "a correct workflow passes" "[ $rc -eq 0 ]"

bash "$S" "$tmp/.github/workflows/bad.yml" >"$tmp/out" 2>&1; rc=$?
assert "a wrong workflow fails, naming the file and line" "[ $rc -ne 0 ] && grep -q 'bad.yml:4:.*job-needs' '$tmp/out'"

(cd "${HERE}/.." && bash "$S") >"$tmp/out" 2>&1; rc=$?
assert "this repository's workflows pass" "[ $rc -eq 0 ]"

exit "$fail"
