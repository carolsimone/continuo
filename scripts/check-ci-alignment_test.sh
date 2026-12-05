#!/usr/bin/env bash
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; G="${HERE}/check-ci-alignment.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/check-ci-alignment_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; fi; }
printf 'steps:\n  - run: make guards\n  - run: make stack-up\n' > "$tmp/clean.yml"
bash "$G" "$tmp/clean.yml"; assert "clean passes" "[ $? -eq 0 ]"
printf 'steps:\n  - run: make guards\n  - run: docker exec run-controller go build -o bin/run-controller .\n' > "$tmp/d1.yml"
bash "$G" "$tmp/d1.yml" 2>/dev/null; assert "inline go build fails" "[ $? -ne 0 ]"
printf 'steps:\n  - run: make guards\n  - run: |\n      for i in $(seq 1 30); do :; done\n' > "$tmp/d2.yml"
bash "$G" "$tmp/d2.yml" 2>/dev/null; assert "inline wait loop fails" "[ $? -ne 0 ]"
printf 'steps:\n  - run: make stack-up\n' > "$tmp/d3.yml"
bash "$G" "$tmp/d3.yml" 2>/dev/null; assert "missing make guards step fails" "[ $? -ne 0 ]"
printf 'steps:\n  - run: make guards\n  - run: bash scripts/check-release-tag-trigger.sh\n' > "$tmp/d4.yml"
bash "$G" "$tmp/d4.yml" 2>/dev/null; assert "inline guard script fails" "[ $? -ne 0 ]"
printf 'steps:\n  - run: make guards\n  - run: diff a/run.proto b/run.proto\n' > "$tmp/d5.yml"
bash "$G" "$tmp/d5.yml" 2>/dev/null; assert "inline proto diff fails" "[ $? -ne 0 ]"
if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
