#!/usr/bin/env bash
# Test for ci-failed-tests.sh. A stub gh answers the logs API with the file
# $STUB_LOG_FILE (a log with timestamps and colour codes, as GitHub returns
# it), or fails when the file is "fail", and records each call, so no network
# is touched.
# shellcheck disable=SC2016  # each assertion is single-quoted on purpose: assert evaluates it
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; S="${HERE}/ci-failed-tests.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/ci-failed-tests_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }

mkdir -p "$tmp/bin"
cat > "$tmp/bin/gh" <<'STUB'
#!/usr/bin/env bash
printf '%s\n' "gh $*" >> "$STUB_CALLS"
if [ "$(cat "$STUB_LOG_FILE")" = "fail" ]; then echo "HTTP 404: Not Found" >&2; exit 1; fi
cat "$STUB_LOG_FILE"
STUB
chmod +x "$tmp/bin/gh"
export PATH="$tmp/bin:$PATH" STUB_CALLS="$tmp/calls" STUB_LOG_FILE="$tmp/log"
run(){ : > "$tmp/calls"; bash "$S" "$@" > "$tmp/out" 2>&1; echo $? > "$tmp/status"; }

esc=$'\x1b'
{
  printf '2026-12-09T13:36:10.1Z ##[group]Run make e2e\n'
  printf '2026-12-09T13:36:16.5Z %s[36m=== RUN   TestE2E_Named%s[0m\n' "$esc" "$esc"
  printf '2026-12-09T13:36:16.5Z         \tError Trace:\t/app/tests/e2e/job_pod_security_test.go:274\n'
  printf '2026-12-09T13:36:16.5Z         \tError:      \t"ContainerStatusUnknown" does not contain "by name"\n'
  printf '2026-12-09T13:36:16.5Z         \tTest:       \tTestE2E_Named\n'
  printf '2026-12-09T13:36:21.7Z %s[31m--- FAIL: TestE2E_Named (23.49s)%s[0m\n' "$esc" "$esc"
  printf '2026-12-09T13:36:22.0Z FAIL\tgithub.com/carolsimone/continuo/tests/e2e\t900.1s\n'
  printf '2026-12-09T13:36:22.1Z ok  \tgithub.com/carolsimone/continuo/pkg\t1.0s\n'
} > "$tmp/log"

run 148332177418
assert "a job id: exits 0" '[ "$(cat "$tmp/status")" = 0 ]'
assert "reads the job's log through the logs API, asking for escape sequences" \
  'grep -q "api --allow-escape-sequences repos/{owner}/{repo}/actions/jobs/148332177418/logs" "$tmp/calls"'
assert "prints the failed test, its error block and the failed package" \
  'grep -q "^--- FAIL: TestE2E_Named (23.49s)$" "$tmp/out" && grep -q "Error Trace:" "$tmp/out" && grep -q "Test:" "$tmp/out" && grep -q "^FAIL" "$tmp/out"'
assert "strips the timestamps and the colour codes" '! grep -q "2026-12-09T" "$tmp/out" && ! grep -q "$esc" "$tmp/out"'
assert "leaves out what is no failure" '! grep -q -e "=== RUN" -e "^ok " -e "##\[group\]" "$tmp/out"'

run "https://github.com/carolsimone/continuo/actions/runs/48311026840/job/148332177418?pr=1113"
assert "a job URL: reads its job id" 'grep -q "actions/jobs/148332177418/logs" "$tmp/calls" && [ "$(cat "$tmp/status")" = 0 ]'

printf '2026-12-09T13:36:22.1Z ok  \tgithub.com/carolsimone/continuo/pkg\t1.0s\n##[error]Process completed with exit code 2.\n' > "$tmp/log"
run 1
assert "a log with no Go test failure: exits 1 and says so" '[ "$(cat "$tmp/status")" = 1 ] && grep -q "holds no Go test failure" "$tmp/out"'

echo fail > "$tmp/log"
run 1
assert "a log that cannot be read: exits 2 with gh's answer" '[ "$(cat "$tmp/status")" = 2 ] && grep -q "HTTP 404" "$tmp/out"'

run
assert "no argument: exits 2 with the usage" '[ "$(cat "$tmp/status")" = 2 ] && grep -q "usage:" "$tmp/out" && [ ! -s "$tmp/calls" ]'
run "https://github.com/carolsimone/continuo/actions/runs/48311026840"
assert "a URL that names no job: exits 2" '[ "$(cat "$tmp/status")" = 2 ] && grep -q "names no job id" "$tmp/out" && [ ! -s "$tmp/calls" ]'

exit "$fail"
