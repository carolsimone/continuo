#!/usr/bin/env bash
# Test for ci-failed-tests.sh. A stub gh answers the logs API with the file
# $STUB_LOG_FILE (a log with timestamps and colour codes, as GitHub returns
# it) and the jobs API with the file $STUB_JOB_FILE (a job's JSON, through the
# real jq and the script's own --jq filter), fails either when its file is
# "fail", answers the jobs API "Not Found" for any job but $STUB_JOB_PATH when
# that is set, refuses every other call, and records each call, so no network
# is touched.
# shellcheck disable=SC2016  # each assertion is single-quoted on purpose: assert evaluates it
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; S="${HERE}/ci-failed-tests.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/ci-failed-tests_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }
command -v jq >/dev/null || { echo "ci-failed-tests_test: jq is required" >&2; exit 1; }

mkdir -p "$tmp/bin"
cat > "$tmp/bin/gh" <<'STUB'
#!/usr/bin/env bash
printf '%s\n' "gh $*" >> "$STUB_CALLS"
case "$*" in
  */logs)
    if [ "$(cat "$STUB_LOG_FILE")" = "fail" ]; then echo "HTTP 404: Not Found" >&2; exit 1; fi
    cat "$STUB_LOG_FILE" ;;
  *"/actions/jobs/"*" --jq "*)
    if [ -n "${STUB_JOB_PATH:-}" ] && [[ "$*" != *"$STUB_JOB_PATH"* ]]; then echo "HTTP 404: Not Found" >&2; exit 1; fi
    if [ "$(cat "$STUB_JOB_FILE")" = "fail" ]; then echo "HTTP 403: Resource not accessible by integration" >&2; exit 1; fi
    [ -z "${STUB_JOB_WARNING:-}" ] || echo "warning: a message gh writes beside a good answer" >&2
    filter=.; prev=
    for arg in "$@"; do [ "$prev" = --jq ] && filter="$arg"; prev="$arg"; done
    jq -r "$filter" "$STUB_JOB_FILE" ;;
  *) echo "unexpected gh $*" >&2; exit 2 ;;
esac
STUB
chmod +x "$tmp/bin/gh"
export PATH="$tmp/bin:$PATH" STUB_CALLS="$tmp/calls" STUB_LOG_FILE="$tmp/log" STUB_JOB_FILE="$tmp/job"
cat > "$tmp/job" <<'JOB'
{"id": 1, "conclusion": "failure", "steps": [
  {"name": "Set up job", "number": 1, "conclusion": "success"},
  {"name": "Set up infrastructure", "number": 4, "conclusion": "failure"},
  {"name": "Run e2e", "number": 5, "conclusion": "skipped"},
  {"name": "Post Run actions/checkout", "number": 9, "conclusion": "failure"}
]}
JOB
run(){ : > "$tmp/calls"; bash "$S" "$@" > "$tmp/out" 2>&1; echo $? > "$tmp/status"; }

esc=$'\x1b'
{
  printf '2026-12-09T13:36:10.1Z ##[group]Run make e2e\n'
  printf '2026-12-09T13:36:16.5Z %s[36m=== RUN   TestE2E_Named%s[0m\n' "$esc" "$esc"
  printf '2026-12-09T13:36:16.5Z         \tError Trace:\t/app/tests/e2e/job_pod_security_test.go:274\n'
  printf '2026-12-09T13:36:16.5Z         \tError:      \t"ContainerStatusUnknown" does not contain "by name"\n'
  printf '2026-12-09T13:36:16.5Z         \tTest:       \tTestE2E_Named\n'
  printf '2026-12-09T13:36:16.6Z         \tError Trace:\t/app/tests/e2e/a_test.go:10\n'
  printf '2026-12-09T13:36:16.6Z         \t            \t/app/tests/e2e/b_test.go:20\n'
  printf '2026-12-09T13:36:16.6Z         \tError:      \tNot equal: \n'
  printf '2026-12-09T13:36:16.6Z         \t            \t--- Expected\n'
  printf '2026-12-09T13:36:16.6Z         \t            \t-  "worker"\n'
  printf '2026-12-09T13:36:16.6Z         \t            \t+  ""\n'
  printf '2026-12-09T13:36:16.6Z time=13:36:16 level=INFO msg="Created K8s job"\n'
  printf '2026-12-09T13:36:21.7Z %s[31m--- FAIL: TestE2E_Named (23.49s)%s[0m\n' "$esc" "$esc"
  printf '2026-12-09T13:36:22.0Z FAIL\tgithub.com/carolsimone/continuo/tests/e2e\t900.1s\n'
  printf '2026-12-09T13:36:22.1Z ok  \tgithub.com/carolsimone/continuo/pkg\t1.0s\n'
} > "$tmp/log"

run 148332177418
assert "a job id: exits 0" '[ "$(cat "$tmp/status")" = 0 ]'
assert "reads the job's log through the logs API, asking for escape sequences" \
  'grep -q "api --allow-escape-sequences repos/{owner}/{repo}/actions/jobs/148332177418/logs" "$tmp/calls"'
assert "a log with a Go test failure: prints no failed step" '! grep -q -e "^Failed step" -e "^No step" "$tmp/out"'
assert "prints the failed test, its error block and the failed package" \
  'grep -q "^--- FAIL: TestE2E_Named (23.49s)$" "$tmp/out" && grep -q "Error Trace:" "$tmp/out" && grep -q "Test:" "$tmp/out" && grep -q "^FAIL" "$tmp/out"'
assert "strips the timestamps and the colour codes" '! grep -q "2026-12-09T" "$tmp/out" && ! grep -q "$esc" "$tmp/out"'
assert "leaves out what is no failure" '! grep -q -e "=== RUN" -e "^ok " -e "##\[group\]" "$tmp/out"'

assert "keeps a multiline assertion whole: its trace frames and the diff" \
  'grep -q "b_test.go:20" "$tmp/out" && grep -q -- "--- Expected" "$tmp/out" && grep -q "+  \"\"" "$tmp/out"'
assert "ends an assertion block at the first line that is not part of it" '! grep -q "Created K8s job" "$tmp/out"'

run "https://github.com/carolsimone/continuo/actions/runs/48311026840/job/148332177418?pr=1113"
assert "a job URL: reads its job id" 'grep -q "actions/jobs/148332177418/logs" "$tmp/calls" && [ "$(cat "$tmp/status")" = 0 ]'
run "https://github.example.com/acme/other/actions/runs/7/job/42"
assert "a job URL of another repository and host: reads the job there" \
  'grep -q -- "--hostname github.example.com repos/acme/other/actions/jobs/42/logs" "$tmp/calls"'

printf '2026-12-09T13:36:22.1Z ok  \tgithub.com/carolsimone/continuo/pkg\t1.0s\n##[error]Process completed with exit code 2.\n' > "$tmp/log"
run 1
assert "a log with no Go test failure: exits 1 and says so" '[ "$(cat "$tmp/status")" = 1 ] && grep -q "holds no Go test failure" "$tmp/out"'

printf '2026-12-09T13:36:22.1Z Error: failed to solve: process "/bin/sh -c go build" did not complete\n2026-12-09T13:36:22.2Z Test: lint\n' > "$tmp/log"
run 1
assert "a build error that names Error: but no Go test failure: exits 1" '[ "$(cat "$tmp/status")" = 1 ] && grep -q "holds no Go test failure" "$tmp/out"'

{
  printf '2026-12-09T13:30:00.1Z ##[group]Run bash scripts/e2e-setup.sh\n'
  printf '2026-12-09T13:30:05.2Z Pulling ghcr.io/carolsimone/continuo-ci-images:dbt-compile-and-load-run-1\n'
  printf '2026-12-09T13:30:09.3Z %s[31mfailed to copy: httpReadSeeker: failed open: unexpected status code%s[0m\n' "$esc" "$esc"
  printf '2026-12-09T13:30:09.4Z ##[error]stack_pull_images: could not pull these images\n'
} > "$tmp/log"
STUB_JOB_PATH="api repos/{owner}/{repo}/actions/jobs/148332177418 --jq" run 148332177418
assert "a failure in a step that runs no Go test: exits 1 and says the failed step and the lines up to its error follow" \
  '[ "$(cat "$tmp/status")" = 1 ] && grep -q "holds no Go test failure; its failed step and the lines up to its first error follow" "$tmp/out"'
assert "names the failed step, from the job's steps in the jobs API" 'grep -q "^Failed step: Set up infrastructure$" "$tmp/out"'
assert "prints the first ##[error] line and the lines before it, timestamps and colour codes stripped" \
  'grep -q "^##\[error\]stack_pull_images: could not pull these images$" "$tmp/out" && grep -q "^failed to copy: httpReadSeeker: failed open: unexpected status code$" "$tmp/out" && grep -q "^Pulling ghcr.io" "$tmp/out" && ! grep -q "2026-12-09T" "$tmp/out" && ! grep -q "$esc" "$tmp/out"'
STUB_JOB_PATH="api --hostname github.example.com repos/acme/other/actions/jobs/42 --jq" run "https://github.example.com/acme/other/actions/runs/7/job/42"
assert "a job URL of another repository and host: reads the job's steps there" 'grep -q "^Failed step: Set up infrastructure$" "$tmp/out"'
STUB_JOB_WARNING=1 run 1
assert "a message gh writes beside the job's steps stays out of the step's name" \
  'grep -q "^Failed step: Set up infrastructure$" "$tmp/out"'

{
  printf '2026-12-09T16:55:00.1Z ##[group]Run docker buildx imagetools create\n'
  printf '2026-12-09T16:55:01.1Z the latest image predates multi-arch\n'
  printf '2026-12-09T16:55:01.2Z ##[error]Process completed with exit code 1.\n'
  printf '2026-12-09T16:55:48.1Z ##[group]Run docker buildx build\n'
  printf '2026-12-09T16:55:50.1Z ERROR: failed to solve: go build did not complete\n'
  printf '2026-12-09T16:55:50.2Z ##[error]Process completed with exit code 2.\n'
  printf '2026-12-09T16:55:51.0Z Post job cleanup.\n'
} > "$tmp/log"
cp "$tmp/job" "$tmp/job.ok"
cat > "$tmp/job" <<'JOB'
{"steps": [
  {"name": "Reuse latest image when its source is unchanged", "conclusion": "success", "started_at": "2026-12-09T16:55:00Z"},
  {"name": "Build and push", "conclusion": "failure", "started_at": "2026-12-09T16:55:48Z"}
]}
JOB
run 1
assert "an ##[error] of a step allowed to fail before the failed step: the lines end at the failed step's first error" \
  '[ "$(tail -n 1 "$tmp/out")" = "##[error]Process completed with exit code 2." ] && grep -q "^ERROR: failed to solve" "$tmp/out" && grep -q "^Failed step: Build and push$" "$tmp/out"'
mv "$tmp/job.ok" "$tmp/job"

{
  for i in $(seq 1 40); do printf '2026-12-09T13:30:00.1Z line %s\n' "$i"; done
  printf '2026-12-09T13:30:01.0Z ##[error]the first error\n'
  printf '2026-12-09T13:30:01.1Z after the first error\n'
  printf '2026-12-09T13:30:01.2Z ##[error]Process completed with exit code 1.\n'
} > "$tmp/log"
run 1
assert "prints the last 30 lines before the first ##[error] line, and that line" \
  '[ "$(grep -c "^line " "$tmp/out")" -eq 30 ] && grep -q "^line 11$" "$tmp/out" && grep -q "^line 40$" "$tmp/out" && grep -q "^##\[error\]the first error$" "$tmp/out"'
assert "prints nothing after the first ##[error] line" \
  '! grep -q -e "after the first error" -e "Process completed" "$tmp/out"'

{
  printf '2026-12-09T13:30:00.1Z ##[error]the first error\n'
  for i in $(seq 1 3000); do printf '2026-12-09T13:30:00.2Z post step output line %s, long enough to fill a pipe\n' "$i"; done
} > "$tmp/log"
run 1
assert "a long log after the first ##[error] line: still says it printed the lines up to that error" \
  '[ "$(cat "$tmp/status")" = 1 ] && grep -q "the lines up to its first error follow" "$tmp/out" && [ "$(tail -n 1 "$tmp/out")" = "##[error]the first error" ]'

for i in $(seq 1 35); do printf '2026-12-09T13:30:00.1Z tail %s\n' "$i"; done > "$tmp/log"
run 1
assert "a log with no ##[error] line: names the failed step, prints the log's last 30 lines and exits 1" \
  '[ "$(cat "$tmp/status")" = 1 ] && grep -q "it holds no ##\[error\] line either; its failed step and last 30 lines follow" "$tmp/out" && grep -q "^Failed step: Set up infrastructure$" "$tmp/out" && grep -q "^tail 6$" "$tmp/out" && grep -q "^tail 35$" "$tmp/out" && ! grep -q "^tail 5$" "$tmp/out"'

printf '2026-12-09T13:30:00.1Z pulling\n2026-12-09T13:30:01.0Z ##[error]could not pull\n' > "$tmp/log"
cp "$tmp/job" "$tmp/job.ok"; echo fail > "$tmp/job"
run 1
assert "the job's steps cannot be read: says the step is unknown with gh's answer, still prints the error and exits 1" \
  '[ "$(cat "$tmp/status")" = 1 ] && grep -q "^Failed step unknown: cannot read job 1: HTTP 403" "$tmp/out" && grep -q "^##\[error\]could not pull$" "$tmp/out"'
echo '{"steps": [{"name": "Run e2e", "conclusion": "cancelled"}]}' > "$tmp/job"
run 1
assert "no step reports a failure: says so, still prints the error and exits 1" \
  '[ "$(cat "$tmp/status")" = 1 ] && grep -q "^No step of the job reports a failure$" "$tmp/out" && grep -q "^##\[error\]could not pull$" "$tmp/out"'
mv "$tmp/job.ok" "$tmp/job"

echo fail > "$tmp/log"
run 1
assert "a log that cannot be read: exits 2 with gh's answer" '[ "$(cat "$tmp/status")" = 2 ] && grep -q "HTTP 404" "$tmp/out"'

run
assert "no argument: exits 2 with the usage" '[ "$(cat "$tmp/status")" = 2 ] && grep -q "usage:" "$tmp/out" && [ ! -s "$tmp/calls" ]'
run "https://github.com/carolsimone/continuo/actions/runs/48311026840"
assert "a URL that names no job: exits 2" '[ "$(cat "$tmp/status")" = 2 ] && grep -q "names no job id" "$tmp/out" && [ ! -s "$tmp/calls" ]'

exit "$fail"
