#!/usr/bin/env bash
# Test for ci-failed-tests.sh. A stub gh stands in for the GitHub API, which
# cannot run in a test, and records each call, so no network is touched. It
# answers the logs API with the file $STUB_LOG_FILE (a log with timestamps and
# colour codes, as GitHub returns it) and the jobs API with the file
# $STUB_JOB_FILE (a job's JSON, put through the script's own --jq filter by
# jq, which stands in for gh's built-in gojq); either fails when its file is
# "fail", with an error body and error output as gh writes them. When
# $STUB_JOB_WANTED is set ("<host> <path>", or "<path>" for the current
# repository), the jobs API answers "Not Found" to a call for any other job;
# when $STUB_JOB_WARNING is set, it writes a warning beside a good answer.
# The stub refuses every other call.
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
    if [ "$(cat "$STUB_LOG_FILE")" = "fail" ]; then echo '{"message":"Not Found","status":"404"}'; echo "gh: Not Found (HTTP 404)" >&2; exit 1; fi
    cat "$STUB_LOG_FILE" ;;
  *"/actions/jobs/"*)
    host=; path=; filter=.; prev=
    for arg in "$@"; do
      case "$prev" in --hostname) host="$arg" ;; --jq) filter="$arg" ;; esac
      case "$arg" in */actions/jobs/*) path="$arg" ;; esac
      prev="$arg"
    done
    if [ -n "${STUB_JOB_WANTED:-}" ] && [ "${host:+$host }$path" != "$STUB_JOB_WANTED" ]; then echo "HTTP 404: Not Found" >&2; exit 1; fi
    if [ "$(cat "$STUB_JOB_FILE")" = "fail" ]; then echo '{"message":"Resource not accessible by integration","status":"403"}'; echo "gh: Resource not accessible by integration (HTTP 403)" >&2; exit 1; fi
    [ -z "${STUB_JOB_WARNING:-}" ] || echo "warning: a message gh writes beside a good answer" >&2
    jq -r "$filter" "$STUB_JOB_FILE" ;;
  *) echo "unexpected gh $*" >&2; exit 2 ;;
esac
STUB
chmod +x "$tmp/bin/gh"
export PATH="$tmp/bin:$PATH" STUB_CALLS="$tmp/calls" STUB_LOG_FILE="$tmp/log" STUB_JOB_FILE="$tmp/job"
run(){ : > "$tmp/calls"; bash "$S" "$@" > "$tmp/out" 2>&1; echo $? > "$tmp/status"; }

# The jobs a run reads. The default job's failed step, "Set up infrastructure",
# ran from 13:30:00 to 13:30:10, and a post step failed after it.
cat > "$tmp/job" <<'JOB'
{"id": 1, "conclusion": "failure", "steps": [
  {"name": "Set up job", "number": 1, "conclusion": "success", "started_at": "2026-12-09T13:29:50Z", "completed_at": "2026-12-09T13:29:59Z"},
  {"name": "Set up infrastructure", "number": 4, "conclusion": "failure", "started_at": "2026-12-09T13:30:00Z", "completed_at": "2026-12-09T13:30:10Z"},
  {"name": "Run e2e", "number": 5, "conclusion": "skipped", "started_at": null, "completed_at": null},
  {"name": "Post Run actions/checkout", "number": 9, "conclusion": "failure", "started_at": "2026-12-09T13:30:11Z", "completed_at": "2026-12-09T13:30:12Z"}
]}
JOB
# A step that may fail without failing the job, then the failed step, which
# starts in the second the first one ends.
cat > "$tmp/job.allowed-to-fail" <<'JOB'
{"steps": [
  {"name": "Set up job", "number": 1, "conclusion": "success", "started_at": "2026-12-09T16:54:50Z"},
  {"name": "Reuse latest image when its source is unchanged", "number": 8, "conclusion": "success", "started_at": "2026-12-09T16:55:00Z"},
  {"name": "Build and push image", "number": 9, "conclusion": "failure", "started_at": "2026-12-09T16:55:01Z"}
]}
JOB
# The same, with the step allowed to fail run entirely in the second the
# failed step starts, and a skipped step in that second too, which writes
# nothing to the log.
cat > "$tmp/job.allowed-to-fail-fast" <<'JOB'
{"steps": [
  {"name": "Set up job", "number": 1, "conclusion": "success", "started_at": "2026-12-09T16:54:50Z"},
  {"name": "Reuse latest image when its source is unchanged", "number": 8, "conclusion": "success", "started_at": "2026-12-09T16:55:01Z"},
  {"name": "Pick the build platforms", "number": 9, "conclusion": "skipped", "started_at": "2026-12-09T16:55:01Z"},
  {"name": "Build and push image", "number": 10, "conclusion": "failure", "started_at": "2026-12-09T16:55:01Z"}
]}
JOB
echo '{"steps": [{"name": "Set up infrastructure", "conclusion": "failure", "started_at": "2026-12-09T05:30:00.000-08:00"}]}' > "$tmp/job.offset"
echo '{"steps": [{"name": "Run e2e", "conclusion": "success"}, {"name": "Upload logs", "conclusion": "skipped"}]}' > "$tmp/job.no-failure"
# A step the runner cancelled, as on a shutdown signal or a job timeout.
cat > "$tmp/job.cancelled" <<'JOB'
{"steps": [
  {"name": "Set up job", "number": 1, "conclusion": "success", "started_at": "2026-12-09T13:29:50Z"},
  {"name": "Build and push image", "number": 9, "conclusion": "cancelled", "started_at": "2026-12-09T13:30:00Z"}
]}
JOB
# Every main step succeeded, and a post step failed after another post step
# that started in the same second.
cat > "$tmp/job.post-step" <<'JOB'
{"steps": [
  {"name": "Set up job", "number": 1, "conclusion": "success", "started_at": "2026-12-09T13:29:50Z"},
  {"name": "Run make guards", "number": 2, "conclusion": "success", "started_at": "2026-12-09T13:30:00Z"},
  {"name": "Post Run actions/setup-go@v7", "number": 8, "conclusion": "success", "started_at": "2026-12-09T13:31:00Z"},
  {"name": "Post Run actions/checkout@v7", "number": 9, "conclusion": "failure", "started_at": "2026-12-09T13:31:00Z"}
]}
JOB
# Two steps that run even after a failure start in the second the failed step
# ends, the first after a skipped one; "Complete job" writes no opening line.
cat > "$tmp/job.end-second" <<'JOB'
{"steps": [
  {"name": "Set up job", "number": 1, "conclusion": "success", "started_at": "2026-12-09T13:29:50Z", "completed_at": "2026-12-09T13:29:59Z"},
  {"name": "Set up infrastructure", "number": 10, "conclusion": "failure", "started_at": "2026-12-09T13:30:00Z", "completed_at": "2026-12-09T13:30:10Z"},
  {"name": "Container tests", "number": 13, "conclusion": "skipped", "started_at": "2026-12-09T13:30:10Z", "completed_at": "2026-12-09T13:30:10Z"},
  {"name": "Record test durations", "number": 18, "conclusion": "failure", "started_at": "2026-12-09T13:30:10Z", "completed_at": "2026-12-09T13:30:10Z"},
  {"name": "Run actions/upload-artifact@v6", "number": 19, "conclusion": "success", "started_at": "2026-12-09T13:30:10Z", "completed_at": "2026-12-09T13:30:12Z"},
  {"name": "Complete job", "number": 43, "conclusion": "success", "started_at": "2026-12-09T13:30:12Z", "completed_at": "2026-12-09T13:30:12Z"}
]}
JOB
# A step before the failed one and the failed one both run entirely in one
# second, and a step that runs even after a failure opens in it too.
cat > "$tmp/job.one-second" <<'JOB'
{"steps": [
  {"name": "Set up job", "number": 1, "conclusion": "success", "started_at": "2026-12-09T13:29:50Z", "completed_at": "2026-12-09T13:29:59Z"},
  {"name": "Disk usage (start)", "number": 4, "conclusion": "success", "started_at": "2026-12-09T13:30:00Z", "completed_at": "2026-12-09T13:30:00Z"},
  {"name": "Check the config", "number": 5, "conclusion": "failure", "started_at": "2026-12-09T13:30:00Z", "completed_at": "2026-12-09T13:30:00Z"},
  {"name": "Record test durations", "number": 18, "conclusion": "success", "started_at": "2026-12-09T13:30:00Z", "completed_at": "2026-12-09T13:30:01Z"}
]}
JOB
# "Set up job" failed, with no opening line.
cat > "$tmp/job.setup-failed" <<'JOB'
{"steps": [
  {"name": "Set up job", "number": 1, "conclusion": "failure", "started_at": "2026-12-09T13:30:00Z", "completed_at": "2026-12-09T13:30:05Z"}
]}
JOB
# The failed step starts in the second "Set up job" starts, which writes no
# opening line.
cat > "$tmp/job.first-second" <<'JOB'
{"steps": [
  {"name": "Set up job", "number": 1, "conclusion": "success", "started_at": "2026-12-09T13:30:00Z"},
  {"name": "Run actions/checkout@v7", "number": 2, "conclusion": "failure", "started_at": "2026-12-09T13:30:00Z"},
  {"name": "Run actions/upload-artifact@v6", "number": 3, "conclusion": "failure", "started_at": "2026-12-09T13:30:00Z"}
]}
JOB
echo fail > "$tmp/job.unreadable"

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
TMPDIR="$tmp/no-such-folder" run 148332177418
assert "no temporary file can be made: the Go test failures still print, with exit 0" \
  '[ "$(cat "$tmp/status")" = 0 ] && grep -q "^--- FAIL: TestE2E_Named (23.49s)$" "$tmp/out"'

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

# A failure in a step that runs no Go test.
{
  printf '2026-12-09T13:30:00.1Z ##[group]Run bash scripts/e2e-setup.sh\n'
  printf '2026-12-09T13:30:05.2Z Pulling ghcr.io/carolsimone/continuo-ci-images:dbt-compile-and-load-run-1\n'
  printf '2026-12-09T13:30:09.3Z %s[31mfailed to copy: httpReadSeeker: failed open: unexpected status code%s[0m\n' "$esc" "$esc"
  printf '2026-12-09T13:30:09.4Z ##[error]stack_pull_images: could not pull these images\n'
} > "$tmp/log"
STUB_JOB_WANTED="repos/{owner}/{repo}/actions/jobs/148332177418" run 148332177418
assert "a failure in a step that runs no Go test: exits 1 and says the failed step and the lines before its first error follow" \
  '[ "$(cat "$tmp/status")" = 1 ] && grep -q "holds no Go test failure; its failed step and up to 30 lines before its first error follow" "$tmp/out"'
assert "names the failed step, from the job's steps in the jobs API" 'grep -q "^Failed step: Set up infrastructure$" "$tmp/out"'
assert "prints that error and the lines before it, timestamps and colour codes stripped" \
  'grep -q "^##\[error\]stack_pull_images: could not pull these images$" "$tmp/out" && grep -q "^failed to copy: httpReadSeeker: failed open: unexpected status code$" "$tmp/out" && grep -q "^Pulling ghcr.io" "$tmp/out" && ! grep -q "2026-12-09T" "$tmp/out" && ! grep -q "$esc" "$tmp/out"'
STUB_JOB_WANTED="github.example.com repos/acme/other/actions/jobs/42" run "https://github.example.com/acme/other/actions/runs/7/job/42"
assert "a job URL of another repository and host: reads the job's steps there" 'grep -q "^Failed step: Set up infrastructure$" "$tmp/out"'
STUB_JOB_WARNING=1 run 1
assert "a message gh writes beside the job's steps stays out of the step's name" 'grep -q "^Failed step: Set up infrastructure$" "$tmp/out"'

# The window: 30 lines and the failed step's first error. A step that runs
# even after a failure opens in the second the failed step ends.
{
  printf '2026-12-09T13:30:00.5Z ##[group]Run bash scripts/run-with-deadline.sh 2700 setup\n'
  for i in $(seq 1 40); do printf '2026-12-09T13:30:02.0Z line %s\n' "$i"; done
  printf '2026-12-09T13:30:10.1Z ##[error]Process completed with exit code 1.\n'
  printf '2026-12-09T13:30:10.3Z ##[group]Run actions/upload-artifact@v6\n'
  printf '2026-12-09T13:30:10.8Z ##[error]the upload failed too\n'
} > "$tmp/log"
run 1
assert "prints the last 30 lines before the failed step's first error, and that error, nothing before them" \
  '[ "$(grep -c "^line " "$tmp/out")" -eq 30 ] && grep -q "^line 11$" "$tmp/out" && grep -q "^line 40$" "$tmp/out" && ! grep -q "run-with-deadline" "$tmp/out" && [ "$(tail -n 1 "$tmp/out")" = "##[error]Process completed with exit code 1." ]'
assert "prints nothing after it, the error of a step that opened in the second the failed step ended included" \
  '! grep -q -e "upload-artifact" -e "the upload failed too" "$tmp/out"'

{
  printf '2026-12-09T13:30:01.0Z ##[group]Run make guards\n'
  printf '2026-12-09T13:30:02.0Z ##[error]check-workflows: a run step names no shell\n'
  printf '2026-12-09T13:30:03.0Z make: *** [guards] Error 1\n'
  printf '2026-12-09T13:30:03.1Z ##[error]Process completed with exit code 2.\n'
} > "$tmp/log"
run 1
assert "several ##[error] lines in the failed step: the lines end at the first" \
  '[ "$(tail -n 1 "$tmp/out")" = "##[error]check-workflows: a run step names no shell" ] && ! grep -q "Process completed" "$tmp/out"'

{
  printf '2026-12-09T16:55:00.1Z ##[group]Run docker buildx imagetools create\n'
  printf '2026-12-09T16:55:01.1Z the latest image predates multi-arch\n'
  printf '2026-12-09T16:55:01.5Z ##[error]Process completed with exit code 1.\n'
  printf '2026-12-09T16:55:01.7Z ##[group]Run docker buildx build\n'
  printf '2026-12-09T16:55:39.9Z ERROR: failed to solve: go build did not complete\n'
  printf '2026-12-09T16:55:40.1Z ##[error]Process completed with exit code 2.\n'
  printf '2026-12-09T16:55:41.0Z Post job cleanup.\n'
} > "$tmp/log"
STUB_JOB_FILE="$tmp/job.allowed-to-fail" run 1
assert "an ##[error] of a step allowed to fail, in the second the failed step starts: the lines end at the failed step's first error" \
  '[ "$(tail -n 1 "$tmp/out")" = "##[error]Process completed with exit code 2." ] && grep -q "^ERROR: failed to solve" "$tmp/out" && grep -q "^Failed step: Build and push image$" "$tmp/out"'

{
  printf '2026-12-09T16:55:01.1Z ##[group]Run docker buildx imagetools inspect\n'
  printf '2026-12-09T16:55:01.5Z ##[error]Process completed with exit code 1.\n'
  printf '2026-12-09T16:55:01.7Z ##[group]Run docker buildx build\n'
  printf '2026-12-09T16:55:39.9Z ERROR: failed to solve: go build did not complete\n'
  printf '2026-12-09T16:55:40.1Z ##[error]Process completed with exit code 2.\n'
} > "$tmp/log"
STUB_JOB_FILE="$tmp/job.allowed-to-fail-fast" run 1
assert "a step allowed to fail that runs entirely in the second the failed step starts: the lines end at the failed step's first error" \
  '[ "$(tail -n 1 "$tmp/out")" = "##[error]Process completed with exit code 2." ] && grep -q "^Failed step: Build and push image$" "$tmp/out"'

{
  printf '2026-12-09T13:30:00.1Z ##[group]Run docker buildx build\n'
  printf '2026-12-09T13:30:30.0Z building\n'
  printf '2026-12-09T13:31:00.0Z ##[error]The runner has received a shutdown signal.\n'
} > "$tmp/log"
STUB_JOB_FILE="$tmp/job.cancelled" run 1
assert "a step the runner cancelled: names it and prints the lines before its error" \
  '[ "$(tail -n 1 "$tmp/out")" = "##[error]The runner has received a shutdown signal." ] && grep -q "^Failed step: Build and push image$" "$tmp/out"'

{
  printf '2026-12-09T13:30:00.1Z ##[group]Run make guards\n'
  printf '2026-12-09T13:30:59.0Z guards passed\n'
  printf '2026-12-09T13:31:00.1Z Post job cleanup.\n'
  printf '2026-12-09T13:31:00.2Z ##[error]the Go cache could not be saved\n'
  printf '2026-12-09T13:31:00.5Z Post job cleanup.\n'
  printf '2026-12-09T13:31:00.7Z ##[error]The process git failed with exit code 128\n'
} > "$tmp/log"
STUB_JOB_FILE="$tmp/job.post-step" run 1
assert "a failed post step: its opening line is its Post job cleanup. line, past the post step before it in the same second" \
  '[ "$(tail -n 1 "$tmp/out")" = "##[error]The process git failed with exit code 128" ] && grep -q "^Failed step: Post Run actions/checkout@v7$" "$tmp/out"'

{
  printf '2026-12-09T13:30:00.1Z Current runner version: 2.330.0\n'
  printf '2026-12-09T13:30:00.6Z ##[group]Run actions/checkout@v7\n'
  printf '2026-12-09T13:30:00.8Z ##[error]repository not found\n'
  printf '2026-12-09T13:30:00.9Z ##[group]Run actions/upload-artifact@v6\n'
  printf '2026-12-09T13:30:00.95Z ##[error]No files were found\n'
} > "$tmp/log"
STUB_JOB_FILE="$tmp/job.first-second" run 1
assert "a failed step that starts in the second Set up job starts: Set up job opens no line, so the step's own opening line counts" \
  '[ "$(tail -n 1 "$tmp/out")" = "##[error]repository not found" ] && grep -q "^Failed step: Run actions/checkout@v7$" "$tmp/out"'

# macOS sed stops at a byte that is not valid UTF-8 in a UTF-8 locale; GNU sed
# reads on, so this case guards the script on macOS, where /ship-issue runs it.
{
  printf '2026-12-09T13:30:00.1Z ##[group]Run cat build.bin\n'
  printf '2026-12-09T13:30:01.0Z binary \xff\xfe output\n'
  printf '2026-12-09T13:30:02.0Z ##[error]Process completed with exit code 1.\n'
} > "$tmp/log"
LC_ALL=en_US.UTF-8 run 1
assert "a line that is not valid UTF-8, in a UTF-8 locale: the lines after it are still read" \
  '[ "$(tail -n 1 "$tmp/out")" = "##[error]Process completed with exit code 1." ]'

{
  printf '2026-12-09T13:30:00.1Z ##[group]Run bash scripts/e2e-setup.sh\n'
  printf '2026-12-09T13:30:00.2Z ##[error]the failed step'"'"'s error\n'
  for i in $(seq 1 3000); do printf '2026-12-09T13:30:11.0Z post step output line %s, long enough to fill a pipe\n' "$i"; done
} > "$tmp/log"
run 1
assert "a long log after the failed step's error: still says it printed the lines before that error" \
  '[ "$(cat "$tmp/status")" = 1 ] && grep -q "its failed step and up to 30 lines before its first error follow" "$tmp/out" && [ "$(tail -n 1 "$tmp/out")" = "##[error]the failed step'"'"'s error" ]'

# GitHub starts every log with a UTF-8 byte order mark.
{
  printf '\xef\xbb\xbf2026-12-09T13:29:59.0Z ##[error]an error before the failed step\n'
  printf '2026-12-09T13:30:00.5Z Current runner version: 2.330.0\n'
  printf '2026-12-09T13:30:01.0Z ##[error]Unable to resolve action actions/checkout@v99\n'
} > "$tmp/log"
run 1
assert "a failed step with no opening line, such as Set up job: the lines end at the first error stamped at or after its start" \
  '[ "$(tail -n 1 "$tmp/out")" = "##[error]Unable to resolve action actions/checkout@v99" ] && grep -q "^Current runner version" "$tmp/out" && grep -q "its failed step and up to 30 lines before its first error follow" "$tmp/out"'
assert "the log's first line, after its byte order mark, loses its timestamp too" \
  'grep -q "^##\[error\]an error before the failed step$" "$tmp/out" && ! grep -q "2026-12-09T" "$tmp/out"'

{
  printf '2026-12-09T13:29:59.0Z ##[error]an error before the failed step\n'
  printf '2026-12-09T13:30:00.5Z ##[group]Run bash scripts/e2e-setup.sh\n'
  printf '2026-12-09T13:30:01.0Z ##[error]the failed step'"'"'s error\n'
} > "$tmp/log"
STUB_JOB_FILE="$tmp/job.offset" run 1
assert "a start in another form than the jobs API's UTC one counts as unknown: the lines end at the log's first error" \
  '[ "$(tail -n 1 "$tmp/out")" = "##[error]an error before the failed step" ] && grep -q "^Failed step: Set up infrastructure$" "$tmp/out" && grep -q "up to 30 lines before its first ##\[error\] line follow" "$tmp/out"'

{
  printf '2026-12-09T13:29:55.0Z ##[error]an error before the failed step\n'
  for i in $(seq 1 35); do printf '2026-12-09T13:30:05.0Z tail %s\n' "$i"; done
} > "$tmp/log"
run 1
assert "no ##[error] line in the failed step: says so, names the step, prints the log's last 30 lines and exits 1" \
  '[ "$(cat "$tmp/status")" = 1 ] && grep -q "its failed step wrote no ##\[error\] line; the log'"'"'s last 30 lines follow" "$tmp/out" && grep -q "^Failed step: Set up infrastructure$" "$tmp/out" && grep -q "^tail 6$" "$tmp/out" && grep -q "^tail 35$" "$tmp/out" && ! grep -q "^tail 5$" "$tmp/out"'

# The failed step (13:30:00 to 13:30:10) wrote no ##[error] line, and a
# cleanup step that runs even after a failure wrote one after it ended.
{
  printf '2026-12-09T13:30:00.1Z ##[group]Run bash scripts/e2e-setup.sh\n'
  printf '2026-12-09T13:30:09.0Z the setup was killed\n'
  printf '2026-12-09T13:30:12.0Z ##[group]Run bash tests/e2e/cleanup-execution-controller.sh\n'
  printf '2026-12-09T13:30:13.0Z ##[error]Process completed with exit code 1.\n'
} > "$tmp/log"
run 1
assert "an ##[error] stamped after the failed step ended is not the failed step's: it says the step wrote none" \
  '[ "$(cat "$tmp/status")" = 1 ] && grep -q "its failed step wrote no ##\[error\] line; the log'"'"'s last 30 lines follow" "$tmp/out" && grep -q "^Failed step: Set up infrastructure$" "$tmp/out"'

{
  printf '2026-12-09T13:30:00.1Z ##[group]Run bash scripts/e2e-setup.sh\n'
  printf '2026-12-09T13:30:09.0Z the setup was killed\n'
  printf '2026-12-09T13:30:10.5Z ##[group]Run uv run --project scripts scripts/e2e-shards.py durations\n'
  printf '2026-12-09T13:30:10.6Z ##[error]Process completed with exit code 1.\n'
  printf '2026-12-09T13:30:10.7Z ##[group]Run actions/upload-artifact@v6\n'
} > "$tmp/log"
STUB_JOB_FILE="$tmp/job.end-second" run 1
assert "an ##[error] of a step that opened in the second the failed step ended is not the failed step's: it says the step wrote none" \
  '[ "$(cat "$tmp/status")" = 1 ] && grep -q "its failed step wrote no ##\[error\] line; the log'"'"'s last 30 lines follow" "$tmp/out"'
{
  printf '2026-12-09T13:30:00.1Z ##[group]Run bash scripts/e2e-setup.sh\n'
  printf '2026-12-09T13:30:10.2Z ##[error]stack_pull_images: could not pull these images\n'
  printf '2026-12-09T13:30:10.5Z ##[group]Run uv run --project scripts scripts/e2e-shards.py durations\n'
  printf '2026-12-09T13:30:10.6Z ##[error]Process completed with exit code 1.\n'
  printf '2026-12-09T13:30:10.7Z ##[group]Run actions/upload-artifact@v6\n'
} > "$tmp/log"
STUB_JOB_FILE="$tmp/job.end-second" run 1
assert "the failed step's own ##[error] in the second it ended, before the steps that opened after it: the lines end there" \
  '[ "$(tail -n 1 "$tmp/out")" = "##[error]stack_pull_images: could not pull these images" ] && grep -q "its failed step and up to 30 lines before its first error follow" "$tmp/out"'

{
  printf '2026-12-09T13:30:00.1Z ##[group]Run bash scripts/ci-disk-usage.sh start\n'
  printf '2026-12-09T13:30:00.3Z ##[group]Run bash scripts/check-config.sh\n'
  printf '2026-12-09T13:30:00.4Z ##[error]the config names no engine\n'
  printf '2026-12-09T13:30:00.6Z ##[group]Run uv run --project scripts scripts/e2e-shards.py durations\n'
} > "$tmp/log"
STUB_JOB_FILE="$tmp/job.one-second" run 1
assert "a failed step that starts and ends in one second, between a step before it and one after it: the lines end at its own error" \
  '[ "$(tail -n 1 "$tmp/out")" = "##[error]the config names no engine" ] && grep -q "^Failed step: Check the config$" "$tmp/out"'

printf '2026-12-09T13:30:00.5Z Current runner version: 2.330.0\n2026-12-09T13:30:07.0Z ##[error]an error after Set up job ended\n' > "$tmp/log"
STUB_JOB_FILE="$tmp/job.setup-failed" run 1
assert "a failed step with no opening line: an ##[error] stamped after it ended is not its own" \
  '[ "$(cat "$tmp/status")" = 1 ] && grep -q "^Failed step: Set up job$" "$tmp/out" && grep -q "its failed step wrote no ##\[error\] line" "$tmp/out"'

# The failed step is unknown: the lines end at the log's first ##[error] line.
{
  printf '2026-12-09T13:30:00.1Z pulling\n'
  printf '2026-12-09T13:30:01.0Z ##[error]could not pull\n'
  printf '2026-12-09T13:30:01.1Z ##[error]Process completed with exit code 1.\n'
} > "$tmp/log"
STUB_JOB_FILE="$tmp/job.unreadable" run 1
assert "the job's steps cannot be read: says the step is unknown with gh's answer, prints the lines up to the first error and exits 1" \
  '[ "$(cat "$tmp/status")" = 1 ] && grep -q "^Failed step unknown: cannot read job 1: {\"message\":\"Resource not accessible by integration\",\"status\":\"403\"} gh: Resource not accessible by integration (HTTP 403)$" "$tmp/out" && grep -q "up to 30 lines before its first ##\[error\] line follow" "$tmp/out" && [ "$(tail -n 1 "$tmp/out")" = "##[error]could not pull" ]'
STUB_JOB_FILE="$tmp/job.no-failure" run 1
assert "no step reports a failure: says so, prints the lines up to the first error and exits 1" \
  '[ "$(cat "$tmp/status")" = 1 ] && grep -q "^No step of the job reports a failure or a cancellation$" "$tmp/out" && [ "$(tail -n 1 "$tmp/out")" = "##[error]could not pull" ]'
for i in $(seq 1 35); do printf '2026-12-09T13:30:05.0Z tail %s\n' "$i"; done > "$tmp/log"
run 1
assert "no ##[error] line at all: names the failed step, prints the log's last 30 lines and exits 1" \
  '[ "$(cat "$tmp/status")" = 1 ] && grep -q "its failed step wrote no ##\[error\] line; the log'"'"'s last 30 lines follow" "$tmp/out" && grep -q "^Failed step: Set up infrastructure$" "$tmp/out" && grep -q "^tail 6$" "$tmp/out" && grep -q "^tail 35$" "$tmp/out" && ! grep -q "^tail 5$" "$tmp/out"'
STUB_JOB_FILE="$tmp/job.unreadable" run 1
assert "an unknown step and no ##[error] line: says so, prints the log's last 30 lines and exits 1" \
  '[ "$(cat "$tmp/status")" = 1 ] && grep -q "it holds no ##\[error\] line either; the log'"'"'s last 30 lines follow" "$tmp/out" && grep -q "^tail 6$" "$tmp/out" && ! grep -q "^tail 5$" "$tmp/out"'

echo fail > "$tmp/log"
run 1
assert "a log that cannot be read: exits 2 with gh's answer, its error body and its error output" \
  '[ "$(cat "$tmp/status")" = 2 ] && grep -q "cannot read the log of job 1: {\"message\":\"Not Found\",\"status\":\"404\"} gh: Not Found (HTTP 404)$" "$tmp/out"'
TMPDIR="$tmp/no-such-folder" run 1
assert "a log that cannot be read, with no temporary file to be made: exits 2 with gh's error body" \
  '[ "$(cat "$tmp/status")" = 2 ] && grep -q "cannot read the log of job 1: {\"message\":\"Not Found\",\"status\":\"404\"}" "$tmp/out"'

run
assert "no argument: exits 2 with the usage" '[ "$(cat "$tmp/status")" = 2 ] && grep -q "usage:" "$tmp/out" && [ ! -s "$tmp/calls" ]'
run "https://github.com/carolsimone/continuo/actions/runs/48311026840"
assert "a URL that names no job: exits 2" '[ "$(cat "$tmp/status")" = 2 ] && grep -q "names no job id" "$tmp/out" && [ ! -s "$tmp/calls" ]'

exit "$fail"
