#!/usr/bin/env bash
# Test for the test-integration target of every Go component's Makefile. A stub
# go records what each target runs and the environment it runs it in, so no
# container starts and no test runs. Each target must:
#   * run every package of the component with -tags integration;
#   * set REQUIRE_TEST_DEPS=1 when a test of the component needs a live
#     dependency, so a missing one fails the run instead of skipping the test;
#   * run such a component's tests with -count=1, because go's test cache repeats
#     an old pass when only a database changed or stopped;
#   * run one package at a time (-p 1) wherever make test-go does, because those
#     packages share one database.
# run-controller's must also stop, before any package runs, at a database that
# holds rows: some of its packages delete old rows of every tenant.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; ROOT="$(cd "${HERE}/.." && pwd)"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/test-integration-targets_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out" "$tmp/log"; fi; }

mkdir -p "$tmp/bin"
cat > "$tmp/bin/go" <<'STUB'
#!/usr/bin/env bash
[ "$1" = test ] || exit 0
printf 'go %s \n' "$*" >> "$STUB_LOG"
printf 'REQUIRE_TEST_DEPS=%s\nGOFLAGS=%s\n' "${REQUIRE_TEST_DEPS:-}" "${GOFLAGS:-}" >> "$STUB_LOG"
[ -z "${STUB_FAIL:-}" ] || [[ "$*" != *"$STUB_FAIL"* ]]
STUB
chmod +x "$tmp/bin/go"

# mk ARGS...: runs make with the stub, from an environment that sets neither
# variable under test; exit code in $rc, the calls in $tmp/log.
mk(){
  : > "$tmp/log"
  env -u REQUIRE_TEST_DEPS -u GOFLAGS PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" make -s "$@" >"$tmp/out" 2>&1
  rc=$?
}
# suite: the go test calls that run every package of the component.
suite(){ grep '^go test .* \./\.\.\. ' "$tmp/log"; }
# ran WORDS: the call that runs every package holds the words, whole.
ran(){ suite | grep -qF -- " $1 "; }

printf 'include %s/Makefile\nprint-%%:\n\t@echo $($*)\n' "$ROOT" > "$tmp/print.mk"
components="$(make -s -C "$ROOT" -f "$tmp/print.mk" DOCKER_COMPOSE=true print-GO_COMPONENTS)"
: > "$tmp/out"; : > "$tmp/log"
assert "the Makefile names the Go components" "[ -n \"\$components\" ]"

needing=0; serial=0
for c in $components; do
  mk -C "$ROOT" DOCKER_COMPOSE=true TEST_PORTS_FILE="$tmp/test-ports" test-go COMPONENT="$c" SKIP_DEPS=1
  assert "$c: make test-go makes one go test call and passes" "[ $rc -eq 0 ] && [ \"\$(grep -c '^go test ' '$tmp/log')\" -eq 1 ]"
  one_at_a_time="$(grep -cx 'GOFLAGS=-p=1' "$tmp/log")"

  mk -C "$ROOT/$c" test-integration
  assert "$c: test-integration runs every package, once, and passes" "[ $rc -eq 0 ] && [ \"\$(suite | wc -l)\" -eq 1 ]"
  assert "$c: it builds the tests tagged integration" "ran '-tags integration'"
  if grep -rqE 'testdeps\.|objectstoretest\.MinIO' --include='*.go' "$ROOT/$c"; then
    needing=$((needing + 1))
    assert "$c: a missing dependency fails it" "grep -qx 'REQUIRE_TEST_DEPS=1' '$tmp/log' && ! grep -qx 'REQUIRE_TEST_DEPS=' '$tmp/log'"
    assert "$c: it never repeats a cached pass" "ran -count=1 && ! grep '^go test ' '$tmp/log' | grep -qvF -- ' -count=1 '"
  fi
  if [ "$one_at_a_time" -gt 0 ]; then
    serial=$((serial + 1))
    assert "$c: it runs one package at a time, as make test-go does" "ran '-p 1'"
  fi
done
assert "some component's tests need a live dependency" "[ $needing -gt 0 ]"
assert "make test-go runs some component one package at a time" "[ $serial -gt 0 ]"

# The test that refuses a database that holds rows, in run-controller/test.
check=TestCheckUnused_RefusesADatabaseThatHoldsRows
assert "run-controller has the test that refuses a database that holds rows" "grep -rqF 'func $check(' '$ROOT/run-controller/test'"
STUB_FAIL="$check" mk -C "$ROOT/run-controller" test-integration
assert "run-controller: a database that holds rows fails it" "[ $rc -ne 0 ] && grep -qF -- '-run ^$check\$ ./test ' '$tmp/log'"
assert "run-controller: no package runs on a database that holds rows" "[ -z \"\$(suite)\" ]"

if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
