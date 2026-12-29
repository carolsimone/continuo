#!/usr/bin/env bash
# Test for the Makefile targets ci-sharded.yml calls, run with stub compose,
# docker and go, so no container starts and no test runs:
#   * go-test-groups prints a matrix whose groups hold every component of
#     make test-go exactly once, each group a COMPONENT value test-go accepts;
#   * wait-for-components waits for exactly the component containers the
#     stack's compose configuration starts;
#   * test-containers gets the two test images, then runs each container test,
#     in order, and stops at the first that fails; the compose services of the
#     two test images run their tests in the mode that fails, not skips, when
#     what they need is missing;
#   * e2e runs the suite in the e2e runner, once the stack answers;
#   * down and nuke remove the containers of every compose profile too, such as
#     the e2e runner's, which a plain `compose down` leaves running.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; ROOT="$(cd "${HERE}/.." && pwd)"
# py runs an inline program with the Python scripts/pyproject.toml names.
py(){ uv run --quiet --project "${HERE}" python "$@"; }
tmp="$(mktemp -d "${TMPDIR:-/tmp}/ci-targets_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }

mkdir -p "$tmp/bin"
cat > "$tmp/bin/compose" <<'STUB'
#!/usr/bin/env bash
printf 'compose %s\n' "$*" >> "$STUB_LOG"
if [ "$*" = "config --services" ]; then printf '%s\n' $STUB_SERVICES; fi
[ -n "${STUB_FAIL:-}" ] && [[ "$*" == *"$STUB_FAIL"* ]] && exit 1
exit 0
STUB
cat > "$tmp/bin/docker" <<'STUB'
#!/usr/bin/env bash
printf 'docker %s\n' "$*" >> "$STUB_LOG"
case "$1" in
  inspect) echo true ;;
  # scripts/lib/stack-images.sh reads the compose project's name.
  compose) echo '{"name": "stub"}' ;;
  # ... and the targets of the container-tests group.
  buildx) [[ "$*" != *" --print container-tests" ]] ||
    echo '{"group": {"container-tests": {"targets": ["agent-remediation-tests", "topology-controller-tests"]}}}' ;;
  exec|run) [ -n "${STUB_FAIL:-}" ] && [[ "$*" == *"$STUB_FAIL"* ]] && exit 1
    # Docker's disk, which make test-go reads first, has 50 GB free.
    [[ "$*" != *" df -Pk /" ]] || echo "overlay 102624184 50195384 52428800 50% /" ;;
esac
exit 0
STUB
cat > "$tmp/bin/go" <<'STUB'
#!/usr/bin/env bash
printf 'go test in %s\n' "$(basename "$PWD")" >> "$STUB_LOG"
STUB
chmod +x "$tmp/bin/"*

# mk ARGS...: runs make in the repository with the stubs; exit code in $rc,
# stdout in $tmp/stdout, everything else in $tmp/out, calls in $tmp/log.
mk(){
  : > "$tmp/log"
  # TEST_PORTS_PROBE=false says every host port is free, so the ports test-go
  # chooses never depend on what runs on the machine that runs this test.
  PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" TEST_PORTS_PROBE=false \
    make -s -C "$ROOT" DOCKER_COMPOSE="$tmp/bin/compose" TEST_PORTS_FILE="$tmp/test-ports" "$@" >"$tmp/stdout" 2>"$tmp/out"
  rc=$?
}
# var NAME: the value of a Makefile variable.
printf 'include %s/Makefile\nprint-%%:\n\t@echo $($*)\n' "$ROOT" > "$tmp/print.mk"
var(){ make -s -C "$ROOT" -f "$tmp/print.mk" DOCKER_COMPOSE="$tmp/bin/compose" "print-$1"; }

# ── go-test-groups ────────────────────────────────────────────────────────────
want="$(printf '%s\n' $(var GO_COMPONENTS) pkg | sort)"
mk go-test-groups
assert "go-test-groups passes" "[ $rc -eq 0 ]"
groups="$(py -I -c 'import json,sys; [print(g) for g in json.load(open(sys.argv[1]))["group"]]' "$tmp/stdout" 2>"$tmp/out")"
assert "go-test-groups prints a JSON matrix of groups" "[ -n \"\$groups\" ]"
got="$(printf '%s\n' $groups | sort)"
assert "every component of make test-go is in exactly one group" "[ \"\$got\" = \"\$want\" ]"
assert "no group is empty" "! grep -qx '' <<< \"\$groups\""

mk go-test-groups GO_COMPONENTS="$(var GO_COMPONENTS) new-component"
assert "a new component joins the last group" "py -I -c 'import json,sys; g=json.load(open(sys.argv[1]))[\"group\"]; sys.exit(0 if \"new-component\" in g[-1].split() else 1)' '$tmp/stdout'"

mk go-test-groups GO_TEST_ALONE="pkg nope"
assert "a group that names an unknown component fails" "[ $rc -ne 0 ] && grep -q nope '$tmp/out'"

mk go-test-groups GO_TEST_ALONE="$(var GO_COMPONENTS) pkg"
assert "every component alone leaves no empty last group" "[ $rc -eq 0 ] && ! grep -q '\"\"' '$tmp/stdout'"

mk go-test-groups
while IFS= read -r group; do
  [ -n "$group" ] || continue
  mk test-go COMPONENT="$group"
  assert "make test-go accepts the group '$group'" "[ $rc -eq 0 ] && ! grep -q 'unknown component' '$tmp/out'"
done <<< "$groups"

# ── wait-for-components ───────────────────────────────────────────────────────
export STUB_SERVICES="postgres redis run-controller catalog migrations topology-controller ui minio agent-chat"
mk wait-for-components
assert "wait-for-components passes" "[ $rc -eq 0 ]"
waited="$(sed -n 's/^docker inspect -f {{.State.Running}} //p' "$tmp/log" | sort | tr '\n' ' ')"
assert "it waits for exactly the components compose starts" "[ \"\$waited\" = 'agent-chat catalog run-controller topology-controller ' ]"

export STUB_SERVICES="postgres redis ui"
mk wait-for-components
assert "a stack with no component fails" "[ $rc -ne 0 ] && ! grep -q 'docker inspect' '$tmp/log'"
unset STUB_SERVICES

# ── test-containers ───────────────────────────────────────────────────────────
mk test-containers
assert "test-containers passes" "[ $rc -eq 0 ]"
order="$(grep -E '^docker (exec|run|buildx) |^compose .* run ' "$tmp/log" | grep -oE 'load agent-remediation-tests topology-controller-tests|agent-remediation|topology-controller|s3-sidecar|dbt-compile-and-load' | tr '\n' ' ')"
assert "it builds the test images once, then runs the four container tests in order" "[ \"\$order\" = 'load agent-remediation-tests topology-controller-tests agent-remediation topology-controller s3-sidecar dbt-compile-and-load ' ]"
assert "the packaging tests run in their test image" "grep -qxF 'compose --profile container-tests run --rm --no-deps agent-remediation-tests' '$tmp/log'"
assert "topology-controller's tests run in their test image" "grep -qxF 'compose --profile container-tests run --rm --no-deps topology-controller-tests' '$tmp/log'"
assert "s3-sidecar's tests run on the checkout's folder" "grep -qF -- '-v ${ROOT}/s3-sidecar:/app -w /app ghcr.io/astral-sh/uv:python3.14-bookworm-slim' '$tmp/log'"
assert "the dbt tests get the MinIO settings" "grep -qF 'S3_ENDPOINT_URL=http://minio:9000 -e S3_BUCKET=continuo dbt-compile-and-load uv run --with pytest pytest tests/ -v' '$tmp/log'"

docker compose -f "$ROOT/docker-compose.yml" --profile container-tests config --format json >"$tmp/compose.json" 2>"$tmp/out"
assert "the packaging tests run with the integration tag, after a check that continuo-runtime is there" "jq -e '.services[\"agent-remediation-tests\"].command | join(\" \") | contains(\"continuo-runtime --version && go test -tags integration -count=1 ./adapters/packaging/...\")' '$tmp/compose.json' >'$tmp/out'"
assert "topology-controller's tests fail when a store they need is missing" "jq -e '.services[\"topology-controller-tests\"] | .command == [\"uv\", \"run\", \"pytest\", \"-v\"] and .environment.REQUIRE_TEST_DEPS == \"1\"' '$tmp/compose.json' >'$tmp/out'"

STUB_FAIL=topology-controller-tests mk test-containers
assert "a failing container test fails test-containers" "[ $rc -ne 0 ]"
assert "a failing container test stops the ones after it" "! grep -q 's3-sidecar' '$tmp/log' && ! grep -q dbt-compile-and-load '$tmp/log'"

# ── e2e ───────────────────────────────────────────────────────────────────────
mk -n e2e
assert "the suite runs in the e2e runner" "grep -qE '^docker exec e2e-runner go test .*/app/tests/e2e/\.\.\.$' '$tmp/stdout'"
assert "no test runs in a component's container" "! grep -E '^docker exec .*go test' '$tmp/stdout' | grep -qv 'docker exec e2e-runner '"

# ── down, nuke ────────────────────────────────────────────────────────────────
for target in down nuke; do
  mk -n "$target"
  assert "$target removes the containers of every profile" "grep -qE \"/compose --profile '\\*' down --remove-orphans --volumes\" '$tmp/stdout'"
done

if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
