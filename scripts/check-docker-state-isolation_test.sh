#!/usr/bin/env bash
# Runs scripts/check-docker-state-isolation.sh against fixture workflow
# folders: a job that can run on a self-hosted runner and uses Docker needs a
# private DOCKER_CONFIG, a job on a listed GitHub-hosted runner label does
# not (a custom label that looks like one does), a
# `docker buildx use` step fails, and ci-sharded.yml must pin BUILDX_BUILDER.
# It also checks the repository's own workflows pass.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; G="${HERE}/check-docker-state-isolation.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/check-docker-state-isolation_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }

# wf NAME RUNS_ON STEPS: a fixture folder holding a pinned ci-sharded.yml and
# one workflow whose job runs on RUNS_ON with STEPS (YAML lines, indented six).
wf(){
  local dir="$tmp/$1"
  mkdir -p "$dir"
  printf 'env:\n  BUILDX_BUILDER: default\njobs:\n  noop:\n    runs-on: ubuntu-24.04-arm\n    steps:\n      - run: true\n' > "$dir/ci-sharded.yml"
  printf 'jobs:\n  build:\n    runs-on: %s\n    steps:\n%s\n' "$2" "$3" > "$dir/w.yml"
  echo "$dir"
}
run(){ bash "$G" "$1" >"$tmp/out" 2>&1; rc=$?; }

docker_step='      - run: docker build -t x .'
iso_step='      - uses: ./.github/actions/isolate-docker-state'

run "$(wf self-bare self-hosted "$docker_step")"
assert "a self-hosted job using Docker without isolation fails" "[ $rc -ne 0 ] && grep -q 'job \"build\" can run on a self-hosted runner' '$tmp/out'"

run "$(wf self-iso self-hosted "$iso_step
$docker_step")"
assert "a self-hosted job that isolates passes" "[ $rc -eq 0 ]"

run "$(wf kind-bare '[self-hosted, kind]' "$docker_step")"
assert "a label list counts as self-hosted" "[ $rc -ne 0 ]"

run "$(wf expr-bare "\${{ github.event.pull_request.head.repo.fork && 'ubuntu-latest' || 'self-hosted' }}" "$docker_step")"
assert "an expression counts as self-hosted" "[ $rc -ne 0 ]"

run "$(wf gh-bare ubuntu-24.04-arm "$docker_step")"
assert "a GitHub-hosted job using Docker passes without isolation" "[ $rc -eq 0 ]"

run "$(wf custom-label ubuntu-build "$docker_step")"
assert "a single custom label that looks GitHub-hosted counts as self-hosted" "[ $rc -ne 0 ] && grep -q 'job \"build\" can run on a self-hosted runner' '$tmp/out'"

run "$(wf custom-kind kind "$docker_step")"
assert "a single custom label counts as self-hosted" "[ $rc -ne 0 ]"

run "$(wf gh-quoted '"ubuntu-latest" # GitHub-hosted' "$docker_step")"
assert "a quoted GitHub-hosted label with a comment passes" "[ $rc -eq 0 ]"

run "$(wf self-nodocker self-hosted '      - run: echo hello')"
assert "a self-hosted job that does not use Docker passes" "[ $rc -eq 0 ]"

run "$(wf buildx-use ubuntu-latest '      - run: docker buildx use mybuilder')"
assert "a docker buildx use step fails" "[ $rc -ne 0 ] && grep -q 'docker buildx use' '$tmp/out'"

dir="$(wf no-pin ubuntu-latest "$docker_step")"
printf 'jobs:\n  noop:\n    runs-on: ubuntu-latest\n    steps:\n      - run: true\n' > "$dir/ci-sharded.yml"
run "$dir"
assert "ci-sharded.yml without BUILDX_BUILDER: default fails" "[ $rc -ne 0 ] && grep -q 'must pin BUILDX_BUILDER' '$tmp/out'"

run "${HERE}/../.github/workflows"
assert "the repository's workflows pass" "[ $rc -eq 0 ]"

if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
