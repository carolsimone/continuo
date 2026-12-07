#!/usr/bin/env bash
# Test for refresh-e2e-durations.sh. A bare repository stands in for GitHub's
# copy of continuo, a clone of it for the workflow's checkout, a stub gh on
# PATH answers the run, artifact, user and pull request calls from STUB_*
# variables and records `pr create`, and a stub go prints the suite's test
# list, so no network is touched. Git runs without the user's configuration.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; S="${HERE}/refresh-e2e-durations.sh"
# py runs an inline program with the Python scripts/pyproject.toml names.
py(){ uv run --quiet --project "${HERE}" python "$@"; }
tmp="$(mktemp -d "${TMPDIR:-/tmp}/refresh-e2e-durations_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; [ -f "$tmp/err" ] && sed 's/^/    /' "$tmp/err"; fi; }

export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
export GIT_AUTHOR_NAME=t GIT_AUTHOR_EMAIL=t@t GIT_COMMITTER_NAME=t GIT_COMMITTER_EMAIL=t@t

mkdir -p "$tmp/bin"
cat > "$tmp/bin/gh" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "GH_TOKEN=${GH_TOKEN:-} gh $*" >> "$STUB_LOG"
case "$1 $2" in
  "run list") printf '%s\n' "${STUB_RUNS:-[]}" ;;
  "run download")
    dir=""; while [ $# -gt 0 ]; do [ "$1" = --dir ] && dir="$2"; shift; done
    mkdir -p "$dir"; cp "$STUB_FRESH" "$dir/durations.json"
    # STUB_SHARDS is what the artifact's shards.txt holds; "none" leaves it out.
    [ "${STUB_SHARDS:-2}" = none ] || printf '%s\n' "${STUB_SHARDS:-2}" > "$dir/shards.txt" ;;
  "api repos/example/continuo/actions/runs/77/artifacts")
    # Each STUB_ARTIFACTS word is an artifact name, with :expired when it expired.
    for a in ${STUB_ARTIFACTS:-}; do
      case "$a" in *:expired) printf '%s\ttrue\n' "${a%:expired}" ;; *) printf '%s\tfalse\n' "$a" ;; esac
    done ;;
  "api users/durations-bot[bot]") echo 4242 ;;
  # STUB_OPEN_PRS is the JSON gh prints for the open pull requests from a
  # branch of that name, a fork's too.
  "pr list") printf '%s\n' "${STUB_OPEN_PRS:-[]}" ;;
  "pr create")
    shift 2
    while [ $# -gt 0 ]; do
      case "$1" in
        --title) printf '%s' "$2" > "$STUB_PR/title"; shift 2 ;;
        --body-file) cp "$2" "$STUB_PR/body"; shift 2 ;;
        --head) printf '%s' "$2" > "$STUB_PR/head"; shift 2 ;;
        --base) printf '%s' "$2" > "$STUB_PR/base"; shift 2 ;;
        --repo) printf '%s' "$2" > "$STUB_PR/repo"; shift 2 ;;
        *) shift ;;
      esac
    done
    echo "https://github.com/example/continuo/pull/9" ;;
  *) echo "unexpected gh call: $*" >&2; exit 2 ;;
esac
STUB
cat > "$tmp/bin/go" <<'STUB'
#!/usr/bin/env bash
[ "$*" = "test -list .* ." ] || { echo "unexpected go call: $*" >&2; exit 2; }
printf 'TestA\nTestB\nTestC\nTestD\nok  \texample/e2e\t0.3s\n'
STUB
chmod +x "$tmp/bin/gh" "$tmp/bin/go"

COMMITTED='{
  "TestA": 100.0,
  "TestB": 100.0,
  "TestC": 100.0,
  "TestD": 100.0,
  "container-tests": 50.0
}'
# Shard 1 holds the container tests, TestB and TestD, shard 2 TestA and TestC.
# Drifted: TestA now takes 400s, so shard 2 runs 500s against shard 1's 250s.
echo '{"TestA": 400, "TestB": 100, "TestC": 100, "TestD": 100, "container-tests": 50}' > "$tmp/drifted.json"
echo '{"TestA": 101, "TestB": 99, "TestC": 100, "TestD": 100, "container-tests": 0}' > "$tmp/close.json"
RUNS='[{"databaseId": 77, "headSha": "abc1234def", "url": "https://github.com/example/continuo/actions/runs/77"}]'

# new_repo: a bare remote whose main holds the committed durations file, and a
# clone of it as the checkout; sets $remote, $checkout and $main.
new_repo(){
  remote="$tmp/remote.git"; checkout="$tmp/checkout"
  rm -rf "$remote" "$checkout" "$tmp/seed"
  git init -q --bare -b main "$remote"
  git init -q -b main "$tmp/seed"
  mkdir -p "$tmp/seed/tests/e2e"
  printf '%s\n' "$COMMITTED" > "$tmp/seed/tests/e2e/durations.json"
  echo readme > "$tmp/seed/README.md"
  git -C "$tmp/seed" add -A && git -C "$tmp/seed" commit -q -m init
  git -C "$tmp/seed" push -q "$remote" main
  git clone -q "$remote" "$checkout"
  main="$(git -C "$remote" rev-parse main)"
}
# run FRESH: runs the script in the checkout with FRESH as the run's times;
# the exit code lands in $rc.
run(){
  rm -rf "$tmp/pr"; mkdir -p "$tmp/pr"; : > "$tmp/log"; : > "$tmp/summary"
  (cd "$checkout" && PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" STUB_PR="$tmp/pr" STUB_FRESH="$1" \
    STUB_RUNS="${STUB_RUNS-$RUNS}" STUB_ARTIFACTS="${STUB_ARTIFACTS-e2e-durations}" STUB_SHARDS="${STUB_SHARDS:-}" \
    STUB_OPEN_PRS="${STUB_OPEN_PRS-}" GH_TOKEN=read-token PR_TOKEN="${PR_TOKEN-app-token}" \
    APP_SLUG=durations-bot REPO=example/continuo PUSH_URL="$remote" SHARD_ONE_WORK=container-tests \
    GITHUB_STEP_SUMMARY="$tmp/summary" bash "$S" >"$tmp/out" 2>"$tmp/err")
  rc=$?
}
B=ci/e2e-durations
branch_exists(){ git -C "$remote" rev-parse -q --verify "refs/heads/$B" >/dev/null; }

# Shards inside the margin: nothing is pushed or opened, and the summary says why.
new_repo
run "$tmp/close.json"
assert "balanced shards end green" "[ $rc -eq 0 ]"
assert "balanced shards push no branch" "! branch_exists"
assert "balanced shards open no pull request" "! grep -q 'pr create' '$tmp/log'"
assert "the step summary says no refresh is needed" "grep -q 'no refresh is needed' '$tmp/summary'"
assert "the latest green push run on main is read" \
  "grep -qE 'gh run list --repo example/continuo --workflow ci-sharded.yml --branch main --event push --status success --limit 1' '$tmp/log'"

# Drifted shards: one signed-off commit off main that changes only the
# durations file, pushed to the branch, and a pull request opened with the
# App's token.
new_repo
run "$tmp/drifted.json"
assert "drifted shards end green" "[ $rc -eq 0 ]"
assert "the branch is pushed" "branch_exists"
assert "the branch is one commit off main" "[ \"\$(git -C '$remote' rev-parse $B^)\" = '$main' ]"
assert "only the durations file changes" "[ \"\$(git -C '$remote' diff --name-only main $B)\" = tests/e2e/durations.json ]"
assert "the file holds the run's times" \
  "git -C '$remote' show $B:tests/e2e/durations.json | grep -q '\"TestA\": 400.0'"
assert "the commit is the App's and signed off by it" \
  "[ \"\$(git -C '$remote' log -1 --format='%an <%ae>' $B)\" = 'durations-bot[bot] <4242+durations-bot[bot]@users.noreply.github.com>' ] \
   && git -C '$remote' log -1 --format=%B $B | grep -qx 'Signed-off-by: durations-bot\[bot\] <4242+durations-bot\[bot\]@users.noreply.github.com>'"
assert "the pull request targets main from the branch" \
  "[ \"\$(cat '$tmp/pr/base')\" = main ] && [ \"\$(cat '$tmp/pr/head')\" = $B ] && [ \"\$(cat '$tmp/pr/repo')\" = example/continuo ]"
assert "the title is a Conventional Commit" "[ \"\$(cat '$tmp/pr/title')\" = 'test(e2e): refresh the e2e test durations' ]"
assert "the body names the run, its commit and the drift" \
  "grep -q 'actions/runs/77' '$tmp/pr/body' && grep -q 'abc1234def' '$tmp/pr/body' && grep -q '100%' '$tmp/pr/body'"
assert "the pull request is opened with the App's token" "grep -q '^GH_TOKEN=app-token gh pr create' '$tmp/log'"
assert "reads use the workflow's token" "grep -q '^GH_TOKEN=read-token gh run list' '$tmp/log'"
assert "the token never reaches the output" "! grep -q app-token '$tmp/out' '$tmp/err'"

# A push that fails shows git's error with the token masked.
new_repo
remote_ok="$remote"; remote="$tmp/no-such-app-token-repo.git"
run "$tmp/drifted.json"
assert "a failed push fails" "[ $rc -eq 1 ] && grep -q 'could not push' '$tmp/err'"
assert "a failed push masks the token in git's error" "grep -q 'no-such-\*\*\*-repo' '$tmp/err' && ! grep -q app-token '$tmp/err'"
remote="$remote_ok"

# A stale branch with no open pull request is replaced.
git -C "$checkout" commit -q --allow-empty -m stale
git -C "$checkout" push -q -f "$remote" "HEAD:refs/heads/$B"
git -C "$checkout" reset -q --hard "$main"
run "$tmp/drifted.json"
assert "a stale branch is replaced by one commit off main" \
  "[ $rc -eq 0 ] && [ \"\$(git -C '$remote' rev-parse $B^)\" = '$main' ]"

# A refresh pull request still open: nothing is pushed or opened.
new_repo
STUB_OPEN_PRS='[{"url": "https://github.com/example/continuo/pull/5", "isCrossRepository": false}]' run "$tmp/drifted.json"
assert "an open refresh pull request ends green" "[ $rc -eq 0 ]"
assert "an open refresh pull request is named" "grep -q 'pull/5' '$tmp/err'"
assert "an open refresh pull request means no push" "! branch_exists"
assert "an open refresh pull request means no new one" "! grep -q 'pr create' '$tmp/log'"

# A fork's open pull request from a branch of the same name is not the
# refresh pull request: the refresh still opens its own.
new_repo
STUB_OPEN_PRS='[{"url": "https://github.com/example/continuo/pull/6", "isCrossRepository": true}]' run "$tmp/drifted.json"
assert "a fork's pull request from a same-named branch does not stop the refresh" \
  "[ $rc -eq 0 ] && branch_exists && grep -q 'pr create' '$tmp/log' && ! grep -q 'pull/6' '$tmp/err'"

# Drifted shards with no App token fail, naming the secrets, and push nothing.
new_repo
PR_TOKEN="" run "$tmp/drifted.json"
assert "no App token fails" "[ $rc -eq 1 ]"
assert "no App token names the secrets" "grep -q E2E_DURATIONS_APP_ID '$tmp/err' && grep -q E2E_DURATIONS_APP_PRIVATE_KEY '$tmp/err'"
assert "no App token pushes nothing" "! branch_exists"

# No green run, a run with no merged times or one whose times record no
# shard count fails and pushes nothing.
new_repo
STUB_RUNS='[]' run "$tmp/drifted.json"
assert "no green run fails" "[ $rc -eq 1 ] && grep -q 'no green ci-sharded run' '$tmp/err' && ! branch_exists"
STUB_SHARDS=none run "$tmp/drifted.json"
assert "times with no shard count fail" "[ $rc -eq 1 ] && grep -q 'records no shard count' '$tmp/err' && ! branch_exists"
STUB_SHARDS=0 run "$tmp/drifted.json"
assert "a shard count of 0 fails" "[ $rc -eq 1 ] && grep -q 'records no shard count' '$tmp/err' && ! branch_exists"
STUB_ARTIFACTS="e2e-durations-1" run "$tmp/drifted.json"
assert "a run with no merged times fails, naming the artifact" "[ $rc -eq 1 ] && grep -q 'has no e2e-durations artifact to download' '$tmp/err' && ! branch_exists"
STUB_ARTIFACTS="e2e-durations:expired" run "$tmp/drifted.json"
assert "a run whose merged times expired fails, naming the artifact" "[ $rc -eq 1 ] && grep -q 'has no e2e-durations artifact to download' '$tmp/err' && ! grep -q 'run download' '$tmp/log'"

# The plan uses as many shards as the run planned, which its merged times
# record, even once the per-shard artifacts expired: three make three rows in
# the summary's table.
STUB_SHARDS=3 run "$tmp/close.json"
assert "the shard count comes from the merged times" "[ $rc -eq 0 ] && grep -q '^| 3 |' '$tmp/summary'"

# tests/e2e/README.md states the margin in percent; it must be the script's MARGIN.
margin="$(sed -nE 's/^MARGIN="\$\{MARGIN:-([0-9.]+)\}"$/\1/p' "$S")"
pct="$(py -I -c 'import sys; print(round(float(sys.argv[1]) * 100))' "$margin" 2>/dev/null)"
assert "the README states the script's margin ($margin)" \
  "[ -n '$pct' ] && tr -s '\n ' ' ' < '${HERE}/../tests/e2e/README.md' | grep -q 'more than ${pct}% longer than the fastest (the script.s \`MARGIN\`)'"

exit "$fail"
