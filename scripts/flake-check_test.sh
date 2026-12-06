#!/usr/bin/env bash
# Test for scripts/flake-check.sh: which packages it runs. A throwaway git
# repository with a go.work of two modules, a module outside it (cli) and the
# e2e module stands in for continuo; --list prints the packages flake-check
# would run, so no test runs.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/flake-check_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }

repo="$tmp/repo"
mkdir -p "$repo"
cd "$repo" || exit 1
git init -q -b main
git config user.email test@example.com
git config user.name test
cat > go.work <<'WORK'
go 1.26

use (
	./alpha
	./beta
	./tests/e2e
)
WORK
for m in alpha beta tests/e2e cli; do
  mkdir -p "$m/sub"
  printf 'module example.com/%s\n' "$m" > "$m/go.mod"
  printf 'package sub\n' > "$m/sub/sub.go"
done
git add -A
git commit -q -m base

# list: runs flake-check --list against main; the listed packages in
# $tmp/out, the messages in $tmp/err.
list(){ BASE=main bash "$HERE/flake-check.sh" --list >"$tmp/out" 2>"$tmp/err"; rc=$?; }
has(){ grep -qxF "$1" "$tmp/out"; }

list
assert "no change lists nothing" "[ $rc -eq 0 ] && [ ! -s \"$tmp/out\" ]"

git checkout -q -b work
mkdir -p alpha/sub/deep
printf 'package deep\n' > alpha/sub/deep/deep_test.go
printf 'package sub\n// changed\n' > alpha/sub/sub.go
git add -A
git commit -q -m committed
printf 'package sub\n// uncommitted\n' > beta/sub/sub.go
printf 'package sub\n' > cli/sub/new_test.go
printf 'package sub\n// changed\n' > tests/e2e/sub/sub.go
printf 'docs\n' > alpha/README.md
printf 'package beta\n' > beta/root.go
mkdir -p alpha/tagged
printf '//go:build integration\n\npackage tagged\n' > alpha/tagged/tagged_test.go
list
assert "flake-check --list passes" "[ $rc -eq 0 ]"
assert "a committed change lists its package" "has 'alpha ./sub'"
assert "a new package lists itself" "has 'alpha ./sub/deep'"
assert "an uncommitted change lists its package" "has 'beta ./sub'"
assert "an untracked file of a module outside go.work lists its package" "has 'cli ./sub'"
assert "the e2e module is left out: its tests need the stack" "! grep -q '^tests/e2e' \"$tmp/out\""
assert "a file at a module's root lists the module's own package" "has 'beta .'"
assert "a package that builds only with -tags integration is left out" "! has 'alpha ./tagged'"
assert "the skipped package is named" "grep -q 'skipping alpha ./tagged' \"$tmp/err\""
assert "a change that is no Go file lists nothing" "[ \$(wc -l < \"$tmp/out\") -eq 5 ]"

git rm -q -r alpha/sub/deep
git commit -q -m 'remove deep'
list
assert "a package the branch deleted is left out" "! has 'alpha ./sub/deep'"

BASE=no-such-ref bash "$HERE/flake-check.sh" --list >"$tmp/out" 2>&1; rc=$?
assert "a base that does not exist fails, naming it" "[ $rc -ne 0 ] && grep -q 'no-such-ref' \"$tmp/out\""

# A branch that only deletes a file of a package that still exists lists that
# package. A clean clone of main holds no uncommitted change that would list
# it anyway.
git clone -q -b main "$repo" "$tmp/clone"
(
  cd "$tmp/clone" || exit 1
  git config user.email test@example.com
  git config user.name test
  printf 'package sub\n' > beta/sub/extra.go
  git add beta/sub/extra.go
  git commit -q -m 'extra file'
  git branch -q with-extra
  git rm -q beta/sub/extra.go
  git commit -q -m 'drop extra'
  BASE=with-extra bash "$HERE/flake-check.sh" --list
) >"$tmp/out" 2>"$tmp/err"; rc=$?
assert "a deleted file lists the package that still holds others" "[ $rc -eq 0 ] && has 'beta ./sub'"

# The run itself, with a stub go: each module's packages run with -race and the
# count, cli with GOWORK=off, and no database setting of the caller reaches
# the tests, so a test that needs one skips instead of writing to it.
mkdir -p "$tmp/bin"
cat > "$tmp/bin/go" <<'STUB'
#!/usr/bin/env bash
if [ "$1" = list ]; then
  [ -n "${STUB_LIST_FAILS:-}" ] && { echo "go: cannot load the workspace" >&2; exit 1; }
  echo yes
  exit 0
fi
printf 'go %s | %s | GOWORK=%s POSTGRES_HOST=%s REDIS_ADDR=%s NEO4J_URI=%s REQUIRE_TEST_DEPS=%s\n' \
  "$*" "$(basename "$PWD")" "${GOWORK:-}" "${POSTGRES_HOST:-}" "${REDIS_ADDR:-}" "${NEO4J_URI:-}" "${REQUIRE_TEST_DEPS:-}" >> "$STUB_LOG"
STUB
chmod +x "$tmp/bin/go"
git switch -q work
: > "$tmp/log"
PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" BASE=main COUNT=3 POSTGRES_HOST=localhost REDIS_ADDR=localhost:6379 \
  NEO4J_URI=bolt://localhost:7687 REQUIRE_TEST_DEPS=1 bash "$HERE/flake-check.sh" >"$tmp/out" 2>&1; rc=$?
assert "the run passes" "[ $rc -eq 0 ]"
assert "alpha's packages run with -race and the count" "grep -q '^go test -race -count=3 ./sub .*| alpha |' \"$tmp/log\""
assert "cli runs with GOWORK=off" "grep -q '| cli | GOWORK=off ' \"$tmp/log\""
assert "no database setting reaches the tests" \
  "! grep -qE 'POSTGRES_HOST=[^ ]|REDIS_ADDR=[^ ]|NEO4J_URI=[^ ]|REQUIRE_TEST_DEPS=[^ ]' \"$tmp/log\""

# A package go list cannot read fails the run, naming the failure, instead of
# being skipped as one that builds only with tags.
PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" STUB_LIST_FAILS=1 BASE=main bash "$HERE/flake-check.sh" --list >"$tmp/out" 2>&1; rc=$?
assert "a go list failure fails the run" "[ $rc -ne 0 ] && grep -q 'cannot load the workspace' \"$tmp/out\""

if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
