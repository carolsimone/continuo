#!/usr/bin/env bash
# Test that lint-go.sh lints the Go files behind the integration build tag,
# with the real golangci-lint and the repository's .golangci.yml: a finding in
# a //go:build integration test file fails the lint, and the module passes
# once the finding is gone. A throwaway repository holds copies of lint-go.sh,
# .golangci.yml and the tools/golangci-lint module, a go.work with the
# repository's go and toolchain lines, and one module. lint-go.sh builds the
# golangci-lint that tools/golangci-lint names, as it does in CI, into Go's
# build cache, so a machine that has linted before builds nothing.
set -uo pipefail
# The lint reads the build tags .golangci.yml names, never tags the caller put
# in GOFLAGS, and the throwaway repository's go.work, never the caller's. An
# empty GOFLAGS would fall back to one set with `go env -w`, so GOFLAGS sets
# an empty tag list.
unset GOWORK GOTOOLCHAIN
export GOFLAGS=-tags=
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/lint-go-tagged-files_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }

repo="$tmp/repo"
mkdir -p "$repo/scripts" "$repo/tools" "$repo/mod"
cp "$ROOT/scripts/lint-go.sh" "$repo/scripts/"
cp "$ROOT/.golangci.yml" "$repo/"
cp -R "$ROOT/tools/golangci-lint" "$repo/tools/"
{ grep -E '^[[:space:]]*(go|toolchain)[[:space:]]' "$ROOT/go.work"; printf '\nuse ./mod\n'; } > "$repo/go.work"
go_line="$(sed -nE 's/^[[:space:]]*go[[:space:]]+([0-9][^[:space:]]*).*/\1/p' "$ROOT/go.work" | head -1)"
printf 'module example.com/mod\n\ngo %s\n' "$go_line" > "$repo/mod/go.mod"
printf 'package mod\n' > "$repo/mod/mod.go"

# lint: runs lint-go.sh on the module, with a lint cache of its own, so no
# result cached for another copy of the same file stands in for this run, and
# a temporary folder of its own, which holds golangci-lint's lock, so a lint
# running elsewhere on the machine does not stop it; the exit code lands in $rc.
lint(){
  (cd "$repo" && TMPDIR="$tmp" GOLANGCI_LINT_CACHE="$tmp/lint-cache" bash scripts/lint-go.sh mod) >"$tmp/out" 2>&1
  rc=$?
}

# int64(u) of a uint64 overflows past math.MaxInt64: gosec reports it as G115.
cat > "$repo/mod/mod_integration_test.go" <<'GO'
//go:build integration

package mod

// Narrow converts u to an int64.
func Narrow(u uint64) int64 { return int64(u) }
GO
lint
assert "a finding in an integration-tagged test file fails the lint, naming the file and the rule" \
  "[ $rc -ne 0 ] && grep -q 'mod_integration_test.go:6' '$tmp/out' && grep -q 'G115' '$tmp/out'"

# Every uint32 fits in an int64.
cat > "$repo/mod/mod_integration_test.go" <<'GO'
//go:build integration

package mod

// Widen converts u to an int64.
func Widen(u uint32) int64 { return int64(u) }
GO
lint
assert "the module passes once the finding is gone" "[ $rc -eq 0 ]"

exit "$fail"
