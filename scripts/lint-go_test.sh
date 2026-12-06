#!/usr/bin/env bash
# Test for lint-go.sh: golangci-lint runs with GOTOOLCHAIN set to the Go
# version go.work names (its toolchain line, else its go line), whatever Go
# the machine has, so local lint reads code the way CI's Go builds it. A
# fixture repository holds a copy of the script, and stub go and golangci-lint
# on PATH record the GOTOOLCHAIN each run sees, so nothing is installed.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/lint-go_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/err"; fi; }

mkdir -p "$tmp/bin"
cat > "$tmp/bin/go" <<'STUB'
#!/usr/bin/env bash
if [ "$*" = "env GOPATH" ]; then
  # STUB_GO_FAILS stands for a Go version that cannot be started, such as
  # one GOPROXY=off keeps from downloading.
  [ -n "${STUB_GO_FAILS:-}" ] && { echo "go: download $GOTOOLCHAIN: toolchain not available" >&2; exit 1; }
  echo "$STUB_GOPATH"; exit 0
fi
echo "unexpected go call: $*" >&2; exit 2
STUB
cat > "$tmp/bin/golangci-lint" <<'STUB'
#!/usr/bin/env bash
case "$1" in
  version) echo "golangci-lint has version ${STUB_LINT_VERSION} built with go1.27.2" ;;
  run) echo "${GOTOOLCHAIN:-<unset>} $(basename "$PWD")" >> "$STUB_LOG" ;;
  *) echo "unexpected golangci-lint call: $*" >&2; exit 2 ;;
esac
STUB
chmod +x "$tmp/bin/go" "$tmp/bin/golangci-lint"
pinned="$(sed -nE 's/^GOLANGCI_VERSION="v([^"]+)"$/\1/p' "$HERE/lint-go.sh")"

# repo GO_WORK: a fixture repository whose go.work holds GO_WORK, with one
# module, mod, that the --ci list names.
repo(){
  rm -rf "$tmp/repo"; mkdir -p "$tmp/repo/scripts" "$tmp/repo/mod"
  cp "$HERE/lint-go.sh" "$tmp/repo/scripts/"
  printf '%s\n' "$1" > "$tmp/repo/go.work"
  echo mod > "$tmp/repo/scripts/lint-ci-modules.txt"
}
# lint: runs the fixture's script with --ci; the exit code lands in $rc.
lint(){
  : > "$tmp/log"
  PATH="$tmp/bin:$PATH" STUB_GOPATH="$tmp/gopath" STUB_LOG="$tmp/log" STUB_LINT_VERSION="$pinned" \
    bash "$tmp/repo/scripts/lint-go.sh" --ci >"$tmp/out" 2>"$tmp/err"
  rc=$?
}

repo $'go 1.26.11\n\nuse ./mod'
lint
assert "golangci-lint runs with the go line's version" "[ $rc -eq 0 ] && [ \"\$(cat '$tmp/log')\" = 'go1.26.11 mod' ]"

repo $'go 1.26.0\n\ntoolchain go1.26.11\n\nuse ./mod'
lint
assert "a toolchain line wins over the go line" "[ $rc -eq 0 ] && [ \"\$(cat '$tmp/log')\" = 'go1.26.11 mod' ]"

repo $'go 1.26.11\n\nuse ./mod'
GOTOOLCHAIN=local lint
assert "the caller's GOTOOLCHAIN gives way to go.work's" "[ $rc -eq 0 ] && [ \"\$(cat '$tmp/log')\" = 'go1.26.11 mod' ]"

# Go accepts spaces before a directive.
repo $'  go 1.26.0\n\n  toolchain go1.26.11\n\nuse ./mod'
lint
assert "indented go and toolchain lines are read" "[ $rc -eq 0 ] && [ \"\$(cat '$tmp/log')\" = 'go1.26.11 mod' ]"

# A Go version that cannot start stops the script before it installs or runs
# anything, naming the version.
repo $'go 1.26.11\n\nuse ./mod'
STUB_GO_FAILS=1 lint
assert "a Go version that cannot start fails before linting" \
  "[ $rc -ne 0 ] && [ ! -s '$tmp/log' ] && grep -q 'cannot start go1.26.11' '$tmp/err'"

# Go names the first release of 1.26 go1.26.0; go1.26 is no toolchain.
repo $'go 1.26\n\nuse ./mod'
lint
assert "a go line with no patch number means its .0 release" "[ $rc -eq 0 ] && [ \"\$(cat '$tmp/log')\" = 'go1.26.0 mod' ]"

repo 'use ./mod'
lint
assert "a go.work with no Go version fails before linting" \
  "[ $rc -ne 0 ] && [ ! -s '$tmp/log' ] && grep -q 'go.work names no Go version' '$tmp/err'"

exit "$fail"
