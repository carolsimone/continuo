#!/usr/bin/env bash
# Test for lint-go.sh: golangci-lint is the version tools/golangci-lint/go.mod
# requires, which `go tool -n` builds (once, into Go's build cache) and names,
# and it runs with GOTOOLCHAIN set to the Go version go.work names (its
# toolchain line, else its go line), whatever Go the machine has, so local lint
# reads code the way CI's Go builds it. A fixture repository holds a copy of the
# script, and stub go and golangci-lint record what each run sees, so nothing
# is built or installed.
set -uo pipefail
# The runs below read GOWORK, GOFLAGS and GOTOOLCHAIN as the script sets them,
# whatever the caller exported.
unset GOWORK GOFLAGS GOTOOLCHAIN
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/lint-go_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/err"; fi; }

mkdir -p "$tmp/bin" "$tmp/built"
# The stub go answers the two calls lint-go.sh makes: env GOVERSION, which
# starts go.work's Go version, and the tool module's `tool -n golangci-lint`,
# which prints the path of the built binary. The tool call is logged with the
# GOWORK and GOTOOLCHAIN it sees.
cat > "$tmp/bin/go" <<'STUB'
#!/usr/bin/env bash
case "$*" in
  "env GOVERSION")
    # STUB_GO_FAILS stands for a Go version that cannot be started, such as
    # one GOPROXY=off keeps from downloading.
    [ -n "${STUB_GO_FAILS:-}" ] && { echo "go: download $GOTOOLCHAIN: toolchain not available" >&2; exit 1; }
    echo "$GOTOOLCHAIN"; exit 0 ;;
  "-C tools/golangci-lint tool -n golangci-lint")
    echo "tool GOWORK=${GOWORK:-<unset>} GOTOOLCHAIN=${GOTOOLCHAIN:-<unset>}" >> "$STUB_TOOL_LOG"
    # STUB_TOOL_FAILS stands for a tool module that does not build,
    # STUB_TOOL_SILENT for a go that names no binary, and STUB_TOOL_TWO_LINES
    # for one that prints more than the binary's path.
    [ -n "${STUB_TOOL_FAILS:-}" ] && { echo "go: github.com/golangci/golangci-lint/v2/cmd/golangci-lint: build failed" >&2; exit 1; }
    [ -n "${STUB_TOOL_SILENT:-}" ] && exit 0
    [ -n "${STUB_TOOL_TWO_LINES:-}" ] && echo "go: downloading something"
    echo "$STUB_BUILT/golangci-lint"; exit 0 ;;
esac
echo "unexpected go call: $*" >&2; exit 2
STUB
# The binary the tool call names. Each run is logged with the GOTOOLCHAIN and
# GOWORK it sees and the module it runs in, and, in a log of its own, with the
# CGO_ENABLED it sees.
cat > "$tmp/built/golangci-lint" <<'STUB'
#!/usr/bin/env bash
case "$1" in
  run) echo "${GOTOOLCHAIN:-<unset>} $(basename "$PWD") GOWORK=${GOWORK:-<unset>}" >> "$STUB_LOG"
       echo "CGO_ENABLED=${CGO_ENABLED:-<unset>}" >> "$STUB_LOG.cgo" ;;
  *) echo "unexpected golangci-lint call: $*" >&2; exit 2 ;;
esac
STUB
# A golangci-lint on PATH that must never run: the script uses the tool
# module's binary, whatever a machine has installed.
cat > "$tmp/bin/golangci-lint" <<'STUB'
#!/usr/bin/env bash
echo "the golangci-lint on PATH ran: $*" >&2
exit 3
STUB
chmod +x "$tmp/bin/go" "$tmp/built/golangci-lint" "$tmp/bin/golangci-lint"

# repo GO_WORK: a fixture repository whose go.work holds GO_WORK, with the
# modules mod and cli, which the --ci list names.
repo(){
  rm -rf "$tmp/repo"; mkdir -p "$tmp/repo/scripts" "$tmp/repo/mod" "$tmp/repo/cli" "$tmp/repo/tools/golangci-lint"
  cp "$HERE/lint-go.sh" "$tmp/repo/scripts/"
  printf '%s\n' "$1" > "$tmp/repo/go.work"
  printf 'mod\ncli\n' > "$tmp/repo/scripts/lint-ci-modules.txt"
}
# lint: runs the fixture's script with --ci; the exit code lands in $rc.
lint(){
  : > "$tmp/log"; : > "$tmp/log.cgo"; : > "$tmp/tool-log"
  env -u CGO_ENABLED PATH="$tmp/bin:$PATH" STUB_BUILT="$tmp/built" STUB_LOG="$tmp/log" STUB_TOOL_LOG="$tmp/tool-log" \
    bash "$tmp/repo/scripts/lint-go.sh" --ci >"$tmp/out" 2>"$tmp/err"
  rc=$?
}

repo $'go 1.26.11\n\nuse ./mod'
lint
assert "golangci-lint runs with the go line's version" \
  "[ $rc -eq 0 ] && [ \"\$(cat '$tmp/log')\" = \"\$(printf 'go1.26.11 mod GOWORK=<unset>\ngo1.26.11 cli GOWORK=off')\" ]"

repo $'go 1.26.0\n\ntoolchain go1.26.11\n\nuse ./mod'
lint
assert "a toolchain line wins over the go line" "[ $rc -eq 0 ] && grep -q '^go1.26.11 mod ' '$tmp/log'"

repo $'go 1.26.11\n\nuse ./mod'
GOTOOLCHAIN=local lint
assert "the caller's GOTOOLCHAIN gives way to go.work's" "[ $rc -eq 0 ] && grep -q '^go1.26.11 mod ' '$tmp/log'"

# Go accepts spaces before a directive.
repo $'  go 1.26.0\n\n  toolchain go1.26.11\n\nuse ./mod'
lint
assert "indented go and toolchain lines are read" "[ $rc -eq 0 ] && grep -q '^go1.26.11 mod ' '$tmp/log'"

# The tool module builds with the same Go that go.work names, and outside the
# workspace: the module is not a go.work member, so a workspace would refuse it.
repo $'go 1.26.11\n\nuse ./mod'
lint
assert "the tool module's binary is built once, outside the workspace, by go.work's Go" \
  "[ \"\$(cat '$tmp/tool-log')\" = 'tool GOWORK=off GOTOOLCHAIN=go1.26.11' ]"

# Module builds and runs share nothing but the binary: a workspace module lints
# inside the workspace, so it reads its sibling modules.
assert "a workspace module is linted with the workspace on" "grep -q '^go1.26.11 mod GOWORK=<unset>\$' '$tmp/log'"
assert "cli is linted with the workspace off" "grep -q '^go1.26.11 cli GOWORK=off\$' '$tmp/log'"

# The binary on PATH is never used, and nothing is installed.
assert "the golangci-lint on PATH does not run" "! grep -q 'on PATH ran' '$tmp/err'"

# A tool module that does not build stops the script before it lints anything.
repo $'go 1.26.11\n\nuse ./mod'
STUB_TOOL_FAILS=1 lint
assert "a tool module that does not build fails before linting" \
  "[ $rc -ne 0 ] && [ ! -s '$tmp/log' ] && grep -q 'cannot build golangci-lint from tools/golangci-lint' '$tmp/err'"

# A go that prints no path, or more than the path, names no binary to run: the
# script stops before it lints, and says why, instead of failing in every module.
repo $'go 1.26.11\n\nuse ./mod'
STUB_TOOL_SILENT=1 lint
assert "a tool call that names no binary fails before linting" \
  "[ $rc -ne 0 ] && [ ! -s '$tmp/log' ] && grep -q 'cannot build golangci-lint from tools/golangci-lint' '$tmp/err'"

repo $'go 1.26.11\n\nuse ./mod'
STUB_TOOL_TWO_LINES=1 lint
assert "a tool call that prints more than one line fails before linting" \
  "[ $rc -ne 0 ] && [ ! -s '$tmp/log' ] && grep -q 'cannot build golangci-lint from tools/golangci-lint' '$tmp/err'"

# A Go version that cannot start stops the script before it builds or runs
# anything, naming the version.
repo $'go 1.26.11\n\nuse ./mod'
STUB_GO_FAILS=1 lint
assert "a Go version that cannot start fails before linting" \
  "[ $rc -ne 0 ] && [ ! -s '$tmp/log' ] && [ ! -s '$tmp/tool-log' ] && grep -q 'cannot start go1.26.11' '$tmp/err'"

# Go names the first release of 1.26 go1.26.0; go1.26 is no toolchain.
repo $'go 1.26\n\nuse ./mod'
lint
assert "a go line with no patch number means its .0 release" "[ $rc -eq 0 ] && grep -q '^go1.26.0 mod ' '$tmp/log'"

repo 'use ./mod'
lint
assert "a go.work with no Go version fails before linting" \
  "[ $rc -ne 0 ] && [ ! -s '$tmp/log' ] && grep -q 'go.work names no Go version' '$tmp/err'"

# On macOS golangci-lint reads the packages without cgo, as every image builds
# them, so a host whose C toolchain cannot link still lints; elsewhere cgo
# stays as the host has it, and a CGO_ENABLED the caller sets always wins.
repo $'go 1.26.11\n\nuse ./mod'
HOST_OS=Darwin lint
assert "on macOS golangci-lint runs without cgo" "[ $rc -eq 0 ] && grep -qx 'CGO_ENABLED=0' '$tmp/log.cgo'"
HOST_OS=Linux lint
assert "on Linux golangci-lint keeps the host's cgo" "[ $rc -eq 0 ] && grep -qx 'CGO_ENABLED=<unset>' '$tmp/log.cgo'"
: > "$tmp/log"; : > "$tmp/log.cgo"
HOST_OS=Darwin CGO_ENABLED=1 PATH="$tmp/bin:$PATH" STUB_BUILT="$tmp/built" STUB_LOG="$tmp/log" STUB_TOOL_LOG="$tmp/tool-log" \
  bash "$tmp/repo/scripts/lint-go.sh" --ci >"$tmp/out" 2>"$tmp/err"
assert "a CGO_ENABLED the caller sets wins on macOS" "grep -qx 'CGO_ENABLED=1' '$tmp/log.cgo'"

exit "$fail"
