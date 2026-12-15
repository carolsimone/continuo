#!/usr/bin/env bash
# Fails if a Go module of the repository does not build without its test files.
#
# `go vet` and golangci-lint load a package together with its _test.go files,
# so a non-test file that uses a name only a _test.go file declares passes both
# and the package builds only under `go test`. govulncheck and `go build` load
# packages without their tests and fail with `undefined: <name>`. This guard
# runs `go build ./...` (which never reads a _test.go file) in every module, so
# the gap fails `make guards` before a push.
#
# Every tracked go.mod is a module: the list is read from git, so a new module
# is checked once it is added to git, with no edit here. A module that go.work lists builds with the
# workspace, as the components do; any other module (cli, the e2e stubs,
# tools/golangci-lint) builds on its own with GOWORK=off.
set -uo pipefail

REPO_ROOT="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
# On macOS the packages build without cgo, the way every image builds its
# binaries (CGO_ENABLED=0 in each Dockerfile), so a host whose C toolchain
# cannot link still checks. Elsewhere cgo stays as the host has it, the
# Makefile's rule too. A CGO_ENABLED the caller sets always wins. HOST_OS is the
# host's kernel name; a test sets it to check both cases.
if [ "${HOST_OS:-$(uname -s)}" = Darwin ]; then
  export CGO_ENABLED="${CGO_ENABLED-0}"
fi
cd "$REPO_ROOT" || exit 1

# The directories go.work lists, one per line, in the form ls-files prints
# (no leading ./).
workspace_members() {
  [ -f go.work ] || return 0
  awk '
    /^use[ \t]*\(/ { inblock = 1; next }
    inblock && /^\)/ { inblock = 0; next }
    inblock { print $1; next }
    /^use[ \t]+[^(]/ { print $2 }
  ' go.work | sed 's#^\./##; s#/$##'
}

members="$(workspace_members)"
modules="$(git ls-files -- '*go.mod' | awk -F/ '$NF == "go.mod"' | sed 's#/\{0,1\}go\.mod$##')"

if [ -z "$modules" ]; then
  echo "check-go-build: no tracked go.mod found under ${REPO_ROOT}" >&2
  exit 1
fi

# build_module <dir>: go build ./... in the module, with the workspace when
# go.work lists it. -o /dev/null: a module with one main package would
# otherwise write its binary into the module directory.
build_module() {
  cd "$1" || return 1
  if printf '%s\n' "$members" | grep -qxF -- "$1"; then
    go build -o /dev/null ./... 2>&1
  else
    GOWORK=off go build -o /dev/null ./... 2>&1
  fi
}

fail=0
count=0
for m in $modules; do
  count=$((count + 1))
  dir="${m:-.}"
  if ! out="$(build_module "$dir")"; then
    echo "check-go-build: module '${dir}' does not build without its test files (go build ./...):" >&2
    echo "$out" | head -20 >&2
    echo "  A compile error that go vet and go test do not show usually means a non-test file uses a name only a _test.go file declares; move that declaration into a non-test file." >&2
    fail=1
  fi
done

if [ "$fail" -eq 0 ]; then
  echo "check-go-build: ok (${count} modules)"
fi
exit "$fail"
