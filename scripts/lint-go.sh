#!/usr/bin/env bash
# Runs golangci-lint across the Go modules, or one named module.
#
# This is the single primitive shared by `make lint-go` and CI, so local and CI
# run byte-identical rules. The module list is derived from go.work (the
# authoritative workspace registry) plus the cli module, which lives outside the
# workspace by design (see AGENTS.md). We never scan for go.mod files, because
# .claude/worktrees/ holds full stale copies of every module.
#
# The golangci-lint version is the one tools/golangci-lint/go.mod requires, so
# Dependabot moves it like any other dependency. `go tool -n` builds that
# module's tool once into Go's build cache and names the binary, so a second run
# on a warm cache builds nothing.
#
# It runs with the Go version go.work names, not the machine's (GOTOOLCHAIN,
# below), so a machine with a newer Go lints the way CI does.
#
# Usage:
#   scripts/lint-go.sh                 # lint every module
#   scripts/lint-go.sh run-controller  # lint one module
#   scripts/lint-go.sh --ci            # lint only modules listed in scripts/lint-ci-modules.txt
set -uo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

# golangci-lint reads the packages the go command builds, so the go command
# must be the Go version the repository names, and golangci-lint must be built
# by that same Go: on a machine with a newer Go, a golangci-lint built by an
# older Go cannot read what that Go builds. GOTOOLCHAIN makes every go command
# below use go.work's toolchain line, else its go line, whatever Go is installed;
# Go downloads that version once into its module cache. CI installs the same
# version, so there the go command changes nothing.
go_version="$(sed -nE 's/^[[:space:]]*toolchain[[:space:]]+go([0-9][^[:space:]]*).*/\1/p' go.work | head -1)"
[ -n "${go_version}" ] || go_version="$(sed -nE 's/^[[:space:]]*go[[:space:]]+([0-9][^[:space:]]*).*/\1/p' go.work | head -1)"
if [ -z "${go_version}" ]; then
  echo "error: go.work names no Go version (no go or toolchain line)" >&2
  exit 1
fi
# Go names the first release of a minor version with its .0 (go1.26.0), so a
# go line of 1.26 means that release.
[[ "${go_version}" =~ ^[0-9]+\.[0-9]+$ ]] && go_version="${go_version}.0"
export GOTOOLCHAIN="go${go_version}"

# On macOS golangci-lint reads the packages without cgo, the way every image
# builds its binaries (CGO_ENABLED=0 in each Dockerfile), so a host whose C
# toolchain cannot link still lints. Elsewhere cgo stays as the host has it,
# the Makefile's rule too. A CGO_ENABLED the caller sets always wins. HOST_OS
# is the host's kernel name; a test sets it to check both cases.
if [ "${HOST_OS:-$(uname -s)}" = Darwin ]; then
  export CGO_ENABLED="${CGO_ENABLED:-0}"
fi

# The first go command starts go.work's Go version, downloading it when the
# machine lacks it; a version that cannot start (GOPROXY=off with no cached
# copy, no network) stops the script here, before anything is built.
if ! go env GOVERSION >/dev/null; then
  echo "error: cannot start ${GOTOOLCHAIN}, the Go version go.work names; see the go error above" >&2
  exit 1
fi

# The binary of the tool tools/golangci-lint/go.mod names. That module is no
# go.work member, so the go command runs outside the workspace (GOWORK=off) to
# read it; the lint runs below keep the workspace, which their modules need.
# The go command prints one line, the binary's path; anything else is no path.
tool_module="tools/golangci-lint"
if ! golangci_lint="$(GOWORK=off go -C "${tool_module}" tool -n golangci-lint)" \
   || [ -z "${golangci_lint}" ] || [[ "${golangci_lint}" == *$'\n'* ]]; then
  echo "error: cannot build golangci-lint from ${tool_module}; see the go error above" >&2
  exit 1
fi

# Authoritative workspace members + cli (outside go.work by design). Only this
# path needs jq (to read go.work); the --ci path reads a static file, so the CI
# gate does not depend on jq being installed on the runner.
modules() {
  if ! command -v jq >/dev/null 2>&1; then
    echo "error: jq is required to derive the module list from go.work" >&2
    exit 1
  fi
  go work edit -json | jq -r '.Use[].DiskPath'
  echo "./cli"
}

if [ "${1:-}" = "--ci" ]; then
  targets="$(sed -e 's/#.*//' -e '/^[[:space:]]*$/d' scripts/lint-ci-modules.txt | sed 's#^[[:space:]]*#./#')"
elif [ "$#" -ge 1 ]; then
  targets="./$1"
else
  targets="$(modules)"
fi

rc=0
for m in ${targets}; do
  echo "==> linting ${m}"
  if [ "${m}" = "./cli" ]; then
    # cli is nested under the repo root's go.work but is deliberately not a
    # member (see AGENTS.md). Go's workspace auto-detection would otherwise
    # walk up and pick up the root go.work anyway, so force it off and let
    # cli's own self-contained go.mod resolve instead.
    ( cd "${m}" && GOWORK=off "${golangci_lint}" run ./... ) || rc=1
  else
    ( cd "${m}" && "${golangci_lint}" run ./... ) || rc=1
  fi
done

exit "${rc}"
