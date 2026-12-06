#!/usr/bin/env bash
# Runs golangci-lint across the Go modules, or one named module.
#
# This is the single primitive shared by `make lint-go` and CI, so local and CI
# run byte-identical rules. The module list is derived from go.work (the
# authoritative workspace registry) plus the cli module, which lives outside the
# workspace by design (see AGENTS.md). We never scan for go.mod files, because
# .claude/worktrees/ holds full stale copies of every module.
#
# It runs with the Go version go.work names, not the machine's (GOTOOLCHAIN,
# below), so a machine with a newer Go lints the way CI does.
#
# Usage:
#   scripts/lint-go.sh                 # lint every module
#   scripts/lint-go.sh run-controller  # lint one module
#   scripts/lint-go.sh --ci            # lint only modules listed in scripts/lint-ci-modules.txt
set -uo pipefail

# Single source of truth for the pinned version. Bump here only.
GOLANGCI_VERSION="v2.12.2"

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

# golangci-lint reads the packages the go command builds, so the go command
# must be the Go version the repository names: on a machine with a newer Go,
# the pinned golangci-lint cannot read what that Go builds. GOTOOLCHAIN makes
# every go command below use go.work's toolchain line, else its go line,
# whatever Go is installed; Go downloads that version once into its module
# cache. CI installs the same version, so there the go command changes nothing.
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

# The first go command starts go.work's Go version, downloading it when the
# machine lacks it; a version that cannot start (GOPROXY=off with no cached
# copy, no network) stops the script here, before anything is installed.
if ! gopath="$(go env GOPATH)" || [ -z "${gopath}" ]; then
  echo "error: cannot start ${GOTOOLCHAIN}, the Go version go.work names; see the go error above" >&2
  exit 1
fi
gopath_bin="${gopath}/bin"

install_golangci() {
  if command -v golangci-lint >/dev/null 2>&1 && \
     golangci-lint version 2>/dev/null | grep -q "${GOLANGCI_VERSION#v}"; then
    return 0
  fi
  echo "Installing golangci-lint ${GOLANGCI_VERSION}..."
  curl -sSfL https://raw.githubusercontent.com/golangci/golangci-lint/HEAD/install.sh \
    | sh -s -- -b "${gopath_bin}" "${GOLANGCI_VERSION}"
}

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

install_golangci
export PATH="${gopath_bin}:${PATH}"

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
    ( cd "${m}" && GOWORK=off golangci-lint run ./... ) || rc=1
  else
    ( cd "${m}" && golangci-lint run ./... ) || rc=1
  fi
done

exit "${rc}"
