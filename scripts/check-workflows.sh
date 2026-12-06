#!/usr/bin/env bash
# Lints the GitHub Actions workflows with actionlint: expressions, the needs
# graph, runner labels, action inputs, and each `run:` block through
# shellcheck when shellcheck is installed (GitHub's runners have it). It runs
# the pinned actionlint with `go run`, so nothing has to be installed; Go
# builds it once and caches it. .github/actionlint.yaml names the labels of
# continuo's self-hosted runners.
#
# Usage:
#   bash scripts/check-workflows.sh            # every workflow under .github/workflows
#   bash scripts/check-workflows.sh FILE...    # the named workflow files
#
# Exits non-zero when actionlint reports anything; each finding names the
# file, the line and the column.
set -euo pipefail

ACTIONLINT_VERSION="v1.7.12"

if [ "$#" -eq 0 ]; then
  cd "$(dirname "${BASH_SOURCE[0]}")/.."
fi
go run "github.com/rhysd/actionlint/cmd/actionlint@${ACTIONLINT_VERSION}" "$@"
