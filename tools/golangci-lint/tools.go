//go:build tools

// This file is never compiled: the build tag keeps it out of every build.
// It exists so that go.mod requires golangci-lint directly. Dependabot skips a
// requirement marked // indirect, which `go mod tidy` writes for a module that
// only a tool line uses. See README.md.
package tools

import _ "github.com/golangci/golangci-lint/v2/cmd/golangci-lint"
