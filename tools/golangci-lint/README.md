# tools/golangci-lint

This Go module names the golangci-lint version that `scripts/lint-go.sh` runs.
`make lint-go` and the `checks` job of `.github/workflows/ci-sharded.yml` both run it, so they run the same version.
Its `go.mod` is the only place that version is written.

## Files

* `go.mod` and `go.sum` hold the `tool` line for `github.com/golangci/golangci-lint/v2/cmd/golangci-lint`, the version it requires, and the checksums of that version's dependencies.
* `tools.go` is a blank import of golangci-lint behind the `tools` build tag, so no build compiles it.
  It makes the requirement a direct one.
  Dependabot gives a requirement marked `// indirect` no updates, and `go mod tidy` marks a module that only a `tool` line uses that way.

## Why a module of its own

golangci-lint has hundreds of dependencies.
In a module of its own they stay out of every component's `go.mod` and resolve to golangci-lint's own versions.
The module is no member of `go.work`, so every `go` command in this folder runs with `GOWORK=off`.

## How lint-go.sh runs it

`GOWORK=off go -C tools/golangci-lint tool -n golangci-lint` builds the tool with the Go version `go.work` names and prints the path of the binary in Go's build cache.
A second run on a warm cache builds nothing.
`lint-go.sh` runs that binary in each module, with the workspace on for the `go.work` members and off for `cli`.
Nothing is installed, and a golangci-lint on the machine's `PATH` is never used.
`ci-sharded.yml` writes no GitHub Actions cache (`TestCIShardedWritesNoActionsCache`), so each run of its `checks` job builds the tool once, in about 25 seconds on a GitHub-hosted runner.
That build happens in `make guards`, whose `scripts/lint-go-tagged-files_test.sh` runs `lint-go.sh` first, and `lint-go.sh --ci` then finds the tool in Go's build cache.

## Which files it reads

golangci-lint reads a Go file only when the build tags it sets satisfy the file's `//go:build` line.
`run.build-tags` in `.golangci.yml` sets `integration`, so the integration tests (`//go:build integration`, which `make test-go` runs with `-tags integration`) are linted like every other file.
It does not set `tools`, the tag of `tools.go` here, which no build compiles.

## Updating it

Dependabot lists this folder in the `gomod` entry of `.github/dependabot.yml`, in a group of its own, so each golangci-lint release opens one pull request that changes `go.mod` and `go.sum`.
A release can report findings the code did not have before, and that pull request fixes them.
To update by hand, run `GOWORK=off go get github.com/golangci/golangci-lint/v2@latest` and then `GOWORK=off go mod tidy` in this folder.

A golangci-lint release can need a newer Go than `go.work` names, because its `go` line follows the Go releases.
Then `TestGolangciLintVersionComesFromItsModule` fails, and `go.work` moves first.

## Tests

* `TestGolangciLintVersionComesFromItsModule` in `pkg/deploycheck` holds the module to the rules above: the `tool` line, a direct requirement, a `go` line that `go.work`'s Go version can build, no `go.work` membership, and no version pinned in `scripts/lint-go.sh`.
* `TestEveryGoModuleIsListedForDependabot` and `TestGolangciLintHasItsOwnDependabotGroup` in `pkg/deploycheck` hold `.github/dependabot.yml` to it.
* `scripts/lint-go_test.sh` runs `lint-go.sh` against stub `go` and golangci-lint commands.
* `scripts/lint-go-tagged-files_test.sh` runs `lint-go.sh` with the real Go toolchain, golangci-lint and `.golangci.yml` on a throwaway module: a finding in a `//go:build integration` test file fails the lint, and the module passes once the finding is gone.
* `TestGolangciLintReadsEveryTaggedFile` in `pkg/deploycheck` asks `go/build`, for every tracked Go file, whether the go command builds it with the tags of `run.build-tags` on linux/arm64, the platform of the `checks` job (its `//go:build` or `// +build` lines and its file name's suffix). It fails a file left out, unless setting the tags `tagsTheLintSkips` in that test lists, each with its reason, would have it read. It also fails when the `checks` job moves off a linux/arm64 runner.
