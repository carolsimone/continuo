#!/usr/bin/env bash
# Exercises scripts/check-go-build.sh against throwaway git repositories, with
# the real go toolchain.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/check-go-build_test.XXXXXX")"
trap 'rm -rf "$tmp"' EXIT

# The fixtures import only the standard library, so no network and no newer
# toolchain is needed.
export GOPROXY=off GOTOOLCHAIN=local GOFLAGS=

new_repo() {
  mkdir -p "$1"
  git -C "$1" init -q
}

# add_module <repo> <dir> <name>: a module that has a main.go and a go.mod.
add_module() {
  local repo="$1" dir="$2" name="$3"
  mkdir -p "$repo/$dir"
  printf 'module example.com/%s\n\ngo 1.22\n' "$name" > "$repo/$dir/go.mod"
  printf 'package main\n\nfunc main() {}\n' > "$repo/$dir/main.go"
}

track() {
  git -C "$1" add -A
}

run_guard() {
  bash "$here/check-go-build.sh" "$1"
}

# 1. A non-test file uses a type that only a _test.go file declares: fail, and
# name the module and the file.
new_repo "$tmp/leak"
add_module "$tmp/leak" svc svc
printf 'package main\n\nvar _ = helper{}\n' > "$tmp/leak/svc/use.go"
printf 'package main\n\ntype helper struct{}\n' > "$tmp/leak/svc/helper_test.go"
track "$tmp/leak"
if out="$(run_guard "$tmp/leak" 2>&1)"; then
  echo "FAIL: a non-test file that uses a name only a _test.go file declares must fail"; exit 1
fi
case "$out" in *"module 'svc'"*) ;; *) echo "FAIL: the failure must name the module svc; got: $out"; exit 1 ;; esac
case "$out" in *"use.go:"*) ;; *) echo "FAIL: the failure must name the file use.go; got: $out"; exit 1 ;; esac
case "$out" in *"undefined: helper"*) ;; *) echo "FAIL: the failure must print the compiler's error; got: $out"; exit 1 ;; esac

# 2. The same module with the type in a non-test file: pass.
new_repo "$tmp/fixed"
add_module "$tmp/fixed" svc svc
printf 'package main\n\nvar _ = helper{}\n' > "$tmp/fixed/svc/use.go"
printf 'package main\n\ntype helper struct{}\n' > "$tmp/fixed/svc/helper.go"
track "$tmp/fixed"
run_guard "$tmp/fixed" >/dev/null || { echo "FAIL: a module whose non-test files build must pass"; exit 1; }

# 3. The guard builds every module of the repository, the broken one among them
# even when another builds.
new_repo "$tmp/two"
add_module "$tmp/two" good good
add_module "$tmp/two" deep/bad bad
printf 'package main\n\nvar _ = helper{}\n' > "$tmp/two/deep/bad/use.go"
printf 'package main\n\ntype helper struct{}\n' > "$tmp/two/deep/bad/helper_test.go"
track "$tmp/two"
if out="$(run_guard "$tmp/two" 2>&1)"; then
  echo "FAIL: one broken module among two must fail"; exit 1
fi
case "$out" in *"deep/bad"*) ;; *) echo "FAIL: the failure must name the module deep/bad; got: $out"; exit 1 ;; esac

# 4. A module of go.work builds as part of the workspace (it imports another
# member by a path only the workspace resolves), and a module outside go.work
# builds on its own.
new_repo "$tmp/work"
add_module "$tmp/work" lib lib
printf 'package lib\n\nfunc Name() string { return "lib" }\n' > "$tmp/work/lib/lib.go"
rm "$tmp/work/lib/main.go"
add_module "$tmp/work" app app
printf 'package main\n\nimport "example.com/lib"\n\nfunc main() { _ = lib.Name() }\n' > "$tmp/work/app/main.go"
printf 'module example.com/app\n\ngo 1.22\n\nrequire example.com/lib v0.0.0\n' > "$tmp/work/app/go.mod"
add_module "$tmp/work" outside outside
printf 'go 1.22\n\nuse (\n\t./lib\n\t./app\n)\n' > "$tmp/work/go.work"
track "$tmp/work"
run_guard "$tmp/work" >/dev/null || { echo "FAIL: a workspace member must build with the workspace, and a module outside it on its own"; exit 1; }

# 5. A repository with no Go module is an error, not a silent pass.
new_repo "$tmp/none"
printf 'x\n' > "$tmp/none/README.md"
track "$tmp/none"
if out="$(run_guard "$tmp/none" 2>&1)"; then
  echo "FAIL: a repository with no go.mod must fail"; exit 1
fi
case "$out" in *"no tracked go.mod found"*) ;; *) echo "FAIL: the failure must say no go.mod was found; got: $out"; exit 1 ;; esac

# 5b. A go.mod at the repository root is a module like any other: a broken root
# module fails even when another module builds, and a root module alone is
# found and passes.
new_repo "$tmp/root"
add_module "$tmp/root" . root
add_module "$tmp/root" sub sub
printf 'package main\n\nvar _ = helper{}\n' > "$tmp/root/use.go"
printf 'package main\n\ntype helper struct{}\n' > "$tmp/root/helper_test.go"
track "$tmp/root"
if out="$(run_guard "$tmp/root" 2>&1)"; then
  echo "FAIL: a broken root module must fail"; exit 1
fi
case "$out" in *"module '.'"*"use.go:"*) ;; *) echo "FAIL: the failure must name the root module and use.go; got: $out"; exit 1 ;; esac
new_repo "$tmp/rootonly"
add_module "$tmp/rootonly" . rootonly
track "$tmp/rootonly"
run_guard "$tmp/rootonly" >/dev/null || { echo "FAIL: a repository whose only module is at the root must pass"; exit 1; }

# 6. The cgo rule: on macOS the build runs without cgo unless the caller sets
# CGO_ENABLED; elsewhere it leaves the host's default. The module builds only
# with cgo on (its one definition sits behind the cgo build tag, with no C in
# it, so no C toolchain is needed).
new_repo "$tmp/cgo"
add_module "$tmp/cgo" svc svc
printf 'package main\n\nvar _ = mode()\n' > "$tmp/cgo/svc/use.go"
printf '//go:build cgo\n\npackage main\n\nfunc mode() string { return "cgo" }\n' > "$tmp/cgo/svc/cgo.go"
track "$tmp/cgo"
host_default="$(cd "$tmp/cgo/svc" && env -u CGO_ENABLED GOWORK=off go env CGO_ENABLED)"
if HOST_OS=Darwin env -u CGO_ENABLED bash "$here/check-go-build.sh" "$tmp/cgo" >/dev/null 2>&1; then
  echo "FAIL: on macOS the guard must build without cgo"; exit 1
fi
HOST_OS=Darwin CGO_ENABLED=1 bash "$here/check-go-build.sh" "$tmp/cgo" >/dev/null 2>&1 || { echo "FAIL: a CGO_ENABLED the caller sets must win on macOS"; exit 1; }
if HOST_OS=Linux env -u CGO_ENABLED bash "$here/check-go-build.sh" "$tmp/cgo" >/dev/null 2>&1; then
  linux_result=built
else
  linux_result=failed
fi
if [ "$host_default" = 1 ] && [ "$linux_result" != built ]; then
  echo "FAIL: off macOS the guard must leave cgo as the host has it (on)"; exit 1
fi
if [ "$host_default" != 1 ] && [ "$linux_result" != failed ]; then
  echo "FAIL: off macOS the guard must leave cgo as the host has it (off)"; exit 1
fi

echo "check-go-build_test: ok"
