#!/usr/bin/env bash
# Runs the Go packages a branch changes many times under the race detector, to
# find a test that fails only now and then before CI does.
#
# The packages are those holding a .go file that differs from BASE (default
# origin/main): committed on the branch, changed in the working tree, or new
# and untracked. Each runs COUNT times (default 50) with -race, in its module:
# every go.work module, and cli, a module outside go.work, with GOWORK=off.
# tests/e2e is left out, since its tests need the running stack. The run uses
# no build tags, so a test that needs a database (-tags integration) is left to
# make test-go, and a package that holds only such tests is skipped. A base
# that does not exist (an unfetched origin/main, a shallow clone) fails the run.
#
#   make flake-check [BASE=origin/main] [COUNT=50]
#   scripts/flake-check.sh --list   # print "<module> <package>" lines, run nothing
set -euo pipefail

base="${BASE:-origin/main}"
count="${COUNT:-50}"
list=false
if [ "${1:-}" = "--list" ]; then
  list=true
fi

root="$(git rev-parse --show-toplevel)"
cd "$root"

# modules: every go.work module but tests/e2e, then cli when it is a module.
modules=()
while read -r m; do
  m="${m#./}"
  [ "$m" = "tests/e2e" ] && continue
  modules+=("$m")
done < <(awk '/^use \(/{u=1; next} u && /^\)/{u=0} u && NF {print $1} /^use [^(]/{print $2}' go.work)
if [ -f cli/go.mod ]; then
  modules+=("cli")
fi

# module_of FILE: the module that holds FILE, the longest matching folder.
module_of(){
  local best=""
  for m in "${modules[@]}"; do
    case "$1" in
      "$m"/*) [ ${#m} -gt ${#best} ] && best="$m" ;;
    esac
  done
  printf '%s' "$best"
}

if ! git rev-parse --verify --quiet "$base^{commit}" >/dev/null || ! git merge-base "$base" HEAD >/dev/null; then
  echo "flake-check: cannot compare with $base: no such commit, or no common history with HEAD (fetch it first)" >&2
  exit 2
fi
files="$(git diff --name-only --diff-filter=d "$base"...HEAD)
$(git diff --name-only --diff-filter=d HEAD)
$(git ls-files --others --exclude-standard)"
changed="$(printf '%s\n' "$files" | grep '\.go$' | sort -u || true)"

# buildable MODULE PACKAGE: whether PACKAGE has Go files a build with no tags
# reads, its tests included.
buildable(){
  local gowork=""
  [ "$1" = "cli" ] && gowork="off"
  [ -n "$(cd "$1" && GOWORK="$gowork" go list -e -f '{{if or .GoFiles .TestGoFiles .XTestGoFiles}}yes{{end}}' "$2" 2>/dev/null)" ]
}

pairs=""
while IFS= read -r f; do
  [ -n "$f" ] || continue
  [ -f "$f" ] || continue
  m="$(module_of "$f")"
  [ -n "$m" ] || continue
  dir="$(dirname "$f")"
  if [ "$dir" = "$m" ]; then
    rel="."
  else
    rel="./${dir#"$m"/}"
  fi
  pairs+="$m $rel"$'\n'
done <<< "$changed"
pairs="$(printf '%s' "$pairs" | sort -u)"

kept=""
while IFS= read -r pair; do
  [ -n "$pair" ] || continue
  if buildable "${pair% *}" "${pair#* }"; then
    kept+="$pair"$'\n'
  else
    echo "flake-check: skipping ${pair% *} ${pair#* }: it builds only with build tags" >&2
  fi
done <<< "$pairs"
pairs="$(printf '%s' "$kept")"

if $list; then
  [ -n "$pairs" ] && printf '%s\n' "$pairs"
  exit 0
fi
if [ -z "$pairs" ]; then
  echo "flake-check: no Go package to run (none differs from $base, or each builds only with build tags)"
  exit 0
fi

rc=0
for m in $(printf '%s\n' "$pairs" | awk '{print $1}' | sort -u); do
  pkgs=$(printf '%s\n' "$pairs" | awk -v m="$m" '$1 == m {print $2}')
  # shellcheck disable=SC2086 # one argument per package; no package holds a space
  echo "== flake-check $m: $(printf '%s ' $pkgs)x$count =="
  # shellcheck disable=SC2086 # one argument per package; no package holds a space
  if [ "$m" = "cli" ]; then
    (cd "$m" && GOWORK=off go test -race -count="$count" $pkgs) || rc=1
  else
    (cd "$m" && go test -race -count="$count" $pkgs) || rc=1
  fi
done
exit $rc
