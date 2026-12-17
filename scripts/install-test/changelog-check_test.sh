#!/usr/bin/env bash
# Test for changelog-check.sh and changelog-placement-check.sh. Each case
# builds a throwaway git repository holding copies of both scripts, a fixture
# chart and a fixture topology-controller/pyproject.toml, commits a base
# CHANGELOG.md and the PR's version of it, and runs changelog-check.sh with
# BASE_SHA set to the base commit.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/changelog-check_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; [ -f "$out" ] && sed 's/^/    /' "$out"; fi; }

export GIT_AUTHOR_NAME=t GIT_AUTHOR_EMAIL=t@t GIT_COMMITTER_NAME=t GIT_COMMITTER_EMAIL=t@t
g(){ git -C "$repo" -c commit.gpgsign=false -c core.hooksPath=/dev/null "$@"; }
commit(){ g add -A && g commit -q -m "$1" && g rev-parse HEAD; }

BASE_CHANGELOG='# Changelog

Notes on how this file is kept.

## [Unreleased]

### Added
- pending value.

## [0.2.0] - 2026-10-26

Intro of 0.2.0. **MINOR.**

### Added
- foo value.

## [0.1.0] - 2026-10-20

First release.'

# new_repo NAME: a repository whose base commit holds the chart continuo with
# its library chart continuo-lib, the chart continuo-worker, a
# topology-controller that pins continuo-contracts 0.2.0, and BASE_CHANGELOG
# as each chart's CHANGELOG.md; sets $repo, $base and $out.
new_repo(){
  repo="$tmp/$1"; out="$tmp/$1.out"
  git init -q -b main "$repo"
  mkdir -p "$repo/scripts/install-test" "$repo/deploy/continuo/templates" "$repo/topology-controller" \
    "$repo/deploy/continuo/charts/continuo-lib/templates" "$repo/deploy/continuo-worker/templates"
  cp "$HERE/changelog-check.sh" "$HERE/changelog-placement-check.sh" "$repo/scripts/install-test/"
  printf 'a: 1\n' > "$repo/deploy/continuo/values.yaml"
  printf 'user continuo_x on ~continuo:a -@all +ping\n' > "$repo/deploy/redis-acl-rules.acl"
  printf 'dependencies = [\n    "sqlglot>=30.30.0",\n    "continuo-contracts==0.2.0",\n]\n' > "$repo/topology-controller/pyproject.toml"
  printf '%s\n' "$BASE_CHANGELOG" > "$repo/deploy/continuo/CHANGELOG.md"
  printf '{{- define "lib.x" -}}1{{- end -}}\n' > "$repo/deploy/continuo/charts/continuo-lib/templates/_x.tpl"
  printf 'b: 1\n' > "$repo/deploy/continuo-worker/values.yaml"
  printf '%s\n' "$BASE_CHANGELOG" > "$repo/deploy/continuo-worker/CHANGELOG.md"
  base="$(commit base)"
}
# edit_changelog SED-ARGS...: edits the repository's CHANGELOG.md with sed.
edit_changelog(){
  local f="$repo/deploy/continuo/CHANGELOG.md"
  sed "$@" "$f" > "$f.new" && mv "$f.new" "$f"
}
touch_rules(){ printf 'user continuo_x on ~continuo:a -@all +ping +xadd\n' > "$repo/deploy/redis-acl-rules.acl"; }
touch_chart(){ printf 'a: 2\n' > "$repo/deploy/continuo/values.yaml"; }
touch_worker_chart(){ printf 'b: 2\n' > "$repo/deploy/continuo-worker/values.yaml"; }
touch_lib(){ printf '{{- define "lib.x" -}}2{{- end -}}\n' > "$repo/deploy/continuo/charts/continuo-lib/templates/_x.tpl"; }
# edit_worker_changelog SED-ARGS...: edits continuo-worker's CHANGELOG.md with sed.
edit_worker_changelog(){
  local f="$repo/deploy/continuo-worker/CHANGELOG.md"
  sed "$@" "$f" > "$f.new" && mv "$f.new" "$f"
}
# pin_contracts VERSION: moves topology-controller's continuo-contracts pin.
pin_contracts(){
  local f="$repo/topology-controller/pyproject.toml"
  sed "s/continuo-contracts==[0-9.]*/continuo-contracts==$1/" "$f" > "$f.new" && mv "$f.new" "$f"
}
check(){ BASE_SHA="$1" bash "$repo/scripts/install-test/changelog-check.sh" >"$out" 2>&1; rc=$?; }

ADD_UNRELEASED='s/^- pending value\.$/&\n- bar value./'
ADD_RULE_NOTE='s/^- pending value\.$/&\n- The Redis rule of continuo_x gains +xadd./'
ADD_RELEASED='s/^- foo value\.$/&\n- bar value./'
CUT='s/^## \[Unreleased\]$/&\n\n## [0.3.0] - 2026-10-27\n\nIntro of 0.3.0. **MINOR.**/'

# A new bullet under [Unreleased] is where entries belong.
new_repo unreleased
touch_chart; edit_changelog "$ADD_UNRELEASED"
commit pr >/dev/null; check "$base"
assert "a bullet under [Unreleased] passes" "[ $rc -eq 0 ]"

# A bullet under a released version fails, naming the line and the section.
new_repo released
touch_chart; edit_changelog "$ADD_RELEASED"
commit pr >/dev/null; check "$base"
assert "a bullet under a released section fails" "[ $rc -ne 0 ]"
assert "the failure names the line" "grep -qF 'line=16::deploy/continuo/CHANGELOG.md line 16 adds \"- bar value.\"' \"$out\""
assert "the failure names the section" "grep -qF 'under the released section \"## [0.2.0] - 2026-10-26\"' \"$out\""

new_repo oldest
printf -- '- a late note.\n' >> "$repo/deploy/continuo/CHANGELOG.md"
commit pr >/dev/null; check "$base"
assert "a line under the oldest released section fails" "[ $rc -ne 0 ] && grep -qF '\"## [0.1.0] - 2026-10-20\"' \"$out\""

# A release cut adds its version heading and an intro paragraph above the
# entries Unreleased held, which now sit under the new version.
new_repo cut
edit_changelog "$CUT"
commit pr >/dev/null; check "$base"
assert "a release cut passes" "[ $rc -eq 0 ]"

# The cut opens only its own section: a line under an older one still fails.
new_repo cut-and-older
edit_changelog -e "$CUT" -e "$ADD_RELEASED"
commit pr >/dev/null; check "$base"
assert "a release cut that also edits an older release fails" "[ $rc -ne 0 ] && grep -qF '\"## [0.2.0] - 2026-10-26\"' \"$out\""

# Editing a released heading is no release cut: the version already exists at
# the base, so a bullet added under its re-dated heading still fails.
new_repo redated
touch_chart
edit_changelog -e 's/^## \[0\.2\.0\] - 2026-10-26$/## [0.2.0] - 2026-10-27/' -e "$ADD_RELEASED"
commit pr >/dev/null; check "$base"
assert "a bullet under a re-dated released heading fails" "[ $rc -ne 0 ] && grep -qF 'adds \"- bar value.\" under the released section \"## [0.2.0] - 2026-10-27\"' \"$out\""

# A cut whose new version's entries also land under it passes: only versions
# absent from the base CHANGELOG open a section.
new_repo cut-with-entry
edit_changelog -e "$CUT" -e 's/^- pending value\.$/&\n- bar value./'
commit pr >/dev/null; check "$base"
assert "a release cut that also adds an entry under its new version passes" "[ $rc -eq 0 ]"

# Lines before the first section and blank lines anywhere are not entries.
new_repo docs
edit_changelog -e 's/^Notes on how this file is kept\.$/&\nEach PR adds its entry under Unreleased./' \
               -e 's/^First release\.$/&\n/'
commit pr >/dev/null; check "$base"
assert "lines before the first section and blank lines pass" "[ $rc -eq 0 ]"

# The way such a line usually arrives: the branch adds a bullet under
# [Unreleased], main cuts a release, and merging main into the branch moves
# the bullet under the new version's heading without a conflict.
new_repo merged-cut
g checkout -q -b feature
touch_chart; edit_changelog "$ADD_UNRELEASED"
commit feature >/dev/null
g checkout -q main
edit_changelog "$CUT"
main_cut="$(commit cut)"
g checkout -q feature
g merge -q --no-edit main >/dev/null 2>&1
assert "the merge placed the branch's bullet under the cut version" \
  "awk '/^## \\[0.3.0\\]/{s=1} /^## \\[0.2.0\\]/{s=0} s && /bar value/{f=1} END{exit !f}' \"$repo/deploy/continuo/CHANGELOG.md\""
check "$main_cut"
assert "a bullet a merge of main moved under a released section fails" "[ $rc -ne 0 ] && grep -qF '\"## [0.3.0] - 2026-10-27\"' \"$out\""

# A change to the generated Redis rules is named in the CHANGELOG with the
# words "Redis rule".
new_repo rules-named
touch_rules; edit_changelog "$ADD_RULE_NOTE"
commit pr >/dev/null; check "$base"
assert "a Redis rule change with a 'Redis rule' line under [Unreleased] passes" "[ $rc -eq 0 ]"

new_repo rules-unnamed
touch_rules
commit pr >/dev/null; check "$base"
assert "a Redis rule change without a CHANGELOG.md change fails" "[ $rc -ne 0 ] && grep -q 'Redis rule' \"$out\""

new_repo rules-other-entry
touch_rules; edit_changelog "$ADD_UNRELEASED"
commit pr >/dev/null; check "$base"
assert "a Redis rule change whose CHANGELOG.md line lacks the words fails" "[ $rc -ne 0 ] && grep -q 'Redis rule' \"$out\""

# A line an earlier PR added does not name this PR's change.
new_repo rules-stale-note
edit_changelog "$ADD_RULE_NOTE"
base="$(commit older-note)"
touch_rules; edit_changelog 's/^- pending value\.$/&\n- bar value./'
commit pr >/dev/null; check "$base"
assert "a Redis rule change that only has an older 'Redis rule' line fails" "[ $rc -ne 0 ] && grep -q 'Redis rule' \"$out\""

new_repo rules-untouched
touch_chart; edit_changelog "$ADD_UNRELEASED"
commit pr >/dev/null; check "$base"
assert "a chart change that leaves the Redis rules alone needs no 'Redis rule' line" "[ $rc -eq 0 ]"

# A change of topology-controller's continuo-contracts pin is named in the
# CHANGELOG with the words "continuo-contracts <new version>".
new_repo pin-named
pin_contracts 0.2.1; edit_changelog 's/^- pending value\.$/&\n- topology-controller reads contracts with continuo-contracts 0.2.1./'
commit pr >/dev/null; check "$base"
assert "a pin change with a 'continuo-contracts <version>' line under [Unreleased] passes" "[ $rc -eq 0 ]"

new_repo pin-named-backticks
pin_contracts 0.2.1; edit_changelog 's/^- pending value\.$/&\n- The `continuo-contracts` 0.2.1 library reads contracts./'
commit pr >/dev/null; check "$base"
assert "a pin change whose line writes the library name in backticks passes" "[ $rc -eq 0 ]"

new_repo pin-unnamed
pin_contracts 0.2.1
commit pr >/dev/null; check "$base"
assert "a pin change without a CHANGELOG.md change fails" "[ $rc -ne 0 ]"
assert "the failure names the pin and the new version" "grep -qF 'continuo-contracts 0.2.1' \"$out\""

new_repo pin-other-entry
pin_contracts 0.2.1; edit_changelog "$ADD_UNRELEASED"
commit pr >/dev/null; check "$base"
assert "a pin change whose CHANGELOG.md line does not name the library fails" "[ $rc -ne 0 ] && grep -qF 'continuo-contracts 0.2.1' \"$out\""

new_repo pin-wrong-version
pin_contracts 0.2.1; edit_changelog 's/^- pending value\.$/&\n- topology-controller reads contracts with continuo-contracts 0.2.0./'
commit pr >/dev/null; check "$base"
assert "a pin change whose line names another version fails" "[ $rc -ne 0 ] && grep -qF 'continuo-contracts 0.2.1' \"$out\""

new_repo pin-longer-version
pin_contracts 0.2.1; edit_changelog 's/^- pending value\.$/&\n- topology-controller reads contracts with continuo-contracts 0.2.10./'
commit pr >/dev/null; check "$base"
assert "a pin change whose line names a longer version fails" "[ $rc -ne 0 ] && grep -qF 'continuo-contracts 0.2.1' \"$out\""

# A line an earlier PR added does not name this PR's pin.
new_repo pin-stale-note
edit_changelog 's/^- pending value\.$/&\n- topology-controller reads contracts with continuo-contracts 0.2.1./'
base="$(commit older-note)"
pin_contracts 0.2.1; edit_changelog 's/^- pending value\.$/&\n- bar value./'
commit pr >/dev/null; check "$base"
assert "a pin change that only has an older line naming the version fails" "[ $rc -ne 0 ] && grep -qF 'continuo-contracts 0.2.1' \"$out\""

new_repo pin-untouched
touch_chart; edit_changelog "$ADD_UNRELEASED"
commit pr >/dev/null; check "$base"
assert "a PR that leaves the pin alone needs no 'continuo-contracts' line" "[ $rc -eq 0 ]"

new_repo pin-unrelated-edit
printf 'dependencies = [\n    "sqlglot>=31.0.0",\n    "continuo-contracts==0.2.0",\n]\n' > "$repo/topology-controller/pyproject.toml"
commit pr >/dev/null; check "$base"
assert "a pyproject change that leaves the pin alone passes" "[ $rc -eq 0 ]"

new_repo pin-comment
printf '# continuo-contracts is pinned to one exact version.\ndependencies = [\n    "sqlglot>=30.30.0",\n    "continuo-contracts==0.2.0",\n]\n' > "$repo/topology-controller/pyproject.toml"
commit pr >/dev/null; check "$base"
assert "a comment that names the library is no pin change" "[ $rc -eq 0 ]"

new_repo pin-unversioned
sed 's/continuo-contracts==0.2.0/continuo-contracts/' "$repo/topology-controller/pyproject.toml" > "$repo/pyproject.new" && mv "$repo/pyproject.new" "$repo/topology-controller/pyproject.toml"
commit pr >/dev/null; check "$base"
assert "a pin with no version fails" "[ $rc -ne 0 ] && grep -qF 'without a version number' \"$out\""

# The surface check this script started with still holds.
new_repo no-entry
touch_chart
commit pr >/dev/null; check "$base"
assert "a chart change without a CHANGELOG.md entry fails" "[ $rc -ne 0 ] && grep -q 'without a CHANGELOG.md entry' \"$out\""

# continuo-worker keeps its own CHANGELOG.md, and the library chart both
# charts render their worker from belongs to both.
new_repo worker-entry
touch_worker_chart; edit_worker_changelog "$ADD_UNRELEASED"
commit pr >/dev/null; check "$base"
assert "a continuo-worker change with a line under its own [Unreleased] passes" "[ $rc -eq 0 ]"

new_repo worker-no-entry
touch_worker_chart; edit_changelog "$ADD_UNRELEASED"
commit pr >/dev/null; check "$base"
assert "a continuo-worker change with only continuo's CHANGELOG.md fails, naming the chart" \
  "[ $rc -ne 0 ] && grep -q 'deploy/continuo-worker changed without a CHANGELOG.md entry' \"$out\""

new_repo worker-released
touch_worker_chart; edit_worker_changelog "$ADD_RELEASED"
commit pr >/dev/null; check "$base"
assert "a bullet under a released section of continuo-worker's CHANGELOG.md fails, naming the file" \
  "[ $rc -ne 0 ] && grep -qF 'deploy/continuo-worker/CHANGELOG.md line 16 adds' \"$out\""

new_repo lib-both
touch_lib; edit_changelog "$ADD_UNRELEASED"; edit_worker_changelog "$ADD_UNRELEASED"
commit pr >/dev/null; check "$base"
assert "a change to the library chart with a line in both CHANGELOG.md files passes" "[ $rc -eq 0 ]"

new_repo lib-one
touch_lib; edit_changelog "$ADD_UNRELEASED"
commit pr >/dev/null; check "$base"
assert "a change to the library chart with only continuo's CHANGELOG.md fails, naming continuo-worker" \
  "[ $rc -ne 0 ] && grep -q 'deploy/continuo-worker changed without a CHANGELOG.md entry' \"$out\" && grep -q 'continuo-lib' \"$out\""

new_repo untouched
printf 'x\n' > "$repo/README.md"
commit pr >/dev/null; check "$base"
assert "a PR that does not touch the chart passes" "[ $rc -eq 0 ]"

new_repo no-base
(cd "$repo" && env -u BASE_SHA bash scripts/install-test/changelog-check.sh >"$out" 2>&1); rc=$?
assert "an unset BASE_SHA fails" "[ $rc -ne 0 ]"

if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
