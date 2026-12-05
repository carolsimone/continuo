#!/usr/bin/env bash
# Runs scripts/ci-disk-usage.sh against stub `df` and `docker` commands: it
# prints the stage's usage, Docker's split of it and a one-line summary, adds
# that line to the run page's summary on GitHub Actions, and never fails, even
# on a full disk.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; S="${HERE}/ci-disk-usage.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/ci-disk-usage_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; fi; }

mkdir "$tmp/bin"
# `df -h /` is a fixed table of a nearly full disk.
cat > "$tmp/bin/df" <<'EOF'
#!/usr/bin/env bash
printf 'Filesystem Size Used Avail Use%% Mounted on\n/dev/sda1 75G 71G 831M 99%% /\n'
EOF
cat > "$tmp/bin/docker" <<'EOF'
#!/usr/bin/env bash
echo "docker $*" >> "$STUB_LOG"
EOF
chmod +x "$tmp/bin/df" "$tmp/bin/docker"
# shellcheck disable=SC2329  # called through assert's eval
said(){ grep -q -- "$1" "$tmp/out"; }

PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" GITHUB_STEP_SUMMARY="$tmp/summary" bash "$S" "test stage" >"$tmp/out" 2>&1; rc=$?
assert "a nearly full disk passes: the script is a report" "[ $rc -eq 0 ]"
assert "the usage summary is printed" "said 'Disk usage — test stage: 71G used of 75G, 831M free (99%)'"
assert "the stage's block is a collapsible log group" "said '::group::Disk usage — test stage' && said '::endgroup::'"
assert "Docker's split of the disk is printed" "grep -qx 'docker system df' '$tmp/log'"
assert "the summary lands on the run page" "grep -qF -- '- **test stage**: 71G used of 75G, **831M free** (99%)' '$tmp/summary'"

rm -f "$tmp/log"
cat > "$tmp/bin/docker" <<'EOF'
#!/usr/bin/env bash
exit 1
EOF
PATH="$tmp/bin:$PATH" bash "$S" "no docker" >"$tmp/out" 2>&1; rc=$?
assert "a Docker that does not answer still passes" "[ $rc -eq 0 ] && said 'Disk usage — no docker: 71G used'"

exit "$fail"
