#!/usr/bin/env bash
# Runs scripts/ci-configure-docker.sh against stub sudo, systemctl and docker
# commands and a daemon.json in a temporary folder: the containerd image store
# is turned on, every other setting is kept, a missing or empty file is
# created, a file that does not parse stops the script, and the daemon
# restarts.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; S="${HERE}/ci-configure-docker.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/ci-configure-docker_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }
command -v jq >/dev/null || { echo "ci-configure-docker_test: jq is required" >&2; exit 1; }

mkdir -p "$tmp/bin"
cat > "$tmp/bin/sudo" <<'STUB'
#!/usr/bin/env bash
"$@"
STUB
cat > "$tmp/bin/systemctl" <<'STUB'
#!/usr/bin/env bash
printf 'systemctl %s\n' "$*" >> "$STUB_LOG"
STUB
cat > "$tmp/bin/docker" <<'STUB'
#!/usr/bin/env bash
printf 'docker %s\n' "$1" >> "$STUB_LOG"
STUB
chmod +x "$tmp/bin/"*

# run: runs the script on $tmp/daemon.json; exit code in $rc, calls in $tmp/log.
run(){
  : > "$tmp/log"
  PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" DOCKER_DAEMON_JSON="$tmp/daemon.json" \
    bash "$S" >"$tmp/out" 2>&1
  rc=$?
}
key(){ jq -r "$1" "$tmp/daemon.json"; }

rm -f "$tmp/daemon.json"
run
assert "a runner with no daemon.json passes" "[ $rc -eq 0 ]"
assert "the containerd image store is turned on" "[ \"\$(key '.features[\"containerd-snapshotter\"]')\" = true ]"
assert "the daemon restarts" "grep -qx 'systemctl restart docker' '$tmp/log'"
assert "the daemon is asked for its storage once back" "grep -qx 'docker info' '$tmp/log'"

: > "$tmp/daemon.json"
run
assert "an empty daemon.json passes" "[ $rc -eq 0 ] && [ \"\$(key '.features[\"containerd-snapshotter\"]')\" = true ]"

echo '{"log-driver":"json-file","features":{"buildkit":true}}' > "$tmp/daemon.json"
run
assert "a daemon.json with settings passes" "[ $rc -eq 0 ]"
assert "the other settings are kept" "[ \"\$(key '.[\"log-driver\"]')\" = json-file ]"
assert "the other features are kept" "[ \"\$(key '.features.buildkit')\" = true ]"
assert "the containerd image store joins them" "[ \"\$(key '.features[\"containerd-snapshotter\"]')\" = true ]"
assert "Docker's data folder is left where it is" "[ \"\$(key '.[\"data-root\"] // \"none\"')\" = none ]"

echo 'not json' > "$tmp/daemon.json"
run
assert "a daemon.json that does not parse stops the script" "[ $rc -ne 0 ]"
assert "a daemon.json that does not parse restarts nothing" "! grep -q systemctl '$tmp/log'"

if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
