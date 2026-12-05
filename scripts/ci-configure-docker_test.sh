#!/usr/bin/env bash
# Runs scripts/ci-configure-docker.sh against stub df, sudo, systemctl and
# docker commands and a daemon.json in a temporary folder: the containerd image
# store is always turned on, Docker's data moves to the spare mount only when it
# is a disk of its own with more free space than /, every other setting is
# kept, and the daemon restarts.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; S="${HERE}/ci-configure-docker.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/ci-configure-docker_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }
command -v jq >/dev/null || { echo "ci-configure-docker_test: jq is required" >&2; exit 1; }

mkdir -p "$tmp/bin" "$tmp/spare"
cat > "$tmp/bin/df" <<'STUB'
#!/usr/bin/env bash
path="${!#}"
if [ "$path" = / ]; then dev="$STUB_ROOT_DEV" free="$STUB_ROOT_FREE"; else dev="$STUB_SPARE_DEV" free="$STUB_SPARE_FREE"; fi
[ -n "$dev" ] || exit 1
case "$1" in
  --output=avail) printf 'Avail\n%s\n' "$free" ;;
  --output=source) printf 'Filesystem\n%s\n' "$dev" ;;
esac
STUB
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

# run ROOT_DEV ROOT_FREE SPARE_DEV SPARE_FREE: runs the script; exit code in
# $rc, the written file in $tmp/daemon.json, calls in $tmp/log.
run(){
  : > "$tmp/log"
  PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" \
    STUB_ROOT_DEV="$1" STUB_ROOT_FREE="$2" STUB_SPARE_DEV="$3" STUB_SPARE_FREE="$4" \
    DOCKER_DAEMON_JSON="$tmp/daemon.json" DOCKER_SPARE_MOUNT="$tmp/spare" \
    bash "$S" >"$tmp/out" 2>&1
  rc=$?
}
key(){ jq -r "$1" "$tmp/daemon.json"; }

rm -f "$tmp/daemon.json"
run /dev/root 1000 /dev/sdb1 5000
assert "a runner with a bigger spare disk passes" "[ $rc -eq 0 ]"
assert "the containerd image store is turned on" "[ \"\$(key '.features[\"containerd-snapshotter\"]')\" = true ]"
assert "Docker's data moves to the spare disk" "[ \"\$(key '.[\"data-root\"]')\" = '$tmp/spare/docker' ]"
assert "the data folder is created" "[ -d '$tmp/spare/docker' ]"
assert "the daemon restarts" "grep -qx 'systemctl restart docker' '$tmp/log'"
assert "the daemon is asked for its storage once back" "grep -qx 'docker info' '$tmp/log'"

echo '{"log-driver":"json-file","features":{"buildkit":true}}' > "$tmp/daemon.json"
run /dev/root 5000 /dev/sdb1 1000
assert "a runner with a smaller spare disk passes" "[ $rc -eq 0 ]"
assert "Docker's data stays on / when the spare disk has less free space" "[ \"\$(key '.[\"data-root\"] // \"none\"')\" = none ]"
assert "the other settings are kept" "[ \"\$(key '.[\"log-driver\"]')\" = json-file ]"
assert "the other features are kept" "[ \"\$(key '.features.buildkit')\" = true ]"
assert "the containerd image store joins them" "[ \"\$(key '.features[\"containerd-snapshotter\"]')\" = true ]"

echo '{}' > "$tmp/daemon.json"
run /dev/root 1000 /dev/root 5000
assert "Docker's data stays on / when the spare mount is the same disk" "[ \"\$(key '.[\"data-root\"] // \"none\"')\" = none ]"

echo '{}' > "$tmp/daemon.json"
run /dev/root 1000 "" ""
assert "a runner with no spare mount passes" "[ $rc -eq 0 ]"
assert "Docker's data stays on / when there is no spare mount" "[ \"\$(key '.[\"data-root\"] // \"none\"')\" = none ]"

echo 'not json' > "$tmp/daemon.json"
run /dev/root 1000 /dev/sdb1 5000
assert "a daemon.json that does not parse stops the script" "[ $rc -ne 0 ]"
assert "a daemon.json that does not parse restarts nothing" "! grep -q systemctl '$tmp/log'"

if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
