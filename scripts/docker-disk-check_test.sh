#!/usr/bin/env bash
# Runs scripts/docker-disk-check.sh against a stub `docker`: which free space
# passes, what the failure says, and that no branch of it removes anything.
# Then checks that scripts/setup.sh and make guards run it before any work.
# The stub stands in for a Docker disk that is full, which no test may bring
# about on the real one. test-go-env_test.sh covers make test-deps-up.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; ROOT="$(cd "${HERE}/.." && pwd)"
S="${HERE}/docker-disk-check.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/docker-disk-check_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }

mkdir "$tmp/bin"
# docker run prints the `df -Pk /` table of a disk with $STUB_FREE_KB free, or
# fails with $STUB_RUN_ERROR; docker system df prints a table, or fails when
# STUB_NO_SYSTEM_DF is set. Every call is recorded.
cat > "$tmp/bin/docker" <<'STUB'
#!/usr/bin/env bash
printf 'docker %s\n' "$*" >> "$STUB_LOG"
case "$1 $2" in
  "run "*)
    if [ -n "${STUB_RUN_ERROR:-}" ]; then echo "$STUB_RUN_ERROR" >&2; exit 125; fi
    if [ -n "${STUB_RUN_OUTPUT:-}" ]; then echo "$STUB_RUN_OUTPUT"; exit 0; fi
    # A first run pulls the image, which docker reports on stderr.
    echo "Status: Downloaded newer image for alpine" >&2
    echo "Filesystem           1024-blocks      Used Available Capacity Mounted on"
    echo "overlay              102624184  61790708 ${STUB_FREE_KB}  63% /" ;;
  "system df")
    if [ -n "${STUB_NO_SYSTEM_DF:-}" ]; then echo "daemon is busy" >&2; exit 1; fi
    echo "TYPE            TOTAL     ACTIVE    SIZE      RECLAIMABLE"
    echo "Images          75        24        37.82GB   16.65GB (44%)"
    echo "Build Cache     85        0         2.263GB   2.263GB" ;;
esac
exit 0
STUB
cat > "$tmp/bin/kind" <<'STUB'
#!/usr/bin/env bash
printf 'kind %s\n' "$*" >> "$STUB_LOG"
STUB
chmod +x "$tmp/bin/"*

# check ARGS...: runs the script with the stub; exit code in $rc, its output in
# $tmp/out, the docker calls in $tmp/log and, for every case, in $tmp/all-calls.
check(){
  : > "$tmp/log"
  PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" bash "$S" "$@" >"$tmp/out" 2>&1; rc=$?
  cat "$tmp/log" >> "$tmp/all-calls"
}
# shellcheck disable=SC2329  # called through assert's eval
said(){ grep -qF -- "$1" "$tmp/out"; }
# only_reads FILE: every docker call in FILE is the container that runs df, or
# docker system df.
# shellcheck disable=SC2329  # called through assert's eval
only_reads(){ ! grep -vE '^docker (run --rm --network none alpine[^ ]* df -Pk /|system df)$' "$1"; }

# 1 GB is 1024*1024 of df's kilobyte blocks, as in df -h.
STUB_FREE_KB=35574316 check 5
assert "a disk with room passes" "[ $rc -eq 0 ]"
assert "it says how much is free" "said '33.9 GB free'"
assert "a disk with room is not asked what it could free" "! grep -q 'system df' '$tmp/log'"

STUB_FREE_KB=5242880 check 5
assert "a disk with exactly the minimum free passes" "[ $rc -eq 0 ]"

STUB_FREE_KB=5242879 check 5
assert "a disk just under the minimum fails" "[ $rc -eq 1 ]"
assert "the free space it names is not rounded up to the minimum" "said '4.9 GB free'"

STUB_FREE_KB=851968 check 20
assert "a nearly full disk fails" "[ $rc -eq 1 ]"
assert "the message names the free space and the minimum" "said '0.8 GB free' && said '20 GB'"
assert "the message holds the reclaimable totals" "said 'RECLAIMABLE' && said '16.65GB (44%)'"
assert "the message names both prune commands" "said 'docker builder prune' && said 'docker image prune -a'"

STUB_RUN_ERROR='docker: Error response from daemon: mkdir /var/lib/docker/overlay2/1f: no space left on device' check 5
assert "a disk too full to start a container fails" "[ $rc -eq 1 ]"
assert "a disk too full to start a container has 0 GB free" "said ' 0.0 GB free'"
assert "it names the prune commands too" "said 'docker builder prune' && said 'docker image prune -a'"

STUB_FREE_KB=851968 STUB_NO_SYSTEM_DF=1 check 5
assert "a failing docker system df keeps the exit status" "[ $rc -eq 1 ]"
assert "a failing docker system df keeps the rest of the message" "said '0.8 GB free' && said 'docker image prune -a'"

STUB_RUN_ERROR='Cannot connect to the Docker daemon at unix:///var/run/docker.sock.' check 5
assert "a Docker that does not answer fails, and not as a full disk" "[ $rc -eq 2 ] && ! said 'GB free'"
assert "Docker's own error is printed" "said 'Cannot connect to the Docker daemon'"

STUB_RUN_OUTPUT='nothing like a table' check 5
assert "an answer that is no df table fails" "[ $rc -eq 2 ]"
assert "the answer is printed" "said 'nothing like a table'"

for bad in "" 0 5GB -1 2.5; do
  check ${bad:+"$bad"}
  assert "the minimum '$bad' is refused before any docker call" "[ $rc -eq 2 ] && said 'usage:' && [ ! -s '$tmp/log' ]"
done

assert "no branch calls docker for anything but reading the disk" "[ -s '$tmp/all-calls' ] && only_reads '$tmp/all-calls'"

# scripts/setup.sh runs the check before any other step. A copy runs in a folder
# without ensure-dev-env.sh, so with room it stops at that step: the first one
# after it has found docker compose.
mkdir -p "$tmp/repo/scripts"
cp "$HERE/setup.sh" "$S" "$tmp/repo/scripts/"; cp -R "$HERE/lib" "$tmp/repo/scripts/"
setup(){
  : > "$tmp/log"
  (cd "$tmp/repo" && HOME="$tmp" PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" bash scripts/setup.sh) >"$tmp/out" 2>&1; rc=$?
}
STUB_FREE_KB=851968 setup
assert "setup.sh fails on a nearly full disk, naming its minimum" "[ $rc -ne 0 ] && said '0.8 GB free, and this command needs 25 GB'"
assert "setup.sh starts nothing on a nearly full disk" "[ -s '$tmp/log' ] && only_reads '$tmp/log'"
STUB_FREE_KB=35574316 setup
assert "setup.sh goes on when the disk has room" "said 'GB needed' && grep -qx 'docker compose version' '$tmp/log'"

# make guards runs the check first. -n prints its commands and runs none.
make -n --no-print-directory -s -C "$ROOT" DOCKER_COMPOSE=true guards 2>&1 | sed -n 1p >"$tmp/out"
assert "the first command of make guards is the check, with its minimum" "grep -qx 'bash scripts/docker-disk-check.sh 5' '$tmp/out'"

if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
