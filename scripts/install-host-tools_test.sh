#!/usr/bin/env bash
# Runs scripts/install-host-tools.sh with stub uname, kubectl, curl, sha256sum,
# sudo, install and apt-get on a PATH of their own: kubectl is installed at the
# cluster's Kubernetes version for the runner's machine, checked against its
# sha256, and kept when it is already that version; envsubst is installed only
# when missing. It also holds every tracked mention of the kind node image to
# the one in scripts/lib/versions.sh, which setup.sh creates the cluster with.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; ROOT="$(cd "${HERE}/.." && pwd)"
S="${HERE}/install-host-tools.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/install-host-tools_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }
command -v jq >/dev/null || { echo "install-host-tools_test: jq is required" >&2; exit 1; }
source "${HERE}/lib/versions.sh"

# stubs/ holds the stubs every run gets; bin/ is rebuilt for each run from the
# real tools the script needs, the stubs, and the optional kubectl and envsubst.
mkdir -p "$tmp/stubs" "$tmp/opt" "$tmp/dest"
stub(){ printf '#!%s\n%s\n' "$BASH" "$2" > "$1"; chmod +x "$1"; }
stub "$tmp/stubs/uname" 'case "$1" in -s) echo "$STUB_OS";; -m) echo "$STUB_MACHINE";; esac'
stub "$tmp/stubs/curl" 'echo "curl ${!#}" >> "$STUB_LOG"
if [ "$1" = -fsSLo ]; then echo binary > "$2"; else echo 0123abcd; fi'
stub "$tmp/stubs/sha256sum" 'echo "sha256sum $*" >> "$STUB_LOG"; exit "${STUB_SHA_RC:-0}"'
stub "$tmp/stubs/sudo" '"$@"'
stub "$tmp/stubs/install" 'echo "install $*" >> "$STUB_LOG"; cp "$STUB_INSTALLED_KUBECTL" "${!#}"'
stub "$tmp/stubs/apt-get" 'echo "apt-get $*" >> "$STUB_LOG"'
stub "$tmp/opt/kubectl" 'if [ "$*" = "version --client -o json" ]; then printf "{\"clientVersion\":{\"gitVersion\":\"%s\"}}\n" "$STUB_KUBECTL_VERSION"; else echo "Client Version: $STUB_KUBECTL_VERSION"; fi'
stub "$tmp/opt/envsubst" ':'
# The kubectl the stub install writes reports the version the script downloads.
stub "$tmp/opt/kubectl-installed" "if [ \"\$*\" = 'version --client -o json' ]; then echo '{\"clientVersion\":{\"gitVersion\":\"${KUBERNETES_VERSION}\"}}'; else echo 'Client Version: ${KUBERNETES_VERSION}'; fi"

# run OS MACHINE KUBECTL_VERSION|- ENVSUBST(yes|no): exit code in $rc, calls in
# $tmp/log. A kubectl version of - means no kubectl on the PATH.
run(){
  rm -rf "$tmp/bin" "$tmp/dest"; mkdir -p "$tmp/bin" "$tmp/dest"; : > "$tmp/log"
  for t in dirname mktemp rm cp jq; do ln -s "$(command -v "$t")" "$tmp/bin/$t"; done
  cp "$tmp/stubs/"* "$tmp/bin/"
  [ "$3" = - ] || cp "$tmp/opt/kubectl" "$tmp/bin/"
  [ "$4" = no ] || cp "$tmp/opt/envsubst" "$tmp/bin/"
  PATH="${STUB_PATH_HEAD:-$tmp/dest}:$tmp/bin" STUB_LOG="$tmp/log" STUB_INSTALLED_KUBECTL="$tmp/opt/kubectl-installed" STUB_OS="$1" STUB_MACHINE="$2" STUB_KUBECTL_VERSION="$3" \
    HOST_TOOLS_BIN_DIR="$tmp/dest" "$BASH" "$S" >"$tmp/out" 2>&1
  rc=$?
}
called(){ grep -qF -- "$1" "$tmp/log"; }
url="https://dl.k8s.io/release/${KUBERNETES_VERSION}/bin/linux"

run Linux aarch64 - yes
assert "an arm64 runner with no kubectl passes" "[ $rc -eq 0 ]"
assert "kubectl is downloaded for arm64 at the cluster's version" "called 'curl ${url}/arm64/kubectl'"
assert "its sha256 file is downloaded beside it" "called 'curl ${url}/arm64/kubectl.sha256'"
assert "the download is checked against the sha256" "called 'sha256sum -c kubectl.sha256'"
assert "kubectl is installed into the bin folder" "called 'install -m 0755' && called '$tmp/dest/kubectl'"
assert "envsubst on the PATH is not installed again" "! called apt-get"

run Linux x86_64 - yes
assert "kubectl is downloaded for amd64 on an amd64 runner" "called 'curl ${url}/amd64/kubectl'"

run Linux aarch64 "$KUBERNETES_VERSION" yes
assert "a runner with kubectl at the cluster's version passes" "[ $rc -eq 0 ]"
assert "kubectl at the cluster's version is kept" "! called curl && ! called install"

run Linux aarch64 v1.29.3 yes
assert "kubectl at another version is replaced" "called 'curl ${url}/arm64/kubectl' && called 'install -m 0755'"

# An older kubectl earlier on the PATH than the install folder still wins.
STUB_PATH_HEAD="$tmp/elsewhere" run Linux aarch64 v1.29.3 yes
assert "an older kubectl that stays first on the PATH fails the script" "[ $rc -ne 0 ] && grep -q 'is v1.29.3, not ${KUBERNETES_VERSION}' '$tmp/out'"

STUB_SHA_RC=1 run Linux aarch64 - yes
assert "a download that fails its sha256 check fails the script" "[ $rc -ne 0 ]"
assert "a download that fails its sha256 check is not installed" "! called install"

run Linux aarch64 "$KUBERNETES_VERSION" no
assert "a missing envsubst is installed from gettext-base" "called 'apt-get install -y gettext-base'"

run Darwin arm64 - yes
assert "a runner that is not Linux is refused" "[ $rc -eq 2 ]"

# One kind node image: setup.sh creates the cluster with versions.sh's, and every
# tracked file that names a kindest/node version names that one.
assert "setup.sh reads the versions file" "grep -qE '^source .*lib/versions\.sh' '${ROOT}/scripts/setup.sh'"
assert "setup.sh creates the cluster with KIND_NODE_IMAGE" "grep -q -- '--image \"\${KIND_NODE_IMAGE}\"' '${ROOT}/scripts/setup.sh'"
others="$(cd "$ROOT" && git grep -h -o -E 'kindest/node:v[0-9][0-9.]*[0-9]' -- . ':!scripts/lib/versions.sh' | sort -u | grep -vxF "$KIND_NODE_IMAGE")"
: > "$tmp/out"; [ -z "$others" ] || echo "$others" > "$tmp/out"
assert "every tracked kindest/node version is ${KIND_NODE_IMAGE}" "[ -z \"\$others\" ]"

if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
