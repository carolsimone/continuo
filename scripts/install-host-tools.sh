#!/usr/bin/env bash
# Installs the host tools scripts/setup.sh expects and does not install itself:
#
#   * kubectl, at the cluster's Kubernetes version (KUBERNETES_VERSION in
#     scripts/lib/versions.sh), checked against the sha256 file published
#     beside it. A kubectl already on the PATH at that version is kept, and
#     the script fails when the kubectl on the PATH is still another version
#     after the install.
#   * envsubst, from apt's gettext-base, when it is missing.
#
# For a Linux CI runner (amd64 or arm64), where it can install into
# /usr/local/bin with sudo. setup.sh installs kind itself.
#
# Usage: scripts/install-host-tools.sh
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${HERE}/lib/versions.sh"

BIN_DIR="${HOST_TOOLS_BIN_DIR:-/usr/local/bin}"

kubectl_version(){
  kubectl version --client -o json 2>/dev/null | jq -r '.clientVersion.gitVersion // empty' 2>/dev/null || true
}

if [ "$(uname -s)" != Linux ]; then
  echo "install-host-tools: only Linux runners are supported, not $(uname -s)" >&2
  exit 2
fi
case "$(uname -m)" in
  aarch64|arm64) arch=arm64 ;;
  x86_64|amd64) arch=amd64 ;;
  *) echo "install-host-tools: unsupported machine $(uname -m)" >&2; exit 2 ;;
esac

have="$(command -v kubectl >/dev/null && kubectl_version || true)"
if [ "$have" = "$KUBERNETES_VERSION" ]; then
  echo "kubectl ${have} is already installed"
else
  echo "Installing kubectl ${KUBERNETES_VERSION} (found: ${have:-none})"
  work="$(mktemp -d "${TMPDIR:-/tmp}/install-host-tools.XXXXXX")"
  trap 'rm -rf "$work"' EXIT
  url="https://dl.k8s.io/release/${KUBERNETES_VERSION}/bin/linux/${arch}/kubectl"
  curl -fsSLo "${work}/kubectl" "$url"
  echo "$(curl -fsSL "${url}.sha256")  kubectl" > "${work}/kubectl.sha256"
  (cd "$work" && sha256sum -c kubectl.sha256)
  sudo install -m 0755 "${work}/kubectl" "${BIN_DIR}/kubectl"
  # Another kubectl earlier on the PATH would still be the one setup.sh runs.
  hash -r
  have="$(kubectl_version)"
  if [ "$have" != "$KUBERNETES_VERSION" ]; then
    echo "install-host-tools: the kubectl on the PATH ($(command -v kubectl)) is ${have:-unknown}, not ${KUBERNETES_VERSION}" >&2
    exit 1
  fi
fi

if ! command -v envsubst >/dev/null; then
  echo "Installing envsubst (gettext-base)"
  sudo apt-get install -y gettext-base
fi

kubectl version --client
