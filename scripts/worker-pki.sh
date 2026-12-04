#!/usr/bin/env bash
# The worker PKI of a local or e2e install: the worker certificate authority,
# execution-controller's certificate for its worker port and the standing
# registration token. The chart generates the same set for an install
# (templates/worker/secrets.yaml); this script makes it for docker-compose and
# the kind cluster of the e2e suite.
#
#   bash scripts/worker-pki.sh generate <dir>
#     Writes ca.crt, ca.key, tls.crt, tls.key and token into <dir>, unless they
#     are all there already. execution-controller reads the folder as its
#     WORKER_PKI_DIR.
#
#   bash scripts/worker-pki.sh apply <dir> <namespace>
#     Creates, in the current kubectl context, the Secrets of the worker
#     connection, keeping each one that exists, as the chart does:
#       execution-controller-worker-pki  the five files of <dir>
#                                        (generated first when missing); a
#                                        kept Secret is written into <dir>
#       worker-registration              token and ca.crt, always taken from
#                                        execution-controller-worker-pki
#       worker-identity                  empty; the worker writes its key and
#                                        certificate into it
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/common.sh"

# The names execution-controller's certificate carries: its compose service
# and its Service in the namespace the e2e suite uses.
SERVER_NAMES="DNS:execution-controller,DNS:execution-controller.default,DNS:execution-controller.default.svc,DNS:execution-controller.default.svc.cluster.local,DNS:localhost,IP:127.0.0.1"

generate() {
  local dir=$1
  mkdir -p "$dir"
  if [ -s "$dir/ca.crt" ] && [ -s "$dir/ca.key" ] && [ -s "$dir/tls.crt" ] && [ -s "$dir/tls.key" ] && [ -s "$dir/token" ]; then
    log_info "worker PKI: ${dir} already holds every file"
    return 0
  fi
  log_info "worker PKI: generating into ${dir}"
  local work
  work=$(mktemp -d "${TMPDIR:-/tmp}/worker-pki.XXXXXX")
  openssl ecparam -name prime256v1 -genkey -noout -out "$work/ca.key"
  openssl req -x509 -new -key "$work/ca.key" -sha256 -days 3650 -subj "/CN=continuo worker CA" \
    -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" \
    -out "$work/ca.crt"
  openssl ecparam -name prime256v1 -genkey -noout -out "$work/tls.key"
  openssl req -new -key "$work/tls.key" -subj "/CN=execution-controller" -out "$work/tls.csr"
  printf 'subjectAltName=%s\nextendedKeyUsage=serverAuth\nkeyUsage=critical,digitalSignature\n' "$SERVER_NAMES" > "$work/ext.cnf"
  openssl x509 -req -in "$work/tls.csr" -CA "$work/ca.crt" -CAkey "$work/ca.key" \
    -set_serial "0x$(openssl rand -hex 16)" -days 3650 -sha256 -extfile "$work/ext.cnf" -out "$work/tls.crt"
  openssl rand -hex 32 | tr -d '\n' > "$work/token"
  for f in ca.crt ca.key tls.crt tls.key token; do cp "$work/$f" "$dir/$f"; done
  chmod 600 "$dir/ca.key" "$dir/tls.key" "$dir/token"
  rm -rf "$work"
}

apply() {
  local dir=$1 ns=$2
  if kubectl get secret execution-controller-worker-pki -n "$ns" >/dev/null 2>&1; then
    # The compose execution-controller reads <dir> and the worker trusts the
    # token and authority of the Secret, so <dir> is written from the kept
    # Secret: both sides then hold the same set.
    log_info "worker PKI: Secret execution-controller-worker-pki exists in ${ns}; kept, and written into ${dir}"
    mkdir -p "$dir"
    local f
    for f in ca.crt ca.key tls.crt tls.key token; do
      kubectl get secret execution-controller-worker-pki -n "$ns" -o "jsonpath={.data.${f//./\\.}}" | base64 -d > "$dir/$f"
    done
    chmod 600 "$dir/ca.key" "$dir/tls.key" "$dir/token"
  else
    generate "$dir"
    kubectl create secret generic execution-controller-worker-pki -n "$ns" \
      --from-file=ca.crt="$dir/ca.crt" --from-file=ca.key="$dir/ca.key" \
      --from-file=tls.crt="$dir/tls.crt" --from-file=tls.key="$dir/tls.key" \
      --from-file=token="$dir/token"
  fi
  local work
  work=$(mktemp -d "${TMPDIR:-/tmp}/worker-reg.XXXXXX")
  kubectl get secret execution-controller-worker-pki -n "$ns" -o jsonpath='{.data.token}' | base64 -d > "$work/token"
  kubectl get secret execution-controller-worker-pki -n "$ns" -o jsonpath='{.data.ca\.crt}' | base64 -d > "$work/ca.crt"
  kubectl create secret generic worker-registration -n "$ns" \
    --from-file=token="$work/token" --from-file=ca.crt="$work/ca.crt" \
    --dry-run=client -o yaml | kubectl apply -f -
  rm -rf "$work"
  if ! kubectl get secret worker-identity -n "$ns" >/dev/null 2>&1; then
    kubectl create secret generic worker-identity -n "$ns"
  fi
}

case "${1:-}" in
  generate) [ $# -eq 2 ] || { log_error "usage: $0 generate <dir>"; exit 2; }; generate "$2" ;;
  apply) [ $# -eq 3 ] || { log_error "usage: $0 apply <dir> <namespace>"; exit 2; }; apply "$2" "$3" ;;
  *) log_error "usage: $0 generate <dir> | apply <dir> <namespace>"; exit 2 ;;
esac
