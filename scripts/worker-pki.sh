#!/usr/bin/env bash
# The worker PKI of a local or e2e install: the worker certificate authority,
# execution-controller's certificate for its worker port and the standing
# registration tokens. The chart generates the same set for an install
# (templates/worker/secrets.yaml); this script makes it for docker-compose and
# the kind cluster of the e2e suite. token registers a worker for the tenant
# default, and each token.<tenant> one for that tenant.
#
#   bash scripts/worker-pki.sh generate <dir> [tenant...]
#     Writes ca.crt, ca.key, tls.crt, tls.key and token into <dir>, unless they
#     are all there already, and token.<tenant> for each tenant named, unless
#     it is there already. execution-controller reads the folder as its
#     WORKER_PKI_DIR, when its process starts.
#
#   bash scripts/worker-pki.sh apply <dir> <namespace> [tenant...]
#     Creates, in the current kubectl context, the Secrets of the worker
#     connection of the tenant default, keeping each one that exists, as the
#     chart does:
#       execution-controller-worker-pki  the five files of <dir>, and the
#                                        token.<tenant> of each tenant named
#                                        (generated first when missing); a
#                                        kept Secret is written into <dir>
#       worker-registration              token and ca.crt, always taken from
#                                        execution-controller-worker-pki
#       worker-identity                  empty; the worker writes its key and
#                                        certificate into it
#
#   bash scripts/worker-pki.sh register <dir> <tenant> <namespace>
#     Creates, in <namespace>, the Secrets of the worker of tenant, which runs
#     there: worker-registration with token.<tenant> of <dir> as its token,
#     and ca.crt; and worker-identity, empty, unless it exists. Run apply with
#     the tenant first, so <dir> holds its token.
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/common.sh"

# The names execution-controller's certificate carries: its compose service
# and its Service in the namespace the e2e suite uses.
SERVER_NAMES="DNS:execution-controller,DNS:execution-controller.default,DNS:execution-controller.default.svc,DNS:execution-controller.default.svc.cluster.local,DNS:localhost,IP:127.0.0.1"

# check_tenant stops the script on a tenant that is not a lowercase DNS label,
# the only form execution-controller reads a token.<tenant> file of.
check_tenant() {
  [[ $1 =~ ^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$ ]] || { log_error "worker PKI: tenant '$1' is not a lowercase DNS label"; exit 2; }
  [ "$1" != default ] || { log_error "worker PKI: the tenant default's token is token"; exit 2; }
}

# generate_tenant_tokens writes token.<tenant> into <dir> for each tenant
# named that has none.
generate_tenant_tokens() {
  local dir=$1 tenant
  shift
  for tenant in "$@"; do
    check_tenant "$tenant"
    if [ ! -s "$dir/token.$tenant" ]; then
      log_info "worker PKI: generating the standing token of tenant ${tenant} into ${dir}"
      openssl rand -hex 32 | tr -d '\n' > "$dir/token.$tenant"
      chmod 600 "$dir/token.$tenant"
    fi
  done
}

generate() {
  local dir=$1
  shift
  mkdir -p "$dir"
  if [ -s "$dir/ca.crt" ] && [ -s "$dir/ca.key" ] && [ -s "$dir/tls.crt" ] && [ -s "$dir/tls.key" ] && [ -s "$dir/token" ]; then
    log_info "worker PKI: ${dir} already holds every file"
    generate_tenant_tokens "$dir" "$@"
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
  generate_tenant_tokens "$dir" "$@"
}

apply() {
  local dir=$1 ns=$2 tenant
  shift 2
  for tenant in "$@"; do check_tenant "$tenant"; done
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
    # A tenant's token the kept Secret holds is written into <dir>; one it
    # lacks is generated into <dir> and added to it.
    for tenant in "$@"; do
      local kept
      kept="$(kubectl get secret execution-controller-worker-pki -n "$ns" -o "jsonpath={.data.token\\.${tenant}}")"
      if [ -n "$kept" ]; then
        printf '%s' "$kept" | base64 -d > "$dir/token.$tenant"
        chmod 600 "$dir/token.$tenant"
      else
        rm -f "$dir/token.$tenant"
        generate_tenant_tokens "$dir" "$tenant"
        kubectl patch secret execution-controller-worker-pki -n "$ns" --type merge \
          -p "{\"data\":{\"token.${tenant}\":\"$(base64 < "$dir/token.$tenant" | tr -d '\n')\"}}"
      fi
    done
  else
    generate "$dir" "$@"
    local tenant_files=()
    for tenant in "$@"; do tenant_files+=("--from-file=token.${tenant}=$dir/token.$tenant"); done
    kubectl create secret generic execution-controller-worker-pki -n "$ns" \
      --from-file=ca.crt="$dir/ca.crt" --from-file=ca.key="$dir/ca.key" \
      --from-file=tls.crt="$dir/tls.crt" --from-file=tls.key="$dir/tls.key" \
      --from-file=token="$dir/token" ${tenant_files[@]+"${tenant_files[@]}"}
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

register() {
  local dir=$1 tenant=$2 ns=$3
  check_tenant "$tenant"
  [ -s "$dir/token.$tenant" ] && [ -s "$dir/ca.crt" ] || {
    log_error "worker PKI: ${dir} holds no token.${tenant} or no ca.crt; run apply with the tenant first"; exit 1; }
  kubectl create secret generic worker-registration -n "$ns" \
    --from-file=token="$dir/token.$tenant" --from-file=ca.crt="$dir/ca.crt" \
    --dry-run=client -o yaml | kubectl apply -f -
  if ! kubectl get secret worker-identity -n "$ns" >/dev/null 2>&1; then
    kubectl create secret generic worker-identity -n "$ns"
  fi
}

case "${1:-}" in
  generate) [ $# -ge 2 ] || { log_error "usage: $0 generate <dir> [tenant...]"; exit 2; }; shift; generate "$@" ;;
  apply) [ $# -ge 3 ] || { log_error "usage: $0 apply <dir> <namespace> [tenant...]"; exit 2; }; shift; apply "$@" ;;
  register) [ $# -eq 4 ] || { log_error "usage: $0 register <dir> <tenant> <namespace>"; exit 2; }; register "$2" "$3" "$4" ;;
  *) log_error "usage: $0 generate <dir> [tenant...] | apply <dir> <namespace> [tenant...] | register <dir> <tenant> <namespace>"; exit 2 ;;
esac
