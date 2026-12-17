#!/usr/bin/env bash
# Tests scripts/lib/kindnet.sh with kubectl replaced by a shell function, so it
# needs no kind cluster. The stub reads its answers from the variables below.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${HERE}/kindnet.sh"

fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; fi; }

# Stub answers.
#   KINDNET_DS  1 when the cluster runs the DaemonSet kube-system/kindnet
#   CAN_LIST    what kubectl auth can-i answers for kindnet listing NetworkPolicies:
#               yes, no, or error, when the question itself fails
kubectl(){
  case "$*" in
    "-n kube-system get daemonset kindnet") [ "$KINDNET_DS" = 1 ] ;;
    "auth can-i list networkpolicies.networking.k8s.io --all-namespaces --as=system:serviceaccount:kube-system:kindnet")
      if [ "$CAN_LIST" = error ]; then echo "error: the server is unreachable" >&2; return 1; fi
      echo "$CAN_LIST"; [ "$CAN_LIST" = yes ] ;;
    *) echo "unexpected kubectl $*" >&2; return 2 ;;
  esac
}

KINDNET_DS=1 CAN_LIST=no
assert "a kindnet that may not list NetworkPolicies enforces none" 'kindnet_enforces_no_network_policy'
KINDNET_DS=1 CAN_LIST=yes
assert "a kindnet that lists NetworkPolicies enforces them" '! kindnet_enforces_no_network_policy'
KINDNET_DS=0 CAN_LIST=no
assert "a cluster without kindnet runs another network plugin, which this does not judge" '! kindnet_enforces_no_network_policy'
KINDNET_DS=1 CAN_LIST=error
assert "a question that fails judges nothing" '! kindnet_enforces_no_network_policy'

exit "$fail"
