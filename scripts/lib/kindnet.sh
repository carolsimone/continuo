#!/usr/bin/env bash
# kind's own network plugin, kindnet, and whether it enforces NetworkPolicy.
# A cluster that a kind older than v0.24.0 created runs a kindnet that enforces
# none, and upgrading kind does not change it.

# kindnet_enforces_no_network_policy: succeeds when the cluster kubectl points
# at runs kindnet (the DaemonSet kube-system/kindnet) that may not list
# NetworkPolicies, so enforces none; fails when kindnet lists them, when the
# cluster runs another network plugin, and when the question cannot be asked,
# none of which it judges.
kindnet_enforces_no_network_policy() {
  kubectl -n kube-system get daemonset kindnet > /dev/null 2>&1 || return 1
  [ "$(kubectl auth can-i list networkpolicies.networking.k8s.io --all-namespaces \
    --as=system:serviceaccount:kube-system:kindnet 2>/dev/null)" = no ]
}

# kindnet_report <namespace> prints, for a run that failed, what decides
# whether the cluster kubectl points at enforces the Job network policy: the
# pods of kube-system, the end of kindnet's log, every NetworkPolicy, the
# netfilter modules of the host's kernel, and whether a pod in namespace with
# the label the Job network policy selects reaches the Kubernetes API server a
# few seconds after it starts. It never fails.
kindnet_report() {
  local ns="$1"
  echo "=== kube-system pods ==="
  kubectl -n kube-system get pods -o wide || true
  echo "=== kindnet's log ==="
  kubectl -n kube-system logs -l app=kindnet --tail=100 --prefix || true
  echo "=== NetworkPolicies ==="
  kubectl get networkpolicy -A -o wide || true
  echo "=== the pods of ${ns} and their labels ==="
  kubectl -n "$ns" get pods --show-labels || true
  echo "=== the host's kernel and its netfilter modules ==="
  uname -r || true
  lsmod 2>/dev/null | grep -E '^(nf|nft|xt)_|nfnetlink' || true
  echo "=== a pod labelled as a Job's dials the API server 5 seconds after it starts ==="
  kubectl -n "$ns" delete pod netpol-report --ignore-not-found --wait=true > /dev/null 2>&1 || true
  kubectl -n "$ns" run netpol-report --image=busybox:1.37 --restart=Never \
    --labels=continuo.dev/job-network=report --command -- \
    sh -c 'sleep 5; if nc -z -w 5 "$KUBERNETES_SERVICE_HOST" "$KUBERNETES_SERVICE_PORT"; then echo "the API server: reached"; else echo "the API server: blocked"; fi' \
    > /dev/null 2>&1 || true
  kubectl -n "$ns" wait --for=jsonpath='{.status.phase}'=Succeeded pod/netpol-report --timeout=90s > /dev/null 2>&1 || true
  kubectl -n "$ns" logs netpol-report || true
  kubectl -n "$ns" delete pod netpol-report --ignore-not-found --wait=false > /dev/null 2>&1 || true
}
