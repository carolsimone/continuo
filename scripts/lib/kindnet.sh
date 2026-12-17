#!/usr/bin/env bash
# kind's own network plugin, kindnet, and whether it enforces NetworkPolicy.
# A cluster that a kind older than v0.24.0 created runs a kindnet that enforces
# none, and upgrading kind does not change it.

# kindnet_enforces_no_network_policy: succeeds when the cluster kubectl points
# at runs kindnet (the DaemonSet kube-system/kindnet) that may not list
# NetworkPolicies, so enforces none; fails when kindnet lists them, or when
# the cluster runs another network plugin, which it does not judge.
kindnet_enforces_no_network_policy() {
  kubectl -n kube-system get daemonset kindnet > /dev/null 2>&1 || return 1
  [ "$(kubectl auth can-i list networkpolicies.networking.k8s.io --all-namespaces \
    --as=system:serviceaccount:kube-system:kindnet 2>/dev/null)" != yes ]
}
