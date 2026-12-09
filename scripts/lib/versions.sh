#!/usr/bin/env bash
# The versions of the local Kubernetes tools, in one place. scripts/setup.sh
# creates the e2e kind cluster with them, scripts/install-host-tools.sh
# installs the matching kubectl on a CI runner, and the worker's Kubernetes
# adapter tests (worker/adapters/k8sjobs/apiserver_test.go) run their API
# server and etcd at these versions.
# shellcheck disable=SC2034  # read by the scripts that source this file

# The kind release setup.sh installs when kind is missing.
KIND_VERSION="v0.30.0"
# The Kubernetes version of the kind cluster's node image. kubectl is supported
# within one minor version of the cluster, so the CI installs this one.
KUBERNETES_VERSION="v1.34.0"
KIND_NODE_IMAGE="kindest/node:${KUBERNETES_VERSION}"
# The etcd image tag kubeadm pairs with KUBERNETES_VERSION
# (registry.k8s.io/etcd).
ETCD_VERSION="3.6.4-0"
