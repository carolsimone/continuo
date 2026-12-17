#!/usr/bin/env bash
# The versions of the local Kubernetes tools, in one place. scripts/setup.sh
# creates the e2e kind cluster with them, scripts/install-host-tools.sh
# installs the matching kubectl on a CI runner, and the worker's Kubernetes
# adapter tests (worker/adapters/k8sjobs/apiserver_test.go) run their API
# server and etcd at these versions.
# shellcheck disable=SC2034  # read by the scripts that source this file

# The kind release that built KIND_NODE_IMAGE, which setup.sh downloads when
# kind is missing or older, on Linux and on a Mac without Homebrew; on a Mac
# with Homebrew it installs or upgrades Homebrew's kind instead.
KIND_VERSION="v0.33.0"
# The oldest kind whose own network plugin, kindnet, enforces NetworkPolicy,
# which the e2e worker's network policy check needs: on a cluster that
# enforces no NetworkPolicy the worker takes no work
# (tests/e2e/k8s/job-network-policy.yaml).
KIND_MIN_FOR_NETWORK_POLICY="v0.24.0"
# The Kubernetes version of the kind cluster's node image. kubectl is supported
# within one minor version of the cluster, so the CI installs this one. The
# node image's kindnet enforces NetworkPolicy on the CI runners (kindnetd
# v20260820); the kindnetd of kindest/node:v1.34.0, v20250512, enforced none
# there, though it did on a Mac.
KUBERNETES_VERSION="v1.37.0"
KIND_NODE_IMAGE="kindest/node:${KUBERNETES_VERSION}"
# The etcd image tag kubeadm pairs with KUBERNETES_VERSION
# (registry.k8s.io/etcd).
ETCD_VERSION="3.7.0-0"
