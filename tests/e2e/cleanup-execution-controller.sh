#!/usr/bin/env bash
set -euo pipefail

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Logging functions
log_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

log_info "Cleaning up execution-controller..."

# Delete deployment and service
log_info "Deleting execution-controller deployment and service..."
kubectl delete deployment execution-controller -n default --ignore-not-found=true

kubectl delete service execution-controller -n default --ignore-not-found=true

# Delete RBAC resources
log_info "Deleting RBAC resources..."
kubectl delete serviceaccount execution-controller -n default --ignore-not-found=true
kubectl delete role execution-controller -n default --ignore-not-found=true
kubectl delete rolebinding execution-controller -n default --ignore-not-found=true

# Delete the worker, its RBAC and the Secrets of the worker connection
log_info "Deleting the worker and the worker connection's Secrets..."
kubectl delete deployment worker -n default --ignore-not-found=true
kubectl delete deployment worker-proxy -n default --ignore-not-found=true
kubectl delete service worker-proxy -n default --ignore-not-found=true
kubectl delete serviceaccount worker -n default --ignore-not-found=true
kubectl delete role worker -n default --ignore-not-found=true
kubectl delete rolebinding worker -n default --ignore-not-found=true
kubectl delete secret execution-controller-worker-pki worker-registration worker-identity -n default --ignore-not-found=true

# Delete the Secret the Job pods read their S3 keys from
log_info "Deleting the Job S3 Secret..."
kubectl delete secret continuo-job-s3 -n default --ignore-not-found=true

# Delete any test jobs (cleanup test data)
log_info "Deleting test jobs..."
kubectl delete jobs -n default -l schedule=e2e-schedule --ignore-not-found=true || true

# The start-timeout and dormant-node e2e tests apply this ResourceQuota, which
# forbids every new pod in the namespace, and delete it when they end; a killed
# test run leaves it behind.
log_info "Deleting the e2e-no-pods ResourceQuota..."
kubectl delete resourcequota e2e-no-pods -n default --ignore-not-found=true || true

log_info "Cleanup complete!"
