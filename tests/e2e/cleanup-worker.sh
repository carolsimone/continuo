#!/usr/bin/env bash
# Removes what tests/e2e/deploy-worker.sh and the e2e suite leave in the kind
# cluster: the worker, its RBAC and the Secrets of the worker connection, the
# Secret the Job pods read their S3 keys from, the Secret of the headers the
# worker exports its spans with, the e2e schedule's Jobs and the ResourceQuota a
# killed test run can leave behind, the workers' admission policies, and the
# namespace of the suite's second tenant with its worker and everything in it.
# execution-controller and the worker's forward proxy run in docker-compose
# and are left running.
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../scripts/lib/common.sh"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/tenants.sh"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/machines.sh"

log_info "Cleaning up the worker..."

# Delete the worker, its RBAC and the Secrets of the worker connection
log_info "Deleting the worker and the worker connection's Secrets..."
kubectl delete deployment worker -n default --ignore-not-found=true
kubectl delete service worker -n default --ignore-not-found=true
kubectl delete serviceaccount worker -n default --ignore-not-found=true
kubectl delete role worker -n default --ignore-not-found=true
kubectl delete rolebinding worker -n default --ignore-not-found=true
kubectl delete secret execution-controller-worker-pki worker-registration worker-identity -n default --ignore-not-found=true

# Delete the Secret the Job pods read their S3 keys from
log_info "Deleting the Job S3 Secret..."
kubectl delete secret continuo-job-s3 -n default --ignore-not-found=true

# Delete the Secret of the headers the worker exports its spans with
log_info "Deleting the Secret of the export's headers..."
kubectl delete secret worker-telemetry-headers -n default --ignore-not-found=true

# Delete any test jobs (cleanup test data)
log_info "Deleting test jobs..."
kubectl delete jobs -n default -l schedule=e2e-schedule --ignore-not-found=true || true

# The dormant-node e2e test applies this ResourceQuota, which forbids every new
# pod in the namespace, and deletes it when it ends; a killed test run leaves it
# behind.
log_info "Deleting the e2e-no-pods ResourceQuota..."
kubectl delete resourcequota e2e-no-pods -n default --ignore-not-found=true || true

# The machine-timeout and node-deadline e2e tests cordon the machines, so none
# takes a new pod, and uncordon them when they are done; a killed test run leaves
# them cordoned. A machine the suite did not cordon stays as it is.
log_info "Uncordoning the machines the e2e tests cordoned..."
uncordon_suite_machines || true

# The worker's admission policy of each worker's namespace, and its binding,
# which deploy-worker.sh applies for the tenant default and the chart
# continuo-worker installs for the second tenant: both are cluster-wide
# objects, so deleting a namespace leaves them behind.
log_info "Deleting the workers' admission policies..."
for ns in default "${E2E_SECOND_TENANT}"; do
    kubectl delete validatingadmissionpolicybinding,validatingadmissionpolicy "continuo-worker-jobs.${ns}" --ignore-not-found=true || true
done

# The second tenant's worker runs in a namespace of its own, which holds only
# what deploy-worker.sh, the chart continuo-worker it installs (whose Helm
# release lies there too) and its Jobs put there. The delete waits until the
# namespace is gone, so a deploy-worker.sh run right after can create it
# again.
log_info "Deleting the namespace of the second tenant's worker..."
kubectl delete namespace "${E2E_SECOND_TENANT}" --ignore-not-found=true --timeout=120s \
    || log_warn "namespace ${E2E_SECOND_TENANT} is still being deleted; deploy-worker.sh waits until it is gone before it creates it again"

log_info "Cleanup complete!"
