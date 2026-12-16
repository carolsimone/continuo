# shellcheck shell=bash
# The second tenant of the e2e suite. Its worker runs in a namespace of its
# own, named after it, beside the worker of the tenant default, so every e2e
# run proves that tenants stay apart (tenants_test.go, whose secondTenant
# names it too). scripts/setup.sh generates its standing registration token
# before execution-controller starts, deploy-worker.sh deploys its worker and
# cleanup-worker.sh removes it.
# shellcheck disable=SC2034 # read by the scripts that source this file.
E2E_SECOND_TENANT=globex
