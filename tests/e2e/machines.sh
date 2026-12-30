# shellcheck shell=bash
# The e2e tests that need a full cluster cordon its machines, so none takes a
# new pod. They put the label continuo-e2e/cordoned on each machine they cordon,
# in the same write (machines_test.go), and leave alone one that is cordoned
# already, so only a cordon of the suite is ever undone.

# uncordon_suite_machines lets the machines a killed test run left cordoned take
# new pods again, and takes the label off in the same write.
uncordon_suite_machines() {
    local machines machine
    machines="$(kubectl get nodes --selector=continuo-e2e/cordoned -o name)" || return 1
    for machine in ${machines}; do
        kubectl patch "${machine}" --type=merge \
            -p '{"metadata":{"labels":{"continuo-e2e/cordoned":null}},"spec":{"unschedulable":null}}' || return 1
    done
}
