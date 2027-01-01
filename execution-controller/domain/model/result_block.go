package model

import (
	"strings"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/validationresult"
)

// The reasons a result block names that map to a failure reason of the
// attempt that printed it.
const (
	// resultBlockReasonImageContractMismatch is the reason a python harness
	// names when the image it runs from does not match the content hash it
	// was dispatched with.
	resultBlockReasonImageContractMismatch = "image_contract_mismatch"
	// resultBlockReasonUnownedDependents is the reason a dependents check names
	// when an object reads the seed outside the views the run rebuilds and
	// the objects an operator named.
	resultBlockReasonUnownedDependents = "unowned_dependents"
	// resultBlockReasonEngineMismatch is the reason a dependents check names
	// when the runner's engine adapter declares another drop family than the
	// one it was asked to check for.
	resultBlockReasonEngineMismatch = "engine_mismatch"
	// resultBlockReasonWarehouseUnreachable is the reason a dependents check
	// names when it cannot connect to the warehouse.
	resultBlockReasonWarehouseUnreachable = "warehouse_unreachable"
	// resultBlockReasonEmptyRunRefused is the reason continuo-dbt names when a
	// release check cannot run the project's own dbt on a node with no rows.
	resultBlockReasonEmptyRunRefused = "empty_run_refused"
)

// ReasonFromResultBlock maps the reason a result block names to the failure
// reason of the attempt that printed it: image_contract_mismatch from a python
// harness, unowned_dependents, engine_mismatch and warehouse_unreachable from a
// dependents check, the last from the steps of a release check's validation
// too, and empty_run_refused from continuo-dbt. A block that names no reason, or one this component
// does not know, maps to "" and leaves the attempt to be classified from what
// Kubernetes shows of it.
func ReasonFromResultBlock(reason string) pkgmodel.FailureReason {
	switch reason {
	case resultBlockReasonImageContractMismatch:
		return pkgmodel.FailureReasonImageContractMismatch
	case resultBlockReasonUnownedDependents:
		return pkgmodel.FailureReasonUnownedDependents
	case resultBlockReasonEngineMismatch:
		return pkgmodel.FailureReasonEngineMismatch
	case resultBlockReasonWarehouseUnreachable:
		return pkgmodel.FailureReasonWarehouseUnreachable
	case resultBlockReasonEmptyRunRefused:
		return pkgmodel.FailureReasonEmptyRunRefused
	default:
		return ""
	}
}

// ResultBlockFailure returns the message and the failure reason
// (ReasonFromResultBlock) of the result block a container printed, block
// being the text between the markers. A block that does not parse, or that
// reports success (a run that completed before an unrelated crash), names no
// failure.
func ResultBlockFailure(block string) (message string, reason pkgmodel.FailureReason) {
	if block == "" {
		return "", ""
	}
	r, err := validationresult.Parse([]byte(block))
	if err != nil || r.Status == "success" {
		return "", ""
	}
	return strings.TrimSpace(r.Message), ReasonFromResultBlock(r.Reason)
}

// ResultBlockWarnings returns what the result block a container printed warns
// about its node, one sentence each, whatever the status of the block, block
// being the text between the markers. A block that does not parse, or that
// warns of nothing, gives nil.
func ResultBlockWarnings(block string) []string {
	r, err := validationresult.Parse([]byte(block))
	if err != nil || len(r.Warnings) == 0 {
		return nil
	}
	return r.Warnings
}

// nothingToDo is what dbt prints when its selector matched no node.
const nothingToDo = "Nothing to do"

// DbtFoundNothing reports whether tail, the last lines a node's container
// printed, shows dbt matched no node. Only a node that is not Python is read
// for it: a Python task may print the same words as ordinary output.
func DbtFoundNothing(tail string, nodeType pkgmodel.NodeType) bool {
	return !nodeType.IsPython() && strings.Contains(tail, nothingToDo)
}
