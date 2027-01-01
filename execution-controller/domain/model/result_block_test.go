package model_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/validationresult"
	"github.com/stretchr/testify/assert"
)

func TestReasonFromResultBlock(t *testing.T) {
	assert.Equal(t, pkgmodel.FailureReasonImageContractMismatch, model.ReasonFromResultBlock("image_contract_mismatch"))
	assert.Equal(t, pkgmodel.FailureReason(""), model.ReasonFromResultBlock(""))
	assert.Equal(t, pkgmodel.FailureReason(""), model.ReasonFromResultBlock("something_else"))
}

func TestReasonFromResultBlock_MapsTheDependentsCheckReasons(t *testing.T) {
	assert.Equal(t, pkgmodel.FailureReasonUnownedDependents, model.ReasonFromResultBlock("unowned_dependents"))
	assert.Equal(t, pkgmodel.FailureReasonEngineMismatch, model.ReasonFromResultBlock("engine_mismatch"))
	assert.Equal(t, pkgmodel.FailureReasonWarehouseUnreachable, model.ReasonFromResultBlock("warehouse_unreachable"))
	assert.Equal(t, pkgmodel.FailureReasonImageContractMismatch, model.ReasonFromResultBlock("image_contract_mismatch"))
	assert.Equal(t, pkgmodel.FailureReason(""), model.ReasonFromResultBlock("seed_full_refresh_disabled")) // a planner refusal, never a block reason
}

// continuo-dbt names empty_run_refused when the project cannot be run with no
// rows in a release check.
func TestReasonFromResultBlock_MapsARefusedEmptyRun(t *testing.T) {
	message, reason := model.ResultBlockFailure(validationresult.Block(validationresult.Result{Status: "error",
		Message: "the project defines a macro named run_hooks", Reason: "empty_run_refused"}))
	assert.Equal(t, pkgmodel.FailureReasonEmptyRunRefused, reason)
	assert.Equal(t, "the project defines a macro named run_hooks", message)
}

// The warnings of a node's Job are read from its result block, of a Job that
// failed too, and a block that warns of nothing gives none.
func TestResultBlockWarnings(t *testing.T) {
	warnings := []string{"fct_orders.total: the SQL gives a number with no size, the contract allows decimal(7,2). Write decimal(38,2) in the contract."}
	for _, status := range []string{"success", "error"} {
		assert.Equal(t, warnings, model.ResultBlockWarnings(validationresult.Block(validationresult.Result{Status: status, Warnings: warnings})))
	}
	assert.Nil(t, model.ResultBlockWarnings(validationresult.Block(validationresult.Result{Status: "success"})))
	assert.Nil(t, model.ResultBlockWarnings(`{"schema_version":1,"status":"success","warnings":[]}`))
	assert.Nil(t, model.ResultBlockWarnings("no block"))
	assert.Nil(t, model.ResultBlockWarnings(""))
}
