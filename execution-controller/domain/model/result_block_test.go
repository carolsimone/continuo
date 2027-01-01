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
