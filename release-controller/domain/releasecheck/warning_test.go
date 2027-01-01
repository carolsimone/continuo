package releasecheck_test

import (
	"testing"

	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	totalWithNoSize = "by_country.total: the SQL gives a number with no size, the contract allows decimal(7,2). Write decimal(38,2) in the contract."
	codeWithNoSize  = "invoices.code: the SQL gives text with no size, the contract allows varchar(10)."
	taxWithNoSize   = "invoices.tax: the SQL gives a number with no size, the contract allows decimal(5,2). Write decimal(38,2) in the contract."
)

// Nodes settle in any order, so the list is by node id: the same release reads the
// same way each time. One node's warnings stay in the order its Job gave them.
func TestCheckWarnings_AreInNodeIDOrder(t *testing.T) {
	r := candidate(t)
	validating(t, r)
	r.UpsertStageResult("validation", releasecheck.NodeValidationResult{NodeID: "shop.sales.invoices", Status: "ok", Warnings: []string{taxWithNoSize, codeWithNoSize}})
	r.UpsertStageResult("validation", releasecheck.NodeValidationResult{NodeID: "shop.sales.customers", Status: "ok"})
	r.UpsertStageResult("validation", releasecheck.NodeValidationResult{NodeID: "shop.sales.by_country", Status: "failed", Warnings: []string{totalWithNoSize}})

	assert.Equal(t, []releasecheck.Warning{
		{NodeID: "shop.sales.by_country", Message: totalWithNoSize},
		{NodeID: "shop.sales.invoices", Message: taxWithNoSize},
		{NodeID: "shop.sales.invoices", Message: codeWithNoSize},
	}, r.Warnings())
}

func TestCheckWarnings_ACheckWithNoneHasNone(t *testing.T) {
	r := candidate(t)
	validating(t, r)
	r.UpsertStageResult("validation", releasecheck.NodeValidationResult{NodeID: "shop.sales.customers", Status: "ok"})

	assert.Empty(t, r.Warnings())
}

// A warning names a column and two types, never a value of a row, so a failed-log
// erasure leaves it: the page goes on saying what to change.
func TestEraseFailureText_KeepsTheWarnings(t *testing.T) {
	r := candidate(t)
	validating(t, r)
	r.UpsertStageResult("validation", releasecheck.NodeValidationResult{NodeID: "shop.sales.invoices", Status: "failed", Detail: "value alice@example.com is too long", Warnings: []string{codeWithNoSize}})
	require.NoError(t, r.Fail("validation_failed", "1 node failed: shop.sales.invoices", []string{"shop.sales.invoices"}, t0))

	erased := r.EraseFailureText(releasecheck.AllNodes())

	assert.Equal(t, 2, erased.Messages(), "the node's text and the failure detail")
	assert.Equal(t, []releasecheck.Warning{{NodeID: "shop.sales.invoices", Message: codeWithNoSize}}, r.Warnings())
}
