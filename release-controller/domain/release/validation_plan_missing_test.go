package release_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/carolsimone/continuo/release-controller/domain/release"
)

// threeProjectChain is a chain across three projects, where core's table_c reads
// two finance tables and one of them reads a table of project other:
//
//	OTHER          FINANCE                 CORE
//	table_xx ──> table_b ──┐
//	             table_a ──┴──> table_c (changed) ──> table_d
//	             table_b ──────> table_e (another reader of table_b)
func threeProjectChain() release.Topology {
	return release.Topology{
		planNode("other.table_xx", "other"),
		planNode("finance.table_a", "finance"),
		planNode("finance.table_b", "finance", "other.table_xx"),
		planNode("core.table_c", "core", "finance.table_a", "finance.table_b"),
		planNode("core.table_d", "core", "core.table_c"),
		planNode("finance.table_e", "finance", "finance.table_b"),
	}
}

// Production has no table_b. The check builds table_b from its code
// and copies table_a and table_xx, which table_c and table_b read; table_e,
// another reader of table_b, is not built.
func TestPlanValidation_AnUpstreamProductionLacksIsBuiltFromItsCode(t *testing.T) {
	plan := release.PlanValidation(threeProjectChain(), []string{"core.table_c"}, nil, []string{"finance.table_b"})

	assert.Equal(t, []string{"core.table_c", "core.table_d", "finance.table_a", "finance.table_b", "other.table_xx"}, plan.NodeIDs)
	assert.Equal(t, map[string]bool{"core.table_c": true, "core.table_d": true, "finance.table_b": true}, plan.Rebuilt)
	assert.Equal(t, map[string]bool{"finance.table_b": true}, plan.Missing)
}

// With production holding every table, the plan is the plan of a check that
// asked nothing: table_a and table_b are copied, table_xx is not touched.
func TestPlanValidation_NothingMissingCopiesOneStepUp(t *testing.T) {
	plan := release.PlanValidation(threeProjectChain(), []string{"core.table_c"}, nil, nil)

	assert.Equal(t, []string{"core.table_c", "core.table_d", "finance.table_a", "finance.table_b"}, plan.NodeIDs)
	assert.Equal(t, map[string]bool{"core.table_c": true, "core.table_d": true}, plan.Rebuilt)
	assert.Empty(t, plan.Missing)
}

// table_xx is outside continuo (unknown-external) and production has no
// table_b. table_b, built from its code, reads
// it where it is, so the check builds nothing of it.
func TestPlanValidation_AMissingUpstreamReadsATableOutsideContinuoWhereItIs(t *testing.T) {
	topo := threeProjectChain()
	topo[0] = unknownExternalProbe()
	topo[2].UpstreamUniqueIDs = []string{"raw.external_probe"}

	plan := release.PlanValidation(topo, []string{"core.table_c"}, nil, []string{"finance.table_b"})

	assert.Equal(t, []string{"core.table_c", "core.table_d", "finance.table_a", "finance.table_b"}, plan.NodeIDs)
	assert.True(t, plan.Rebuilt["finance.table_b"])
}

// A missing upstream whose own upstream is missing too: both are built from
// their code, and the check reaches the source above them.
func TestPlanValidation_AChainOfMissingUpstreamsIsBuiltFromItsCode(t *testing.T) {
	topo := append(threeProjectChain(), planNode("other.source", "other"))
	topo[0].UpstreamUniqueIDs = []string{"other.source"}

	plan := release.PlanValidation(topo, []string{"core.table_c"}, nil, []string{"finance.table_b", "other.table_xx"})

	assert.Equal(t, []string{"core.table_c", "core.table_d", "finance.table_a", "finance.table_b", "other.source", "other.table_xx"}, plan.NodeIDs)
	assert.Equal(t, map[string]bool{"finance.table_b": true, "other.table_xx": true}, plan.Missing)
	assert.False(t, plan.Rebuilt["other.source"], "the source production holds is copied")
}

// A missing table the plan does not read changes nothing: the check builds
// only what its rebuilt nodes read.
func TestPlanValidation_AMissingTableNothingReadsIsNotBuilt(t *testing.T) {
	plan := release.PlanValidation(threeProjectChain(), []string{"core.table_c"}, nil, []string{"other.table_xx"})

	assert.Equal(t, []string{"core.table_c", "core.table_d", "finance.table_a", "finance.table_b"}, plan.NodeIDs)
	assert.Empty(t, plan.Missing)
}

// finance's fx_rates_latest is in the live release but was never
// built in production; core changes a node to read it. The check builds
// fx_rates_latest from its code and copies the seed it reads.
func TestPlanValidation_AnUpstreamNeverBuiltInProductionIsBuiltFromItsCode(t *testing.T) {
	seed := planNode("finance.seed_fx_rates_eur", "finance")
	seed.NodeType = "dbt-seed"
	topo := release.Topology{
		seed,
		planNode("finance.fx_rates_latest", "finance", "finance.seed_fx_rates_eur"),
		planNode("core.daily_transactions", "core", "finance.fx_rates_latest"),
	}

	plan := release.PlanValidation(topo, []string{"core.daily_transactions"}, nil, []string{"finance.fx_rates_latest"})

	assert.Equal(t, []string{"core.daily_transactions", "finance.fx_rates_latest", "finance.seed_fx_rates_eur"}, plan.NodeIDs)
	assert.Equal(t, map[string]bool{"core.daily_transactions": true, "finance.fx_rates_latest": true}, plan.Rebuilt)
}

// The check asks about every table above its rebuilt nodes that it may build
// from its production shape, grouped by the project that owns it, so one
// table check settles the plan whatever production lacks.
func TestTablesToCheck_AsksEachOwnerAboutEveryTableAboveTheRebuiltNodes(t *testing.T) {
	topo := threeProjectChain()
	plan := release.PlanValidation(topo, []string{"core.table_c"}, nil, nil)

	got := release.TablesToCheck(topo, plan)

	assert.Equal(t, []release.ProjectTables{
		{Project: "finance", Nodes: []release.Node{topo[1], topo[2]}},
		{Project: "other", Nodes: []release.Node{topo[0]}},
	}, got)
}

// A table outside continuo is never asked about: nothing builds it.
func TestTablesToCheck_LeavesOutATableOutsideContinuo(t *testing.T) {
	topo := threeProjectChain()
	topo[0] = unknownExternalProbe()
	topo[2].UpstreamUniqueIDs = []string{"raw.external_probe"}
	plan := release.PlanValidation(topo, []string{"core.table_c"}, nil, nil)

	got := release.TablesToCheck(topo, plan)

	assert.Equal(t, []release.ProjectTables{{Project: "finance", Nodes: []release.Node{topo[1], topo[2]}}}, got)
}

// A check whose rebuilt nodes read no table builds nothing from its production
// shape, so it asks nothing.
func TestTablesToCheck_IsEmptyWhenTheCheckCopiesNothing(t *testing.T) {
	topo := release.Topology{planNode("a.x", "a"), planNode("a.y", "a", "a.x")}
	plan := release.PlanValidation(topo, []string{"a.x"}, nil, nil)

	assert.Empty(t, release.TablesToCheck(topo, plan))
}

// In a fix's release check, a context rebuild that only a missing upstream
// reads is rebuilt too: the missing upstream is built from its code, and it
// reads the shape the rejected release made, as every rebuilt node does.
func TestPlanValidation_AContextRebuildAMissingUpstreamReadsIsRebuilt(t *testing.T) {
	topo := release.Topology{
		planNode("a.ctx", "a"),
		planNode("a.lacking", "a", "a.ctx"),
		planNode("b.scope", "b", "a.lacking"),
	}

	plan := release.PlanValidation(topo, []string{"b.scope"}, []string{"a.ctx"}, []string{"a.lacking"})

	assert.Equal(t, map[string]bool{"b.scope": true, "a.lacking": true, "a.ctx": true}, plan.Rebuilt)
	assert.Equal(t, map[string]bool{"a.lacking": true}, plan.Missing, "a context rebuild is not missing, it is the fix's context")
}
