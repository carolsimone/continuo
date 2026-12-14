package release_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/carolsimone/continuo/release-controller/domain/release"
)

func planNode(id, project string, ups ...string) release.Node {
	return release.Node{UniqueID: id, NodeType: "dbt-model", ProjectName: project, UpstreamUniqueIDs: ups}
}

// devChain is dev's chain of project-py's py_daily_kpis:
//
//	seed_fx_rates_eur [finance] → fx_transactions_eur [finance] → daily_transactions [core] → py_daily_kpis [project-py] → dbt_daily_kpis [core]
func devChain() release.Topology {
	seed := planNode("finance.seed_fx_rates_eur", "finance")
	seed.NodeType = "dbt-seed"
	return release.Topology{
		seed,
		planNode("finance.fx_transactions_eur", "finance", "finance.seed_fx_rates_eur"),
		planNode("core.daily_transactions", "core", "finance.fx_transactions_eur"),
		planNode("py.py_daily_kpis", "project-py", "core.daily_transactions"),
		planNode("core.dbt_daily_kpis", "core", "py.py_daily_kpis"),
	}
}

// A release of project-py that changes py_daily_kpis rebuilds it and the
// node below it, copies only the table py_daily_kpis reads, and builds
// nothing of finance's.
func TestPlanValidation_DevChainCopiesOnlyTheTableARebuiltNodeReads(t *testing.T) {
	plan := release.PlanValidation(devChain(), []string{"py.py_daily_kpis"}, nil)

	assert.Equal(t, []string{"core.daily_transactions", "core.dbt_daily_kpis", "py.py_daily_kpis"}, plan.NodeIDs)
	assert.Equal(t, map[string]bool{"py.py_daily_kpis": true, "core.dbt_daily_kpis": true}, plan.Rebuilt)
}

// A rebuilt node waits for its upstreams in the check; a copied node waits
// for nothing, since a copy reads only production.
func TestPlanValidation_ACopiedNodeWaitsForNothing(t *testing.T) {
	topo := devChain()
	plan := release.PlanValidation(topo, []string{"py.py_daily_kpis"}, nil)
	inSet := map[string]bool{}
	for _, id := range plan.NodeIDs {
		inSet[id] = true
	}

	assert.Empty(t, plan.WaitsFor(topo, "core.daily_transactions", inSet), "a copy has no upstream_node_ids")
	assert.Equal(t, []string{"core.daily_transactions"}, plan.WaitsFor(topo, "py.py_daily_kpis", inSet))
	assert.Equal(t, []string{"py.py_daily_kpis"}, plan.WaitsFor(topo, "core.dbt_daily_kpis", inSet))
}

// fixChain is a fix's picture: the rejected release changed far and near,
// which validated ok (the fix's context rebuilds); the fix changes scope.
//
//	top → far → mid → near → scope → below
//	              side ──────┘
func fixChain() release.Topology {
	return release.Topology{
		planNode("a.top", "a"),
		planNode("a.far", "a", "a.top"),
		planNode("a.mid", "a", "a.far"),
		planNode("a.near", "a", "a.mid"),
		planNode("b.side", "b"),
		planNode("b.scope", "b", "a.near", "b.side"),
		planNode("b.below", "b", "b.scope"),
	}
}

// A context rebuild one step above the scope is rebuilt, so the fix's node
// reads the shape the rejected release made, and its own upstreams are copied.
func TestPlanValidation_AContextRebuildOneStepUpIsRebuiltAndItsParentsCopied(t *testing.T) {
	plan := release.PlanValidation(fixChain(), []string{"b.scope"}, []string{"a.near"})

	assert.Equal(t, []string{"a.mid", "a.near", "b.below", "b.scope", "b.side"}, plan.NodeIDs)
	assert.Equal(t, map[string]bool{"a.near": true, "b.scope": true, "b.below": true}, plan.Rebuilt)
}

// A context rebuild two steps up, behind a copied table, is not built: the
// copied table between is built from production, so nothing reads it.
func TestPlanValidation_AContextRebuildBehindACopiedTableIsNotBuilt(t *testing.T) {
	plan := release.PlanValidation(fixChain(), []string{"b.scope"}, []string{"a.far"})

	assert.Equal(t, []string{"a.near", "b.below", "b.scope", "b.side"}, plan.NodeIDs)
	assert.Equal(t, map[string]bool{"b.scope": true, "b.below": true}, plan.Rebuilt)
}

// A context rebuild whose upstream is a context rebuild too rebuilds both,
// and copies the table above the higher one.
func TestPlanValidation_AChainOfContextRebuildsIsRebuilt(t *testing.T) {
	plan := release.PlanValidation(fixChain(), []string{"b.scope"}, []string{"a.far", "a.mid", "a.near"})

	assert.Equal(t, []string{"a.far", "a.mid", "a.near", "a.top", "b.below", "b.scope", "b.side"}, plan.NodeIDs)
	assert.Equal(t, map[string]bool{"a.far": true, "a.mid": true, "a.near": true, "b.scope": true, "b.below": true}, plan.Rebuilt)
}

// Case F of the design: a node below the change, in core, also reads a
// finance seed that the releasing project-py does not read. The rebuilt
// core node reads that seed, so the check copies it.
func TestPlanValidation_ANodeBelowTheChangeCopiesAThirdProjectsTable(t *testing.T) {
	topo := devChain()
	fees := planNode("finance.seed_fees", "finance")
	fees.NodeType = "dbt-seed"
	topo = append(topo, fees)
	for i := range topo {
		if topo[i].UniqueID == "core.dbt_daily_kpis" {
			topo[i].UpstreamUniqueIDs = append(topo[i].UpstreamUniqueIDs, "finance.seed_fees")
		}
	}

	plan := release.PlanValidation(topo, []string{"py.py_daily_kpis"}, nil)

	assert.Equal(t, []string{"core.daily_transactions", "core.dbt_daily_kpis", "finance.seed_fees", "py.py_daily_kpis"}, plan.NodeIDs)
	assert.False(t, plan.Rebuilt["finance.seed_fees"], "the finance seed is copied")
}

// A table outside continuo (unknown-external) is never built: the rebuilt
// node reads it where it is.
func TestPlanValidation_ATableOutsideContinuoIsNotBuilt(t *testing.T) {
	topo := release.Topology{
		unknownExternalProbe(),
		planNode("a.m", "a", "raw.external_probe"),
	}

	plan := release.PlanValidation(topo, []string{"a.m"}, []string{"raw.external_probe"})

	assert.Equal(t, []string{"a.m"}, plan.NodeIDs)
}
