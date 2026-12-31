package runplan

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
)

const (
	seed    topology.NodeKey = "analytics.seed_fx_rates_eur"
	current topology.NodeKey = "analytics.fx_rates_current"
	latest  topology.NodeKey = "analytics.fx_rates_latest_eur"
	table   topology.NodeKey = "analytics.fx_transactions_eur"
)

var dependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.SchemaBound, Relation: string(seed), Allowed: []string{string(current)}}

// nodes returns one dbt-model node per key.
func nodes(keys ...topology.NodeKey) []topology.Node {
	out := make([]topology.Node, 0, len(keys))
	for _, k := range keys {
		out = append(out, topology.Node{Key: k, NodeType: "dbt-model"})
	}
	return out
}

// fxGraph is the seed, the view that reads it, the view that reads that view
// and a table that reads the seed.
func fxGraph() topology.Graph {
	return topology.NewGraph(nodes(seed, current, latest, table), []topology.Edge{
		{Upstream: seed, Downstream: current},
		{Upstream: current, Downstream: latest},
		{Upstream: seed, Downstream: table},
	})
}

func taskOf(p Plan, k topology.NodeKey) PlannedTask {
	for _, t := range p.Tasks {
		if t.Key == k {
			return t
		}
	}
	return PlannedTask{}
}

func TestApplyReloads_AddsTheRebuildsAfterTheSeed(t *testing.T) {
	g := fxGraph()
	full := model.OperationFullRefresh
	p := ApplyReloads(flatPlan([]topology.NodeKey{seed}), g, model.OperationRun, []SeedReload{{Seed: seed, DependentsCheck: dependentsCheck, Plan: seedreload.Plan{
		Load: seedreload.Load{Operation: full, DropsTable: true, Reason: "columns changed"},
		Rebuilds: []seedreload.Rebuild{
			{Key: string(current), Operation: model.OperationRun, Reason: "rebuild: dropped by the load of analytics.seed_fx_rates_eur"},
			{Key: string(latest), Operation: model.OperationRun, Reason: "rebuild: dropped by the load of analytics.seed_fx_rates_eur, through analytics.fx_rates_current"},
		}}}}, nil)

	assert.Equal(t, []PlannedTask{
		{Key: current, Reason: "rebuild: dropped by the load of analytics.seed_fx_rates_eur", RebuildOf: seed},
		{Key: latest, Reason: "rebuild: dropped by the load of analytics.seed_fx_rates_eur, through analytics.fx_rates_current", RebuildOf: seed},
		{Key: seed, Operation: &full, Reason: "columns changed", DependentsCheck: dependentsCheck},
	}, p.Tasks)
	assert.Equal(t, []topology.NodeKey{seed}, p.Ready)
}

func TestApplyReloads_SetsAnOperationOnlyWhereItDiffersFromTheRuns(t *testing.T) {
	g := fxGraph()
	p := ApplyReloads(flatPlan([]topology.NodeKey{seed}), g, model.OperationFullRefresh, []SeedReload{{Seed: seed, Plan: seedreload.Plan{
		Load:     seedreload.Load{Operation: model.OperationFullRefresh, DropsTable: true},
		Rebuilds: []seedreload.Rebuild{{Key: string(current), Operation: model.OperationRun}}}}}, nil)

	run := model.OperationRun
	assert.Nil(t, taskOf(p, seed).Operation)
	assert.Equal(t, &run, taskOf(p, current).Operation)
}

func TestApplyReloads_ARefusedSeedIsNotReadyAndNeitherIsAnythingBelowIt(t *testing.T) {
	g := fxGraph() // fx_transactions_eur reads the seed
	p := ApplyReloads(topologyPlan(g, set(seed, table), nil), g, model.OperationRun, []SeedReload{{Seed: seed, Plan: seedreload.Plan{
		Load: seedreload.Load{Operation: model.OperationFullRefresh, Refusal: model.FailureReasonSeedFullRefreshDisabled, Reason: "columns changed; +full_refresh: false keeps the table, so no command can apply the change"}}}}, nil)

	assert.Equal(t, model.FailureReasonSeedFullRefreshDisabled, taskOf(p, seed).Refusal)
	assert.Empty(t, p.Ready)
}

// An ephemeral node between the seed and a view is no task, so nothing in the
// plan holds the view back; the refused seed still does.
func TestApplyReloads_ATaskBelowARefusedSeedThroughANodeWithoutATaskIsNotReady(t *testing.T) {
	g := topology.NewGraph(nodes("a.seed", "a.clean", "a.view", "a.other"), []topology.Edge{
		{Upstream: "a.seed", Downstream: "a.clean"}, {Upstream: "a.clean", Downstream: "a.view"},
	})
	p := ApplyReloads(flatPlan([]topology.NodeKey{"a.seed", "a.view", "a.other"}), g, model.OperationRun, []SeedReload{{Seed: "a.seed", Plan: seedreload.Plan{
		Load: seedreload.Load{Refusal: model.FailureReasonSeedFullRefreshDisabled}}}}, nil)

	assert.Equal(t, []topology.NodeKey{"a.other"}, p.Ready)
}

func TestApplyReloads_AnInheritedViewBelowAReloadedSeedRunsAgain(t *testing.T) {
	g := fxGraph()
	root := uuid.New()
	p := ApplyReloads(topologyPlan(g, set(seed), map[topology.NodeKey]uuid.UUID{current: root}), g, model.OperationRun, []SeedReload{{Seed: seed, Plan: seedreload.Plan{
		Load:     seedreload.Load{Operation: model.OperationRun, DropsTable: true},
		Rebuilds: []seedreload.Rebuild{{Key: string(current), Operation: model.OperationRun, Reason: "r"}}}}}, nil)

	assert.False(t, taskOf(p, current).Inherited)
	assert.Equal(t, uuid.Nil, taskOf(p, current).InheritedFrom)
	assert.NotContains(t, p.Ready, current)
}

func TestApplyReloads_AViewOfTwoReloadedSeedsIsOneTaskWaitingForBoth(t *testing.T) {
	g := topology.NewGraph(nodes("a.seed_one", "a.seed_two", "a.both"), []topology.Edge{{Upstream: "a.seed_one", Downstream: "a.both"}, {Upstream: "a.seed_two", Downstream: "a.both"}})
	both := seedreload.Rebuild{Key: "a.both", Operation: model.OperationRun}
	one, two := both, both
	one.Reason, two.Reason = "rebuild: dropped by the load of a.seed_one", "rebuild: dropped by the load of a.seed_two"
	p := ApplyReloads(flatPlan([]topology.NodeKey{"a.seed_two", "a.seed_one"}), g, model.OperationRun, []SeedReload{
		{Seed: "a.seed_two", Plan: seedreload.Plan{Load: seedreload.Load{DropsTable: true}, Rebuilds: []seedreload.Rebuild{two}}},
		{Seed: "a.seed_one", Plan: seedreload.Plan{Load: seedreload.Load{DropsTable: true}, Rebuilds: []seedreload.Rebuild{one}}},
	}, nil)

	assert.Len(t, p.Tasks, 3)
	assert.Equal(t, topology.NodeKey("a.seed_one"), taskOf(p, "a.both").RebuildOf)
	assert.Equal(t, "rebuild: dropped by the load of a.seed_one", taskOf(p, "a.both").Reason)
	assert.Equal(t, []topology.NodeKey{"a.seed_one", "a.seed_two"}, p.Ready)
}

func TestApplyReloads_LeavesThePlanItWasGivenUntouched(t *testing.T) {
	g := fxGraph()
	in := flatPlan([]topology.NodeKey{seed})
	ApplyReloads(in, g, model.OperationRun, []SeedReload{{Seed: seed, Plan: seedreload.Plan{Load: seedreload.Load{Reason: "r"}}}}, nil)
	assert.Equal(t, flatPlan([]topology.NodeKey{seed}), in)
}

func TestSeedReloadGraph_AdaptsTheTopologyGraph(t *testing.T) {
	no := false
	g := topology.NewGraph([]topology.Node{
		{Key: seed, NodeType: "dbt-seed", Materialized: "seed", FullRefresh: &no, ScheduleName: "seed"},
		{Key: current, NodeType: "dbt-model", Materialized: "view", ResolvedRelationID: "analytics.fx_rates_now", ScheduleName: "hourly"},
		{Key: table, NodeType: "dbt-model", Materialized: "table"},
	}, []topology.Edge{{Upstream: seed, Downstream: current}, {Upstream: seed, Downstream: table}})
	sg := SeedReloadGraph(g)

	n, ok := sg.Node(string(current))
	assert.True(t, ok)
	assert.Equal(t, seedreload.Node{Key: string(current), NodeType: "dbt-model", Materialized: "view", Schedule: "hourly", Relation: "analytics.fx_rates_now"}, n)
	_, ok = sg.Node("analytics.absent")
	assert.False(t, ok)
	assert.Equal(t, []string{string(seed)}, sg.Upstreams(string(current)))
	assert.Equal(t, []string{string(current), string(table)}, sg.Downstreams(string(seed)))

	s, _ := sg.Node(string(seed))
	assert.Equal(t, &no, s.FullRefresh)
	assert.Equal(t, string(seed), s.Relation)
	assert.Equal(t, s, SeedNode(topology.Node{Key: seed, NodeType: "dbt-seed", Materialized: "seed", FullRefresh: &no, ScheduleName: "seed"}))
}

// A build run builds a node, which runs it: a reloaded seed and its rebuilds
// that only need run keep the build, and only a needed full refresh is
// stamped on its task.
func TestApplyReloads_ABuildRunCoversRun(t *testing.T) {
	g := fxGraph()
	full := model.OperationFullRefresh
	p := ApplyReloads(flatPlan([]topology.NodeKey{seed}), g, model.OperationBuild, []SeedReload{{Seed: seed, Plan: seedreload.Plan{
		Load: seedreload.Load{Operation: model.OperationRun, DropsTable: true},
		Rebuilds: []seedreload.Rebuild{
			{Key: string(current), Operation: model.OperationRun},
			{Key: string(latest), Operation: model.OperationFullRefresh},
		}}}}, nil)

	assert.Nil(t, taskOf(p, seed).Operation)
	assert.Nil(t, taskOf(p, current).Operation)
	assert.Equal(t, &full, taskOf(p, latest).Operation)

	p = ApplyReloads(flatPlan([]topology.NodeKey{seed}), g, model.OperationBuild, []SeedReload{{Seed: seed, Plan: seedreload.Plan{
		Load: seedreload.Load{Operation: model.OperationFullRefresh, DropsTable: true}}}}, nil)

	assert.Equal(t, &full, taskOf(p, seed).Operation)
}

func TestApplyReloads_ALoadThatOverridesTheFullRefreshSettingMarksTheSeedsTask(t *testing.T) {
	g := fxGraph()
	run := model.OperationRun
	reason := "full refresh requested by an operator; +full_refresh: false is overridden for this run, so the table is dropped and created again"
	p := ApplyReloads(flatPlan([]topology.NodeKey{seed}), g, model.OperationFullRefresh, []SeedReload{{Seed: seed, DependentsCheck: dependentsCheck, Plan: seedreload.Plan{
		Load:     seedreload.Load{Operation: model.OperationRun, DropsTable: true, OverridesFullRefreshSetting: true, Reason: reason},
		Rebuilds: []seedreload.Rebuild{{Key: string(current), Operation: model.OperationRun}}}}}, nil)

	assert.Equal(t, PlannedTask{Key: seed, Operation: &run, Reason: reason, DependentsCheck: dependentsCheck, OverridesFullRefreshSetting: true}, taskOf(p, seed))
	assert.False(t, taskOf(p, current).OverridesFullRefreshSetting, "a rebuild never overrides a setting")
}

const (
	scores     topology.NodeKey = "ml.scores"
	scoresNow  topology.NodeKey = "mart.scores_now"
	scoresTop  topology.NodeKey = "mart.scores_top"
	scoresCopy topology.NodeKey = "mart.scores_copy"
)

// scoresGraph is the Python node ml.scores, the view on its table, the view on
// that view and a table that reads the first view.
func scoresGraph() topology.Graph {
	return topology.NewGraph(nodes(scores, scoresNow, scoresTop, scoresCopy), []topology.Edge{
		{Upstream: scores, Downstream: scoresNow},
		{Upstream: scoresNow, Downstream: scoresTop},
		{Upstream: scoresNow, Downstream: scoresCopy},
	})
}

// A Python node that replaces its table keeps its own task as it is, and the
// views below it become tasks that wait for it, one the run already had among
// them. A task that reads a rebuilt view waits for the rebuild.
func TestApplyReloads_AddsTheRebuildsAfterAPythonNodeThatReplacesItsTable(t *testing.T) {
	g := scoresGraph()
	full := model.OperationFullRefresh

	p := ApplyReloads(topologyPlan(g, set(scores, scoresNow, scoresCopy), nil), g, model.OperationRun, nil, []ReplacedTable{{Node: scores, Rebuilds: []seedreload.Rebuild{
		{Key: string(scoresNow), Operation: model.OperationRun, Reason: "rebuild: may be stale on Trino after the run of ml.scores"},
		{Key: string(scoresTop), Operation: full, Reason: "rebuild: may be stale on Trino after the run of ml.scores, through mart.scores_now"},
	}}})

	assert.Equal(t, []PlannedTask{
		{Key: scoresCopy},
		{Key: scoresNow, Reason: "rebuild: may be stale on Trino after the run of ml.scores", RebuildOf: scores},
		{Key: scoresTop, Operation: &full, Reason: "rebuild: may be stale on Trino after the run of ml.scores, through mart.scores_now", RebuildOf: scores},
		{Key: scores},
	}, p.Tasks)
	assert.Equal(t, []topology.NodeKey{scores}, p.Ready)
}

// A view below a seed and a Python node is one task that waits for both, and it
// names the first of the two in key order, whichever of them is the seed.
func TestApplyReloads_AViewBelowASeedAndAReplacedTableIsOneTaskWaitingForBoth(t *testing.T) {
	for _, c := range []struct{ seed, python, first topology.NodeKey }{
		{"a.seed", "b.python", "a.seed"},
		{"b.seed", "a.python", "a.python"},
	} {
		g := topology.NewGraph(nodes(c.seed, c.python, "c.both"), []topology.Edge{{Upstream: c.seed, Downstream: "c.both"}, {Upstream: c.python, Downstream: "c.both"}})
		rebuildAfter := func(k topology.NodeKey) []seedreload.Rebuild {
			return []seedreload.Rebuild{{Key: "c.both", Operation: model.OperationRun, Reason: "rebuild after " + string(k)}}
		}

		p := ApplyReloads(flatPlan([]topology.NodeKey{c.seed, c.python}), g, model.OperationRun,
			[]SeedReload{{Seed: c.seed, Plan: seedreload.Plan{Load: seedreload.Load{DropsTable: true}, Rebuilds: rebuildAfter(c.seed)}}},
			[]ReplacedTable{{Node: c.python, Rebuilds: rebuildAfter(c.python)}})

		assert.Len(t, p.Tasks, 3)
		assert.Equal(t, PlannedTask{Key: "c.both", Reason: "rebuild after " + string(c.first), RebuildOf: c.first}, taskOf(p, "c.both"))
		assert.ElementsMatch(t, []topology.NodeKey{c.seed, c.python}, p.Ready)
	}
}

// A Python node that is no task of the plan does not run, so nothing is rebuilt
// after it.
func TestApplyReloads_AReplacedTableOutsideThePlanChangesNothing(t *testing.T) {
	g := scoresGraph()
	in := flatPlan([]topology.NodeKey{scoresCopy})
	assert.Equal(t, in, ApplyReloads(in, g, model.OperationRun, nil, []ReplacedTable{
		{Node: scores, Rebuilds: []seedreload.Rebuild{{Key: string(scoresNow), Operation: model.OperationRun}}}}))
}
