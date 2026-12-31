package runstart_test

import (
	"context"
	"testing"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/identity"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/runplan"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/carolsimone/continuo/run-controller/service/runstart"
	"github.com/carolsimone/continuo/run-controller/service/uow"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	scores    topology.NodeKey = "ml.scores"
	scoresNow topology.NodeKey = "mart.scores_now"
	scoresTop topology.NodeKey = "mart.scores_top"
	scoresLog topology.NodeKey = "mart.scores_log"
	report    topology.NodeKey = "ml.report"
	last      topology.NodeKey = "ml.last"
)

const afterScores = "rebuild: dropped by the run of ml.scores"

// scoresTopology is the Python node ml.scores of the project ml, which writes
// its table in mode and runs hourly; the view mart.scores_now of the project
// svc on its table, which runs daily; the dormant view mart.scores_top on that
// view; and two hourly nodes that read the first view: the dbt table
// mart.scores_log and the Python node ml.report, which appends its rows.
func scoresTopology(mode model.ModeType) topology.Graph {
	node := func(key topology.NodeKey, project, nodeType, materialized, schedule string) topology.Node {
		schema, table := string(key[:len(key)-len(tableOf(key))-1]), tableOf(key)
		return topology.Node{Key: key, ProjectName: project, SchemaName: schema, TableName: table, NodeType: nodeType,
			Materialized: materialized, ImageTag: project + ":7", ScheduleName: schedule}
	}
	python := node(scores, "ml", "python-node", "", "hourly")
	python.ModeType = mode
	appended := node(report, "ml", "python-node", "", "hourly")
	appended.ModeType = model.ModeTypeAppend
	return topology.NewGraph(
		[]topology.Node{python, appended,
			node(scoresNow, "svc", "dbt-model", "view", "daily"),
			node(scoresTop, "svc", "dbt-model", "view", ""),
			node(scoresLog, "svc", "dbt-model", "table", "hourly")},
		[]topology.Edge{{Upstream: scores, Downstream: scoresNow}, {Upstream: scoresNow, Downstream: scoresTop},
			{Upstream: scoresNow, Downstream: scoresLog}, {Upstream: scoresNow, Downstream: report}},
	)
}

// tableOf is the table of key, "<schema>.<table>".
func tableOf(key topology.NodeKey) string {
	for i, c := range string(key) {
		if c == '.' {
			return string(key)[i+1:]
		}
	}
	return ""
}

// scoresUoW is a unit of work over scoresTopology(mode) on the live rel-7, with
// the nodes of the hourly schedule and the source tasks given. No seed of it
// ever loaded.
func scoresUoW(mode model.ModeType, tasks []run.Task) (*uow.FakeUnitOfWork, *graphTopology) {
	u, topo := fakeUoW(livePointer, tasks)
	topo.graph = scoresTopology(mode)
	topo.schedules = map[string][]topology.NodeKey{"hourly": {scores, scoresLog, report}}
	u.MaterializationRepo = loadedColumns{}
	return u, topo
}

// A run of a Python node that replaces its table rebuilds the views below it,
// whatever their schedule and project: here one of a daily schedule and a
// dormant one of another project. The tasks that read a rebuilt view wait for
// it. The node's own task keeps the run's operation, with no reason and no
// dependents check, and is all that is ready.
func TestPlanner_ARunOfANodeThatReplacesItsTableRebuildsTheViewsBelowIt(t *testing.T) {
	for _, c := range []struct {
		engine string
		family warehouse.Family
		why    string
	}{
		{"postgres", warehouse.SchemaBound, afterScores},
		{"trino", warehouse.LateBinding, "rebuild: may be stale on Trino after the run of ml.scores"},
		{"duckdb", warehouse.LateBinding, "rebuild: may be stale on DuckDB after the run of ml.scores"},
	} {
		t.Run(c.engine, func(t *testing.T) {
			u, _ := scoresUoW(model.ModeTypeReplace, nil)
			p := runstart.Planner{Tasks: defaults, Family: c.family, Engine: c.engine}

			sel, err := p.Schedule(context.Background(), u, tenant, "hourly", model.OperationRun)

			require.NoError(t, err)
			assert.Equal(t, []runplan.PlannedTask{
				{Key: scoresLog},
				{Key: scoresNow, Reason: c.why, RebuildOf: scores},
				{Key: scoresTop, Reason: c.why + ", through mart.scores_now", RebuildOf: scores},
				{Key: report},
				{Key: scores},
			}, sel.Plan.Tasks)
			assert.Equal(t, []topology.NodeKey{scores}, sel.Plan.Ready)
			assert.Equal(t, []topology.NodeKey{scoresNow}, sel.Graph.Upstreams(scoresLog))
			assert.Empty(t, sel.SeedReloads)
			assert.Empty(t, sel.RefreshOnSchedule())
		})
	}
}

// A node that appends or upserts keeps its table, so a run of it rebuilds no
// view. Neither does a node whose release does not state its mode.
func TestPlanner_ARunOfANodeThatKeepsItsTableRebuildsNothing(t *testing.T) {
	for _, mode := range []model.ModeType{model.ModeTypeAppend, model.ModeTypeUpsert, ""} {
		t.Run("mode "+string(mode), func(t *testing.T) {
			u, _ := scoresUoW(mode, nil)

			sel, err := fxPlanner.Schedule(context.Background(), u, tenant, "hourly", model.OperationRun)

			require.NoError(t, err)
			assert.Equal(t, []runplan.PlannedTask{{Key: scoresLog}, {Key: report}, {Key: scores}}, sel.Plan.Tasks)
		})
	}
}

// Every kind of run that runs the node rebuilds the views below it.
func TestPlanner_EveryRunKindRebuildsTheViewsBelowAReplacedTable(t *testing.T) {
	ctx := context.Background()
	failed := func() []run.Task {
		return []run.Task{task(scores, run.TaskStatusFailed), task(scoresLog, run.TaskStatusSkipped), task(report, run.TaskStatusSkipped)}
	}
	kinds := map[string]func(t *testing.T) runstart.Selection{
		"schedule": func(t *testing.T) runstart.Selection {
			u, _ := scoresUoW(model.ModeTypeReplace, nil)
			sel, err := fxPlanner.Schedule(ctx, u, tenant, "hourly", model.OperationBuild)
			require.NoError(t, err)
			return sel
		},
		"rerun": func(t *testing.T) runstart.Selection {
			u, _ := scoresUoW(model.ModeTypeReplace, failed())
			sel, err := fxPlanner.Rerun(ctx, u, sourceRun(t, run.ReleaseStamp{ReleaseID: "rel-7", PromotionSeq: 12}))
			require.NoError(t, err)
			return sel
		},
		"single node": func(t *testing.T) runstart.Selection {
			u, _ := scoresUoW(model.ModeTypeReplace, nil)
			target := run.NodeID{ProjectName: "ml", SchemaName: "ml", TableName: "scores"}
			sel, err := fxPlanner.SingleNode(ctx, u, tenant, target, model.OperationRun, nil, nil)
			require.NoError(t, err)
			assert.Equal(t, []topology.NodeKey{scoresNow, scoresTop, scores}, keysOf(sel.Plan.Tasks))
			assert.Empty(t, sel.RefreshOnSchedule(), "only a seed's load names the nodes that refresh on their schedule")
			return sel
		},
		"rebase": func(t *testing.T) runstart.Selection {
			u, topo := scoresUoW(model.ModeTypeReplace, failed())
			topo.schedules = map[string][]topology.NodeKey{"daily": {scores, scoresLog, report}}
			sel, pv, err := fxPlanner.Rebase(ctx, u, sourceRun(t, run.ReleaseStamp{ReleaseID: "rel-3", PromotionSeq: 9}), runstart.RebaseOptions{})
			require.NoError(t, err)
			assert.Equal(t, sel.Plan, pv.Plan)
			assert.Equal(t, 2, pv.Downstream, "the rebuilds of the two views")
			return sel
		},
	}
	for name, plan := range kinds {
		t.Run(name, func(t *testing.T) {
			sel := plan(t)
			assert.Equal(t, runplan.PlannedTask{Key: scoresNow, Reason: afterScores, RebuildOf: scores}, taskOf(sel.Plan, scoresNow))
			assert.Equal(t, runplan.PlannedTask{Key: scoresTop, Reason: afterScores + ", through mart.scores_now", RebuildOf: scores}, taskOf(sel.Plan, scoresTop))
			assert.Equal(t, runplan.PlannedTask{Key: scores}, taskOf(sel.Plan, scores))
			assert.Equal(t, []topology.NodeKey{scores}, sel.Plan.Ready)
		})
	}
}

// A view a run already has as a task of its own schedule is that one task: it
// becomes the rebuild and stays behind the node.
func TestPlanner_AViewOfTheSameScheduleIsOneTask(t *testing.T) {
	u, topo := scoresUoW(model.ModeTypeReplace, nil)
	topo.schedules["hourly"] = []topology.NodeKey{scores, scoresNow, scoresTop}

	sel, err := fxPlanner.Schedule(context.Background(), u, tenant, "hourly", model.OperationRun)

	require.NoError(t, err)
	assert.Equal(t, []topology.NodeKey{scoresNow, scoresTop, scores}, keysOf(sel.Plan.Tasks))
	assert.Equal(t, scores, taskOf(sel.Plan, scoresNow).RebuildOf)
	assert.Equal(t, []topology.NodeKey{scores}, sel.Plan.Ready)
}

// A test run writes no table, so it rebuilds nothing.
func TestPlanner_ATestRunRebuildsNothingBelowAReplacedTable(t *testing.T) {
	u, topo := scoresUoW(model.ModeTypeReplace, nil)
	one := 1
	g := scoresTopology(model.ModeTypeReplace)
	tested, _ := g.Node(scoresLog)
	tested.TestCount = &one
	python, _ := g.Node(scores)
	topo.graph = topology.NewGraph([]topology.Node{tested, python}, nil)
	topo.schedules["hourly"] = []topology.NodeKey{scores, scoresLog}

	sel, err := fxPlanner.Schedule(context.Background(), u, tenant, "hourly", model.OperationTest)

	require.NoError(t, err)
	assert.Equal(t, []runplan.PlannedTask{{Key: scoresLog}}, sel.Plan.Tasks)
}

// A run whose seed creates its table again and whose Python node replaces its
// own rebuilds the views of both; a view below both is one task that waits for
// both, and only the seed's load is a seed reload of the selection.
func TestPlanner_ARunWithASeedLoadAndAReplacedTableRebuildsTheViewsOfBoth(t *testing.T) {
	const both topology.NodeKey = "analytics.fx_scores"
	u, topo := scoresUoW(model.ModeTypeReplace, nil)
	u.MaterializationRepo = loadedColumns{seed: "sha256:old"}
	nodes := []topology.Node{fxNode(both, "dbt-model", "view", "")}
	edges := []topology.Edge{{Upstream: scores, Downstream: both}, {Upstream: seed, Downstream: both}}
	for _, g := range []topology.Graph{fxTopology(), scoresTopology(model.ModeTypeReplace)} {
		for _, k := range g.Keys() {
			n, _ := g.Node(k)
			nodes = append(nodes, n)
			for _, d := range g.Downstreams(k) {
				edges = append(edges, topology.Edge{Upstream: k, Downstream: d})
			}
		}
	}
	topo.graph = topology.NewGraph(nodes, edges)
	topo.schedules["hourly"] = []topology.NodeKey{seed, scores}

	sel, err := fxPlanner.Schedule(context.Background(), u, tenant, "hourly", model.OperationRun)

	require.NoError(t, err)
	assert.Equal(t, []topology.NodeKey{current, latest, both, seed, scoresNow, scoresTop, scores}, keysOf(sel.Plan.Tasks))
	assert.Equal(t, seed, taskOf(sel.Plan, both).RebuildOf, "the first of the two in key order")
	assert.Equal(t, seed, taskOf(sel.Plan, current).RebuildOf)
	assert.Equal(t, scores, taskOf(sel.Plan, scoresNow).RebuildOf)
	assert.Equal(t, []topology.NodeKey{seed, scores}, sel.Plan.Ready)
	require.NotNil(t, taskOf(sel.Plan, seed).DependentsCheck)
	assert.Nil(t, taskOf(sel.Plan, scores).DependentsCheck)
	require.Len(t, sel.SeedReloads, 1)
	assert.Equal(t, seed, sel.SeedReloads[0].Seed)
}

// A rerun of a run whose node ran and whose rebuild failed executes the rebuild
// again, for the node whose run dropped the view; the node does not run again.
func TestPlanner_ARerunExecutesAFailedRebuildWithoutTheNodeItRebuildsFor(t *testing.T) {
	rebuild := task(scoresNow, run.TaskStatusFailed)
	rebuild.PlanReason, rebuild.RebuildOf = afterScores, scores
	u, _ := scoresUoW(model.ModeTypeReplace, []run.Task{task(scores, run.TaskStatusSucceeded), rebuild})

	sel, err := fxPlanner.Rerun(context.Background(), u, sourceRun(t, run.ReleaseStamp{ReleaseID: "rel-7", PromotionSeq: 12}))

	require.NoError(t, err)
	assert.Equal(t, []topology.NodeKey{scoresNow, scores}, keysOf(sel.Plan.Tasks))
	assert.Equal(t, runplan.PlannedTask{Key: scoresNow, Reason: afterScores, RebuildOf: scores}, taskOf(sel.Plan, scoresNow))
	assert.True(t, taskOf(sel.Plan, scores).Inherited)
	assert.Equal(t, []topology.NodeKey{scoresNow}, sel.Plan.Ready)
}

// Why a view is rebuilt, and how, depends on the warehouse family, so a planner
// without one refuses a run that replaces a table with views below it.
func TestPlanner_RefusesToPlanAReplacedTableWithoutAWarehouseFamily(t *testing.T) {
	u, _ := scoresUoW(model.ModeTypeReplace, nil)
	_, err := runstart.Planner{Tasks: defaults}.Schedule(context.Background(), u, tenant, "hourly", model.OperationRun)
	assert.ErrorIs(t, err, runstart.ErrNoWarehouseFamily)
}

// A rebase compares the nodes a node reads in the source's graph and in the live
// one, and both hold a view of another schedule that the source's run rebuilt.
// So a node that reads the view is not taken as changed, and a rebase that also
// runs changed upstream nodes does not run ml.report again, which would append
// its rows twice. The view is only compared: it succeeded and ml.scores does not
// run again, so nothing rebuilds it and it is no task of the rebase, whatever the
// live release makes of it. The same holds when the source inherited the view's
// task, which then names no node it rebuilds for.
func TestPlanner_ARebaseComparesTheRebuiltViewsOfOtherSchedulesAndRunsNone(t *testing.T) {
	rebuilt := func(key topology.NodeKey) run.Task {
		t := task(key, run.TaskStatusSucceeded)
		t.PlanReason, t.RebuildOf = afterScores, scores
		return t
	}
	inherited := func(key topology.NodeKey) run.Task { return inheritedTask(key, uuid.New()) }
	same := func(*topology.Node) {}
	for name, c := range map[string]struct {
		view func(topology.NodeKey) run.Task
		live func(*topology.Node)
	}{
		"rebuilt by the source":       {rebuilt, same},
		"inherited by the source":     {inherited, same},
		"changed in the live release": {rebuilt, func(n *topology.Node) { n.ContentHash = "sha256:new" }},
		"now a table":                 {rebuilt, func(n *topology.Node) { n.Materialized = "table" }},
	} {
		t.Run(name, func(t *testing.T) {
			u, topo := scoresUoW(model.ModeTypeReplace, []run.Task{task(scores, run.TaskStatusSucceeded), c.view(scoresNow), c.view(scoresTop),
				task(report, run.TaskStatusSucceeded), task(last, run.TaskStatusFailed)})
			graph := func(edit func(*topology.Node)) topology.Graph {
				g := scoresTopology(model.ModeTypeReplace)
				nodes := []topology.Node{{Key: last, ProjectName: "ml", SchemaName: "ml", TableName: "last", NodeType: "python-node", ScheduleName: "hourly"}}
				for _, k := range []topology.NodeKey{scores, scoresNow, scoresTop, report} {
					n, _ := g.Node(k)
					if k == scoresNow {
						edit(&n)
					}
					nodes = append(nodes, n)
				}
				return topology.NewGraph(nodes, []topology.Edge{{Upstream: scores, Downstream: scoresNow}, {Upstream: scoresNow, Downstream: scoresTop},
					{Upstream: scoresNow, Downstream: report}, {Upstream: report, Downstream: last}})
			}
			topo.releases = map[string]topology.Graph{"rel-3": graph(same), "rel-7": graph(c.live)}
			topo.schedules["hourly"] = []topology.NodeKey{scores, report, last}
			source, err := run.NewPendingRun(tenant, uuid.New(), "hourly", run.KindCron, nil, identity.SystemUserID, model.OperationRun,
				run.ReleaseStamp{ReleaseID: "rel-3", PromotionSeq: 9}, planNow)
			require.NoError(t, err)

			sel, pv, err := fxPlanner.Rebase(context.Background(), u, source, runstart.RebaseOptions{IncludeChangedUpstream: true})

			require.NoError(t, err)
			assert.Empty(t, pv.Changed)
			assert.Equal(t, 1, pv.WillRun())
			assert.Equal(t, []topology.NodeKey{last}, sel.Plan.Ready)
			assert.Equal(t, []topology.NodeKey{last, report, scores}, keysOf(sel.Plan.Tasks))
			assert.True(t, taskOf(sel.Plan, report).Inherited)
			assert.True(t, taskOf(sel.Plan, scores).Inherited)
		})
	}
}
