// Package runstart chooses the tasks of a new run from the release the run
// reads and starts the run, inside the transaction that creates it. Each kind
// of run has a selection method that reads the slice of the release its
// runplan selector needs; Start then stores the run's tasks and writes the
// dispatch of each ready one to the outbox, so the run is created, planned and
// dispatched in one commit.
package runstart

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/runplan"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/carolsimone/continuo/run-controller/service/ports"
	"github.com/carolsimone/continuo/run-controller/service/uow"
	"github.com/google/uuid"
)

// ErrSourceHasNoRelease is returned when a rerun, a rebase or a single-node
// run of a source run's snapshot names a source run that names no release, or
// one of whose tasks names no node: its tasks cannot be read in any release.
var ErrSourceHasNoRelease = errors.New("runstart: the source run names no release")

// ErrNoWarehouseFamily is returned when a run would load a seed, or run a Python
// node that replaces its table, and the planner has no warehouse family: a
// rebuild's reason, a materialized view's rebuild operation and the dependents
// check's family depend on it.
var ErrNoWarehouseFamily = errors.New("runstart: the planner has no warehouse family")

// Selection is what a new run starts with: the release it runs on, the slice
// of that release its tasks were chosen from, the plan chosen and the plan of
// each seed load the plan applied, in seed-key order.
type Selection struct {
	Stamp       run.ReleaseStamp
	Graph       topology.Graph
	Plan        runplan.Plan
	SeedReloads []runplan.SeedReload
}

// SeedLoadMacro reports whether the load of seed runs continuo's seed load
// macro, which replaces its table in one commit instead of dropping it: the
// value its seed reload plan holds, false for a seed the selection does not
// reload.
func (s Selection) SeedLoadMacro(seed topology.NodeKey) bool {
	for _, r := range s.SeedReloads {
		if r.Seed == seed {
			return r.Plan.SeedLoadMacro
		}
	}
	return false
}

// RefreshOnSchedule returns the nodes below the seeds whose loads drop their
// tables that no task of the plan rebuilds or runs, so each refreshes on its
// own schedule: one entry per node, sorted by key.
func (s Selection) RefreshOnSchedule() []seedreload.Boundary {
	planned := make(map[string]bool, len(s.Plan.Tasks))
	for _, t := range s.Plan.Tasks {
		planned[string(t.Key)] = true
	}
	var out []seedreload.Boundary
	for _, r := range s.SeedReloads {
		for _, b := range r.Plan.RefreshOnSchedule {
			if !planned[b.Key] {
				planned[b.Key] = true
				out = append(out, b)
			}
		}
	}
	slices.SortFunc(out, func(a, b seedreload.Boundary) int { return strings.Compare(a.Key, b.Key) })
	return out
}

// Planner chooses and starts runs. A selection reads the releases of the
// tenant it is given, or of the source run it derives from, and Start stores a
// run's tasks under the run's own tenant. Every task it plans gets the retry
// budget of Tasks, and each dispatch the timeout of its node, else that of
// Tasks.
//
// Every selection that loads a seed, in a run whose operation is not test,
// applies the seed reload rules of Family, the install's warehouse family, and
// Engine, its WAREHOUSE_ENGINE: a load that creates the seed's table again rebuilds
// the views below it in the same run, and a load no command can apply is
// refused. A run of a Python node that replaces its table rebuilds the views
// below it the same way. Start counts each refused task on Metrics and logs it on Logger
// once the run's transaction commits; a nil Metrics or Logger skips that part.
type Planner struct {
	Tasks   run.TaskDefaults
	Family  warehouse.Family
	Engine  string
	Metrics ports.SeedReloadMetrics
	Logger  *slog.Logger
}

// LiveStamp takes the topology lock in u's transaction and reads tenantID's
// live release, the zero stamp when none is live. A promotion moves the live
// release and the retention pruner deletes releases no committed run names,
// both under that lock, so the release a new run names cannot be pruned before
// the run commits.
func (p Planner) LiveStamp(ctx context.Context, u uow.UnitOfWork, tenantID string) (run.ReleaseStamp, error) {
	if err := u.Topology().LockTopology(ctx); err != nil {
		return run.ReleaseStamp{}, fmt.Errorf("lock the topology for the live release read: %w", err)
	}
	live, err := u.Topology().LivePointer(ctx, tenantID)
	if err != nil {
		return run.ReleaseStamp{}, fmt.Errorf("read the live release: %w", err)
	}
	return run.ReleaseStamp{ReleaseID: live.ReleaseID, PromotionSeq: live.PromotionSeq}, nil
}

// Schedule selects a cron or manual run of tenantID's scheduleName with
// operation op on the tenant's live release. The selection carries the live
// release even when the selector refuses it.
func (p Planner) Schedule(ctx context.Context, u uow.UnitOfWork, tenantID, scheduleName string, op model.Operation) (Selection, error) {
	sel, err := p.liveScheduleGraph(ctx, u, tenantID, scheduleName)
	if err != nil {
		return sel, err
	}
	sel.Plan, err = runplan.WholeSchedule{Operation: op}.Select(sel.Graph)
	if err != nil {
		return sel, err
	}
	return p.withReloads(ctx, u, tenantID, sel, seedLoads{op: op})
}

// Rerun selects a rerun of source on source's own release, of source's
// tenant.
func (p Planner) Rerun(ctx context.Context, u uow.UnitOfWork, source *run.Run) (Selection, error) {
	src, keys, err := p.source(ctx, u, source)
	if err != nil {
		return Selection{}, err
	}
	g, err := u.Topology().Graph(ctx, source.TenantID(), source.ReleaseID(), keys)
	if err != nil {
		return Selection{}, fmt.Errorf("read the nodes of run %s in release %s: %w", source.RunID(), source.ReleaseID(), err)
	}
	plan, err := runplan.Rerun{Source: src}.Select(g)
	sel := Selection{Stamp: source.Release(), Graph: g, Plan: plan}
	if err != nil {
		return sel, err
	}
	return p.withReloads(ctx, u, source.TenantID(), sel, seedLoads{op: source.Operation()})
}

// SingleNode selects a run of tenantID's node target names, with operation
// op: on source's release when source is not nil, else on the tenant's live
// release. A source is a run of tenantID. A full refresh of a seed is an
// operator's request for it, and so is a rerun or a rebase of one; acknowledged
// are the objects reading the seed that an operator named, which its dependents check
// lets the load drop. Naming any for a run that is not a full refresh of a dbt
// seed is runplan.ErrAcknowledgementNotAllowed. An operator's full refresh of
// a seed whose +full_refresh: false keeps its table overrides that setting for
// the run. A load of changed columns of such a seed is not an operator's full
// refresh, so no command can apply it: the request is
// runplan.ErrSeedFullRefreshDisabled and plans no run.
func (p Planner) SingleNode(ctx context.Context, u uow.UnitOfWork, tenantID string, target run.NodeID, op model.Operation, source *run.Run, acknowledged []string) (Selection, error) {
	var stamp run.ReleaseStamp
	if source != nil {
		if source.ReleaseID() == "" {
			return Selection{}, fmt.Errorf("%w: run %s", ErrSourceHasNoRelease, source.RunID())
		}
		stamp = source.Release()
	} else {
		live, err := p.LiveStamp(ctx, u, tenantID)
		if err != nil {
			return Selection{}, err
		}
		stamp = live
	}
	key := topology.KeyOf(target.SchemaName, target.TableName)
	selector := runplan.SingleNode{Key: key, ProjectName: target.ProjectName, Operation: op}
	if stamp.ReleaseID == "" {
		return Selection{Stamp: stamp}, fmt.Errorf("%w: no release is live", runplan.ErrTargetNotFound)
	}
	g, err := u.Topology().Graph(ctx, tenantID, stamp.ReleaseID, []topology.NodeKey{key})
	if err != nil {
		return Selection{}, fmt.Errorf("read node %s in release %s: %w", key, stamp.ReleaseID, err)
	}
	if n, ok := g.Node(key); ok && len(acknowledged) > 0 && (op != model.OperationFullRefresh || n.NodeType != string(model.NodeTypeDbtSeed)) {
		return Selection{Stamp: stamp, Graph: g}, runplan.ErrAcknowledgementNotAllowed
	}
	plan, err := selector.Select(g)
	sel := Selection{Stamp: stamp, Graph: g, Plan: plan}
	if err != nil {
		return sel, err
	}
	sel, err = p.withReloads(ctx, u, tenantID, sel, seedLoads{op: op, acknowledged: acknowledged, nameRefreshOnSchedule: true})
	if err != nil {
		return sel, err
	}
	if plannedTask(sel.Plan, key).Refusal == model.FailureReasonSeedFullRefreshDisabled {
		return sel, fmt.Errorf("%w: %s", runplan.ErrSeedFullRefreshDisabled, key)
	}
	return sel, nil
}

// plannedTask returns the task of p at key, the zero task when p has none.
func plannedTask(p runplan.Plan, key topology.NodeKey) runplan.PlannedTask {
	for _, t := range p.Tasks {
		if t.Key == key {
			return t
		}
	}
	return runplan.PlannedTask{}
}

// Seeds selects a promote-seed run of keys on live, tenantID's live release,
// which the caller read under the topology lock it holds.
func (p Planner) Seeds(ctx context.Context, u uow.UnitOfWork, tenantID string, live topology.Pointer, keys []topology.NodeKey) (Selection, error) {
	stamp := run.ReleaseStamp{ReleaseID: live.ReleaseID, PromotionSeq: live.PromotionSeq}
	g, err := u.Topology().Graph(ctx, tenantID, live.ReleaseID, keys)
	if err != nil {
		return Selection{}, fmt.Errorf("read %d seeds in release %s: %w", len(keys), live.ReleaseID, err)
	}
	plan, err := runplan.Seeds{Keys: keys}.Select(g)
	sel := Selection{Stamp: stamp, Graph: g, Plan: plan}
	if err != nil {
		return sel, err
	}
	return p.withReloads(ctx, u, tenantID, sel, seedLoads{op: model.OperationRun})
}

// Start stores sel's tasks on r, under r's tenant, in the run u's transaction
// has already saved, saves r again and appends r's events to the outbox under
// msgProcID. Each task the plan refused is counted and logged once u's
// transaction commits.
func (p Planner) Start(ctx context.Context, u uow.UnitOfWork, r *run.Run, sel Selection, msgProcID uuid.UUID) error {
	events, err := r.Start(ctx, u.TaskCollection(r.TenantID()), sel.Plan, sel.Graph, p.Tasks, u.Clock().Now())
	if err != nil {
		return fmt.Errorf("start run %s: %w", r.RunID(), err)
	}
	if err := u.Run().SaveRun(ctx, r); err != nil {
		return fmt.Errorf("save started run %s: %w", r.RunID(), err)
	}
	if err := u.Outbox().Append(ctx, events, msgProcID); err != nil {
		return fmt.Errorf("append the events of run %s: %w", r.RunID(), err)
	}
	for _, e := range events {
		if refused, ok := e.(run.TaskRefused); ok {
			u.AfterCommit(func() { p.reportRefusal(r.ReleaseID(), refused) })
		}
	}
	return nil
}

// reportRefusal counts e, a task the plan refused, as a seed load that ended
// refused, with the reason that stopped it, and logs it at WARN.
func (p Planner) reportRefusal(releaseID string, e run.TaskRefused) {
	if p.Metrics != nil {
		action := "load"
		if e.Operation == model.OperationFullRefresh {
			action = "full_refresh"
		}
		p.Metrics.SeedReloadEnded(action, "refused")
		p.Metrics.SeedReloadStopped(string(e.Reason))
	}
	if p.Logger != nil {
		p.Logger.Warn("seed load refused: the task never starts",
			"tenant_id", e.TenantID, "release_id", releaseID, "run_id", e.ID, "node_key", e.Key, "reason", e.Reason)
	}
}

// triggerOf returns what asks a run of operation op to load its seeds: an
// operator's request for a full refresh when op is full_refresh, which only a
// single-node run, or a rerun or rebase of one, applies; else a load.
func triggerOf(op model.Operation) seedreload.Trigger {
	if op == model.OperationFullRefresh {
		return seedreload.TriggerFullRefresh
	}
	return seedreload.TriggerLoad
}

// seedLoads is how a run of operation op loads its seeds. acknowledged are the
// objects an operator lets a seed's full refresh drop. With
// nameRefreshOnSchedule the release is also read one node below the views of
// the seeds, so each load plan names the nodes that refresh on their own
// schedule; only a single-node run, which PreviewSingleNodeRun shows, reads
// them.
type seedLoads struct {
	op                    model.Operation
	acknowledged          []string
	nameRefreshOnSchedule bool
}

// withReloads adds to sel, a selection of a run of tenantID, what follows from
// the tables its tasks create again, and returns it. A seed task to run is
// planned by the seed reload rules, as loads says; the trigger of the loads is
// triggerOf(loads.op). A Python node to run that replaces its table keeps its
// task, and the views below it are rebuilt after it. A test run writes no
// table, and a selection with neither is returned as it is.
//
// The selection's graph then also holds the views below those nodes, so a node
// of the selection that reads a rebuilt view waits for the rebuild, and every
// rebuild is a task of the plan with its edges.
func (p Planner) withReloads(ctx context.Context, u uow.UnitOfWork, tenantID string, sel Selection, loads seedLoads) (Selection, error) {
	if loads.op == model.OperationTest {
		return sel, nil
	}
	seeds, replacing := writersToPlan(sel)
	if len(seeds) == 0 && len(replacing) == 0 {
		return sel, nil
	}
	if !p.Family.IsValid() {
		return sel, ErrNoWarehouseFamily
	}
	release := sel.Stamp.ReleaseID
	closure, err := u.Topology().ViewClosure(ctx, tenantID, release, append(slices.Clone(seeds), replacing...))
	if err != nil {
		return sel, fmt.Errorf("read the views below %d seeds and %d Python nodes in release %s: %w", len(seeds), len(replacing), release, err)
	}
	g, err := withViews(ctx, u, tenantID, release, sel.Graph, closure)
	if err != nil {
		return sel, err
	}
	var reloads []runplan.SeedReload
	if len(seeds) > 0 {
		if reloads, err = p.seedReloads(ctx, u, tenantID, release, g, closure, seeds, loads); err != nil {
			return sel, err
		}
	}
	replaced := make([]runplan.ReplacedTable, 0, len(replacing))
	for _, k := range replacing {
		n, ok := g.Node(k)
		if !ok {
			return sel, fmt.Errorf("the Python node %s is not in release %s", k, release)
		}
		replaced = append(replaced, runplan.ReplacedTable{Node: k,
			Rebuilds: seedreload.RebuildsBelow(runplan.SeedNode(n), p.Family, p.Engine, runplan.SeedReloadGraph(g))})
	}
	sel.Plan = runplan.ApplyReloads(sel.Plan, g, loads.op, reloads, replaced)
	sel.Graph = g
	sel.SeedReloads = reloads
	return sel, nil
}

// writersToPlan returns the nodes of the tasks sel runs, not inherits, that can
// break the views below them: the seeds, and the Python nodes that replace their
// table.
func writersToPlan(sel Selection) (seeds, replacing []topology.NodeKey) {
	for _, t := range sel.Plan.Tasks {
		n, ok := sel.Graph.Node(t.Key)
		if !ok || t.Inherited {
			continue
		}
		switch {
		case n.NodeType == string(model.NodeTypeDbtSeed):
			seeds = append(seeds, t.Key)
		case n.ReplacesTable():
			replacing = append(replacing, t.Key)
		}
	}
	return seeds, replacing
}

// withViews returns g, the graph of a selection on release, with the nodes of
// closure and every edge between them all: g itself when it holds them already,
// else the release read again over both.
func withViews(ctx context.Context, u uow.UnitOfWork, tenantID, release string, g, closure topology.Graph) (topology.Graph, error) {
	held := true
	for _, k := range closure.Keys() {
		if _, ok := g.Node(k); !ok {
			held = false
			break
		}
	}
	if held {
		return g, nil
	}
	full, err := u.Topology().Graph(ctx, tenantID, release, append(g.Keys(), closure.Keys()...))
	if err != nil {
		return topology.Graph{}, fmt.Errorf("read the selection and the views below it in release %s: %w", release, err)
	}
	return full, nil
}

// seedReloads plans the load of each of seeds, in the order given: from the
// column fingerprint its table last loaded, the one release carries and whether
// that release skipped validation. g holds the run's nodes and the views below
// them, and closure the views among them.
func (p Planner) seedReloads(ctx context.Context, u uow.UnitOfWork, tenantID, release string, g, closure topology.Graph,
	seeds []topology.NodeKey, loads seedLoads) ([]runplan.SeedReload, error) {
	recorded, err := u.Materializations().LoadedSeedColumns(ctx, tenantID, seeds)
	if err != nil {
		return nil, fmt.Errorf("read the loaded columns of %d seeds: %w", len(seeds), err)
	}
	bootstrap, err := u.Topology().IsBootstrapRelease(ctx, tenantID, release)
	if err != nil {
		return nil, fmt.Errorf("read whether release %s skipped validation: %w", release, err)
	}
	planned, err := seedPlanGraph(ctx, u, tenantID, release, g, closure, loads.nameRefreshOnSchedule)
	if err != nil {
		return nil, err
	}
	reloads := make([]runplan.SeedReload, 0, len(seeds))
	for _, k := range seeds {
		n, ok := g.Node(k)
		if !ok {
			return nil, fmt.Errorf("seed %s is not in release %s", k, release)
		}
		plan := seedreload.PlanSeed(seedreload.Request{
			Seed:        runplan.SeedNode(n),
			Family:      p.Family,
			Engine:      p.Engine,
			Change:      seedreload.ChangeOf(recorded[k], n.SeedColumnsHash),
			Trigger:     triggerOf(loads.op),
			Unvalidated: bootstrap,
		}, runplan.SeedReloadGraph(planned))
		reloads = append(reloads, runplan.SeedReload{Seed: k, Plan: plan, DependentsCheck: plan.DependentsCheck(loads.acknowledged)})
	}
	return reloads, nil
}

// seedPlanGraph returns the graph the seed reload plans read: g, the run's
// graph, or, with below, g together with the nodes right below the closure's,
// where the walk below a seed stops, so each plan names them.
func seedPlanGraph(ctx context.Context, u uow.UnitOfWork, tenantID, release string, g, closure topology.Graph, below bool) (topology.Graph, error) {
	if !below {
		return g, nil
	}
	stops, err := u.Topology().NodesBelow(ctx, tenantID, release, closure.Keys())
	if err != nil {
		return topology.Graph{}, fmt.Errorf("read the nodes below the views of the seeds in release %s: %w", release, err)
	}
	full, err := u.Topology().Graph(ctx, tenantID, release, append(g.Keys(), stops...))
	if err != nil {
		return topology.Graph{}, fmt.Errorf("read the nodes below the views of the seeds in release %s: %w", release, err)
	}
	return full, nil
}

// liveScheduleGraph reads the graph of tenantID's scheduleName on the
// tenant's live release. Without a live release the selection is empty.
func (p Planner) liveScheduleGraph(ctx context.Context, u uow.UnitOfWork, tenantID, scheduleName string) (Selection, error) {
	stamp, err := p.LiveStamp(ctx, u, tenantID)
	if err != nil {
		return Selection{}, err
	}
	return p.scheduleGraph(ctx, u, tenantID, stamp, scheduleName)
}

// scheduleGraph reads the graph of tenantID's scheduleName on the live
// release stamp names, which the caller read under the topology lock it
// holds. Without a live release the selection is empty.
func (p Planner) scheduleGraph(ctx context.Context, u uow.UnitOfWork, tenantID string, stamp run.ReleaseStamp, scheduleName string) (Selection, error) {
	sel := Selection{Stamp: stamp}
	if stamp.ReleaseID == "" {
		return sel, fmt.Errorf("%w: no release is live", runplan.ErrEmptySelection)
	}
	g, err := u.Topology().ScheduleGraph(ctx, tenantID, stamp.ReleaseID, scheduleName)
	if err != nil {
		return sel, fmt.Errorf("read the graph of schedule %s in release %s: %w", scheduleName, stamp.ReleaseID, err)
	}
	sel.Graph = g
	return sel, nil
}

// source reads source as the runplan source of a derived run, with the keys of
// its tasks, each with its operation, plan reason and the node it rebuilt after.
// Every task is marked built on source's release; a rebase replaces that, for an
// inherited task, with the release of the run that ran the node.
func (p Planner) source(ctx context.Context, u uow.UnitOfWork, source *run.Run) (runplan.Source, []topology.NodeKey, error) {
	if source.ReleaseID() == "" {
		return runplan.Source{}, nil, fmt.Errorf("%w: run %s", ErrSourceHasNoRelease, source.RunID())
	}
	tasks, err := u.TaskCollection(source.TenantID()).ListRunTasks(ctx, source.RunID())
	if err != nil {
		return runplan.Source{}, nil, fmt.Errorf("read the tasks of run %s: %w", source.RunID(), err)
	}
	src := runplan.Source{Operation: source.Operation(), Tasks: make([]runplan.SourceTask, 0, len(tasks))}
	keys := make([]topology.NodeKey, 0, len(tasks))
	for _, t := range tasks {
		if t.NodeKey == "" {
			return runplan.Source{}, nil, fmt.Errorf("%w: task %s of run %s names no node", ErrSourceHasNoRelease, t.TaskID, source.RunID())
		}
		st := runplan.SourceTask{
			Key: t.NodeKey, TaskID: t.TaskID, Succeeded: t.Status == run.TaskStatusSucceeded, BuiltOn: source.ReleaseID(),
			Operation: t.Operation, Reason: t.PlanReason, RebuildOf: t.RebuildOf,
		}
		if t.InheritedFromTaskID != nil {
			st.InheritedFrom = *t.InheritedFromTaskID
		}
		src.Tasks = append(src.Tasks, st)
		keys = append(keys, t.NodeKey)
	}
	return src, keys, nil
}
