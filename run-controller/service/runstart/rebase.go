package runstart

import (
	"context"
	"errors"
	"fmt"

	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/runplan"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/carolsimone/continuo/run-controller/service/uow"
	"github.com/google/uuid"
)

// ErrLiveReleaseMoved is returned when a rebase names the live release its
// caller previewed and another release is live: the selection the caller
// confirmed is not the one the rebase would make.
var ErrLiveReleaseMoved = errors.New("the live release changed; preview again")

// RebaseOptions are a rebase's choices. IncludeChangedUpstream also executes
// the changed nodes upstream of what the rebase executes. A non-empty
// ExpectedReleaseID must name the live release.
type RebaseOptions struct {
	IncludeChangedUpstream bool
	ExpectedReleaseID      string
}

// Rebase selects a rebase of source onto the live release, over the graph of
// source's schedule there, and returns the selection with its preview. Each
// of source's tasks is compared with its node on the release its result was
// built on: source's own release for a task source ran itself, the release of
// the run that ran the node for an inherited one. The live release is read
// first, under the topology lock, and a live release other than
// opts.ExpectedReleaseID is ErrLiveReleaseMoved before anything else is read.
// The selection carries the live release even when it is refused. Every
// release it reads is source's tenant's. Each rebuild source did not finish is
// executed again, with the node it rebuilds for, though they are in no
// schedule (withOwedRebuilds). The seed reload rules apply to the seeds it
// loads, and the views below the tables it replaces are rebuilt; the preview's
// plan is the selection's, and counts each task these add under Downstream.
func (p Planner) Rebase(ctx context.Context, u uow.UnitOfWork, source *run.Run, opts RebaseOptions) (Selection, runplan.Preview, error) {
	tenantID := source.TenantID()
	stamp, err := p.LiveStamp(ctx, u, tenantID)
	if err != nil {
		return Selection{}, runplan.Preview{}, err
	}
	if opts.ExpectedReleaseID != "" && opts.ExpectedReleaseID != stamp.ReleaseID {
		return Selection{Stamp: stamp}, runplan.Preview{}, ErrLiveReleaseMoved
	}
	src, keys, err := p.source(ctx, u, source)
	if err != nil {
		return Selection{Stamp: stamp}, runplan.Preview{}, err
	}
	if err := builtOnRootReleases(ctx, u.TaskCollection(tenantID), src); err != nil {
		return Selection{Stamp: stamp}, runplan.Preview{}, fmt.Errorf("read the releases that built the results run %s inherited: %w", source.RunID(), err)
	}
	sourceGraphs, err := p.sourceGraphs(ctx, u, tenantID, src, keys)
	if err != nil {
		return Selection{Stamp: stamp}, runplan.Preview{}, fmt.Errorf("read the nodes of run %s: %w", source.RunID(), err)
	}
	sel, err := p.scheduleGraph(ctx, u, tenantID, stamp, source.ScheduleName())
	if err != nil {
		return sel, runplan.Preview{}, err
	}
	if sel.Graph, err = withOwedRebuilds(ctx, u, tenantID, stamp.ReleaseID, sel.Graph, src); err != nil {
		return sel, runplan.Preview{}, fmt.Errorf("read the rebuilds run %s owes: %w", source.RunID(), err)
	}
	upstreams, err := liveUpstreams(ctx, u, tenantID, stamp.ReleaseID, source.ScheduleName(), sel.Graph, src, sourceGraphs)
	if err != nil {
		return sel, runplan.Preview{}, fmt.Errorf("read the nodes run %s held beyond its schedule: %w", source.RunID(), err)
	}
	pv, err := runplan.Rebase{
		Source: src, SourceGraphs: sourceGraphs, LiveUpstreams: upstreams, IncludeChangedUpstream: opts.IncludeChangedUpstream,
	}.Preview(sel.Graph)
	sel.Plan = pv.Plan
	if err != nil {
		return sel, pv, err
	}
	sel, err = p.withReloads(ctx, u, tenantID, sel, seedLoads{op: source.Operation()})
	if err != nil {
		return sel, pv, err
	}
	return sel, pv.Replan(sel.Plan), nil
}

// withOwedRebuilds returns g, the source schedule's graph on release, read
// again with every rebuild of src that did not succeed and the seed or the
// Python node it rebuilt for, when src ran that node. Such a view is often in
// no schedule, and the node's task already dropped it, so the rebase executes it
// again. g is returned as it is when it already holds them all.
func withOwedRebuilds(ctx context.Context, u uow.UnitOfWork, tenantID, release string, g topology.Graph, src runplan.Source) (topology.Graph, error) {
	ran := make(map[topology.NodeKey]bool, len(src.Tasks))
	for _, t := range src.Tasks {
		ran[t.Key] = true
	}
	var owed []topology.NodeKey
	for _, t := range src.Tasks {
		if t.RebuildOf == "" || t.Succeeded {
			continue
		}
		owed = append(owed, t.Key)
		if ran[t.RebuildOf] {
			owed = append(owed, t.RebuildOf)
		}
	}
	missing := false
	for _, k := range owed {
		if _, ok := g.Node(k); !ok {
			missing = true
		}
	}
	if !missing {
		return g, nil
	}
	return u.Topology().Graph(ctx, tenantID, release, append(g.Keys(), owed...))
}

// liveUpstreams returns the graph the rebase reads a node's upstream nodes on
// release from: release restricted to the nodes of g, the rebase's graph, and to
// every task of src whose node was not of schedule on the release the task was
// built on. Those are the views src's run rebuilt beyond its schedule and the
// seeds and Python nodes it ran for them, so a node that reads such a view does
// not count as changed for it. built holds the releases src's tasks were built
// on. g is returned as it is when it already holds them all.
func liveUpstreams(ctx context.Context, u uow.UnitOfWork, tenantID, release, schedule string, g topology.Graph,
	src runplan.Source, built map[string]topology.Graph) (topology.Graph, error) {
	var beyond []topology.NodeKey
	for _, t := range src.Tasks {
		if n, ok := built[t.BuiltOn].Node(t.Key); !ok || n.ScheduleName == schedule {
			continue
		}
		if _, ok := g.Node(t.Key); !ok {
			beyond = append(beyond, t.Key)
		}
	}
	if len(beyond) == 0 {
		return g, nil
	}
	return u.Topology().Graph(ctx, tenantID, release, append(g.Keys(), beyond...))
}

// builtOnRootReleases sets the BuiltOn of each inherited task of src to the
// release of the run its InheritedFrom task belongs to, read through tasks. A
// task whose InheritedFrom task is gone, or whose run names no release, keeps
// the source run's release: nothing records the release that built it, and
// the source run's is the nearest one that held its result.
func builtOnRootReleases(ctx context.Context, tasks run.TaskCollection, src runplan.Source) error {
	var roots []uuid.UUID
	for _, t := range src.Tasks {
		if t.InheritedFrom != uuid.Nil {
			roots = append(roots, t.InheritedFrom)
		}
	}
	if len(roots) == 0 {
		return nil
	}
	releases, err := tasks.RunReleasesOf(ctx, roots)
	if err != nil {
		return err
	}
	for i, t := range src.Tasks {
		if t.InheritedFrom == uuid.Nil {
			continue
		}
		if r, ok := releases[t.InheritedFrom]; ok {
			src.Tasks[i].BuiltOn = r
		}
	}
	return nil
}

// sourceGraphs reads each of tenantID's releases a task of src was built on,
// restricted to keys, once.
func (p Planner) sourceGraphs(ctx context.Context, u uow.UnitOfWork, tenantID string, src runplan.Source, keys []topology.NodeKey) (map[string]topology.Graph, error) {
	graphs := make(map[string]topology.Graph)
	for _, t := range src.Tasks {
		if _, ok := graphs[t.BuiltOn]; ok {
			continue
		}
		g, err := u.Topology().Graph(ctx, tenantID, t.BuiltOn, keys)
		if err != nil {
			return nil, fmt.Errorf("in release %s: %w", t.BuiltOn, err)
		}
		graphs[t.BuiltOn] = g
	}
	return graphs, nil
}
