package runplan

import (
	"cmp"
	"slices"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/google/uuid"
)

// SeedReload is the plan of one seed's load in a run: the seed, what the load
// and the rebuilds of the views it drops are, and the dependents check its task runs.
type SeedReload struct {
	Seed            topology.NodeKey
	Plan            seedreload.Plan
	DependentsCheck *seedreload.DependentsCheck
}

// ReplacedTable is a table a task of a run creates again: the node that writes
// it, a seed or a Python node, with the rebuilds of the views below it.
type ReplacedTable struct {
	Node     topology.NodeKey
	Rebuilds []seedreload.Rebuild
}

// ApplyReloads returns p with the plan of each seed's load and the rebuilds
// after each table of replaced, those of the run's Python nodes, merged in. g holds every node of p and every
// rebuild. A seed's task takes the load's reason, dependents check, refusal and
// whether it overrides the seed's full refresh setting, and its operation when
// that differs from runOperation; the task of a replaced table stays as it is.
// Each rebuild becomes a pending task, an inherited one pending again, with its
// operation under the same rule. The seeds and the replaced tables apply in key
// order together, and the first that names a rebuild sets its reason and the
// node it rebuilds for, so a view below two of them is one task that waits for
// both. A seed or a replaced table that is not a task of p changes nothing.
//
// Ready is every pending task that no pending upstream in g holds back,
// except a refused task and every task below one.
func ApplyReloads(p Plan, g topology.Graph, runOperation model.Operation, reloads []SeedReload, replaced []ReplacedTable) Plan {
	byKey := make(map[topology.NodeKey]PlannedTask, len(p.Tasks))
	for _, t := range p.Tasks {
		byKey[t.Key] = t
	}
	above := slices.Clone(replaced)
	for _, r := range reloads {
		task, ok := byKey[r.Seed]
		if !ok {
			continue
		}
		task.Operation = ownOperation(r.Plan.Load.Operation, runOperation)
		task.Reason = r.Plan.Load.Reason
		task.DependentsCheck = r.DependentsCheck
		task.Refusal = r.Plan.Load.Refusal
		task.OverridesFullRefreshSetting = r.Plan.Load.OverridesFullRefreshSetting
		byKey[r.Seed] = task
		above = append(above, ReplacedTable{Node: r.Seed, Rebuilds: r.Plan.Rebuilds})
	}
	slices.SortStableFunc(above, func(a, b ReplacedTable) int { return cmp.Compare(a.Node, b.Node) })
	for _, r := range above {
		if _, ok := byKey[r.Node]; !ok {
			continue
		}
		for _, rb := range r.Rebuilds {
			key := topology.NodeKey(rb.Key)
			task := byKey[key]
			task.Key = key
			task.Inherited = false
			task.InheritedFrom = uuid.Nil
			if task.RebuildOf == "" {
				task.Operation = ownOperation(rb.Operation, runOperation)
				task.Reason = rb.Reason
				task.RebuildOf = r.Node
			}
			byKey[key] = task
		}
	}

	tasks := make([]PlannedTask, 0, len(byKey))
	pending := make(map[topology.NodeKey]bool, len(byKey))
	var refused []topology.NodeKey
	for k, t := range byKey {
		tasks = append(tasks, t)
		if !t.Inherited {
			pending[k] = true
		}
		if t.Refusal != "" {
			refused = append(refused, k)
		}
	}
	slices.SortFunc(tasks, func(a, b PlannedTask) int { return cmp.Compare(a.Key, b.Key) })
	blocked := make(map[topology.NodeKey]bool, len(refused))
	for _, k := range refused {
		blocked[k] = true
	}
	for _, k := range g.Descendants(refused) {
		blocked[k] = true
	}
	ready := make([]topology.NodeKey, 0)
	for _, t := range tasks {
		if !blocked[t.Key] && isReady(g, t.Key, pending) {
			ready = append(ready, t.Key)
		}
	}
	return Plan{Tasks: tasks, Ready: ready}
}

// ownOperation returns a pointer to op when a task must carry it, that is when
// the run's operation does not already apply it. model.OperationRun is the
// empty operation, so an empty op is the run's when the run's is run; a build
// run builds a node, which runs it, so it covers run too.
func ownOperation(op, runOperation model.Operation) *model.Operation {
	if op == runOperation || (runOperation == model.OperationBuild && op == model.OperationRun) {
		return nil
	}
	return &op
}

// SeedReloadGraph returns g as the graph the seed reload planner reads.
func SeedReloadGraph(g topology.Graph) seedreload.Graph { return seedGraph{g} }

// SeedNode returns n as the node the seed reload planner reads.
func SeedNode(n topology.Node) seedreload.Node {
	return seedreload.Node{
		Key:          string(n.Key),
		NodeType:     n.NodeType,
		Materialized: n.Materialized,
		FullRefresh:  n.FullRefresh,
		Schedule:     n.ScheduleName,
		Relation:     n.Relation(),
	}
}

type seedGraph struct{ g topology.Graph }

func (s seedGraph) Node(key string) (seedreload.Node, bool) {
	n, ok := s.g.Node(topology.NodeKey(key))
	if !ok {
		return seedreload.Node{}, false
	}
	return SeedNode(n), true
}

func (s seedGraph) Upstreams(key string) []string {
	return keyStrings(s.g.Upstreams(topology.NodeKey(key)))
}

func (s seedGraph) Downstreams(key string) []string {
	return keyStrings(s.g.Downstreams(topology.NodeKey(key)))
}

func keyStrings(keys []topology.NodeKey) []string {
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, string(k))
	}
	return out
}
