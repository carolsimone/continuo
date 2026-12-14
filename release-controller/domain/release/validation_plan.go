package release

import "sort"

// ValidationPlan is the set of nodes a release check builds in its candidate
// schema, and how it builds each one.
//
// NodeIDs lists every node the check builds, sorted by id. Rebuilt holds the
// ones built from their own candidate code; every other node of NodeIDs is
// copied from production (built empty from its production table).
type ValidationPlan struct {
	NodeIDs []string
	Rebuilt map[string]bool
}

// PlanValidation plans a release check's candidate build:
//
//   - Rebuilt: the nodes of scope and every node below them.
//   - Copied: each direct upstream of a rebuilt node that is not rebuilt
//     itself. A copy reads nothing of the check, so nothing above it is built.
//
// An unknown-external node is never built: the nodes that read it read it
// where it is. An upstream the topology lacks is left out too
// (UnbuildableCrossProjectUpstreams names it).
func PlanValidation(topo Topology, scope, contextRebuilds []string) ValidationPlan {
	byID := topo.ByID()
	rebuilt := make(map[string]bool)
	for _, id := range DescendantsClosure(topo, scope) {
		rebuilt[id] = true
	}

	// A context rebuild a rebuilt node reads is rebuilt too, and so on upward.
	isContext := make(map[string]bool, len(contextRebuilds))
	for _, id := range contextRebuilds {
		isContext[id] = true
	}
	queue := make([]string, 0, len(rebuilt))
	for id := range rebuilt {
		queue = append(queue, id)
	}
	for len(queue) > 0 {
		id := queue[len(queue)-1]
		queue = queue[:len(queue)-1]
		for _, up := range byID[id].UpstreamUniqueIDs {
			if n, ok := byID[up]; ok && isContext[up] && !rebuilt[up] && !n.IsExternal() {
				rebuilt[up] = true
				queue = append(queue, up)
			}
		}
	}

	inPlan := make(map[string]bool, len(rebuilt))
	for id := range rebuilt {
		inPlan[id] = true
		for _, up := range byID[id].UpstreamUniqueIDs {
			if n, ok := byID[up]; ok && !n.IsExternal() {
				inPlan[up] = true
			}
		}
	}
	ids := make([]string, 0, len(inPlan))
	for id := range inPlan {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ValidationPlan{NodeIDs: ids, Rebuilt: rebuilt}
}

// WaitsFor returns the nodes of inSet that nodeID's Job waits for before it
// runs, sorted: a rebuilt node's upstreams in the leg, whose candidate tables
// its code reads; nothing for a copied node, which reads only its production
// table. inSet is the leg's node set: the plan's nodes, less any seed the
// seed-build leg already built.
func (p ValidationPlan) WaitsFor(topo Topology, nodeID string, inSet map[string]bool) []string {
	if !p.Rebuilt[nodeID] {
		return nil
	}
	return InSetUpstreams(topo, nodeID, inSet)
}

// RebuiltNodeIDs returns the plan's nodes built from their own code, sorted.
func (p ValidationPlan) RebuiltNodeIDs() []string {
	ids := make([]string, 0, len(p.Rebuilt))
	for id := range p.Rebuilt {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}
