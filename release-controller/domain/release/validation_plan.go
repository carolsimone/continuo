package release

import "sort"

// ValidationPlan is the set of nodes a release check builds in its candidate
// schema, and how it builds each one.
//
// NodeIDs lists every node the check builds, sorted by id. Rebuilt holds the
// ones built from their own code; every other node of NodeIDs is built empty
// from its production shape (build_from_prod). Missing holds the nodes of
// Rebuilt built from their code only because production has no table for
// them: they are upstreams of the check, not nodes the release changed or a
// node below them.
type ValidationPlan struct {
	NodeIDs []string
	Rebuilt map[string]bool
	Missing map[string]bool
}

// PlanValidation plans a release check's candidate build:
//
//   - Rebuilt: the nodes of scope and every node below them, and each of
//     contextRebuilds that a rebuilt node reads directly, repeated upward.
//   - Built from its production shape: each direct upstream of a rebuilt node
//     that is not rebuilt itself and that production holds. Such a build reads
//     only the production table, so nothing above it is built.
//   - Rebuilt because production lacks it: each direct upstream of a rebuilt
//     node that missing names (the tables the table check found production
//     has no table for) is rebuilt from its code too, and its own direct
//     upstreams follow the same rule.
//
// An unknown-external node is never built: the nodes that read it read it
// where it is. An upstream the topology lacks is left out too
// (UnbuildableCrossProjectUpstreams names it). A node of missing that no
// rebuilt node reads is not built.
func PlanValidation(topo Topology, scope, contextRebuilds, missing []string) ValidationPlan {
	byID := topo.ByID()
	buildable := func(id string) bool {
		n, ok := byID[id]
		return ok && !n.IsExternal()
	}
	rebuilt := make(map[string]bool)
	for _, id := range DescendantsClosure(topo, scope) {
		rebuilt[id] = true
	}

	// A context rebuild a rebuilt node reads is rebuilt too, and so on upward.
	isContext := make(map[string]bool, len(contextRebuilds))
	for _, id := range contextRebuilds {
		isContext[id] = true
	}
	queue := sortedKeys(rebuilt)
	for len(queue) > 0 {
		id := queue[len(queue)-1]
		queue = queue[:len(queue)-1]
		for _, up := range byID[id].UpstreamUniqueIDs {
			if isContext[up] && !rebuilt[up] && buildable(up) {
				rebuilt[up] = true
				queue = append(queue, up)
			}
		}
	}

	// Each table a rebuilt node reads is in the plan; one production lacks is
	// rebuilt, and the tables it reads join the plan by the same rule.
	isMissing := make(map[string]bool, len(missing))
	for _, id := range missing {
		isMissing[id] = true
	}
	lacked := make(map[string]bool)
	inPlan := make(map[string]bool, len(rebuilt))
	queue = sortedKeys(rebuilt)
	for len(queue) > 0 {
		id := queue[len(queue)-1]
		queue = queue[:len(queue)-1]
		inPlan[id] = true
		for _, up := range byID[id].UpstreamUniqueIDs {
			if !buildable(up) {
				continue
			}
			inPlan[up] = true
			if isMissing[up] && !rebuilt[up] {
				rebuilt[up] = true
				lacked[up] = true
				queue = append(queue, up)
			}
		}
	}
	return ValidationPlan{NodeIDs: sortedKeys(inPlan), Rebuilt: rebuilt, Missing: lacked}
}

// WaitsFor returns the nodes of inSet that nodeID's Job waits for before it
// runs, sorted: a rebuilt node's upstreams in the leg, whose candidate tables
// its code reads; nothing for a node built from its production shape, which
// reads only its production table. inSet is the leg's node set: the plan's
// nodes, less any seed the seed-build leg already built.
func (p ValidationPlan) WaitsFor(topo Topology, nodeID string, inSet map[string]bool) []string {
	if !p.Rebuilt[nodeID] {
		return nil
	}
	return InSetUpstreams(topo, nodeID, inSet)
}

// CandidateTables returns the upstream tables nodeID's validation Job reads
// from the candidate schema (NodesByID.CandidateTables) for a rebuilt node,
// and none for a node built from its production shape, whose upstreams the
// check does not build.
func (p ValidationPlan) CandidateTables(byID NodesByID, nodeID string) [][2]string {
	if !p.Rebuilt[nodeID] {
		return [][2]string{}
	}
	return byID.CandidateTables(nodeID)
}

// RebuiltNodeIDs returns the plan's nodes built from their own code, sorted.
func (p ValidationPlan) RebuiltNodeIDs() []string {
	return sortedKeys(p.Rebuilt)
}

func sortedKeys(set map[string]bool) []string {
	ids := make([]string, 0, len(set))
	for id := range set {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}
