package release

import "sort"

// ProjectTables is one project's part of a table check: the nodes whose
// production tables the project's own login is asked about, sorted by id.
type ProjectTables struct {
	Project string
	Nodes   []Node
}

// TablesToCheck returns the tables a release check asks production about
// before it fixes its plan, grouped by the project that owns them and sorted
// by project: every buildable node above the rebuilt nodes of plan (the plan
// planned with nothing missing) that the plan does not rebuild. A table the
// check may build from its production shape is one of them, and so is every
// table above it, which the check builds only when production lacks each
// table between it and a rebuilt node; asking about the whole chain at once
// settles the plan in one table check. An unknown-external node is never one
// of them, and a check that builds nothing from its production shape asks
// about nothing.
func TablesToCheck(topo Topology, plan ValidationPlan) []ProjectTables {
	byID := topo.ByID()
	asked := make(map[string]bool)
	queue := plan.RebuiltNodeIDs()
	for len(queue) > 0 {
		id := queue[len(queue)-1]
		queue = queue[:len(queue)-1]
		for _, up := range byID[id].UpstreamUniqueIDs {
			n, ok := byID[up]
			if !ok || n.IsExternal() || plan.Rebuilt[up] || asked[up] {
				continue
			}
			asked[up] = true
			queue = append(queue, up)
		}
	}
	if len(asked) == 0 {
		return nil
	}

	byProject := make(map[string][]Node)
	for _, id := range sortedKeys(asked) {
		n := byID[id]
		byProject[n.ProjectName] = append(byProject[n.ProjectName], n)
	}
	projects := make([]string, 0, len(byProject))
	for p := range byProject {
		projects = append(projects, p)
	}
	sort.Strings(projects)
	out := make([]ProjectTables, 0, len(projects))
	for _, p := range projects {
		out = append(out, ProjectTables{Project: p, Nodes: byProject[p]})
	}
	return out
}
