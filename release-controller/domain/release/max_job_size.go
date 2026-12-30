package release

import (
	"cmp"
	"slices"
	"strings"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
)

// NodeOverMaxJobSize is a node that asks for more memory or CPU than its
// project's maximum Job size allows. Asks says what it asks for and what the
// maximum is.
type NodeOverMaxJobSize struct {
	UniqueID string
	Asks     string
}

// NodesOverMaxJobSize returns the project's nodes in topo that ask for more
// than most allows the project, sorted by id. It never returns a node of
// another project.
func NodesOverMaxJobSize(topo Topology, project string, most pkg_model.MaxJobSizes) []NodeOverMaxJobSize {
	var over []NodeOverMaxJobSize
	for _, n := range topo {
		if n.ProjectName != project {
			continue
		}
		if asks := most.Exceeded(project, n.Asked); asks != "" {
			over = append(over, NodeOverMaxJobSize{UniqueID: n.UniqueID, Asks: asks})
		}
	}
	slices.SortFunc(over, func(a, b NodeOverMaxJobSize) int { return cmp.Compare(a.UniqueID, b.UniqueID) })
	return over
}

// FormatNodesOverMaxJobSize says, for the team, which nodes ask for more than
// the maximum and which setting an admin raises.
func FormatNodesOverMaxJobSize(over []NodeOverMaxJobSize) string {
	parts := make([]string, len(over))
	for i, n := range over {
		parts[i] = n.UniqueID + " " + n.Asks
	}
	return strings.Join(parts, "; ") + ". An admin can raise it (worker.maxJobSize)"
}
