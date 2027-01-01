package releasecheck

import (
	"cmp"
	"slices"
)

// Warning is one release check warning: something about a node that may fail a later
// run and does not stop the release, such as SQL that gives a text with no size for a
// column whose dbt contract has one. Message names the node's column, what its SQL
// gives, what its dbt contract allows and what to do; the last one of a node with many
// such columns only names the others.
type Warning struct {
	NodeID  string
	Message string
}

// Warnings returns the check's warnings, those of every node, in node-id order. The
// warnings of one node stay in the order they were reported.
func (r *Check) Warnings() []Warning {
	var out []Warning
	for _, n := range r.perNodeResults {
		for _, message := range n.Warnings {
			out = append(out, Warning{NodeID: n.NodeID, Message: message})
		}
	}
	slices.SortStableFunc(out, func(a, b Warning) int { return cmp.Compare(a.NodeID, b.NodeID) })
	return out
}
