package releasecheck

import "slices"

// ErasureScope names whose failure text a failed-log erasure removes from a
// check: every node's (AllNodes, the erasure of a whole tenant) or the named
// nodes' (Nodes, the erasure of failure precedents).
type ErasureScope struct {
	all   bool
	nodes []string
}

// AllNodes is the scope of the erasure of a whole tenant: every node's
// failure text, and the check's failure detail.
func AllNodes() ErasureScope { return ErasureScope{all: true} }

// Nodes is the scope of the erasure of the named nodes' failure text. A node
// is named the way a failure precedent names it: the node_id of its per-node
// result, matched exactly.
func Nodes(ids ...string) ErasureScope { return ErasureScope{nodes: slices.Clone(ids)} }

// Covers reports whether the scope erases the failure text of nodeID.
func (s ErasureScope) Covers(nodeID string) bool {
	return s.all || slices.Contains(s.nodes, nodeID)
}

// CoversFailDetail reports whether the scope erases the failure detail of a
// check that failed on failingNodes: always for the whole tenant, and for named
// nodes when one of them is among the failing nodes, since the detail may quote
// that node's error.
func (s ErasureScope) CoversFailDetail(failingNodes []string) bool {
	if s.all {
		return true
	}
	for _, id := range failingNodes {
		if slices.Contains(s.nodes, id) {
			return true
		}
	}
	return false
}

// Erasure counts the failure text an erasure finds or removes in a check: the
// per-node results that held failure text or a log address, and whether the
// failure detail held text.
type Erasure struct {
	Results int
	Detail  bool
}

// Messages counts the stored failure messages: each result and the failure
// detail.
func (e Erasure) Messages() int {
	if e.Detail {
		return e.Results + 1
	}
	return e.Results
}

// IsZero reports whether the erasure found nothing.
func (e Erasure) IsZero() bool { return e.Results == 0 && !e.Detail }

// holdsFailureText reports whether a per-node result keeps failure text (its
// leg's own diagnostic, such as the parser's error or a Job's message) or the
// address of a log.
func (n NodeValidationResult) holdsFailureText() bool {
	return n.Detail != "" || n.DBTLogURI != "" || n.RunResultsURI != ""
}

// FailureTextIn reports what EraseFailureText(s) would remove, changing
// nothing.
func (r *Check) FailureTextIn(s ErasureScope) Erasure {
	var e Erasure
	for _, n := range r.perNodeResults {
		if s.Covers(n.NodeID) && n.holdsFailureText() {
			e.Results++
		}
	}
	e.Detail = r.failDetail != "" && s.CoversFailDetail(r.failingNodes)
	return e
}

// EraseFailureText blanks the failure text and the log addresses of each
// per-node result the scope covers, and the failure detail when the scope
// covers it, and returns what it removed. Every status, node id, reason code,
// timing, count and failing node stays, so the check still says what failed
// and when. A second erasure removes nothing. The rejection payload, a copy of
// the rejection event's body, is erased apart from the check, by whoever knows
// its byte shape (SetRejectionPayload).
func (r *Check) EraseFailureText(s ErasureScope) Erasure {
	e := r.FailureTextIn(s)
	for i := range r.perNodeResults {
		if s.Covers(r.perNodeResults[i].NodeID) {
			r.perNodeResults[i].Detail = ""
			r.perNodeResults[i].DBTLogURI = ""
			r.perNodeResults[i].RunResultsURI = ""
		}
	}
	if e.Detail {
		r.failDetail = ""
	}
	return e
}
