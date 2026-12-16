package fix

import (
	"maps"
	"slices"
)

// TriggerLine is the failure line a fix row's stored heal trigger keeps of one
// failing node: the classifier's excerpt of the failure and, on a node the
// classifier judged unfixable, the detail of that verdict, which repeats the
// line. Both are empty once the line is erased.
type TriggerLine struct {
	NodeID          string
	Excerpt         string
	UnfixableDetail string
}

// FailureText is the text a fix row keeps that a failure printed, and that
// failed-log erasure removes: the failure line of each failing node of its
// stored heal trigger, in the order the trigger lists them, the message of each
// node's outcome, why the fix's release check failed (VerifyError) and the
// error of each of its release checks, in the order the row lists them. Every
// other part of the row (its ids, statuses, codes, edits and pull requests) is
// not part of it, so a failed-log erasure keeps them.
type FailureText struct {
	FixID     string
	ReleaseID string
	// TriggerLines is nil for a row that stores no heal trigger.
	TriggerLines []TriggerLine
	// Outcomes is the row's node outcomes; a failed-log erasure blanks their Reason and
	// keeps their Status and Code.
	Outcomes    map[string]NodeOutcome
	VerifyError string
	// CheckErrors is the Error of each of the row's release checks.
	CheckErrors []string
}

// Erased counts what a failed-log erasure removed: the failure lines (a node's line in
// a stored heal trigger, a node outcome's message) and the failure messages
// (why a fix's release check failed, a release check's error). A text already
// empty counts nothing, so a second failed-log erasure counts zero.
type Erased struct {
	FailureLines    int64
	FailureMessages int64
}

// Plus returns the sum of e and o.
func (e Erased) Plus(o Erased) Erased {
	return Erased{FailureLines: e.FailureLines + o.FailureLines, FailureMessages: e.FailureMessages + o.FailureMessages}
}

// IsZero reports whether e counts nothing.
func (e Erased) IsZero() bool {
	return e == Erased{}
}

// EraseAll returns t with the failure line and the outcome message of every
// node removed, and its verify error and release check errors, and counts what
// it removed. t itself is not changed.
func (t FailureText) EraseAll() (FailureText, Erased) {
	return t.erase(func(string) bool { return true })
}

// EraseNodes returns t with the failure line and the outcome message of each
// node in nodes removed, and its verify error and release check errors, which
// can quote any node the fix's release check failed on, and counts what it
// removed. The other nodes keep theirs. t itself is not changed.
func (t FailureText) EraseNodes(nodes []string) (FailureText, Erased) {
	return t.erase(func(node string) bool { return slices.Contains(nodes, node) })
}

func (t FailureText) erase(named func(node string) bool) (FailureText, Erased) {
	var erased Erased
	out := t
	if t.TriggerLines != nil {
		out.TriggerLines = make([]TriggerLine, len(t.TriggerLines))
		for i, line := range t.TriggerLines {
			if named(line.NodeID) && (line.Excerpt != "" || line.UnfixableDetail != "") {
				line.Excerpt, line.UnfixableDetail = "", ""
				erased.FailureLines++
			}
			out.TriggerLines[i] = line
		}
	}
	out.Outcomes = maps.Clone(t.Outcomes)
	for node, o := range out.Outcomes {
		if named(node) && o.Reason != "" {
			o.Reason = ""
			out.Outcomes[node] = o
			erased.FailureLines++
		}
	}
	if out.VerifyError != "" {
		out.VerifyError = ""
		erased.FailureMessages++
	}
	out.CheckErrors = slices.Clone(t.CheckErrors)
	for i, e := range out.CheckErrors {
		if e != "" {
			out.CheckErrors[i] = ""
			erased.FailureMessages++
		}
	}
	return out, erased
}
