package casebase

// PrecedentRef names one failure precedent of a tenant: the rejected release
// and the node that failed in it.
type PrecedentRef struct {
	ReleaseID string
	NodeID    string
}

// FailedLogErasureCounts counts what one failed-log erasure removed, or with a dry run would
// remove. FailureLines counts the failure precedents that held a failure line
// or a log address. Erased counts the failure precedents it marked erased,
// which includes those that held neither, such as a stub a fix created before
// its failure precedent arrived. A failure precedent already erased and
// holding nothing counts in neither.
type FailedLogErasureCounts struct {
	FailureLines int64
	Erased       int64
}

// Changed reports whether the failed-log erasure changed the graph.
func (e FailedLogErasureCounts) Changed() bool { return e.Erased > 0 }
