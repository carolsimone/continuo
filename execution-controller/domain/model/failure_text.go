package model

import (
	"fmt"
	"slices"
)

// FailureText is what a deployment keeps of how its attempt failed that
// failed-log erasure removes: where object storage holds its failed-log copy
// and its result block, and whether it keeps a failure message. It holds the
// addresses as they are stored: a bare key in the default bucket, or an
// s3:// URI.
type FailureText struct {
	// Logs are the addresses of the failed-log copy, each named once: the
	// log key in the facts, the leg's dbt_log_uri and the last report's log
	// key.
	Logs []string
	// ResultBlocks are the addresses of the result block the Job printed,
	// each named once: the run results key in the facts, the leg's
	// run_results_uri and the last report's run results key.
	ResultBlocks []string
	// Message is true when the deployment keeps a failure message: the
	// message in its facts (Message, LogMessage), its error_message or the
	// error message of its last report.
	Message bool
}

// Empty reports whether there is no failure text: no address and no
// message.
func (t FailureText) Empty() bool {
	return len(t.Logs) == 0 && len(t.ResultBlocks) == 0 && !t.Message
}

// Ended reports whether the deployment has ended: it is in a status it never
// leaves (done, failed or skipped).
func (d *Deployment) Ended() bool { return d.status.Ended() }

// FailureText is the failure text d keeps now.
func (d *Deployment) FailureText() FailureText {
	var t FailureText
	f := d.facts
	logs := []string{f.LogKey, d.dbtLogURI}
	blocks := []string{f.RunResultsKey, d.dbtRunResultsURI}
	messages := []string{f.Message, f.LogMessage}
	if d.errorMessage != nil {
		messages = append(messages, *d.errorMessage)
	}
	if r := d.lastReport; r != nil {
		logs = append(logs, r.LogKey)
		blocks = append(blocks, r.RunResultsKey)
		messages = append(messages, r.ErrorMessage)
	}
	t.Logs, t.ResultBlocks = distinctSet(logs), distinctSet(blocks)
	t.Message = slices.ContainsFunc(messages, func(m string) bool { return m != "" })
	return t
}

// EraseFailureText removes, for good, the failure text of a deployment that
// has ended (failed-log erasure): the failure message in its facts (Message,
// LogMessage), the log and result block addresses in its facts and its
// outcome columns, its error message, and the error message and addresses of
// its last report, so a repeated dispatch is answered without them. It keeps
// how the attempt ended: its status, outcome, times, exit code, failure
// reason, ending, exit record digest and the address of the customer's own
// copy of its log. It returns the failure text it removed, empty when there
// was none, as on a second failed-log erasure. A deployment that has not ended is
// refused, since its attempt can still be given failure text.
func (d *Deployment) EraseFailureText() (FailureText, error) {
	if !d.Ended() {
		return FailureText{}, fmt.Errorf("deployment %s is %q: only an attempt that has ended has its failure text erased", d.id, d.status)
	}
	erased := d.FailureText()
	if erased.Empty() {
		return erased, nil
	}
	d.facts.Message, d.facts.LogMessage = "", ""
	d.facts.LogKey, d.facts.RunResultsKey = "", ""
	d.dbtLogURI, d.dbtRunResultsURI = "", ""
	d.errorMessage = nil
	if d.lastReport != nil {
		r := *d.lastReport
		r.ErrorMessage, r.LogKey, r.RunResultsKey = "", "", ""
		d.lastReport = &r
	}
	return erased, nil
}

// distinctSet returns the non-empty values of in, each once, in their first
// order; nil when there is none.
func distinctSet(in []string) []string {
	var out []string
	for _, s := range in {
		if s != "" && !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	return out
}
