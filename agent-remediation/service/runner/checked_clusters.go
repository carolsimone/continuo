package runner

import (
	"fmt"
	"strings"

	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/agent-remediation/domain/remediation"
	"github.com/carolsimone/continuo/agent-remediation/serialization"
	"github.com/carolsimone/continuo/agent-remediation/service/runner/step"
)

// checkedCluster is a checked cluster of the try with the draft it produced and
// the evidence it was made from, as the journal recorded them, and the results
// of its pre-flight checks.
type checkedCluster struct {
	draft   step.ClusterDraft
	results []remediation.CheckResult
}

// checkedClusters rebuilds every checked cluster of the try from the journal,
// in cluster order. Its evidence is the failure, what each of its done context
// rows recorded in the first draft (gatheredEvidence), what each of its done
// pre-flight check rows gathered in the cluster's last draft (a packaged
// contract among them) and the draft as that draft's pre-flight pass left it,
// with its originals and stored content. Only rows are read, never the loaded
// files, so a checked cluster is rebuilt from the steps it ran even when the
// files now list other steps or no longer define its type. The same rows
// always rebuild the same drafts, so the gate is polled with exactly the
// drafts it was submitted.
func (r *Runner) checkedClusters(run tryRun) ([]checkedCluster, error) {
	var out []checkedCluster
	for _, c := range run.snap.Clusters {
		if c.Status != remediation.ClusterChecked {
			continue
		}
		cc, err := r.checkedCluster(run, c)
		if err != nil {
			return nil, fmt.Errorf("read back cluster %d: %w", c.Cluster, err)
		}
		out = append(out, cc)
	}
	return out, nil
}

func (r *Runner) checkedCluster(run tryRun, c remediation.Cluster) (checkedCluster, error) {
	ev, err := r.gatheredEvidence(run, c, failureFor(run.trigger, c, *run.snap.Try))
	if err != nil {
		return checkedCluster{}, err
	}
	checks := run.journal.doneRows(c.Cluster, string(step.KindCheck), c.Draft)
	results := make([]remediation.CheckResult, 0, len(checks))
	for _, row := range checks {
		rec, err := checkResult(row)
		if err != nil {
			return checkedCluster{}, err
		}
		if ev, err = r.withEvidence(ev, row, rec.Evidence); err != nil {
			return checkedCluster{}, fmt.Errorf("step %s: %w", row.Step, err)
		}
		results = append(results, rec.Result)
	}
	pass, done := run.journal.done(c.Cluster, stepPreflight, c.Draft)
	if !done {
		return checkedCluster{}, fmt.Errorf("step %s has no done row in draft %d", stepPreflight, c.Draft)
	}
	draft, err := preflightDraft(pass)
	if err != nil {
		return checkedCluster{}, err
	}
	return checkedCluster{
		draft:   step.ClusterDraft{Cluster: c, Draft: draft, Evidence: ev.With(remediation.KeyDraft, draft)},
		results: results,
	}, nil
}

// draftsOf is the drafts of the checked clusters that have an edit, in cluster
// order: what the cross-cluster checks and the gate judge.
func draftsOf(checked []checkedCluster) []step.ClusterDraft {
	var out []step.ClusterDraft
	for _, cc := range checked {
		if len(cc.draft.Draft.Edits) > 0 {
			out = append(out, cc.draft)
		}
	}
	return out
}

// draftsDigest identifies what a flow-level step ran on: every draft it was
// given, with its cluster and evidence.
func draftsDigest(drafts []step.ClusterDraft) (string, error) {
	digested := make([]serialization.DigestedDraft, 0, len(drafts))
	for _, d := range drafts {
		digested = append(digested, serialization.DigestedDraft{Cluster: d.Cluster.Cluster, Draft: d.Draft, Evidence: d.Evidence})
	}
	return serialization.DraftsDigest(digested)
}

// nodeOutcomes is how the try ended for each failing node: verifying for the
// members of a checked cluster, whose draft has an edit (a draft with no edit
// is settled as a decline before it is checked), and the outcome a
// handed-over or fallen-back cluster recorded for its members. A
// shared-upstream cluster that fell back gives its members none, whatever cause
// it keeps (fallBackCause): each of its members is the target of a cluster of
// its own.
func nodeOutcomes(clusters []remediation.Cluster) map[string]fix.NodeOutcome {
	out := map[string]fix.NodeOutcome{}
	for _, c := range clusters {
		var o fix.NodeOutcome
		switch {
		case c.Status == remediation.ClusterChecked:
			o = fix.NodeOutcome{Status: fix.StatusVerifying}
		case c.Outcome != nil && !fallBackCause(c):
			o = *c.Outcome
		default:
			continue
		}
		for _, m := range c.Members {
			out[m] = o
		}
	}
	return out
}

// settledStatus is the try's status when no cluster produced an edit: a
// skip when every node was skipped, and a failure as soon as one node was
// actually attempted and did not yield a change.
func settledStatus(outcomes map[string]fix.NodeOutcome) fix.Status {
	for _, o := range outcomes {
		if o.Status != fix.StatusSkipped {
			return fix.StatusFailed
		}
	}
	return fix.StatusSkipped
}

// verifyingTry is the try's fix row once the gate started its
// release checks (draftedTry), with the release checks that verify them.
func verifyingTry(run tryRun, checked []checkedCluster, releaseChecks []fix.ReleaseCheck) fix.Fix {
	return draftedTry(run, checked, fix.StatusVerifying, releaseChecks)
}

// draftedTry is the try's fix row in status once its drafts passed every
// cross-cluster check: every edit of the checked drafts, each naming the members of
// its cluster, the release checks given, the weakest cluster's confidence, one
// composed rationale per cluster, the first model that answered, and the
// repository and commit the edits apply to. Each member of a drafted cluster
// takes status as its outcome, and every other node keeps how its cluster
// ended (nodeOutcomes).
func draftedTry(run tryRun, checked []checkedCluster, status fix.Status, releaseChecks []fix.ReleaseCheck) fix.Fix {
	t := run.trigger
	p := fix.Fix{
		Status:         status,
		NodeOutcomes:   nodeOutcomes(run.snap.Clusters),
		ReleaseChecks:  releaseChecks,
		SourceResolved: true,
		Repo:           t.Repo,
		CommitSHA:      t.CommitSHA,
	}
	var rationales []string
	for _, d := range draftsOf(checked) {
		for _, m := range d.Cluster.Members {
			p.NodeOutcomes[m] = fix.NodeOutcome{Status: status}
		}
		for _, e := range d.Draft.Edits {
			target := e.TargetNodeID
			if target == "" {
				target = d.Cluster.TargetNodeID
			}
			p.Edits = append(p.Edits, fix.FileEdit{
				Path:          e.Path,
				RenamedFrom:   e.RenamedFrom,
				ContentURI:    e.ContentURI,
				DiffURI:       e.DiffURI,
				TargetNodeID:  target,
				MemberNodeIDs: append([]string(nil), d.Cluster.Members...),
			})
		}
		rationales = append(rationales, fix.ComposeRationale(rationaleFactsFor(t, d.Cluster, d.Draft)))
		c := normalizeConfidence(d.Draft.Confidence)
		if p.Confidence == "" || confidenceRank(c) < confidenceRank(p.Confidence) {
			p.Confidence = c
		}
		if p.Model == "" {
			p.Model = d.Draft.Model
		}
	}
	p.Rationale = strings.Join(rationales, "\n\n")
	return p
}

// normalizeConfidence maps the model's free-form confidence to the domain enum,
// defaulting to medium on unrecognised values.
func normalizeConfidence(c string) fix.Confidence {
	switch c {
	case "low":
		return fix.ConfidenceLow
	case "high":
		return fix.ConfidenceHigh
	default:
		return fix.ConfidenceMedium
	}
}

// confidenceRank orders the confidence values so a try can report the
// weakest cluster's: a reviewer judges the whole change at once, so the least
// confident part of it is what the value has to reflect.
func confidenceRank(c fix.Confidence) int {
	switch c {
	case fix.ConfidenceLow:
		return 0
	case fix.ConfidenceHigh:
		return 2
	default:
		return 1
	}
}
