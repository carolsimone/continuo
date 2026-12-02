package runner

import (
	"context"
	"fmt"
	"time"

	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/agent-remediation/domain/remediation"
	"github.com/carolsimone/continuo/agent-remediation/serialization"
	"github.com/carolsimone/continuo/agent-remediation/service/ports"
	"github.com/carolsimone/continuo/agent-remediation/service/runner/step"
	"github.com/carolsimone/continuo/agent-remediation/service/uow"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
)

// awaitCheckApproval stops a try whose drafts passed every cross-cluster check
// before the gate, when the install asks a person to approve a fix's release
// check first (Deps.ApproveBeforeCheck): in one transaction the try's fix row is
// recorded awaiting_approval with the drafts' edits, their diffs and the
// composed rationale (awaitingTry), so the person sees what they approve, and
// the try moves to awaiting_approval. The try then waits, with no deadline and
// unclaimed by any worker, until the person's answer is recorded on its fix row.
// An error is counted on the remediation's own row.
func (r *Runner) awaitCheckApproval(ctx context.Context, run tryRun, checked []checkedCluster) error {
	err := r.commitRun(ctx, run, func(u uow.UnitOfWork) error {
		if err := r.clearFailures(ctx, u, run); err != nil {
			return err
		}
		if err := r.recordTry(ctx, u, run, run.snap.Try.Try, awaitingTry(run, checked)); err != nil {
			return err
		}
		return r.saveTry(ctx, u, *run.snap.Try, remediation.TryAwaitingApproval, time.Time{})
	})
	if err != nil {
		return r.countRemediationFailure(ctx, run.snap.Remediation.ID, err)
	}
	r.logger.Info("the try's drafts wait for a person to approve their release check", "remediation", run.snap.Remediation.ID,
		"release", run.trigger.ReleaseID, "round", run.trigger.Round, "try", run.snap.Try.Try)
	return nil
}

// takeCheckApproval acts on the answer recorded on the fix row of a try that
// waits for check approval. waiting is true, with nothing written, while no
// answer is recorded. Run the check submits the try's drafts to the gate
// (submitGate), which moves the try on to verifying as it does with no
// approval, once they are held to the edit scope again (scopeFindings), as
// finishTry holds them before the gate; a draft outside it fails the try
// (refuseOutOfScope). Reject ends the remediation (rejectCheck). The drafts are rebuilt
// from the journal, as finishTry rebuilds them. An error reading them or the
// row is counted on the remediation's own row.
func (r *Runner) takeCheckApproval(ctx context.Context, run tryRun) (waiting bool, err error) {
	var row fix.View
	if err := r.read(ctx, func(u uow.UnitOfWork) error {
		var err error
		row, err = fixRowOf(ctx, u.FixRepo(), run)
		return err
	}); err != nil {
		return false, r.countRemediationFailure(ctx, run.snap.Remediation.ID, err)
	}
	if row.CheckApproval == nil {
		return true, nil
	}
	checked, err := r.checkedClusters(run)
	if err != nil {
		return false, r.countRemediationFailure(ctx, run.snap.Remediation.ID, err)
	}
	r.logger.Info("a person answered the check approval of the try", "remediation", run.snap.Remediation.ID,
		"release", run.trigger.ReleaseID, "round", run.trigger.Round, "try", run.snap.Try.Try,
		"answer", row.CheckApproval.Answer, "answered_by", row.CheckApproval.AnsweredBy)
	if row.CheckApproval.Answer == fix.CheckAnswerRun {
		if findings := r.scopeFindings(draftsOf(checked)); len(findings) > 0 {
			return false, r.refuseOutOfScope(ctx, run, checked, findings)
		}
		return false, r.submitGate(ctx, run, checked)
	}
	return false, r.rejectCheck(ctx, run, checked, *row.CheckApproval)
}

// rejectCheck ends the remediation of a try whose check approval a person
// rejected, in one transaction: the try's fix row is recorded failed, keeping
// the drafts and the rationale the person saw, with every member of a drafted
// cluster failed with check_rejected and every other node keeping how its
// cluster ended; the nodes whose outcome carries a code are handed over
// (handOver); the gate's row of the try is recorded done with the rejection
// as its finding (rejectedGateRow), so a later round's tries are shown that a
// person rejected these drafts; the try fails and the remediation is done. No
// later try opens, since a person chose to stop. An error is counted on the
// remediation's own row.
func (r *Runner) rejectCheck(ctx context.Context, run tryRun, checked []checkedCluster, a fix.CheckApproval) error {
	p := draftedTry(run, checked, fix.StatusFailed, nil)
	reason := checkRejectedReason(a.AnsweredBy)
	rejected := fix.NodeOutcome{Status: fix.StatusFailed, Reason: reason, Code: pkg_model.HandoverReasonCheckRejected}
	for _, d := range draftsOf(checked) {
		for _, m := range d.Cluster.Members {
			p.NodeOutcomes[m] = rejected
		}
	}
	gateRow, err := r.rejectedGateRow(run, reason)
	if err != nil {
		return r.countRemediationFailure(ctx, run.snap.Remediation.ID, err)
	}
	err = r.commitRun(ctx, run, func(u uow.UnitOfWork) error {
		if err := u.RemediationRepo().SaveStep(ctx, gateRow); err != nil {
			return fmt.Errorf("save step %s: %w", gateRow.Step, err)
		}
		if err := r.recordTry(ctx, u, run, run.snap.Try.Try, p); err != nil {
			return err
		}
		if err := r.handOver(ctx, u, run, run.snap.Try.Try, p.NodeOutcomes); err != nil {
			return err
		}
		if err := r.endTry(ctx, u, run, remediation.TryFailed); err != nil {
			return err
		}
		run.countTries(ports.TryCheckRejected)
		run.countOutcomes(p.NodeOutcomes)
		return nil
	})
	if err != nil {
		return r.countRemediationFailure(ctx, run.snap.Remediation.ID, err)
	}
	r.logger.Info("a person rejected the release check of the try's drafts; the nodes are handed over",
		"remediation", run.snap.Remediation.ID, "release", run.trigger.ReleaseID, "round", run.trigger.Round,
		"try", run.snap.Try.Try, "rejected_by", a.AnsweredBy)
	return nil
}

// rejectedGateRow is the gate's row of a try whose check approval a person
// rejected: done, with no release check started and the rejection, reason, as
// its one finding. A later try reads it, as it reads a gate that refused the
// drafts at submit, as why this try's gate failed.
func (r *Runner) rejectedGateRow(run tryRun, reason string) (remediation.StepRun, error) {
	// The row needs only the gate's name, which a flow names even when the
	// loaded files no longer register its step.
	name, _, err := r.gateStep(run.flow)
	if name == "" {
		return remediation.StepRun{}, err
	}
	row := r.newRow(run, flowCluster, string(name), string(step.KindCheck), flowDraft, run.flow.Revision)
	result := remediation.CheckResult{
		Check:    string(name),
		Findings: []remediation.Finding{{Code: string(pkg_model.HandoverReasonCheckRejected), Message: reason}},
	}
	if row.Output, err = serialization.EncodeRecord(serialization.CheckRecord{Result: result, Gate: true}); err != nil {
		return remediation.StepRun{}, fmt.Errorf("encode the output of step %s: %w", name, err)
	}
	row.Findings = result.Findings
	r.finish(&row)
	return row, nil
}

// checkRejectedReason is the message of a node whose check approval by was
// rejected: who rejected it, or a person when the ui knew no user.
func checkRejectedReason(by string) string {
	if by == "" {
		by = "a person"
	}
	return fmt.Sprintf("%s rejected the release check of the fix", by)
}

// awaitingTry is the try's fix row while its drafts wait for check approval:
// the row the gate's verifying try records, every drafted node awaiting the
// answer, with no release check yet.
func awaitingTry(run tryRun, checked []checkedCluster) fix.Fix {
	return draftedTry(run, checked, fix.StatusAwaitingApproval, nil)
}

// awaitingOutcomes is outcomes with every outcome the try's drafts verify
// (nodeOutcomes gives them StatusVerifying) awaiting check approval instead.
func awaitingOutcomes(outcomes map[string]fix.NodeOutcome) map[string]fix.NodeOutcome {
	out := make(map[string]fix.NodeOutcome, len(outcomes))
	for node, o := range outcomes {
		if o.Status == fix.StatusVerifying {
			o = fix.NodeOutcome{Status: fix.StatusAwaitingApproval}
		}
		out[node] = o
	}
	return out
}
