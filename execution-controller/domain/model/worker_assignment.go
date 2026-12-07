package model

import (
	"fmt"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/google/uuid"
)

// workerAssignment is what execution-controller keeps of an attempt it handed
// to the worker: which worker runs it, the latest time the worker may create
// its Job, and the ending and digest of the exit record once one is stored.
type workerAssignment struct {
	workerID   string
	startBy    *time.Time
	exitEnding pkgmodel.WorkerEnding
	exitDigest string
}

// GoesToWorker reports whether the attempt cmd dispatches runs through the
// worker: a dbt task (a model, seed or snapshot) whose operation is run, with
// no dependents check, no seed load macro and no override of a seed's full
// refresh setting. Every other attempt runs on execution-controller's own
// Job path.
func GoesToWorker(cmd command.DeployTask) bool {
	nt := pkgmodel.NodeType(cmd.NodeType)
	return isRunOperation(cmd.Operation) && nt.Runtime() == pkgmodel.NodeRuntimeDbt &&
		cmd.DependentsCheck == nil && !cmd.SeedLoadMacro && !cmd.OverridesFullRefreshSetting
}

// AssignToWorker hands a reserved attempt of a task to the worker workerID,
// which may create its Job until startBy: the deployment moves to starting,
// keeping its Job capacity, though no Job exists until the worker accepts
// the Run (MarkAccepted).
func (d *Deployment) AssignToWorker(workerID string, startBy time.Time) error {
	if d.mode != ModeProduction {
		return fmt.Errorf("AssignToWorker called on %s deployment %s; only a task's attempt goes to the worker", d.mode, d.id)
	}
	if d.status != StatusReserved {
		return fmt.Errorf("deployment %s is %q; only a reserved attempt is handed to the worker", d.id, d.status)
	}
	if err := d.moveTo(StatusStarting); err != nil {
		return err
	}
	at := startBy
	d.worker = workerAssignment{workerID: workerID, startBy: &at}
	d.errorMessage = nil
	return nil
}

// NewClaimedDeployment rebuilds the record of an attempt of the worker
// workerID that execution-controller held no record of, though run-controller
// knows it as acknowledged: it holds Job capacity and is starting, as if the
// worker had not accepted its Run yet, until the worker answers the Claim
// that asks it what it holds of the attempt. It has no time by which the
// worker must create a Job, since the Claim creates none.
func NewClaimedDeployment(cmd command.DeployTask, msgProcID *uuid.UUID, workerID string, now time.Time) *Deployment {
	d := NewDeployment(cmd, msgProcID, now)
	d.status = StatusStarting
	d.worker = workerAssignment{workerID: workerID}
	return d
}

// MarkAccepted records that the worker created the attempt's Job, or adopted
// it, at now, and reports whether that was news.
func (d *Deployment) MarkAccepted(now time.Time) bool {
	if d.deployedAt != nil {
		return false
	}
	at := now
	d.deployedAt = &at
	return true
}

// RecordExit records the worker's exit record of the attempt: its ending,
// its digest and the facts it shows (ExitRecord.Facts, judged against a stop
// already asked for). It reports false, and records nothing, when an exit
// record is already recorded. The attempt must await its result.
func (d *Deployment) RecordExit(r ExitRecord) (bool, error) {
	if d.worker.exitDigest != "" {
		return false, nil
	}
	if !d.RunsOnWorker() || !d.AwaitingResult() {
		return false, fmt.Errorf("deployment %s in status %q awaits no exit record from the worker", d.id, d.status)
	}
	d.worker.exitEnding, d.worker.exitDigest = r.Ending, r.Digest
	d.Observe(r.Facts(d.facts.StopRequestedAt != nil))
	return true, nil
}

// LoseJob records that the Job of an attempt the worker accepted is gone,
// though no exit record says how it ended: it was deleted while no worker
// watched it. It records what the worker's vanished ending records (job_missing,
// or, for an attempt asked to stop, a stop's ending), so the attempt can be
// classified as one whose Job was deleted under the worker's watch.
func (d *Deployment) LoseJob(text string) error {
	if !d.RunsOnWorker() || !d.AwaitingResult() || d.worker.exitDigest != "" {
		return fmt.Errorf("deployment %s in status %q holds no accepted Job to lose", d.id, d.status)
	}
	d.Observe(ExitRecord{Ending: pkgmodel.WorkerEndingVanished, PlatformText: text}.Facts(d.facts.StopRequestedAt != nil))
	return nil
}

// StopWithdrawn ends, stopped, an attempt handed to the worker whose Run
// intent was withdrawn before it was sent: no Job of it can exist.
func (d *Deployment) StopWithdrawn(now time.Time) error {
	if !d.RunsOnWorker() || d.status != StatusStarting {
		return fmt.Errorf("deployment %s in status %q has no unsent Run to withdraw", d.id, d.status)
	}
	if err := d.moveTo(StatusDone); err != nil {
		return err
	}
	d.recordStopRequest(now)
	d.outcome = OutcomeStopped
	at := now
	d.outcomeAt = &at
	return nil
}

// HydrateWorker restores what execution-controller kept of an attempt handed
// to the worker workerID; a repository calls it when it loads a deployment.
func (d *Deployment) HydrateWorker(workerID string, startBy *time.Time, exitEnding pkgmodel.WorkerEnding, exitDigest string) {
	d.worker = workerAssignment{workerID: workerID, startBy: startBy, exitEnding: exitEnding, exitDigest: exitDigest}
}

// AwaitsWorkerAcceptance reports whether the attempt was handed to the
// worker and the worker has not created or adopted its Job yet.
func (d *Deployment) AwaitsWorkerAcceptance() bool {
	return d.RunsOnWorker() && d.status == StatusStarting && d.deployedAt == nil
}

// RunsOnWorker reports whether the worker runs the attempt.
func (d *Deployment) RunsOnWorker() bool { return d.worker.workerID != "" }

// WorkerID names the worker that runs the attempt, empty when
// execution-controller runs it itself.
func (d *Deployment) WorkerID() string { return d.worker.workerID }

// StartBy is the latest time the worker may create the attempt's Job.
func (d *Deployment) StartBy() *time.Time { return d.worker.startBy }

// ExitEnding and ExitDigest are the ending and digest of the stored exit
// record, empty until one is stored.
func (d *Deployment) ExitEnding() pkgmodel.WorkerEnding { return d.worker.exitEnding }
func (d *Deployment) ExitDigest() string                { return d.worker.exitDigest }
