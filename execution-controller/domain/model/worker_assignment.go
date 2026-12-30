package model

import (
	"fmt"
	"slices"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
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

// AssignToWorker hands a reserved attempt of a task, a reserved release check
// leg's node, or a reserved try of a schema Job or a dependents drop, to the
// worker workerID, which may create its Job until startBy: the deployment
// moves to starting, keeping its Job capacity, though no Job exists until the
// worker accepts the Run (MarkAccepted).
func (d *Deployment) AssignToWorker(workerID string, startBy time.Time) error {
	if !slices.Contains(WorkerModes(), d.mode) {
		return fmt.Errorf("AssignToWorker called on %s deployment %s, which the worker does not run", d.mode, d.id)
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

// LongestStartTimeout is the longest start timeout execution-controller
// accepts (JOB_START_TIMEOUT_SECONDS, at most 2 hours): no Run, whatever
// start timeout it was written under, lets the worker create its Job later
// than this long after it was written.
const LongestStartTimeout = 2 * time.Hour

// RebuiltStartBy is the start-by time of a record rebuilt at now for an
// attempt execution-controller lost: no Run of it is written after the
// rebuild, and a Run written before it, under any start timeout
// execution-controller accepts, lets the worker create its Job no later than
// LongestStartTimeout after now.
func RebuiltStartBy(now time.Time) time.Time { return now.Add(LongestStartTimeout) }

// NewClaimedDeployment rebuilds the record of an attempt of the worker
// workerID that execution-controller held no record of, though run-controller
// knows it as acknowledged: it holds Job capacity and is starting, as if the
// worker had not accepted its Run yet, until the worker answers the Claim
// that asks it what it holds of the attempt. Its start-by time is
// RebuiltStartBy(now).
func NewClaimedDeployment(cmd command.DeployTask, msgProcID *uuid.UUID, workerID string, now time.Time) *Deployment {
	d := NewDeployment(cmd, msgProcID, now)
	startBy := RebuiltStartBy(now)
	d.status = StatusStarting
	d.worker = workerAssignment{workerID: workerID, startBy: &startBy}
	return d
}

// ClaimOnWorker hands a started attempt no worker holds, one an
// execution-controller of an earlier version ran itself, to the tenant's
// worker workerID, which a Claim then asks what it holds of the attempt: the
// worker adopts the attempt's Job, which the Claim describes
// (AdoptableJobOf), and follows it to its end. The attempt keeps its status
// and its Job capacity, and counts as not yet accepted by the worker until
// the worker's Progress says it adopted the Job (MarkAccepted), so the
// worker's snapshot cannot lose it before that. Its start-by time is startBy,
// the claim's moment: the earlier execution-controller created its Job before
// it, and no Run of it is ever written.
func (d *Deployment) ClaimOnWorker(workerID string, startBy time.Time) error {
	if d.RunsOnWorker() {
		return fmt.Errorf("deployment %s runs on worker %s already", d.id, d.worker.workerID)
	}
	switch d.status {
	case StatusStarting, StatusRunning, StatusTerminating:
	default:
		return fmt.Errorf("deployment %s in status %q has no Job to claim", d.id, d.status)
	}
	d.worker = workerAssignment{workerID: workerID, startBy: &startBy}
	d.deployedAt = nil
	return nil
}

// NewStoppingOnWorker rebuilds the record of an attempt a cancel names that
// execution-controller held no record of: it may be an attempt of the worker
// workerID whose record was lost, whose Job may still run in the worker's
// cluster. It is terminating, asked to stop at now, and holds its Job
// capacity until the worker answers the StopRun that names it, or until its
// worker stays offline past the moment no pod of it can run
// (NoPodRunsAfter). Its start-by time is RebuiltStartBy(now).
func NewStoppingOnWorker(cmd command.DeployTask, msgProcID *uuid.UUID, workerID string, now time.Time) *Deployment {
	d := NewDeployment(cmd, msgProcID, now)
	startBy := RebuiltStartBy(now)
	d.status = StatusTerminating
	d.worker = workerAssignment{workerID: workerID, startBy: &startBy}
	d.recordStopRequest(now)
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
// already asked for). The message of an attempt that failed at its deadline is
// deadlineMessage, whatever its container or the worker said. It reports
// false, and records nothing, when an exit record is already recorded. The
// attempt must await its result.
func (d *Deployment) RecordExit(r ExitRecord) (bool, error) {
	if d.worker.exitDigest != "" {
		return false, nil
	}
	if !d.RunsOnWorker() || !d.AwaitingResult() {
		return false, fmt.Errorf("deployment %s in status %q awaits no exit record from the worker", d.id, d.status)
	}
	d.worker.exitEnding, d.worker.exitDigest = r.Ending, r.Digest
	d.Observe(r.Facts(d.facts.StopRequestedAt != nil))
	if Classify(d.facts).Reason == pkgmodel.FailureReasonDeadlineExceeded {
		d.facts.Message = d.deadlineMessage()
	}
	return true, nil
}

// deadlineMessage says that the attempt was stopped at its Job's deadline. For
// a task's attempt it names the task timeout and that the time its pod was
// given to start came on top, so it agrees with an attempt that ran longer
// than its timeout. Only a task's command carries a timeout: every other Job
// runs on the install's task timeout or a limit of its own, and an attempt
// rebuilt from a cancel may know none, so their message names none.
func (d *Deployment) deadlineMessage() string {
	const stopped = "stopped at its deadline"
	if d.command.TimeoutSeconds <= 0 {
		return stopped
	}
	return stopped + ": its timeout of " + timeoutInWords(d.command.TimeoutSeconds) + ", plus the time its pod was given to start"
}

// timeoutInWords tells a timeout of seconds in the largest of hours, minutes
// and seconds that holds it whole: "24 hours", "90 minutes", "1 minute".
func timeoutInWords(seconds int64) string {
	n, unit := seconds, "second"
	switch {
	case seconds%3600 == 0:
		n, unit = seconds/3600, "hour"
	case seconds%60 == 0:
		n, unit = seconds/60, "minute"
	}
	if n != 1 {
		unit += "s"
	}
	return fmt.Sprintf("%d %s", n, unit)
}

// LoseJob records that the Job of an attempt the worker accepted is gone,
// though no exit record says how it ended: it was deleted while no worker
// watched it. The attempt then carries the facts of the worker's vanished
// ending, so Classify judges it as an attempt whose Job was deleted under the
// worker's watch: job_missing, or stopped when a stop was asked for.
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

// WorkerID names the worker that runs the attempt, empty before it is handed
// to a worker (and for an attempt an execution-controller of an earlier
// version started itself, until it is claimed).
func (d *Deployment) WorkerID() string { return d.worker.workerID }

// StartBy is the latest time the worker may create the attempt's Job; nil
// before the attempt is handed to a worker.
func (d *Deployment) StartBy() *time.Time { return d.worker.startBy }

// ExitEnding and ExitDigest are the ending and digest of the stored exit
// record, empty until one is stored.
func (d *Deployment) ExitEnding() pkgmodel.WorkerEnding { return d.worker.exitEnding }
func (d *Deployment) ExitDigest() string                { return d.worker.exitDigest }

// OfflineStop is an attempt of the worker asked to stop that awaits its exit
// record while its worker has no working connection, offline since
// OfflineSince: since its connection closed, or since its lease ran out.
// JobDeadline is the deadline its Run's recipe gave its Job, its wait for a
// machine included (recipe.Job.Lifetime), zero when no Run intent of it is held
// or its recipe cannot be read.
type OfflineStop struct {
	Deployment   *Deployment
	OfflineSince time.Time
	JobDeadline  time.Duration
}

// NoPodRunsAfter returns the moment after which no pod of the attempt can
// still run in the worker's cluster, whether or not the worker watches it:
// its start-by time (the latest the worker may create its Job), plus
// jobDeadline (the deadline its recipe gave the Job, which Kubernetes
// enforces from the Job's creation: the machine timeout plus the start timeout
// plus the task's timeout), plus the pods' termination grace period
// (workerprotocol.PodStopGrace, which the worker sets on every Job pod). ok
// is false for an attempt with no start-by time or no known deadline.
func (d *Deployment) NoPodRunsAfter(jobDeadline time.Duration) (time.Time, bool) {
	if d.worker.startBy == nil || jobDeadline <= 0 {
		return time.Time{}, false
	}
	return d.worker.startBy.Add(jobDeadline + workerprotocol.PodStopGrace), true
}

// SettleStoppedWhileOffline ends, stopped, an attempt of the worker asked to
// stop that has no exit record, whose worker has been offline since since and
// past the moment no pod of it can run (NoPodRunsAfter): the worker's exit
// record would only confirm it. It returns the note the report carries.
func (d *Deployment) SettleStoppedWhileOffline(since, now time.Time) (string, error) {
	if !d.RunsOnWorker() || d.status != StatusTerminating || d.worker.exitDigest != "" {
		return "", fmt.Errorf("deployment %s in status %q is no attempt of the worker asked to stop that awaits its exit record", d.id, d.status)
	}
	note := "worker offline since " + since.UTC().Format(time.RFC3339)
	d.Observe(AttemptFacts{WorkerStop: WorkerStopStopped, Message: note})
	return note, d.Finish(OutcomeStopped, now)
}
