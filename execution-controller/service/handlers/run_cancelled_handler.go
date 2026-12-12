package handlers

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/events"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	workerintents "github.com/carolsimone/continuo/execution-controller/service/intents"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/reports"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/google/uuid"
)

// RunCancelledHandler fences a run run-controller cancelled and stops the run's work.
// In one transaction it takes the run's lock exclusively, waiting for every
// dispatch of the run that may be storing an attempt, inserts the fence,
// which every gate that starts work reads, then stops each production row of
// the run that has not ended, waiting for a row a launch holds. Nothing is
// read from or deleted in Kubernetes: the worker runs every Job. An attempt
// handed to the worker is stopped through the worker: its Run intent is
// withdrawn while it has no number, and the attempt ends stopped at once,
// since no Job of it can exist; otherwise the attempt moves to terminating
// and is named in the one StopRun the transaction writes for its worker,
// which the worker answers with each attempt's exit record (every instance
// is told of the StopRun once the transaction commits). A pending or reserved
// row ends stopped at once: no Run of it was written, so no Job of it exists.
// A started row that no worker holds yet (one an execution-controller of an
// earlier version started itself) moves to terminating; the pass that claims
// such rows (workerreports.Service.ClaimEarlierAttempts) then writes its
// worker a Claim and a Stop of it. Each attempt the cancel names is answered
// too: a row that has ended has its last report sent again; an attempt with
// no row, of a tenant that has a worker, has its record rebuilt terminating
// on that worker, with the task's timeout the cancel names and a start-by
// time the start timeout after the rebuild (the latest a Run of it written
// before could let the worker create its Job), and is named in the StopRun,
// so it is reported stopped once the worker answers, or once its worker
// stays offline past the moment no pod of it can run; one with no row, of a
// tenant with no worker, is stored stopped and reported stopped. Each
// attempt reported stopped is counted once the transaction commits.
type RunCancelledHandler struct {
	metrics      ports.StopMetrics
	intents      ports.IntentNotifier
	startTimeout time.Duration
	logger       *slog.Logger
	now          func() time.Time
}

// NewRunCancelledHandler constructs the handler; intents tells every
// instance of a StopRun once its transaction commits (nil tells none: the
// instance that holds the worker's lease still sends it at its next heartbeat
// interval), and startTimeout is the start timeout a launch gives a Run.
func NewRunCancelledHandler(metrics ports.StopMetrics, logger *slog.Logger, intents ports.IntentNotifier,
	startTimeout time.Duration) *RunCancelledHandler {
	return &RunCancelledHandler{metrics: metrics, intents: intents, startTimeout: startTimeout, logger: logger, now: time.Now}
}

// Handle applies one run.cancelled:v1 message inside u's transaction; the
// caller commits. msgProcID is the dedup row's id, kept on a row the cancel
// creates for provenance.
func (h *RunCancelledHandler) Handle(ctx context.Context, u uow.UnitOfWork, evt events.RunCancelled, msgProcID uuid.UUID) error {
	fence := u.CancelledRunsRepo()
	if err := fence.HoldRunForFence(ctx, evt.RunID); err != nil {
		return err
	}
	if err := fence.Insert(ctx, evt.RunID); err != nil {
		return fmt.Errorf("fence run %s: %w", evt.RunID, err)
	}
	open, err := u.DeploymentsRepo().LockOpenOfRun(ctx, evt.RunID.String())
	if err != nil {
		return err
	}
	now := h.now()
	c := &cancelScope{stopRuns: map[workerconn.Identity][]uuid.UUID{}}
	stopped := map[attemptOf]bool{}
	for _, d := range open {
		if err := h.stopRow(ctx, u, c, d, now); err != nil {
			return err
		}
		stopped[attemptOf{d.Command().TaskID, d.Command().Attempt}] = true
	}
	var procID *uuid.UUID
	if msgProcID != uuid.Nil {
		procID = &msgProcID
	}
	for _, a := range evt.Attempts {
		if stopped[attemptOf{a.TaskID, a.Attempt}] {
			continue
		}
		cmd := command.DeployTask{TenantID: evt.TenantID, TaskID: a.TaskID, RunID: evt.RunID.String(), JobName: a.JobName,
			Attempt: a.Attempt, TimeoutSeconds: a.TimeoutSeconds}
		if err := h.stopNamed(ctx, u, c, cmd, procID, now); err != nil {
			return err
		}
	}
	if err := h.writeStopRuns(ctx, u, evt.RunID, c.stopRuns); err != nil {
		return err
	}
	h.logger.Info("Run cancelled — its work is stopped", "run_id", evt.RunID, "cancelled_by", evt.CancelledBy,
		"reason", evt.Reason, "open_rows", len(open), "named_attempts", len(evt.Attempts), "stop_runs", len(c.stopRuns))
	return nil
}

// cancelScope is what one cancel gathers as it stops the run's rows: by
// worker, the attempts its StopRun names.
type cancelScope struct {
	stopRuns map[workerconn.Identity][]uuid.UUID
}

// nameInStopRun names d, an attempt of the worker that awaits its exit
// record, in the StopRun of its worker.
func (c *cancelScope) nameInStopRun(d *model.Deployment) {
	id := workerconn.Identity{TenantID: d.TenantID(), WorkerID: d.WorkerID()}
	c.stopRuns[id] = append(c.stopRuns[id], d.ID())
}

// writeStopRuns writes the StopRun of run for each worker that runs an
// attempt the cancel stopped, and tells every instance of it once the
// transaction commits.
func (h *RunCancelledHandler) writeStopRuns(ctx context.Context, u uow.UnitOfWork, run uuid.UUID, stopRuns map[workerconn.Identity][]uuid.UUID) error {
	for id, attempts := range stopRuns {
		if err := u.WorkerIntentsRepo().AddStopRun(ctx, id, run, attempts); err != nil {
			return err
		}
		h.logger.Info("A StopRun is written for the worker", "run_id", run, "tenant", id.TenantID, "worker", id.WorkerID,
			"attempts", len(attempts))
		u.AfterCommit(func() { workerintents.Notify(h.intents, h.logger, id, workerconn.IntentKindStopRun) })
	}
	return nil
}

// attemptOf identifies one attempt of a task.
type attemptOf struct {
	taskID  string
	attempt int
}

// stopRow stops d, a locked row of the run, and saves it. An attempt handed
// to the worker is stopped through the worker (stopOnWorker). A row that
// awaits its launch (pending or reserved) ends stopped and is reported
// stopped: no Run of it was written, so no Job of it exists. A started row no
// worker holds yet moves to terminating; the pass that claims such rows asks
// the tenant's worker to stop it. A row that has ended has its last report
// sent again.
func (h *RunCancelledHandler) stopRow(ctx context.Context, u uow.UnitOfWork, c *cancelScope, d *model.Deployment, now time.Time) error {
	if !d.Status().InFlight() && d.Status() != model.StatusPending {
		if err := reports.Resend(ctx, u.OutboxRepo(), d); err != nil {
			return err
		}
		return u.DeploymentsRepo().Save(ctx, d)
	}
	if d.RunsOnWorker() {
		return h.stopOnWorker(ctx, u, c, d, now)
	}
	if !d.AwaitsLaunch() {
		if err := d.Stop(now); err != nil {
			return err
		}
		cmd := d.Command()
		h.logger.Info("A started attempt no worker holds yet is asked to stop — the tenant's worker is asked once it is claimed",
			"run_id", cmd.RunID, "task_id", cmd.TaskID, "attempt", cmd.Attempt, "job_name", d.JobName())
		return u.DeploymentsRepo().Save(ctx, d)
	}
	if err := d.StopBeforeLaunch(now); err != nil {
		return err
	}
	if err := reports.Write(ctx, u.OutboxRepo(), d, pkgmodel.AttemptStatusStopped, ""); err != nil {
		return err
	}
	u.AfterCommit(h.metrics.AttemptStopped)
	return u.DeploymentsRepo().Save(ctx, d)
}

// stopOnWorker stops d, an attempt handed to the worker, and saves it. A Run
// that was never sent is withdrawn, so it is never sent, and the attempt ends
// stopped and is reported stopped: no Job of it can exist. Any other attempt
// moves to terminating (one already terminating stays so) and is named in
// its worker's StopRun: its Run may have reached the worker, and the worker
// answers with its exit record once no pod of it can run.
func (h *RunCancelledHandler) stopOnWorker(ctx context.Context, u uow.UnitOfWork, c *cancelScope, d *model.Deployment, now time.Time) error {
	if d.AwaitsWorkerAcceptance() {
		withdrawn, err := u.WorkerIntentsRepo().WithdrawUnsentRun(ctx, d.ID(), pkgmodel.IntentWithdrawalReasonRunCancelled)
		if err != nil {
			return err
		}
		if withdrawn {
			if err := d.StopWithdrawn(now); err != nil {
				return err
			}
			if err := reports.Write(ctx, u.OutboxRepo(), d, pkgmodel.AttemptStatusStopped, ""); err != nil {
				return err
			}
			u.AfterCommit(h.metrics.AttemptStopped)
			return u.DeploymentsRepo().Save(ctx, d)
		}
	}
	if err := d.Stop(now); err != nil {
		return err
	}
	if d.AwaitingResult() && d.ExitDigest() == "" {
		c.nameInStopRun(d)
	}
	return u.DeploymentsRepo().Save(ctx, d)
}

// stopNamed answers an attempt the cancel names that is not among the run's
// open rows. A row of it that has ended has its last report sent again. With
// no row and a worker of the tenant, its record is rebuilt terminating on
// that worker and named in the worker's StopRun, since the worker may hold a
// Job of it whose record was lost: the worker's answer settles it, or the
// offline settle once its worker stays offline until no pod of it can run;
// with no row and no worker, the attempt is stored stopped and reported
// stopped. A row of the attempt another transaction stores meanwhile is
// stopped as a row of the run.
func (h *RunCancelledHandler) stopNamed(ctx context.Context, u uow.UnitOfWork, c *cancelScope, cmd command.DeployTask, procID *uuid.UUID, now time.Time) error {
	repo := u.DeploymentsRepo()
	held, found, err := repo.LoadByTaskAttempt(ctx, cmd.TaskID, cmd.Attempt)
	if err != nil {
		return err
	}
	if found {
		return h.stopRow(ctx, u, c, held, now)
	}
	worker, hasWorker, err := u.WorkerIntentsRepo().WorkerOf(ctx, cmd.TenantID)
	if err != nil {
		return err
	}
	if hasWorker {
		return h.askWorkerToStop(ctx, u, c, model.NewStoppingOnWorker(cmd, procID, worker, now, h.startTimeout), now)
	}
	d := model.NewStoppedDeployment(cmd, procID, now)
	d.RecordReport(d.ReportOf(pkgmodel.AttemptStatusStopped, ""))
	added, err := repo.AddAttempt(ctx, d)
	if err != nil {
		return fmt.Errorf("add attempt %d of task %s: %w", cmd.Attempt, cmd.TaskID, err)
	}
	if !added {
		return h.stopStoredMeanwhile(ctx, u, c, cmd, now)
	}
	u.AfterCommit(h.metrics.AttemptStopped)
	return reports.Resend(ctx, u.OutboxRepo(), d)
}

// stopStoredMeanwhile stops, as a row of the run, the row of cmd's attempt
// another transaction stored while the cancel rebuilt it.
func (h *RunCancelledHandler) stopStoredMeanwhile(ctx context.Context, u uow.UnitOfWork, c *cancelScope, cmd command.DeployTask, now time.Time) error {
	held, found, err := u.DeploymentsRepo().LoadByTaskAttempt(ctx, cmd.TaskID, cmd.Attempt)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("attempt %d of task %s is stored, yet it cannot be loaded", cmd.Attempt, cmd.TaskID)
	}
	return h.stopRow(ctx, u, c, held, now)
}

// askWorkerToStop stores d, the rebuilt record of a named attempt asked to
// stop on its worker, and names it in the worker's StopRun. A row of the
// attempt another transaction stores meanwhile is stopped as a row of the run.
func (h *RunCancelledHandler) askWorkerToStop(ctx context.Context, u uow.UnitOfWork, c *cancelScope, d *model.Deployment, now time.Time) error {
	cmd := d.Command()
	added, err := u.DeploymentsRepo().AddAttempt(ctx, d)
	if err != nil {
		return fmt.Errorf("add attempt %d of task %s: %w", cmd.Attempt, cmd.TaskID, err)
	}
	if !added {
		return h.stopStoredMeanwhile(ctx, u, c, cmd, now)
	}
	h.logger.Info("A named attempt of a cancelled run has no record — the worker is asked to stop it",
		"run_id", cmd.RunID, "task_id", cmd.TaskID, "attempt", cmd.Attempt, "worker", d.WorkerID())
	c.nameInStopRun(d)
	return nil
}
