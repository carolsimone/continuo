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

// TaskDispatchHandler accepts each attempt of a task once. A dispatch of an
// attempt it holds is answered with the attempt's last report; a dispatch of
// an attempt older than one it holds creates nothing; a dispatch that cannot
// run is recorded failed; a new dispatch run-controller still knows as
// dispatched is queued for its Job; and an attempt run-controller knows as
// acknowledged, of which it holds no record, is claimed from the tenant's
// worker, which runs every Job: its record is rebuilt waiting for the worker,
// a Claim of it is written for the tenant's worker in the same transaction,
// and the worker answers with what it holds of the attempt, or says it holds
// nothing (the attempt is then lost, attempt_lost). A tenant with no worker
// has its attempt reported lost at once. A dispatch of a fenced run (one
// run-controller cancelled) that is not held writes no Run (acceptFenced). A full
// refresh whose dbt-commands block defines no full refresh command for its
// node type is recorded failed when run-controller knows it as dispatched. A
// dispatch that may store an attempt takes its run's lock shared before it
// reads the fence, so a fence being written is waited for and met, and a
// fence written after sees the attempt. Each attempt stored stopped is
// counted once the transaction commits. On an install that gives seed tasks
// the seed load macro (a Trino warehouse), every attempt that loads a seed is
// stored marked for it (model.MarkSeedLoadMacro). A record rebuilt for an
// attempt the worker may run (claimed, or asked to stop) gets the start-by
// time the start timeout after the rebuild: a Run of it written before the
// record was lost lets the worker create its Job until then at the latest.
type TaskDispatchHandler struct {
	commands      ports.CommandResolver
	metrics       ports.StopMetrics
	seedLoadMacro bool
	startTimeout  time.Duration
	intents       ports.IntentNotifier
	logger        *slog.Logger
	now           func() time.Time
}

// TaskDispatchOption changes how NewTaskDispatchHandler builds the handler.
type TaskDispatchOption func(*TaskDispatchHandler)

// WithIntentNotifier tells every execution-controller instance of the Claim
// or StopRun a dispatch wrote once its transaction commits, so the instance
// that holds the worker's lease sends it at once. Without it the instance
// sends it at its next heartbeat interval.
func WithIntentNotifier(n ports.IntentNotifier) TaskDispatchOption {
	return func(h *TaskDispatchHandler) { h.intents = n }
}

// NewTaskDispatchHandler constructs the handler; commands tells whether the
// dbt-commands block of a full refresh's project defines its command,
// seedLoadMacro is whether the install gives seed tasks the seed load macro,
// and startTimeout is the start timeout a launch gives a Run.
func NewTaskDispatchHandler(commands ports.CommandResolver, metrics ports.StopMetrics,
	seedLoadMacro bool, startTimeout time.Duration, logger *slog.Logger, opts ...TaskDispatchOption) *TaskDispatchHandler {
	h := &TaskDispatchHandler{commands: commands, metrics: metrics, seedLoadMacro: seedLoadMacro,
		startTimeout: startTimeout, logger: logger, now: time.Now}
	for _, o := range opts {
		o(h)
	}
	return h
}

// Handle applies one task.dispatch:v1 message inside u's transaction; the
// caller commits. msgProcID is the dedup row's id, kept on the deployment for
// provenance.
func (h *TaskDispatchHandler) Handle(ctx context.Context, u uow.UnitOfWork, evt events.TaskDispatch, msgProcID uuid.UUID) error {
	cmd := model.MarkSeedLoadMacro(evt.Command(), h.seedLoadMacro)
	repo := u.DeploymentsRepo()
	held, found, err := repo.LoadByTaskAttempt(ctx, cmd.TaskID, cmd.Attempt)
	if err != nil {
		return err
	}
	laterHeld := false
	if !found {
		if laterHeld, err = repo.HasAttemptAfter(ctx, cmd.TaskID, cmd.Attempt); err != nil {
			return err
		}
	}
	var procID *uuid.UUID
	if msgProcID != uuid.Nil {
		procID = &msgProcID
	}
	now := h.now()
	if !found && !laterHeld {
		fence := u.CancelledRunsRepo()
		if err := fence.HoldRunForDispatch(ctx, evt.RunID); err != nil {
			return err
		}
		fenced, err := fence.Exists(ctx, evt.RunID)
		if err != nil {
			return fmt.Errorf("read the fence of run %s: %w", evt.RunID, err)
		}
		if fenced {
			return h.acceptFenced(ctx, u, evt, cmd, procID, now)
		}
	}
	problem, message := model.DispatchProblem(cmd, evt.KnownStatus)
	refusal, refusalMessage := h.fullRefreshProblem(cmd)
	action := model.DecideDispatch(found, laterHeld, problem, refusal, evt.KnownStatus)
	switch action {
	case model.ResendReport:
		if err := reports.Resend(ctx, u.OutboxRepo(), held); err != nil {
			return err
		}
		return repo.Save(ctx, held)
	case model.IgnoreOlder:
		h.logger.Info("A later attempt of the task is held — the dispatch creates nothing",
			"task_id", cmd.TaskID, "attempt", cmd.Attempt)
		return nil
	case model.RefuseInvalid:
		if problem == "" {
			// The command can run; the dbt-commands configuration refuses it.
			problem, message = refusal, refusalMessage
		}
		return h.add(ctx, u, model.NewRefusedDeployment(cmd, procID, problem, message, now), pkgmodel.AttemptStatusFailed, message)
	case model.CreateAttempt:
		return h.add(ctx, u, model.NewDeployment(cmd, procID, now), pkgmodel.AttemptStatusQueued, "")
	case model.ClaimFromWorker:
		return h.claim(ctx, u, cmd, procID, evt.KnownStatus, now)
	}
	return fmt.Errorf("dispatch of attempt %d of task %s: no action %d", cmd.Attempt, cmd.TaskID, action)
}

// reportLost records an acknowledged attempt that execution-controller holds
// no record of, of a tenant with no worker, as failed attempt_lost, and
// reports it.
func (h *TaskDispatchHandler) reportLost(ctx context.Context, u uow.UnitOfWork, cmd command.DeployTask, procID *uuid.UUID,
	known pkgmodel.AttemptStatus, now time.Time) error {
	message := fmt.Sprintf("run-controller knows attempt %d as %s, and execution-controller holds no record of it and its tenant no worker",
		cmd.Attempt, known)
	h.logger.Error("An acknowledged attempt is lost", "task_id", cmd.TaskID, "attempt", cmd.Attempt, "known_status", known)
	return h.add(ctx, u, model.NewRefusedDeployment(cmd, procID, pkgmodel.FailureReasonAttemptLost, message, now), pkgmodel.AttemptStatusFailed, message)
}

// claim answers a question about an acknowledged attempt of the worker that
// execution-controller holds no record of: the record is rebuilt waiting for
// the tenant's worker, and a Claim of the attempt is written for that worker in
// the same transaction, answered with the attempt's progress and exit record or
// with the word that the worker holds none. A tenant with no worker has no
// attempt to claim, so the attempt is lost.
func (h *TaskDispatchHandler) claim(ctx context.Context, u uow.UnitOfWork, cmd command.DeployTask, procID *uuid.UUID,
	known pkgmodel.AttemptStatus, now time.Time) error {
	intents := u.WorkerIntentsRepo()
	workerID, found, err := intents.WorkerOf(ctx, cmd.TenantID)
	if err != nil {
		return err
	}
	if !found {
		return h.reportLost(ctx, u, cmd, procID, known, now)
	}
	d := model.NewClaimedDeployment(cmd, procID, workerID, now, now.Add(h.startTimeout))
	added, err := h.store(ctx, u, d, pkgmodel.AttemptStatusQueued, "")
	if err != nil || !added {
		return err
	}
	worker := workerconn.Identity{TenantID: d.TenantID(), WorkerID: workerID}
	if err := intents.AddClaim(ctx, worker, d.ID()); err != nil {
		return err
	}
	h.logger.Warn("No record of an acknowledged attempt of the worker — the worker is asked what it holds of it",
		"task_id", cmd.TaskID, "attempt", cmd.Attempt, "worker", workerID)
	if h.intents != nil {
		u.AfterCommit(func() { workerintents.Notify(h.intents, h.logger, worker, workerconn.IntentKindClaim) })
	}
	return nil
}

// fullRefreshProblem returns the reason and message of a full refresh whose
// dbt-commands block defines no full refresh command for its node type, which
// no Job could ever run; an empty reason for any other dispatch.
func (h *TaskDispatchHandler) fullRefreshProblem(cmd command.DeployTask) (pkgmodel.FailureReason, string) {
	nodeType := pkgmodel.NodeType(cmd.NodeType)
	if pkgmodel.Operation(cmd.Operation) != pkgmodel.OperationFullRefresh || !nodeType.SupportsFullRefresh() {
		return "", ""
	}
	block, defined := h.commands.FullRefreshBlock(cmd.ProjectName, nodeType)
	if defined {
		return "", ""
	}
	return model.FullRefreshUndefined(nodeType, block)
}

// acceptFenced answers a dispatch of a fenced run that holds no record of the
// attempt. An attempt run-controller knows as acknowledged (queued or
// running), of a tenant with a worker, may run on that worker, its record
// lost: the worker is asked to stop it (askWorkerToStop). Any other is stored
// done with the outcome stopped and reported stopped: one known as dispatched
// had no Run written, one of a tenant with no worker had no worker to run it,
// and one known in any other status was never acknowledged.
func (h *TaskDispatchHandler) acceptFenced(ctx context.Context, u uow.UnitOfWork, evt events.TaskDispatch, cmd command.DeployTask,
	procID *uuid.UUID, now time.Time) error {
	if model.Acknowledged(evt.KnownStatus) {
		worker, hasWorker, err := u.WorkerIntentsRepo().WorkerOf(ctx, cmd.TenantID)
		if err != nil {
			return err
		}
		if hasWorker {
			return h.askWorkerToStop(ctx, u, evt.RunID, model.NewStoppingOnWorker(cmd, procID, worker, now, now.Add(h.startTimeout)))
		}
	}
	h.logger.Info("A dispatch of a cancelled run is stored stopped and creates no Job",
		"run_id", cmd.RunID, "task_id", cmd.TaskID, "attempt", cmd.Attempt)
	return h.add(ctx, u, model.NewStoppedDeployment(cmd, procID, now), pkgmodel.AttemptStatusStopped, "")
}

// askWorkerToStop stores d, the rebuilt record of an acknowledged attempt of a
// fenced run, terminating on its worker, reports it queued, and names it in
// the worker's StopRun of run in the same transaction. Only the worker's
// answer, its exit record or the word that it holds no Job of the attempt,
// settles it. A record of the attempt stored meanwhile is answered instead.
func (h *TaskDispatchHandler) askWorkerToStop(ctx context.Context, u uow.UnitOfWork, run uuid.UUID, d *model.Deployment) error {
	added, err := h.store(ctx, u, d, pkgmodel.AttemptStatusQueued, "")
	if err != nil || !added {
		return err
	}
	cmd := d.Command()
	worker := workerconn.Identity{TenantID: d.TenantID(), WorkerID: d.WorkerID()}
	if err := u.WorkerIntentsRepo().AddStopRun(ctx, worker, run, []uuid.UUID{d.ID()}); err != nil {
		return err
	}
	h.logger.Warn("No record of an acknowledged attempt of a cancelled run — its worker is asked to stop it",
		"run_id", cmd.RunID, "task_id", cmd.TaskID, "attempt", cmd.Attempt, "worker", d.WorkerID())
	if h.intents != nil {
		u.AfterCommit(func() { workerintents.Notify(h.intents, h.logger, worker, workerconn.IntentKindStopRun) })
	}
	return nil
}

// add stores d, the record of a new attempt, with its first report, and
// writes the report; a first report of stopped is counted once the
// transaction commits. A record of the attempt stored meanwhile (another
// replica's delivery of the same attempt) is answered instead.
func (h *TaskDispatchHandler) add(ctx context.Context, u uow.UnitOfWork, d *model.Deployment, status pkgmodel.AttemptStatus, message string) error {
	_, err := h.store(ctx, u, d, status, message)
	return err
}

// store is add, and reports whether d was stored: false when a record of the
// attempt was stored meanwhile and its report is sent again instead.
func (h *TaskDispatchHandler) store(ctx context.Context, u uow.UnitOfWork, d *model.Deployment, status pkgmodel.AttemptStatus, message string) (bool, error) {
	d.RecordReport(d.ReportOf(status, message))
	added, err := u.DeploymentsRepo().AddAttempt(ctx, d)
	if err != nil {
		return false, fmt.Errorf("add attempt %d of task %s: %w", d.Command().Attempt, d.Command().TaskID, err)
	}
	if !added {
		held, found, err := u.DeploymentsRepo().LoadByTaskAttempt(ctx, d.Command().TaskID, d.Command().Attempt)
		if err != nil {
			return false, err
		}
		if !found {
			return false, fmt.Errorf("attempt %d of task %s is stored, yet it cannot be loaded", d.Command().Attempt, d.Command().TaskID)
		}
		return false, reports.Resend(ctx, u.OutboxRepo(), held)
	}
	if status == pkgmodel.AttemptStatusStopped {
		u.AfterCommit(h.metrics.AttemptStopped)
	}
	return true, reports.Resend(ctx, u.OutboxRepo(), d)
}
