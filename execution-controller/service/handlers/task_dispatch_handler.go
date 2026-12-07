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
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/reports"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/google/uuid"
)

// TaskDispatchHandler accepts each attempt of a task once. A dispatch of an
// attempt it holds is answered with the attempt's last report; a dispatch of
// an attempt older than one it holds creates nothing; a dispatch that cannot
// run is recorded failed; a dispatch whose Job exists without a record has
// its record rebuilt; a new dispatch run-controller still knows as dispatched is
// queued for its Job; and an attempt run-controller knows as acknowledged that it
// holds no trace of, neither a record nor a Job nor a pod the cache or a live
// read of the API shows, is reported attempt_lost. A dispatch of a fenced run
// (one run-controller cancelled) that is not held creates no Job: the attempt is
// stored stopped, or, when its Job exists, adopted to be stopped. A full
// refresh whose dbt-commands block defines no full refresh command for its
// node type is recorded failed before any Job is made, but only once neither
// the cache nor a live read shows a Job or an unfinished pod of the attempt:
// one made while the block defined the command is adopted or awaited like
// any other. A dispatch that may store an attempt takes its run's lock shared
// before it reads the fence, so a fence being written is waited for and met,
// and a fence written after sees the attempt. Each attempt stored stopped is
// counted once the transaction commits. On an install that gives seed tasks
// the seed load macro (a Trino warehouse), every attempt that loads a seed is
// stored marked for it (model.MarkSeedLoadMacro). A question about an
// acknowledged attempt of the tenant's worker (model.GoesToWorker) with no
// record reads no Job from Kubernetes, since the Job is in the worker's
// cluster: its record is rebuilt waiting for the worker, a Claim of it is
// written for the tenant's worker in the same transaction, and the worker
// answers with what it holds of the attempt, or says it holds nothing (the
// attempt is then lost). A tenant with no worker has its attempt reported
// lost at once.
type TaskDispatchHandler struct {
	jobs          ports.JobCache
	lookup        ports.JobLookup
	commands      ports.CommandResolver
	metrics       ports.StopMetrics
	seedLoadMacro bool
	intents       ports.IntentNotifier
	logger        *slog.Logger
	now           func() time.Time
}

// TaskDispatchOption changes how NewTaskDispatchHandler builds the handler.
type TaskDispatchOption func(*TaskDispatchHandler)

// WithIntentNotifier tells every execution-controller instance of the Claim a
// dispatch wrote once its transaction commits, so the instance that holds the
// worker's lease sends it at once. Without it the instance sends the Claim at
// its next heartbeat interval.
func WithIntentNotifier(n ports.IntentNotifier) TaskDispatchOption {
	return func(h *TaskDispatchHandler) { h.intents = n }
}

// NewTaskDispatchHandler constructs the handler; jobs is the watch's cache,
// read for a Job of the attempt, lookup reads the Job from the Kubernetes
// API before an attempt is reported lost, commands tells whether the
// dbt-commands block of a full refresh's project defines its command, and
// seedLoadMacro is whether the install gives seed tasks the seed load macro.
func NewTaskDispatchHandler(jobs ports.JobCache, lookup ports.JobLookup, commands ports.CommandResolver, metrics ports.StopMetrics,
	seedLoadMacro bool, logger *slog.Logger, opts ...TaskDispatchOption) *TaskDispatchHandler {
	h := &TaskDispatchHandler{jobs: jobs, lookup: lookup, commands: commands, metrics: metrics, seedLoadMacro: seedLoadMacro,
		logger: logger, now: time.Now}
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
			return h.acceptFenced(ctx, u, cmd, procID, now)
		}
	}
	problem, message := model.DispatchProblem(cmd, evt.KnownStatus)
	refusal, refusalMessage := h.fullRefreshProblem(cmd)
	cached := h.jobs.Observe(cmd.JobName)

	action := model.DecideDispatch(found, laterHeld, problem, refusal, cached.RunsAttempt(cmd.TaskID, cmd.Attempt),
		cached.HasUnfinishedPod(), evt.KnownStatus)
	if action == model.ReportLost && model.GoesToWorker(cmd) {
		return h.claim(ctx, u, cmd, procID, evt.KnownStatus, now)
	}
	if action == model.ReportLost || (action == model.RefuseInvalid && problem == "") {
		// The cache can trail the API, so a Job or a pod it does not hold may
		// still run: the attempt is reported lost, or refused for a command
		// the configuration no longer defines, only once a live read finds
		// neither. A read that fails leaves the dispatch unanswered, and its
		// message is delivered again.
		live, err := h.lookup.ObserveLive(ctx, cmd.JobName)
		if err != nil {
			return fmt.Errorf("read Job %s of attempt %d of task %s: %w", cmd.JobName, cmd.Attempt, cmd.TaskID, err)
		}
		action = model.DecideDispatch(found, laterHeld, problem, refusal, live.RunsAttempt(cmd.TaskID, cmd.Attempt),
			live.HasUnfinishedPod(), evt.KnownStatus)
	}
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
	case model.AdoptJob:
		h.logger.Warn("No record of the attempt, but its Job exists — the record is rebuilt from it",
			"task_id", cmd.TaskID, "attempt", cmd.Attempt, "job_name", cmd.JobName)
		return h.add(ctx, u, model.NewAdoptedDeployment(cmd, procID, now), pkgmodel.AttemptStatusQueued, "")
	case model.CreateAttempt:
		return h.add(ctx, u, model.NewDeployment(cmd, procID, now), pkgmodel.AttemptStatusQueued, "")
	case model.AwaitUnfinishedPod:
		h.logger.Error("An attempt with no record and no Job has a pod that has not finished — "+
			"nothing is reported until the pod is gone; run-controller asks again",
			"task_id", cmd.TaskID, "attempt", cmd.Attempt, "job_name", cmd.JobName, "known_status", evt.KnownStatus)
		return nil
	case model.ReportLost:
		return h.reportLost(ctx, u, cmd, procID, evt.KnownStatus, now)
	}
	return fmt.Errorf("dispatch of attempt %d of task %s: no action %d", cmd.Attempt, cmd.TaskID, action)
}

// reportLost records an acknowledged attempt that execution-controller holds
// neither a record nor a Job of as failed attempt_lost, and reports it.
func (h *TaskDispatchHandler) reportLost(ctx context.Context, u uow.UnitOfWork, cmd command.DeployTask, procID *uuid.UUID,
	known pkgmodel.AttemptStatus, now time.Time) error {
	message := fmt.Sprintf("run-controller knows attempt %d as %s, and execution-controller holds neither its record nor its Job",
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
	d := model.NewClaimedDeployment(cmd, procID, workerID, now)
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
		u.AfterCommit(func() { h.notify(worker) })
	}
	return nil
}

// notify tells every instance that the worker has a new intent; a failure is
// logged, and the instance that holds the worker's lease sends the intent at
// its next heartbeat interval anyway.
func (h *TaskDispatchHandler) notify(worker workerconn.Identity) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := h.intents.Notify(ctx, worker); err != nil {
		h.logger.Warn("Telling the instances of a new Claim failed; the instance that holds the worker's lease sends it at its next heartbeat interval",
			"tenant", worker.TenantID, "worker", worker.WorkerID, "error", err)
	}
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
// attempt, and creates no Job for it. When a Job of the attempt exists (the
// cache, then a live read), its record is rebuilt and moved to terminating
// with the stop recorded: the observer deletes the Job and reports the
// attempt stopped once its pods are gone. With no Job but a pod of the
// attempt that has not finished (its Job was deleted with orphan
// propagation), nothing is written while the pod can still run; run-controller's next
// cancel names the attempt again. Otherwise the attempt is stored done with
// the outcome stopped and reported stopped.
func (h *TaskDispatchHandler) acceptFenced(ctx context.Context, u uow.UnitOfWork, cmd command.DeployTask, procID *uuid.UUID, now time.Time) error {
	job, obs, err := jobOfAttempt(ctx, h.jobs, h.lookup, cmd)
	if err != nil {
		return err
	}
	switch action := model.DecideFenced(job, obs.HasUnfinishedPod()); action {
	case model.StopAdopted:
		d, err := stoppedAdoption(cmd, procID, now)
		if err != nil {
			return err
		}
		h.logger.Info("A dispatch of a cancelled run found its Job — the Job is stopped",
			"run_id", cmd.RunID, "task_id", cmd.TaskID, "attempt", cmd.Attempt, "job_name", cmd.JobName)
		return h.add(ctx, u, d, pkgmodel.AttemptStatusQueued, "")
	case model.AwaitFencedPod:
		h.logger.Error("A dispatch of a cancelled run has no record and no Job, but a pod of it has not finished — "+
			"nothing is reported until the pod is gone; run-controller asks again",
			"run_id", cmd.RunID, "task_id", cmd.TaskID, "attempt", cmd.Attempt, "job_name", cmd.JobName)
		return nil
	case model.StoreStopped:
		h.logger.Info("A dispatch of a cancelled run is stored stopped and creates no Job",
			"run_id", cmd.RunID, "task_id", cmd.TaskID, "attempt", cmd.Attempt)
		return h.add(ctx, u, model.NewStoppedDeployment(cmd, procID, now), pkgmodel.AttemptStatusStopped, "")
	default:
		return fmt.Errorf("fenced dispatch of attempt %d of task %s: no action %d", cmd.Attempt, cmd.TaskID, action)
	}
}

// stoppedAdoption is the record of cmd's attempt rebuilt from the command for
// its existing Job, with the stop recorded at now: it is terminating, so the
// observer deletes the Job and reports the attempt stopped once its pods are
// gone.
func stoppedAdoption(cmd command.DeployTask, procID *uuid.UUID, now time.Time) (*model.Deployment, error) {
	d := model.NewAdoptedDeployment(cmd, procID, now)
	if _, err := d.Stop(now); err != nil {
		return nil, err
	}
	return d, nil
}

// jobOfAttempt reports whether a Job carrying cmd's task and attempt exists:
// the cache first, then, since the cache can trail the API, a live read. It
// returns the observation that decided: the cache's when it holds the Job,
// otherwise the live read's, whose pods are listed even when the Job is gone.
func jobOfAttempt(ctx context.Context, jobs ports.JobCache, lookup ports.JobLookup, cmd command.DeployTask) (bool, model.JobObservation, error) {
	if cached := jobs.Observe(cmd.JobName); cached.RunsAttempt(cmd.TaskID, cmd.Attempt) {
		return true, cached, nil
	}
	live, err := lookup.ObserveLive(ctx, cmd.JobName)
	if err != nil {
		return false, model.JobObservation{}, fmt.Errorf("read Job %s of attempt %d of task %s: %w", cmd.JobName, cmd.Attempt, cmd.TaskID, err)
	}
	return live.RunsAttempt(cmd.TaskID, cmd.Attempt), live, nil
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
