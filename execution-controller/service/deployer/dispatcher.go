// Package deployer holds the application service that drains the deployments
// command queue: it admits queued deployments within Job capacity and
// creates their K8s Jobs, and writes the report of a
// deployment that cannot be deployed. The observer follows each created Job to
// its end. It depends only on domain ports.
package deployer

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/reports"
	"github.com/carolsimone/continuo/execution-controller/service/validation"
	"github.com/carolsimone/continuo/execution-controller/service/workerjobs"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// RepoFactory builds a DeploymentRepository bound to a specific executor (the
// *sqlx.Tx the dispatcher opens per launch). Injecting it keeps the concrete
// Postgres adapter out of this package.
type RepoFactory func(exec outbox.Executor) repository.DeploymentRepository

// ValidationAggRepoFactory builds a ValidationAggregateRepository bound to the
// per-launch executor, mirroring RepoFactory so the concrete Postgres sentinel
// adapter stays out of this package.
type ValidationAggRepoFactory func(exec outbox.Executor) repository.ValidationAggregateRepository

// AdmissionRepoFactory builds an AdmissionRepository bound to the executor of a
// claim or launch transaction, keeping the concrete Postgres adapter out of
// this package.
type AdmissionRepoFactory func(exec outbox.Executor) repository.AdmissionRepository

// CancelledRepoFactory builds the run fence's repository bound to the
// executor of a launch transaction, keeping the concrete Postgres adapter out
// of this package.
type CancelledRepoFactory func(exec outbox.Executor) repository.CancelledRunsRepository

// DispatcherConfig groups the optional knobs.
type DispatcherConfig struct {
	Tick        time.Duration // fallback poll interval; default 5s
	BatchSize   int           // max deployments reserved per claim; default 50
	BackoffBase time.Duration // first retry delay; default 5s
	BackoffCap  time.Duration // max retry delay; default 2m
	// Waker wakes the dispatcher when a deployment is accepted or Job capacity
	// is released; Tick is then the fallback for retries coming due and for
	// notifications lost while the listener reconnects. Without a Waker the
	// dispatcher runs only on Tick.
	Waker outbox.Waker
	// ErrorMessageMaxLen truncates the error message reported for an attempt
	// whose Job could not be created; 0 keeps it whole.
	ErrorMessageMaxLen int
	// StopMetrics counts the attempts a launch reports stopped; nil counts
	// nothing.
	StopMetrics ports.StopMetrics
	// Terminator deletes the Job a launch of a fenced run's attempt adopted,
	// once the launch commits; nil leaves it to the observer, which deletes
	// the Job of a terminating deployment on its next observation of it.
	Terminator ports.JobTerminator
	// Worker hands every attempt of a task, a dbt task's or a Python
	// node's (model.GoesToWorker), to the tenant's worker; nil runs every
	// attempt on execution-controller's own Job path.
	Worker *WorkerPath
}

// IntentRepoFactory builds the worker intent repository bound to the
// executor of a launch transaction.
type IntentRepoFactory func(exec outbox.Executor) repository.WorkerIntentRepository

// WorkerPath is how a launch hands an attempt to the worker: Recipes writes
// its recipe, NewIntents the repository its Run intent is written to,
// Notifier tells every execution-controller instance of the intent once the
// launch commits, and StartTimeout, counted from the launch, is the latest
// time the worker may create the Job. Jobs hands over a schema Job's try
// that waited for its turn.
type WorkerPath struct {
	Recipes      ports.RecipeBuilder
	NewIntents   IntentRepoFactory
	Notifier     ports.IntentNotifier
	StartTimeout time.Duration
	Jobs         *workerjobs.Service
}

// Dispatcher admits deployments under a concurrency cap. The K8s deploy is a
// command effect kept off the outbox so every outbox Publisher stays a uniform
// marshal-and-XADD.
type Dispatcher struct {
	db            *sqlx.DB
	deployer      deploy.Deployer
	jobs          ports.JobLookup
	newRepo       RepoFactory
	newAggRepo    ValidationAggRepoFactory
	newAdmission  AdmissionRepoFactory
	newCancelled  CancelledRepoFactory
	waker         outbox.Waker
	stopMetrics   ports.StopMetrics
	terminator    ports.JobTerminator
	worker        *WorkerPath
	maxConcurrent int
	maxMessageLen int
	logger        *slog.Logger
	tick          time.Duration
	batchSize     int
	backoff       model.BackoffPolicy
	now           func() time.Time
}

// NewDispatcher builds a Dispatcher; jobs reads a Job from the Kubernetes API
// when the last try to create it failed without a sure answer, and before a
// fenced run's attempt is stopped, and newCancelled reads the run fence a
// launch checks under its row lock.
func NewDispatcher(
	db *sqlx.DB,
	deployer deploy.Deployer,
	jobs ports.JobLookup,
	newRepo RepoFactory,
	newAggRepo ValidationAggRepoFactory,
	newAdmission AdmissionRepoFactory,
	newCancelled CancelledRepoFactory,
	maxConcurrent int,
	logger *slog.Logger,
	cfg DispatcherConfig,
) *Dispatcher {
	if cfg.Tick == 0 {
		cfg.Tick = 5 * time.Second
	}
	if cfg.BatchSize == 0 {
		cfg.BatchSize = 50
	}
	if cfg.BackoffBase == 0 {
		cfg.BackoffBase = 5 * time.Second
	}
	if cfg.BackoffCap == 0 {
		cfg.BackoffCap = 2 * time.Minute
	}
	return &Dispatcher{
		db:            db,
		deployer:      deployer,
		jobs:          jobs,
		newRepo:       newRepo,
		newAggRepo:    newAggRepo,
		newAdmission:  newAdmission,
		newCancelled:  newCancelled,
		waker:         cfg.Waker,
		stopMetrics:   cfg.StopMetrics,
		terminator:    cfg.Terminator,
		worker:        cfg.Worker,
		maxConcurrent: maxConcurrent,
		maxMessageLen: cfg.ErrorMessageMaxLen,
		logger:        logger,
		tick:          cfg.Tick,
		batchSize:     cfg.BatchSize,
		backoff:       model.BackoffPolicy{Base: cfg.BackoffBase, Cap: cfg.BackoffCap},
		now:           time.Now,
	}
}

// Run admits deployments when it starts, on every wake and on every tick, until
// ctx is done.
func (d *Dispatcher) Run(ctx context.Context) error {
	ticker := time.NewTicker(d.tick)
	defer ticker.Stop()
	var wake <-chan struct{}
	if d.waker != nil {
		wake = d.waker.Wake()
	}
	d.logger.Info("Starting deploy dispatcher", "tick", d.tick, "max_concurrent", d.maxConcurrent)
	for {
		if err := d.ProcessBatch(ctx); err != nil && ctx.Err() == nil {
			d.logger.Error("Deploy dispatch failed", "error", err)
		}
		select {
		case <-ctx.Done():
			d.logger.Info("Deploy dispatcher stopped")
			return ctx.Err()
		case <-ticker.C:
		case <-wake:
		}
	}
}

// ProcessBatch claims free Job capacity for due deployments and launches each claimed
// deployment, repeating while a claim fills a whole batch. Exported for tests.
func (d *Dispatcher) ProcessBatch(ctx context.Context) error {
	for {
		ids, err := d.claim(ctx)
		if err != nil {
			return fmt.Errorf("claim deployments: %w", err)
		}
		var errs []error
		for _, id := range ids {
			if err := d.launch(ctx, id); err != nil {
				errs = append(errs, fmt.Errorf("launch deployment %s: %w", id, err))
			}
		}
		if len(errs) > 0 {
			return errors.Join(errs...)
		}
		if len(ids) < d.batchSize {
			return nil
		}
	}
}

// claim reserves Job capacity in one transaction: it locks the global capacity
// record, counts the deployments holding Job capacity, and reserves up to the
// headroom in fair order. Every dispatcher serialises on that lock, so together
// they never hold more than maxConcurrent deployments. The lock is released at
// commit, before any Job is created.
func (d *Dispatcher) claim(ctx context.Context) ([]uuid.UUID, error) {
	tx, err := d.db.BeginTxx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	adm := d.newAdmission(tx)
	if err := adm.LockScope(ctx, model.ScopeGlobal); err != nil {
		return nil, err
	}
	inFlight, err := adm.CountInFlight(ctx)
	if err != nil {
		return nil, err
	}
	n := model.Headroom(d.maxConcurrent, inFlight, d.batchSize)
	var ids []uuid.UUID
	if n > 0 {
		if ids, err = adm.ReserveNext(ctx, n); err != nil {
			return nil, err
		}
	} else {
		d.logger.Debug("Job capacity reached — deployments wait for capacity",
			"in_flight", inFlight, "max_concurrent", d.maxConcurrent)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit claim: %w", err)
	}
	return ids, nil
}

// launch creates the Job of one reserved deployment in its own transaction,
// so a failure on one deployment never rolls back another and the Kubernetes
// call holds only that row's lock. It returns nil when the deployment is no
// longer reserved or another launcher holds it. Job names are deterministic
// and an existing Job counts as created, so launching a deployment whose Job
// an interrupted launch already created is safe. A task's attempt whose run
// is fenced, read under the row lock, creates no Job (stopFenced). A fence
// taken while the launch holds the row waits for the row, and stops it and
// its Job once the launch commits.
func (d *Dispatcher) launch(ctx context.Context, id uuid.UUID) error {
	tx, err := d.db.BeginTxx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	dep, err := d.newAdmission(tx).LoadReserved(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	repo := d.newRepo(tx)
	outboxRepo := outbox.NewPostgresRepository(tx, "execution_outbox", d.logger)
	fenced, err := d.fenced(ctx, tx, dep)
	if err != nil {
		return err
	}
	effect := model.StopNone
	var handed *workerconn.Identity
	switch {
	case fenced:
		effect, err = d.stopFenced(ctx, repo, outboxRepo, dep)
	case dep.Mode().IsWorkerJob():
		handed, err = d.launchWorkerJob(ctx, repo, outboxRepo, d.newAggRepo(tx), d.worker, tx, dep)
	case d.goesToWorker(dep):
		handed, err = d.assignToWorker(ctx, repo, outboxRepo, d.worker.NewIntents(tx), dep)
	default:
		err = d.dispatchOne(ctx, repo, outboxRepo, d.newAggRepo(tx), dep)
	}
	if err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit launch: %w", err)
	}
	d.afterFencedLaunch(ctx, dep, effect)
	d.notifyWorker(ctx, handed)
	return nil
}

// goesToWorker reports whether dep's attempt runs through the worker: an
// attempt of a dbt task or of a Python node (model.GoesToWorker), when the
// dispatcher hands attempts to the worker.
func (d *Dispatcher) goesToWorker(dep *model.Deployment) bool {
	return d.worker != nil && dep.Mode() == model.ModeProduction && model.GoesToWorker(dep.Command())
}

// launchWorkerJob hands a reserved try of a schema Job to the tenant's
// worker (workerjobs.Service.Launch), in the launch's transaction.
func (d *Dispatcher) launchWorkerJob(ctx context.Context, repo repository.DeploymentRepository, outboxRepo outbox.Repository,
	aggRepo repository.ValidationAggregateRepository, worker *WorkerPath, tx outbox.Executor, dep *model.Deployment) (*workerconn.Identity, error) {
	if worker == nil || worker.Jobs == nil {
		return nil, fmt.Errorf("deployment %s is a %s try, and this dispatcher hands nothing to the worker", dep.ID(), dep.Mode())
	}
	return worker.Jobs.Launch(ctx, workerjobs.Store{Deployments: repo, Intents: worker.NewIntents(tx), Outbox: outboxRepo,
		Aggregates: aggRepo}, dep)
}

// assignToWorker hands a reserved attempt of a task to the tenant's worker, in the
// launch's transaction and with no call to the worker or to Kubernetes: it
// writes the attempt's recipe into a Run intent, with no number and a
// start-by time StartTimeout from now, and moves the row to starting. It
// returns the worker, to be notified once the transaction commits. A row
// whose command cannot be read fails at once, a tenant with no worker is a
// creation failure tried again with a growing wait (failing create_failed
// once its tries are spent), and a dispatch the recipe builder refuses for
// good fails at once, as a Job Kubernetes would refuse.
func (d *Dispatcher) assignToWorker(ctx context.Context, repo repository.DeploymentRepository, outboxRepo outbox.Repository,
	intents repository.WorkerIntentRepository, dep *model.Deployment) (*workerconn.Identity, error) {
	if !dep.IsDeployable() {
		return nil, d.failUndeployable(ctx, repo, outboxRepo, dep)
	}
	tenant := dep.TenantID()
	worker, found, err := intents.WorkerOf(ctx, tenant)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, d.failCreation(ctx, repo, outboxRepo, dep,
			fmt.Errorf("no worker of tenant %s is registered, and every task goes through the tenant's worker", tenant))
	}
	plan, err := d.worker.Recipes.TaskRecipe(dep.Command().ToJobSpec())
	if err == nil {
		if checkErr := plan.Check(); checkErr != nil {
			err = errors.Join(pkgevents.ErrPermanent, fmt.Errorf("the recipe names files it keeps nowhere: %w", checkErr))
		}
	}
	if err != nil {
		return nil, d.failCreation(ctx, repo, outboxRepo, dep, err)
	}
	startBy := d.now().Add(d.worker.StartTimeout)
	if err := dep.AssignToWorker(worker, startBy); err != nil {
		return nil, err
	}
	id := workerconn.Identity{TenantID: tenant, WorkerID: worker}
	if err := intents.AddRun(ctx, workerconn.RunIntent{Identity: id, Attempt: dep.ID(), StartBy: startBy,
		Recipe: plan.Recipe, Files: plan.Files}); err != nil {
		return nil, err
	}
	cmd := dep.Command()
	d.logger.Info("Attempt handed to the worker", "deployment_id", dep.ID(), "task_id", cmd.TaskID, "attempt", cmd.Attempt,
		"job_name", dep.JobName(), "tenant", tenant, "worker", worker, "start_by", startBy)
	return &id, repo.Save(ctx, dep)
}

// notifyWorker tells every execution-controller instance that the worker
// handed has a new intent; nothing happens when handed is nil. A failed
// notification is logged: the instance holding the worker's lease also
// sends unsent intents at every heartbeat interval.
func (d *Dispatcher) notifyWorker(ctx context.Context, handed *workerconn.Identity) {
	if handed == nil {
		return
	}
	if err := d.worker.Notifier.Notify(ctx, *handed); err != nil {
		d.logger.Warn("Notifying the worker's new intent failed — it is sent at the next heartbeat interval",
			"tenant", handed.TenantID, "worker", handed.WorkerID, "error", err)
	}
}

// failUndeployable fails, for good, a row whose job_params could not be
// read, and reports it from its recovered identity. The caller commits.
func (d *Dispatcher) failUndeployable(ctx context.Context, repo repository.DeploymentRepository, outboxRepo outbox.Repository, dep *model.Deployment) error {
	if _, err := dep.RegisterFailure(d.now(), true, "deployment job_params not deployable", d.backoff); err != nil {
		return err
	}
	dep.Observe(model.AttemptFacts{Reason: pkgmodel.FailureReasonMalformedDispatch,
		Message: "the dispatch's fields could not be read"})
	if err := d.reportCreationFailure(ctx, outboxRepo, dep); err != nil {
		return err
	}
	return repo.Save(ctx, dep)
}

// failCreation records that the attempt could not be started for cause: a
// permanent cause (wrapping events.ErrPermanent), or the last of the
// attempt's tries, fails it and reports it with the reason the cause names
// (creationFailureReason); another try waits with a growing delay.
func (d *Dispatcher) failCreation(ctx context.Context, repo repository.DeploymentRepository, outboxRepo outbox.Repository, dep *model.Deployment, cause error) error {
	permanent := errors.Is(cause, pkgevents.ErrPermanent)
	terminal, err := dep.RegisterFailure(d.now(), permanent, cause.Error(), d.backoff)
	if err != nil {
		return err
	}
	if !terminal {
		d.logger.Warn("The attempt could not be started — rescheduling",
			"deployment_id", dep.ID(), "retry_count", dep.RetryCount(), "next_attempt_at", dep.NextAttemptAt(), "error", cause)
		return repo.Save(ctx, dep)
	}
	reason := creationFailureReason(cause)
	dep.Observe(model.AttemptFacts{Reason: reason, Message: cause.Error()})
	d.logger.Error("The attempt could not be started", "deployment_id", dep.ID(), "failure_reason", reason, "cause", cause)
	if err := d.reportCreationFailure(ctx, outboxRepo, dep); err != nil {
		return err
	}
	return repo.Save(ctx, dep)
}

// afterFencedLaunch acts, once a fenced launch committed, on what its stop
// did: an attempt reported stopped is counted, and the Job an attempt adopted
// is deleted. A failed deletion is logged and left to the observer, which
// deletes the Job of a terminating deployment again on its next observation.
func (d *Dispatcher) afterFencedLaunch(ctx context.Context, dep *model.Deployment, effect model.StopEffect) {
	switch effect {
	case model.StopEnded:
		if d.stopMetrics != nil {
			d.stopMetrics.AttemptStopped()
		}
	case model.StopTerminate:
		if d.terminator == nil {
			return
		}
		if err := d.terminator.DeleteJob(ctx, dep.JobName()); err != nil {
			d.logger.Warn("Deleting the Job a cancelled run's attempt adopted failed — the observer deletes it again",
				"deployment_id", dep.ID(), "job_name", dep.JobName(), "error", err)
		}
	}
}

// fenced reports whether dep is a task's attempt whose run is fenced.
func (d *Dispatcher) fenced(ctx context.Context, tx outbox.Executor, dep *model.Deployment) (bool, error) {
	if dep.Mode() != model.ModeProduction {
		return false, nil
	}
	runID, err := uuid.Parse(dep.Command().RunID)
	if err != nil {
		return false, fmt.Errorf("deployment %s: run id %q: %w", dep.ID(), dep.Command().RunID, err)
	}
	fenced, err := d.newCancelled(tx).Exists(ctx, runID)
	if err != nil {
		return false, fmt.Errorf("read the fence of run %s: %w", runID, err)
	}
	return fenced, nil
}

// stopFenced stops a reserved attempt of a fenced run without creating its
// Job. The row records no Job, yet a launch lost before its commit may have
// created one, so the attempt's Job is read from the Kubernetes API first: a
// Job that exists is adopted and the row moves to terminating, its Job to be
// deleted once the launch commits and the attempt reported stopped by the
// observer once its pods are gone; with neither a Job nor an unfinished pod
// the row ends done with the outcome stopped and is reported stopped; an
// unfinished pod without its Job leaves the row reserved and unsaved while
// the pod can still run, and the fence that run-controller's next cancel sends stops
// it. A read that fails fails the launch, which leaves the row reserved.
func (d *Dispatcher) stopFenced(ctx context.Context, repo repository.DeploymentRepository, outboxRepo outbox.Repository, dep *model.Deployment) (model.StopEffect, error) {
	cmd := dep.Command()
	live, err := d.jobs.ObserveLive(ctx, dep.JobName())
	if err != nil {
		return model.StopNone, fmt.Errorf("read Job %s of a cancelled run's attempt: %w", dep.JobName(), err)
	}
	effect, err := dep.StopBeforeLaunch(d.now(), model.DecideFenced(live.RunsAttempt(cmd.TaskID, cmd.Attempt), live.HasUnfinishedPod()))
	if err != nil {
		return model.StopNone, err
	}
	logArgs := []any{"deployment_id", dep.ID(), "run_id", cmd.RunID, "task_id", cmd.TaskID, "attempt", cmd.Attempt,
		"job_name", dep.JobName()}
	switch effect {
	case model.StopEnded:
		if err := reports.Write(ctx, outboxRepo, dep, pkgmodel.AttemptStatusStopped, ""); err != nil {
			return model.StopNone, fmt.Errorf("report the stopped attempt: %w", err)
		}
		d.logger.Info("A reserved attempt of a cancelled run is stopped and creates no Job", logArgs...)
	case model.StopTerminate:
		d.logger.Warn("A reserved attempt of a cancelled run already has its Job — the Job is adopted and stopped", logArgs...)
	case model.StopAwaitPod:
		d.logger.Error("A reserved attempt of a cancelled run has no Job, but a pod of it has not finished — "+
			"nothing is reported until the pod is gone; run-controller asks again", logArgs...)
		return effect, nil
	}
	return effect, repo.Save(ctx, dep)
}

func (d *Dispatcher) dispatchOne(ctx context.Context, repo repository.DeploymentRepository, outboxRepo outbox.Repository, aggRepo repository.ValidationAggregateRepository, dep *model.Deployment) error {
	if dep.Mode() == model.ModeValidation {
		return d.dispatchValidation(ctx, repo, outboxRepo, aggRepo, dep)
	}
	if dep.Mode() == model.ModeSeedBuild {
		return d.dispatchSeedBuild(ctx, repo, outboxRepo, aggRepo, dep)
	}
	if dep.Mode() == model.ModeCompile {
		return d.dispatchCompile(ctx, repo, outboxRepo, aggRepo, dep)
	}

	now := d.now()

	// A row whose job_params could not be deserialized is unrunnable; fail it
	// permanently and report it from its recovered identity.
	if !dep.IsDeployable() {
		return d.failUndeployable(ctx, repo, outboxRepo, dep)
	}

	deployErr := d.deployer.Deploy(ctx, dep.Command().ToJobSpec())
	if deployErr == nil {
		if err := dep.MarkStarted(now); err != nil {
			return err
		}
		return repo.Save(ctx, dep)
	}

	permanent := errors.Is(deployErr, pkgevents.ErrPermanent)
	if !permanent && !dep.RetriesLeft() {
		// The last try failed without a sure answer, and Kubernetes may have
		// created the Job although its answer was lost: a live read decides
		// before the attempt is reported failed. While the Job cannot be read
		// nothing is saved, so the deployment stays reserved, as it was, until
		// the reconciler returns it to the queue and it is tried again.
		live, err := d.jobs.ObserveLive(ctx, dep.JobName())
		if err != nil {
			d.logger.Warn("The last creation try failed and the Job cannot be read — the deployment is tried again",
				"deployment_id", dep.ID(), "job_name", dep.JobName(), "cause", deployErr, "error", err)
			return fmt.Errorf("read Job %s after its last creation try failed: %w", dep.JobName(), err)
		}
		cmd := dep.Command()
		switch {
		case live.RunsAttempt(cmd.TaskID, cmd.Attempt):
			d.logger.Warn("The last creation try failed, yet the Job of the attempt exists — adopting it",
				"deployment_id", dep.ID(), "job_name", dep.JobName(), "cause", deployErr)
			if err := dep.MarkStarted(now); err != nil {
				return err
			}
			return repo.Save(ctx, dep)
		case live.JobPresent:
			deployErr = fmt.Errorf("%w: Job %s carries task %q attempt %q, not task %s attempt %d",
				errors.Join(deploy.ErrJobNameCollision, pkgevents.ErrPermanent), dep.JobName(),
				live.JobTaskID, live.JobAttempt, cmd.TaskID, cmd.Attempt)
			permanent = true
		}
	}
	terminal, err := dep.RegisterFailure(now, permanent, deployErr.Error(), d.backoff)
	if err != nil {
		return err
	}
	if terminal {
		reason := creationFailureReason(deployErr)
		dep.Observe(model.AttemptFacts{Reason: reason, Message: deployErr.Error()})
		d.logger.Error("Deploy terminal failure", "deployment_id", dep.ID(), "failure_reason", reason, "cause", deployErr)
		if err := d.reportCreationFailure(ctx, outboxRepo, dep); err != nil {
			return err
		}
	} else {
		d.logger.Warn("Deploy transient failure — rescheduling",
			"deployment_id", dep.ID(), "retry_count", dep.RetryCount(), "next_attempt_at", dep.NextAttemptAt(), "error", deployErr)
	}
	return repo.Save(ctx, dep)
}

// dispatchValidation handles a mode=validation row. On success it marks the row
// started; the observer follows the Job, and once its attempt ends records the
// per-node outcome ("ok"/"failed") via outcomes.Recorder, which then triggers
// the aggregate emit. A validation row that cannot be dispatched
// (not deployable, or a permanent pre-deploy deployer error) is failed terminally
// here via FailValidation — which sets a "failed" outcome on a reserved row whose
// Job was never created — and we then settle the node: its blocked descendants
// are skipped and the per-release aggregate is emitted (under the advisory lock),
// so a release whose node fails at dispatch never strands its downstream rows in
// "blocked" and still announces its (failed) result.
func (d *Dispatcher) dispatchValidation(ctx context.Context, repo repository.DeploymentRepository, outboxRepo outbox.Repository, aggRepo repository.ValidationAggregateRepository, dep *model.Deployment) error {
	now := d.now()

	if !dep.IsDeployable() {
		if err := dep.FailValidation("validation deployment not deployable", now); err != nil {
			return err
		}
		// Persist outcome='failed' BEFORE the aggregate gate. The gate reads
		// PendingValidationCount and must see this node as terminal (its own
		// uncommitted write is visible within this transaction); otherwise it
		// counts the row as still pending, skips the emission, and no later
		// terminal observation will re-run the gate for this release.
		if err := repo.Save(ctx, dep); err != nil {
			return err
		}
		return d.settleFailedValidation(ctx, repo, outboxRepo, aggRepo, dep, now)
	}

	deployErr := d.deployer.DeployValidation(ctx, dep.ValidationCommand().ToValidationJobSpec())
	if deployErr == nil {
		if err := dep.MarkStarted(now); err != nil {
			return err
		}
		return repo.Save(ctx, dep)
	}

	permanent := errors.Is(deployErr, pkgevents.ErrPermanent)
	terminal, err := dep.RegisterFailure(now, permanent, deployErr.Error(), d.backoff)
	if err != nil {
		return err
	}
	if terminal {
		d.logger.Error("Validation deploy terminal failure",
			"deployment_id", dep.ID(), "release_id", dep.ReleaseID(), "node_id", dep.NodeID(), "cause", deployErr)
		if err := dep.FailValidation(deployErr.Error(), now); err != nil {
			return err
		}
		// Persist outcome='failed' BEFORE the aggregate gate so PendingValidationCount
		// sees this node as terminal (see the not-deployable branch above).
		if err := repo.Save(ctx, dep); err != nil {
			return err
		}
		return d.settleFailedValidation(ctx, repo, outboxRepo, aggRepo, dep, now)
	}
	d.logger.Warn("Validation deploy transient failure — rescheduling",
		"deployment_id", dep.ID(), "retry_count", dep.RetryCount(), "next_attempt_at", dep.NextAttemptAt(), "error", deployErr)
	return repo.Save(ctx, dep)
}

// settleFailedValidation settles a validation node that failed AT dispatch: it
// runs the shared per-release gating-propagation + aggregate-emit gate under the
// per-release advisory lock so the failed node's blocked descendants are skipped
// and the aggregate can fire. The logic lives in service/validation so the
// observer's outcomes.Recorder runs the identical gate under its own
// Unit-of-Work when it settles a node after dispatch. The failed node's own
// outcome is already persisted before this call; "failed" drives the transitive
// skip of its blocked downstreams.
func (d *Dispatcher) settleFailedValidation(ctx context.Context, repo repository.DeploymentRepository, outboxRepo outbox.Repository, aggRepo repository.ValidationAggregateRepository, dep *model.Deployment, now time.Time) error {
	return validation.SettleNodeTerminal(
		ctx, repo, outboxRepo, aggRepo, validation.DedupNamespace,
		dep.ReleaseID(), dep.NodeID(), "failed", now)
}

// dispatchSeedBuild handles a mode=seed_build row. It is structurally identical
// to dispatchValidation: on success it marks the row started, and the observer
// follows the seed-build Job; on terminal failure it fails the row and settles
// the per-release seed-build aggregate. Seeds are flat roots with no blocked downstreams so
// SettleSeedBuildNodeTerminal's propagateGating call is a no-op — but the
// aggregate gate still fires to emit seed.build.completed:v1.
func (d *Dispatcher) dispatchSeedBuild(ctx context.Context, repo repository.DeploymentRepository, outboxRepo outbox.Repository, aggRepo repository.ValidationAggregateRepository, dep *model.Deployment) error {
	now := d.now()

	if !dep.IsDeployable() {
		if err := dep.FailSeedBuild("seed-build deployment not deployable", now); err != nil {
			return err
		}
		// Persist outcome='failed' BEFORE the aggregate gate. The gate reads
		// PendingValidationCount and must see this node as terminal (its own
		// uncommitted write is visible within this transaction); otherwise it
		// counts the row as still pending, skips the emission, and no later
		// terminal observation will re-run the gate for this release.
		if err := repo.Save(ctx, dep); err != nil {
			return err
		}
		return d.settleFailedSeedBuild(ctx, repo, outboxRepo, aggRepo, dep, now)
	}

	deployErr := d.deployer.DeploySeedBuild(ctx, dep.ValidationCommand().ToValidationJobSpec())
	if deployErr == nil {
		if err := dep.MarkStarted(now); err != nil {
			return err
		}
		return repo.Save(ctx, dep)
	}

	permanent := errors.Is(deployErr, pkgevents.ErrPermanent)
	terminal, err := dep.RegisterFailure(now, permanent, deployErr.Error(), d.backoff)
	if err != nil {
		return err
	}
	if terminal {
		d.logger.Error("Seed-build deploy terminal failure",
			"deployment_id", dep.ID(), "release_id", dep.ReleaseID(), "node_id", dep.NodeID(), "cause", deployErr)
		if err := dep.FailSeedBuild(deployErr.Error(), now); err != nil {
			return err
		}
		// Persist outcome='failed' BEFORE the aggregate gate so PendingValidationCount
		// sees this node as terminal (see the not-deployable branch above).
		if err := repo.Save(ctx, dep); err != nil {
			return err
		}
		return d.settleFailedSeedBuild(ctx, repo, outboxRepo, aggRepo, dep, now)
	}
	d.logger.Warn("Seed-build deploy transient failure — rescheduling",
		"deployment_id", dep.ID(), "retry_count", dep.RetryCount(), "next_attempt_at", dep.NextAttemptAt(), "error", deployErr)
	return repo.Save(ctx, dep)
}

// settleFailedSeedBuild settles a seed-build node that failed AT dispatch: it
// runs the per-release aggregate-emit gate under the per-release advisory lock
// so the aggregate can fire. Seeds are flat roots so propagateGating is a no-op,
// but the aggregate gate still emits seed.build.completed:v1 once all rows
// for the release are terminal. The failed node's own outcome is already
// persisted before this call.
func (d *Dispatcher) settleFailedSeedBuild(ctx context.Context, repo repository.DeploymentRepository, outboxRepo outbox.Repository, aggRepo repository.ValidationAggregateRepository, dep *model.Deployment, now time.Time) error {
	return validation.SettleSeedBuildNodeTerminal(
		ctx, repo, outboxRepo, aggRepo,
		dep.ReleaseID(), dep.NodeID(), "failed", now)
}

// dispatchCompile handles a mode=compile row. It is structurally identical to
// dispatchSeedBuild: on success it marks the row started, and the observer
// follows the compile Job; on terminal failure it fails the row and settles the
// per-release compile
// aggregate via SettleCompileNodeTerminal. Compile is a single root node (no
// in-leg upstreams) so the gating propagation in SettleCompileNodeTerminal is a
// no-op — but the aggregate gate fires and emits compile.completed:v1 via
// compileEmit (wired in A6/A7).
func (d *Dispatcher) dispatchCompile(ctx context.Context, repo repository.DeploymentRepository, outboxRepo outbox.Repository, aggRepo repository.ValidationAggregateRepository, dep *model.Deployment) error {
	now := d.now()

	if !dep.IsDeployable() {
		if err := dep.FailCompile("compile deployment not deployable", now); err != nil {
			return err
		}
		// Persist outcome='failed' BEFORE the aggregate gate. The gate reads
		// PendingValidationCount and must see this node as terminal (its own
		// uncommitted write is visible within this transaction); otherwise it
		// counts the row as still pending, skips the emission, and no later
		// terminal observation will re-run the gate for this release.
		if err := repo.Save(ctx, dep); err != nil {
			return err
		}
		return d.settleFailedCompile(ctx, repo, outboxRepo, aggRepo, dep, now)
	}

	deployErr := d.deployer.DeployCompile(ctx, dep.ValidationCommand().ToValidationJobSpec())
	if deployErr == nil {
		if err := dep.MarkStarted(now); err != nil {
			return err
		}
		return repo.Save(ctx, dep)
	}

	permanent := errors.Is(deployErr, pkgevents.ErrPermanent)
	terminal, err := dep.RegisterFailure(now, permanent, deployErr.Error(), d.backoff)
	if err != nil {
		return err
	}
	if terminal {
		d.logger.Error("Compile deploy terminal failure",
			"deployment_id", dep.ID(), "release_id", dep.ReleaseID(), "node_id", dep.NodeID(), "cause", deployErr)
		if err := dep.FailCompile(deployErr.Error(), now); err != nil {
			return err
		}
		// Persist outcome='failed' BEFORE the aggregate gate so PendingValidationCount
		// sees this node as terminal (see the not-deployable branch above).
		if err := repo.Save(ctx, dep); err != nil {
			return err
		}
		return d.settleFailedCompile(ctx, repo, outboxRepo, aggRepo, dep, now)
	}
	d.logger.Warn("Compile deploy transient failure — rescheduling",
		"deployment_id", dep.ID(), "retry_count", dep.RetryCount(), "next_attempt_at", dep.NextAttemptAt(), "error", deployErr)
	return repo.Save(ctx, dep)
}

// settleFailedCompile settles a compile node that failed AT dispatch: it runs
// the per-release aggregate-emit gate under the per-release advisory lock so the
// aggregate can fire. Compile is a single root node so propagateGating is a
// no-op, but the aggregate gate runs and emits compile.completed:v1 via
// SettleCompileNodeTerminal. The failed node's own outcome is already
// persisted before this call.
func (d *Dispatcher) settleFailedCompile(ctx context.Context, repo repository.DeploymentRepository, outboxRepo outbox.Repository, aggRepo repository.ValidationAggregateRepository, dep *model.Deployment, now time.Time) error {
	return validation.SettleCompileNodeTerminal(
		ctx, repo, outboxRepo, aggRepo,
		dep.ReleaseID(), dep.NodeID(), "failed", now)
}

// creationFailureReason is why the Job of a production attempt could not be
// created: the dispatch cannot run (a name another task's or attempt's Job
// holds, an undeclared or unknown-external node type, or another field), or Kubernetes
// refused the Job on every try.
func creationFailureReason(err error) pkgmodel.FailureReason {
	switch {
	case errors.Is(err, deploy.ErrJobNameCollision):
		return pkgmodel.FailureReasonJobNameCollision
	case errors.Is(err, deploy.ErrInvalidNodeType):
		return pkgmodel.FailureReasonInvalidNodeType
	case errors.Is(err, pkgevents.ErrPermanent):
		return pkgmodel.FailureReasonMalformedDispatch
	}
	return pkgmodel.FailureReasonCreateFailed
}

// reportCreationFailure reports a production attempt whose Job could not
// be created as failed, with the reason recorded in its facts and its message
// cut to ErrorMessageMaxLen; run-controller decides whether the task runs again. The
// caller saves dep.
func (d *Dispatcher) reportCreationFailure(ctx context.Context, outboxRepo outbox.Repository, dep *model.Deployment) error {
	message := reports.TruncateMessage(dep.Facts().Message, d.maxMessageLen)
	if err := reports.Write(ctx, outboxRepo, dep, pkgmodel.AttemptStatusFailed, message); err != nil {
		return fmt.Errorf("report the failed attempt: %w", err)
	}
	return nil
}
