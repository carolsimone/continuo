// Package deployer holds the application service that drains the deployments
// command queue: it admits queued deployments within Job capacity and hands
// each to the tenant's worker (a task's attempt, a release check leg's node,
// a schema Job's or a dependents drop's try), and writes the report of a
// deployment that cannot be deployed. It depends only on domain ports.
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
	// Worker hands every Job the dispatcher launches to the tenant's worker: a
	// task's attempt, a release check leg's node and a try of a schema Job or
	// a dependents drop. With nil, every launch fails.
	Worker *WorkerPath
	// TenantJobShares is each tenant's Job share: the most Jobs it may hold at
	// once by its own setting. A tenant it does not name gets the Job capacity
	// of the whole install (maxConcurrent).
	TenantJobShares map[string]int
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

// Dispatcher admits deployments within the install's Job capacity and each
// tenant's own, serving the tenants in turn, and hands each to the tenant's
// worker.
type Dispatcher struct {
	db            *sqlx.DB
	newRepo       RepoFactory
	newAggRepo    ValidationAggRepoFactory
	newAdmission  AdmissionRepoFactory
	newCancelled  CancelledRepoFactory
	waker         outbox.Waker
	stopMetrics   ports.StopMetrics
	worker        *WorkerPath
	maxConcurrent int
	shares        model.JobShares
	maxMessageLen int
	logger        *slog.Logger
	tick          time.Duration
	batchSize     int
	backoff       model.BackoffPolicy
	now           func() time.Time
}

// NewDispatcher builds a Dispatcher; newCancelled reads the run fence a
// launch checks under its row lock.
func NewDispatcher(
	db *sqlx.DB,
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
		newRepo:       newRepo,
		newAggRepo:    newAggRepo,
		newAdmission:  newAdmission,
		newCancelled:  newCancelled,
		waker:         cfg.Waker,
		stopMetrics:   cfg.StopMetrics,
		worker:        cfg.Worker,
		maxConcurrent: maxConcurrent,
		shares:        model.NewJobShares(cfg.TenantJobShares, maxConcurrent),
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
// record, counts the deployments each tenant holds, reads the Job capacity
// each tenant's worker offers, and reserves up to the install's headroom, no
// tenant past its own room (model.PlanClaim), serving the tenants in turn.
// Every dispatcher serialises on that lock, so together they never hold more
// than maxConcurrent deployments, nor a tenant more than its Job capacity. The
// lock is released at commit, before any deployment is handed to the worker.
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
	held, err := adm.HeldByTenant(ctx)
	if err != nil {
		return nil, err
	}
	offers, err := adm.WorkerOffers(ctx)
	if err != nil {
		return nil, err
	}
	rooms := model.PlanClaim(d.shares, held, offers)
	n := model.Headroom(d.maxConcurrent, rooms.Held(), d.batchSize)
	var ids []uuid.UUID
	if n > 0 {
		if ids, err = adm.ReserveNext(ctx, n, rooms); err != nil {
			return nil, err
		}
	} else {
		d.logger.Debug("Job capacity reached — deployments wait for capacity",
			"in_flight", rooms.Held(), "max_concurrent", d.maxConcurrent)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit claim: %w", err)
	}
	return ids, nil
}

// launch hands one reserved deployment to the tenant's worker in its own
// transaction, so a failure on one deployment never rolls back another and
// the work holds only that row's lock. It returns nil when the deployment is
// no longer reserved or another launcher holds it. A task's attempt whose run
// is fenced, read under the row lock, is stopped and handed to no worker
// (stopFenced). A fence taken while the launch holds the row waits for the
// row, and stops the attempt through its worker once the launch commits.
func (d *Dispatcher) launch(ctx context.Context, id uuid.UUID) error {
	if d.worker == nil {
		return fmt.Errorf("deployment %s: this dispatcher hands nothing to the worker", id)
	}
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
	stopped := false
	var handed *workerconn.Identity
	switch {
	case fenced:
		stopped, err = true, d.stopFenced(ctx, repo, outboxRepo, dep)
	case dep.Mode().IsWorkerJob():
		handed, err = d.launchWorkerJob(ctx, repo, outboxRepo, d.newAggRepo(tx), d.worker, tx, dep)
	case dep.Mode().IsLeg():
		handed, err = d.dispatchLeg(ctx, repo, outboxRepo, d.newAggRepo(tx), d.worker.NewIntents(tx), dep)
	default:
		handed, err = d.assignToWorker(ctx, repo, outboxRepo, d.worker.NewIntents(tx), dep)
	}
	if err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit launch: %w", err)
	}
	if stopped && d.stopMetrics != nil {
		d.stopMetrics.AttemptStopped()
	}
	d.notifyWorker(ctx, handed)
	return nil
}

// launchWorkerJob hands a reserved try of a schema Job to the tenant's
// worker (workerjobs.Service.Launch), in the launch's transaction.
func (d *Dispatcher) launchWorkerJob(ctx context.Context, repo repository.DeploymentRepository, outboxRepo outbox.Repository,
	aggRepo repository.ValidationAggregateRepository, worker *WorkerPath, tx outbox.Executor, dep *model.Deployment) (*workerconn.Identity, error) {
	if worker.Jobs == nil {
		return nil, fmt.Errorf("deployment %s is a %s try, and this dispatcher hands nothing to the worker", dep.ID(), dep.Mode())
	}
	return worker.Jobs.Launch(ctx, workerjobs.Store{Deployments: repo, Intents: worker.NewIntents(tx), Outbox: outboxRepo,
		Aggregates: aggRepo}, dep)
}

// assignToWorker hands a reserved attempt of a task to the tenant's worker, in the
// launch's transaction and with no call to the worker: it
// writes the attempt's recipe into a Run intent, with no number and a
// start-by time StartTimeout from now, and moves the row to starting. It
// returns the worker, to be notified once the transaction commits. A row
// whose command cannot be read fails at once, a tenant with no worker is a
// creation failure tried again with a growing wait (failing create_failed
// once its tries are spent), and a dispatch the recipe builder refuses for
// good fails at once (malformed_dispatch or invalid_node_type).
func (d *Dispatcher) assignToWorker(ctx context.Context, repo repository.DeploymentRepository, outboxRepo outbox.Repository,
	intents repository.WorkerIntentRepository, dep *model.Deployment) (*workerconn.Identity, error) {
	if !dep.IsDeployable() {
		return nil, d.failUndeployable(ctx, repo, outboxRepo, dep)
	}
	cmd := dep.Command()
	handed, cause, err := d.handOver(ctx, repo, intents, dep, "task",
		func(workerconn.TenantWorker) (workerconn.RunPlan, error) {
			return d.worker.Recipes.TaskRecipe(cmd.ToJobSpec())
		},
		"task_id", cmd.TaskID, "attempt", cmd.Attempt)
	if cause != nil {
		return nil, d.failCreation(ctx, repo, outboxRepo, dep, cause)
	}
	return handed, err
}

// handOver hands the reserved deployment dep, of a kind of work (a task, a
// release check leg), to the tenant's worker: it writes the recipe recipe
// returns for that worker, and where each file it names is kept, into a Run intent with no
// number and a start-by time StartTimeout from now, moves the row to starting
// on that worker and saves it, logging logArgs beside the hand-over. cause is
// why it could not be handed over, which the caller records: a tenant with no
// registered worker, or a recipe that cannot be written (wrapping
// events.ErrPermanent when it never can, a recipe that names a file it keeps
// nowhere included); err is a failure to read or write the database.
func (d *Dispatcher) handOver(ctx context.Context, repo repository.DeploymentRepository, intents repository.WorkerIntentRepository,
	dep *model.Deployment, kind string, recipe func(workerconn.TenantWorker) (workerconn.RunPlan, error), logArgs ...any) (handed *workerconn.Identity, cause, err error) {
	tenant := dep.TenantID()
	worker, found, err := intents.WorkerOf(ctx, tenant)
	if err != nil {
		return nil, nil, err
	}
	if !found {
		return nil, fmt.Errorf("no worker of tenant %s is registered, and every %s goes through the tenant's worker", tenant, kind), nil
	}
	plan, err := recipe(worker)
	if err == nil {
		if checkErr := plan.Check(); checkErr != nil {
			err = errors.Join(pkgevents.ErrPermanent, fmt.Errorf("the recipe names files it keeps nowhere: %w", checkErr))
		}
	}
	if err != nil {
		return nil, err, nil
	}
	startBy := d.now().Add(d.worker.StartTimeout)
	if err := dep.AssignToWorker(worker.ID, startBy); err != nil {
		return nil, nil, err
	}
	id := workerconn.Identity{TenantID: tenant, WorkerID: worker.ID}
	if err := intents.AddRun(ctx, workerconn.RunIntent{Identity: id, Attempt: dep.ID(), StartBy: startBy,
		Recipe: plan.Recipe, Files: plan.Files}); err != nil {
		return nil, nil, err
	}
	d.logger.Info("Handed to the worker", append([]any{"kind", kind, "deployment_id", dep.ID(), "job_name", dep.JobName(),
		"tenant", tenant, "worker", worker.ID, "start_by", startBy}, logArgs...)...)
	return &id, nil, repo.Save(ctx, dep)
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

// stopFenced stops a reserved attempt of a fenced run and hands it to no
// worker: no Run of it was written, so no Job of it exists, and the row ends
// done with the outcome stopped and is reported stopped.
func (d *Dispatcher) stopFenced(ctx context.Context, repo repository.DeploymentRepository, outboxRepo outbox.Repository, dep *model.Deployment) error {
	if err := dep.StopBeforeLaunch(d.now()); err != nil {
		return err
	}
	if err := reports.Write(ctx, outboxRepo, dep, pkgmodel.AttemptStatusStopped, ""); err != nil {
		return fmt.Errorf("report the stopped attempt: %w", err)
	}
	cmd := dep.Command()
	d.logger.Info("A reserved attempt of a cancelled run is stopped and handed to no worker", "deployment_id", dep.ID(),
		"run_id", cmd.RunID, "task_id", cmd.TaskID, "attempt", cmd.Attempt, "job_name", dep.JobName())
	return repo.Save(ctx, dep)
}

// dispatchLeg hands a reserved release check leg's node (a validation, a seed
// build or a compile) to the tenant's worker, in the launch's transaction and
// with no call to the worker: it writes the leg's recipe and
// where each of its files is kept into a Run intent, with no number and a
// start-by time StartTimeout from now, and moves the row to starting. It
// returns the worker, to be notified once the transaction commits; the
// worker's exit record settles the node (workerreports). A row whose command
// cannot be read fails at once, a tenant with no worker is a creation failure
// tried again with a growing wait, and a request the recipe builder refuses
// for good fails at once (failLeg).
func (d *Dispatcher) dispatchLeg(ctx context.Context, repo repository.DeploymentRepository, outboxRepo outbox.Repository,
	aggRepo repository.ValidationAggregateRepository, intents repository.WorkerIntentRepository, dep *model.Deployment) (*workerconn.Identity, error) {
	if !dep.IsDeployable() {
		return nil, d.failLeg(ctx, repo, outboxRepo, aggRepo, dep,
			errors.Join(pkgevents.ErrPermanent, fmt.Errorf("%s deployment not deployable", dep.Mode())))
	}
	handed, cause, err := d.handOver(ctx, repo, intents, dep, "release check leg",
		func(worker workerconn.TenantWorker) (workerconn.RunPlan, error) {
			spec := dep.ValidationCommand().ToValidationJobSpec()
			spec.WorkerProtocol = worker.Protocol
			return d.worker.Recipes.LegRecipe(dep.Mode(), spec)
		},
		"mode", dep.Mode(), "release_id", dep.ReleaseID(), "node_id", dep.NodeID())
	if cause != nil {
		return nil, d.failLeg(ctx, repo, outboxRepo, aggRepo, dep, cause)
	}
	return handed, err
}

// failLeg records that a reserved leg's node could not be handed to the
// worker for cause. A permanent cause (wrapping events.ErrPermanent), or the
// last of the node's tries, fails it with the outcome failed and settles the
// leg (validation.SettleLegNodeTerminal: a validation node's blocked
// descendants are skipped, and the leg's result is written once every node
// settled); the failed outcome is saved before the leg's gate counts the
// pending nodes. Another try waits with a growing delay.
func (d *Dispatcher) failLeg(ctx context.Context, repo repository.DeploymentRepository, outboxRepo outbox.Repository,
	aggRepo repository.ValidationAggregateRepository, dep *model.Deployment, cause error) error {
	now := d.now()
	terminal, err := dep.RegisterFailure(now, errors.Is(cause, pkgevents.ErrPermanent), cause.Error(), d.backoff)
	if err != nil {
		return err
	}
	if !terminal {
		d.logger.Warn("A release check leg's node could not be handed to the worker — rescheduling",
			"deployment_id", dep.ID(), "mode", dep.Mode(), "retry_count", dep.RetryCount(),
			"next_attempt_at", dep.NextAttemptAt(), "error", cause)
		return repo.Save(ctx, dep)
	}
	d.logger.Error("A release check leg's node could not be handed to the worker", "deployment_id", dep.ID(), "mode", dep.Mode(),
		"release_id", dep.ReleaseID(), "node_id", dep.NodeID(), "cause", cause)
	if err := dep.FailLegBeforeStart(cause.Error(), now); err != nil {
		return err
	}
	if err := repo.Save(ctx, dep); err != nil {
		return err
	}
	return validation.SettleLegNodeTerminal(ctx, repo, outboxRepo, aggRepo, dep.Mode(), dep.ReleaseCheck(), dep.NodeID(), "failed", now)
}

// creationFailureReason is why a production attempt could not be handed to
// the worker: the dispatch cannot run (an undeclared or unknown-external node
// type, or another field), or every try found no worker of its tenant.
func creationFailureReason(err error) pkgmodel.FailureReason {
	switch {
	case errors.Is(err, deploy.ErrInvalidNodeType):
		return pkgmodel.FailureReasonInvalidNodeType
	case errors.Is(err, pkgevents.ErrPermanent):
		return pkgmodel.FailureReasonMalformedDispatch
	}
	return pkgmodel.FailureReasonCreateFailed
}

// reportCreationFailure reports a production attempt that could not be
// handed to the worker as failed, with the reason recorded in its facts and its message
// cut to ErrorMessageMaxLen; run-controller decides whether the task runs again. The
// caller saves dep.
func (d *Dispatcher) reportCreationFailure(ctx context.Context, outboxRepo outbox.Repository, dep *model.Deployment) error {
	message := reports.TruncateMessage(dep.Facts().Message, d.maxMessageLen)
	if err := reports.Write(ctx, outboxRepo, dep, pkgmodel.AttemptStatusFailed, message); err != nil {
		return fmt.Errorf("report the failed attempt: %w", err)
	}
	return nil
}
