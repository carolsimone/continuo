// Package workerjobs is the application service of continuo's own Jobs that
// the worker runs like any attempt: the schema Job that creates a release
// check's candidate schema before its leg's rows run, the schema Job that
// drops it afterwards, and the dependents drop after a late-binding seed load.
// It writes each try as a deployment of its own in the transaction that
// decides it, with no wait on the worker: a schema Job's try waits for the
// dispatcher's claim, within its tenant's Job capacity, like any attempt, and
// a dependents drop is handed to its seed load's worker at once, since it runs
// in the place of its seed load, whose Job has ended. It decides what the
// try's end means once the worker's exit record, or the lack of one, settles
// it.
package workerjobs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/execution-controller/service/validation"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/recipe"
)

// Deps are the service's collaborators.
type Deps struct {
	Recipes ports.WorkerJobRecipes
	Logger  *slog.Logger
}

// Service writes and decides schema Jobs and dependents drops; see the package
// documentation.
type Service struct {
	deps Deps
	now  func() time.Time
}

// New returns the Service.
func New(deps Deps) *Service { return &Service{deps: deps, now: time.Now} }

// Store is what the service reads and writes, all in the caller's
// transaction.
type Store struct {
	Deployments repository.DeploymentRepository
	Intents     repository.WorkerIntentRepository
	Outbox      outbox.Repository
	Aggregates  repository.ValidationAggregateRepository
}

// StoreOf is the Store of u's transaction.
func StoreOf(u uow.UnitOfWork) Store {
	return Store{Deployments: u.DeploymentsRepo(), Intents: u.WorkerIntentsRepo(), Outbox: u.OutboxRepo(),
		Aggregates: u.ValidationAggregateRepo()}
}

// CreateSchema writes the first try of the schema Job that creates the
// candidate schema of the release check check (of a release, or of a fix),
// run with the login of project, the releasing project, for the worker of the
// check's tenant. The rows of the leg gates waits for it (model.ModeValidation
// or model.ModeSeedBuild), held behind their gate. The try waits for the
// dispatcher's claim, which hands it to the worker (Launch).
func (s *Service) CreateSchema(ctx context.Context, u uow.UnitOfWork, check model.ReleaseCheckKey, project, schema string, gates model.Mode) error {
	return s.start(ctx, StoreOf(u), model.ModeSchemaCreate, command.WorkerJob{TenantID: check.TenantID, Project: project, ReleaseID: check.ReleaseID,
		CandidateSchema: schema, Gates: string(gates), Try: 1})
}

// DropSchema writes the first try of the schema Job that drops schema, the
// candidate schema of the release check check, run with the login of the
// releasing project that created it, for the worker of the check's tenant,
// unless a drop of that schema is already under way. A release check of which
// this install holds no row that used a candidate schema created none here,
// so nothing is dropped. The try waits for the dispatcher's claim, which
// hands it to the worker (Launch).
func (s *Service) DropSchema(ctx context.Context, u uow.UnitOfWork, check model.ReleaseCheckKey, schema string) error {
	st := StoreOf(u)
	project, found, err := st.Deployments.CandidateSchemaOwner(ctx, check)
	if err != nil {
		return err
	}
	if !found {
		s.deps.Logger.Info("No release check of this install used the candidate schema; nothing to drop",
			"tenant", check.TenantID, "release_id", check.ReleaseID, "candidate_schema", schema)
		return nil
	}
	busy, err := st.Deployments.LockSchemaDrop(ctx, check.TenantID, schema)
	if err != nil || busy {
		return err
	}
	return s.start(ctx, st, model.ModeSchemaDrop, command.WorkerJob{TenantID: check.TenantID, Project: project, ReleaseID: check.ReleaseID,
		CandidateSchema: schema, Try: 1})
}

// Drop writes the dependents drop of parent, a late-binding seed load that
// succeeded whose check named objects an operator acknowledged
// (model.Deployment.DependentsDropDue gives drop), and hands it to parent's
// worker. It returns an error, and writes nothing, when the drop's recipe
// cannot be written: the caller then reports each object failed.
func (s *Service) Drop(ctx context.Context, st Store, parent *model.Deployment, drop model.DependentsDrop) (workerconn.Identity, error) {
	job := command.WorkerJob{TenantID: parent.TenantID(), Project: parent.Command().ProjectName, DropFor: parent.ID().String(),
		Schema: drop.Schema, Table: drop.Table, Objects: drop.Objects, Try: 1}
	d, err := model.NewWorkerJob(model.ModeDependentsDrop, job, s.now())
	if err != nil {
		return workerconn.Identity{}, err
	}
	r, err := s.deps.Recipes.WorkerJobRecipe(d.Mode(), d.WorkerJob())
	if err != nil {
		return workerconn.Identity{}, fmt.Errorf("write the recipe of the dependents drop: %w", err)
	}
	if err := s.reserve(ctx, st, d); err != nil {
		return workerconn.Identity{}, err
	}
	return s.handOver(ctx, st, d, parent.WorkerID(), r)
}

// Launch hands the reserved try d of a schema Job to its tenant's worker,
// once the dispatcher claimed it. A try that cannot be handed over (the
// tenant has no worker, its recipe cannot be written) fails at once, and the
// schema Job decides what follows (afterFailedTry). It returns the worker to
// notify once the transaction commits, nil when nothing was handed over.
func (s *Service) Launch(ctx context.Context, st Store, d *model.Deployment) (*workerconn.Identity, error) {
	worker, found, err := st.Intents.WorkerOf(ctx, d.TenantID())
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, s.failBeforeHandOver(ctx, st, d, fmt.Sprintf("no worker of tenant %s is registered", d.TenantID()), false)
	}
	r, err := s.deps.Recipes.WorkerJobRecipe(d.Mode(), d.WorkerJob())
	if err != nil {
		// A recipe refused for good (no validation image, a schema that is
		// no candidate schema) fails every try the same way.
		return nil, s.failBeforeHandOver(ctx, st, d, err.Error(), errors.Is(err, events.ErrPermanent))
	}
	id, err := s.handOver(ctx, st, d, worker.ID, r)
	if err != nil {
		return nil, err
	}
	return &id, nil
}

// start stores the first try of mode for job, due now, to wait for the
// dispatcher's claim like any attempt; storing it wakes the dispatcher once
// the transaction commits (the deployments notification).
func (s *Service) start(ctx context.Context, st Store, mode model.Mode, job command.WorkerJob) error {
	d, err := model.NewWorkerJob(mode, job, s.now())
	if err != nil {
		return err
	}
	if err := st.Deployments.Add(ctx, d); err != nil {
		return err
	}
	s.deps.Logger.Info("A schema Job's try waits for Job capacity", "mode", d.Mode(), "deployment_id", d.ID(),
		"job_name", d.JobName(), "try", job.Try, "candidate_schema", job.CandidateSchema, "tenant", job.TenantID)
	return nil
}

// reserve stores the new try d and reserves it, as the dispatcher's claim
// would, so it is handed over at once: a dependents drop waits for no claim,
// since it runs in the place of its seed load, whose row the claim does not
// count while the drop holds Job capacity.
func (s *Service) reserve(ctx context.Context, st Store, d *model.Deployment) error {
	if err := st.Deployments.Add(ctx, d); err != nil {
		return err
	}
	return d.Reserve()
}

// handOver assigns the reserved try d to worker, which may create its Job
// until model.StartWithin from now, and writes its Run intent.
func (s *Service) handOver(ctx context.Context, st Store, d *model.Deployment, worker string, r recipe.Recipe) (workerconn.Identity, error) {
	startBy := s.now().Add(model.StartWithin(d.Mode()))
	if err := d.AssignToWorker(worker, startBy); err != nil {
		return workerconn.Identity{}, err
	}
	id := workerconn.Identity{TenantID: d.TenantID(), WorkerID: worker}
	if err := st.Intents.AddRun(ctx, workerconn.RunIntent{Identity: id, Attempt: d.ID(), StartBy: startBy, Recipe: r}); err != nil {
		return workerconn.Identity{}, err
	}
	if err := st.Deployments.Save(ctx, d); err != nil {
		return workerconn.Identity{}, err
	}
	job := d.WorkerJob()
	s.deps.Logger.Info("Handed to the worker", "mode", d.Mode(), "deployment_id", d.ID(), "job_name", d.JobName(),
		"try", job.Try, "candidate_schema", job.CandidateSchema, "drop_for", job.DropFor,
		"tenant", id.TenantID, "worker", worker, "start_by", startBy)
	return id, nil
}

// failBeforeHandOver ends the reserved try d failed with message and decides
// what follows; a final failure leaves no try to follow.
func (s *Service) failBeforeHandOver(ctx context.Context, st Store, d *model.Deployment, message string, final bool) error {
	if err := d.FailBeforeHandOver(message, s.now()); err != nil {
		return err
	}
	if err := st.Deployments.Save(ctx, d); err != nil {
		return err
	}
	return s.afterFailedTry(ctx, st, d, message, final)
}

// Settle records how a schema Job's try the worker ran ended (its exit
// record is recorded on d, or the try failed without one: its Job was lost
// or its Run went unanswered) and decides what follows: a created schema
// opens its leg's gate; a failed try is followed by the next one, and a
// create whose tries are spent, or whose failure is final (finalReasons), fails
// its leg with the try's message, or with the worker's sentence alone when the
// Job was killed at its memory limit; such a drop is logged, and the schema
// stays behind. message is the try's failure message.
func (s *Service) Settle(ctx context.Context, st Store, d *model.Deployment, message string) error {
	v := model.Classify(d.Facts())
	if err := d.EndTry(v, message, s.now()); err != nil {
		return err
	}
	if err := st.Deployments.Save(ctx, d); err != nil {
		return err
	}
	job := d.WorkerJob()
	if !v.Succeeded {
		return s.afterFailedTry(ctx, st, d, message, false)
	}
	s.deps.Logger.Info("Schema Job succeeded", "mode", d.Mode(), "candidate_schema", job.CandidateSchema,
		"release_id", job.ReleaseID, "try", job.Try)
	if d.Mode() != model.ModeSchemaCreate {
		return nil
	}
	return validation.OpenSchemaGate(ctx, st.Deployments, d.ReleaseCheck(), model.Mode(job.Gates), s.now())
}

// finalReasons are the failures of a schema Job's try that no later try
// follows: a recipe the worker refused by a rule of its own settings, such as a
// role the project does not map, since no later try passes the rule; a Job that
// got no machine within the machine timeout, the longest continuo waits for one.
// A Job killed at its memory limit (model.KilledForMemory) is final too, since every
// later try has the same limit.
var finalReasons = []pkgmodel.FailureReason{pkgmodel.FailureReasonRecipeRefused, pkgmodel.FailureReasonMachineTimeout}

// afterFailedTry writes the schema Job's next try when it has one left and
// the failure is not final, by final or by its reason (finalReasons), else
// fails the create's leg with message, or with the worker's sentence alone for a
// Job killed at its memory limit, or logs that the drop gave up.
func (s *Service) afterFailedTry(ctx context.Context, st Store, d *model.Deployment, message string, final bool) error {
	job := d.WorkerJob()
	reason := model.Classify(d.Facts()).Reason
	final = final || slices.Contains(finalReasons, reason) || model.KilledForMemory(reason)
	if next, ok := d.NextTry(s.now()); ok && !final {
		s.deps.Logger.Warn("A schema Job's try failed; it is tried again", "mode", d.Mode(),
			"candidate_schema", job.CandidateSchema, "release_id", job.ReleaseID, "try", job.Try,
			"next_try_at", next.NextAttemptAt(), "message", message)
		return st.Deployments.Add(ctx, next)
	}
	if d.Mode() == model.ModeSchemaDrop {
		s.deps.Logger.Error("Dropping a candidate schema failed and is not tried again; the schema stays in the warehouse",
			"candidate_schema", job.CandidateSchema, "release_id", job.ReleaseID, "tries", job.Try, "reason", reason, "message", message)
		return nil
	}
	s.deps.Logger.Error("Creating a candidate schema failed and is not tried again; its leg fails", "candidate_schema", job.CandidateSchema,
		"release_id", job.ReleaseID, "leg", job.Gates, "tries", job.Try, "reason", reason, "message", message)
	if model.KilledForMemory(reason) {
		// The leg's result carries the worker's sentence alone, as it does for a
		// node's Job (validation.failureFields); the try's message holds the last
		// lines of its log too.
		message = d.Facts().Message
	}
	return validation.FailSchemaGate(ctx, st.Deployments, st.Outbox, st.Aggregates, d.ReleaseCheck(), model.Mode(job.Gates),
		validation.SchemaFailure{Message: message, Reason: reason}, s.now())
}
