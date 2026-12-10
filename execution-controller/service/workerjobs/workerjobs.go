// Package workerjobs is the application service of continuo's own Jobs that
// the worker runs like any attempt: the schema Job that creates a release
// check's candidate schema before its leg's rows run, the schema Job that
// drops it afterwards, and the view probe of a seed load. It writes each try
// as a deployment of its own and hands it to the tenant's worker in the
// transaction that decides it, with no wait on the worker, and decides what
// the try's end means once the worker's exit record, or the lack of one,
// settles it.
package workerjobs

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/execution-controller/service/validation"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/recipe"
)

// Deps are the service's collaborators. StartTimeout, counted from the hand
// over, is the latest time the worker may create a try's Job.
type Deps struct {
	Recipes      ports.WorkerJobRecipes
	StartTimeout time.Duration
	Logger       *slog.Logger
}

// Service writes and decides schema Jobs and view probes; see the package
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
// candidate schema of releaseID (a release, or a fix's release check) and
// hands it to the worker of tenantID. The rows of the leg gates waits for it
// (model.ModeValidation or model.ModeSeedBuild), held behind their gate. It
// returns the worker to notify once the transaction commits, nil when the try
// could not be handed over (it then counts as a failed try).
func (s *Service) CreateSchema(ctx context.Context, u uow.UnitOfWork, tenantID, releaseID, schema string, gates model.Mode) (*workerconn.Identity, error) {
	return s.start(ctx, StoreOf(u), model.ModeSchemaCreate, command.WorkerJob{TenantID: tenantID, ReleaseID: releaseID,
		CandidateSchema: schema, Gates: string(gates), Try: 1})
}

// DropSchema writes the first try of the schema Job that drops schema, the
// candidate schema of releaseID, and hands it to the worker of the tenant
// whose release check used it, unless a drop of that schema is already under
// way. A release check of which this install holds no row that used a
// candidate schema created none here, so nothing is dropped. It returns the
// worker to notify once the transaction commits, nil when nothing was handed
// over.
func (s *Service) DropSchema(ctx context.Context, u uow.UnitOfWork, releaseID, schema string) (*workerconn.Identity, error) {
	st := StoreOf(u)
	tenantID, found, err := st.Deployments.CandidateSchemaTenant(ctx, releaseID)
	if err != nil {
		return nil, err
	}
	if !found {
		s.deps.Logger.Info("No release check of this install used the candidate schema; nothing to drop",
			"release_id", releaseID, "candidate_schema", schema)
		return nil, nil
	}
	busy, err := st.Deployments.SchemaDropUnderWay(ctx, schema)
	if err != nil || busy {
		return nil, err
	}
	return s.start(ctx, st, model.ModeSchemaDrop, command.WorkerJob{TenantID: tenantID, ReleaseID: releaseID,
		CandidateSchema: schema, Try: 1})
}

// Probe writes the view probe of parent, a seed load whose report-mode
// dependents check found views outside the allowed set, and hands it to
// parent's worker. It returns an error, and writes nothing, when the probe's
// recipe cannot be written: the caller then reports the views not probed.
func (s *Service) Probe(ctx context.Context, st Store, parent *model.Deployment, views []string) (workerconn.Identity, error) {
	cmd := parent.Command()
	job := command.WorkerJob{TenantID: parent.TenantID(), ProbeOf: parent.ID().String(),
		NodeID: cmd.SchemaName + "." + cmd.TableName, Views: views, Try: 1}
	d, err := model.NewWorkerJob(model.ModeViewProbe, job, s.now())
	if err != nil {
		return workerconn.Identity{}, err
	}
	r, err := s.deps.Recipes.WorkerJobRecipe(d.Mode(), d.WorkerJob())
	if err != nil {
		return workerconn.Identity{}, fmt.Errorf("write the recipe of the view probe: %w", err)
	}
	if err := st.Deployments.Add(ctx, d); err != nil {
		return workerconn.Identity{}, err
	}
	if err := d.Reserve(); err != nil {
		return workerconn.Identity{}, err
	}
	return s.handOver(ctx, st, d, parent.WorkerID(), r)
}

// Launch hands a reserved try the dispatcher claimed (a schema Job's try
// after the first) to the tenant's worker. A try that cannot be handed over
// fails, and the schema Job decides what follows (afterFailedTry). It returns
// the worker to notify once the transaction commits, nil when nothing was
// handed over.
func (s *Service) Launch(ctx context.Context, st Store, d *model.Deployment) (*workerconn.Identity, error) {
	return s.handToTenantsWorker(ctx, st, d)
}

// start stores the first try of mode for job and hands it to the tenant's
// worker.
func (s *Service) start(ctx context.Context, st Store, mode model.Mode, job command.WorkerJob) (*workerconn.Identity, error) {
	d, err := model.NewWorkerJob(mode, job, s.now())
	if err != nil {
		return nil, err
	}
	if err := st.Deployments.Add(ctx, d); err != nil {
		return nil, err
	}
	if err := d.Reserve(); err != nil {
		return nil, err
	}
	return s.handToTenantsWorker(ctx, st, d)
}

// handToTenantsWorker hands the reserved try d to its tenant's worker; a try
// that cannot be handed over (no worker, no recipe) fails at once and counts
// as a failed try.
func (s *Service) handToTenantsWorker(ctx context.Context, st Store, d *model.Deployment) (*workerconn.Identity, error) {
	worker, found, err := st.Intents.WorkerOf(ctx, d.TenantID())
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, s.failBeforeHandOver(ctx, st, d, fmt.Sprintf("no worker of tenant %s is registered", d.TenantID()))
	}
	r, err := s.deps.Recipes.WorkerJobRecipe(d.Mode(), d.WorkerJob())
	if err != nil {
		return nil, s.failBeforeHandOver(ctx, st, d, err.Error())
	}
	id, err := s.handOver(ctx, st, d, worker, r)
	if err != nil {
		return nil, err
	}
	return &id, nil
}

// handOver assigns the reserved try d to worker and writes its Run intent.
func (s *Service) handOver(ctx context.Context, st Store, d *model.Deployment, worker string, r recipe.Recipe) (workerconn.Identity, error) {
	startBy := s.now().Add(s.deps.StartTimeout)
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
		"try", job.Try, "candidate_schema", job.CandidateSchema, "probe_of", job.ProbeOf,
		"tenant", id.TenantID, "worker", worker, "start_by", startBy)
	return id, nil
}

// failBeforeHandOver ends the reserved try d failed with message and decides
// what follows.
func (s *Service) failBeforeHandOver(ctx context.Context, st Store, d *model.Deployment, message string) error {
	if err := d.FailBeforeHandOver(message, s.now()); err != nil {
		return err
	}
	if err := st.Deployments.Save(ctx, d); err != nil {
		return err
	}
	return s.afterFailedTry(ctx, st, d, message)
}

// Settle records how a schema Job's try the worker ran ended (its exit
// record is recorded on d, or the try failed without one: its Job was lost
// or its Run went unanswered) and decides what follows: a created schema
// opens its leg's gate; a failed try is followed by the next one, and a
// create whose tries are spent fails its leg with the try's message; a drop
// whose tries are spent is logged, and the schema stays behind. message is
// the try's failure message.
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
		return s.afterFailedTry(ctx, st, d, message)
	}
	s.deps.Logger.Info("Schema Job succeeded", "mode", d.Mode(), "candidate_schema", job.CandidateSchema,
		"release_id", job.ReleaseID, "try", job.Try)
	if d.Mode() != model.ModeSchemaCreate {
		return nil
	}
	return validation.OpenSchemaGate(ctx, st.Deployments, job.ReleaseID, model.Mode(job.Gates), s.now())
}

// afterFailedTry writes the schema Job's next try when it has one left, else
// fails the create's leg with message, or logs that the drop gave up.
func (s *Service) afterFailedTry(ctx context.Context, st Store, d *model.Deployment, message string) error {
	job := d.WorkerJob()
	if next, ok := d.NextTry(s.now()); ok {
		s.deps.Logger.Warn("A schema Job's try failed; it is tried again", "mode", d.Mode(),
			"candidate_schema", job.CandidateSchema, "release_id", job.ReleaseID, "try", job.Try,
			"next_try_at", next.NextAttemptAt(), "message", message)
		return st.Deployments.Add(ctx, next)
	}
	if d.Mode() == model.ModeSchemaDrop {
		s.deps.Logger.Error("Dropping a candidate schema failed on every try; the schema stays in the warehouse",
			"candidate_schema", job.CandidateSchema, "release_id", job.ReleaseID, "tries", job.Try, "message", message)
		return nil
	}
	s.deps.Logger.Error("Creating a candidate schema failed on every try; its leg fails", "candidate_schema", job.CandidateSchema,
		"release_id", job.ReleaseID, "leg", job.Gates, "tries", job.Try, "message", message)
	return validation.FailSchemaGate(ctx, st.Deployments, st.Outbox, st.Aggregates, job.ReleaseID, model.Mode(job.Gates),
		message, s.now())
}
