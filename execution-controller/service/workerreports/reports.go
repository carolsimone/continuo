// Package workerreports is the application service that takes what a worker
// reports of the attempts execution-controller handed it: its progress (it
// acted on a Run, a container started), the log it delivers, and the sealed
// exit record of each attempt. The worker only describes; this package
// decides what a record means, reports it on task.status.updated:v1 and frees
// the attempt's Job capacity, all in one transaction. Every message names an
// attempt; one that is not an attempt of the worker that sent it changes
// nothing.
package workerreports

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	workerintents "github.com/carolsimone/continuo/execution-controller/service/intents"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/reports"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/validationresult"
	"github.com/google/uuid"
)

// DropTimeout bounds the drop of the objects an operator acknowledged after a
// late-binding seed load.
const DropTimeout = 40 * time.Second

// Deps are the service's collaborators. Intents tells every
// execution-controller instance of the Stop intents a transaction wrote, once
// it commits; Dropper drops the objects an operator acknowledged after a
// late-binding seed load (model.Deployment.AcknowledgedToDrop);
// ErrorMessageMaxLen cuts the failure message an attempt reports (0 keeps it
// whole).
type Deps struct {
	NewUoW             func() uow.UnitOfWork
	Uploader           ports.LogUploader
	StopMetrics        ports.StopMetrics
	Intents            ports.IntentNotifier
	Dropper            ports.DependentsDropper
	Logger             *slog.Logger
	ErrorMessageMaxLen int
}

// Service takes a worker's reports; see the package documentation.
type Service struct {
	deps Deps
	now  func() time.Time
}

// New returns the Service.
func New(deps Deps) *Service { return &Service{deps: deps, now: time.Now} }

// errNotTheWorkers marks an attempt that is not one of the reporting
// worker's: another tenant's or another worker's, or one
// execution-controller does not hold.
var errNotTheWorkers = errors.New("not an attempt of this worker")

// withTx runs fn in one transaction, committed when fn returns nil and rolled
// back otherwise.
func (s *Service) withTx(ctx context.Context, fn func(uow.UnitOfWork) error) error {
	u := s.deps.NewUoW()
	if err := u.Begin(ctx); err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = u.Rollback()
		}
	}()
	if err := fn(u); err != nil {
		return err
	}
	if err := u.Commit(); err != nil {
		return err
	}
	committed = true
	return nil
}

// inTx runs fn on the attempt id names, locked, in one transaction, when it
// is an attempt of the worker of id; it returns errNotTheWorkers, and runs
// nothing, otherwise. A nil error from fn commits.
func (s *Service) inTx(ctx context.Context, worker workerconn.Identity, attempt uuid.UUID,
	fn func(uow.UnitOfWork, *model.Deployment) error) error {
	return s.withTx(ctx, func(u uow.UnitOfWork) error {
		d, err := u.DeploymentsRepo().LoadForWorker(ctx, attempt)
		if errors.Is(err, sql.ErrNoRows) {
			return errNotTheWorkers
		}
		if err != nil {
			return err
		}
		if d.TenantID() != worker.TenantID || d.WorkerID() != worker.WorkerID {
			return errNotTheWorkers
		}
		return fn(u, d)
	})
}

// Progress records what the worker did for an attempt: its "done up to",
// that it created or adopted the attempt's Job (for an attempt asked to stop
// before then, the StopRun numbered after its Run stops that Job), and that
// the attempt's main container started,
// which moves a starting attempt to running and reports it running. A
// progress repeated, or of an attempt that already ended, changes nothing.
func (s *Service) Progress(ctx context.Context, worker workerconn.Identity, p workerconn.Progress) error {
	err := s.inTx(ctx, worker, p.Attempt, func(u uow.UnitOfWork, d *model.Deployment) error {
		if p.DoneUpTo > 0 {
			if err := u.WorkerIntentsRepo().SaveDoneUpTo(ctx, worker, p.DoneUpTo); err != nil {
				return err
			}
		}
		if !d.AwaitingResult() {
			return nil
		}
		changed := p.AcceptedIntent > 0 && d.MarkAccepted(s.now())
		if r := p.Running; r != nil && r.Main {
			since := r.Since
			if d.Observe(model.AttemptFacts{StartedAt: &since}) {
				changed = true
			}
			if d.Status() == model.StatusStarting {
				if _, err := d.MarkRunning(); err != nil {
					return err
				}
				changed = true
				if err := reports.Write(ctx, u.OutboxRepo(), d, pkgmodel.AttemptStatusRunning, ""); err != nil {
					return err
				}
			}
		}
		if !changed {
			return nil
		}
		return u.DeploymentsRepo().Save(ctx, d)
	})
	if errors.Is(err, errNotTheWorkers) {
		s.deps.Logger.Warn("A worker reported progress of an attempt that is not its own; it changes nothing",
			"tenant", worker.TenantID, "worker", worker.WorkerID, "attempt", p.Attempt)
		return nil
	}
	if err != nil {
		return fmt.Errorf("record the progress of attempt %s: %w", p.Attempt, err)
	}
	return nil
}

// jobGoneWhileUnwatched is the message of an attempt whose Job the worker's
// snapshot does not list.
const jobGoneWhileUnwatched = "the Job is gone: it was deleted while no worker watched it"

// SnapshotDone handles the end of the snapshot a worker sent after Welcome,
// listing every attempt it holds. An attempt the worker accepted (it created
// or adopted its Job) that has no exit record and that the snapshot does not
// list lost its Job while no worker watched it: someone deleted the Job while
// the worker pod was down. In one transaction each such attempt fails as
// job_missing (stopped, when a stop was asked for), which run-controller
// retries, and a Stop of it is written, so that a Job which exists after all
// is deleted before the retry's Run reaches the worker. An attempt the worker
// never accepted is left alone: its Run is sent again. The transaction holds
// the lease row, so a snapshot handled by an instance whose lease a newer
// connection took changes nothing and returns workerconn.ErrLeaseLost,
// wrapped: the worker's newer connection sends its own snapshot.
func (s *Service) SnapshotDone(ctx context.Context, instance string, lease workerconn.Lease, listed []uuid.UUID) error {
	held := make(map[uuid.UUID]bool, len(listed))
	for _, id := range listed {
		held[id] = true
	}
	err := s.withTx(ctx, func(u uow.UnitOfWork) error {
		// The attempts are locked before the lease row, the order Progress and
		// Exit take them in (an attempt's row, then the lease row that saves
		// "done up to"), so two transactions of one worker never wait for each
		// other.
		accepted, err := u.DeploymentsRepo().LockAcceptedOnWorker(ctx, lease.TenantID, lease.WorkerID)
		if err != nil {
			return err
		}
		if err := u.WorkerIntentsRepo().HoldLease(ctx, instance, lease); err != nil {
			return err
		}
		lost := 0
		for _, d := range accepted {
			if held[d.ID()] {
				continue
			}
			if err := d.LoseJob(jobGoneWhileUnwatched); err != nil {
				return err
			}
			if err := s.settle(ctx, u, d); err != nil {
				return err
			}
			if err := u.WorkerIntentsRepo().AddStop(ctx, lease.Identity, d.ID()); err != nil {
				return err
			}
			lost++
		}
		if lost > 0 {
			id := lease.Identity
			u.AfterCommit(func() { workerintents.Notify(s.deps.Intents, s.deps.Logger, id, workerconn.IntentKindStop) })
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("handle the end of the snapshot of worker %s/%s: %w", lease.TenantID, lease.WorkerID, err)
	}
	return nil
}

// Exit stores the worker's exit record of an attempt and decides what it
// means, in one transaction: it saves the "done up to" the record carries
// with it (a record that has no Job), records the record's
// ending, digest and facts, classifies the attempt (model.Classify), reports
// it succeeded, stopped or failed and frees its Job capacity. A late-binding
// seed load that succeeded has the objects an operator acknowledged dropped
// first, outside any transaction, since the drop waits on a Job (up to
// DropTimeout); the report carries what the drop did to each of them. A nil
// error means the record is stored, or needs no storing: a
// record already stored, one of an attempt that already ended, and one of an
// attempt that is not the worker's; the worker is then answered ExitStored.
func (s *Service) Exit(ctx context.Context, worker workerconn.Identity, attempt uuid.UUID, rec model.ExitRecord) error {
	drops, err := s.dropBefore(ctx, worker, attempt, rec)
	if err != nil {
		return fmt.Errorf("store the exit record of attempt %s: %w", attempt, err)
	}
	err = s.inTx(ctx, worker, attempt, func(u uow.UnitOfWork, d *model.Deployment) error {
		if rec.DoneUpTo > 0 {
			if err := u.WorkerIntentsRepo().SaveDoneUpTo(ctx, worker, rec.DoneUpTo); err != nil {
				return err
			}
		}
		if d.ExitDigest() != "" || !d.AwaitingResult() {
			if d.ExitDigest() != rec.Digest {
				s.deps.Logger.Info("An exit record arrived for an attempt that already ended; it is kept as it was",
					"attempt", attempt, "stored_digest", d.ExitDigest(), "digest", rec.Digest)
			}
			return nil
		}
		if _, known := model.ReasonOfEnding(rec.Ending); !known {
			s.deps.Logger.Warn("The worker named an ending execution-controller does not know; its exit code decides",
				"attempt", attempt, "ending", rec.Ending)
		}
		if err := s.record(d, rec); err != nil {
			return err
		}
		d.RecordDrops(drops)
		return s.settle(ctx, u, d)
	})
	if errors.Is(err, errNotTheWorkers) {
		s.deps.Logger.Warn("A worker sent the exit record of an attempt that is not its own; it is not stored",
			"tenant", worker.TenantID, "worker", worker.WorkerID, "attempt", attempt)
		return nil
	}
	if err != nil {
		return fmt.Errorf("store the exit record of attempt %s: %w", attempt, err)
	}
	return nil
}

// record records rec on d: its ending, digest and facts, then what its
// containers printed (printedFacts).
func (s *Service) record(d *model.Deployment, rec model.ExitRecord) error {
	if _, err := d.RecordExit(rec); err != nil {
		return err
	}
	d.Observe(s.printedFacts(d, rec))
	return nil
}

// dropBefore drops, before Exit's transaction, the objects an operator
// acknowledged for a late-binding seed load the record shows succeeded
// (model.Deployment.AcknowledgedToDrop), judged on the facts the attempt
// would settle on: the attempt is read, rec recorded on that copy, which is
// never saved, and the read's transaction is rolled back before the drop
// runs. It returns nil, and drops nothing, for a record with no dependents
// check findings (no result block of the dependents-check init container),
// which it reads nothing for, and for an attempt that is not the worker's,
// that already ended or whose record is stored.
func (s *Service) dropBefore(ctx context.Context, worker workerconn.Identity, attempt uuid.UUID, rec model.ExitRecord) ([]seedreload.Drop, error) {
	if rec.InitResultBlock(model.DependentsCheckContainer) == "" {
		return nil, nil
	}
	var d *model.Deployment
	err := s.inTx(ctx, worker, attempt, func(_ uow.UnitOfWork, loaded *model.Deployment) error {
		if loaded.ExitDigest() != "" || !loaded.AwaitingResult() {
			return errNoDrop
		}
		if err := s.record(loaded, rec); err != nil {
			return err
		}
		d = loaded
		return errNoDrop
	})
	if d == nil {
		if errors.Is(err, errNoDrop) || errors.Is(err, errNotTheWorkers) {
			return nil, nil
		}
		return nil, err
	}
	return s.dropAcknowledged(ctx, d), nil
}

// errNoDrop rolls back dropBefore's read: it writes nothing.
var errNoDrop = errors.New("the read before a drop writes nothing")

// dropAcknowledged drops the objects d.AcknowledgedToDrop names, bounded by
// DropTimeout, and returns what the drop did to each. A drop that cannot run
// marks every object failed with why; it never fails the attempt, whose load
// succeeded.
func (s *Service) dropAcknowledged(ctx context.Context, d *model.Deployment) []seedreload.Drop {
	objects := d.AcknowledgedToDrop(d.Facts())
	if len(objects) == 0 {
		return nil
	}
	cmd := d.Command()
	schema, table, _ := model.SeedRelation(cmd.DependentsCheck.Relation)
	dropCtx, cancel := context.WithTimeout(ctx, DropTimeout)
	defer cancel()
	drops, err := s.deps.Dropper.DropDependents(dropCtx, ports.DropRequest{JobName: d.JobName(), Schema: schema, Table: table, Objects: objects})
	if err == nil {
		return drops
	}
	s.deps.Logger.Warn("The objects an operator acknowledged were not dropped after a seed load",
		"run_id", cmd.RunID, "task_id", cmd.TaskID, "relation", cmd.DependentsCheck.Relation, "objects", objects, "error", err)
	drops = make([]seedreload.Drop, len(objects))
	for i, object := range objects {
		objectSchema, name, _ := strings.Cut(object, ".")
		drops[i] = seedreload.Drop{Schema: objectSchema, Name: name, Outcome: seedreload.DropFailed, Error: err.Error()}
	}
	return drops
}

// printedFacts returns what the containers printed, as the record carries
// it: the failure the main container's result block names, else its last
// lines, as the failure message; whether dbt matched no node; what the
// seed's dependents check found, from the result block of the
// dependents-check init container (model.ReadDependentsCheck), and, when it
// stopped the load, its reason and message, which win over the main
// container's; and the keys of the log and the result block when the log was
// stored (Deliver) where this attempt's log goes.
func (s *Service) printedFacts(d *model.Deployment, rec model.ExitRecord) model.AttemptFacts {
	message, reason := model.ResultBlockFailure(rec.ResultBlock)
	if message == "" {
		message = rec.LastLines
	}
	f := model.AttemptFacts{Reason: reason, LogMessage: reports.TruncateMessage(message, s.deps.ErrorMessageMaxLen),
		NothingToDo: model.DbtFoundNothing(rec.LastLines, d.NodeType())}
	block := rec.InitResultBlock(model.DependentsCheckContainer)
	if p := model.ReadDependentsCheck(block, d.Command().DependentsCheck, d.Mode() == model.ModeProduction); p != nil {
		f.DependentsCheck = p.Findings
		if p.Reason != "" {
			f.Reason, f.LogMessage = p.Reason, reports.TruncateMessage(p.Message, s.deps.ErrorMessageMaxLen)
		}
	}
	if rec.LogLocation != "" && rec.LogLocation == model.LogKey(d) {
		f.LogKey = rec.LogLocation
		if rec.ResultBlock != "" {
			f.RunResultsKey = model.RunResultsKey(d)
		}
	}
	return f
}

// settle classifies an attempt whose exit record is recorded and reports it.
func (s *Service) settle(ctx context.Context, u uow.UnitOfWork, d *model.Deployment) error {
	verdict := model.Classify(d.Facts())
	if !verdict.Succeeded && !verdict.Stopped {
		d.Observe(model.AttemptFacts{Reason: verdict.Reason, Message: model.FallbackMessage(verdict.Reason)})
	}
	status, err := reports.Finish(ctx, u.DeploymentsRepo(), u.OutboxRepo(), d, verdict,
		reports.FailureMessage(d.Facts(), s.deps.ErrorMessageMaxLen), s.now())
	if err != nil {
		return err
	}
	if status == pkgmodel.AttemptStatusStopped {
		u.AfterCommit(s.deps.StopMetrics.AttemptStopped)
	}
	cmd := d.Command()
	s.deps.Logger.Info("Attempt ended", "task_id", cmd.TaskID, "attempt", cmd.Attempt, "job_name", cmd.JobName,
		"worker", d.WorkerID(), "ending", d.ExitEnding(), "status", status,
		"failure_class", d.Facts().Class(), "failure_reason", d.Facts().Reason)
	return nil
}

// SettleStopsOfOfflineWorkers settles, in one transaction, each attempt of a
// worker asked to stop that awaits its exit record while its worker has no
// working connection, once the moment no pod of it can run has passed
// (model.Deployment.NoPodRunsAfter, from the deadline its recipe gave its
// Job): Kubernetes enforced the Job's deadline in the worker's cluster, so
// the attempt ends stopped, its report noting since when the worker is
// offline, and its Job capacity is freed. The worker's exit record, should it return, is answered stored and
// changes nothing. It returns how many attempts it settled.
func (s *Service) SettleStopsOfOfflineWorkers(ctx context.Context) (int, error) {
	settled := 0
	err := s.withTx(ctx, func(u uow.UnitOfWork) error {
		stops, now, err := u.DeploymentsRepo().LockStopsOfOfflineWorkers(ctx)
		if err != nil {
			return err
		}
		for _, stop := range stops {
			d := stop.Deployment
			if at, ok := d.NoPodRunsAfter(stop.JobDeadline); !ok || now.Before(at) {
				continue
			}
			note, err := d.SettleStoppedWhileOffline(stop.OfflineSince, now)
			if err != nil {
				return err
			}
			if err := reports.Write(ctx, u.OutboxRepo(), d, pkgmodel.AttemptStatusStopped, note); err != nil {
				return err
			}
			if err := u.DeploymentsRepo().Save(ctx, d); err != nil {
				return err
			}
			u.AfterCommit(s.deps.StopMetrics.AttemptStopped)
			cmd := d.Command()
			s.deps.Logger.Warn("An attempt asked to stop is settled stopped: its worker stayed offline until no pod of it could run",
				"task_id", cmd.TaskID, "attempt", cmd.Attempt, "worker", d.WorkerID(), "offline_since", stop.OfflineSince)
			settled++
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("settle the stopped attempts of offline workers: %w", err)
	}
	return settled, nil
}

// FailUnansweredRuns fails each attempt whose Run the worker has not
// answered once workerprotocol.UnansweredRunMargin has passed since its
// start-by time, each in a transaction of its own (failUnansweredRun), so an
// attempt that cannot be failed keeps no other from failing on time: it is
// logged and left for the next pass. Every attempt of a pass is judged at the
// database's time when the pass began, so a long pass cannot make its last
// attempts look judged late. It returns how many attempts it failed, and the
// errors of those it could not fail.
func (s *Service) FailUnansweredRuns(ctx context.Context) (int, error) {
	failed := 0
	var skip []uuid.UUID
	var errs []error
	var passStart time.Time
	for {
		attempt, ended, err := s.failUnansweredRun(ctx, skip, &passStart)
		switch {
		case err != nil && attempt == uuid.Nil:
			return failed, errors.Join(append(errs, fmt.Errorf("fail the unanswered Runs of workers: %w", err))...)
		case attempt == uuid.Nil:
			return failed, errors.Join(errs...)
		case err != nil:
			errs = append(errs, fmt.Errorf("fail the unanswered Run of attempt %s: %w", attempt, err))
		case ended:
			failed++
		}
		skip = append(skip, attempt)
	}
}

// failUnansweredRun fails, in one transaction, the first unanswered attempt
// skip does not name, judged at passStart (set to the database's time at the
// pass's first lock), its Run intent locked with it so no instance numbers the
// Run meanwhile (model.UnansweredRun.Judge decides the reason: worker_offline
// or control_plane_unavailable). A Run never sent is withdrawn for that
// reason, so it is never sent later. A Run that was sent may have reached the
// worker, which may have created its Job before its answer was lost: a Stop of
// the attempt is written instead, numbered before any Run of the retry, so the
// worker deletes that Job before the retry starts and the two never run side
// by side. The attempt is reported failed, which run-controller retries, and
// its Job capacity is freed. It returns the attempt it locked, uuid.Nil once
// none is left, and whether it failed it.
func (s *Service) failUnansweredRun(ctx context.Context, skip []uuid.UUID, passStart *time.Time) (uuid.UUID, bool, error) {
	var attempt uuid.UUID
	ended := false
	err := s.withTx(ctx, func(u uow.UnitOfWork) error {
		run, now, ok, err := u.DeploymentsRepo().LockUnansweredRun(ctx, skip)
		if err != nil || !ok {
			return err
		}
		if passStart.IsZero() {
			*passStart = now
		}
		d := run.Deployment
		attempt = d.ID()
		reason, message, due := run.Judge(*passStart)
		if !due {
			return nil
		}
		withdrawn := false
		if !run.RunSent {
			if withdrawn, err = u.WorkerIntentsRepo().WithdrawUnsentRun(ctx, d.ID(), model.WithdrawalReasonOf(reason)); err != nil {
				return err
			}
		}
		if !withdrawn {
			id := workerconn.Identity{TenantID: d.TenantID(), WorkerID: d.WorkerID()}
			if err := u.WorkerIntentsRepo().AddStop(ctx, id, d.ID()); err != nil {
				return err
			}
			u.AfterCommit(func() { workerintents.Notify(s.deps.Intents, s.deps.Logger, id, workerconn.IntentKindStop) })
		}
		if err := d.FailUnanswered(reason, message); err != nil {
			return err
		}
		if err := s.settle(ctx, u, d); err != nil {
			return err
		}
		cmd := d.Command()
		s.deps.Logger.Warn("An attempt's Run went unanswered past its start-by time; the attempt fails",
			"task_id", cmd.TaskID, "attempt", cmd.Attempt, "worker", d.WorkerID(), "start_by", d.StartBy(),
			"failure_reason", reason, "run_withdrawn", withdrawn, "message", message)
		ended = true
		return nil
	})
	return attempt, ended && err == nil, err
}

// StoreLog stores the log the worker delivered for an attempt as
// execution-controller stores a log it reads itself: its text, with the
// result block cut out, under the attempt's log key, and the result block,
// when it printed one, under its run results key. It returns where the log
// went (empty for an empty log), or, for an attempt that is not the worker's,
// why it refused it; an error is a store that failed, which the worker tries
// again.
func (s *Service) StoreLog(ctx context.Context, worker workerconn.Identity, attempt uuid.UUID, log string) (location, refused string, err error) {
	var d *model.Deployment
	err = s.inTx(ctx, worker, attempt, func(_ uow.UnitOfWork, locked *model.Deployment) error {
		d = locked
		return nil
	})
	if errors.Is(err, errNotTheWorkers) {
		return "", fmt.Sprintf("attempt %s is not an attempt of worker %s", attempt, worker.WorkerID), nil
	}
	if err != nil {
		return "", "", err
	}
	clean, block := validationresult.Split(log)
	if block != "" {
		if err := s.deps.Uploader.UploadLog(ctx, model.RunResultsKey(d), block); err != nil {
			return "", "", fmt.Errorf("store the run results of attempt %s: %w", attempt, err)
		}
	}
	if clean == "" {
		return "", "", nil
	}
	key := model.LogKey(d)
	if err := s.deps.Uploader.UploadLog(ctx, key, clean); err != nil {
		return "", "", fmt.Errorf("store the log of attempt %s: %w", attempt, err)
	}
	return key, "", nil
}
