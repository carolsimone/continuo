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
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	workerintents "github.com/carolsimone/continuo/execution-controller/service/intents"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/reports"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/execution-controller/service/viewprobe"
	"github.com/carolsimone/continuo/execution-controller/service/workerjobs"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/validationresult"
	"github.com/google/uuid"
)

// Deps are the service's collaborators. Intents tells every
// execution-controller instance of the Stop intents a transaction wrote, once
// it commits; Jobs writes and decides schema Jobs and view probes;
// ErrorMessageMaxLen cuts the failure message an attempt reports (0 keeps it
// whole).
type Deps struct {
	NewUoW             func() uow.UnitOfWork
	Uploader           ports.LogUploader
	StopMetrics        ports.StopMetrics
	Intents            ports.IntentNotifier
	Jobs               *workerjobs.Service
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
				if d.Mode() == model.ModeProduction {
					if err := reports.Write(ctx, u.OutboxRepo(), d, pkgmodel.AttemptStatusRunning, ""); err != nil {
						return err
					}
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
// with it (a record that has no Job), records the record's ending, digest and
// facts, classifies the attempt (model.Classify), reports it succeeded,
// stopped or failed and frees its Job capacity. A late-binding seed load that
// succeeded, with views its dependents check found outside the allowed set,
// has them probed: the transaction writes the view probe, handed to the same
// worker, and the load's report waits for the probe's answer
// (answerProbe), or for viewprobe.Timeout (SettleOverdueProbes). The record
// of a schema Job's or a view probe's try is decided by what that try is for.
// A nil error means the record is stored, or needs no storing: a record
// already stored, one of an attempt that already ended, and one of an
// attempt that is not the worker's; the worker is then answered ExitStored.
func (s *Service) Exit(ctx context.Context, worker workerconn.Identity, attempt uuid.UUID, rec model.ExitRecord) error {
	err := s.inTx(ctx, worker, attempt, func(u uow.UnitOfWork, d *model.Deployment) error {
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
		if d.Mode() == model.ModeViewProbe {
			return s.answerProbe(ctx, u, d, rec.ResultBlock)
		}
		if views := viewprobe.Wanted(d, d.Facts()); views != nil {
			held, err := s.holdForProbe(ctx, u, d, views)
			if err != nil || held {
				return err
			}
		}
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

// holdForProbe writes the view probe of views for the seed load d, whose exit
// record is recorded, and keeps d's report back until the probe answers: d
// is saved with its record and stays unsettled. It reports false when the
// probe cannot be written: d's views are then answered not probed, and the
// caller settles d at once.
func (s *Service) holdForProbe(ctx context.Context, u uow.UnitOfWork, d *model.Deployment, views []string) (bool, error) {
	id, err := s.deps.Jobs.Probe(ctx, workerjobs.StoreOf(u), d, views)
	if err != nil {
		s.deps.Logger.Warn("The views of a seed load are not probed", "task_id", d.Command().TaskID, "views", views, "error", err)
		d.RecordProbes(viewprobe.NotProbed(d.Facts(), err.Error()))
		return false, nil
	}
	if err := u.DeploymentsRepo().Save(ctx, d); err != nil {
		return false, err
	}
	u.AfterCommit(func() { workerintents.Notify(s.deps.Intents, s.deps.Logger, id, workerconn.IntentKindRun) })
	return true, nil
}

// answerProbe ends the view probe's try probe and settles the seed load it
// answers for, when that load still waits: with each view's answer from
// block, the result block the probe printed, or, when the probe failed or
// printed no answer, each view not probed with the reason. A load that no
// longer waits (SettleOverdueProbes gave up on the probe) is left as it is.
func (s *Service) answerProbe(ctx context.Context, u uow.UnitOfWork, probe *model.Deployment, block string) error {
	verdict := classify(probe)
	message := reports.FailureMessage(probe.Facts(), s.deps.ErrorMessageMaxLen)
	if err := probe.EndTry(verdict, message, s.now()); err != nil {
		return err
	}
	if err := u.DeploymentsRepo().Save(ctx, probe); err != nil {
		return err
	}
	parent, waits, err := s.waitingLoad(ctx, u, probe)
	if err != nil || !waits {
		return err
	}
	var probes []seedreload.Probe
	if verdict.Succeeded {
		probes, err = viewprobe.Answers(block)
	} else {
		err = errors.New(message)
	}
	if err != nil {
		probes = viewprobe.NotProbed(parent.Facts(), err.Error())
	}
	parent.RecordProbes(probes)
	return s.settle(ctx, u, parent)
}

// waitingLoad locks the seed load the view probe probe answers for and
// reports whether its report still waits for the probe.
func (s *Service) waitingLoad(ctx context.Context, u uow.UnitOfWork, probe *model.Deployment) (*model.Deployment, bool, error) {
	id, err := uuid.Parse(probe.WorkerJob().ProbeOf)
	if err != nil {
		return nil, false, fmt.Errorf("view probe %s names no seed load: %w", probe.ID(), err)
	}
	parent, err := u.DeploymentsRepo().LoadForWorker(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return parent, parent.AwaitingResult() && parent.ExitDigest() != "", nil
}

// overdueProbeReason is why a seed load's views are not probed when its
// probe did not answer in time.
var overdueProbeReason = fmt.Sprintf("the view probe did not answer within %s", viewprobe.Timeout)

// SettleOverdueProbes gives up, in one transaction, on every view probe that
// has not answered viewprobe.Timeout after it was written: its Run is
// withdrawn when it was never sent, or a Stop of it is written, the probe's
// try ends stopped, and the seed load it answers for reports each view not
// probed. A probe's late answer is then stored and changes nothing. It
// returns how many probes it gave up on.
func (s *Service) SettleOverdueProbes(ctx context.Context) (int, error) {
	settled := 0
	err := s.withTx(ctx, func(u uow.UnitOfWork) error {
		probes, err := u.DeploymentsRepo().LockOverdueProbes(ctx, viewprobe.Timeout)
		if err != nil {
			return err
		}
		for _, probe := range probes {
			withdrawn, err := u.WorkerIntentsRepo().WithdrawUnsentRun(ctx, probe.ID(), pkgmodel.IntentWithdrawalReasonProbeOverdue)
			if err != nil {
				return err
			}
			if !withdrawn {
				id := workerconn.Identity{TenantID: probe.TenantID(), WorkerID: probe.WorkerID()}
				if err := u.WorkerIntentsRepo().AddStop(ctx, id, probe.ID()); err != nil {
					return err
				}
				u.AfterCommit(func() { workerintents.Notify(s.deps.Intents, s.deps.Logger, id, workerconn.IntentKindStop) })
			}
			if err := probe.EndTry(model.Verdict{Stopped: true}, "", s.now()); err != nil {
				return err
			}
			if err := u.DeploymentsRepo().Save(ctx, probe); err != nil {
				return err
			}
			parent, waits, err := s.waitingLoad(ctx, u, probe)
			if err != nil {
				return err
			}
			if waits {
				parent.RecordProbes(viewprobe.NotProbed(parent.Facts(), overdueProbeReason))
				if err := s.settle(ctx, u, parent); err != nil {
					return err
				}
			}
			s.deps.Logger.Warn("A view probe did not answer in time; its seed load reports the views not probed",
				"probe", probe.ID(), "probe_of", probe.WorkerJob().ProbeOf, "run_withdrawn", withdrawn)
			settled++
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("settle the overdue view probes: %w", err)
	}
	return settled, nil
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
// A schema Job's try is decided by Jobs instead: it reports nothing to
// run-controller.
func (s *Service) settle(ctx context.Context, u uow.UnitOfWork, d *model.Deployment) error {
	verdict := classify(d)
	if d.Mode().IsWorkerJob() {
		return s.settleWorkerJob(ctx, u, d)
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

// classify judges d by its facts (model.Classify) and, when it failed, notes
// the fallback message of its reason, which a failure with no message of its
// own reports.
func classify(d *model.Deployment) model.Verdict {
	verdict := model.Classify(d.Facts())
	if !verdict.Succeeded && !verdict.Stopped {
		d.Observe(model.AttemptFacts{Reason: verdict.Reason, Message: model.FallbackMessage(verdict.Reason)})
	}
	return verdict
}

// settleWorkerJob decides how a schema Job's or a view probe's try ended,
// its facts recorded on d (a probe that ended with no exit record answers
// nothing): the failure message is the one a task's attempt would report.
func (s *Service) settleWorkerJob(ctx context.Context, u uow.UnitOfWork, d *model.Deployment) error {
	if d.Mode() == model.ModeViewProbe {
		return s.answerProbe(ctx, u, d, "")
	}
	message := reports.FailureMessage(d.Facts(), s.deps.ErrorMessageMaxLen)
	return s.deps.Jobs.Settle(ctx, workerjobs.StoreOf(u), d, message)
}

// SettleStopsOfOfflineWorkers settles each attempt of a worker asked to
// stop, and each schema Job's or view probe's try, that awaits its exit
// record while its worker has no working connection, once the moment no pod
// of it can run has passed (model.Deployment.NoPodRunsAfter, from the
// deadline its recipe gave its Job): Kubernetes enforced the Job's deadline
// in the worker's cluster, so the attempts asked to stop end stopped in one
// transaction, each report noting since when the worker is offline, and
// then each try fails in a transaction of its own (failWhileOffline); each
// frees its Job capacity. The worker's exit record, should it return, is
// answered stored and changes nothing. It returns how many it settled, and
// the errors of the tries it could not fail, which are left for the next
// pass.
func (s *Service) SettleStopsOfOfflineWorkers(ctx context.Context) (int, error) {
	settled := 0
	var tries []uuid.UUID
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
			if d.Mode().IsWorkerJob() {
				tries = append(tries, d.ID())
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
	// Each try fails in a transaction of its own, so one that cannot be
	// decided (its leg's result cannot be written) is logged and left for
	// the next pass, and keeps no other from settling.
	var errs []error
	for _, try := range tries {
		failed, err := s.failWhileOffline(ctx, try)
		if err != nil {
			errs = append(errs, fmt.Errorf("fail the try %s of an offline worker: %w", try, err))
			continue
		}
		if failed {
			settled++
		}
	}
	return settled, errors.Join(errs...)
}

// failWhileOffline fails, in a transaction of its own, the schema Job's or
// view probe's try id, whose worker has stayed offline past the moment no pod
// of it can run, and decides what follows as for any failed try (settle): a
// schema Job tries again, a probe leaves its views not probed. The try is
// locked again only while its worker is still offline
// (DeploymentRepository.LockOfflineTry), so a worker that reconnected since
// the pass found it sends its exit record instead. It reports false, and
// changes nothing, for a try that is no longer so.
func (s *Service) failWhileOffline(ctx context.Context, id uuid.UUID) (bool, error) {
	failed := false
	err := s.withTx(ctx, func(u uow.UnitOfWork) error {
		stop, now, found, err := u.DeploymentsRepo().LockOfflineTry(ctx, id)
		if err != nil || !found {
			return err
		}
		d := stop.Deployment
		if at, ok := d.NoPodRunsAfter(stop.JobDeadline); !ok || now.Before(at) {
			return nil
		}
		note, err := d.FailWhileOffline(stop.OfflineSince)
		if err != nil {
			return err
		}
		s.deps.Logger.Warn("A try of the worker's stayed unanswered until no pod of it could run; it fails",
			"mode", d.Mode(), "deployment_id", d.ID(), "worker", d.WorkerID(), "note", note)
		failed = true
		return s.settle(ctx, u, d)
	})
	return failed && err == nil, err
}

// FailUnansweredRuns fails each attempt, and each schema Job try
// (model.UnansweredRunModes), whose Run the worker has not answered once workerprotocol.UnansweredRunMargin has passed since its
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
// by side. An attempt is reported failed, which run-controller retries, and a
// schema Job's try is decided as any failed try (workerjobs), tried again and
// reported to nobody; either frees its Job capacity. It returns the attempt it locked, uuid.Nil once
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
			"mode", d.Mode(), "deployment_id", d.ID(), "task_id", cmd.TaskID, "attempt", cmd.Attempt, "worker", d.WorkerID(), "start_by", d.StartBy(),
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
	if d.Mode().IsWorkerJob() {
		// A schema Job's or a view probe's log is not kept: its exit record
		// carries its last lines and its result block.
		return "", "", nil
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
