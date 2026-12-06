// Package observer follows every attempt execution-controller started to its
// end. A watch on Jobs and pods queues a Job's name whenever either changes
// (and every existing Job's when it starts), and a resync queues the Job of
// every started deployment each minute.
// Workers take names off the queue, record what the cache shows of the
// attempt, end an attempt that cannot start, and report the attempt's result
// once every pod of it is finished or gone. A live Job that no started
// deployment deploys is deleted when its run is fenced, or when its
// deployment ended failed before deploying it; any other such Job is left
// for a dispatch of its attempt to adopt.
package observer

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/service/outcomes"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/google/uuid"
)

// Defaults for the zero fields of Config.
const (
	defaultMissingGrace   = 2 * time.Minute
	defaultStopAlertAfter = 15 * time.Minute
	defaultWorkers        = 8
	defaultResync         = time.Minute
	defaultLogIOTimeout   = 20 * time.Second

	// processTimeout bounds the processing of one name: a log read and its
	// uploads, a view probe, one transaction and a few Kubernetes calls.
	processTimeout = 2 * time.Minute

	// probeTimeout bounds the probe of the views a seed's load may have left
	// stale.
	probeTimeout = 40 * time.Second

	// liveRecheck is when an attempt the cache shows ended, but a live read
	// does not, is checked again; the watch event that catches the cache up
	// usually comes sooner.
	liveRecheck = 5 * time.Second
)

// Config holds the observer's clocks and limits. Every zero duration and a
// zero Workers select the defaults above; StartTimeout has no default.
type Config struct {
	// StartTimeout is how long a Job's pod may take, after the Job is created,
	// to start any container, init or main; past it the attempt is ended. Work
	// an init container does once it runs does not count.
	StartTimeout time.Duration
	// MissingGrace is how long a deployment must have been starting or
	// running before a Job absent from the cache can count as missing.
	MissingGrace time.Duration
	// StopAlertAfter is how long a pod may await its stop before the alert.
	StopAlertAfter time.Duration
	// Workers is how many names are processed at once.
	Workers int
	// ResyncInterval is how often the Job of every started deployment is
	// queued again.
	ResyncInterval time.Duration
	// ErrorMessageMaxLen truncates the error message reported for a failed
	// attempt; LogTailLines is how many trailing log lines feed it.
	ErrorMessageMaxLen int
	LogTailLines       int64
	// LogIOTimeout bounds one pod-log read and its uploads.
	LogIOTimeout time.Duration
}

// Deps are the observer's collaborators. Cancelled reads the run fence
// outside any transaction.
type Deps struct {
	NewUoW      func() uow.UnitOfWork
	Observed    repository.ObservedDeployments
	Cancelled   repository.CancelledRunsRepository
	Cache       ports.JobCache
	Lookup      ports.JobLookup
	Terminator  ports.JobTerminator
	Logs        ports.PodLogReader
	Prober      ports.ViewProber
	Uploader    ports.LogUploader
	Queue       ports.ObservationQueue
	Outcomes    *outcomes.Recorder
	Metrics     ports.ObserverMetrics
	StopMetrics ports.StopMetrics
	Logger      *slog.Logger
}

// Observer follows attempts to their end; see the package documentation.
type Observer struct {
	cfg  Config
	deps Deps
	now  func() time.Time
}

// New builds an Observer; zero fields of cfg select the defaults.
func New(cfg Config, deps Deps) *Observer {
	if cfg.MissingGrace == 0 {
		cfg.MissingGrace = defaultMissingGrace
	}
	if cfg.StopAlertAfter == 0 {
		cfg.StopAlertAfter = defaultStopAlertAfter
	}
	if cfg.Workers == 0 {
		cfg.Workers = defaultWorkers
	}
	if cfg.ResyncInterval == 0 {
		cfg.ResyncInterval = defaultResync
	}
	if cfg.LogIOTimeout == 0 {
		cfg.LogIOTimeout = defaultLogIOTimeout
	}
	return &Observer{cfg: cfg, deps: deps, now: time.Now}
}

// Run starts the workers and resyncs now and every ResyncInterval until ctx
// ends; it then shuts the queue down and waits for the workers.
func (o *Observer) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	for range o.cfg.Workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for o.processNext(ctx) {
			}
		}()
	}
	ticker := time.NewTicker(o.cfg.ResyncInterval)
	defer ticker.Stop()
	for {
		if err := o.Resync(ctx); err != nil && ctx.Err() == nil {
			o.deps.Logger.Error("Queueing the started deployments failed", "error", err)
		}
		select {
		case <-ctx.Done():
			o.deps.Queue.ShutDown()
			wg.Wait()
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// Resync queues the Job of every started deployment and every Job the cache
// holds that can still run a pod (ports.JobCache.JobNames), each name once,
// so no attempt waits on a watch event that was missed, and a Job no
// deployment deploys is judged again: one of a run fenced since the watch
// last saw it is deleted.
func (o *Observer) Resync(ctx context.Context) error {
	names, err := o.deps.Observed.ListObservedJobNames(ctx)
	if err != nil {
		return err
	}
	queued := make(map[string]bool, len(names))
	for _, name := range append(names, o.deps.Cache.JobNames()...) {
		if !queued[name] {
			queued[name] = true
			o.deps.Queue.Add(name)
		}
	}
	return nil
}

// processNext processes one queued name; it reports false once the queue is
// shut down. A failed name is queued again after a growing backoff.
func (o *Observer) processNext(ctx context.Context) bool {
	name, shutdown := o.deps.Queue.Get()
	if shutdown {
		return false
	}
	defer o.deps.Queue.Done(name)
	if err := o.Process(ctx, name); err != nil {
		if ctx.Err() == nil {
			o.deps.Logger.Warn("Observing a Job failed; it is retried", "job_name", name, "error", err)
			o.deps.Queue.Retry(name)
		}
		return true
	}
	o.deps.Queue.Forget(name)
	return true
}

// Process observes the attempt of jobName's deployment once. A name whose
// deployment awaits no result is ignored, and one whose attempt the worker
// runs only has its Job deleted when the attempt was asked to stop; a name no deployment deployed is
// judged by reapUnowned. Until the cache has synced, the name is queued again
// a second later: an absence from it means nothing yet.
func (o *Observer) Process(ctx context.Context, jobName string) error {
	if !o.deps.Cache.Synced() {
		o.deps.Queue.AddAfter(jobName, time.Second)
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, processTimeout)
	defer cancel()

	dep, err := o.deps.Observed.GetByJobName(ctx, jobName)
	if errors.Is(err, sql.ErrNoRows) {
		return o.reapUnowned(ctx, jobName, o.deps.Cache.Observe(jobName))
	}
	if err != nil {
		return err
	}
	if dep.RunsOnWorker() {
		return o.stopWorkerJob(ctx, dep)
	}
	if !dep.AwaitingResult() {
		o.deps.Metrics.AwaitingPodStop(jobName, false)
		return nil
	}
	obs := o.deps.Cache.Observe(jobName)
	now := o.now()
	switch {
	case dep.Status() == model.StatusTerminating:
		return o.processTerminating(ctx, dep, obs, now)
	case !obs.JobPresent:
		return o.processAbsent(ctx, dep, obs, now)
	case obs.Ended():
		return o.finish(ctx, dep, obs, now)
	}
	if reason, msg, ok := obs.StartError(); ok {
		return o.terminate(ctx, dep, obs, reason, msg, now)
	}
	if deployed := dep.DeployedAt(); deployed != nil && !obs.Started() && dep.Facts().StartedAt == nil {
		waited := now.Sub(*deployed)
		if waited >= o.cfg.StartTimeout {
			return o.terminate(ctx, dep, obs, pkgmodel.FailureReasonStartTimeout, obs.StartTimeoutMessage(o.cfg.StartTimeout), now)
		}
		o.deps.Queue.AddAfter(jobName, o.cfg.StartTimeout-waited)
	}
	return o.record(ctx, dep, obs, now)
}

// stopWorkerJob deletes the Job of an attempt the worker runs that was asked
// to stop, at every pass until the worker's exit record settles it: the
// worker may create the Job after the deletion the stop made, and a
// deletion that fails is retried with the name's backoff. The worker follows
// its Jobs and reports their end, so nothing else is done for its attempts.
func (o *Observer) stopWorkerJob(ctx context.Context, dep *model.Deployment) error {
	if dep.Status() != model.StatusTerminating {
		return nil
	}
	return o.deps.Terminator.DeleteJob(ctx, dep.JobName())
}

// Reasons a Job no deployment deployed is deleted for.
const (
	reapFencedRun       = "fenced_run"
	reapEndedUndeployed = "ended_undeployed"
)

// reapUnowned judges a Job that no deployment created or adopted. A Job that
// is present and not being deleted is deleted when its run is fenced (its
// run-id label names a cancelled run), or when its deployment ended
// failed before deploying it, so Kubernetes created it after the create call
// reported failure. A Job's deployment is the one of the attempt its labels
// name, since two nodes of one run can share a truncated Job name; a Job with
// no attempt labels (a release leg's) is judged by the newest deployment of
// its name. Any other such Job is left alone: a dispatch of its attempt
// adopts it, or the launch creating it records it.
func (o *Observer) reapUnowned(ctx context.Context, jobName string, obs model.JobObservation) error {
	if !obs.JobPresent || obs.JobDeleting {
		return nil
	}
	reason := ""
	if runID, err := uuid.Parse(obs.JobRunID); err == nil {
		fenced, err := o.deps.Cancelled.Exists(ctx, runID)
		if err != nil {
			return fmt.Errorf("read the fence of run %s: %w", runID, err)
		}
		if fenced {
			reason = reapFencedRun
		}
	}
	if reason == "" {
		ended, err := o.endedUndeployed(ctx, jobName, obs)
		if err != nil {
			return err
		}
		if !ended {
			return nil
		}
		reason = reapEndedUndeployed
	}
	if err := o.deps.Terminator.DeleteJob(ctx, jobName); err != nil {
		return err
	}
	o.deps.Logger.Warn("Deleted a Job no deployment deploys", "job_name", jobName, "reason", reason,
		"run_id", obs.JobRunID, "task_id", obs.JobTaskID, "attempt", obs.JobAttempt)
	o.deps.StopMetrics.JobReaped(reason)
	return nil
}

// endedUndeployed reports whether the deployment of the Job obs shows ended
// failed before deploying it: the attempt its task-id and attempt labels
// name, or, for a Job with neither label, the newest deployment of jobName. A
// Job whose labels name no readable attempt is not judged ended.
func (o *Observer) endedUndeployed(ctx context.Context, jobName string, obs model.JobObservation) (bool, error) {
	if obs.JobTaskID == "" && obs.JobAttempt == "" {
		return o.deps.Observed.NameEndedUndeployed(ctx, jobName)
	}
	taskID, err := uuid.Parse(obs.JobTaskID)
	if err != nil {
		return false, nil
	}
	attempt, err := strconv.Atoi(obs.JobAttempt)
	if err != nil {
		return false, nil
	}
	return o.deps.Observed.EndedUndeployed(ctx, taskID, attempt)
}

// processTerminating waits for the pods of an attempt execution-controller
// ended, deleting its Job again if the deletion did not take, and reports the
// attempt once they are gone.
func (o *Observer) processTerminating(ctx context.Context, dep *model.Deployment, obs model.JobObservation, now time.Time) error {
	if obs.JobPresent && !obs.JobDeleting {
		if err := o.deps.Terminator.DeleteJob(ctx, dep.JobName()); err != nil {
			return err
		}
	}
	if obs.Ended() {
		return o.finish(ctx, dep, obs, now)
	}
	return o.record(ctx, dep, obs, now)
}

// processAbsent handles a started deployment whose Job the cache does not
// hold. The cache trails the API, so the Job counts as missing only once the
// deployment has been starting or running for MissingGrace and a live read
// finds no Job; the attempt is then reported once every pod the live read
// lists has finished, from what was seen of it, or as job_missing when nothing
// seen shows how it ended.
func (o *Observer) processAbsent(ctx context.Context, dep *model.Deployment, obs model.JobObservation, now time.Time) error {
	age, err := o.deps.Observed.StateAge(ctx, dep.ID())
	if err != nil {
		return err
	}
	if age < o.cfg.MissingGrace {
		o.deps.Queue.AddAfter(dep.JobName(), o.cfg.MissingGrace-age)
		return nil
	}
	live, err := o.deps.Lookup.ObserveLive(ctx, dep.JobName())
	if err != nil {
		return err
	}
	if live.JobPresent {
		o.deps.Queue.AddAfter(dep.JobName(), o.cfg.MissingGrace)
		return nil
	}
	if !live.Ended() {
		// A pod of the missing Job has not finished: wait for it.
		return o.record(ctx, dep, live, now)
	}
	return o.settleEnded(ctx, dep, obs, live, model.AttemptFacts{Reason: pkgmodel.FailureReasonJobMissing,
		Message: "the Job is gone from Kubernetes and nothing seen of the attempt shows how it ended"}, now)
}

// record stores what obs shows of an attempt that has not ended. A starting
// deployment whose main container started moves to running and, for a
// production attempt, is reported running. The log of a pod awaiting its stop
// is read at once, since the pod may vanish.
func (o *Observer) record(ctx context.Context, dep *model.Deployment, obs model.JobObservation, now time.Time) error {
	var logFacts model.AttemptFacts
	if obs.AwaitingStop() && dep.Facts().LogKey == "" && obs.Started() {
		logFacts = o.readLogs(ctx, dep)
	}
	locked, err := o.inTx(ctx, dep.JobName(), func(u uow.UnitOfWork, d *model.Deployment) error {
		changed := d.Observe(obs.Facts(now))
		if d.Observe(logFacts) {
			changed = true
		}
		if obs.MainStarted() && d.Status() == model.StatusStarting {
			if _, err := d.MarkRunning(); err != nil {
				return err
			}
			changed = true
			if err := o.reportRunning(ctx, u, d); err != nil {
				return err
			}
		}
		if !changed {
			return nil
		}
		return u.DeploymentsRepo().Save(ctx, d)
	})
	if err != nil || locked == nil {
		return err
	}
	o.checkStop(locked, obs, now)
	return nil
}

// terminate ends an attempt that cannot run: one transaction records why and
// moves the deployment to terminating, which keeps its Job capacity; the Job is then
// deleted with its pods. The attempt is reported once they are gone.
func (o *Observer) terminate(ctx context.Context, dep *model.Deployment, obs model.JobObservation,
	reason pkgmodel.FailureReason, message string, now time.Time) error {
	locked, err := o.inTx(ctx, dep.JobName(), func(u uow.UnitOfWork, d *model.Deployment) error {
		d.Observe(obs.Facts(now))
		if err := d.BeginTermination(reason, message); err != nil {
			return err
		}
		return u.DeploymentsRepo().Save(ctx, d)
	})
	if err != nil || locked == nil {
		return err
	}
	o.deps.Logger.Warn("Ending an attempt that cannot run; its Job is deleted",
		"job_name", dep.JobName(), "failure_reason", locked.Facts().Reason, "message", locked.Facts().Message)
	return o.deps.Terminator.DeleteJob(ctx, dep.JobName())
}

// finish reports an attempt the cache shows ended, once a live read confirms
// it: the cache trails the API (the pod watch can trail the Job watch), so a
// pod it has not delivered yet may still run. Until the API shows the attempt
// ended too (every pod of it finished or gone, and its Job finished, being
// deleted or gone), what the read shows is recorded and the attempt is checked
// again.
func (o *Observer) finish(ctx context.Context, dep *model.Deployment, obs model.JobObservation, now time.Time) error {
	live, err := o.deps.Lookup.ObserveLive(ctx, dep.JobName())
	if err != nil {
		return err
	}
	if !live.Ended() {
		o.deps.Queue.AddAfter(dep.JobName(), liveRecheck)
		return o.record(ctx, dep, live, now)
	}
	return o.settleEnded(ctx, dep, obs, live, model.AttemptFacts{}, now)
}

// settleEnded settles an attempt a live read shows ended: it reads the log if
// none is kept yet, probes the views a late-binding seed load may have left
// stale, and, in one transaction, records what the cache and the live read
// show. It adds unexplained only when the recorded facts cannot explain the
// outcome, then classifies the attempt and writes its result. The row is locked
// by then, so what every replica recorded counts.
func (o *Observer) settleEnded(ctx context.Context, dep *model.Deployment, obs, live model.JobObservation,
	unexplained model.AttemptFacts, now time.Time) error {
	var logs model.AttemptFacts
	if dep.Facts().LogKey == "" && (obs.Started() || live.Started()) {
		logs = o.readLogs(ctx, dep)
	}
	// The facts the transaction will settle on, as far as they can be known
	// before it: the probe waits on a Job, which no transaction may do.
	facts := dep.Facts()
	endedFacts(func(f model.AttemptFacts) { facts, _ = facts.Merge(f) }, func() model.AttemptFacts { return facts },
		obs, live, logs, unexplained, now)
	probes := o.probeViews(ctx, dep, facts)
	_, err := o.inTx(ctx, dep.JobName(), func(u uow.UnitOfWork, d *model.Deployment) error {
		endedFacts(func(f model.AttemptFacts) { d.Observe(f) }, d.Facts, obs, live, logs, unexplained, now)
		d.RecordProbes(probes)
		verdict := model.Classify(d.Facts())
		if !verdict.Succeeded && !verdict.Stopped {
			d.Observe(model.AttemptFacts{Reason: verdict.Reason, Message: model.FallbackMessage(verdict.Reason)})
		}
		return o.settle(ctx, u, d, verdict, now)
	})
	o.deps.Metrics.AwaitingPodStop(dep.JobName(), false)
	return err
}

// endedFacts hands observe, in the order they count, the facts settleEnded
// settles an ended attempt on; current returns the facts observed so far.
func endedFacts(observe func(model.AttemptFacts), current func() model.AttemptFacts,
	obs, live model.JobObservation, logs, unexplained model.AttemptFacts, now time.Time) {
	observe(obs.Facts(now))
	observe(live.Facts(now))
	observe(logs)
	if v := model.Classify(current()); !v.Succeeded && !v.Stopped && v.Reason == pkgmodel.FailureReasonNodeLost {
		observe(unexplained)
	}
}

// checkStop raises the alert on an attempt whose pod has awaited its stop
// for StopAlertAfter, and queues the attempt to be checked again until then.
func (o *Observer) checkStop(dep *model.Deployment, obs model.JobObservation, now time.Time) {
	since := dep.Facts().AwaitingStopSince
	if !obs.AwaitingStop() || since == nil {
		o.deps.Metrics.AwaitingPodStop(dep.JobName(), false)
		return
	}
	waited := now.Sub(*since)
	if waited < o.cfg.StopAlertAfter {
		o.deps.Queue.AddAfter(dep.JobName(), o.cfg.StopAlertAfter-waited)
		return
	}
	o.deps.Metrics.AwaitingPodStop(dep.JobName(), true)
	for _, p := range obs.Pods {
		if !p.Finished() {
			o.deps.Logger.Error("A pod has not stopped and its attempt waits for it. If its node is lost, "+
				"run `kubectl delete pod --force --grace-period=0` on it in the Job namespace: the attempt then ends as node_lost",
				"job_name", dep.JobName(), "pod", p.Name, "waited", waited.Round(time.Second).String())
		}
	}
}

// inTx runs fn on jobName's deployment, locked, in one transaction, and
// returns the deployment fn saw. It returns nil, and runs nothing, when the
// deployment is gone or awaits no result: another worker or replica already
// settled it.
func (o *Observer) inTx(ctx context.Context, jobName string, fn func(uow.UnitOfWork, *model.Deployment) error) (*model.Deployment, error) {
	u := o.deps.NewUoW()
	if err := u.Begin(ctx); err != nil {
		return nil, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = u.Rollback()
		}
	}()
	d, err := u.DeploymentsRepo().LoadByJobName(ctx, jobName)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !d.AwaitingResult() {
		return nil, nil
	}
	if err := fn(u, d); err != nil {
		return nil, err
	}
	if err := u.Commit(); err != nil {
		return nil, err
	}
	committed = true
	return d, nil
}
