package attempts

import (
	"context"
	"log/slog"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// stopText is the platform text of an attempt the worker ended because
// execution-controller asked it to.
const stopText = "execution-controller asked the worker to stop the attempt"

// stop acts on the Stop intent number for attempt att. An attempt the worker
// follows, or finds a Job of in Kubernetes, is judged stopped and its Job
// deleted with its pods, and no later intent is acted on until no pod of the
// attempt can run again, however long that takes, so no retry starts beside a
// pod that still runs; the attempt then ends through its normal path, with an
// exit record that says stopped. The worker's "done up to" stays below the
// Stop until then, so a worker that restarts meanwhile is sent it again. An
// attempt whose pods had all finished before the Stop reached the worker keeps
// its own result. An attempt whose record is sealed has it sent again, and one
// the worker holds nothing of, in memory or in Kubernetes, needs nothing.
func (o *Owner) stop(ctx context.Context, number uint64, att string) {
	log := o.logger.With("number", number, "attempt", att)
	o.mu.Lock()
	o.ledger.Pending(number)
	h := o.heldAttempt(att)
	_, sealed := o.unstored[att]
	o.mu.Unlock()
	done := true
	switch {
	case h != nil:
		done = o.stopHeld(ctx, log, h)
	case sealed:
		log.Info("Stop of an attempt that already ended; its exit record is sent again")
		o.resendAttempt(att)
	default:
		done = o.stopUntracked(ctx, log, att)
	}
	if done {
		o.mu.Lock()
		o.ledger.Settled(number)
		o.mu.Unlock()
	}
}

// stopUntracked stops attempt att, which the worker does not follow, by what
// Kubernetes holds of it: a Job whose record is sealed has it sent, a Job
// without one is followed and stopped, and none at all needs nothing. It lists
// the Jobs until Kubernetes answers, and reports false when the worker ends
// first.
func (o *Owner) stopUntracked(ctx context.Context, log *slog.Logger, att string) bool {
	var job ports.HeldJob
	var found bool
	warn := o.warnEvery()
	for {
		var err error
		if job, found, err = o.jobOfAttempt(ctx, att, 1); err == nil {
			break
		}
		if warn() {
			log.Warn("Listing the worker's Jobs failed; the Stop waits and lists them again", "error", err)
		}
		select {
		case <-time.After(o.cfg.StopPoll):
		case <-ctx.Done():
			return false
		}
	}
	switch {
	case !found:
		log.Info("Stop of an attempt the worker holds nothing of; nothing to stop")
		return true
	case job.Sealed != nil && job.StoredAt != nil:
		log.Info("Stop of an attempt whose exit record execution-controller stored; nothing to stop", "job_name", job.Name)
		return true
	case job.Sealed != nil:
		o.mu.Lock()
		o.unstored[att] = &unstored{record: *job.Sealed, job: job.Name}
		o.mu.Unlock()
		log.Info("Stop of an attempt whose Job holds its exit record; the record is sent", "job_name", job.Name)
		o.resendAttempt(att)
		return true
	}
	o.mu.Lock()
	h := o.held[job.Name]
	if h == nil {
		h = heldOf(job)
		o.held[job.Name] = h
	}
	o.mu.Unlock()
	log.Warn("A Job of the attempt exists that the worker did not follow; it is stopped", "job_name", job.Name)
	return o.stopHeld(ctx, log, h)
}

// stopHeld judges the attempt h stopped and waits until its pods are gone,
// however long that takes, logging every StopWarn that it still waits. It
// reports false when the worker ends first.
func (o *Owner) stopHeld(ctx context.Context, log *slog.Logger, h *held) bool {
	if obs, err := o.jobs.Observe(ctx, h.name); err == nil && obs.Ended() {
		log.Info("The attempt ended before the Stop reached the worker; it keeps its own result", "job_name", h.name)
		return true
	}
	judged := o.judge(h, attempt.Judged{Ending: pkgmodel.WorkerEndingStopped, Text: stopText})
	log.Warn("Stopping an attempt; its Job is deleted", "job_name", h.name, "ending", judged.Ending)
	warnAt := o.now().Add(o.cfg.StopWarn)
	warn := o.warnEvery()
	for {
		obs, err := o.jobs.Observe(ctx, h.name)
		switch {
		case err != nil:
			if warn() {
				log.Warn("Reading the Job failed; read again", "job_name", h.name, "error", err)
			}
		case obs.Ended():
			return true
		case obs.JobPresent && !obs.JobDeleting:
			o.endJudged(ctx, h, judged)
		}
		if !o.now().Before(warnAt) {
			log.Warn("A pod of a stopped attempt may still run; the next intent waits for it", "job_name", h.name)
			warnAt = o.now().Add(o.cfg.StopWarn)
		}
		select {
		case <-time.After(o.cfg.StopPoll):
		case <-ctx.Done():
			return false
		}
	}
}

// warnEvery returns a function that reports true at most once every StopWarn,
// so a failure that repeats at every poll is logged once in a while.
func (o *Owner) warnEvery() func() bool {
	var next time.Time
	return func() bool {
		if now := o.now(); !now.Before(next) {
			next = now.Add(o.cfg.StopWarn)
			return true
		}
		return false
	}
}
