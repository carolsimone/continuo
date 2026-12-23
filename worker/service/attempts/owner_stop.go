package attempts

import (
	"context"
	"log/slog"
	"slices"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// stopText is the platform text of an attempt the worker ended because
// execution-controller asked it to.
const stopText = "execution-controller asked the worker to stop the attempt"

// unknownText is the platform text of an attempt the worker holds nothing of.
const unknownText = "the worker holds no Job and no exit record of the attempt"

// stop acts on the Stop intent number for attempt att: it stops the attempt
// as stopAttempts does. An attempt the worker holds nothing of, in memory or
// in Kubernetes, needs nothing: execution-controller already settled it.
func (o *Owner) stop(ctx context.Context, number uint64, att string) {
	o.stopAttempts(ctx, o.logger.With("number", number, "attempt", att), number, "", []string{att})
}

// stopRun acts on the StopRun intent number for run runID: the worker
// remembers the run as stopped, so a later Run of it is refused with
// run_fenced, and stops, as stopAttempts does, every attempt the StopRun
// names and every Job labelled with the run. A named attempt the worker holds
// nothing of is answered with an exit record whose ending is unknown_attempt.
func (o *Owner) stopRun(ctx context.Context, number uint64, runID string, atts []string) {
	o.mu.Lock()
	o.fenced[runID] = o.now()
	o.mu.Unlock()
	o.stopAttempts(ctx, o.logger.With("number", number, "run", runID), number, runID, atts)
}

// stopAttempts stops the attempts atts, and, when runID is set, every Job
// labelled with that run. An attempt the worker follows, or finds a Job of in
// Kubernetes, is judged stopped and its Job deleted with its pods, every Job
// first, and no later intent is acted on until no pod of any of them can run
// again, however long that takes, so no retry starts beside a pod that still
// runs; each attempt then ends through its normal path, with an exit record
// that says stopped. The worker's "done up to" stays below the intent until
// then, so a worker that restarts meanwhile is sent it again. An attempt
// whose container already ended (it exited, or the Job finished) keeps its
// own result: the worker waits for its pods without deleting its Job. An
// attempt whose record is sealed has it sent again. One the worker holds
// nothing of, in memory or in Kubernetes, is answered unknown_attempt under a
// StopRun (runID set), since execution-controller awaits its exit record, and
// needs nothing under a Stop, whose attempt execution-controller settled
// already.
func (o *Owner) stopAttempts(ctx context.Context, log *slog.Logger, number uint64, runID string, atts []string) {
	o.mu.Lock()
	o.ledger.Pending(number)
	o.mu.Unlock()
	targets, unknown, ok := o.stopTargets(ctx, log, runID, atts)
	if !ok {
		return
	}
	var waiting []*held
	for _, h := range targets {
		if o.beginStop(ctx, log, h) {
			waiting = append(waiting, h)
		}
	}
	if !o.awaitStopped(ctx, log, waiting) {
		return
	}
	if runID != "" {
		recs := make([]attempt.Record, 0, len(unknown))
		for _, att := range unknown {
			log.Info("The StopRun names an attempt the worker holds nothing of", "attempt", att)
			recs = append(recs, attempt.Record{Attempt: att, Intent: number, Ending: pkgmodel.WorkerEndingUnknownAttempt, PlatformText: unknownText})
		}
		if len(recs) > 0 {
			o.noJobs(recs)
			return // Stored settles the intent once every record is stored.
		}
	} else if len(unknown) > 0 {
		log.Info("Stop of an attempt the worker holds nothing of; nothing to stop")
	}
	o.mu.Lock()
	o.ledger.Settled(number)
	o.mu.Unlock()
}

// stopTargets returns the attempts to stop: each of atts the worker follows
// or finds a Job of, and, when runID is set, each Job labelled with that run.
// A sealed record of one of them is sent again instead, and the attempts of
// atts the worker holds nothing of are returned as unknown. It lists the Jobs
// in Kubernetes, until Kubernetes answers, whenever a named attempt is
// neither followed nor sealed or runID is set, and reports false when the
// worker ends first. A named attempt whose Claim waits to adopt its Job has
// the Job adopted first (adoptPending), so the stop finds it.
func (o *Owner) stopTargets(ctx context.Context, log *slog.Logger, runID string, atts []string) (targets []*held, unknown []string, ok bool) {
	var rest, resend []string
	o.mu.Lock()
	for _, att := range atts {
		if h := o.heldAttempt(att); h != nil {
			targets = append(targets, h)
		} else if _, sealed := o.unstored[att]; sealed {
			resend = append(resend, att)
		} else {
			rest = append(rest, att)
		}
	}
	if runID != "" {
		for _, h := range o.held {
			if h.run == runID && !slices.Contains(targets, h) {
				targets = append(targets, h)
			}
		}
	}
	o.mu.Unlock()
	for _, att := range resend {
		log.Info("Stop of an attempt that already ended; its exit record is sent again", "attempt", att)
		o.resendAttempt(att)
	}
	if len(rest) == 0 && runID == "" {
		return targets, nil, true
	}
	if !o.adoptPending(ctx, log, rest) {
		return nil, nil, false
	}
	jobs, ok := o.listUntilAnswered(ctx, log)
	if !ok {
		return nil, nil, false
	}
	found := map[string]bool{}
	for _, j := range jobs {
		named := slices.Contains(rest, j.Attempt)
		if !named && (runID == "" || j.Run != runID) {
			continue
		}
		found[j.Attempt] = true
		o.mu.Lock()
		h := o.held[j.Name]
		_, sealed := o.unstored[j.Attempt]
		o.mu.Unlock()
		switch {
		case h != nil:
			if !slices.Contains(targets, h) {
				targets = append(targets, h)
			}
		case sealed:
			o.resendAttempt(j.Attempt)
		case j.Sealed != nil && j.StoredAt != nil:
			log.Info("Stop of an attempt whose exit record execution-controller stored; nothing to stop", "job_name", j.Name)
		case j.Sealed != nil:
			u := o.sealedOn(ctx, j)
			o.mu.Lock()
			o.unstored[j.Attempt] = u
			o.mu.Unlock()
			log.Info("Stop of an attempt whose Job holds its exit record; the record is sent", "job_name", j.Name)
			o.resendAttempt(j.Attempt)
		default:
			o.mu.Lock()
			if h = o.held[j.Name]; h == nil {
				h = heldOf(j)
				o.held[j.Name] = h
			}
			o.mu.Unlock()
			log.Warn("A Job of the attempt exists that the worker did not follow; it is stopped", "job_name", j.Name)
			targets = append(targets, h)
		}
	}
	for _, att := range rest {
		if !found[att] {
			unknown = append(unknown, att)
		}
	}
	return targets, unknown, true
}

// adoptPending answers the pending Claim of each attempt of atts whose Job
// Kubernetes refused to let the worker adopt, again every StopPoll until
// Kubernetes answers, holding up the intent being acted on: a stop acted on
// while the Claim still waits would find no Job, and the Job, once the Claim
// adopted it, would run on unstopped. It reports false when the worker ends
// first.
func (o *Owner) adoptPending(ctx context.Context, log *slog.Logger, atts []string) bool {
	warn := o.warnEvery()
	for _, att := range atts {
		for {
			o.mu.Lock()
			c, pending := o.claims[att]
			o.mu.Unlock()
			if !pending {
				break
			}
			o.answerFromJobs(ctx, c, att, 1)
			o.mu.Lock()
			_, pending = o.claims[att]
			o.mu.Unlock()
			if !pending {
				break
			}
			if warn() {
				log.Warn("The Claim of an attempt to stop waits to adopt its Job; the worker tries again", "attempt", att)
			}
			select {
			case <-time.After(o.cfg.StopPoll):
			case <-ctx.Done():
				return false
			}
		}
	}
	return true
}

// listUntilAnswered lists the worker's Jobs, again every StopPoll while
// Kubernetes fails to answer, holding up the intent being acted on, and
// reports false when the worker ends first.
func (o *Owner) listUntilAnswered(ctx context.Context, log *slog.Logger) ([]ports.HeldJob, bool) {
	warn := o.warnEvery()
	for {
		jobs, err := o.jobs.List(ctx)
		if err == nil {
			return jobs, true
		}
		if warn() {
			log.Warn("Listing the worker's Jobs failed; the worker waits and lists them again", "error", err)
		}
		select {
		case <-time.After(o.cfg.StopPoll):
		case <-ctx.Done():
			return nil, false
		}
	}
}

// beginStop stops the attempt h unless it already reached its own end, and
// reports whether its pods are still to be waited for. It decides on a live
// read, since deleting the Job cannot be undone. An attempt that ended keeps
// its own result and needs no wait. One whose container already exited, or
// whose Job finished, keeps its own result too: its Job is not deleted, and
// its pods are waited for. Any other is judged stopped, the judgement noted
// on its Job, and its Job deleted, unless the worker ended it itself and
// deleted its Job already, or deletes it now: its own judgement stands, and
// its pods are waited for.
func (o *Owner) beginStop(ctx context.Context, log *slog.Logger, h *held) bool {
	if obs, err := o.observe(ctx, h, o.jobs.ObserveLive); err == nil {
		switch {
		case obs.Ended():
			log.Info("The attempt ended before the stop reached the worker; it keeps its own result", "job_name", h.name)
			return false
		case obs.Decided():
			log.Info("The attempt's container ended before the stop reached the worker; it keeps its own result", "job_name", h.name)
			return true
		}
	}
	judged := o.judge(h, attempt.Judged{Ending: pkgmodel.WorkerEndingStopped, Text: stopText})
	o.mu.Lock()
	deleted := h.deleted || h.deleting
	o.mu.Unlock()
	if deleted {
		log.Info("The worker already ended the attempt and deletes or deleted its Job; the stop waits for its pods", "job_name", h.name, "ending", judged.Ending)
		return true
	}
	log.Warn("Stopping an attempt; its Job is deleted", "job_name", h.name, "ending", judged.Ending)
	o.endJudged(ctx, h, judged)
	return true
}

// awaitStopped waits until no pod of any of the attempts hs can run again,
// however long that takes, deleting the Job of an attempt judged stopped
// until its Delete went through (ensureDeleted), and logging every StopWarn
// that it still waits. It reads the watch's copy every StopPoll. It reads
// again live an attempt the copy shows ended, since the next intent may
// start a pod once none of these can run, and one whose judged Job the copy
// shows due to be deleted, which it deletes only on that live read. It
// reports false when the worker ends first.
func (o *Owner) awaitStopped(ctx context.Context, log *slog.Logger, hs []*held) bool {
	warnAt := o.now().Add(o.cfg.StopWarn)
	warn := o.warnEvery()
	for len(hs) > 0 {
		var left []*held
		for _, h := range hs {
			obs, err := o.observe(ctx, h, o.jobs.Observe)
			live := false
			if err == nil && (obs.Ended() || o.deleteDue(h, obs)) {
				obs, err = o.observe(ctx, h, o.jobs.ObserveLive)
				live = true
			}
			switch {
			case err != nil:
				if warn() {
					log.Warn("Reading the Job failed; read again", "job_name", h.name, "error", err)
				}
				left = append(left, h)
				continue
			case obs.Ended():
				continue
			}
			if live {
				o.ensureDeleted(ctx, h, obs)
			}
			left = append(left, h)
		}
		if hs = left; len(hs) == 0 {
			return true
		}
		if !o.now().Before(warnAt) {
			log.Warn("A pod of a stopped attempt may still run; the next intent waits for it", "attempts_waiting", len(hs))
			warnAt = o.now().Add(o.cfg.StopWarn)
		}
		select {
		case <-time.After(o.cfg.StopPoll):
		case <-ctx.Done():
			return false
		}
	}
	return true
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
