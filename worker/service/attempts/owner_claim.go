package attempts

import (
	"context"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// claim acts on the Claim intent number for attempt att: it tells what the
// worker holds of it and starts nothing. An attempt it follows is reported
// accepted, with the main container's start when it has one; one whose record
// is sealed has the record sent too, whether or not execution-controller
// stored it (a Job kept for debugging still holds it); one of which the
// worker holds no Job of its own adopts the Job adoptable describes, which an
// execution-controller of an earlier version created, when it exists; and one
// the worker holds nothing of is answered with an exit record whose ending is
// unknown_attempt, which waits to be stored like the record of a Run that got
// no Job: it has no Job to be noted on.
func (o *Owner) claim(ctx context.Context, number uint64, att string, adoptable protocol.AdoptableJob) {
	o.mu.Lock()
	o.ledger.Acted(number)
	h := o.heldAttempt(att)
	u := o.unstored[att]
	o.mu.Unlock()
	switch {
	case h != nil:
		o.reportHeld(h)
		return
	case u != nil:
		if u.job != "" {
			o.emitAccepted(att, u.record.Intent)
		}
		o.resendAttempt(att)
		return
	}
	o.answerFromJobs(ctx, pendingClaim{number: number, adoptable: adoptable}, att, o.cfg.CreateTries)
}

// pendingClaim is a Claim whose answer waits for Kubernetes: its number and
// the Job it names for the worker to adopt.
type pendingClaim struct {
	number    uint64
	adoptable protocol.AdoptableJob
}

// answerFromJobs answers the Claim c of attempt att, which the worker does
// not follow and holds no record of, from the Jobs Kubernetes lists: a Job of
// the attempt that holds a sealed record is reported with its record, one
// that holds none is followed from now on; with no Job of the attempt, the
// Job the Claim names for adoption is adopted (ports.Jobs.Adopt), noted with
// the Claim's number as the intent the worker acted on, and followed from now
// on; none at all is answered unknown_attempt. While Kubernetes cannot list
// the Jobs, or refuses the adoption, the Claim stays pending: "done up to" is
// held below it, so a worker that restarts meanwhile is sent the Claim again,
// and answerPendingClaims tries again, once, at each check.
func (o *Owner) answerFromJobs(ctx context.Context, c pendingClaim, att string, tries int) {
	log := o.logger.With("number", c.number, "attempt", att)
	job, found, err := o.jobOfAttempt(ctx, att, tries)
	if err == nil && !found && c.adoptable.Name != "" {
		if job, found, err = o.jobs.Adopt(ctx, att, c.number, c.adoptable); found {
			log.Info("Adopted the Job an earlier execution-controller created for the attempt", "job_name", job.Name)
		}
	}
	if err != nil {
		log.Error("Listing or adopting the attempt's Job failed; the Claim is answered once it can be", "error", err)
		o.mu.Lock()
		o.ledger.Pending(c.number)
		o.claims[att] = c
		o.mu.Unlock()
		return
	}
	o.mu.Lock()
	delete(o.claims, att)
	o.ledger.Settled(c.number)
	o.mu.Unlock()
	switch {
	case found && job.Sealed != nil:
		// The record waits to be stored like any sealed one, so it is sent again
		// until execution-controller answers, and a snapshot lists it.
		o.mu.Lock()
		o.unstored[att] = &unstored{record: *job.Sealed, job: job.Name}
		o.mu.Unlock()
		o.emitAccepted(att, job.Intent)
		o.resendAttempt(att)
	case found:
		o.mu.Lock()
		h := o.held[job.Name]
		if h == nil {
			h = heldOf(job)
			o.held[job.Name] = h
		}
		o.mu.Unlock()
		o.reportHeld(h)
	default:
		log.Info("The worker holds no Job and no exit record of the attempt")
		o.noJob(attempt.Record{Attempt: att, Intent: c.number, Ending: pkgmodel.WorkerEndingUnknownAttempt,
			PlatformText: "the worker holds no Job and no exit record of the attempt"})
	}
}

// answerPendingClaims answers again each Claim that waited for Kubernetes to
// list the worker's Jobs or to let it adopt one.
func (o *Owner) answerPendingClaims(ctx context.Context) {
	o.mu.Lock()
	pending := make(map[string]pendingClaim, len(o.claims))
	for att, c := range o.claims {
		pending[att] = c
	}
	o.mu.Unlock()
	for att, c := range pending {
		o.answerFromJobs(ctx, c, att, 1)
	}
}

// jobOfAttempt finds the Job of attempt att among the Jobs of the worker,
// listing them up to tries times, with a growing wait, while Kubernetes fails
// to list them.
func (o *Owner) jobOfAttempt(ctx context.Context, att string, tries int) (ports.HeldJob, bool, error) {
	wait := o.cfg.CreateBackoff
	var err error
	for try := 1; try <= tries; try++ {
		var jobs []ports.HeldJob
		if jobs, err = o.jobs.List(ctx); err == nil {
			for _, j := range jobs {
				if j.Attempt == att {
					return j, true, nil
				}
			}
			return ports.HeldJob{}, false, nil
		}
		if try < tries {
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return ports.HeldJob{}, false, ctx.Err()
			}
			wait *= 2
		}
	}
	return ports.HeldJob{}, false, err
}

// reportHeld tells that the worker follows h's attempt, with the main
// container's start when it was reported.
func (o *Owner) reportHeld(h *held) {
	o.mu.Lock()
	p := protocol.Progress{Attempt: h.attempt, AcceptedIntent: h.intent, Running: runningOf(h), DoneUpTo: o.ledger.DoneUpTo()}
	o.mu.Unlock()
	o.emit(protocol.Outgoing{Progress: &p})
}

// emitAccepted tells that the worker acted on the Run intent of attempt att.
func (o *Owner) emitAccepted(att string, intent uint64) {
	o.mu.Lock()
	p := protocol.Progress{Attempt: att, AcceptedIntent: intent, DoneUpTo: o.ledger.DoneUpTo()}
	o.mu.Unlock()
	o.emit(protocol.Outgoing{Progress: &p})
}
