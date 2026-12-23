package attempts

import (
	"context"
	"time"

	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// facts are what the worker knows of an attempt that its Progress messages
// tell: the start of its main container, nil until a read showed it, and its
// telemetry, the moments on the worker's clock. They live in memory only: a
// restarted worker reads them again from Kubernetes (factsOf).
type facts struct {
	running   *protocol.ContainerRunning
	telemetry attempt.Telemetry
}

// known is what the worker knows of an attempt, and told what of it the
// connector was handed last.
type known struct{ facts, told facts }

// factsOf are the facts of the attempt of the Job j, which the worker did not
// create just now: it missed when the call that created the Job returned, so
// the Job's creation time stands for it.
func factsOf(j ports.HeldJob) facts {
	return facts{telemetry: attempt.Telemetry{JobCreatedAt: j.CreatedAt}}
}

// seen is f with what obs shows of an attempt whose Job Kubernetes says it
// created at created.
func (f facts) seen(obs attempt.Observation, created time.Time) facts {
	if since, started := obs.MainRunningSince(); started && f.running == nil {
		f.running = &protocol.ContainerRunning{Container: mainName(obs), Main: true, Since: since}
	}
	f.telemetry = f.telemetry.Seen(obs, created)
	return f
}

// progressOf is a Progress of the attempt att that tells the intent the
// worker acted on for it and all of f, the moments in continuo's server time.
// Every Progress of an attempt tells all of them again, so the next one makes
// good one that was lost.
func (o *Owner) progressOf(att string, intent uint64, f facts) protocol.Progress {
	return protocol.Progress{Attempt: att, AcceptedIntent: intent, Running: f.running, Telemetry: f.telemetry.InServerTime(o.clock.Read())}
}

// reportHeld tells that the worker acted on intent for the attempt h, which
// it follows, with its "done up to".
func (o *Owner) reportHeld(h *held, intent uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	p := o.progressOf(h.attempt, intent, h.facts)
	p.DoneUpTo = o.ledger.DoneUpTo()
	o.tell(p, &h.known)
}

// reportSealed tells that the worker acted on the intent of the attempt whose
// record, sealed on its Job, u holds, with its "done up to".
func (o *Owner) reportSealed(u *unstored) {
	o.mu.Lock()
	defer o.mu.Unlock()
	p := o.progressOf(u.record.Attempt, u.record.Intent, u.facts)
	p.DoneUpTo = o.ledger.DoneUpTo()
	o.tell(p, &u.known)
}

// tellNews takes what obs shows of the attempt h and tells the facts not told
// yet, in one Progress. A pod's name alone waits for a periodic check, or for
// the attempt's end: most pods get their machine at once, and the name goes
// with it, while a pod that waits for a machine is named at the next check, so
// a person can look it up in the cluster.
func (o *Owner) tellNews(h *held, obs attempt.Observation, periodic bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	h.facts = h.facts.seen(obs, h.createdAt)
	nameAlone := h.facts.running == nil && h.facts.telemetry.MachineName == ""
	if h.facts == h.told || (nameAlone && !periodic && !obs.Ended()) {
		return
	}
	o.tell(o.progressOf(h.attempt, h.intent, h.facts), &h.known)
}

// tell hands the connector p, a Progress with every fact of k, and reports
// whether it did. While the queue is full nothing is told: the next periodic
// check tells it or, once the attempt ended, the next sending of its exit
// record. The caller holds o.mu.
func (o *Owner) tell(p protocol.Progress, k *known) bool {
	select {
	case o.out <- protocol.Outgoing{Progress: &p}:
		k.told = k.facts
		return true
	default:
		o.logger.Debug("The send queue is full; the attempt's progress is told later", "attempt", p.Attempt)
		return false
	}
}

// send hands the connector the exit record u holds, after a Progress with what
// was not told of its attempt yet: execution-controller takes nothing more of
// an attempt whose record it stored. While the queue is full neither goes,
// until the record is sent again. The caller holds o.mu.
func (o *Owner) send(u *unstored) {
	if u.facts != u.told && !o.tell(o.progressOf(u.record.Attempt, u.record.Intent, u.facts), &u.known) {
		return
	}
	rec := o.toSendLocked(u)
	o.emit(protocol.Outgoing{Exit: &rec})
}

// sealedOn is the exit record the Job j holds, to be sent until
// execution-controller stored it, with the facts Kubernetes still shows of its
// attempt.
func (o *Owner) sealedOn(ctx context.Context, j ports.HeldJob) *unstored {
	f := factsOf(j)
	if obs, err := o.jobs.Observe(ctx, j.Name); err != nil {
		o.logger.Warn("Reading a Job that holds an exit record failed; the attempt's pod and machine are not told", "job_name", j.Name, "error", err)
	} else {
		f = f.seen(obs, j.CreatedAt)
	}
	return &unstored{record: *j.Sealed, job: j.Name, known: known{facts: f}}
}
