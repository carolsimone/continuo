package attempts

import (
	"context"
	"time"

	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// facts are what the worker knows of an attempt it follows that its Progress
// messages tell: the start of its main container, nil until a read showed it,
// and its telemetry, the moments on the worker's clock. They live in memory
// only: a restarted worker reads them again from Kubernetes.
type facts struct {
	running   *protocol.ContainerRunning
	telemetry attempt.Telemetry
}

// seen is f with what obs, read at now, shows of an attempt whose Job Kubernetes
// says it created at created.
func (f facts) seen(obs attempt.Observation, created, now time.Time) facts {
	if since, started := obs.MainRunningSince(); started && f.running == nil {
		f.running = &protocol.ContainerRunning{Container: mainName(obs), Main: true, Since: since}
	}
	f.telemetry = f.telemetry.Seen(obs, created, now)
	return f
}

// observe reads the Job of the attempt h with read, from the watch's copy or
// live, and keeps what the read shows of the attempt, for its Progress messages
// and its exit record: the next read may find its pod gone. Every read of an
// attempt the worker follows goes through it.
func (o *Owner) observe(ctx context.Context, h *held, read func(ctx context.Context, name string) (attempt.Observation, error)) (attempt.Observation, error) {
	obs, err := read(ctx, h.name)
	if err != nil {
		return attempt.Observation{}, err
	}
	now := o.now()
	o.mu.Lock()
	defer o.mu.Unlock()
	h.facts = h.facts.seen(obs, h.createdAt, now)
	return obs, nil
}

// telemetryOf is what the Job j alone tells of its attempt. The worker did not
// create j just now, so it missed when the call that created it returned: the
// Job's creation time stands for that.
func telemetryOf(j ports.HeldJob) attempt.Telemetry {
	return attempt.Telemetry{JobCreatedAt: j.CreatedAt}
}

// progressOf is a Progress of the attempt h that tells the intent the worker
// acted on for it and all the worker knows of it, the moments in continuo's
// server time. Every Progress of an attempt the worker follows tells all of it
// again, so the next one makes good one that was lost. The caller holds o.mu.
func (o *Owner) progressOf(h *held, intent uint64) protocol.Progress {
	return protocol.Progress{Attempt: h.attempt, AcceptedIntent: intent, Running: h.facts.running,
		Telemetry: h.facts.telemetry.InServerTime(o.clock.Read())}
}

// reportHeld tells that the worker acted on intent for the attempt h, which
// it follows, with its "done up to".
func (o *Owner) reportHeld(h *held, intent uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.tell(h, intent, o.ledger.DoneUpTo())
}

// tellNews tells the facts of the attempt h not told yet, in one Progress. A
// name with no moment waits for a periodic check: most pods get their machine at
// once, and the names go with that moment, while a pod that waits for a machine
// is named at the next check, so a person can look it up in the cluster.
func (o *Owner) tellNews(h *held, periodic bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	namesAlone := h.facts.running == nil && h.facts.telemetry.PodHasMachineAt.IsZero()
	if h.facts == h.told || (namesAlone && !periodic) {
		return
	}
	o.tell(h, h.intent, 0)
}

// tell hands the connector a Progress of the attempt h (progressOf) with, when
// not zero, the worker's "done up to". While the queue is full nothing is told:
// the next periodic check tells it or, once the attempt ended, its exit record
// (toSendLocked). The caller holds o.mu.
func (o *Owner) tell(h *held, intent, doneUpTo uint64) {
	p := o.progressOf(h, intent)
	p.DoneUpTo = doneUpTo
	select {
	case o.out <- protocol.Outgoing{Progress: &p}:
		h.told = h.facts
	default:
		o.logger.Debug("The send queue is full; the attempt's progress is told later", "attempt", h.attempt)
	}
}

// sealedOn is the exit record the Job j holds, to be sent until
// execution-controller stored it, with what Kubernetes still shows of its
// attempt.
func (o *Owner) sealedOn(ctx context.Context, j ports.HeldJob) *unstored {
	telemetry := telemetryOf(j)
	if obs, err := o.jobs.Observe(ctx, j.Name); err != nil {
		o.logger.Warn("Reading a Job that holds an exit record failed; the attempt's pod and machine are not told", "job_name", j.Name, "error", err)
	} else {
		telemetry = telemetry.Seen(obs, j.CreatedAt, o.now())
	}
	return &unstored{record: *j.Sealed, job: j.Name, telemetry: telemetry}
}
