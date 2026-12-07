package attempts

import (
	"slices"

	"github.com/carolsimone/continuo/worker/domain/protocol"
)

// Snapshot lists every attempt the worker holds, for the connector to send
// first after Welcome: for each, in the order of their attempt ids, a Progress
// marked as snapshot, with the main container's start when it was reported,
// and the exit record sealed for it when execution-controller has not stored
// it; an attempt with no Job (a Run that got none, an attempt whose Job
// vanished, or a Claim's unknown attempt) is listed by a progress that names no accepted intent, since the
// worker does not tell which of the two it is. SnapshotDone ends the list.
// It is built in one critical section, so an attempt the worker acts on or
// ends meanwhile is either wholly in it or wholly after it (each is
// registered before its message is queued), and it never goes through the
// queue that drops a message when full.
func (o *Owner) Snapshot() []protocol.Outgoing {
	o.mu.Lock()
	defer o.mu.Unlock()
	byAttempt := map[string][]protocol.Outgoing{}
	for _, h := range o.held {
		byAttempt[h.attempt] = []protocol.Outgoing{{Progress: &protocol.Progress{Attempt: h.attempt, AcceptedIntent: h.intent,
			Running: runningOf(h), Snapshot: true}}}
	}
	for att, u := range o.unstored {
		rec := o.toSendLocked(u)
		listed := protocol.Progress{Attempt: att, Snapshot: true}
		if u.job != "" {
			listed.AcceptedIntent = rec.Intent
		}
		byAttempt[att] = []protocol.Outgoing{{Progress: &listed}, {Exit: &rec}}
	}
	attempts := make([]string, 0, len(byAttempt))
	for att := range byAttempt {
		attempts = append(attempts, att)
	}
	slices.Sort(attempts)
	var out []protocol.Outgoing
	for _, att := range attempts {
		out = append(out, byAttempt[att]...)
	}
	return append(out, protocol.Outgoing{SnapshotDone: &protocol.SnapshotDone{}})
}

// runningOf is a copy of the main container's start of h, nil until it was
// reported; the caller holds o.mu.
func runningOf(h *held) *protocol.ContainerRunning {
	if h.running == nil {
		return nil
	}
	r := *h.running
	return &r
}
