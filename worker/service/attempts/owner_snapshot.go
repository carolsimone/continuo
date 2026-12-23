package attempts

import (
	"slices"

	"github.com/carolsimone/continuo/worker/domain/protocol"
)

// Snapshot lists every attempt the worker holds, for the connector to send
// first after Welcome: for each, in the order of their attempt ids, a Progress
// marked as snapshot, with all the worker knows of the attempt it follows
// (progressOf), and the exit record sealed for it when execution-controller has
// not stored it, which tells the rest; an attempt with no Job (a Run that got
// none, an attempt whose Job vanished, or an unknown attempt of a Claim or a
// StopRun) is listed by a progress that names no accepted intent, since the
// worker does not tell which of these it is. SnapshotDone ends the list. What
// the snapshot tells of an attempt is not told again until more is known of it.
// It is built in one critical section, so an attempt the worker acts on or
// ends meanwhile is either wholly in it or wholly after it (each is
// registered before its message is queued), and it never goes through the
// queue that drops a message when full.
func (o *Owner) Snapshot() []protocol.Outgoing {
	o.mu.Lock()
	defer o.mu.Unlock()
	byAttempt := map[string][]protocol.Outgoing{}
	for _, h := range o.held {
		listed := o.progressOf(h, h.intent)
		listed.Snapshot = true
		byAttempt[h.attempt] = []protocol.Outgoing{{Progress: &listed}}
		h.told = h.facts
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
