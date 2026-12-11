package attempt

// Ledger is the worker's "done up to": the highest intent number it acted on,
// every lower one acted on too, held below every intent whose answer is still
// pending: a Run answered by an exit record with no Job (a refusal, a Job
// name that is another task's or attempt's, a creation Kubernetes refused), or
// a Claim of an attempt the worker holds nothing of, whose exit record
// execution-controller has not stored yet; a Claim that waits for Kubernetes
// to list the Jobs; and a Stop whose attempt may still have a pod that runs.
// A record with no Job has none to be noted on, so execution-controller
// saves the number with the record (DoneUpToWith). Until an intent is settled
// a lower saved number makes execution-controller send it again, and the
// worker acts on it again.
type Ledger struct {
	acted uint64
	// pending holds the numbers of the intents whose answer is pending.
	pending map[uint64]bool
}

// Welcomed raises the number acted on to the one execution-controller saved,
// which a new worker pod learns in Welcome.
func (l *Ledger) Welcomed(saved uint64) { l.acted = max(l.acted, saved) }

// Due reports whether intent n is still to act on.
func (l *Ledger) Due(n uint64) bool { return n > l.acted }

// Acted records that the worker acted on intent n.
func (l *Ledger) Acted(n uint64) { l.acted = max(l.acted, n) }

// Pending records that the worker acted on intent n without an answer that
// is stored yet: a Run answered by an exit record with no Job, or a Claim of an
// attempt it holds nothing of, whose exit record waits to be stored, a Claim
// that waits for the Jobs to be listed, or a Stop whose pods may still run.
func (l *Ledger) Pending(n uint64) {
	l.Acted(n)
	if l.pending == nil {
		l.pending = map[uint64]bool{}
	}
	l.pending[n] = true
}

// Settled records that intent n is answered: execution-controller stored its
// exit record, the Claim was answered, or no pod of the Stop's attempt can run.
func (l *Ledger) Settled(n uint64) { delete(l.pending, n) }

// DoneUpTo is the "done up to" the worker reports: the number acted on, held
// below the lowest intent whose answer is pending.
func (l *Ledger) DoneUpTo() uint64 { return l.below(0) }

// DoneUpToWith is the "done up to" the exit record of intent n carries:
// execution-controller stores it with the record, so it may cover n itself,
// held below every other intent whose answer is pending.
func (l *Ledger) DoneUpToWith(n uint64) uint64 { return l.below(n) }

// below returns the number acted on, held below every pending intent but
// except.
func (l *Ledger) below(except uint64) uint64 {
	done := l.acted
	for n := range l.pending {
		if n != except && n <= done {
			done = n - 1
		}
	}
	return done
}
