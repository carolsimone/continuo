package attempt

// Ledger is the worker's "done up to": the highest intent number it acted
// on, every lower one acted on too, held below every Run it acted on without
// creating a Job (a refusal, a name another Job holds, a creation Kubernetes
// refused) whose exit record execution-controller has not stored yet. Such a
// record has no Job to be noted on, so execution-controller saves the number
// with the record (DoneUpToWith); until then a lower saved number makes it
// send the Run again, and the worker answers it again.
type Ledger struct {
	acted    uint64
	unstored map[uint64]bool
}

// Welcomed raises the number acted on to the one execution-controller saved,
// which a new worker pod learns in Welcome.
func (l *Ledger) Welcomed(saved uint64) { l.acted = max(l.acted, saved) }

// Due reports whether intent n is still to act on.
func (l *Ledger) Due(n uint64) bool { return n > l.acted }

// Acted records that the worker acted on intent n.
func (l *Ledger) Acted(n uint64) { l.acted = max(l.acted, n) }

// Refused records that the worker acted on Run n without creating a Job; its
// exit record waits to be stored.
func (l *Ledger) Refused(n uint64) {
	l.Acted(n)
	if l.unstored == nil {
		l.unstored = map[uint64]bool{}
	}
	l.unstored[n] = true
}

// Confirmed records that execution-controller stored the exit record of Run
// n.
func (l *Ledger) Confirmed(n uint64) { delete(l.unstored, n) }

// DoneUpTo is the "done up to" the worker reports: the number acted on, held
// below the lowest Run whose record waits to be stored.
func (l *Ledger) DoneUpTo() uint64 { return l.below(0) }

// DoneUpToWith is the "done up to" the exit record of Run n carries:
// execution-controller stores it with the record, so it may cover n itself,
// held below every other Run whose record waits.
func (l *Ledger) DoneUpToWith(n uint64) uint64 { return l.below(n) }

// below returns the number acted on, held below every unstored Run but
// except.
func (l *Ledger) below(except uint64) uint64 {
	done := l.acted
	for n := range l.unstored {
		if n != except && n <= done {
			done = n - 1
		}
	}
	return done
}
