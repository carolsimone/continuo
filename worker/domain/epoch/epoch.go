// Package epoch is the worker's own guard behind the worker's lease: it keeps
// the highest epoch of the lease the worker has seen, from Welcome and from
// intents, so a message from an execution-controller instance that lost the
// worker's lease is never acted on.
package epoch

import (
	"errors"
	"fmt"
)

// ErrOlder is the error, wrapped, of a message whose epoch is older than the
// highest the worker has seen.
var ErrOlder = errors.New("the message carries an older epoch than the worker has seen")

// ErrBeforeWelcome is the error, wrapped, of an intent that arrived before
// Welcome, when the worker knows no epoch for the connection yet.
var ErrBeforeWelcome = errors.New("an intent arrived before Welcome")

// Guard holds the highest epoch the worker has seen, across connections. The
// zero Guard has seen none. It is not safe for concurrent use.
type Guard struct {
	highest uint64
}

// Highest returns the highest epoch seen.
func (g *Guard) Highest() uint64 { return g.highest }

// Welcome takes the epoch of a Welcome: one not older than the highest seen
// becomes the highest, and an older one is ErrOlder.
func (g *Guard) Welcome(e uint64) error { return g.admit("Welcome", e) }

// Intent takes the epoch of an intent on a connection that was welcomed or
// not: before Welcome it is ErrBeforeWelcome, and after it the same as
// Welcome.
func (g *Guard) Intent(welcomed bool, e uint64) error {
	if !welcomed {
		return fmt.Errorf("%w: it carries epoch %d", ErrBeforeWelcome, e)
	}
	return g.admit("intent", e)
}

func (g *Guard) admit(what string, e uint64) error {
	if e < g.highest {
		return fmt.Errorf("%w: the %s carries epoch %d, and the worker has seen epoch %d", ErrOlder, what, e, g.highest)
	}
	g.highest = e
	return nil
}
