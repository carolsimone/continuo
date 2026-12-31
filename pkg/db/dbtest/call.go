//go:build linux

package dbtest

import (
	"testing"
	"time"
)

// Call is a call that runs on a goroutine of its own, since one on a dead
// connection may never return.
type Call struct{ err chan error }

// Start starts do.
func Start(do func() error) Call {
	c := Call{err: make(chan error, 1)}
	go func() { c.err <- do() }()
	return c
}

// Result waits for the call and returns its error. It fails the test when the
// call has not returned within limit.
func (c Call) Result(t testing.TB, limit time.Duration) error {
	t.Helper()
	began := time.Now()
	select {
	case err := <-c.err:
		t.Logf("returned after %s: %v", time.Since(began).Round(time.Millisecond), err)
		return err
	case <-time.After(limit):
		t.Fatalf("still blocked after %s", limit)
		return nil
	}
}
