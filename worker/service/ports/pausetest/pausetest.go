// Package pausetest holds the fake of ports.Pause and the contract every
// ports.Pause keeps, which the fake and the Kubernetes adapter are both held
// to by the same assertions.
package pausetest

import (
	"errors"
	"sync"

	"github.com/carolsimone/continuo/worker/service/ports"
)

// Fake is a ports.Pause whose switch a test sets. It starts not paused.
type Fake struct {
	source  string
	mu      sync.Mutex
	err     error
	changed chan struct{}
}

var _ ports.Pause = (*Fake)(nil)

// NewFake returns a Fake whose errors name source as where the switch is
// read from, not paused.
func NewFake(source string) *Fake {
	return &Fake{source: source, changed: make(chan struct{}, 1)}
}

// Pause makes the customer's switch paused.
func (f *Fake) Pause() { f.set(&ports.PauseError{Source: f.source}) }

// Unpause makes the customer's switch not paused.
func (f *Fake) Unpause() { f.set(nil) }

// Missing makes the switch's ConfigMap missing.
func (f *Fake) Missing() {
	f.set(&ports.PauseError{Source: f.source, Err: errMissing})
}

// Unreadable makes the switch one that cannot be read, for the reason err.
func (f *Fake) Unreadable(err error) {
	f.set(&ports.PauseError{Source: f.source, Err: err})
}

func (f *Fake) set(err error) {
	f.mu.Lock()
	f.err = err
	f.mu.Unlock()
	select {
	case f.changed <- struct{}{}:
	default:
	}
}

// Paused returns the state the test set.
func (f *Fake) Paused() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.err
}

// Changed receives a value after each change the test makes, at most one
// waiting.
func (f *Fake) Changed() <-chan struct{} { return f.changed }

// errMissing is why a fake whose ConfigMap is missing cannot tell whether
// the worker is paused, as the adapter says it.
var errMissing = errors.New("the ConfigMap is missing")
