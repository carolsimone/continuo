// Package settingstest holds the fake of ports.Settings and the contract every
// ports.Settings keeps, which the fake and the Kubernetes adapter are both held
// to by the same assertions.
package settingstest

import (
	"errors"
	"sync"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/service/ports"
)

const (
	pauseSource = "the key paused of ConfigMap continuo-worker-settings"
	maxSource   = "the key maxJobSize of ConfigMap continuo-worker-settings"
)

// errMissing is why a fake whose ConfigMap is missing can tell no setting, as
// the adapter says it.
var errMissing = errors.New("the ConfigMap is missing")

// Fake is a ports.Settings whose settings a test sets, one at a time or all at
// once (Set). It starts not paused, with a maximum Job size that bounds nothing.
type Fake struct {
	mu      sync.Mutex
	now     ports.CurrentSettings
	changed chan struct{}
}

var _ ports.Settings = (*Fake)(nil)

// NewFake returns a Fake.
func NewFake() *Fake { return &Fake{changed: make(chan struct{}, 1)} }

// Pause makes the customer's switch paused.
func (f *Fake) Pause() {
	f.change(func(s *ports.CurrentSettings) { s.PauseProblem = &ports.PauseError{Source: pauseSource} })
}

// Unpause makes the customer's switch not paused.
func (f *Fake) Unpause() { f.change(func(s *ports.CurrentSettings) { s.PauseProblem = nil }) }

// UnreadablePause makes the switch one that cannot be read, for the reason err.
func (f *Fake) UnreadablePause(err error) {
	f.change(func(s *ports.CurrentSettings) { s.PauseProblem = &ports.PauseError{Source: pauseSource, Err: err} })
}

// Hold makes most the maximum Job size.
func (f *Fake) Hold(most pkgmodel.MaxJobSizes) {
	f.change(func(s *ports.CurrentSettings) { s.MaxJobSizes, s.MaxJobSizeProblem = most, nil })
}

// UnreadableMax makes the maximum Job size one that cannot be read, for the
// reason err.
func (f *Fake) UnreadableMax(err error) {
	f.change(func(s *ports.CurrentSettings) {
		s.MaxJobSizes, s.MaxJobSizeProblem = pkgmodel.MaxJobSizes{}, &ports.MaxJobSizeError{Source: maxSource, Err: err}
	})
}

// Missing makes the ConfigMap missing.
func (f *Fake) Missing() {
	f.Set(ports.CurrentSettings{PauseProblem: &ports.PauseError{Source: pauseSource, Err: errMissing},
		MaxJobSizeProblem: &ports.MaxJobSizeError{Source: maxSource, Err: errMissing}})
}

// Set changes every setting at once, as one version of the ConfigMap.
func (f *Fake) Set(now ports.CurrentSettings) {
	f.change(func(s *ports.CurrentSettings) { *s = now })
}

func (f *Fake) change(to func(*ports.CurrentSettings)) {
	f.mu.Lock()
	to(&f.now)
	f.mu.Unlock()
	select {
	case f.changed <- struct{}{}:
	default:
	}
}

// Current returns the settings the test set.
func (f *Fake) Current() ports.CurrentSettings {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

// Changed receives a value after each change the test makes, at most one
// waiting.
func (f *Fake) Changed() <-chan struct{} { return f.changed }
