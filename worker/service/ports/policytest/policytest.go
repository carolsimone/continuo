// Package policytest holds the fake of ports.Policy and the contract every
// ports.Policy keeps, which the fake and the Kubernetes adapter are both held
// to by the same assertions.
package policytest

import (
	"sync"

	"github.com/carolsimone/continuo/worker/domain/policy"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// Fake is a ports.Policy whose file a test sets. It starts missing.
type Fake struct {
	configMap, key string
	mu             sync.Mutex
	file           policy.File
	err            error
	changed        chan struct{}
}

var _ ports.Policy = (*Fake)(nil)

// NewFake returns a Fake of the ConfigMap and key the errors name, holding
// no file.
func NewFake(configMap, key string) *Fake {
	f := &Fake{configMap: configMap, key: key, changed: make(chan struct{}, 1)}
	f.Missing()
	return f
}

// Hold makes file the file Current returns.
func (f *Fake) Hold(file policy.File) { f.set(file, nil) }

// Missing makes the ConfigMap missing.
func (f *Fake) Missing() {
	f.set(policy.File{}, &ports.PolicyError{ConfigMap: f.configMap, Key: f.key})
}

// Unreadable makes the ConfigMap hold a file that cannot be read, for the
// reason err.
func (f *Fake) Unreadable(err error) {
	f.set(policy.File{}, &ports.PolicyError{ConfigMap: f.configMap, Key: f.key, Err: err})
}

func (f *Fake) set(file policy.File, err error) {
	f.mu.Lock()
	f.file, f.err = file, err
	f.mu.Unlock()
	select {
	case f.changed <- struct{}{}:
	default:
	}
}

// Current returns the file the test set, or why there is none.
func (f *Fake) Current() (policy.File, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.file, f.err
}

// Changed receives a value after each change the test makes, at most one
// waiting.
func (f *Fake) Changed() <-chan struct{} { return f.changed }
