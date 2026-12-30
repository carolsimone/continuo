// Package maxjobsizetest holds the fake of ports.MaxJobSize and the contract
// every ports.MaxJobSize keeps, which the fake and the Kubernetes adapter are
// both held to by the same assertions.
package maxjobsizetest

import (
	"errors"
	"sync"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// Fake is a ports.MaxJobSize whose maximum a test sets. It starts missing.
type Fake struct {
	source  string
	mu      sync.Mutex
	most    pkgmodel.MaxJobSizes
	err     error
	changed chan struct{}
}

var _ ports.MaxJobSize = (*Fake)(nil)

// errMissing is why a fake whose ConfigMap is missing knows no maximum, as the
// adapter says it.
var errMissing = errors.New("the ConfigMap is missing")

// NewFake returns a Fake whose errors name source as where the maximum is read
// from, holding none.
func NewFake(source string) *Fake {
	return &Fake{source: source, err: &ports.MaxJobSizeError{Source: source, Err: errMissing}, changed: make(chan struct{}, 1)}
}

// Hold makes most the maximum Current returns.
func (f *Fake) Hold(most pkgmodel.MaxJobSizes) { f.set(most, nil) }

// Missing makes the maximum's ConfigMap missing.
func (f *Fake) Missing() { f.Unreadable(errMissing) }

// Unreadable makes the maximum one that cannot be read, for the reason err.
func (f *Fake) Unreadable(err error) {
	f.set(pkgmodel.MaxJobSizes{}, &ports.MaxJobSizeError{Source: f.source, Err: err})
}

func (f *Fake) set(most pkgmodel.MaxJobSizes, err error) {
	f.mu.Lock()
	same := err == nil && f.err == nil && most.Equal(f.most)
	f.most, f.err = most, err
	f.mu.Unlock()
	if same {
		return
	}
	select {
	case f.changed <- struct{}{}:
	default:
	}
}

// Current returns the maximum the test set, or why there is none.
func (f *Fake) Current() (pkgmodel.MaxJobSizes, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.most, f.err
}

// Changed receives a value after each change the test makes, at most one
// waiting.
func (f *Fake) Changed() <-chan struct{} { return f.changed }
