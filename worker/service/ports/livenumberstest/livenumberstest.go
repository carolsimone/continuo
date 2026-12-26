// Package livenumberstest holds the fake of ports.LiveNumbers and the contract
// every ports.LiveNumbers keeps, which the fake and the service that sends the
// numbers to execution-controller are both held to by the same assertions.
package livenumberstest

import (
	"sync"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// Fake is a ports.LiveNumbers that keeps the newest numbers of every attempt, and
// which attempts were released.
type Fake struct {
	mu       sync.Mutex
	newest   map[string]model.LiveNumbers
	released map[string]bool
}

var _ ports.LiveNumbers = (*Fake)(nil)

// NewFake returns a Fake that was told nothing.
func NewFake() *Fake {
	return &Fake{newest: map[string]model.LiveNumbers{}, released: map[string]bool{}}
}

// Told implements ports.LiveNumbers.
func (f *Fake) Told(attemptID string, numbers model.LiveNumbers) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.newest[attemptID] = numbers
}

// Release implements ports.LiveNumbers.
func (f *Fake) Release(attemptID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.released[attemptID] = true
}

// Newest returns the numbers of the attempt told last; found is false when none
// were.
func (f *Fake) Newest(attemptID string) (numbers model.LiveNumbers, found bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	numbers, found = f.newest[attemptID]
	return numbers, found
}

// Released reports whether the attempt was released.
func (f *Fake) Released(attemptID string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.released[attemptID]
}
