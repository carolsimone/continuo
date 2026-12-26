// Package spanreceivertest holds the fake of ports.SpanReceiver and the contract
// every ports.SpanReceiver keeps, which the fake and the adapter that sends spans
// over HTTP are both held to by the same assertions.
package spanreceivertest

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/carolsimone/continuo/worker/domain/telemetryexport"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// Answer is what a receiver does with a request.
type Answer int

const (
	// Takes takes every span.
	Takes Answer = iota
	// TakesAllButOne takes every span of the request but one.
	TakesAllButOne
	// Refuses takes none and never will.
	Refuses
	// IsBusy takes none now and asks to wait BusyFor.
	IsBusy
	// IsAway answers nothing: no connection to it opens.
	IsAway
	// Hangs takes the request and never answers it.
	Hangs
)

// BusyFor is how long a receiver that IsBusy asks to wait.
const BusyFor = 7 * time.Second

// Fake is a ports.SpanReceiver that keeps every trace it took.
type Fake struct {
	mu     sync.Mutex
	answer Answer
	took   []telemetryexport.Trace
	asked  int
}

var _ ports.SpanReceiver = (*Fake)(nil)

// NewFake returns a Fake that takes every span.
func NewFake() *Fake { return &Fake{} }

// Send implements ports.SpanReceiver.
func (f *Fake) Send(ctx context.Context, traces []telemetryexport.Trace) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	f.mu.Lock()
	f.asked++
	answer := f.answer
	if answer == Takes || answer == TakesAllButOne {
		f.took = append(f.took, traces...)
	}
	f.mu.Unlock()
	switch answer {
	case TakesAllButOne:
		return 1, nil
	case Refuses:
		return 0, ports.ErrSpansRefused
	case IsBusy:
		return 0, &ports.SendLaterError{After: BusyFor, Err: errors.New("the receiver is busy")}
	case IsAway:
		return 0, errors.New("no connection to the receiver opens")
	case Hangs:
		<-ctx.Done()
		return 0, ctx.Err()
	default:
		return 0, nil
	}
}

// Set makes the receiver do answer with every request from now on.
func (f *Fake) Set(answer Answer) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answer = answer
}

// Took returns the traces of the requests it took spans of, in the order they came.
func (f *Fake) Took() []telemetryexport.Trace {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.took)
}

// Asked is how many requests came, the ones it took no spans of included, and the ones
// that found it away.
func (f *Fake) Asked() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.asked
}
