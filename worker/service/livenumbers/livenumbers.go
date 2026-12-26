// Package livenumbers sends the live numbers of the worker's attempts to
// execution-controller while their pods run: what each attempt does now, the
// memory and the CPU time it uses, and its queries so far, for the people who
// watch it.
//
// The owner of the attempts hands the service the numbers each time a pod told
// new ones (Told). Each attempt has one sender, which sends them on a Numbers
// call of its own, at most one message a second. Only the newest numbers count:
// the ones told while a message is under way, or while execution-controller
// cannot be reached, take each other's place, so nothing piles up in the worker.
//
// A message tells every number again, but the query list only when it changed
// since the call's last message. The list is cut as the exit record's is
// (attempt.MaxQueryListBytes).
package livenumbers

import (
	"context"
	"log/slog"
	"reflect"
	"sync"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/telemetry"
	"github.com/carolsimone/continuo/worker/service/ports"
)

const (
	// pace is the shortest time between two messages of an attempt.
	pace = time.Second
	// retryWait is how long a sender waits before it opens a new call after one
	// failed. Each failure in a row doubles the wait, up to retryMaxWait.
	retryWait    = time.Second
	retryMaxWait = 15 * time.Second
)

// Service sends the live numbers of the worker's attempts; it implements
// ports.LiveNumbers.
type Service struct {
	ctx    context.Context
	sender ports.NumbersSender
	logger *slog.Logger

	mu       sync.Mutex
	attempts map[string]*attemptNumbers
}

var _ ports.LiveNumbers = (*Service)(nil)

// attemptNumbers are the live numbers of one attempt, on their way to
// execution-controller.
type attemptNumbers struct {
	// newest are the numbers told last. Service.mu guards them.
	newest model.LiveNumbers
	// unsent has an entry while newest was not sent.
	unsent chan struct{}
	// stop ends the attempt's sender.
	stop context.CancelFunc
}

// New returns a Service that sends on sender until ctx ends.
func New(ctx context.Context, sender ports.NumbersSender, logger *slog.Logger) *Service {
	return &Service{ctx: ctx, sender: sender, logger: logger, attempts: map[string]*attemptNumbers{}}
}

// Told implements ports.LiveNumbers.
func (s *Service) Told(attemptID string, numbers model.LiveNumbers) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.attempts[attemptID]
	if a == nil {
		ctx, stop := context.WithCancel(s.ctx)
		a = &attemptNumbers{unsent: make(chan struct{}, 1), stop: stop}
		s.attempts[attemptID] = a
		go s.send(ctx, attemptID, a)
	}
	a.newest = numbers
	a.toSend()
}

// Release implements ports.LiveNumbers.
func (s *Service) Release(attemptID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if a := s.attempts[attemptID]; a != nil {
		a.stop()
		delete(s.attempts, attemptID)
	}
}

// toSend notes that the newest numbers were not sent.
func (a *attemptNumbers) toSend() {
	select {
	case a.unsent <- struct{}{}:
	default:
	}
}

// send sends the attempt's numbers, on a new call whenever one breaks, until
// execution-controller refuses them or ctx ends.
func (s *Service) send(ctx context.Context, attemptID string, a *attemptNumbers) {
	for wait := retryWait; ; wait = min(2*wait, retryMaxWait) {
		sent, err := s.call(ctx, attemptID, a)
		if err == nil || ctx.Err() != nil {
			return
		}
		if sent {
			wait = retryWait
		}
		s.logger.Debug("Sending the attempt's live numbers failed; opening a new call", "attempt", attemptID, "error", err, "wait", wait)
		if !waited(ctx, wait) {
			return
		}
	}
}

// call opens a call and sends the attempt's numbers on it. It returns whether it sent
// any, with the error that broke the call, or with none once execution-controller
// refused the call or ctx ended.
func (s *Service) call(ctx context.Context, attemptID string, a *attemptNumbers) (sent bool, err error) {
	call, refused, err := s.sender.OpenNumbers(ctx, attemptID)
	if err != nil {
		return false, err
	}
	defer call.Close()
	if refused != "" {
		s.logger.Warn("execution-controller refused the attempt's live numbers; they are not sent", "attempt", attemptID, "reason", refused)
		return false, nil
	}
	var list []model.ListedQuery // the query list as it was at the last message
	for {
		select {
		case <-ctx.Done():
			return sent, nil
		case <-a.unsent:
		}
		s.mu.Lock()
		numbers := a.newest
		s.mu.Unlock()
		queries := numbers.SoFar.Queries
		if sent && reflect.DeepEqual(queries, list) {
			numbers.SoFar.Queries, numbers.SameQueries = nil, true
		} else {
			numbers.SoFar.Queries = telemetry.SlowestWithin(queries, attempt.MaxQueryListBytes, attempt.QueryCost)
		}
		if err := call.Send(numbers); err != nil {
			a.toSend()
			return sent, err
		}
		sent, list = true, queries
		if !waited(ctx, pace) {
			return sent, nil
		}
	}
}

// waited waits for d, and returns false when ctx ended before.
func waited(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}
