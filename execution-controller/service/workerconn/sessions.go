package workerconn

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// Sessions holds the leases of the workers whose connections this
// execution-controller instance took. It takes a worker's lease when its
// Hello is accepted, renews every lease it holds in one statement each
// heartbeat interval, and releases a lease when its connection closes. It
// also keeps the database's clock, as last read, for the heartbeats.
type Sessions struct {
	repo     repository.WorkerConnectionRepository
	judge    domain.Judge
	instance string
	logger   *slog.Logger
	local    func() time.Time

	mu        sync.Mutex
	held      map[domain.Identity]domain.Lease
	dbAt      time.Time // the database's clock when last read
	localAt   time.Time // the local clock at that moment
	clockRead bool
}

// Option changes how NewSessions builds a Sessions.
type Option func(*Sessions)

// WithLocalClock replaces the local clock that moves the database's time on
// between two reads of it.
func WithLocalClock(now func() time.Time) Option { return func(s *Sessions) { s.local = now } }

// NewSessions returns the Sessions of the execution-controller instance
// named instance, which judges each Hello with judge.
func NewSessions(repo repository.WorkerConnectionRepository, judge domain.Judge, instance string, logger *slog.Logger, opts ...Option) *Sessions {
	s := &Sessions{repo: repo, judge: judge, instance: instance, logger: logger, local: time.Now,
		held: map[domain.Identity]domain.Lease{}}
	for _, o := range opts {
		o(s)
	}
	return s
}

// Instance is the name of this execution-controller instance.
func (s *Sessions) Instance() string { return s.instance }

// Open takes the lease of the worker id names for a connection from from
// whose Hello is h. A Hello execution-controller does not take is a refusal,
// with no lease taken; an error is execution-controller's own failure.
func (s *Sessions) Open(ctx context.Context, id domain.Identity, h domain.Hello, from string) (domain.Lease, *domain.Refusal, error) {
	if refusal := s.judge.Hello(id, h); refusal != nil {
		return domain.Lease{}, refusal, nil
	}
	lease, dbNow, err := s.repo.Take(ctx, domain.Taking{Identity: id, Instance: s.instance, FromAddress: from,
		Ready: h.Ready, FailedCheck: h.FailedCheck}, domain.LeaseDuration)
	if err != nil {
		return domain.Lease{}, nil, err
	}
	s.mu.Lock()
	// Two connections of one worker may take its lease on this instance at
	// once and return in either order; the higher epoch is the one the
	// database holds, so only it is kept for renewal.
	if cur, ok := s.held[id]; !ok || lease.Epoch > cur.Epoch {
		s.held[id] = lease
	}
	s.setClockLocked(dbNow)
	s.mu.Unlock()
	return lease, nil, nil
}

// Close releases lease after its connection closed. When the worker has
// already reconnected to this instance, the newer connection's lease stays
// held.
func (s *Sessions) Close(ctx context.Context, lease domain.Lease) error {
	s.mu.Lock()
	if cur, ok := s.held[lease.Identity]; ok && cur.Epoch == lease.Epoch {
		delete(s.held, lease.Identity)
	}
	s.mu.Unlock()
	return s.repo.Release(ctx, s.instance, lease)
}

// Renew makes every lease this instance holds valid for another lease
// duration, in one statement, and reads the database's clock.
func (s *Sessions) Renew(ctx context.Context) error {
	s.mu.Lock()
	held := make([]domain.Lease, 0, len(s.held))
	for _, l := range s.held {
		held = append(held, l)
	}
	s.mu.Unlock()
	dbNow, err := s.repo.Renew(ctx, s.instance, held, domain.LeaseDuration)
	if err != nil {
		return fmt.Errorf("renew the worker leases: %w", err)
	}
	s.mu.Lock()
	s.setClockLocked(dbNow)
	s.mu.Unlock()
	return nil
}

// Run renews the held leases at once and then every heartbeat interval until
// ctx ends. A failed renewal is logged and tried again at the next interval:
// a lease lasts three intervals.
func (s *Sessions) Run(ctx context.Context) error {
	ticker := time.NewTicker(workerprotocol.HeartbeatInterval)
	defer ticker.Stop()
	for {
		if err := s.Renew(ctx); err != nil && ctx.Err() == nil {
			s.logger.Error("Worker lease renewal failed", "instance", s.instance, "error", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// Now is the database's clock: its time when last read, moved on by the local
// time passed since. Before the first read it is the local clock.
func (s *Sessions) Now() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.clockRead {
		return s.local()
	}
	return s.dbAt.Add(s.local().Sub(s.localAt))
}

func (s *Sessions) setClockLocked(dbNow time.Time) {
	s.dbAt, s.localAt, s.clockRead = dbNow, s.local(), true
}
