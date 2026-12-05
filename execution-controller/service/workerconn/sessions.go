package workerconn

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"golang.org/x/time/rate"
)

// Sessions holds the leases of the workers whose connections this
// execution-controller instance took. It takes a worker's lease when its
// Hello is accepted, renews every lease it holds in one statement each
// heartbeat interval and at once on a removal signal, tells a connection
// when its lease was lost (a newer connection took it, or the worker was
// removed), and releases a lease when its connection closes. It limits how
// many new connections it accepts, and keeps the database's clock, as last
// read, for the heartbeats.
type Sessions struct {
	repo     repository.WorkerConnectionRepository
	judge    domain.Judge
	instance string
	logger   *slog.Logger
	local    func() time.Time
	removals ports.RemovalSignal
	accept   *rate.Limiter
	// acceptWait is how long a connection waits for the accept limit before
	// it is refused as busy.
	acceptWait time.Duration

	mu        sync.Mutex
	held      map[domain.Identity]*Connection
	dbAt      time.Time // the database's clock when last read
	localAt   time.Time // the local clock at that moment
	clockRead bool
}

// Connection is one control stream's hold on a worker's lease. Lost
// receives, at most once, why the connection lost the lease.
type Connection struct {
	Lease domain.Lease
	lost  chan domain.Loss
	once  sync.Once
}

func newConnection(l domain.Lease) *Connection {
	return &Connection{Lease: l, lost: make(chan domain.Loss, 1)}
}

// Lost receives why the connection lost the worker's lease, once.
func (c *Connection) Lost() <-chan domain.Loss { return c.lost }

func (c *Connection) lose(l domain.Loss) {
	c.once.Do(func() { c.lost <- l })
}

// Option changes how NewSessions builds a Sessions.
type Option func(*Sessions)

// WithLocalClock replaces the local clock that moves the database's time on
// between two reads of it.
func WithLocalClock(now func() time.Time) Option { return func(s *Sessions) { s.local = now } }

// WithRemovalSignal makes Run renew the held leases at once whenever signal
// wakes, so a removed worker's connection ends within moments.
func WithRemovalSignal(signal ports.RemovalSignal) Option {
	return func(s *Sessions) { s.removals = signal }
}

// WithAcceptLimit replaces the limit on new connections: perSecond on
// average with bursts of burst, a connection waiting at most wait for its
// turn (domain.AcceptPerSecond, domain.AcceptBurst and domain.AcceptWait).
func WithAcceptLimit(perSecond float64, burst int, wait time.Duration) Option {
	return func(s *Sessions) { s.accept, s.acceptWait = rate.NewLimiter(rate.Limit(perSecond), burst), wait }
}

// NewSessions returns the Sessions of the execution-controller instance
// named instance, which judges each Hello with judge.
func NewSessions(repo repository.WorkerConnectionRepository, judge domain.Judge, instance string, logger *slog.Logger, opts ...Option) *Sessions {
	s := &Sessions{repo: repo, judge: judge, instance: instance, logger: logger, local: time.Now,
		accept:     rate.NewLimiter(rate.Limit(domain.AcceptPerSecond), domain.AcceptBurst),
		acceptWait: domain.AcceptWait,
		held:       map[domain.Identity]*Connection{}}
	for _, o := range opts {
		o(s)
	}
	return s
}

// Instance is the name of this execution-controller instance.
func (s *Sessions) Instance() string { return s.instance }

// Open takes the lease of the worker id names for a connection from from
// whose Hello is h. A connection that waits for the accept limit longer than
// it may, a Hello execution-controller does not take and a removed worker are
// refusals, with no lease taken; an error is execution-controller's own
// failure. A connection of the same worker this instance held before learns
// at once that it lost the lease.
func (s *Sessions) Open(ctx context.Context, id domain.Identity, h domain.Hello, from string) (*Connection, *domain.Refusal, error) {
	waitCtx, cancel := context.WithTimeout(ctx, s.acceptWait)
	err := s.accept.Wait(waitCtx)
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		return nil, &domain.Refusal{Reason: model.WorkerConnectionRefusalInstanceBusy,
			Message: fmt.Sprintf("execution-controller instance %s takes at most %g new connections a second; connect again", s.instance, float64(s.accept.Limit()))}, nil
	}
	if refusal := s.judge.Hello(id, h); refusal != nil {
		return nil, refusal, nil
	}
	lease, dbNow, err := s.repo.Take(ctx, domain.Taking{Identity: id, Instance: s.instance, FromAddress: from,
		Ready: h.Ready, FailedCheck: h.FailedCheck}, domain.LeaseDuration)
	if errors.Is(err, domain.ErrWorkerRemoved) {
		return nil, &domain.Refusal{Reason: model.WorkerConnectionRefusalWorkerRemoved,
			Message: fmt.Sprintf("worker %s of tenant %s was removed", id.WorkerID, id.TenantID)}, nil
	}
	if err != nil {
		return nil, nil, err
	}
	conn := newConnection(lease)
	s.mu.Lock()
	// Two connections of one worker may take its lease on this instance at
	// once and return in either order; the higher epoch is the one the
	// database holds, so only it is kept for renewal, and the other
	// connection lost the lease.
	if cur, ok := s.held[id]; !ok || lease.Epoch > cur.Lease.Epoch {
		s.held[id] = conn
		if ok {
			cur.lose(domain.LossTaken)
		}
	} else {
		conn.lose(domain.LossTaken)
	}
	s.setClockLocked(dbNow)
	s.mu.Unlock()
	return conn, nil, nil
}

// Close releases conn's lease after its connection closed. When the worker
// has already reconnected to this instance, the newer connection's lease
// stays held.
func (s *Sessions) Close(ctx context.Context, conn *Connection) error {
	s.mu.Lock()
	if cur, ok := s.held[conn.Lease.Identity]; ok && cur == conn {
		delete(s.held, conn.Lease.Identity)
	}
	s.mu.Unlock()
	return s.repo.Release(ctx, s.instance, conn.Lease)
}

// CountTakeover counts a takeover of the worker id names and returns who
// holds its lease now.
func (s *Sessions) CountTakeover(ctx context.Context, id domain.Identity) (domain.Holder, error) {
	return s.repo.CountTakeover(ctx, id)
}

// Renew makes every lease this instance holds valid for another lease
// duration, in one statement, reads the database's clock, and tells each
// connection whose lease was not renewed why it lost it.
func (s *Sessions) Renew(ctx context.Context) error {
	s.mu.Lock()
	held := make([]domain.Lease, 0, len(s.held))
	for _, c := range s.held {
		held = append(held, c.Lease)
	}
	s.mu.Unlock()
	dbNow, lost, err := s.repo.Renew(ctx, s.instance, held, domain.LeaseDuration)
	if err != nil {
		return fmt.Errorf("renew the worker leases: %w", err)
	}
	s.mu.Lock()
	s.setClockLocked(dbNow)
	for _, l := range lost {
		if cur, ok := s.held[l.Identity]; ok && cur.Lease.Epoch == l.Epoch {
			delete(s.held, l.Identity)
			cur.lose(l.Loss)
		}
	}
	s.mu.Unlock()
	return nil
}

// Run renews the held leases at once, then every heartbeat interval and
// whenever the removal signal wakes, until ctx ends. A failed renewal is
// logged and tried again at the next interval: a lease lasts three
// intervals.
func (s *Sessions) Run(ctx context.Context) error {
	ticker := time.NewTicker(workerprotocol.HeartbeatInterval)
	defer ticker.Stop()
	var removals <-chan struct{}
	if s.removals != nil {
		removals = s.removals.Wake()
	}
	for {
		if err := s.Renew(ctx); err != nil && ctx.Err() == nil {
			s.logger.Error("Worker lease renewal failed", "instance", s.instance, "error", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		case <-removals:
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
