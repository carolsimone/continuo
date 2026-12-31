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
	"github.com/carolsimone/continuo/pkg/clockoffset"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// Sessions holds the leases of the workers whose connections this
// execution-controller instance took. It takes a worker's lease when its
// Hello is accepted, renews every lease it holds in one statement each
// heartbeat interval and at once on a removal signal, tells a connection
// when its lease was lost (a newer connection took it, or the worker was
// removed), and releases a lease when its connection closes. It keeps the
// database's clock for the heartbeats, and reads it after each lease it took
// and each renewal.
type Sessions struct {
	repo     repository.WorkerConnectionRepository
	clock    ports.DatabaseClock
	judge    domain.Judge
	instance string
	logger   *slog.Logger
	local    func() time.Time
	removals ports.RemovalSignal
	// sender numbers and lists a held worker's intents; intents wakes every
	// held connection when a worker has a new intent.
	sender  ports.WorkerIntentSender
	intents ports.IntentSignal
	// again asks Run for one more renewal at once: a connection took its
	// lease while a renewal ran, so that renewal could not see it.
	again chan struct{}
	// checkRequests are the requests that a worker run its checks again,
	// which Run takes for the connections this instance holds when
	// checkSignal wakes, at each renewal and when a connection opens
	// (checksDue).
	checkRequests ports.WorkerCheckRequests
	checkSignal   ports.CheckRequestSignal
	checksDue     chan struct{}

	mu   sync.Mutex
	held map[domain.Identity]*Connection
	// renewals counts the renewals that have started.
	renewals uint64
	// started is the local clock when Sessions was built (steady), and
	// databaseAhead how far the database's clock is ahead of steady.
	started       time.Time
	databaseAhead clockoffset.Estimate
}

// Connection is one control stream's hold on a worker's lease. Lost
// receives, at most once, why the connection lost the lease.
type Connection struct {
	Lease domain.Lease
	lost  chan domain.Loss
	once  sync.Once
	// wake holds at most one signal that the worker may have a new intent.
	wake chan struct{}
	// reads holds the reads of logs to send the worker.
	reads chan domain.LogRead
	// checks holds at most one request that the worker run its checks
	// again.
	checks chan struct{}
}

// readQueue is how many reads of logs wait for one connection to send them;
// a read past them is not sent, and its reader is told the worker did not
// answer.
const readQueue = 16

func newConnection(l domain.Lease) *Connection {
	return &Connection{Lease: l, lost: make(chan domain.Loss, 1), wake: make(chan struct{}, 1), reads: make(chan domain.LogRead, readQueue),
		checks: make(chan struct{}, 1)}
}

// Checks receives a signal when a person asked the worker to run its checks
// again, to send it RunChecks.
func (c *Connection) Checks() <-chan struct{} { return c.checks }

func (c *Connection) askChecks() {
	select {
	case c.checks <- struct{}{}:
	default:
	}
}

// Reads receives the reads of logs to send the worker (ReadLog).
func (c *Connection) Reads() <-chan domain.LogRead { return c.reads }

// Wake receives a signal when the worker may have a new intent to send.
func (c *Connection) Wake() <-chan struct{} { return c.wake }

func (c *Connection) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// Lost receives why the connection lost the worker's lease, once.
func (c *Connection) Lost() <-chan domain.Loss { return c.lost }

func (c *Connection) lose(l domain.Loss) {
	c.once.Do(func() { c.lost <- l })
}

// Option changes how NewSessions builds a Sessions.
type Option func(*Sessions)

// WithLocalClock replaces the local clock the database's is measured against.
func WithLocalClock(now func() time.Time) Option { return func(s *Sessions) { s.local = now } }

// WithRemovalSignal makes Run renew the held leases at once whenever signal
// wakes, so a removed worker's connection ends within moments.
func WithRemovalSignal(signal ports.RemovalSignal) Option {
	return func(s *Sessions) { s.removals = signal }
}

// WithIntents numbers and lists the held workers' intents with sender, and
// wakes every held connection whenever signal wakes: a worker has a new
// intent.
func WithIntents(sender ports.WorkerIntentSender, signal ports.IntentSignal) Option {
	return func(s *Sessions) { s.sender, s.intents = sender, signal }
}

// WithCheckRequests sends each held connection's worker the requests that it
// run its checks again (requests), taking them whenever signal wakes, at each
// renewal and when a connection opens.
func WithCheckRequests(requests ports.WorkerCheckRequests, signal ports.CheckRequestSignal) Option {
	return func(s *Sessions) { s.checkRequests, s.checkSignal = requests, signal }
}

// NewSessions returns the Sessions of the execution-controller instance
// named instance, which judges each Hello with judge and keeps the time clock
// reads.
func NewSessions(repo repository.WorkerConnectionRepository, clock ports.DatabaseClock, judge domain.Judge, instance string, logger *slog.Logger, opts ...Option) *Sessions {
	s := &Sessions{repo: repo, clock: clock, judge: judge, instance: instance, logger: logger, local: time.Now,
		again: make(chan struct{}, 1), checksDue: make(chan struct{}, 1), held: map[domain.Identity]*Connection{}}
	for _, o := range opts {
		o(s)
	}
	s.started = s.local()
	return s
}

// Instance is the name of this execution-controller instance.
func (s *Sessions) Instance() string { return s.instance }

// Open takes the lease of the worker id names for a connection from from
// whose Hello is h. A Hello execution-controller does not take and a removed
// worker are refusals, with no lease taken; an error is
// execution-controller's own failure. A connection of the same worker this
// instance held before learns at once that it lost the lease. When a renewal
// started while the lease was taken, Run renews once more at once, so a
// removal that renewal acted on reaches this connection too.
func (s *Sessions) Open(ctx context.Context, id domain.Identity, h domain.Hello, from string) (*Connection, *domain.Refusal, error) {
	if refusal := s.judge.Hello(id, h); refusal != nil {
		return nil, refusal, nil
	}
	s.mu.Lock()
	renewalsBefore := s.renewals
	s.mu.Unlock()
	lease, err := s.repo.Take(ctx, domain.Taking{Identity: id, Instance: s.instance, FromAddress: from,
		Version: h.Version, Protocol: s.judge.Protocol(h), JobCapacity: h.JobCapacity, CheckReport: h.CheckReport}, domain.LeaseDuration)
	if errors.Is(err, domain.ErrWorkerRemoved) {
		return nil, domain.RemovedRefusal(id), nil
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
	missed := s.renewals != renewalsBefore
	s.mu.Unlock()
	if missed {
		select {
		case s.again <- struct{}{}:
		default:
		}
	}
	// A request made while the worker had no connection goes on this one.
	select {
	case s.checksDue <- struct{}{}:
	default:
	}
	s.readClock(ctx)
	return conn, nil, nil
}

// Close releases conn's lease after its connection closed for reason, and
// counts one disconnect of the worker for reason (none for
// domain.NoDisconnect: the older connection of a takeover, or one that
// ended before Welcome). When the worker has already
// reconnected, to this instance or another, the newer connection's lease
// stays held.
func (s *Sessions) Close(ctx context.Context, conn *Connection, reason domain.DisconnectReason) error {
	s.mu.Lock()
	if cur, ok := s.held[conn.Lease.Identity]; ok && cur == conn {
		delete(s.held, conn.Lease.Identity)
	}
	s.mu.Unlock()
	return s.repo.Release(ctx, s.instance, conn.Lease, reason)
}

// Report records the readiness and clock offset the worker of conn reported
// after Hello. A connection whose lease a newer one took records nothing.
func (s *Sessions) Report(ctx context.Context, conn *Connection, r domain.CheckReport) error {
	return s.repo.Report(ctx, s.instance, conn.Lease, r)
}

// CountTakeover counts a takeover of the worker id names and returns who
// holds its lease now.
func (s *Sessions) CountTakeover(ctx context.Context, id domain.Identity) (domain.Holder, error) {
	return s.repo.CountTakeover(ctx, id)
}

// Renew makes every lease this instance holds valid for another lease
// duration, in one statement, tells each connection whose lease was not
// renewed why it lost it, and then reads the database's clock.
func (s *Sessions) Renew(ctx context.Context) error {
	s.mu.Lock()
	s.renewals++
	held := make([]domain.Lease, 0, len(s.held))
	for _, c := range s.held {
		held = append(held, c.Lease)
	}
	s.mu.Unlock()
	lost, err := s.repo.Renew(ctx, s.instance, held, domain.LeaseDuration)
	if err != nil {
		return fmt.Errorf("renew the worker leases: %w", err)
	}
	s.mu.Lock()
	for _, l := range lost {
		if cur, ok := s.held[l.Identity]; ok && cur.Lease.Epoch == l.Epoch {
			delete(s.held, l.Identity)
			cur.lose(l.Loss)
		}
	}
	s.mu.Unlock()
	s.readClock(ctx)
	return nil
}

// Run renews the held leases at once, then every heartbeat interval,
// whenever the removal signal wakes and when Open asks for one more renewal,
// and wakes every held connection whenever the intent signal wakes, until
// ctx ends. A failed renewal is logged and tried again at the next
// interval: a lease lasts three intervals. After each renewal, whenever the
// check request signal wakes and when a connection opened, it takes the
// requests that a held worker run its checks again.
func (s *Sessions) Run(ctx context.Context) error {
	ticker := time.NewTicker(workerprotocol.HeartbeatInterval)
	defer ticker.Stop()
	var removals, intents, checkRequests <-chan struct{}
	if s.removals != nil {
		removals = s.removals.Wake()
	}
	if s.intents != nil {
		intents = s.intents.Wake()
	}
	if s.checkSignal != nil {
		checkRequests = s.checkSignal.Wake()
	}
	renew, takeChecks := true, true
	for {
		if renew {
			if err := s.Renew(ctx); err != nil && ctx.Err() == nil {
				s.logger.Error("Worker lease renewal failed", "instance", s.instance, "error", err)
			}
		}
		if takeChecks {
			s.TakeCheckRequests(ctx)
		}
		renew, takeChecks = true, true
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		case <-removals:
		case <-s.again:
		case <-intents:
			s.WakeAll()
			renew, takeChecks = false, false
		case <-checkRequests:
			renew = false
		case <-s.checksDue:
			renew = false
		}
	}
}

// TakeCheckRequests takes the requests that a worker whose connection this
// instance holds run its checks again, and signals each such connection to
// send RunChecks. A request taken for a connection that closes before it
// sends RunChecks is not sent again: the person sees the checks' times did
// not move, and asks again. A failed read is logged and tried again at the
// next renewal.
func (s *Sessions) TakeCheckRequests(ctx context.Context) {
	if s.checkRequests == nil {
		return
	}
	s.mu.Lock()
	held := make([]domain.Lease, 0, len(s.held))
	for _, c := range s.held {
		held = append(held, c.Lease)
	}
	s.mu.Unlock()
	if len(held) == 0 {
		return
	}
	ids, err := s.checkRequests.TakeRequests(ctx, s.instance, held)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Error("Taking the requests that workers run their checks again failed", "instance", s.instance, "error", err)
		}
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range ids {
		if c, ok := s.held[id]; ok {
			c.askChecks()
			s.logger.Info("A person asked the worker to run its checks again", "tenant", id.TenantID, "worker", id.WorkerID)
		}
	}
}

// WakeAll tells every connection this instance holds that its worker may
// have a new intent; each then sends what Intents lists.
func (s *Sessions) WakeAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.held {
		c.signal()
	}
}

// ReadLog hands r to the connection this instance holds of r's worker, to
// send it; false when it holds none, or that connection already has
// readQueue reads to send.
func (s *Sessions) ReadLog(r domain.LogRead) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.held[r.Worker]
	if !ok {
		return false
	}
	select {
	case c.reads <- r:
		return true
	default:
		s.logger.Warn("A worker connection has too many log reads to send; one is dropped", "tenant", r.Worker.TenantID,
			"worker", r.Worker.WorkerID, "request", r.Request)
		return false
	}
}

// Intents numbers the unsent intents of conn's worker and returns, in number
// order, every intent above `above` that is still to send
// (ports.WorkerIntentSender), for conn to send. It returns none without
// an intent sender, and domain.ErrLeaseLost, wrapped, when conn no longer
// holds the worker's lease.
func (s *Sessions) Intents(ctx context.Context, conn *Connection, above uint64) ([]domain.Intent, error) {
	if s.sender == nil {
		return nil, nil
	}
	return s.sender.NumberAndList(ctx, s.instance, conn.Lease, above)
}

// Now is the database's clock: the local clock, moved by how far the database's
// is ahead of it (readClock). Before the first read it is the local clock.
func (s *Sessions) Now() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	ahead, _ := s.databaseAhead.Offset()
	return s.steady().Add(ahead)
}

// clockReadLimit is how long a read of the database's clock may take, a small
// part of the heartbeat interval. A slower read would tell little, since the
// time read is off by up to half of what the read took.
const clockReadLimit = time.Second

// readClock measures the database's clock against the local one. The read is a
// statement of its own, after the lease was written: the time a commit takes,
// or a wait for a lock on the worker's row, would count as a difference between
// the two clocks. The time read is taken for the middle of the read, and the
// surest reading holds (clockoffset.Estimate), so a read that had to wait for a
// free connection to the database does not move the clock. A read that fails, or
// lasts longer than clockReadLimit, is logged and leaves the clock as it was: the
// lease is held all the same, and the next renewal reads again. The limit keeps a
// read that waits for a free connection, or for a database that is slow to answer,
// from holding up the renewals and the signals Run handles, and a worker's
// Welcome. On a connection whose other side is gone the driver waits on past it, as
// it does for the renewal itself, until the connection counts as dead after about
// 10 seconds (pkg/db.DeadConnectionLimit).
func (s *Sessions) readClock(ctx context.Context) {
	limited, cancel := context.WithTimeout(ctx, clockReadLimit)
	defer cancel()
	sent := s.steady()
	at, err := s.clock.Read(limited)
	got := s.steady()
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Error("Reading the database's clock failed; the last reading is kept", "instance", s.instance, "error", err)
		}
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.databaseAhead.Note(clockoffset.Exchange{Sent: sent, Received: at, Answered: at, Got: got})
}

// steady is the local clock as it was at started, moved on by the time passed
// since, so setting this machine's clock does not move the database's clock
// between two reads of it.
func (s *Sessions) steady() time.Time { return s.started.Add(s.local().Sub(s.started)) }
