package workerconn_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	"github.com/carolsimone/continuo/execution-controller/service/workerconn"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// leases is an in-memory WorkerConnectionRepository whose database clock is
// dbNow.
type leases struct {
	mu       sync.Mutex
	dbNow    time.Time
	rows     map[domain.Identity]*leaseRow
	renewals [][]domain.Lease
	failTake error
	// removed holds the workers on the deny list.
	removed map[domain.Identity]bool
	// takings, releases and reports record what each call was given.
	takings  []domain.Taking
	releases []domain.DisconnectReason
	reports  []domain.CheckReport
}

type leaseRow struct {
	heldBy     string
	epoch      uint64
	doneUpTo   uint64
	validUntil time.Time
	from       string
	ready      bool
}

func newLeases() *leases {
	return &leases{dbNow: time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC), rows: map[domain.Identity]*leaseRow{}}
}

func (l *leases) Take(_ context.Context, t domain.Taking, validFor time.Duration) (domain.Lease, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.failTake != nil {
		return domain.Lease{}, l.failTake
	}
	if l.removed[t.Identity] {
		return domain.Lease{}, fmt.Errorf("take: %w", domain.ErrWorkerRemoved)
	}
	l.takings = append(l.takings, t)
	r := l.rows[t.Identity]
	if r == nil {
		r = &leaseRow{}
		l.rows[t.Identity] = r
	}
	r.heldBy, r.epoch, r.validUntil, r.from, r.ready = t.Instance, r.epoch+1, l.dbNow.Add(validFor), t.FromAddress, t.Ready
	return domain.Lease{Identity: t.Identity, Epoch: r.epoch, DoneUpTo: r.doneUpTo}, nil
}

func (l *leases) Renew(_ context.Context, instance string, held []domain.Lease, validFor time.Duration) ([]domain.LostLease, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.renewals = append(l.renewals, append([]domain.Lease(nil), held...))
	var lost []domain.LostLease
	for _, h := range held {
		r := l.rows[h.Identity]
		switch {
		case l.removed[h.Identity]:
			lost = append(lost, domain.LostLease{Lease: h, Loss: domain.LossRemoved})
		case r != nil && r.heldBy == instance && r.epoch == h.Epoch:
			r.validUntil = l.dbNow.Add(validFor)
		default:
			lost = append(lost, domain.LostLease{Lease: h, Loss: domain.LossTaken})
		}
	}
	return lost, nil
}

func (l *leases) CountTakeover(context.Context, domain.Identity) (domain.Holder, error) {
	return domain.Holder{}, nil
}

func (l *leases) Removed(_ context.Context, id domain.Identity) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.removed[id], nil
}

func (l *leases) renewalCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.renewals)
}

func (l *leases) Release(_ context.Context, instance string, lease domain.Lease, reason domain.DisconnectReason) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if r := l.rows[lease.Identity]; r != nil && r.heldBy == instance && r.epoch == lease.Epoch {
		r.heldBy, r.validUntil = "", time.Time{}
	}
	if reason != domain.NoDisconnect {
		l.releases = append(l.releases, reason)
	}
	return nil
}

func (l *leases) Report(_ context.Context, instance string, lease domain.Lease, rep domain.CheckReport) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if r := l.rows[lease.Identity]; r != nil && r.heldBy == instance && r.epoch == lease.Epoch {
		l.reports = append(l.reports, rep)
	}
	return nil
}

func (l *leases) Statuses(context.Context) ([]domain.Status, time.Time, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []domain.Status
	for id, r := range l.rows {
		out = append(out, domain.Status{Identity: id, Connected: r.heldBy != "", Instance: r.heldBy})
	}
	return out, l.dbNow, nil
}

func (l *leases) row(id domain.Identity) leaseRow {
	l.mu.Lock()
	defer l.mu.Unlock()
	return *l.rows[id]
}

var (
	acme   = domain.Identity{TenantID: "acme", WorkerID: "worker"}
	globex = domain.Identity{TenantID: "globex", WorkerID: "worker"}
)

func helloOf(id domain.Identity) domain.Hello {
	return domain.Hello{WorkerID: id.WorkerID, Version: "0.27.0", ProtocolVersions: []uint32{1}, CheckReport: domain.CheckReport{Ready: true}}
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func newSessions(repo *leases) *workerconn.Sessions {
	return workerconn.NewSessions(repo, databaseClock(), domain.NewJudge("0.27.0", 1), "ec-1", quiet())
}

func TestOpen_TakesTheLeaseAndReturnsItsEpochAndSavedDoneUpTo(t *testing.T) {
	repo := newLeases()
	repo.rows[acme] = &leaseRow{epoch: 4, doneUpTo: 12}
	s := newSessions(repo)

	conn, refusal, err := s.Open(context.Background(), acme, helloOf(acme), "10.0.0.7:4000")

	require.NoError(t, err)
	assert.Nil(t, refusal)
	assert.Equal(t, domain.Lease{Identity: acme, Epoch: 5, DoneUpTo: 12}, conn.Lease)
	row := repo.row(acme)
	assert.Equal(t, "ec-1", row.heldBy)
	assert.Equal(t, "10.0.0.7:4000", row.from)
	assert.True(t, row.ready)
}

func TestOpen_ARefusedHelloTakesNoLease(t *testing.T) {
	repo := newLeases()
	s := newSessions(repo)
	h := helloOf(acme)
	h.ProtocolVersions = []uint32{9}

	_, refusal, err := s.Open(context.Background(), acme, h, "")

	require.NoError(t, err)
	require.NotNil(t, refusal)
	assert.Equal(t, model.WorkerConnectionRefusalProtocolUnsupported, refusal.Reason)
	assert.Empty(t, repo.rows)
}

func TestOpen_AFailedTakeIsAnError(t *testing.T) {
	repo := newLeases()
	repo.failTake = errors.New("postgres down")
	s := newSessions(repo)

	_, refusal, err := s.Open(context.Background(), acme, helloOf(acme), "")

	require.Error(t, err)
	assert.Nil(t, refusal)
}

// One renewal moves every lease the instance holds; a closed connection's
// lease is released and no longer renewed.
func TestRenew_RenewsEveryHeldLeaseInOneCallAndStopsAfterClose(t *testing.T) {
	repo := newLeases()
	s := newSessions(repo)
	ctx := context.Background()
	a, _, err := s.Open(ctx, acme, helloOf(acme), "")
	require.NoError(t, err)
	g, _, err := s.Open(ctx, globex, helloOf(globex), "")
	require.NoError(t, err)

	require.NoError(t, s.Renew(ctx))
	require.NoError(t, s.Close(ctx, a, domain.DisconnectWorkerClosed))
	require.NoError(t, s.Renew(ctx))

	require.Len(t, repo.renewals, 2)
	assert.ElementsMatch(t, []domain.Lease{a.Lease, g.Lease}, repo.renewals[0])
	assert.Equal(t, []domain.Lease{g.Lease}, repo.renewals[1])
	assert.Empty(t, repo.row(acme).heldBy, "the closed connection's lease is released")
}

// A worker that reconnects to the same instance before the instance saw its
// old connection close holds the newer lease, and the old connection learns
// at once that it lost it; closing the old connection leaves the newer one
// held and renewed.
func TestClose_OfAnOlderConnectionLeavesTheNewerLeaseHeld(t *testing.T) {
	repo := newLeases()
	s := newSessions(repo)
	ctx := context.Background()
	old, _, err := s.Open(ctx, acme, helloOf(acme), "")
	require.NoError(t, err)
	newer, _, err := s.Open(ctx, acme, helloOf(acme), "")
	require.NoError(t, err)
	assert.Equal(t, domain.LossTaken, lossOf(t, old))

	require.NoError(t, s.Close(ctx, old, domain.DisconnectWorkerClosed))
	require.NoError(t, s.Renew(ctx))

	assert.Equal(t, "ec-1", repo.row(acme).heldBy)
	assert.Equal(t, []domain.Lease{newer.Lease}, repo.renewals[0])
}

// theDatabasesTime is what databaseClock reads.
var theDatabasesTime = time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)

func databaseClock() *fakes.FakeDatabaseClock { return fakes.NewFakeDatabaseClock(theDatabasesTime) }

// readTrip is a DatabaseClock whose reads take time: out passes before the
// database tells its time and back after it, on the local clock and on the
// database's. A read fails with failure when it is set.
type readTrip struct {
	*fakes.FakeDatabaseClock
	local     time.Time
	out, back time.Duration
	failure   error
}

func (r *readTrip) pass(d time.Duration) {
	r.local = r.local.Add(d)
	r.Advance(d)
}

func (r *readTrip) Read(ctx context.Context) (time.Time, error) {
	if r.failure != nil {
		return time.Time{}, r.failure
	}
	r.pass(r.out)
	defer r.pass(r.back)
	return r.FakeDatabaseClock.Read(ctx)
}

// newReadTrip is a database an hour ahead of the local clock.
func newReadTrip() *readTrip {
	return &readTrip{FakeDatabaseClock: databaseClock(), local: theDatabasesTime.Add(-time.Hour)}
}

func (r *readTrip) sessions(repo *leases) *workerconn.Sessions {
	return workerconn.NewSessions(repo, r, domain.NewJudge("", 1), "ec-1", quiet(), workerconn.WithLocalClock(func() time.Time { return r.local }))
}

// A clock whose reads take time keeps the contract the database's clock keeps.
func TestReadTrip_KeepsTheDatabaseClocksContract(t *testing.T) {
	portstest.RunDatabaseClockContract(t, func(*testing.T) (ports.DatabaseClock, func(time.Duration)) {
		db := newReadTrip()
		db.out, db.back = time.Millisecond, time.Millisecond
		return db, db.pass
	})
}

// The time execution-controller sends in its heartbeat is the database's
// clock, moved on by the time passed since it was read. The time read is taken
// for the middle of the read, after a renewal and after a lease was taken.
func TestNow_PairsTheDatabasesTimeWithTheMiddleOfItsRead(t *testing.T) {
	ctx := context.Background()
	for name, write := range map[string]func(s *workerconn.Sessions) error{
		"a lease taken":   func(s *workerconn.Sessions) error { _, _, err := s.Open(ctx, acme, helloOf(acme), ""); return err },
		"a lease renewed": func(s *workerconn.Sessions) error { return s.Renew(ctx) },
	} {
		t.Run(name, func(t *testing.T) {
			db := newReadTrip()
			db.out, db.back = 30*time.Millisecond, 10*time.Millisecond
			s := db.sessions(newLeases())
			require.NoError(t, write(s))

			db.pass(7 * time.Second)

			// The read lasted 40 ms and the database told its time after 30.
			assert.Equal(t, theDatabasesTime.Add(30*time.Millisecond).Add(20*time.Millisecond).Add(7*time.Second), s.Now())
		})
	}
}

// A read that had to wait, as for a free connection to the database, tells
// less of the database's clock than the quick one before it, which holds.
func TestNow_AReadThatWaitedDoesNotMoveTheClock(t *testing.T) {
	db := newReadTrip()
	s := db.sessions(newLeases())
	require.NoError(t, s.Renew(context.Background()))
	db.pass(15 * time.Second)
	db.out = 500 * time.Millisecond

	require.NoError(t, s.Renew(context.Background()))

	assert.Equal(t, theDatabasesTime.Add(15500*time.Millisecond), s.Now())
}

// A failed read of the database's clock takes nothing from a lease that was
// written: the connection is held and renewed, and the clock last read moves on.
func TestNow_AFailedReadKeepsTheLeaseAndTheLastReading(t *testing.T) {
	ctx := context.Background()
	repo, db := newLeases(), newReadTrip()
	s := db.sessions(repo)
	require.NoError(t, s.Renew(ctx))
	db.failure = errors.New("postgres down")
	db.pass(7 * time.Second)

	_, refusal, err := s.Open(ctx, acme, helloOf(acme), "")
	require.NoError(t, err)
	require.Nil(t, refusal)
	repo.dbNow = repo.dbNow.Add(15 * time.Second)
	require.NoError(t, s.Renew(ctx))

	assert.Equal(t, repo.dbNow.Add(domain.LeaseDuration), repo.row(acme).validUntil, "the lease is renewed")
	assert.Equal(t, theDatabasesTime.Add(7*time.Second), s.Now())
}

// stalledClock is a DatabaseClock whose reads last until their context ends, as
// when no connection to the database is free. It never tells a time, so the
// contract of DatabaseClock, which reads two, cannot run on it.
type stalledClock struct{}

func (stalledClock) Read(ctx context.Context) (time.Time, error) {
	<-ctx.Done()
	return time.Time{}, ctx.Err()
}

// A read of the database's clock that never gets a connection holds up neither the renewals,
// which keep every lease this instance holds, nor a worker's Welcome.
func TestRun_AStalledClockReadHoldsUpNoRenewal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		repo := newLeases()
		s := workerconn.NewSessions(repo, stalledClock{}, domain.NewJudge("", 1), "ec-1", quiet())
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { _ = s.Run(ctx); close(done) }()
		defer func() { cancel(); <-done }()

		opening := time.Now()
		_, _, err := s.Open(ctx, acme, helloOf(acme), "")
		require.NoError(t, err)
		assert.Less(t, time.Since(opening), 5*time.Second, "the worker waits for its Welcome")
		time.Sleep(3*workerprotocol.HeartbeatInterval + time.Second)
		synctest.Wait()

		assert.GreaterOrEqual(t, repo.renewalCount(), 4, "one at the start and one each heartbeat interval")
	})
}

// Before the first read, the clock is the local one.
func TestNow_IsTheLocalClockBeforeTheFirstRead(t *testing.T) {
	db := newReadTrip()
	s := db.sessions(newLeases())
	db.pass(time.Second)
	assert.Equal(t, db.local, s.Now())
}

// scriptedTakes is a WorkerConnectionRepository whose Take returns the epochs
// it is given, in order, and which records every renewal.
type scriptedTakes struct {
	epochs   []uint64
	renewals [][]domain.Lease
}

func (s *scriptedTakes) Take(_ context.Context, t domain.Taking, _ time.Duration) (domain.Lease, error) {
	e := s.epochs[0]
	s.epochs = s.epochs[1:]
	return domain.Lease{Identity: t.Identity, Epoch: e}, nil
}

func (s *scriptedTakes) Renew(_ context.Context, _ string, held []domain.Lease, _ time.Duration) ([]domain.LostLease, error) {
	s.renewals = append(s.renewals, append([]domain.Lease(nil), held...))
	return nil, nil
}

func (s *scriptedTakes) Release(context.Context, string, domain.Lease, domain.DisconnectReason) error {
	return nil
}
func (s *scriptedTakes) Report(context.Context, string, domain.Lease, domain.CheckReport) error {
	return nil
}
func (s *scriptedTakes) Statuses(context.Context) ([]domain.Status, time.Time, error) {
	return nil, time.Time{}, nil
}

func (s *scriptedTakes) CountTakeover(context.Context, domain.Identity) (domain.Holder, error) {
	return domain.Holder{}, nil
}

func (s *scriptedTakes) Removed(context.Context, domain.Identity) (bool, error) { return false, nil }

// Two connections of one worker that take its lease at once may come back in
// either order; the instance renews the higher epoch, the one the database
// holds, even when the lower one comes back last, and the connection of the
// lower one learns at once that it lost the lease.
func TestOpen_KeepsTheHigherEpochWhenTakesReturnOutOfOrder(t *testing.T) {
	repo := &scriptedTakes{epochs: []uint64{6, 5}}
	s := workerconn.NewSessions(repo, databaseClock(), domain.NewJudge("0.27.0", 1), "ec-1", quiet())
	ctx := context.Background()
	newer, _, err := s.Open(ctx, acme, helloOf(acme), "")
	require.NoError(t, err)
	older, _, err := s.Open(ctx, acme, helloOf(acme), "")
	require.NoError(t, err)
	assert.Equal(t, domain.LossTaken, lossOf(t, older))

	require.NoError(t, s.Renew(ctx))
	require.NoError(t, s.Close(ctx, older, domain.DisconnectWorkerClosed))
	require.NoError(t, s.Renew(ctx))

	assert.Equal(t, [][]domain.Lease{{newer.Lease}, {newer.Lease}}, repo.renewals)
	select {
	case loss := <-newer.Lost():
		t.Fatalf("the connection that holds the lease was told it lost it (%s)", loss)
	default:
	}
}

// lossOf returns the loss conn was told of, failing when none arrives.
func lossOf(t *testing.T, conn *workerconn.Connection) domain.Loss {
	t.Helper()
	select {
	case loss := <-conn.Lost():
		return loss
	case <-time.After(5 * time.Second):
		t.Fatal("the connection was never told it lost the worker's lease")
	}
	return ""
}

// A removed worker's connection takes no lease: it is refused as removed.
func TestOpen_ARemovedWorkerIsRefused(t *testing.T) {
	repo := newLeases()
	repo.removed = map[domain.Identity]bool{acme: true}
	s := newSessions(repo)

	conn, refusal, err := s.Open(context.Background(), acme, helloOf(acme), "")

	require.NoError(t, err)
	assert.Nil(t, conn)
	require.NotNil(t, refusal)
	assert.Equal(t, model.WorkerConnectionRefusalWorkerRemoved, refusal.Reason)
}

// A renewal that finds a lease taken by a newer connection, or a worker
// removed, tells that connection why it lost the lease, and renews it no
// more; the other leases stay held.
func TestRenew_TellsEachConnectionThatLostItsLeaseWhy(t *testing.T) {
	repo := newLeases()
	s := newSessions(repo)
	ctx := context.Background()
	a, _, err := s.Open(ctx, acme, helloOf(acme), "")
	require.NoError(t, err)
	g, _, err := s.Open(ctx, globex, helloOf(globex), "")
	require.NoError(t, err)
	initech := domain.Identity{TenantID: "initech", WorkerID: "worker"}
	i, _, err := s.Open(ctx, initech, helloOf(initech), "")
	require.NoError(t, err)
	repo.mu.Lock()
	repo.rows[globex].heldBy, repo.rows[globex].epoch = "ec-2", g.Lease.Epoch+1
	repo.removed = map[domain.Identity]bool{initech: true}
	repo.mu.Unlock()

	require.NoError(t, s.Renew(ctx))
	require.NoError(t, s.Renew(ctx))

	assert.Equal(t, domain.LossTaken, lossOf(t, g))
	assert.Equal(t, domain.LossRemoved, lossOf(t, i))
	select {
	case loss := <-a.Lost():
		t.Fatalf("a lease still held was reported lost (%s)", loss)
	default:
	}
	assert.Equal(t, []domain.Lease{a.Lease}, repo.renewals[1])
}

// signal is a removal signal the test fires by hand.
type signal chan struct{}

func (s signal) Wake() <-chan struct{} { return s }

// A removal signal renews the held leases at once, so a removed worker's
// connection ends within moments, not at the next heartbeat interval.
func TestRun_ARemovalSignalRenewsAtOnce(t *testing.T) {
	repo := newLeases()
	removals := make(signal, 1)
	s := workerconn.NewSessions(repo, databaseClock(), domain.NewJudge("0.27.0", 1), "ec-1", quiet(), workerconn.WithRemovalSignal(removals))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = s.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	require.Eventually(t, func() bool { return repo.renewalCount() == 1 }, 5*time.Second, 5*time.Millisecond)

	removals <- struct{}{}

	require.Eventually(t, func() bool { return repo.renewalCount() == 2 }, 5*time.Second, 5*time.Millisecond)
}

// blockingTake is a lease store whose Take waits until the test releases it,
// so a renewal can run while a connection takes its lease. afterTake, when
// set, runs once the lease is taken, before Take returns.
type blockingTake struct {
	*leases
	taking    chan struct{}
	release   chan struct{}
	afterTake func()
}

func (b *blockingTake) Take(ctx context.Context, t domain.Taking, validFor time.Duration) (domain.Lease, error) {
	close(b.taking)
	<-b.release
	lease, err := b.leases.Take(ctx, t, validFor)
	if b.afterTake != nil {
		b.afterTake()
	}
	return lease, err
}

// A worker removed while its connection takes the lease: the renewal that
// acts on the removal runs before the connection is held, so it cannot see
// it. Run renews once more at once when the connection is held, so the
// connection learns of the removal within moments, not at the next heartbeat
// interval.
func TestOpen_AConnectionTakenWhileARenewalRanIsRenewedAgainAtOnce(t *testing.T) {
	repo := &blockingTake{leases: newLeases(), taking: make(chan struct{}), release: make(chan struct{})}
	removals := make(signal, 1)
	s := workerconn.NewSessions(repo, databaseClock(), domain.NewJudge("0.27.0", 1), "ec-1", quiet(), workerconn.WithRemovalSignal(removals))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = s.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	require.Eventually(t, func() bool { return repo.renewalCount() == 1 }, 5*time.Second, 5*time.Millisecond)

	opened := make(chan *workerconn.Connection, 1)
	go func() {
		conn, _, err := s.Open(ctx, acme, helloOf(acme), "")
		assert.NoError(t, err)
		opened <- conn
	}()
	<-repo.taking
	repo.mu.Lock()
	repo.removed = map[domain.Identity]bool{acme: true}
	repo.mu.Unlock()
	removals <- struct{}{}
	require.Eventually(t, func() bool { return repo.renewalCount() == 2 }, 5*time.Second, 5*time.Millisecond)
	// Take runs as if the removal committed after it: the worker is not
	// removed while Take writes, and is once Take has written, before Open
	// asks for the renewal that must see it.
	repo.mu.Lock()
	repo.removed = nil
	repo.mu.Unlock()
	repo.afterTake = func() {
		repo.mu.Lock()
		repo.removed = map[domain.Identity]bool{acme: true}
		repo.mu.Unlock()
	}
	close(repo.release)
	conn := <-opened

	assert.Equal(t, domain.LossRemoved, lossOf(t, conn))
}

// Open records the version, clock offset and Job capacity the worker said in
// Hello, and the protocol the two sides speak; Close passes on why the connection ended; Report records the checks
// the worker reported on the connection that holds the lease, and a
// connection a newer one replaced records none.
func TestSessions_RecordTheHelloTheReasonAndTheReports(t *testing.T) {
	repo := newLeases()
	s := workerconn.NewSessions(repo, databaseClock(), domain.NewJudge("", 1, 2), "ec-1", slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx := context.Background()
	h := helloOf(acme)
	h.ProtocolVersions = []uint32{2, 3}
	h.ClockOffset = domain.ClockOffset{Seconds: 3, Known: true}
	h.JobCapacity = 8

	conn, refusal, err := s.Open(ctx, acme, h, "10.0.0.1:1")
	require.NoError(t, err)
	require.Nil(t, refusal)
	require.Len(t, repo.takings, 1)
	assert.Equal(t, "0.27.0", repo.takings[0].Version)
	assert.Equal(t, domain.ClockOffset{Seconds: 3, Known: true}, repo.takings[0].ClockOffset)
	assert.Equal(t, uint32(8), repo.takings[0].JobCapacity, "the Job capacity the worker offers")
	assert.Equal(t, uint32(2), repo.takings[0].Protocol, "the newest protocol both sides know")

	report := domain.CheckReport{Ready: true, ClockOffset: domain.ClockOffset{Seconds: -1, Known: true}}
	require.NoError(t, s.Report(ctx, conn, report))
	newer, _, err := s.Open(ctx, acme, h, "10.0.0.1:2")
	require.NoError(t, err)
	require.NoError(t, s.Report(ctx, conn, domain.CheckReport{}))
	assert.Equal(t, []domain.CheckReport{report}, repo.reports)

	require.NoError(t, s.Close(ctx, conn, domain.DisconnectMissedHeartbeats))
	require.NoError(t, s.Close(ctx, newer, domain.DisconnectShutdown))
	assert.Equal(t, []domain.DisconnectReason{domain.DisconnectMissedHeartbeats, domain.DisconnectShutdown}, repo.releases,
		"each ended connection counts its disconnect, whether or not it still held the lease")
	assert.Equal(t, leaseRow{}.heldBy, repo.row(acme).heldBy, "the newer connection's close released the lease")
}

// A read of a log goes to the connection this instance holds of the read's
// worker, and to no other; a worker this instance holds no connection of is
// answered false.
func TestReadLog_GoesToTheConnectionOfTheReadsWorker(t *testing.T) {
	s := newSessions(newLeases())
	conn, _, err := s.Open(context.Background(), acme, helloOf(acme), "10.0.0.7:4000")
	require.NoError(t, err)
	read := domain.LogRead{Request: "r-1", Worker: acme, Location: "s3://acme-logs/continuo-logs/job-1/a-1/dbt-job.log"}

	assert.True(t, s.ReadLog(read))
	select {
	case got := <-conn.Reads():
		assert.Equal(t, read, got)
	default:
		t.Fatal("the connection holds the read")
	}
	assert.False(t, s.ReadLog(domain.LogRead{Request: "r-2", Worker: globex}), "no connection of globex's worker")
	require.NoError(t, s.Close(context.Background(), conn, domain.DisconnectWorkerClosed))
	assert.False(t, s.ReadLog(read), "a closed connection takes no read")
}

// A person's request that a worker run its checks again reaches, once, the
// connection this instance holds of that worker, as soon as the request
// signal wakes; a worker whose lease another instance holds gets nothing
// here, and a request made while the worker was away reaches the connection
// that opens next.
func TestRun_ACheckRequestReachesTheConnectionOfItsWorkerOnce(t *testing.T) {
	repo := newLeases()
	requests := fakes.NewFakeWorkerCheckRequests()
	signal := make(signal, 1)
	s := workerconn.NewSessions(repo, databaseClock(), domain.NewJudge("0.27.0", 1), "ec-1", quiet(), workerconn.WithCheckRequests(requests, signal))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = s.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	acme := domain.Identity{TenantID: "acme", WorkerID: "worker"}
	elsewhere := domain.Identity{TenantID: "acme", WorkerID: "other"}
	// The fake requests hold the same leases as the sessions' store: each
	// connection is noted there before it opens.
	requests.Connect(t, "ec-1", acme)
	requests.Connect(t, "ec-2", elsewhere)
	conn, refusal, err := s.Open(ctx, acme, domain.Hello{WorkerID: "worker", Version: "0.27.0", ProtocolVersions: []uint32{1}}, "10.0.0.1:1")
	require.NoError(t, err)
	require.Nil(t, refusal)
	require.NoError(t, requests.Request(ctx, elsewhere))
	require.NoError(t, requests.Request(ctx, acme))
	signal <- struct{}{}

	select {
	case <-conn.Checks():
	case <-time.After(5 * time.Second):
		t.Fatal("the request never reached the worker's connection")
	}
	signal <- struct{}{}
	select {
	case <-conn.Checks():
		t.Fatal("a request reached the connection twice")
	case <-time.After(200 * time.Millisecond):
	}

	require.NoError(t, s.Close(ctx, conn, domain.DisconnectWorkerClosed))
	require.NoError(t, requests.Request(ctx, acme))
	requests.Connect(t, "ec-1", acme)
	again, _, err := s.Open(ctx, acme, domain.Hello{WorkerID: "worker", Version: "0.27.0", ProtocolVersions: []uint32{1}}, "10.0.0.1:2")
	require.NoError(t, err)
	select {
	case <-again.Checks():
	case <-time.After(5 * time.Second):
		t.Fatal("a request made while the worker was away never reached its next connection")
	}
}
