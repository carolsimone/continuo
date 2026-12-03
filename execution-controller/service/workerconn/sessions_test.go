package workerconn_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/workerconn"
	"github.com/carolsimone/continuo/pkg/domain/model"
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

func (l *leases) Take(_ context.Context, t domain.Taking, validFor time.Duration) (domain.Lease, time.Time, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.failTake != nil {
		return domain.Lease{}, time.Time{}, l.failTake
	}
	r := l.rows[t.Identity]
	if r == nil {
		r = &leaseRow{}
		l.rows[t.Identity] = r
	}
	r.heldBy, r.epoch, r.validUntil, r.from, r.ready = t.Instance, r.epoch+1, l.dbNow.Add(validFor), t.FromAddress, t.Ready
	return domain.Lease{Identity: t.Identity, Epoch: r.epoch, DoneUpTo: r.doneUpTo}, l.dbNow, nil
}

func (l *leases) Renew(_ context.Context, instance string, held []domain.Lease, validFor time.Duration) (time.Time, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.renewals = append(l.renewals, append([]domain.Lease(nil), held...))
	for _, h := range held {
		if r := l.rows[h.Identity]; r != nil && r.heldBy == instance && r.epoch == h.Epoch {
			r.validUntil = l.dbNow.Add(validFor)
		}
	}
	return l.dbNow, nil
}

func (l *leases) Release(_ context.Context, instance string, lease domain.Lease) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if r := l.rows[lease.Identity]; r != nil && r.heldBy == instance && r.epoch == lease.Epoch {
		r.heldBy, r.validUntil = "", time.Time{}
	}
	return nil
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
	return domain.Hello{WorkerID: id.WorkerID, Version: "0.27.0", ProtocolVersions: []uint32{1}, Ready: true}
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func newSessions(repo *leases) *workerconn.Sessions {
	return workerconn.NewSessions(repo, domain.NewJudge("0.27.0", 1), "ec-1", quiet())
}

func TestOpen_TakesTheLeaseAndReturnsItsEpochAndSavedDoneUpTo(t *testing.T) {
	repo := newLeases()
	repo.rows[acme] = &leaseRow{epoch: 4, doneUpTo: 12}
	s := newSessions(repo)

	lease, refusal, err := s.Open(context.Background(), acme, helloOf(acme), "10.0.0.7:4000")

	require.NoError(t, err)
	assert.Nil(t, refusal)
	assert.Equal(t, domain.Lease{Identity: acme, Epoch: 5, DoneUpTo: 12}, lease)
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
	require.NoError(t, s.Close(ctx, a))
	require.NoError(t, s.Renew(ctx))

	require.Len(t, repo.renewals, 2)
	assert.ElementsMatch(t, []domain.Lease{a, g}, repo.renewals[0])
	assert.Equal(t, []domain.Lease{g}, repo.renewals[1])
	assert.Empty(t, repo.row(acme).heldBy, "the closed connection's lease is released")
}

// A worker that reconnects to the same instance before the instance saw its
// old connection close holds the newer lease; closing the old connection
// leaves the newer one held and renewed.
func TestClose_OfAnOlderConnectionLeavesTheNewerLeaseHeld(t *testing.T) {
	repo := newLeases()
	s := newSessions(repo)
	ctx := context.Background()
	old, _, err := s.Open(ctx, acme, helloOf(acme), "")
	require.NoError(t, err)
	newer, _, err := s.Open(ctx, acme, helloOf(acme), "")
	require.NoError(t, err)

	require.NoError(t, s.Close(ctx, old))
	require.NoError(t, s.Renew(ctx))

	assert.Equal(t, "ec-1", repo.row(acme).heldBy)
	assert.Equal(t, []domain.Lease{newer}, repo.renewals[0])
}

// The time execution-controller sends in its heartbeat is the database's
// clock, as last read, moved on by the time passed since.
func TestNow_IsTheDatabaseClockMovedOnByLocalTime(t *testing.T) {
	repo := newLeases()
	local := time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC) // an hour behind the database
	s := workerconn.NewSessions(repo, domain.NewJudge("", 1), "ec-1", quiet(), workerconn.WithLocalClock(func() time.Time { return local }))
	require.NoError(t, s.Renew(context.Background()))

	local = local.Add(7 * time.Second)

	assert.Equal(t, repo.dbNow.Add(7*time.Second), s.Now())
}

// scriptedTakes is a WorkerConnectionRepository whose Take returns the epochs
// it is given, in order, and which records every renewal.
type scriptedTakes struct {
	epochs   []uint64
	renewals [][]domain.Lease
}

func (s *scriptedTakes) Take(_ context.Context, t domain.Taking, _ time.Duration) (domain.Lease, time.Time, error) {
	e := s.epochs[0]
	s.epochs = s.epochs[1:]
	return domain.Lease{Identity: t.Identity, Epoch: e}, time.Time{}, nil
}

func (s *scriptedTakes) Renew(_ context.Context, _ string, held []domain.Lease, _ time.Duration) (time.Time, error) {
	s.renewals = append(s.renewals, append([]domain.Lease(nil), held...))
	return time.Time{}, nil
}

func (s *scriptedTakes) Release(context.Context, string, domain.Lease) error { return nil }

// Two connections of one worker that take its lease at once may come back in
// either order; the instance renews the higher epoch, the one the database
// holds, even when the lower one comes back last.
func TestOpen_KeepsTheHigherEpochWhenTakesReturnOutOfOrder(t *testing.T) {
	repo := &scriptedTakes{epochs: []uint64{6, 5}}
	s := workerconn.NewSessions(repo, domain.NewJudge("0.27.0", 1), "ec-1", quiet())
	ctx := context.Background()
	newer, _, err := s.Open(ctx, acme, helloOf(acme), "")
	require.NoError(t, err)
	older, _, err := s.Open(ctx, acme, helloOf(acme), "")
	require.NoError(t, err)

	require.NoError(t, s.Renew(ctx))
	require.NoError(t, s.Close(ctx, older))
	require.NoError(t, s.Renew(ctx))

	assert.Equal(t, [][]domain.Lease{{newer}, {newer}}, repo.renewals)
}
