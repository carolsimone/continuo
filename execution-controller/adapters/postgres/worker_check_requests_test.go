//go:build integration

package postgres_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	pkgoutbox "github.com/carolsimone/continuo/pkg/outbox"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/require"
)

// checkRequests is the Postgres repository over the migrated test database,
// with the workers' leases its contract sets through the lease repository.
type checkRequests struct {
	ports.WorkerCheckRequests
	db     *sqlx.DB
	leases interface {
		Take(ctx context.Context, t workerconn.Taking, validFor time.Duration) (workerconn.Lease, time.Time, error)
		Release(ctx context.Context, instance string, l workerconn.Lease, reason workerconn.DisconnectReason) error
	}
}

func (c checkRequests) Connect(t *testing.T, instance string, id workerconn.Identity) workerconn.Lease {
	t.Helper()
	l, _, err := c.leases.Take(context.Background(), workerconn.Taking{Identity: id, Instance: instance}, time.Minute)
	require.NoError(t, err)
	return l
}

func (c checkRequests) Disconnect(t *testing.T, instance string, l workerconn.Lease) {
	t.Helper()
	require.NoError(t, c.leases.Release(context.Background(), instance, l, workerconn.DisconnectWorkerClosed))
}

func (c checkRequests) Remove(t *testing.T, id workerconn.Identity) {
	t.Helper()
	_, err := c.db.Exec(`INSERT INTO worker_removals (tenant_id, worker_id) VALUES ($1, $2)`, id.TenantID, id.WorkerID)
	require.NoError(t, err)
}

func TestWorkerCheckRequests_KeepTheContract(t *testing.T) {
	portstest.RunWorkerCheckRequestsContract(t, func(t *testing.T) portstest.CheckRequests {
		db, cleanup := setupPostgres(t)
		t.Cleanup(cleanup)
		return checkRequests{WorkerCheckRequests: postgres.NewWorkerCheckRequests(db), db: db, leases: postgres.NewWorkerConnectionRepository(db)}
	})
}

// A request notifies the channel worker_check_requests when it commits, and
// taking it notifies nothing, so every instance wakes once per request.
func TestWorkerCheckRequests_ARequestNotifiesTheChannelAndTakingItDoesNot(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	waker, err := pkgoutbox.NewPostgresWaker(ctx, pkgconfig.LoadPostgres(&pkgconfig.Validator{}).DSN, postgres.WorkerCheckRequestsChannel,
		slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(func() { _ = waker.Close() })
	listener := waker.Wake()
	lease, _, err := postgres.NewWorkerConnectionRepository(db).Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-1"}, time.Minute)
	require.NoError(t, err)
	requests := postgres.NewWorkerCheckRequests(db)
	require.NoError(t, requests.Request(ctx, acmeWorker))
	select {
	case <-listener:
	case <-time.After(5 * time.Second):
		t.Fatal("a request notified nothing")
	}
	got, err := requests.TakeRequests(ctx, "ec-1", []workerconn.Lease{lease})
	require.NoError(t, err)
	require.Equal(t, []workerconn.Identity{acmeWorker}, got)
	select {
	case <-listener:
		t.Fatal("taking a request notified the channel")
	case <-time.After(300 * time.Millisecond):
	}
}
