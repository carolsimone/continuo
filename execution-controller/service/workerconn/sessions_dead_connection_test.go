//go:build integration && linux

package workerconn_test

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	ectest "github.com/carolsimone/continuo/execution-controller/test"
	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	pkgdb "github.com/carolsimone/continuo/pkg/db"
	"github.com/carolsimone/continuo/pkg/db/dbtest"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/require"
)

// The connection the last renewal used dies without a word. The next renewal
// fails before the one after it is due, that one succeeds on another
// connection, and the worker's lease holds throughout.
func TestRenew_TheLeaseOutlivesAConnectionThatDiesSilently(t *testing.T) {
	direct, cleanup := ectest.SetupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	proxy, cfg := dbtest.NewProxy(t, pkgconfig.LoadPostgres(&pkgconfig.Validator{}))
	db, err := pkgdb.Open(ctx, cfg, pkgconfig.PoolConfig{MaxOpenConns: 5, MaxIdleConns: 5})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	s := sessionsOn(db)
	_, refusal, err := s.Open(ctx, acme, helloOf(acme), "")
	require.NoError(t, err)
	require.Nil(t, refusal)
	require.NoError(t, s.Renew(ctx))
	proxy.CutConnections()

	renewal := make(chan error, 1)
	go func() { renewal <- s.Renew(ctx) }()

	select {
	case err := <-renewal:
		require.Error(t, err)
	case <-time.After(workerprotocol.HeartbeatInterval):
		t.Fatal("the renewal still waits on the dead connection when the next one is due")
	}
	requireLeaseHolds(t, direct)
	require.NoError(t, s.Renew(ctx))
	requireLeaseHolds(t, direct)
}

// requireLeaseHolds fails the test unless the database says that the one worker
// it knows is connected: held, by a lease that has not run out.
func requireLeaseHolds(t *testing.T, db *sqlx.DB) {
	t.Helper()
	workers, _, err := postgres.NewWorkerConnectionRepository(db).Statuses(context.Background())
	require.NoError(t, err)
	require.Len(t, workers, 1)
	require.True(t, workers[0].Connected)
}
