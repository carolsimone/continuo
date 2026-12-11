//go:build integration

package metrics

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	ectest "github.com/carolsimone/continuo/execution-controller/test"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/stretchr/testify/require"
)

// Two execution-controller instances export the same value for a worker,
// whichever of them holds its connection: 1 while one does, and 0 on both
// once the connection closed or its lease ran out, so the offline alert can
// fire whichever instance Prometheus asks.
func TestWorkerCollector_AnOfflineWorkerShowsZeroOnEveryInstance(t *testing.T) {
	db, cleanup := ectest.SetupPostgres(t)
	t.Cleanup(cleanup)
	ctx := context.Background()
	repo := postgres.NewWorkerConnectionRepository(db)
	instances := []*pkgmetrics.Registry{pkgmetrics.New("execution-controller"), pkgmetrics.New("execution-controller")}
	for _, reg := range instances {
		NewWorkerCollector(reg, repo)
	}
	acme := domain.Identity{TenantID: "acme", WorkerID: "worker"}
	connected := `continuo_worker_connected{component="execution-controller",tenant="acme",worker="worker"} `
	everyInstanceShows := func(value string) {
		t.Helper()
		for i, reg := range instances {
			requireLines(t, scrape(reg), connected+value)
			require.False(t, t.Failed(), "instance %d", i)
		}
	}

	lease, _, err := repo.Take(ctx, domain.Taking{Identity: acme, Instance: "ec-1"}, time.Minute)
	require.NoError(t, err)
	everyInstanceShows("1")

	require.NoError(t, repo.Release(ctx, "ec-1", lease, domain.DisconnectMissedHeartbeats))
	everyInstanceShows("0")
	requireLines(t, scrape(instances[1]),
		`continuo_worker_disconnects_total{component="execution-controller",reason="missed_heartbeats",tenant="acme",worker="worker"} 1`)

	_, _, err = repo.Take(ctx, domain.Taking{Identity: acme, Instance: "ec-2"}, time.Minute)
	require.NoError(t, err)
	everyInstanceShows("1")
	requireLines(t, scrape(instances[0]),
		`continuo_worker_offline_seconds_count{component="execution-controller",tenant="acme",worker="worker"} 1`)

	// The instance that held the connection froze: nobody renews the lease
	// and nobody saw the connection close.
	_, err = db.Exec(`UPDATE worker_connections SET valid_until = now() - interval '1 second'`)
	require.NoError(t, err)
	everyInstanceShows("0")
}

// The collector reads each worker's refusals by rule from the database at
// each scrape, as the repository counted them: a rule with none is exported
// at 0.
func TestWorkerCollector_ExportsTheRefusalsTheDatabaseCounted(t *testing.T) {
	db, cleanup := ectest.SetupPostgres(t)
	t.Cleanup(cleanup)
	ctx := context.Background()
	acme := domain.Identity{TenantID: "acme", WorkerID: "worker"}
	conns := postgres.NewWorkerConnectionRepository(db)
	_, _, err := conns.Take(ctx, domain.Taking{Identity: acme, Instance: "ec-1"}, time.Minute)
	require.NoError(t, err)
	refusals := postgres.NewWorkerRefusalRepository(db)
	require.NoError(t, refusals.Count(ctx, acme, pkgmodel.WorkerRefusalImageWithoutDigest))
	require.NoError(t, refusals.Count(ctx, acme, pkgmodel.WorkerRefusalImageWithoutDigest))
	reg := pkgmetrics.New("execution-controller")
	NewWorkerCollector(reg, conns)

	requireLines(t, scrape(reg),
		`continuo_worker_refused_attempts_total{component="execution-controller",rule="image_without_digest",tenant="acme",worker="worker"} 2`,
		`continuo_worker_refused_attempts_total{component="execution-controller",rule="image_not_allowed",tenant="acme",worker="worker"} 0`,
	)
}
