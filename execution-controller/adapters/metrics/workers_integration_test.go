//go:build integration

package metrics

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	ectest "github.com/carolsimone/continuo/execution-controller/test"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/stretchr/testify/require"
)

// The collector reads each worker's refusals by rule from the database at
// each scrape, as the repository counted them: a rule with none is exported
// at 0.
func TestWorkerCollector_ExportsTheRefusalsTheDatabaseCounted(t *testing.T) {
	db, cleanup := ectest.SetupPostgres(t)
	t.Cleanup(cleanup)
	ctx := context.Background()
	acme := workerconn.Identity{TenantID: "acme", WorkerID: "worker"}
	conns := postgres.NewWorkerConnectionRepository(db)
	_, _, err := conns.Take(ctx, workerconn.Taking{Identity: acme, Instance: "ec-1"}, time.Minute)
	require.NoError(t, err)
	refusals := postgres.NewWorkerRefusalRepository(db)
	require.NoError(t, refusals.Count(ctx, acme, pkgmodel.WorkerRefusalImageWithoutDigest))
	require.NoError(t, refusals.Count(ctx, acme, pkgmodel.WorkerRefusalImageWithoutDigest))
	reg := pkgmetrics.New("execution-controller")
	NewWorkerCollector(reg, conns)

	requireLines(t, scrape(reg),
		`continuo_worker_recipe_refusals_total{component="execution-controller",rule="image_without_digest",tenant="acme",worker="worker"} 2`,
		`continuo_worker_recipe_refusals_total{component="execution-controller",rule="image_not_allowed",tenant="acme",worker="worker"} 0`,
	)
}
