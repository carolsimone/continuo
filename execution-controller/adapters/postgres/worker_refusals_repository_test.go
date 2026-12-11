//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Each refusal counts one for its worker and its rule, and the workers'
// statuses read the counts back: another worker's refusals stay its own.
func TestWorkerRefusals_CountEachRefusalForItsWorkerAndRule(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	conns := postgres.NewWorkerConnectionRepository(db)
	edge := workerconn.Identity{TenantID: "globex", WorkerID: "edge"}
	for _, id := range []workerconn.Identity{acmeWorker, edge} {
		_, _, err := conns.Take(ctx, workerconn.Taking{Identity: id, Instance: "ec-1"}, 0)
		require.NoError(t, err)
	}
	refusals := postgres.NewWorkerRefusalRepository(db)

	require.NoError(t, refusals.Count(ctx, acmeWorker, pkgmodel.WorkerRefusalImageNotAllowed))
	require.NoError(t, refusals.Count(ctx, acmeWorker, pkgmodel.WorkerRefusalImageNotAllowed))
	require.NoError(t, refusals.Count(ctx, acmeWorker, pkgmodel.WorkerRefusalDeadlineOverCap))
	require.NoError(t, refusals.Count(ctx, edge, pkgmodel.WorkerRefusalImageWithoutDigest))

	statuses, _, err := conns.Statuses(ctx)
	require.NoError(t, err)
	byWorker := map[workerconn.Identity]map[pkgmodel.WorkerRefusal]uint64{}
	for _, s := range statuses {
		byWorker[s.Identity] = s.Refusals
	}
	assert.Equal(t, map[pkgmodel.WorkerRefusal]uint64{pkgmodel.WorkerRefusalImageNotAllowed: 2,
		pkgmodel.WorkerRefusalDeadlineOverCap: 1}, byWorker[acmeWorker])
	assert.Equal(t, map[pkgmodel.WorkerRefusal]uint64{pkgmodel.WorkerRefusalImageWithoutDigest: 1}, byWorker[edge])
}
