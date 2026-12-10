//go:build integration

package postgres_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/run-controller/adapters/postgres"
	"github.com/carolsimone/continuo/run-controller/domain/repository/repositorytest"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
)

// plantedLiveModels is the repository the contract suite drives, bound to a
// transaction that is rolled back when the test ends, with a way to plant a
// live release through it.
type plantedLiveModels struct {
	*postgres.LiveScheduleModelRepository
	topology *postgres.TopologyRepository
}

func (p plantedLiveModels) PlantLiveRelease(t *testing.T, tenantID string, scheduleNames ...string) {
	t.Helper()
	ctx := context.Background()
	specs := make([]topology.NodeSpec, 0, len(scheduleNames))
	for i, name := range scheduleNames {
		specs = append(specs, graphSpec(fmt.Sprintf("model_%d", i), "dbt-model", name))
	}
	_, err := p.topology.SaveRelease(ctx, topoRelease(t, tenantID, "rel-1", 1, "sha-1", specs...))
	require.NoError(t, err)
	require.NoError(t, p.topology.SetLivePointer(ctx, tenantID, topology.Pointer{ReleaseID: "rel-1", PromotionSeq: 1}, time.Now()))
}

// The Postgres adapter holds the behaviour every LiveScheduleModels shares.
// Each test plants and reads in one transaction that is rolled back, so its
// rows are seen by no other session.
func TestLiveScheduleModelRepository_HoldsTheLiveScheduleModelsContract(t *testing.T) {
	db := newTestDB(t)
	repositorytest.RunLiveScheduleModelsContract(t, func(t *testing.T) repositorytest.LiveScheduleModelStore {
		tx, err := db.BeginTxx(context.Background(), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		return plantedLiveModels{
			LiveScheduleModelRepository: postgres.NewLiveScheduleModelRepository(db).WithTx(tx),
			topology:                    postgres.NewTopologyRepository(db, tx),
		}
	})
}
