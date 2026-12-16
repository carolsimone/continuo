//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/validation"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/streams"
)

// Two tenants' release checks of one release id settle on their own: acme's
// last seed emits acme's seed-build result, with acme's seed alone, under
// acme, while globex's seeds still build; globex's last seed then emits
// globex's result, with globex's seeds alone, under globex.
func TestAggregateGate_TwoTenantsOfOneReleaseIDEachEmitTheirOwnResult(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	now := time.Now()
	release := "rel-" + uuid.NewString()[:8]
	repo := postgres.NewDeploymentsRepository(db, testLogger())
	for _, n := range []struct{ tenant, node string }{{"acme", "seed.a"}, {"globex", "seed.a"}, {"globex", "seed.b"}} {
		cmd := validValidationCmd(release, n.node)
		cmd.TenantID = n.tenant
		dep := model.NewSeedBuildDeployment(cmd, nil, now)
		require.NoError(t, repo.Add(ctx, dep))
		require.NoError(t, dep.Reserve())
		require.NoError(t, handToWorker(dep, now))
		require.NoError(t, repo.Save(ctx, dep))
	}
	settle := func(tenant, node string) {
		t.Helper()
		tx, err := db.Beginx()
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()
		check := model.ReleaseCheckKey{TenantID: tenant, ReleaseID: release}
		depRepo := postgres.NewDeploymentsRepository(tx, testLogger())
		dep, err := depRepo.GetByReleaseNode(ctx, check, node, model.ModeSeedBuild)
		require.NoError(t, err)
		require.Equal(t, tenant, dep.TenantID())
		require.NoError(t, dep.RecordOutcome("ok", "", "", "", now))
		require.NoError(t, depRepo.Save(ctx, dep))
		require.NoError(t, validation.EmitSeedBuildAggregateIfComplete(ctx, depRepo,
			outbox.NewPostgresRepository(tx, postgres.OutboxTable, testLogger()), postgres.NewValidationAggregateRepository(tx),
			check, now))
		require.NoError(t, tx.Commit())
	}

	settle("acme", "seed.a")
	assert.Equal(t, []completeResult{{Tenant: "acme", Nodes: []string{"seed.a"}}}, completeResults(t, db, release),
		"acme's leg is complete while globex's still builds")

	settle("globex", "seed.a")
	assert.Len(t, completeResults(t, db, release), 1, "globex's leg waits for its own last node")

	settle("globex", "seed.b")
	assert.Equal(t, []completeResult{
		{Tenant: "acme", Nodes: []string{"seed.a"}},
		{Tenant: "globex", Nodes: []string{"seed.a", "seed.b"}},
	}, completeResults(t, db, release))
}

// completeResult is one seed.build.completed:v1 row: the tenant it is
// published under and the seeds it reports.
type completeResult struct {
	Tenant string
	Nodes  []string
}

// completeResults reads the result rows of release's seed-build leg, in the
// order they were written.
func completeResults(t *testing.T, db interface {
	Select(dest any, query string, args ...any) error
}, release string) []completeResult {
	t.Helper()
	var rows []struct {
		Tenant  string `db:"tenant_id"`
		PerNode string `db:"per_node"`
	}
	require.NoError(t, db.Select(&rows, `SELECT payload->>'tenant_id' AS tenant_id, payload->'payload'->>'per_node' AS per_node
		FROM execution_outbox
		WHERE stream_name = $1 AND payload->'payload'->>'release_id' = $2
		ORDER BY created_at, id`, streams.SeedBuildCompletedV1, release))
	out := []completeResult{}
	for _, r := range rows {
		var perNode []struct {
			NodeID string `json:"node_id"`
		}
		require.NoError(t, json.Unmarshal([]byte(r.PerNode), &perNode))
		res := completeResult{Tenant: r.Tenant}
		for _, n := range perNode {
			res.Nodes = append(res.Nodes, n.NodeID)
		}
		out = append(out, res)
	}
	return out
}

// A release check holds one row per node and leg: a second row of acme's
// node in acme's validation leg is refused, while globex's row of the same
// release, node and leg is taken.
func TestDeployments_ALegHoldsOneRowPerTenantReleaseNodeAndLeg(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewDeploymentsRepository(db, testLogger())
	release := "rel-" + uuid.NewString()[:8]
	leg := func(tenant string) *model.Deployment {
		cmd := validValidationCmd(release, "model.a")
		cmd.TenantID = tenant
		return model.NewValidationDeployment(cmd, nil, time.Now(), false)
	}

	require.NoError(t, repo.Add(ctx, leg("acme")))
	require.NoError(t, repo.Add(ctx, leg("globex")), "globex's release check may use acme's release id")
	err := repo.Add(ctx, leg("acme"))
	var refused *pq.Error
	require.ErrorAs(t, err, &refused, "acme's leg already holds the node's row")
	assert.Equal(t, "uq_deployments_candidate_release_node_mode", refused.Constraint)
}
