//go:build integration

package redis_test

import (
	"context"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	ecredis "github.com/carolsimone/continuo/execution-controller/adapters/redis"
	"github.com/carolsimone/continuo/execution-controller/service/handlers"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
)

// Two tenants may give their releases the same id. Each tenant's compile,
// table check, seed build and validation request of that release is stored
// under its own tenant: neither is taken for a redelivery of the other's,
// neither tenant's rows clash with the other's, and a seed build that names
// no releasing project takes the project its own tenant's compile compiled.
func TestLegRequestBindings_TwoTenantsMayShareAReleaseID(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	f := newLegFixture(t, db)
	newUoW := func() uow.UnitOfWork { return postgres.NewPostgresUnitOfWork(db, f.logger) }
	compile := ecredis.NewCompileRequestedBinding(newUoW, handlers.NewCompileRequestedHandler(f.logger), f.logger)
	tableCheck := ecredis.NewTableCheckRequestedBinding(newUoW, handlers.NewTableCheckRequestedHandler(f.logger), f.logger)
	seedBuild := ecredis.NewSeedBuildRequestedBinding(newUoW, handlers.NewSeedBuildRequestedHandler(f.logger, f.jobs), f.logger)
	validation := buildValidationBinding(db, f)
	const releaseID = "rel-shared-1"
	ctx := context.Background()

	for i, c := range []struct{ tenant, project string }{{"acme", "finance"}, {"globex", "sales"}} {
		id := func(n int) string { return []string{"700", "701"}[i] + "-" + strconv.Itoa(n) }
		require.NoError(t, compile(ctx, tenantXMessage(t, id(0), c.tenant, map[string]any{
			"release_id": releaseID, "project": c.project, "image_tag": "sha-compile", "bucket": "continuo",
		})), c.tenant)
		require.NoError(t, tableCheck(ctx, tenantXMessage(t, id(1), c.tenant, map[string]any{
			"release_id": releaseID, "project": c.project,
			"projects": []map[string]any{{"project_name": c.project, "tables": []map[string]any{
				{"unique_id": c.project + ".orders", "schema_name": c.project, "table_name": "orders"}}}},
		})), c.tenant)
		require.NoError(t, seedBuild(ctx, tenantXMessage(t, id(2), c.tenant, map[string]any{
			"release_id": releaseID, "mode": "seed_build",
			"seeds": []map[string]any{{
				"unique_id": "seed.shop.regions", "project_name": "shop", "node_type": "dbt-seed",
				"schema_name": "public", "table_name": "regions", "image_tag": "sha-seed",
			}},
			"seed_ids_in_order": []string{"seed.shop.regions"},
			"candidate_schema":  "_candidate_rel_shared_1",
		})), c.tenant)
		require.NoError(t, validation(ctx, tenantXMessage(t, id(3), c.tenant,
			validationRequestedBody(releaseID, "model.shop.orders", "model.shop.customers"))), c.tenant)
	}

	for _, c := range []struct{ tenant, project string }{{"acme", "finance"}, {"globex", "sales"}} {
		for mode, want := range map[string]int{"compile": 1, "table_check": 1, "seed_build": 1, "validation": 2, "schema_create": 2} {
			assert.Equal(t, want, countRows(t, db, `SELECT COUNT(*) FROM deployments
				WHERE tenant_id = $1 AND release_id = $2 AND mode = $3`, c.tenant, releaseID, mode), "%s's %s rows", c.tenant, mode)
		}
		assert.Equal(t, 1, countRows(t, db, `SELECT COUNT(*) FROM deployments
			WHERE tenant_id = $1 AND release_id = $2 AND mode = 'seed_build' AND job_params->>'release_project' = $3`,
			c.tenant, releaseID, c.project), "%s's seed build takes the project %s's own compile compiled", c.tenant, c.tenant)
	}
}
