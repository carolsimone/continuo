//go:build integration

package redis_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	ecredis "github.com/carolsimone/continuo/execution-controller/adapters/redis"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/handlers"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/messageprocessing"
	"github.com/carolsimone/continuo/pkg/streams"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// legTenant is the tenant the leg requests of these tests name.
const legTenant = "acme"

// payloadXMessage builds a leg request entry as release-controller's relay
// writes it: body as the "payload" field beside an envelope naming legTenant.
func payloadXMessage(t *testing.T, msgID string, body map[string]any) goredis.XMessage {
	t.Helper()
	return tenantXMessage(t, msgID, legTenant, body)
}

// tenantXMessage is payloadXMessage with an envelope that names tenant.
func tenantXMessage(t *testing.T, msgID, tenant string, body map[string]any) goredis.XMessage {
	t.Helper()
	raw, err := json.Marshal(body)
	require.NoError(t, err)
	fields, err := pkgevents.ReleaseLegFields("event-"+msgID, tenant, "release-controller", time.Now(), raw)
	require.NoError(t, err)
	return goredis.XMessage{ID: msgID, Values: fields}
}

func TestSeedBuildRequestedBinding_MarksDedupRowCompleted(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	f := newLegFixture(t, db)
	binding := ecredis.NewSeedBuildRequestedBinding(
		func() uow.UnitOfWork { return postgres.NewPostgresUnitOfWork(db, f.logger) },
		handlers.NewSeedBuildRequestedHandler(f.logger, f.jobs), f.logger)
	releaseID := "rel-seed-completed-1"
	require.NoError(t, binding(context.Background(), payloadXMessage(t, "400-0", map[string]any{
		"release_id": releaseID,
		"project":    "shop",
		"mode":       "seed_build",
		"seeds": []map[string]any{{
			"unique_id": "seed.shop.country_codes", "project_name": "shop", "node_type": "dbt-seed",
			"schema_name": "public", "table_name": "country_codes", "image_tag": "sha-seed",
		}},
		"seed_ids_in_order": []string{"seed.shop.country_codes"},
		"candidate_schema":  "_candidate_rel_seed_completed_1",
	})))
	assert.Equal(t, 1, countRows(t, db,
		`SELECT COUNT(*) FROM deployments WHERE mode = 'seed_build' AND release_id = $1 AND tenant_id = $2 AND status = 'gated'`, releaseID, legTenant),
		"the seed-build deployment is stored under the request's tenant, held until the candidate schema exists")
	tries := schemaTries(t, db, model.ModeSchemaCreate, releaseID)
	require.Len(t, tries, 1)
	assert.Equal(t, "seed_build", tries[0].Gates, "the schema Job opens the seed-build leg's gate")
	assert.Equal(t, "pending", tries[0].Status, "the try waits for the dispatcher's claim")
	assert.Equal(t, messageprocessing.StateCompleted, dedupState(t, db, streams.SeedBuildRequestedV1),
		"the dedup row is marked completed in the handler's transaction")
}

func TestCompileRequestedBinding_MarksDedupRowCompleted(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	binding := ecredis.NewCompileRequestedBinding(
		func() uow.UnitOfWork { return postgres.NewPostgresUnitOfWork(db, logger) },
		handlers.NewCompileRequestedHandler(logger), logger)
	releaseID := "rel-compile-completed-1"
	require.NoError(t, binding(context.Background(), payloadXMessage(t, "500-0", map[string]any{
		"release_id": releaseID, "project": "finance", "image_tag": "sha-compile", "bucket": "continuo",
	})))
	assert.Equal(t, 1, countRows(t, db,
		`SELECT COUNT(*) FROM deployments WHERE mode = 'compile' AND release_id = $1 AND tenant_id = $2`, releaseID, legTenant),
		"the compile deployment is stored under the request's tenant")
	assert.Equal(t, messageprocessing.StateCompleted, dedupState(t, db, streams.CompileRequestedV1),
		"the dedup row is marked completed in the handler's transaction")
}

// A seed-build request of a release-controller of the previous version names no
// releasing project: once the release's compile is stored, its rows and its
// schema Job take the project the compile compiled; with no compile, the
// request is refused for good and stores nothing.
func TestSeedBuildRequestedBinding_ARequestWithNoProjectTakesTheProjectItsCompileCompiled(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	f := newLegFixture(t, db)
	compile := ecredis.NewCompileRequestedBinding(
		func() uow.UnitOfWork { return postgres.NewPostgresUnitOfWork(db, f.logger) },
		handlers.NewCompileRequestedHandler(f.logger), f.logger)
	seed := ecredis.NewSeedBuildRequestedBinding(
		func() uow.UnitOfWork { return postgres.NewPostgresUnitOfWork(db, f.logger) },
		handlers.NewSeedBuildRequestedHandler(f.logger, f.jobs), f.logger)
	request := func(releaseID string) map[string]any {
		return map[string]any{
			"release_id": releaseID, "mode": "seed_build",
			"seeds": []map[string]any{{
				"unique_id": "seed.shop.regions", "project_name": "shop", "node_type": "dbt-seed",
				"schema_name": "public", "table_name": "regions", "image_tag": "sha-seed",
			}},
			"seed_ids_in_order": []string{"seed.shop.regions"},
			"candidate_schema":  "_candidate_" + strings.ReplaceAll(releaseID, "-", "_"),
		}
	}

	compiled := "rel-seed-no-project-1"
	require.NoError(t, compile(context.Background(), payloadXMessage(t, "600-0", map[string]any{
		"release_id": compiled, "project": "finance", "image_tag": "sha-compile", "bucket": "continuo",
	})))
	require.NoError(t, seed(context.Background(), payloadXMessage(t, "600-1", request(compiled))))
	assert.Equal(t, 1, countRows(t, db, `SELECT COUNT(*) FROM deployments
		WHERE mode = 'seed_build' AND release_id = $1 AND job_params->>'release_project' = 'finance'`, compiled))
	assert.Equal(t, 1, countRows(t, db, `SELECT COUNT(*) FROM deployments
		WHERE mode = $1 AND release_id = $2 AND job_params->>'project' = 'finance'`, string(model.ModeSchemaCreate), compiled),
		"the schema Job runs with the login of the project the release compiled")

	uncompiled := "rel-seed-no-project-2"
	err := seed(context.Background(), payloadXMessage(t, "600-2", request(uncompiled)))
	require.ErrorIs(t, err, pkgevents.ErrPermanent)
	assert.Zero(t, countRows(t, db, `SELECT COUNT(*) FROM deployments WHERE release_id = $1`, uncompiled))
}
