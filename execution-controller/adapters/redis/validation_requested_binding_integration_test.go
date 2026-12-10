//go:build integration

package redis_test

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	ecredis "github.com/carolsimone/continuo/execution-controller/adapters/redis"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/handlers"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/execution-controller/service/workerjobs"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/messageprocessing"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/jmoiron/sqlx"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// legFixture is what a leg request's binding writes through: the real
// database, a recipe writer that names the try's Job and nothing more, and
// the workers the binding told every instance of once it committed.
type legFixture struct {
	db       *sqlx.DB
	notified *recordedNotifications
	jobs     *workerjobs.Service
	logger   *slog.Logger
}

// recordedNotifications keeps the workers a binding notified.
type recordedNotifications struct{ workers []workerconn.Identity }

func (r *recordedNotifications) Notify(_ context.Context, id workerconn.Identity) error {
	r.workers = append(r.workers, id)
	return nil
}

// namedRecipes writes a recipe of one container that names the try's Job.
type namedRecipes struct{}

func (namedRecipes) WorkerJobRecipe(_ model.Mode, job command.WorkerJob) (recipe.Recipe, error) {
	return recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: job.JobName, StartTimeoutSeconds: 60, DeadlineSeconds: 360},
		Containers: []recipe.Container{{Name: "schema-op", Image: "runtime@sha256:aa", Profile: recipe.ProfileNonroot}}}, nil
}

func newLegFixture(t *testing.T, db *sqlx.DB) *legFixture {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	return &legFixture{db: db, notified: &recordedNotifications{}, logger: logger,
		jobs: workerjobs.New(workerjobs.Deps{Recipes: namedRecipes{}, StartTimeout: 5 * time.Minute, Logger: logger})}
}

// registerWorker gives the leg's tenant its worker "worker".
func registerWorker(t *testing.T, db *sqlx.DB) {
	t.Helper()
	_, _, err := postgres.NewWorkerConnectionRepository(db).Take(context.Background(),
		workerconn.Taking{Identity: workerconn.Identity{TenantID: legTenant, WorkerID: "worker"}, Instance: "ec-1"}, 45*time.Second)
	require.NoError(t, err)
}

// buildValidationBinding constructs a ValidationRequestedBinding backed by db.
func buildValidationBinding(db *sqlx.DB, f *legFixture) func(ctx context.Context, msg goredis.XMessage) error {
	uowFactory := func() uow.UnitOfWork {
		return postgres.NewPostgresUnitOfWork(db, f.logger)
	}
	handler := handlers.NewValidationRequestedHandler(f.logger, f.jobs, f.notified)
	return ecredis.NewValidationRequestedBinding(uowFactory, handler, f.logger)
}

// schemaTries lists the tries of the schema Job of mode for the candidate
// schema of releaseID, oldest first: each one's status, try number and the
// worker it was handed to.
type schemaTry struct {
	ID     string  `db:"id"`
	Status string  `db:"status"`
	Try    int     `db:"try"`
	Gates  string  `db:"gates"`
	Worker *string `db:"worker_id"`
	Error  *string `db:"error_message"`
}

func schemaTries(t *testing.T, db *sqlx.DB, mode model.Mode, releaseID string) []schemaTry {
	t.Helper()
	var out []schemaTry
	require.NoError(t, db.Select(&out, `SELECT id, status, (job_params->>'try')::int AS try,
		COALESCE(job_params->>'gates', '') AS gates, worker_id, error_message
		FROM deployments WHERE mode = $1 AND release_id = $2 ORDER BY (job_params->>'try')::int`, string(mode), releaseID))
	return out
}

// runIntents counts the Run intents written for the deployment id.
func runIntents(t *testing.T, db *sqlx.DB, id string) int {
	t.Helper()
	return countRows(t, db, `SELECT COUNT(*) FROM worker_intents WHERE kind = 'run' AND deployment_id = $1`, id)
}

// validationNode is the per-node shape release-controller emits inside the
// validation.requested:v1 "payload" JSON body.
type validationNode struct {
	UniqueID    string `json:"unique_id"`
	ProjectName string `json:"project_name"`
	NodeType    string `json:"node_type"`
	SchemaName  string `json:"schema_name"`
	TableName   string `json:"table_name"`
	ImageTag    string `json:"image_tag"`
}

// validationRequestedXMessage builds a goredis.XMessage fixture for
// validation.requested:v1 carrying the given nodes for a release. The wire
// format is the flat JSON body in the "payload" field beside an envelope
// naming legTenant, matching the outbox publisher and ParseValidationRequested.
func validationRequestedXMessage(t *testing.T, msgID, releaseID string, nodeIDs ...string) goredis.XMessage {
	t.Helper()
	nodes := make([]validationNode, 0, len(nodeIDs))
	for _, id := range nodeIDs {
		nodes = append(nodes, validationNode{
			UniqueID:    id,
			ProjectName: "shop",
			NodeType:    "dbt-model",
			SchemaName:  "public",
			TableName:   id,
			ImageTag:    "sha-abc",
		})
	}
	body := map[string]interface{}{
		"release_id":        releaseID,
		"mode":              "validation",
		"nodes":             nodes,
		"node_ids_in_order": nodeIDs,
		"candidate_schema":  "_candidate_" + releaseID,
	}
	return payloadXMessage(t, msgID, body)
}

func TestValidationRequestedBinding_HappyPath_EnqueuesAllNodes(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	registerWorker(t, db)
	f := newLegFixture(t, db)

	binding := buildValidationBinding(db, f)
	releaseID := "rel-happy-1"
	msg := validationRequestedXMessage(t, "100-0", releaseID,
		"model.shop.orders", "model.shop.customers", "model.shop.line_items")

	require.NoError(t, binding(context.Background(), msg))

	assert.Equal(t, 3, countRows(t, db,
		`SELECT COUNT(*) FROM deployments WHERE mode = 'validation' AND release_id = $1 AND status = 'gated'`, releaseID),
		"one validation deployment row per node, each held until the candidate schema exists")
	tries := schemaTries(t, db, model.ModeSchemaCreate, releaseID)
	require.Len(t, tries, 1, "the transaction writes the first try of the schema Job that creates the candidate schema")
	assert.Equal(t, schemaTry{ID: tries[0].ID, Status: "starting", Try: 1, Gates: "validation", Worker: strPtr("worker")}, tries[0],
		"the try is handed to the tenant's worker in the same transaction")
	assert.Equal(t, 1, runIntents(t, db, tries[0].ID), "its Run intent waits to be sent")
	assert.Equal(t, []workerconn.Identity{{TenantID: legTenant, WorkerID: "worker"}}, f.notified.workers,
		"every instance is told of the worker's new intent once the transaction commits")
	assert.Equal(t, 3, countRows(t, db,
		`SELECT COUNT(*) FROM deployments WHERE mode = 'validation' AND release_id = $1 AND tenant_id = $2`, releaseID, legTenant),
		"every validation deployment is stored under the request's tenant")
	assert.Equal(t, 1, countRows(t, db,
		`SELECT COUNT(*) FROM deployments WHERE mode = 'validation' AND release_id = $1 AND node_id = $2`,
		releaseID, "model.shop.orders"))
	assert.Equal(t, 1, countRows(t, db,
		`SELECT COUNT(*) FROM message_processing WHERE stream_name = $1`, streams.ValidationRequestedV1))
	assert.Equal(t, messageprocessing.StateCompleted, dedupState(t, db, streams.ValidationRequestedV1),
		"the dedup row is marked completed in the handler's transaction")
}

func TestValidationRequestedBinding_RedeliveredMessageIsDedupedAndAcked(t *testing.T) {
	// One validation.requested:v1 message carries every node for a release, so
	// dedup is per-release on a deterministic release-derived outbox_entry_id.
	// A redelivery with a fresh Redis message_id collides on that key: the
	// handler is skipped, no extra rows are written, and the binding returns
	// nil so the consumer ACKs.
	db, cleanup := setupPostgres(t)
	defer cleanup()

	registerWorker(t, db)
	binding := buildValidationBinding(db, newLegFixture(t, db))
	releaseID := "rel-redeliver-1"
	nodeIDs := []string{"model.shop.orders", "model.shop.customers"}

	msg1 := validationRequestedXMessage(t, "200-0", releaseID, nodeIDs...)
	require.NoError(t, binding(context.Background(), msg1))

	// Redelivery with a DIFFERENT msg.ID — same release. Per-release dedup must
	// catch it; ACK (nil) and no duplicate rows.
	msg2 := validationRequestedXMessage(t, "201-0", releaseID, nodeIDs...)
	require.NoError(t, binding(context.Background(), msg2))

	assert.Len(t, schemaTries(t, db, model.ModeSchemaCreate, releaseID), 1,
		"a redelivered (deduped) message writes no second schema Job")

	assert.Equal(t, 2, countRows(t, db,
		`SELECT COUNT(*) FROM deployments WHERE mode = 'validation' AND release_id = $1`, releaseID),
		"redelivered message must not re-enqueue the release's nodes")
	assert.Equal(t, 1, countRows(t, db,
		`SELECT COUNT(*) FROM message_processing WHERE stream_name = $1`, streams.ValidationRequestedV1),
		"per-release dedup also prevents a second message_processing row")
}

func TestValidationRequestedBinding_ParseFailureReturnsPermanent(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()

	binding := buildValidationBinding(db, newLegFixture(t, db))
	// Missing the "payload" field entirely → permanent parse failure.
	msg := goredis.XMessage{ID: "300-0", Values: map[string]interface{}{
		"not_payload": "garbage",
	}}

	err := binding(context.Background(), msg)
	require.Error(t, err)
	assert.True(t, errors.Is(err, pkgevents.ErrPermanent),
		"parse failure must wrap events.ErrPermanent so the consumer ACKs and drops")

	assert.Equal(t, 0, countRows(t, db,
		`SELECT COUNT(*) FROM deployments`),
		"no rows written on parse failure")
	assert.Equal(t, 0, countRows(t, db,
		`SELECT COUNT(*) FROM message_processing`),
		"no dedup row written on parse failure")
}

// A tenant with no worker cannot run the schema Job: the try fails at once,
// and the next one waits its turn, while the leg's rows stay held.
func TestValidationRequestedBinding_ATenantWithNoWorkerTriesTheSchemaJobAgainLater(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	f := newLegFixture(t, db)
	binding := buildValidationBinding(db, f)
	releaseID := "rel-no-worker-1"

	require.NoError(t, binding(context.Background(), validationRequestedXMessage(t, "400-0", releaseID, "model.shop.orders")))

	tries := schemaTries(t, db, model.ModeSchemaCreate, releaseID)
	require.Len(t, tries, 2)
	assert.Equal(t, "failed", tries[0].Status)
	require.NotNil(t, tries[0].Error)
	assert.Equal(t, "no worker of tenant "+legTenant+" is registered", *tries[0].Error)
	assert.Equal(t, "pending", tries[1].Status, "the second try waits for its turn")
	assert.Nil(t, tries[1].Worker)
	assert.Equal(t, 1, countRows(t, db,
		`SELECT COUNT(*) FROM deployments WHERE mode = 'validation' AND release_id = $1 AND status = 'gated'`, releaseID))
	assert.Empty(t, f.notified.workers)
}

func strPtr(s string) *string { return &s }
