//go:build integration

package deployer_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"slices"
	"testing"
	"time"

	ecpg "github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/adapters/publisher"
	ecredis "github.com/carolsimone/continuo/execution-controller/adapters/redis"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/deployer"
	"github.com/carolsimone/continuo/execution-controller/service/handlers"
	"github.com/carolsimone/continuo/execution-controller/service/outcomes"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/execution-controller/service/validation"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// runRecipes reads the recipe of the Run intent of each validation node of
// releaseID, by node.
func runRecipes(t *testing.T, db *sqlx.DB, releaseID string) map[string]recipe.Recipe {
	t.Helper()
	var rows []struct {
		NodeID string `db:"node_id"`
		Recipe []byte `db:"recipe"`
	}
	require.NoError(t, db.Select(&rows, `SELECT d.node_id, i.recipe FROM worker_intents i JOIN deployments d ON d.id = i.deployment_id
		WHERE d.release_id = $1 AND d.mode = 'validation' AND i.kind = 'run'`, releaseID))
	out := map[string]recipe.Recipe{}
	for _, row := range rows {
		r, err := recipe.Decode(row.Recipe)
		require.NoError(t, err)
		out[row.NodeID] = r
	}
	return out
}

// legLogger is a quiet logger shared by the bindings under test.
func legLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
}

// schemaAlreadyThere stands in for the schema Job: the validation-leg test
// drives the execution-controller command queue, not the worker or the dbt
// warehouse, so the candidate schema counts as created at once and the
// leg's gate opens in the request's own transaction.
type schemaAlreadyThere struct{}

func (schemaAlreadyThere) CreateSchema(ctx context.Context, u uow.UnitOfWork, check model.ReleaseCheckKey, _, _ string, gates model.Mode) error {
	return validation.OpenSchemaGate(ctx, u.DeploymentsRepo(), check, gates, time.Now())
}

func (schemaAlreadyThere) DropSchema(context.Context, uow.UnitOfWork, model.ReleaseCheckKey, string) error {
	return nil
}

// newValidationRequestedBinding builds the production validation.requested:v1
// binding over the live *sqlx.DB.
func newValidationRequestedBinding(db *sqlx.DB) func(context.Context, goredis.XMessage) error {
	logger := legLogger()
	uowFactory := func() uow.UnitOfWork { return ecpg.NewPostgresUnitOfWork(db, logger) }
	return ecredis.NewValidationRequestedBinding(
		uowFactory, handlers.NewValidationRequestedHandler(logger, schemaAlreadyThere{}), logger)
}

// recordNodeOutcome simulates the settle of an ended validation node: it
// opens a transaction on the live *sqlx.DB and calls outcomes.Recorder.Record
// as the worker's exit record of the node does (workerreports.Service) —
// recording the outcome and settling the leg (gating propagation, per-node
// projection, and the aggregate once every node is terminal) all in that one
// transaction.
func recordNodeOutcome(t *testing.T, db *sqlx.DB, releaseID, nodeID, outcome string) {
	t.Helper()
	logger := legLogger()
	u := ecpg.NewPostgresUnitOfWork(db, logger)
	ctx := context.Background()
	require.NoError(t, u.Begin(ctx))
	err := outcomes.NewRecorder(logger).Record(ctx, u, outcomes.NodeOutcome{
		Mode: model.ModeValidation, Check: model.ReleaseCheckKey{TenantID: legTenant, ReleaseID: releaseID}, NodeID: nodeID,
		Outcome: outcome, DBTLogURI: "s3://logs/" + releaseID + "/" + nodeID,
	})
	if err != nil {
		_ = u.Rollback()
		t.Fatalf("record node outcome: %v", err)
	}
	require.NoError(t, u.Commit())
}

// newLegDispatcher wires a Dispatcher exactly as production does — real
// Postgres deployment, aggregate and worker intent repos bound to its
// per-batch tx and execution-controller's own recipe builder — handing each
// leg's node to legTenant's worker.
func newLegDispatcher(t *testing.T, db *sqlx.DB) *deployer.Dispatcher {
	t.Helper()
	registerWorkerOf(t, db, legTenant)
	return legDispatcher(t, db)
}

// legNode is one entry in the canonical validation.requested:v1 nodes[].
type legNode struct {
	UniqueID    string `json:"unique_id"`
	ProjectName string `json:"project_name"`
	NodeType    string `json:"node_type"`
	SchemaName  string `json:"schema_name"`
	TableName   string `json:"table_name"`
	ImageTag    string `json:"image_tag"`
	// CandidateArtifactURI is where the node's compiled SQL is kept, set by
	// requestedXMessage as release-controller sets it for a changed node.
	CandidateArtifactURI string `json:"candidate_artifact_uri"`
}

// legTenant is the tenant the validation leg of these tests is requested for.
const legTenant = "acme"

// requestedXMessage assembles a validation.requested:v1 XMessage with the full
// canonical payload (image_tags, candidate_schema, dbt_flags) for the given
// nodes, beside an envelope naming legTenant — the exact wire shape
// release-controller emits.
func requestedXMessage(t *testing.T, msgID, releaseID, candidateSchema string, nodes []legNode) goredis.XMessage {
	t.Helper()
	order := make([]string, 0, len(nodes))
	imageTags := map[string]string{}
	for i := range nodes {
		if nodes[i].CandidateArtifactURI == "" {
			nodes[i].CandidateArtifactURI = "s3://continuo/tenants/" + legTenant + "/projects/" + nodes[i].ProjectName + "/" + releaseID + "/compiled/" + nodes[i].UniqueID + ".sql"
		}
	}
	for _, n := range nodes {
		order = append(order, n.UniqueID)
		imageTags[n.ProjectName] = n.ImageTag
	}
	body := map[string]any{
		"release_id":        releaseID,
		"project":           "shop",
		"mode":              "validation",
		"nodes":             nodes,
		"node_ids_in_order": order,
		"image_tags":        imageTags,
		"candidate_schema":  candidateSchema,
		"dbt_flags":         []string{"--empty"},
	}
	raw, err := json.Marshal(body)
	require.NoError(t, err)
	fields, err := pkgevents.ReleaseLegFields("event-"+msgID, legTenant, "release-controller", time.Now(), raw)
	require.NoError(t, err)
	return goredis.XMessage{ID: msgID, Values: fields}
}

// publishedLegResults renders every row on stream as execution-controller's
// relay publishes it and returns each entry's payload, requiring each to be
// published under legTenant.
func publishedLegResults(t *testing.T, db *sqlx.DB, stream string) [][]byte {
	t.Helper()
	var rows []struct {
		ID        uuid.UUID `db:"id"`
		EventType string    `db:"event_type"`
		Payload   []byte    `db:"payload"`
		CreatedAt time.Time `db:"created_at"`
	}
	require.NoError(t, db.Select(&rows, `SELECT id, event_type, payload, created_at FROM execution_outbox WHERE stream_name=$1 ORDER BY created_at`, stream))
	pub := publisher.NewOutboxPublisher(nil, legLogger())
	out := make([][]byte, 0, len(rows))
	for _, r := range rows {
		values, err := pub.Render(&outbox.Entry{ID: r.ID, EventType: r.EventType, Payload: r.Payload, StreamName: stream, CreatedAt: r.CreatedAt})
		require.NoError(t, err)
		fields, err := outbox.StringifyFields(values)
		require.NoError(t, err)
		env, payload, err := pkgevents.DecodeReleaseLeg(fields)
		require.NoError(t, err)
		require.Equal(t, legTenant, env.TenantID, "a %s row is published under the leg's tenant", r.EventType)
		out = append(out, payload)
	}
	return out
}

// countByStreamAndKind counts the rows on stream whose published payload's
// "kind" field matches kind. The unified validation.result:v1 stream carries
// two message kinds — "node" (one per settled node) and "complete" (the
// terminal decision, emitted last) — so callers that care about only one of
// them must filter by kind rather than count every row on the stream.
func countByStreamAndKind(t *testing.T, db *sqlx.DB, stream, kind string) int {
	t.Helper()
	n := 0
	for _, payload := range publishedLegResults(t, db, stream) {
		var v struct {
			Kind string `json:"kind"`
		}
		require.NoError(t, json.Unmarshal(payload, &v))
		if v.Kind == kind {
			n++
		}
	}
	return n
}

func countDeployments(t *testing.T, db *sqlx.DB, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRow(query, args...).Scan(&n))
	return n
}

// waitValidationRowsDue blocks until no pending validation row for releaseID has
// a next_attempt_at in the DB's future. next_attempt_at is stamped with the Go
// process clock and the claim compares against the DB's NOW(); on a VM-backed
// Docker host those clocks can differ by tens of milliseconds, so a row enqueued
// "now" can read as not-yet-due for a moment. Production dispatches on a 5s tick
// where this is moot; the test dispatches immediately, so wait for the DB to
// agree the rows are due before driving the dispatcher.
func waitValidationRowsDue(t *testing.T, db *sqlx.DB, releaseID string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		notYetDue := countDeployments(t, db,
			`SELECT COUNT(*) FROM deployments
			 WHERE release_id=$1 AND mode='validation' AND status='pending' AND next_attempt_at > NOW()`,
			releaseID)
		if notYetDue == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("validation rows for %s still not due after 5s (host/DB clock skew)", releaseID)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestValidationLeg_EndToEnd drives the whole dispatch side of the
// validation leg of a release check, with a fake recipe builder, against the
// execution-controller test database the POSTGRES_* settings name, on the schema
// Flyway built:
// validation.requested:v1 → per-node deployments → dispatch (each node handed to the worker)
// → simulated per-node terminal settles → aggregate gating → exactly-once
// validation.result:v1 (kind=complete). The per-node terminal settle is
// SIMULATED here by calling outcomes.Recorder.Record directly against a
// transaction on the live DB, as the worker's exit record of a node does once
// its Job ends; that settle is covered by
// service/workerreports/legs_integration_test.go. This test owns the dispatch
// side.
func TestValidationLeg_EndToEnd(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()

	ctx := context.Background()
	releaseID := "rel-validation-1"
	candidateSchema := "_candidate_" + releaseID
	nodes := []legNode{
		{UniqueID: "model.shop.orders", ProjectName: "shop", NodeType: "dbt-model", SchemaName: "public", TableName: "orders", ImageTag: "sha-orders"},
		{UniqueID: "model.shop.customers", ProjectName: "shop", NodeType: "dbt-model", SchemaName: "public", TableName: "customers", ImageTag: "sha-customers"},
		{UniqueID: "model.shop.line_items", ProjectName: "shop", NodeType: "dbt-model", SchemaName: "public", TableName: "line_items", ImageTag: "sha-line-items"},
	}

	// Step 2: validation.requested:v1 → one pending validation deployment per node.
	requested := newValidationRequestedBinding(db)
	require.NoError(t, requested(ctx, requestedXMessage(t, "100-0", releaseID, candidateSchema, nodes)))

	assert.Equal(t, 3, countDeployments(t, db,
		`SELECT COUNT(*) FROM deployments WHERE mode='validation' AND release_id=$1`, releaseID),
		"one validation deployment row per node")
	assert.Equal(t, 3, countDeployments(t, db,
		`SELECT COUNT(*) FROM deployments WHERE mode='validation' AND release_id=$1 AND tenant_id=$2`, releaseID, legTenant),
		"every validation deployment is stored under the tenant that requested the leg")
	for _, n := range nodes {
		assert.Equal(t, 1, countDeployments(t, db,
			`SELECT COUNT(*) FROM deployments WHERE mode='validation' AND release_id=$1 AND node_id=$2 AND status='pending'`,
			releaseID, n.UniqueID), "node %s enqueued pending", n.UniqueID)
	}

	// Step 3: dispatch the batch. Each row → a leg's recipe handed to the
	// tenant's worker; rows move to status=starting; NO terminal yet.
	// Wait for the rows to be due first: next_attempt_at is stamped with the Go
	// process clock while the claim compares against the DB's NOW(), and on a
	// VM-backed Docker host (colima) those can differ by tens of ms. Production
	// dispatches on a 5s tick so the skew is irrelevant there; the test dispatches
	// immediately, so wait until the DB agrees the rows are due.
	waitValidationRowsDue(t, db, releaseID)
	require.NoError(t, newLegDispatcher(t, db).ProcessBatch(ctx))

	recipes := runRecipes(t, db, releaseID)
	require.Len(t, recipes, 3, "three validation nodes handed to the worker")
	for _, n := range nodes {
		r, ok := recipes[n.UniqueID]
		require.True(t, ok, "recipe for node %s", n.UniqueID)
		assert.Equal(t, handlers.BuildValidationJobName(releaseID, n.UniqueID), r.Job.Name, "job_name derived deterministically")
		assert.Equal(t, releaseID, r.Job.Labels["release-id"])
		assert.Equal(t, n.TableName, r.Job.Labels["table_name"])
		assert.Equal(t, n.SchemaName, r.Job.Labels["schema_name"])
		assert.Equal(t, n.ProjectName, r.Job.Labels["project_name"])
		assert.Contains(t, r.Main().Env, recipe.EnvVar{Name: "DBT_TARGET_SCHEMA", Value: candidateSchema},
			"candidate schema threaded to the Job")
	}

	assert.Equal(t, 3, countDeployments(t, db,
		`SELECT COUNT(*) FROM deployments WHERE mode='validation' AND release_id=$1 AND status='starting'`, releaseID),
		"all rows now started")
	assert.Equal(t, 0, countByStreamAndKind(t, db, streams.ValidationResultV1, "complete"),
		"no aggregate yet — every node still awaits its terminal")

	// Step 4: simulate the exit records settling terminals for 2 of 3 nodes
	// (outcome=ok).
	recordNodeOutcome(t, db, releaseID, "model.shop.orders", "ok")
	recordNodeOutcome(t, db, releaseID, "model.shop.customers", "ok")

	assert.Equal(t, 2, countDeployments(t, db,
		`SELECT COUNT(*) FROM deployments WHERE mode='validation' AND release_id=$1 AND outcome='ok' AND outcome_at IS NOT NULL`, releaseID),
		"two nodes recorded their outcome")
	assert.Equal(t, 0, countByStreamAndKind(t, db, streams.ValidationResultV1, "complete"),
		"aggregate still gated — third node not yet terminal")

	// Step 5: the third node terminates ok → aggregate fires exactly once.
	recordNodeOutcome(t, db, releaseID, "model.shop.line_items", "ok")

	assert.Equal(t, 1, countByStreamAndKind(t, db, streams.ValidationResultV1, "complete"),
		"validation.result:v1 (kind=complete) emitted exactly once when the last node terminates")
	assertAggregate(t, db, releaseID, "ok", []string{
		"model.shop.orders", "model.shop.customers", "model.shop.line_items",
	})

	// Step 6: the third node's terminal is recorded again (an exit record
	// the worker delivers twice). Its outcome is already recorded, so
	// outcomes.Recorder's own idempotency check makes this a no-op — no second
	// aggregate.
	recordNodeOutcome(t, db, releaseID, "model.shop.line_items", "ok")
	assert.Equal(t, 1, countByStreamAndKind(t, db, streams.ValidationResultV1, "complete"),
		"a terminal recorded again must not emit a second aggregate")
}

// TestValidationLeg_FailurePath drives the same leg on a fresh release
// where one node terminates failed: the emitted validation.result:v1
// (kind=complete) must carry aggregate_status=failed.
func TestValidationLeg_FailurePath(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()

	ctx := context.Background()
	releaseID := "rel-validation-fail"
	candidateSchema := "_candidate_" + releaseID
	nodes := []legNode{
		{UniqueID: "model.shop.orders", ProjectName: "shop", NodeType: "dbt-model", SchemaName: "public", TableName: "orders", ImageTag: "sha-orders"},
		{UniqueID: "model.shop.customers", ProjectName: "shop", NodeType: "dbt-model", SchemaName: "public", TableName: "customers", ImageTag: "sha-customers"},
		{UniqueID: "model.shop.line_items", ProjectName: "shop", NodeType: "dbt-model", SchemaName: "public", TableName: "line_items", ImageTag: "sha-line-items"},
	}

	requested := newValidationRequestedBinding(db)
	require.NoError(t, requested(ctx, requestedXMessage(t, "500-0", releaseID, candidateSchema, nodes)))

	waitValidationRowsDue(t, db, releaseID)
	require.NoError(t, newLegDispatcher(t, db).ProcessBatch(ctx))
	require.Len(t, runRecipes(t, db, releaseID), 3)

	recordNodeOutcome(t, db, releaseID, "model.shop.orders", "ok")
	recordNodeOutcome(t, db, releaseID, "model.shop.customers", "failed")
	assert.Equal(t, 0, countByStreamAndKind(t, db, streams.ValidationResultV1, "complete"),
		"still gated until every node is terminal")

	recordNodeOutcome(t, db, releaseID, "model.shop.line_items", "ok")

	assert.Equal(t, 1, countByStreamAndKind(t, db, streams.ValidationResultV1, "complete"))
	assertAggregate(t, db, releaseID, "failed", []string{
		"model.shop.orders", "model.shop.customers", "model.shop.line_items",
	})
}

// assertAggregate reads the single validation.result:v1 (kind=complete) outbox
// row for a release and asserts its decision (release_id + aggregate_status)
// and that it tells the result of every expected node, by node id. Each node's
// result travels on a (kind=node) row of its own too, as the node settles; this
// checks one such row was emitted per expected node.
func assertAggregate(t *testing.T, db *sqlx.DB, releaseID, wantStatus string, wantNodeIDs []string) {
	t.Helper()
	var payload []byte
	for _, p := range publishedLegResults(t, db, streams.ValidationResultV1) {
		var v struct {
			Kind string `json:"kind"`
		}
		require.NoError(t, json.Unmarshal(p, &v))
		if v.Kind == "complete" {
			payload = p
			break
		}
	}
	require.NotNil(t, payload, "a validation.result:v1 (kind=complete) row")

	var got struct {
		ReleaseID       string `json:"release_id"`
		AggregateStatus string `json:"aggregate_status"`
		PerNode         []struct {
			NodeID string `json:"node_id"`
		} `json:"per_node"`
	}
	require.NoError(t, json.Unmarshal(payload, &got))
	assert.Equal(t, releaseID, got.ReleaseID)
	assert.Equal(t, wantStatus, got.AggregateStatus)
	var told []string
	for _, n := range got.PerNode {
		told = append(told, n.NodeID)
	}
	assert.Equal(t, slices.Sorted(slices.Values(wantNodeIDs)), told)

	assert.Equal(t, len(wantNodeIDs), countByStreamAndKind(t, db, streams.ValidationResultV1, "node"),
		"one per-node projection row emitted per settled node")
}
