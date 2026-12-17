package test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkgevents "github.com/carolsimone/continuo/pkg/events"
	pkgoutbox "github.com/carolsimone/continuo/pkg/outbox"
	pkgredis "github.com/carolsimone/continuo/pkg/redis"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/carolsimone/continuo/run-controller/adapters/postgres"
	rcredis "github.com/carolsimone/continuo/run-controller/adapters/redis"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/seeds"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	svchandlers "github.com/carolsimone/continuo/run-controller/service/handlers"
	svcports "github.com/carolsimone/continuo/run-controller/service/ports"
	"github.com/carolsimone/continuo/run-controller/service/runstart"
	"github.com/carolsimone/continuo/run-controller/service/seedreconcile"
	"github.com/carolsimone/continuo/run-controller/service/uow"
)

// firstPromoteSeedRunID is the id of the first promote-seed run of a release
// of the harness's tenant.
func (h *reconcileHarness) firstPromoteSeedRunID(releaseID string) uuid.UUID {
	return seeds.RunID(h.tenant, releaseID, 1)
}

// reconcileHarness runs the seed reconcile, alone and inside run-controller's
// release.promoted:v1 binding, with releases of one tenant of its own. A pass
// of the reconciler covers every tenant with a live release.
type reconcileHarness struct {
	db         *sqlx.DB
	tenant     string
	factory    func() uow.UnitOfWork
	reconciler *seedreconcile.Reconciler
	artifacts  *memoryArtifacts
	binding    pkgredis.MessageHandler
}

func newReconcileHarness(db *sqlx.DB) *reconcileHarness {
	logger := slog.New(slog.NewTextHandler(nopWriter{}, nil))
	factory := func() uow.UnitOfWork {
		return postgres.NewPostgresUnitOfWork(db, svcports.SystemClock{}, logger, nil)
	}
	tenant := "t-" + uuid.NewString()
	planner := runstart.Planner{Tasks: run.TaskDefaults{MaxRetries: 2, Timeout: 24 * time.Hour}, Family: warehouse.SchemaBound, Engine: "postgres"}
	reconciler := seedreconcile.New(factory, false, planner, logger)
	artifacts := &memoryArtifacts{byRef: map[string]svcports.TopologyArtifact{}}
	handler := svchandlers.NewReleasePromotedHandler(artifacts, reconciler, logger)
	return &reconcileHarness{
		db: db, tenant: tenant, factory: factory, reconciler: reconciler, artifacts: artifacts,
		binding: rcredis.NewReleasePromotedBinding(factory, handler, logger),
	}
}

// liveRelease stores releaseID for the harness's tenant under seq and makes it
// live, in one committed transaction, without running the seed reconcile.
func (h *reconcileHarness) liveRelease(t *testing.T, releaseID string, seq int64, specs ...topology.NodeSpec) {
	t.Helper()
	ctx := context.Background()
	rel, err := topology.NewRelease(h.tenant, releaseID, seq,
		"s3://continuo/tenants/"+h.tenant+"/topologies/"+releaseID+"/topology.json.gz", "sha-"+releaseID, specs)
	require.NoError(t, err)
	u := h.factory()
	require.NoError(t, u.Begin(ctx))
	defer u.Rollback() //nolint:errcheck
	_, err = u.Topology().SaveRelease(ctx, rel)
	require.NoError(t, err)
	require.NoError(t, u.Topology().SetLivePointer(ctx, h.tenant, topology.Pointer{ReleaseID: releaseID, PromotionSeq: seq}, time.Now()))
	require.NoError(t, u.Commit())
}

// loaded records schema.table as last loaded at hash.
func (h *reconcileHarness) loaded(t *testing.T, schema, table, hash string) {
	t.Helper()
	require.NoError(t, postgres.NewMaterializationRepository(h.db, nil).RecordBuilt(context.Background(), h.tenant, seeds.Built{
		Key: topology.KeyOf(schema, table), ContentHash: hash, ImageTag: "service-1:v0", ReleaseID: "rel-before",
		At: time.Now(), Source: seeds.SourceAdopted,
	}))
}

// promote delivers one release.promoted:v1 entry for the harness's tenant to
// run-controller's binding, with the artifact it names held in memory.
func (h *reconcileHarness) promote(t *testing.T, releaseID string, seq int64, bootstrap bool, changed []string, nodes ...topology.NodeSpec) {
	t.Helper()
	uri := "s3://continuo/tenants/" + h.tenant + "/topologies/" + releaseID + "/topology.json.gz"
	sha := "sha-" + releaseID
	h.artifacts.byRef[uri+"|"+sha] = svcports.TopologyArtifact{TenantID: h.tenant, ReleaseID: releaseID, Nodes: nodes}
	now := time.Now().UTC()
	fields, err := pkgevents.ReleasePromotedFields(h.tenant, "release-controller", now, pkgevents.ReleasePromoted{
		ReleaseID: releaseID, PromotedAt: now, PromotionSeq: seq, TopologyURI: uri, TopologySHA256: sha,
		ChangedNodeIDs: changed, Bootstrap: bootstrap,
	})
	require.NoError(t, err)
	msgID := fmt.Sprintf("%d-0", time.Now().UnixNano())
	require.NoError(t, h.binding(context.Background(), goredis.XMessage{ID: msgID, Values: fields}))
}

// promoteSeedRuns lists the promote-seed runs that name releaseID.
func (h *reconcileHarness) promoteSeedRuns(t *testing.T, releaseID string) []uuid.UUID {
	t.Helper()
	var ids []uuid.UUID
	require.NoError(t, h.db.Select(&ids,
		`SELECT run_id FROM runs WHERE kind = 'promote_seed' AND release_id = $1 ORDER BY created_at`, releaseID))
	return ids
}

// materializationRow is one node_materializations row.
type materializationRow struct {
	ContentHash        string        `db:"content_hash"`
	ReleaseID          string        `db:"release_id"`
	Source             *string       `db:"source"`
	AttemptContentHash string        `db:"attempt_content_hash"`
	AttemptRunID       uuid.NullUUID `db:"attempt_run_id"`
}

func (h *reconcileHarness) materialization(t *testing.T, key string) materializationRow {
	t.Helper()
	var row materializationRow
	require.NoError(t, h.db.Get(&row, `
		SELECT content_hash, release_id, source, attempt_content_hash, attempt_run_id
		FROM node_materializations WHERE tenant_id = $1 AND node_key = $2`, h.tenant, key))
	return row
}

// TestSeedReconcile drives the seed reconcile against a real Postgres: the run
// and build request a changed seed gets, the passes that must create nothing,
// two passes racing, and the first promotion's adoption through the
// release.promoted:v1 binding. Each subtest uses its own tenant and releases.
func TestSeedReconcile(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test")
	}
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()

	t.Run("a changed seed gets one run, a build request and a dispatch, then waits", func(t *testing.T) {
		h := newReconcileHarness(db)
		releaseID := "rel-" + uuid.NewString()[:8]
		h.liveRelease(t, releaseID, 7, promotedNode("raw", "orders", "dbt-seed"), promotedNode("stg", "orders", "dbt-model", "raw.orders"))
		h.loaded(t, "raw", "orders", "sha256:previous")

		require.NoError(t, h.reconciler.RunOnce(ctx))

		runID := h.firstPromoteSeedRunID(releaseID)
		require.Equal(t, []uuid.UUID{runID}, h.promoteSeedRuns(t, releaseID), "the release's first run keeps its id")
		var runRow struct {
			Name   string `db:"schedule_name"`
			Status string `db:"status"`
		}
		require.NoError(t, db.Get(&runRow, `SELECT schedule_name, status FROM runs WHERE run_id = $1`, runID))
		assert.Equal(t, "promote-seed-"+strings.ReplaceAll(runID.String(), "-", "")[:8], runRow.Name)
		assert.Equal(t, "running", runRow.Status)

		orders := h.materialization(t, "raw.orders")
		assert.Equal(t, "sha256:previous", orders.ContentHash, "a request leaves the loaded version alone")
		assert.Equal(t, "sha256:orders", orders.AttemptContentHash)
		assert.Equal(t, uuid.NullUUID{UUID: runID, Valid: true}, orders.AttemptRunID)

		var outbox struct {
			StreamName string `db:"stream_name"`
			Payload    []byte `db:"payload"`
		}
		require.NoError(t, db.Get(&outbox, `SELECT stream_name, payload FROM run_controller_outbox WHERE aggregate_id = $1`, runID))
		assert.Equal(t, streams.TaskDispatchV1, outbox.StreamName, "the run dispatches the seed as it is created")
		tenantID, wire, err := pkgoutbox.UnwrapTenant(outbox.Payload)
		require.NoError(t, err)
		assert.Equal(t, h.tenant, tenantID, "the dispatch is stored under the run's tenant")
		var payload map[string]any
		require.NoError(t, json.Unmarshal(wire, &payload))
		assert.Equal(t, runID.String(), payload["run_id"])
		assert.Equal(t, run.TaskIDFor(h.tenant, runID, "raw.orders").String(), payload["task_id"])
		assert.Equal(t, "orders", payload["table_name"])
		assert.Equal(t, "dbt-seed", payload["node_type"])
		assert.Equal(t, "service-1:v1", payload["image_tag"])

		require.NoError(t, h.reconciler.RunOnce(ctx))
		assert.Len(t, h.promoteSeedRuns(t, releaseID), 1, "a second pass while the run is running creates nothing")
		assert.Equal(t, 1, h.seedDispatches(t, releaseID))

		_, err = db.Exec(`UPDATE runs SET status = 'failed', completed_at = $2 WHERE run_id = $1`, runID, time.Now())
		require.NoError(t, err)
		require.NoError(t, h.reconciler.RunOnce(ctx))
		assert.Len(t, h.promoteSeedRuns(t, releaseID), 1, "a failed load of the live content is not retried")
	})

	t.Run("two passes racing create one run", func(t *testing.T) {
		h := newReconcileHarness(db)
		releaseID := "rel-" + uuid.NewString()[:8]
		h.liveRelease(t, releaseID, 3, promotedNode("raw", "orders", "dbt-seed"), promotedNode("raw", "users", "dbt-seed"))

		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i := range errs {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				errs[i] = h.reconciler.RunOnce(ctx)
			}(i)
		}
		wg.Wait()

		require.NoError(t, errs[0])
		require.NoError(t, errs[1])
		assert.Equal(t, []uuid.UUID{h.firstPromoteSeedRunID(releaseID)}, h.promoteSeedRuns(t, releaseID))
		assert.Equal(t, 2, h.seedDispatches(t, releaseID), "the one run dispatches each seed once")
	})

	t.Run("a first promotion adopts the seeds it did not change and builds the one it did", func(t *testing.T) {
		h := newReconcileHarness(db)
		releaseID := "rel-" + uuid.NewString()[:8]

		h.promote(t, releaseID, 2, false, []string{"raw.orders"},
			promotedNode("raw", "orders", "dbt-seed"), promotedNode("raw", "users", "dbt-seed"))

		users := h.materialization(t, "raw.users")
		assert.Equal(t, "sha256:users", users.ContentHash)
		require.NotNil(t, users.Source)
		assert.Equal(t, "adopted", *users.Source)
		assert.Equal(t, releaseID, users.ReleaseID)
		orders := h.materialization(t, "raw.orders")
		assert.Empty(t, orders.ContentHash)
		assert.Equal(t, "sha256:orders", orders.AttemptContentHash)
		assert.Equal(t, []uuid.UUID{h.firstPromoteSeedRunID(releaseID)}, h.promoteSeedRuns(t, releaseID))
	})

	t.Run("a first promotion whose release already has its first run adopts every seed", func(t *testing.T) {
		h := newReconcileHarness(db)
		releaseID := "rel-" + uuid.NewString()[:8]
		existing := h.firstPromoteSeedRunID(releaseID)
		_, err := db.Exec(`
			INSERT INTO runs (tenant_id, run_id, schedule_name, status, created_at, kind)
			VALUES ($3, $1, $2, 'succeeded', $4::timestamptz, 'promote_seed')`,
			existing, "promote-seed-"+strings.ReplaceAll(existing.String(), "-", "")[:8], h.tenant, time.Now())
		require.NoError(t, err)

		h.promote(t, releaseID, 2, false, []string{"raw.orders"},
			promotedNode("raw", "orders", "dbt-seed"), promotedNode("raw", "users", "dbt-seed"))

		assert.Equal(t, "sha256:orders", h.materialization(t, "raw.orders").ContentHash)
		assert.Equal(t, "sha256:users", h.materialization(t, "raw.users").ContentHash)
		assert.Empty(t, h.promoteSeedRuns(t, releaseID), "nothing is loaded again")
	})

	t.Run("a seed that leaves the release and returns while its build runs is not built a second time", func(t *testing.T) {
		h := newReconcileHarness(db)
		rel1, rel2, rel3 := "rel-1-"+uuid.NewString()[:8], "rel-2-"+uuid.NewString()[:8], "rel-3-"+uuid.NewString()[:8]
		run1 := h.firstPromoteSeedRunID(rel1)

		h.promote(t, rel1, 1, false, []string{"raw.orders"}, seedAt("orders", "sha256:orders-1"), seedAt("users", "sha256:users-1"))
		require.Equal(t, []uuid.UUID{run1}, h.promoteSeedRuns(t, rel1), "the first release builds orders")

		// The next release drops orders while its build runs, and the one after
		// brings it back at other content.
		h.promote(t, rel2, 2, false, nil, seedAt("users", "sha256:users-1"))
		h.promote(t, rel3, 3, false, []string{"raw.orders"}, seedAt("orders", "sha256:orders-3"), seedAt("users", "sha256:users-1"))

		assert.Empty(t, h.promoteSeedRuns(t, rel2))
		assert.Empty(t, h.promoteSeedRuns(t, rel3), "the build of orders is still running, so no second load starts beside it")
		orders := h.materialization(t, "raw.orders")
		assert.Equal(t, "sha256:orders-1", orders.AttemptContentHash, "the running build is still on record")
		assert.Equal(t, uuid.NullUUID{UUID: run1, Valid: true}, orders.AttemptRunID)

		// Once that build ends, the next pass loads the live content.
		_, err := db.Exec(`UPDATE runs SET status = 'succeeded', completed_at = $2 WHERE run_id = $1`, run1, time.Now())
		require.NoError(t, err)
		releaseLeasesOf(t, db, run1)
		require.NoError(t, h.reconciler.RunOnce(ctx))
		require.Len(t, h.promoteSeedRuns(t, rel3), 1, "orders is loaded at its live content once the earlier build is over")
		assert.Equal(t, []string{"orders"}, h.promotedSeedNodes(t, h.promoteSeedRuns(t, rel3)[0]))
		assert.Equal(t, "sha256:orders-3", h.materialization(t, "raw.orders").AttemptContentHash)
	})

	t.Run("one pass builds each tenant's live seeds under that tenant", func(t *testing.T) {
		ours, theirs := newReconcileHarness(db), newReconcileHarness(db)
		ourRelease, theirRelease := "rel-"+uuid.NewString()[:8], "rel-"+uuid.NewString()[:8]
		ours.liveRelease(t, ourRelease, 5, promotedNode("raw", "orders", "dbt-seed"))
		theirs.liveRelease(t, theirRelease, 2, promotedNode("raw", "orders", "dbt-seed"))
		ours.loaded(t, "raw", "orders", "sha256:previous")
		theirs.loaded(t, "raw", "orders", "sha256:previous")

		require.NoError(t, ours.reconciler.RunOnce(ctx))

		for _, h := range []struct {
			h       *reconcileHarness
			release string
		}{{ours, ourRelease}, {theirs, theirRelease}} {
			runID := h.h.firstPromoteSeedRunID(h.release)
			require.Equal(t, []uuid.UUID{runID}, h.h.promoteSeedRuns(t, h.release), "each tenant's live release gets its own run")
			assert.Equal(t, 1, countOf(t, db, `SELECT count(*) FROM runs WHERE tenant_id = $1 AND run_id = $2`, h.h.tenant, runID),
				"the run is its release's tenant's")
			orders := h.h.materialization(t, "raw.orders")
			assert.Equal(t, "sha256:orders", orders.AttemptContentHash, "the build request is the tenant's own")
			assert.Equal(t, uuid.NullUUID{UUID: runID, Valid: true}, orders.AttemptRunID)
			assert.Equal(t, 1, countOf(t, db, `SELECT count(*) FROM tasks WHERE tenant_id = $1 AND run_id = $2`, h.h.tenant, runID),
				"the run's task is its tenant's")
		}
	})

	t.Run("a bootstrap release adopts nothing and builds every seed with a content hash", func(t *testing.T) {
		h := newReconcileHarness(db)
		releaseID := "rel-" + uuid.NewString()[:8]
		blank := promotedNode("raw", "blank", "dbt-seed")
		blank.ContentHash = ""

		h.promote(t, releaseID, 1, true, nil,
			promotedNode("raw", "orders", "dbt-seed"), promotedNode("raw", "users", "dbt-seed"), blank)

		runs := h.promoteSeedRuns(t, releaseID)
		require.Len(t, runs, 1)
		assert.Equal(t, 2, countOf(t, db, `
			SELECT count(*) FROM node_materializations
			WHERE tenant_id = $1 AND attempt_run_id = $2 AND content_hash = ''`, h.tenant, runs[0]))
		assert.Zero(t, countOf(t, db, `SELECT count(*) FROM node_materializations WHERE tenant_id = $1 AND node_key = 'raw.blank'`, h.tenant))
	})
}

// seedAt is the dbt seed raw.<table> carrying content hash hash.
func seedAt(table, hash string) topology.NodeSpec {
	n := promotedNode("raw", table, "dbt-seed")
	n.ContentHash = hash
	return n
}

// seedDispatches counts the task.dispatch:v1 rows of the runs that name
// releaseID.
func (h *reconcileHarness) seedDispatches(t *testing.T, releaseID string) int {
	t.Helper()
	return countOf(t, h.db, `
		SELECT count(*) FROM run_controller_outbox o JOIN runs s ON s.run_id = o.aggregate_id
		WHERE o.stream_name = $1 AND s.release_id = $2`, streams.TaskDispatchV1, releaseID)
}

// promotedSeedNodes lists the tables a promote-seed run dispatched to load, one
// task.dispatch:v1 row each, in table order.
func (h *reconcileHarness) promotedSeedNodes(t *testing.T, runID uuid.UUID) []string {
	t.Helper()
	var tables []string
	require.NoError(t, h.db.Select(&tables, `
		SELECT payload->'payload'->>'table_name' FROM run_controller_outbox
		WHERE aggregate_id = $1 AND stream_name = $2 ORDER BY payload->'payload'->>'table_name'`, runID, streams.TaskDispatchV1))
	return tables
}

// TestSeedReconcile_ReplayOfSeveralRetainedPromotions delivers three retained
// promotions oldest first, as an upgraded run-controller does when its consumer group
// starts at the beginning of the stream. orders changes in every release and
// users changes once. Each seed is built once during the replay, however many
// releases it changes in: a build in flight holds back a later one, so orders
// waits on the build of the first release. The seed left behind is built at its
// live content by the first pass after that build ends.
func TestSeedReconcile_ReplayOfSeveralRetainedPromotions(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test")
	}
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	h := newReconcileHarness(db)
	relA, relB, relC := "rel-a-"+uuid.NewString()[:8], "rel-b-"+uuid.NewString()[:8], "rel-c-"+uuid.NewString()[:8]

	h.promote(t, relA, 1, false, []string{"raw.orders"}, seedAt("orders", "sha256:orders-a"), seedAt("users", "sha256:users-a"))
	h.promote(t, relB, 2, false, []string{"raw.orders"}, seedAt("orders", "sha256:orders-b"), seedAt("users", "sha256:users-a"))
	h.promote(t, relC, 3, false, []string{"raw.orders", "raw.users"}, seedAt("orders", "sha256:orders-c"), seedAt("users", "sha256:users-c"))

	require.Equal(t, topology.Pointer{ReleaseID: relC, PromotionSeq: 3}, livePointerOf(t, db, h.tenant))
	runA, runC := h.firstPromoteSeedRunID(relA), h.firstPromoteSeedRunID(relC)
	assert.Equal(t, []uuid.UUID{runA}, h.promoteSeedRuns(t, relA), "the first release builds orders")
	assert.Empty(t, h.promoteSeedRuns(t, relB), "orders is already being built and users is as loaded")
	assert.Equal(t, []uuid.UUID{runC}, h.promoteSeedRuns(t, relC), "the third release builds users")
	assert.Equal(t, []string{"orders"}, h.promotedSeedNodes(t, runA))
	assert.Equal(t, []string{"users"}, h.promotedSeedNodes(t, runC))
	assert.Equal(t, 2, countOf(t, db, `SELECT count(*) FROM run_controller_outbox WHERE stream_name = $1 AND aggregate_id IN ($2, $3)`,
		streams.TaskDispatchV1, runA, runC), "one dispatch per build")

	orders := h.materialization(t, "raw.orders")
	assert.Empty(t, orders.ContentHash, "nothing is recorded as loaded for orders yet")
	assert.Equal(t, "sha256:orders-a", orders.AttemptContentHash, "orders was requested once, at the release that began the replay")
	assert.Equal(t, uuid.NullUUID{UUID: runA, Valid: true}, orders.AttemptRunID)
	users := h.materialization(t, "raw.users")
	assert.Equal(t, "sha256:users-a", users.ContentHash, "users was adopted at the first release's content")
	assert.Equal(t, "adopted", *users.Source)
	assert.Equal(t, "sha256:users-c", users.AttemptContentHash)
	assert.Equal(t, uuid.NullUUID{UUID: runC, Valid: true}, users.AttemptRunID)

	require.NoError(t, h.reconciler.RunOnce(ctx))
	assert.Equal(t, 2, countOf(t, db, `SELECT count(*) FROM runs WHERE kind = 'promote_seed' AND release_id IN ($1, $2, $3)`,
		relA, relB, relC), "a pass while both builds run creates nothing")

	// The build of orders at the first release ends and its task records the
	// version it loaded, as a task's success does.
	_, err := db.Exec(`UPDATE runs SET status = 'succeeded', completed_at = $2 WHERE run_id = $1`, runA, time.Now())
	require.NoError(t, err)
	releaseLeasesOf(t, db, runA)
	require.NoError(t, postgres.NewMaterializationRepository(db, nil).RecordBuilt(ctx, h.tenant, seeds.Built{
		Key: "raw.orders", ContentHash: "sha256:orders-a", ImageTag: "service-1:v1", ReleaseID: relA,
		RunID: runA, At: time.Now(), Source: seeds.SourceBuild,
	}))

	require.NoError(t, h.reconciler.RunOnce(ctx))

	followUp := seeds.RunID(h.tenant, relC, 2)
	assert.Equal(t, []uuid.UUID{runC, followUp}, h.promoteSeedRuns(t, relC), "the live release's second run loads the content orders is missing")
	assert.Equal(t, []string{"orders"}, h.promotedSeedNodes(t, followUp))
	orders = h.materialization(t, "raw.orders")
	assert.Equal(t, "sha256:orders-c", orders.AttemptContentHash, "orders is now requested at the live content")
	assert.Equal(t, uuid.NullUUID{UUID: followUp, Valid: true}, orders.AttemptRunID)
	assert.Equal(t, "sha256:users-c", h.materialization(t, "raw.users").AttemptContentHash, "users is still waiting on its own build")
	assert.Equal(t, 3, countOf(t, db, `SELECT count(*) FROM runs WHERE kind = 'promote_seed' AND release_id IN ($1, $2, $3)`,
		relA, relB, relC), "three builds in all: orders twice because it changed while loading, users once")
}
