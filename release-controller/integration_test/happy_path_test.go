//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/carolsimone/continuo/pkg/testdeps"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/carolsimone/continuo/pkg/liveness"
	"github.com/carolsimone/continuo/pkg/streams"
	httpinfra "github.com/carolsimone/continuo/release-controller/adapters/http"
	"github.com/carolsimone/continuo/release-controller/adapters/postgres"
	"github.com/carolsimone/continuo/release-controller/adapters/serialization"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"github.com/carolsimone/continuo/release-controller/service/ports"
	"github.com/carolsimone/continuo/release-controller/service/uow"
	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testImageDigest is the image digest the tests' releases name: a release of a
// project that runs its image must name one.
const testImageDigest = "sha256:0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d"

func setup(t *testing.T) (*httpinfra.Server, *handlers.Deps, *sqlx.DB) {
	t.Helper()
	dsn := os.Getenv("RELEASE_TEST_PG_DSN")
	if dsn == "" {
		testdeps.Unavailable(t, "RELEASE_TEST_PG_DSN not set")
	}
	db, err := sqlx.Connect("postgres", dsn)
	require.NoError(t, err)
	_, err = db.Exec("TRUNCATE release_checks, live_release, release_controller_outbox, message_processing, production_pointers RESTART IDENTITY CASCADE")
	require.NoError(t, err)
	_, err = db.Exec("UPDATE promotion_sequence SET last_seq = 0 WHERE id = 1")
	require.NoError(t, err, "promotion_sequence is missing: run make test-deps-up to apply the release migrations")
	deps := &handlers.Deps{
		NewUoW:    func() uow.UnitOfWork { return postgres.NewUnitOfWork(db, slog.Default(), nil) },
		Clock:     ports.SystemClock{},
		Telemetry: ports.NoOpTelemetry{},
		Logger:    slog.Default(),
		Bucket:    "test-bucket",

		Topologies: newMemTopologies(),
		Rejections: serialization.ReleaseRejectedJSON{},
	}
	srv := httpinfra.NewServer(liveness.NewRegistry(), "0", slog.Default())
	srv.ServeAPI(deps)
	return srv, deps, db
}

func TestIntegration_HappyPath(t *testing.T) {
	srv, deps, db := setup(t)
	defer db.Close()

	// 1. POST /releases
	body, _ := json.Marshal(httpinfra.ReceiveCandidateRequest{
		Project:     "service-1",
		ReleaseID:   "rA",
		ImageTag:    "sha-rA",
		ImageDigest: testImageDigest,
		Repo:        "acme/demo",
		CommitSHA:   "deadbeefcafe1234",
	})
	req := httptest.NewRequest(http.MethodPost, "/releases", bytes.NewReader(body))
	w := httptest.NewRecorder()
	srv.Routes().ServeHTTP(w, req)
	assert.Equal(t, http.StatusAccepted, w.Code)

	// 2. Verify release is Compiling (AdvanceQueue ran on POST, promoting the
	// release into the compile leg rather than straight to Parsing).
	r, err := deps.NewUoW().ReleaseCheckRepo().Get(context.Background(), "rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusCompiling, r.Status())

	// 2b. Simulate the dbt compile job completing ok: Compiling -> Parsing.
	require.NoError(t, handlers.HandleCompileResult(context.Background(), deps, handlers.HandleCompileResultInput{
		ReleaseID: "rA",
		Status:    "ok",
	}))
	r, err = deps.NewUoW().ReleaseCheckRepo().Get(context.Background(), "rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusParsing, r.Status())

	// 3. Simulate topology-controller reply
	require.NoError(t, handlers.HandleParsedManifest(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rA",
		Status:    "ok",
		TopologyRef: putTopology(t, deps, "rA", release.Topology{
			{UniqueID: "a", ProjectName: "service-1"},
			{UniqueID: "b", ProjectName: "service-1", UpstreamUniqueIDs: []string{"a"}},
		}),
	}))
	r, _ = deps.NewUoW().ReleaseCheckRepo().Get(context.Background(), "rA")
	assert.Equal(t, releasecheck.StatusValidating, r.Status())

	// 4. Project each node's result via the kind=node messages, then deliver the
	// terminal decision. The kind=complete terminal message carries only the
	// decision; it reads back what the per-node messages stored.
	for _, n := range []handlers.NodeValidationResultInput{
		{ReleaseID: "rA", Stage: "validation", NodeID: "a", Status: "ok"},
		{ReleaseID: "rA", Stage: "validation", NodeID: "b", Status: "ok"},
	} {
		require.NoError(t, handlers.HandleNodeValidationResult(context.Background(), deps, n))
	}
	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID:       "rA",
		AggregateStatus: "ok",
	}))
	r, _ = deps.NewUoW().ReleaseCheckRepo().Get(context.Background(), "rA")
	assert.Equal(t, releasecheck.StatusPromoted, r.Status())
	require.NotNil(t, r)
	require.NotEmpty(t, r.PerNodeResults())
	assert.Equal(t, "ok", r.PerNodeResults()[0].Status)

	// 5. GET /live-release
	req = httptest.NewRequest(http.MethodGet, "/live-release", nil)
	w = httptest.NewRecorder()
	srv.Routes().ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code)
	var live map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &live))
	assert.Equal(t, "rA", live["live_release_id"])

	// 6. service-1 has a production pointer.
	var pointerCount int
	require.NoError(t, db.Get(&pointerCount, `SELECT count(*) FROM production_pointers WHERE project_name = 'service-1'`))
	assert.Equal(t, 1, pointerCount, "the promoted project must have a production pointer")

	// 7. Outbox has 5 entries (compile.requested + release.requested +
	// validation.requested + release.promoted + release_check.finished — the
	// kind-neutral teardown event enqueued in the same transaction as the
	// candidate's terminal promotion).
	var count int
	require.NoError(t, db.Get(&count, `SELECT count(*) FROM release_controller_outbox`))
	assert.Equal(t, 5, count)

	var promotedEventType string
	require.NoError(t, db.Get(&promotedEventType,
		`SELECT event_type FROM release_controller_outbox WHERE stream_name = $1`, streams.ReleasePromotedV1))
	assert.Equal(t, "release_promoted", promotedEventType)

	var seq int64
	require.NoError(t, db.Get(&seq, `SELECT promotion_seq FROM live_release WHERE id = 1`))
	assert.Equal(t, int64(1), seq, "the first promotion is announced under seq 1")

	var finishedCount int
	require.NoError(t, db.Get(&finishedCount,
		`SELECT count(*) FROM release_controller_outbox WHERE stream_name = $1`,
		streams.ReleaseCheckFinishedV1))
	assert.Equal(t, 1, finishedCount,
		"a candidate's terminal promotion enqueues exactly one release_check.finished:v1")
}
