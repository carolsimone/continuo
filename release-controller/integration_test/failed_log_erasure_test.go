//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/identity"
	rcgrpc "github.com/carolsimone/continuo/release-controller/adapters/grpc"
	"github.com/carolsimone/continuo/release-controller/adapters/serialization"
	releasev1 "github.com/carolsimone/continuo/release-controller/api/release/v1"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"github.com/carolsimone/continuo/release-controller/service/ports"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

var erasedAt = time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC)

// personal is the text a failing row put in each failure message: what an
// deletion request asks continuo to forget.
const personal = "alice@example.com"

// saveRejected stores a candidate rejected because nodes failed validation,
// each failed node's result and the stored release.rejected:v1 body holding
// its failure text and log addresses.
func saveRejected(t *testing.T, deps *handlers.Deps, id string, failed ...string) {
	t.Helper()
	r := releasecheck.NewCandidate(id, "core", release.Image{Tag: "img:1"}, false, false, "org/core", "abc", release.ManifestKindDbt, erasedAt)
	require.NoError(t, r.TransitionToParsing(erasedAt))
	require.NoError(t, r.TransitionToValidating(release.TopologyRef{}, failed, erasedAt))
	var perNode []ports.RejectedNode
	for _, node := range failed {
		r.UpsertStageResult("validation", releasecheck.NodeValidationResult{
			NodeID: node, Status: "failed", DurationMS: 40, DBTLogURI: "s3://b/" + id + "/" + node + ".log",
			RunResultsURI: "s3://b/" + id + "/" + node + ".json", Detail: node + ": duplicate key " + personal,
		})
		perNode = append(perNode, ports.RejectedNode{NodeID: node, Status: "failed", DBTLogURI: "s3://b/" + id + "/" + node + ".log"})
	}
	require.NoError(t, r.Fail("validation_failed", "failed: duplicate key "+personal, failed, erasedAt))
	payload, err := serialization.ReleaseRejectedJSON{}.Encode(ports.ReleaseRejection{
		Shape: ports.RejectionShapeSeedBuild, ReleaseID: id, Reason: pkg_model.RejectReasonValidationFailed,
		ErrorDetail: "failed: duplicate key " + personal, FailingNodes: failed, PerNode: perNode,
	})
	require.NoError(t, err)
	r.SetRejectionPayload(payload)
	require.NoError(t, deps.NewUoW().ReleaseCheckRepo().Save(context.Background(), r))
}

func saveFailedFix(t *testing.T, deps *handlers.Deps, id, verifies, node string) {
	t.Helper()
	r := releasecheck.NewFix(id, "core", release.Image{Tag: "img:1"}, verifies, 1, 1, "", release.ManifestKindDbt, erasedAt)
	require.NoError(t, r.TransitionToParsing(erasedAt))
	require.NoError(t, r.TransitionToValidating(release.TopologyRef{}, []string{node}, erasedAt))
	r.UpsertStageResult("validation", releasecheck.NodeValidationResult{NodeID: node, Status: "failed", DBTLogURI: "s3://b/fix.log", Detail: "still " + personal})
	require.NoError(t, r.Fail("validation_failed", node+" failed: "+personal, []string{node}, erasedAt))
	require.NoError(t, deps.NewUoW().ReleaseCheckRepo().Save(context.Background(), r))
}

// storedText is everything a check's row keeps of its failure text, as the
// database holds it.
func storedText(t *testing.T, db *sqlx.DB, id string) string {
	t.Helper()
	var row struct {
		PerNode []byte `db:"per_node_results"`
		Detail  string `db:"fail_detail"`
		Payload []byte `db:"rejection_payload"`
		Status  string `db:"status"`
	}
	require.NoError(t, db.Get(&row, `SELECT per_node_results, fail_detail, rejection_payload, status FROM release_checks WHERE check_id = $1`, id))
	return string(row.PerNode) + " | " + row.Detail + " | " + string(row.Payload) + " | " + row.Status
}

// failedLogErasureClient serves FailedLogErasure over deps and returns a client whose
// calls carry an admin's user id.
func failedLogErasureClient(t *testing.T, deps *handlers.Deps) (releasev1.FailedLogErasureClient, context.Context) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := rcgrpc.NewServer(lis, deps, deps.Logger)
	go func() { _ = srv.Start() }()
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })
	conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	ctx := metadata.AppendToOutgoingContext(context.Background(), identity.MetadataKey, "okta|admin")
	return releasev1.NewFailedLogErasureClient(conn), ctx
}

func TestIntegration_ErasePrecedents_ErasesTheNodeInTheReleaseAndItsFixes(t *testing.T) {
	_, deps, db := setup(t)
	defer db.Close()
	var logs bytes.Buffer
	deps.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	saveRejected(t, deps, "rel-7", "model.core.fct_orders", "model.core.dim_users")
	saveFailedFix(t, deps, "verify-rel-7-r1-t1", "rel-7", "model.core.fct_orders")
	saveRejected(t, deps, "rel-8", "model.core.fct_orders")
	c, ctx := failedLogErasureClient(t, deps)
	req := &releasev1.ErasePrecedentsRequest{
		Precedents: []*releasev1.PrecedentRef{{ReleaseId: "rel-7", NodeId: "model.core.fct_orders"}},
		Reason:     "data request 17",
	}

	req.DryRun = true
	dry, err := c.ErasePrecedents(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, int64(4), dry.GetFailureMessages())
	assert.Contains(t, storedText(t, db, "rel-7"), "fct_orders: duplicate key "+personal, "a dry run changes nothing")

	req.DryRun = false
	res, err := c.ErasePrecedents(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, int64(4), res.GetFailureMessages())
	assert.Zero(t, res.GetFailedLogCopies())
	assert.Zero(t, res.GetFailureLines())

	rel, err := deps.NewUoW().ReleaseCheckRepo().Get(context.Background(), "rel-7")
	require.NoError(t, err)
	for _, n := range rel.PerNodeResults() {
		switch n.NodeID {
		case "model.core.fct_orders":
			assert.Equal(t, releasecheck.NodeValidationResult{Stage: "validation", NodeID: n.NodeID, Status: "failed", DurationMS: 40}, n)
		default:
			assert.Equal(t, "model.core.dim_users: duplicate key "+personal, n.Detail, "another node keeps its text")
		}
	}
	assert.Empty(t, rel.FailDetail())
	assert.Equal(t, releasecheck.StatusRejected, rel.Status())
	assert.Equal(t, []string{"model.core.fct_orders", "model.core.dim_users"}, rel.FailingNodes())
	var payload struct {
		ErrorDetail string           `json:"error_detail"`
		PerNode     []map[string]any `json:"per_node"`
	}
	require.NoError(t, json.Unmarshal(rel.RejectionPayload(), &payload))
	assert.Empty(t, payload.ErrorDetail)
	assert.Equal(t, "", payload.PerNode[0]["dbt_log_uri"])
	assert.Equal(t, "s3://b/rel-7/model.core.dim_users.log", payload.PerNode[1]["dbt_log_uri"])
	assert.NotContains(t, storedText(t, db, "verify-rel-7-r1-t1"), personal)
	assert.Contains(t, storedText(t, db, "rel-8"), personal, "another release keeps its text")

	again, err := c.ErasePrecedents(ctx, req)
	require.NoError(t, err)
	assert.Zero(t, again.GetFailureMessages())

	var lines []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		var m map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &m))
		if m["msg"] == "failed-log erasure" {
			lines = append(lines, m)
		}
	}
	require.Len(t, lines, 1, "one line for the failed-log erasure that changed something")
	assert.Equal(t, "okta|admin", lines[0]["user_id"])
	assert.Equal(t, "default", lines[0]["tenant_id"])
	assert.Equal(t, []any{"rel-7/model.core.fct_orders"}, lines[0]["named"])
	assert.Equal(t, "data request 17", lines[0]["reason"])
}

func TestIntegration_EraseTenant_LeavesNoFailureTextInAnyCheck(t *testing.T) {
	_, deps, db := setup(t)
	defer db.Close()
	deps.Logger = slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil))
	saveRejected(t, deps, "rel-7", "model.core.fct_orders", "model.core.dim_users")
	saveFailedFix(t, deps, "verify-rel-7-r1-t1", "rel-7", "model.core.fct_orders")
	saveRejected(t, deps, "rel-8", "model.core.fct_orders")
	c, ctx := failedLogErasureClient(t, deps)

	res, err := c.EraseTenant(ctx, &releasev1.EraseTenantRequest{TenantId: "default", Reason: "tenant leaves"})

	require.NoError(t, err)
	assert.Equal(t, int64(3+2+2), res.GetFailureMessages())
	for _, id := range []string{"rel-7", "verify-rel-7-r1-t1", "rel-8"} {
		text := storedText(t, db, id)
		assert.NotContains(t, text, personal, id)
		assert.NotContains(t, text, "s3://", id)
	}
	assert.Contains(t, storedText(t, db, "rel-7"), `"status": "failed"`, "every status stays")
	assert.Contains(t, storedText(t, db, "verify-rel-7-r1-t1"), "| failed")

	again, err := c.EraseTenant(ctx, &releasev1.EraseTenantRequest{TenantId: "default", Reason: "tenant leaves"})
	require.NoError(t, err)
	assert.Zero(t, again.GetFailureMessages())
}
