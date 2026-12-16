package handlers_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/release-controller/adapters/serialization"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"github.com/carolsimone/continuo/release-controller/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var failedLogErasureNow = time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC)

// rejectedCandidate is a candidate rejected because nodes failed validation,
// each failed node's result holding its Job's message and its log addresses,
// with the release.rejected:v1 body the validation leg stores.
func rejectedCandidate(t *testing.T, id string, failed ...string) *releasecheck.Check {
	t.Helper()
	r := releasecheck.NewCandidate(id, "core", release.Image{Tag: "img:1"}, false, false, "org/core", "abc", release.ManifestKindDbt, failedLogErasureNow)
	require.NoError(t, r.TransitionToParsing(failedLogErasureNow))
	require.NoError(t, r.TransitionToValidating(release.TopologyRef{}, failed, failedLogErasureNow))
	var perNode []ports.RejectedNode
	for _, node := range failed {
		r.UpsertStageResult("validation", releasecheck.NodeValidationResult{
			NodeID: node, Status: "failed", DurationMS: 40, DBTLogURI: "s3://b/" + id + "/" + node + ".log",
			RunResultsURI: "s3://b/" + id + "/" + node + ".json", Detail: node + " failed for alice@example.com",
		})
		perNode = append(perNode, ports.RejectedNode{NodeID: node, Status: "failed", DBTLogURI: "s3://b/" + id + "/" + node + ".log"})
	}
	require.NoError(t, r.Fail("validation_failed", strings.Join(failed, ", ")+" failed", failed, failedLogErasureNow))
	payload, err := serialization.ReleaseRejectedJSON{}.Encode(ports.ReleaseRejection{
		Shape: ports.RejectionShapeValidation, ReleaseID: id, Reason: pkg_model.RejectReasonValidationFailed,
		AggregateStatus: "failed", FailingNodes: failed, PerNode: perNode,
	})
	require.NoError(t, err)
	r.SetRejectionPayload(payload)
	return r
}

// failedFix is a fix's release check of verifies that failed on node.
func failedFix(t *testing.T, id, verifies, node string) *releasecheck.Check {
	t.Helper()
	r := releasecheck.NewFix(id, "core", release.Image{Tag: "img:1"}, verifies, 1, 1, "", release.ManifestKindDbt, failedLogErasureNow)
	require.NoError(t, r.TransitionToParsing(failedLogErasureNow))
	require.NoError(t, r.TransitionToValidating(release.TopologyRef{}, []string{node}, failedLogErasureNow))
	r.UpsertStageResult("validation", releasecheck.NodeValidationResult{NodeID: node, Status: "failed", DBTLogURI: "s3://b/fix.log", Detail: "still failing"})
	require.NoError(t, r.Fail("validation_failed", node+" failed", []string{node}, failedLogErasureNow))
	return r
}

// failedLogErasureDeps is the handler Deps over a fresh fake store, with the log
// written to the returned buffer as JSON lines.
func failedLogErasureDeps(t *testing.T) (*handlers.Deps, *fakeStore, *bytes.Buffer) {
	t.Helper()
	d, store := newDeps(failedLogErasureNow)
	var logs bytes.Buffer
	d.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	return d, store, &logs
}

// failedLogErasureLines decodes the log lines that record a failed-log erasure.
func failedLogErasureLines(t *testing.T, logs *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		if line == "" {
			continue
		}
		var m map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &m))
		if m["msg"] == "failed-log erasure" {
			out = append(out, m)
		}
	}
	return out
}

func stored(t *testing.T, s *fakeStore, id string) *releasecheck.Check {
	t.Helper()
	r, err := s.GetRelease(id)
	require.NoError(t, err)
	return r
}

func nodeResult(t *testing.T, r *releasecheck.Check, node string) releasecheck.NodeValidationResult {
	t.Helper()
	for _, n := range r.PerNodeResults() {
		if n.NodeID == node {
			return n
		}
	}
	t.Fatalf("%s has no result for %s", r.ID(), node)
	return releasecheck.NodeValidationResult{}
}

func payloadNode(t *testing.T, r *releasecheck.Check, node string) map[string]any {
	t.Helper()
	var body struct {
		PerNode []map[string]any `json:"per_node"`
	}
	require.NoError(t, json.Unmarshal(r.RejectionPayload(), &body))
	for _, n := range body.PerNode {
		if n["node_id"] == node {
			return n
		}
	}
	t.Fatalf("%s's rejection payload names no %s", r.ID(), node)
	return nil
}

func tenantInput(reason string, dryRun bool) handlers.EraseTenantInput {
	return handlers.EraseTenantInput{
		Caller:   handlers.FailedLogErasureCaller{TenantID: events.DefaultTenantID, UserID: "okta|admin"},
		TenantID: events.DefaultTenantID, Reason: reason, DryRun: dryRun,
	}
}

func TestEraseTenant_BlanksEveryChecksFailureTextAndKeepsWhatFailed(t *testing.T) {
	d, store, logs := failedLogErasureDeps(t)
	store.SeedRelease(rejectedCandidate(t, "rel-7", "model.core.fct_orders", "model.core.dim_users"))
	store.SeedRelease(failedFix(t, "verify-rel-7-r1-t1", "rel-7", "model.core.fct_orders"))

	res, err := handlers.EraseTenant(context.Background(), d, tenantInput("ticket-42", false))

	require.NoError(t, err)
	assert.Equal(t, handlers.FailedLogErasureResult{FailureMessages: 5}, res, "three results and two failure details")
	rel := stored(t, store, "rel-7")
	for _, node := range []string{"model.core.fct_orders", "model.core.dim_users"} {
		n := nodeResult(t, rel, node)
		assert.Empty(t, n.Detail)
		assert.Empty(t, n.DBTLogURI)
		assert.Empty(t, n.RunResultsURI)
		assert.Equal(t, "failed", n.Status)
		assert.Equal(t, int64(40), n.DurationMS)
		assert.Equal(t, "", payloadNode(t, rel, node)["dbt_log_uri"])
	}
	assert.Empty(t, rel.FailDetail())
	assert.Equal(t, releasecheck.StatusRejected, rel.Status())
	assert.Equal(t, "validation_failed", rel.FailReason())
	assert.Equal(t, []string{"model.core.fct_orders", "model.core.dim_users"}, rel.FailingNodes())
	fix := stored(t, store, "verify-rel-7-r1-t1")
	assert.Empty(t, nodeResult(t, fix, "model.core.fct_orders").Detail)
	assert.Equal(t, releasecheck.StatusFailed, fix.Status())

	lines := failedLogErasureLines(t, logs)
	require.Len(t, lines, 1)
	assert.Equal(t, "default", lines[0]["tenant_id"])
	assert.Equal(t, []any{"tenant default"}, lines[0]["named"])
	assert.Equal(t, float64(5), lines[0]["failure_messages"])
	assert.Equal(t, "ticket-42", lines[0]["reason"])
	assert.Equal(t, "okta|admin", lines[0]["user_id"])
}

func TestEraseTenant_ASecondCallErasesNothingAndLogsNothing(t *testing.T) {
	d, store, logs := failedLogErasureDeps(t)
	store.SeedRelease(rejectedCandidate(t, "rel-7", "model.core.fct_orders"))
	_, err := handlers.EraseTenant(context.Background(), d, tenantInput("ticket-42", false))
	require.NoError(t, err)
	logs.Reset()

	res, err := handlers.EraseTenant(context.Background(), d, tenantInput("ticket-42", false))

	require.NoError(t, err)
	assert.Equal(t, handlers.FailedLogErasureResult{}, res)
	assert.Empty(t, failedLogErasureLines(t, logs))
}

// A failed-log erasure an error stops is logged with the error, even before
// it changed anything.
func TestEraseTenant_AFailedLogErasureAnErrorStopsIsLogged(t *testing.T) {
	d, store, logs := failedLogErasureDeps(t)
	store.SeedRelease(rejectedCandidate(t, "rel-7", "model.core.fct_orders"))
	store.listChecksErr = errors.New("database down")

	_, err := handlers.EraseTenant(context.Background(), d, tenantInput("ticket-42", false))

	require.Error(t, err)
	lines := failedLogErasureLines(t, logs)
	require.Len(t, lines, 1)
	assert.Contains(t, lines[0]["stopped_by"], "database down")
}

func TestEraseTenant_DryRunCountsAndChangesNothing(t *testing.T) {
	d, store, logs := failedLogErasureDeps(t)
	store.SeedRelease(rejectedCandidate(t, "rel-7", "model.core.fct_orders"))
	before := string(stored(t, store, "rel-7").RejectionPayload())

	res, err := handlers.EraseTenant(context.Background(), d, tenantInput("ticket-42", true))

	require.NoError(t, err)
	assert.Equal(t, handlers.FailedLogErasureResult{FailureMessages: 2}, res)
	rel := stored(t, store, "rel-7")
	assert.NotEmpty(t, nodeResult(t, rel, "model.core.fct_orders").Detail)
	assert.NotEmpty(t, rel.FailDetail())
	assert.Equal(t, before, string(rel.RejectionPayload()))
	assert.Empty(t, failedLogErasureLines(t, logs))
}

func TestEraseTenant_ErasesEveryPageOfChecks(t *testing.T) {
	d, store, _ := failedLogErasureDeps(t)
	const checks = 230
	for i := range checks {
		store.SeedRelease(rejectedCandidate(t, fmt.Sprintf("rel-%03d", i), "model.core.a"))
	}

	res, err := handlers.EraseTenant(context.Background(), d, tenantInput("leaving", false))

	require.NoError(t, err)
	assert.Equal(t, int64(2*checks), res.FailureMessages)
	assert.Empty(t, stored(t, store, "rel-229").FailDetail())
}

func TestEraseTenant_Refusals(t *testing.T) {
	d, store, _ := failedLogErasureDeps(t)
	store.SeedRelease(rejectedCandidate(t, "rel-7", "model.core.fct_orders"))
	ctx := context.Background()

	_, err := handlers.EraseTenant(ctx, d, tenantInput("  ", false))
	assert.ErrorIs(t, err, handlers.ErrInvalidFailedLogErasure, "a reason is required")

	other := tenantInput("ticket-42", false)
	other.TenantID = "globex"
	_, err = handlers.EraseTenant(ctx, d, other)
	assert.ErrorIs(t, err, handlers.ErrInvalidFailedLogErasure, "a tenant that is not the caller's")

	assert.NotEmpty(t, stored(t, store, "rel-7").FailDetail(), "a refused failed-log erasure changes nothing")
}

func TestEraseTenant_ACallerOfAnotherTenantErasesNothingHere(t *testing.T) {
	d, store, _ := failedLogErasureDeps(t)
	store.SeedRelease(rejectedCandidate(t, "rel-7", "model.core.fct_orders"))
	in := tenantInput("ticket-42", false)
	in.Caller.TenantID, in.TenantID = "globex", "globex"

	res, err := handlers.EraseTenant(context.Background(), d, in)

	require.NoError(t, err)
	assert.Equal(t, handlers.FailedLogErasureResult{}, res, "every release check is the default tenant's")
	assert.NotEmpty(t, stored(t, store, "rel-7").FailDetail())
}

func precedentsInput(dryRun bool, refs ...handlers.PrecedentRef) handlers.ErasePrecedentsInput {
	return handlers.ErasePrecedentsInput{
		Caller:     handlers.FailedLogErasureCaller{TenantID: events.DefaultTenantID, UserID: "okta|admin"},
		Precedents: refs, Reason: "data request 17", DryRun: dryRun,
	}
}

func TestErasePrecedents_ErasesTheNodeInTheReleaseAndItsFixesOnly(t *testing.T) {
	d, store, logs := failedLogErasureDeps(t)
	store.SeedRelease(rejectedCandidate(t, "rel-7", "model.core.fct_orders", "model.core.dim_users"))
	store.SeedRelease(failedFix(t, "verify-rel-7-r1-t1", "rel-7", "model.core.fct_orders"))
	store.SeedRelease(rejectedCandidate(t, "rel-8", "model.core.fct_orders"))
	store.SeedRelease(failedFix(t, "verify-rel-8-r1-t1", "rel-8", "model.core.fct_orders"))

	res, err := handlers.ErasePrecedents(context.Background(), d,
		precedentsInput(false, handlers.PrecedentRef{ReleaseID: "rel-7", NodeID: "model.core.fct_orders"}))

	require.NoError(t, err)
	assert.Equal(t, handlers.FailedLogErasureResult{FailureMessages: 4}, res, "a result and a failure detail in the release and in its fix")
	rel := stored(t, store, "rel-7")
	fct := nodeResult(t, rel, "model.core.fct_orders")
	assert.Empty(t, fct.Detail)
	assert.Empty(t, fct.DBTLogURI)
	assert.Equal(t, "failed", fct.Status)
	assert.Equal(t, "", payloadNode(t, rel, "model.core.fct_orders")["dbt_log_uri"])
	assert.Empty(t, rel.FailDetail())
	assert.Equal(t, "model.core.dim_users failed for alice@example.com", nodeResult(t, rel, "model.core.dim_users").Detail, "another node's text stays")
	assert.Equal(t, "s3://b/rel-7/model.core.dim_users.log", payloadNode(t, rel, "model.core.dim_users")["dbt_log_uri"])
	assert.Empty(t, nodeResult(t, stored(t, store, "verify-rel-7-r1-t1"), "model.core.fct_orders").Detail)
	assert.Empty(t, stored(t, store, "verify-rel-7-r1-t1").FailDetail())
	assert.NotEmpty(t, nodeResult(t, stored(t, store, "rel-8"), "model.core.fct_orders").Detail, "another release keeps its text")
	assert.NotEmpty(t, nodeResult(t, stored(t, store, "verify-rel-8-r1-t1"), "model.core.fct_orders").Detail)

	lines := failedLogErasureLines(t, logs)
	require.Len(t, lines, 1)
	assert.Equal(t, []any{"rel-7/model.core.fct_orders"}, lines[0]["named"])
	assert.Equal(t, float64(4), lines[0]["failure_messages"])
	assert.Equal(t, "data request 17", lines[0]["reason"])
	assert.Equal(t, "okta|admin", lines[0]["user_id"])
	assert.Equal(t, "default", lines[0]["tenant_id"])
}

func TestErasePrecedents_ANodeTheCheckDidNotFailOnKeepsTheFailureDetail(t *testing.T) {
	d, store, _ := failedLogErasureDeps(t)
	r := rejectedCandidate(t, "rel-7", "model.core.fct_orders")
	r.UpsertStageResult("validation", releasecheck.NodeValidationResult{NodeID: "model.core.stg", Status: "ok", DBTLogURI: "s3://b/stg.log"})
	store.SeedRelease(r)

	res, err := handlers.ErasePrecedents(context.Background(), d,
		precedentsInput(false, handlers.PrecedentRef{ReleaseID: "rel-7", NodeID: "model.core.stg"}))

	require.NoError(t, err)
	assert.Equal(t, handlers.FailedLogErasureResult{FailureMessages: 1}, res)
	assert.Empty(t, nodeResult(t, stored(t, store, "rel-7"), "model.core.stg").DBTLogURI)
	assert.Equal(t, "model.core.fct_orders failed", stored(t, store, "rel-7").FailDetail())
}

func TestErasePrecedents_DryRunCountsAndASecondCallCountsNothing(t *testing.T) {
	d, store, _ := failedLogErasureDeps(t)
	store.SeedRelease(rejectedCandidate(t, "rel-7", "model.core.fct_orders"))
	ref := handlers.PrecedentRef{ReleaseID: "rel-7", NodeID: "model.core.fct_orders"}
	ctx := context.Background()

	dry, err := handlers.ErasePrecedents(ctx, d, precedentsInput(true, ref))
	require.NoError(t, err)
	assert.Equal(t, handlers.FailedLogErasureResult{FailureMessages: 2}, dry)
	assert.NotEmpty(t, stored(t, store, "rel-7").FailDetail())

	first, err := handlers.ErasePrecedents(ctx, d, precedentsInput(false, ref, ref))
	require.NoError(t, err)
	assert.Equal(t, dry, first, "a precedent named twice is erased once")

	second, err := handlers.ErasePrecedents(ctx, d, precedentsInput(false, ref))
	require.NoError(t, err)
	assert.Equal(t, handlers.FailedLogErasureResult{}, second)
}

func TestErasePrecedents_SkipsWhatItHoldsNothingOf(t *testing.T) {
	d, store, logs := failedLogErasureDeps(t)
	store.SeedRelease(failedFix(t, "verify-rel-7-r1-t1", "rel-gone", "model.core.fct_orders"))

	res, err := handlers.ErasePrecedents(context.Background(), d, precedentsInput(false,
		handlers.PrecedentRef{ReleaseID: "rel-unknown", NodeID: "model.core.fct_orders"},
		handlers.PrecedentRef{ReleaseID: "verify-rel-7-r1-t1", NodeID: "model.core.fct_orders"},
	))

	require.NoError(t, err)
	assert.Equal(t, handlers.FailedLogErasureResult{}, res, "a fix's release check id names no release")
	assert.NotEmpty(t, stored(t, store, "verify-rel-7-r1-t1").FailDetail())
	assert.Empty(t, failedLogErasureLines(t, logs))
}

func TestErasePrecedents_ErasesTheFixesOfAReleaseThatWasPruned(t *testing.T) {
	d, store, _ := failedLogErasureDeps(t)
	store.SeedRelease(failedFix(t, "verify-rel-7-r1-t1", "rel-7", "model.core.fct_orders"))

	res, err := handlers.ErasePrecedents(context.Background(), d,
		precedentsInput(false, handlers.PrecedentRef{ReleaseID: "rel-7", NodeID: "model.core.fct_orders"}))

	require.NoError(t, err)
	assert.Equal(t, handlers.FailedLogErasureResult{FailureMessages: 2}, res)
	assert.Empty(t, stored(t, store, "verify-rel-7-r1-t1").FailDetail())
}

func TestErasePrecedents_Refusals(t *testing.T) {
	d, _, _ := failedLogErasureDeps(t)
	ctx := context.Background()
	for name, in := range map[string]handlers.ErasePrecedentsInput{
		"no precedent":  precedentsInput(false),
		"no release id": precedentsInput(false, handlers.PrecedentRef{NodeID: "model.core.a"}),
		"no node id":    precedentsInput(false, handlers.PrecedentRef{ReleaseID: "rel-7", NodeID: " "}),
		"no reason": func() handlers.ErasePrecedentsInput {
			in := precedentsInput(false, handlers.PrecedentRef{ReleaseID: "rel-7", NodeID: "a"})
			in.Reason = ""
			return in
		}(),
		"no caller tenant": func() handlers.ErasePrecedentsInput {
			in := precedentsInput(false, handlers.PrecedentRef{ReleaseID: "rel-7", NodeID: "a"})
			in.Caller.TenantID = ""
			return in
		}(),
	} {
		_, err := handlers.ErasePrecedents(ctx, d, in)
		assert.ErrorIs(t, err, handlers.ErrInvalidFailedLogErasure, name)
	}
}
