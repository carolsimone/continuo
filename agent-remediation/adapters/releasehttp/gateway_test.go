package releasehttp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/agent-remediation/service/ports"
)

// fakeEvidence is a minimal in-memory ports.EvidenceReader for tests: it maps
// a URI to canned content, or reports ports.ErrNotFound for anything else.
type fakeEvidence struct {
	byURI map[string]string
}

var _ ports.EvidenceReader = (*fakeEvidence)(nil)

func (f *fakeEvidence) Fetch(_ context.Context, uri string) (string, error) {
	if body, ok := f.byURI[uri]; ok {
		return body, nil
	}
	return "", ports.ErrNotFound
}

func releaseServer(t *testing.T, wantPath string, status int, body string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, wantPath, r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
}

func TestSubmit_PostsTheReleaseCheckBody(t *testing.T) {
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, http.MethodPost, r.Method)
		require.Equal(t, "/release-checks", r.URL.Path)
		require.NoError(t, json.NewDecoder(r.Body).Decode(&got))
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()
	g := NewGateway(srv.URL, &fakeEvidence{}, nil)
	require.NoError(t, g.Submit(context.Background(), ports.ReleaseCheckRequest{
		CheckID: "verify-rel-1-core-r2-t1", Project: "core", Image: ports.Image{Tag: "img:1"}, Kind: ports.ManifestKindDbt,
		VerifiesReleaseID: "rel-1", Round: 2, Try: 1, SourceOverlayURI: "s3://b/core/verify-rel-1-core-r2-t1/source-overlay.tar.gz",
	}))
	assert.Equal(t, map[string]any{
		"check_id": "verify-rel-1-core-r2-t1", "project": "core", "image_tag": "img:1", "kind": "dbt",
		"verifies_release_id": "rel-1", "round": float64(2), "try": float64(1),
		"source_overlay_uri": "s3://b/core/verify-rel-1-core-r2-t1/source-overlay.tar.gz",
	}, got)
}

// A fix's release check of a release whose image has a digest posts it beside
// the tag, so the check's Jobs run the image by digest.
func TestSubmit_PostsTheImageDigest(t *testing.T) {
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.NoError(t, json.NewDecoder(r.Body).Decode(&got))
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()
	g := NewGateway(srv.URL, &fakeEvidence{}, nil)
	require.NoError(t, g.Submit(context.Background(), ports.ReleaseCheckRequest{
		CheckID: "v", Project: "core", Image: ports.Image{Tag: "img:1", Digest: "sha256:5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d"},
		Kind: ports.ManifestKindDbt, VerifiesReleaseID: "rel-1", Round: 1, Try: 1,
	}))
	assert.Equal(t, "img:1", got["image_tag"])
	assert.Equal(t, "sha256:5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d", got["image_digest"])
}

func TestSubmit_PythonOmitsTheOverlay(t *testing.T) {
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.NoError(t, json.NewDecoder(r.Body).Decode(&got))
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()
	g := NewGateway(srv.URL, &fakeEvidence{}, nil)
	require.NoError(t, g.Submit(context.Background(), ports.ReleaseCheckRequest{CheckID: "v", Project: "py", Image: ports.Image{Tag: "i"}, Kind: ports.ManifestKindPython, VerifiesReleaseID: "rel-1", Try: 2}))
	_, has := got["source_overlay_uri"]
	assert.False(t, has)
}

// TestSubmit_RequiresKind pins that Submit refuses to silently default an
// unset Kind — an empty Kind is a caller bug, and the request must fail
// before any HTTP call is made.
func TestSubmit_RequiresKind(t *testing.T) {
	g := NewGateway("http://unused", &fakeEvidence{}, nil)
	err := g.Submit(context.Background(), ports.ReleaseCheckRequest{CheckID: "v", Project: "s", Image: ports.Image{Tag: "i"}, VerifiesReleaseID: "rel-1", Try: 1})
	require.ErrorContains(t, err, "kind is required")
}

func TestSubmit_NonAcceptedStatusIsAnError(t *testing.T) {
	srv := releaseServer(t, "/release-checks", http.StatusConflict, `run id already names a candidate`)
	defer srv.Close()
	g := NewGateway(srv.URL, &fakeEvidence{}, nil)
	err := g.Submit(context.Background(), ports.ReleaseCheckRequest{CheckID: "v", Project: "s", Image: ports.Image{Tag: "i"}, Kind: "dbt", VerifiesReleaseID: "rel-1", Try: 1})
	require.ErrorContains(t, err, "status 409")
}

func TestStatus_PhaseFromRunStatus(t *testing.T) {
	for status, want := range map[string]fix.Phase{
		"received": fix.PhaseQueued, "compiling": fix.PhaseRunning, "parsing": fix.PhaseRunning,
		"seed_building": fix.PhaseRunning, "validating": fix.PhaseRunning,
		"passed": fix.PhasePassed, "failed": fix.PhaseFailed,
	} {
		t.Run(status, func(t *testing.T) {
			srv := releaseServer(t, "/release-checks/verify-x", http.StatusOK,
				`{"check_id":"verify-x","status":"`+status+`","activated_at":"","per_node_results":[]}`)
			defer srv.Close()
			g := NewGateway(srv.URL, &fakeEvidence{}, nil)
			st, err := g.Status(context.Background(), "verify-x")
			require.NoError(t, err)
			assert.Equal(t, want, st.Phase)
		})
	}
}

func TestStatus_ActivatedAtIsReadFromTheResponse(t *testing.T) {
	srv := releaseServer(t, "/release-checks/verify-x", http.StatusOK,
		`{"check_id":"verify-x","status":"compiling","activated_at":"2026-09-02T10:00:00Z","per_node_results":[]}`)
	defer srv.Close()
	g := NewGateway(srv.URL, &fakeEvidence{}, nil)
	st, err := g.Status(context.Background(), "verify-x")
	require.NoError(t, err)
	assert.Equal(t, time.Date(2026, 9, 2, 10, 0, 0, 0, time.UTC), st.ActivatedAt)
}

func TestStatus_FailedCarriesNodeErrorsFromRunResults(t *testing.T) {
	ev := &fakeEvidence{byURI: map[string]string{"s3://r/orders.json": `{"status":"error","message":"column x does not exist"}`}}
	srv := releaseServer(t, "/release-checks/verify-x", http.StatusOK,
		`{"check_id":"verify-x","status":"failed","fail_reason":"validation_failed","fail_detail":"",
		  "per_node_results":[{"stage":"validation","node_id":"model.core.orders","status":"failed","run_results_uri":"s3://r/orders.json"},
		                      {"stage":"validation","node_id":"model.core.ok","status":"ok"}]}`)
	defer srv.Close()
	g := NewGateway(srv.URL, ev, nil)
	st, err := g.Status(context.Background(), "verify-x")
	require.NoError(t, err)
	assert.Equal(t, fix.PhaseFailed, st.Phase)
	assert.Equal(t, map[string]string{"model.core.orders": "column x does not exist"}, st.NodeErrors)
}

func TestStatus_FailedFallsBackToFailReasonAndDetail(t *testing.T) {
	srv := releaseServer(t, "/release-checks/verify-x", http.StatusOK,
		`{"check_id":"verify-x","status":"failed","fail_reason":"seed_build_failed","fail_detail":"csv is malformed",
		  "per_node_results":[{"stage":"validation","node_id":"model.core.orders","status":"failed"}]}`)
	defer srv.Close()
	g := NewGateway(srv.URL, &fakeEvidence{}, nil)
	st, err := g.Status(context.Background(), "verify-x")
	require.NoError(t, err)
	assert.Equal(t, "seed_build_failed — csv is malformed", st.NodeErrors["model.core.orders"])
}

// TestStatus_FailedReadsSentinelJSONSurroundedByOutput pins that the object at
// run_results_uri is not required to be pure JSON. execution-controller uploads the
// raw text captured between the validation pod's sentinel markers, which
// carries whatever the runner wrote around the structured record: a log
// preamble before it — possibly with braces of its own — and further output
// after it. A strict decode of the whole body fails on all of that and drops
// the node to the check-level fallback, which for a validation failure is the
// bare word "validation_failed" with no detail, leaving the next fix try
// with no real error to learn from.
func TestStatus_FailedReadsSentinelJSONSurroundedByOutput(t *testing.T) {
	srv := releaseServer(t, "/release-checks/verify-x", http.StatusOK,
		`{"check_id":"verify-x","status":"failed","fail_reason":"validation_failed","fail_detail":"",
		  "per_node_results":[{"stage":"validation","node_id":"model.core.orders","status":"failed","run_results_uri":"s3://bucket/run-results/orders.json"}]}`)
	defer srv.Close()

	// A brace-bearing log line first, then the structured record, then more
	// output. Only the middle object carries a status.
	noisy := "WARNING: unable to reach the metrics sink {\"try\": 1}\n" +
		`{"status":"error","message":"column \"revenue_total\" does not exist"}` + "\n" +
		"INFO: uploading artifacts\n"

	ev := &fakeEvidence{byURI: map[string]string{
		"s3://bucket/run-results/orders.json": noisy,
	}}
	g := NewGateway(srv.URL, ev, nil)
	st, err := g.Status(context.Background(), "verify-x")
	require.NoError(t, err)
	assert.Equal(t, `column "revenue_total" does not exist`, st.NodeErrors["model.core.orders"],
		"the node's own error must survive a log preamble and trailing output")
}

// TestStatus_FailedFallsBackWhenNoSentinelJSON pins the other half of the
// lenient scan: a body holding no status-bearing JSON object at all is still
// a miss, so the node falls back to the check-level fail text rather than
// reporting a message scraped out of unrelated output.
func TestStatus_FailedFallsBackWhenNoSentinelJSON(t *testing.T) {
	srv := releaseServer(t, "/release-checks/verify-x", http.StatusOK,
		`{"check_id":"verify-x","status":"failed","fail_reason":"validation_failed","fail_detail":"1 node failed",
		  "per_node_results":[{"stage":"validation","node_id":"model.core.orders","status":"failed","run_results_uri":"s3://bucket/run-results/orders.json"}]}`)
	defer srv.Close()

	ev := &fakeEvidence{byURI: map[string]string{
		"s3://bucket/run-results/orders.json": "traceback: the runner died before writing a result {\"try\": 1}\n",
	}}
	g := NewGateway(srv.URL, ev, nil)
	st, err := g.Status(context.Background(), "verify-x")
	require.NoError(t, err)
	assert.Equal(t, "validation_failed — 1 node failed", st.NodeErrors["model.core.orders"])
}

func TestImage_ReadsTheReleaseNotTheRun(t *testing.T) {
	srv := releaseServer(t, "/releases/rel-1", http.StatusOK, `{"release_id":"rel-1","image_tags":{"core":"img:9"}}`)
	defer srv.Close()
	g := NewGateway(srv.URL, &fakeEvidence{}, nil)
	image, err := g.Image(context.Background(), "rel-1", "core")
	require.NoError(t, err)
	assert.Equal(t, ports.Image{Tag: "img:9"}, image)
}

// A release whose project's image has a digest names it in image_digests.
func TestImage_ReadsTheProjectsDigest(t *testing.T) {
	srv := releaseServer(t, "/releases/rel-1", http.StatusOK,
		`{"release_id":"rel-1","image_tags":{"core":"img:9","billing":"img:2"},"image_digests":{"core":"sha256:5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d"}}`)
	defer srv.Close()
	g := NewGateway(srv.URL, &fakeEvidence{}, nil)
	image, err := g.Image(context.Background(), "rel-1", "core")
	require.NoError(t, err)
	assert.Equal(t, ports.Image{Tag: "img:9", Digest: "sha256:5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d"}, image)
	image, err = g.Image(context.Background(), "rel-1", "billing")
	require.NoError(t, err)
	assert.Equal(t, ports.Image{Tag: "img:2"}, image)
}

func TestFailingNodes_ReadsTheReleaseNotTheRun(t *testing.T) {
	ev := &fakeEvidence{byURI: map[string]string{"s3://r/orders.json": `{"status":"error","message":"column x does not exist"}`}}
	srv := releaseServer(t, "/releases/rel-1", http.StatusOK,
		`{"release_id":"rel-1","reject_reason":"validation_failed","reject_detail":"",
		  "failing_nodes":["model.core.orders"],
		  "per_node_results":[{"stage":"validation","node_id":"model.core.orders","status":"failed","run_results_uri":"s3://r/orders.json"},
		                      {"stage":"validation","node_id":"model.core.ok","status":"ok"}]}`)
	defer srv.Close()
	g := NewGateway(srv.URL, ev, nil)
	nodes, err := g.FailingNodes(context.Background(), "rel-1")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"model.core.orders": "column x does not exist"}, nodes)
}

// TestFailingNodes_FallsBackToRejectReasonAndDetail covers the node whose own
// structured result cannot be read: it falls back to the release-level
// reject reason and detail, the same fallback Status uses for a
// release check's fail_reason/fail_detail.
func TestFailingNodes_FallsBackToRejectReasonAndDetail(t *testing.T) {
	srv := releaseServer(t, "/releases/rel-1", http.StatusOK,
		`{"release_id":"rel-1","reject_reason":"seed_build_failed","reject_detail":"csv is malformed",
		  "failing_nodes":["model.core.orders"],
		  "per_node_results":[{"stage":"validation","node_id":"model.core.orders","status":"failed"}]}`)
	defer srv.Close()
	g := NewGateway(srv.URL, &fakeEvidence{}, nil)
	nodes, err := g.FailingNodes(context.Background(), "rel-1")
	require.NoError(t, err)
	assert.Equal(t, "seed_build_failed — csv is malformed", nodes["model.core.orders"])
}

// TestFailingNodes_NodeWithNoPerNodeResultFallsBackByID covers a node
// release-controller named only in failing_nodes — a compile or
// duplicate_table rejection, which carries no validation-stage
// per_node_results entry at all — still reporting the release-level
// fallback rather than being dropped from the map.
func TestFailingNodes_NodeWithNoPerNodeResultFallsBackByID(t *testing.T) {
	srv := releaseServer(t, "/releases/rel-1", http.StatusOK,
		`{"release_id":"rel-1","reject_reason":"duplicate_table","reject_detail":"claimed twice",
		  "failing_nodes":["model.core.orders","model.core.returns"],
		  "per_node_results":[]}`)
	defer srv.Close()
	g := NewGateway(srv.URL, &fakeEvidence{}, nil)
	nodes, err := g.FailingNodes(context.Background(), "rel-1")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{
		"model.core.orders":  "duplicate_table — claimed twice",
		"model.core.returns": "duplicate_table — claimed twice",
	}, nodes)
}

// TestStatus_FailedDuplicateTableNamesTheFailingNodeWithTheChecksReason pins a
// rejection release-controller decides itself, after the parse: the check names
// the node in failing_nodes and records no failing per-node result, so the
// node's error is the check's own reason and detail — the text that tells the
// next try what its fix got wrong.
func TestStatus_FailedDuplicateTableNamesTheFailingNodeWithTheChecksReason(t *testing.T) {
	const detail = "unique_id analytics.table_b is declared by marketing (models/table_b.sql) and service-1 (models/table_b.sql); " +
		"a unique_id must be declared by exactly one node — an alias rename cannot fix this, the declared model itself must be renamed"
	body := `{"check_id":"verify-x","status":"failed","fail_reason":"duplicate_table","fail_detail":` + strconv.Quote(detail) + `,
		  "failing_nodes":["analytics.table_b"],
		  "per_node_results":[{"stage":"compile","node_id":"marketing","status":"ok"}]}`
	srv := releaseServer(t, "/release-checks/verify-x", http.StatusOK, body)
	defer srv.Close()
	g := NewGateway(srv.URL, &fakeEvidence{}, nil)
	st, err := g.Status(context.Background(), "verify-x")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"analytics.table_b": "duplicate_table — " + detail}, st.NodeErrors)
	assert.Equal(t, "duplicate_table — "+detail, st.CheckError)
}

// TestStatus_FailedCompileStageCarriesTheRunsReason pins a failing per-node
// result of a stage that carries no text of its own (compile, seed build): the
// node is still named, with the check's reason and detail.
func TestStatus_FailedCompileStageCarriesTheRunsReason(t *testing.T) {
	srv := releaseServer(t, "/release-checks/verify-x", http.StatusOK,
		`{"check_id":"verify-x","status":"failed","fail_reason":"compile_failed","fail_detail":"Compilation Error in model table_kv2",
		  "failing_nodes":["service-3"],
		  "per_node_results":[{"stage":"compile","node_id":"service-3","status":"failed"}]}`)
	defer srv.Close()
	g := NewGateway(srv.URL, &fakeEvidence{}, nil)
	st, err := g.Status(context.Background(), "verify-x")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"service-3": "compile_failed — Compilation Error in model table_kv2"}, st.NodeErrors)
}

// TestStatus_AFailingNodesOwnResultWinsOverTheRunsReason pins the order: a node
// named in failing_nodes whose own validation result carries a message is
// shown that message, not the check-level text.
func TestStatus_AFailingNodesOwnResultWinsOverTheRunsReason(t *testing.T) {
	ev := &fakeEvidence{byURI: map[string]string{"s3://r/orders.json": `{"status":"error","message":"column x does not exist"}`}}
	srv := releaseServer(t, "/release-checks/verify-x", http.StatusOK,
		`{"check_id":"verify-x","status":"failed","fail_reason":"validation_failed","fail_detail":"1 node failed",
		  "failing_nodes":["model.core.orders"],
		  "per_node_results":[{"stage":"validation","node_id":"model.core.orders","status":"failed","run_results_uri":"s3://r/orders.json"}]}`)
	defer srv.Close()
	g := NewGateway(srv.URL, ev, nil)
	st, err := g.Status(context.Background(), "verify-x")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"model.core.orders": "column x does not exist"}, st.NodeErrors)
}

// TestStatus_AFailureThatNamesNoNodeCarriesTheRunError pins a check that fails
// with no node to blame (nothing to validate, an unbuildable upstream): no node
// error, and the check's reason and detail as its check error.
func TestStatus_AFailureThatNamesNoNodeCarriesTheRunError(t *testing.T) {
	srv := releaseServer(t, "/release-checks/verify-x", http.StatusOK,
		`{"check_id":"verify-x","status":"failed","fail_reason":"nothing_to_validate","fail_detail":"the release changes no node",
		  "failing_nodes":[],
		  "per_node_results":[{"stage":"compile","node_id":"marketing","status":"ok"}]}`)
	defer srv.Close()
	g := NewGateway(srv.URL, &fakeEvidence{}, nil)
	st, err := g.Status(context.Background(), "verify-x")
	require.NoError(t, err)
	assert.Empty(t, st.NodeErrors)
	assert.Equal(t, "nothing_to_validate — the release changes no node", st.CheckError)
}

// TestStatus_APassedRunHasNoRunError pins that the check error belongs to a
// failed check only.
func TestStatus_APassedRunHasNoRunError(t *testing.T) {
	srv := releaseServer(t, "/release-checks/verify-x", http.StatusOK,
		`{"check_id":"verify-x","status":"passed","fail_reason":"","fail_detail":"","failing_nodes":[]}`)
	defer srv.Close()
	g := NewGateway(srv.URL, &fakeEvidence{}, nil)
	st, err := g.Status(context.Background(), "verify-x")
	require.NoError(t, err)
	assert.Empty(t, st.CheckError)
	assert.Empty(t, st.NodeErrors)
}

// TestStatus_FailedParseStageCarriesInlineDetail pins the retry-loop evidence
// for a parse-stage failure of a release check: a python (or dbt) parse repair that
// still does not parse fails its release check before any Job, so the
// failing per-node result carries the parser's text inline in `detail` with no
// run_results_uri. nodeErrors must surface that detail as the node's error, so
// the next try is told why its repair still failed rather than "failed
// without a per-node error".
func TestStatus_FailedParseStageCarriesInlineDetail(t *testing.T) {
	const detail = "unqualified table reference `orders`. Line 1, Col: 16."
	body := `{"check_id":"verify-x","status":"failed","fail_reason":"unqualified_reference","fail_detail":"1 node failed to parse",
		  "per_node_results":[{"stage":"parse","node_id":"analytics.py_daily_kpis","status":"failed","node_type":"python-node","file_path":"contracts/x.yml","detail":` +
		strconv.Quote(detail) + `}]}`
	srv := releaseServer(t, "/release-checks/verify-x", http.StatusOK, body)
	defer srv.Close()
	g := NewGateway(srv.URL, &fakeEvidence{}, nil)
	st, err := g.Status(context.Background(), "verify-x")
	require.NoError(t, err)
	assert.Equal(t, fix.PhaseFailed, st.Phase)
	assert.Equal(t, detail, st.NodeErrors["analytics.py_daily_kpis"],
		"a parse-stage failure's inline detail is the node's error text; no Job ran, so there is no run_results_uri to read")
}

// TestStatus_FailedParseStageWithNoDetailFallsBack pins the other half: a parse
// entry that somehow carries no inline detail still records the check-level fail
// text rather than dropping the node to a blank reason.
func TestStatus_FailedParseStageWithNoDetailFallsBack(t *testing.T) {
	srv := releaseServer(t, "/release-checks/verify-x", http.StatusOK,
		`{"check_id":"verify-x","status":"failed","fail_reason":"invalid_sql","fail_detail":"the compiled SQL does not parse",
		  "per_node_results":[{"stage":"parse","node_id":"analytics.py_daily_kpis","status":"failed"}]}`)
	defer srv.Close()
	g := NewGateway(srv.URL, &fakeEvidence{}, nil)
	st, err := g.Status(context.Background(), "verify-x")
	require.NoError(t, err)
	assert.Equal(t, "invalid_sql — the compiled SQL does not parse",
		st.NodeErrors["analytics.py_daily_kpis"])
}

func TestContractBundle_ReadsTheReleasesBundle(t *testing.T) {
	srv := releaseServer(t, "/releases/rel-1", http.StatusOK,
		`{"release_id":"rel-1","contract_bundle_uri":"s3://b/tenants/default/topologies/rel-1/contracts.json.gz","contract_bundle_sha256":"ab12","continuo_contracts":"0.2.0"}`)
	defer srv.Close()
	uri, sha, err := NewGateway(srv.URL, &fakeEvidence{}, nil).ContractBundle(context.Background(), "rel-1")
	require.NoError(t, err)
	assert.Equal(t, "s3://b/tenants/default/topologies/rel-1/contracts.json.gz", uri)
	assert.Equal(t, "ab12", sha)
}

func TestContractBundle_AReleaseRejectedBeforeItsParseEndedHasNone(t *testing.T) {
	srv := releaseServer(t, "/releases/rel-1", http.StatusOK,
		`{"release_id":"rel-1","contract_bundle_uri":"","contract_bundle_sha256":"","continuo_contracts":""}`)
	defer srv.Close()
	uri, sha, err := NewGateway(srv.URL, &fakeEvidence{}, nil).ContractBundle(context.Background(), "rel-1")
	require.NoError(t, err)
	assert.Empty(t, uri)
	assert.Empty(t, sha)
}

func TestContractBundle_AFailedReadIsAnError(t *testing.T) {
	srv := releaseServer(t, "/releases/rel-1", http.StatusBadGateway, "upstream down")
	defer srv.Close()
	_, _, err := NewGateway(srv.URL, &fakeEvidence{}, nil).ContractBundle(context.Background(), "rel-1")
	require.Error(t, err)
}

// A release and a fix's release check hold the result of every node, each with its
// release check warnings, so the answer for a large project is several MiB. The gateway
// reads all of it: a part of it would be no JSON, and the release would get no fix.
func TestGateway_ReadsTheAnswerOfALargeProject(t *testing.T) {
	const nodes, warningsEach = 5000, 3
	var perNode, warnings []map[string]any
	for i := range nodes {
		id := "analytics.model_" + strconv.Itoa(i)
		var own []string
		for c := range warningsEach {
			own = append(own, id+".column_"+strconv.Itoa(c)+": the SQL gives a number with no size, the contract allows decimal(12,2). Write decimal(38,2) in the contract.")
			warnings = append(warnings, map[string]any{"node_id": id, "message": own[c]})
		}
		perNode = append(perNode, map[string]any{"stage": "validation", "node_id": id, "status": "ok", "warnings": own})
	}
	const last = "analytics.the_last_one"
	perNode = append(perNode, map[string]any{"stage": "validation", "node_id": last, "status": "failed", "run_results_uri": "s3://r/last.json"})
	body, err := json.Marshal(map[string]any{"status": "failed", "failing_nodes": []string{last}, "per_node_results": perNode, "warnings": warnings})
	require.NoError(t, err)
	require.Greater(t, len(body), 4<<20)
	ev := &fakeEvidence{byURI: map[string]string{"s3://r/last.json": `{"status":"error","message":"column x does not exist"}`}}
	want := map[string]string{last: "column x does not exist"}

	t.Run("a release", func(t *testing.T) {
		srv := releaseServer(t, "/releases/rel-1", http.StatusOK, string(body))
		defer srv.Close()
		got, err := NewGateway(srv.URL, ev, nil).FailingNodes(context.Background(), "rel-1")
		require.NoError(t, err)
		assert.Equal(t, want, got)
	})
	t.Run("a fix's release check", func(t *testing.T) {
		srv := releaseServer(t, "/release-checks/verify-x", http.StatusOK, string(body))
		defer srv.Close()
		got, err := NewGateway(srv.URL, ev, nil).Status(context.Background(), "verify-x")
		require.NoError(t, err)
		assert.Equal(t, want, got.NodeErrors)
	})
}

// An answer over the cap is refused with an error that names the cap, not with the
// decoder's word for a JSON document that stops in the middle.
func TestGateway_AnAnswerOverTheCapIsAnErrorThatSaysSo(t *testing.T) {
	srv := releaseServer(t, "/releases/rel-1", http.StatusOK, `{"reject_detail":"`+strings.Repeat("a", maxReleaseBodyBytes)+`"}`)
	defer srv.Close()
	_, err := NewGateway(srv.URL, &fakeEvidence{}, nil).FailingNodes(context.Background(), "rel-1")
	assert.ErrorContains(t, err, "get /releases/rel-1: the answer is over the 32 MiB this gateway reads")
}
