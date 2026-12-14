package redis

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/remediation/domain/failure"
	"github.com/carolsimone/continuo/remediation/service/handlers"
)

func TestEvidenceFromRejected(t *testing.T) {
	raw := []byte(`{
		"release_id":"r1","reason":"validation_failed",
		"failing_nodes":["s.a","s.b"],"missing_nodes":[],"aggregate_status":"failed",
		"repo":"o/r","commit_sha":"abc",
		"per_node":[
			{"node_id":"s.a","status":"failed","dbt_log_uri":"s3://b/a.log","run_results_uri":"run-results/a.json","candidate_artifact_uri":"s3://b/a.sql"},
			{"node_id":"s.b","status":"failed","dbt_log_uri":"s3://b/b.log","candidate_artifact_uri":"s3://b/b.sql"},
			{"node_id":"s.c","status":"ok"}
		]}`)
	got, err := evidenceFromRejected(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("want 2 failed-node evidences, got %d", len(got))
	}
	a := got[0]
	if a.Source != pkg_model.RemediationSourceValidation || a.ReleaseID != "r1" || a.NodeID != "s.a" ||
		a.DBTLogURI != "s3://b/a.log" || a.CandidateArtifactURI != "s3://b/a.sql" ||
		a.Repo != "o/r" || a.CommitSHA != "abc" {
		t.Fatalf("bad evidence: %+v", a)
	}
	if a.RunResultsURI != "run-results/a.json" {
		t.Fatalf("run_results_uri not carried into evidence: %q", a.RunResultsURI)
	}
	if got[1].RunResultsURI != "" {
		t.Fatalf("absent run_results_uri must be empty, got %q", got[1].RunResultsURI)
	}
}

// TestEvidenceFromRejected_Compile verifies that a compile-stage rejection sets
// Source=RemediationSourceCompile, and that a seed-stage rejection sets
// Source=RemediationSourceSeedBuild.
// The existing validation path must still yield RemediationSourceValidation. The fallback
// path (no stage field, only reason) must also map correctly.
func TestEvidenceFromRejected_Compile(t *testing.T) {
	t.Run("compile stage", func(t *testing.T) {
		raw := []byte(`{"release_id":"rel-1","stage":"compile","reason":"compile_failed",
		  "repo":"o/r","commit_sha":"sha","failing_nodes":["core"],
		  "per_node":[{"node_id":"core","status":"failed","dbt_log_uri":"s3://c.log"}]}`)
		evs, err := evidenceFromRejected(raw)
		if err != nil {
			t.Fatal(err)
		}
		if len(evs) != 1 {
			t.Fatalf("want 1 evidence, got %d", len(evs))
		}
		if evs[0].Source != pkg_model.RemediationSourceCompile {
			t.Errorf("Source = %q, want %q", evs[0].Source, pkg_model.RemediationSourceCompile)
		}
		if evs[0].NodeID != "core" {
			t.Errorf("NodeID = %q, want %q", evs[0].NodeID, "core")
		}
		if evs[0].DBTLogURI != "s3://c.log" {
			t.Errorf("DBTLogURI = %q, want %q", evs[0].DBTLogURI, "s3://c.log")
		}
	})

	t.Run("seed_build stage", func(t *testing.T) {
		raw := []byte(`{"release_id":"rel-2","stage":"seed_build","reason":"seed_build_failed",
		  "repo":"o/r","commit_sha":"sha","failing_nodes":["seed_node"],
		  "per_node":[{"node_id":"seed_node","status":"failed","dbt_log_uri":"s3://s.log"}]}`)
		evs, err := evidenceFromRejected(raw)
		if err != nil {
			t.Fatal(err)
		}
		if len(evs) != 1 {
			t.Fatalf("want 1 evidence, got %d", len(evs))
		}
		if evs[0].Source != pkg_model.RemediationSourceSeedBuild {
			t.Errorf("Source = %q, want %q", evs[0].Source, pkg_model.RemediationSourceSeedBuild)
		}
	})

	t.Run("validation stage explicit", func(t *testing.T) {
		raw := []byte(`{"release_id":"rel-3","stage":"validation","reason":"validation_failed",
		  "repo":"o/r","commit_sha":"sha","failing_nodes":["v_node"],
		  "per_node":[{"node_id":"v_node","status":"failed","dbt_log_uri":"s3://v.log"}]}`)
		evs, err := evidenceFromRejected(raw)
		if err != nil {
			t.Fatal(err)
		}
		if len(evs) != 1 {
			t.Fatalf("want 1 evidence, got %d", len(evs))
		}
		if evs[0].Source != pkg_model.RemediationSourceValidation {
			t.Errorf("Source = %q, want %q", evs[0].Source, pkg_model.RemediationSourceValidation)
		}
	})

	t.Run("fallback reason compile_failed no stage", func(t *testing.T) {
		raw := []byte(`{"release_id":"rel-4","reason":"compile_failed",
		  "repo":"o/r","commit_sha":"sha","failing_nodes":["core2"],
		  "per_node":[{"node_id":"core2","status":"failed","dbt_log_uri":"s3://c2.log"}]}`)
		evs, err := evidenceFromRejected(raw)
		if err != nil {
			t.Fatal(err)
		}
		if len(evs) != 1 {
			t.Fatalf("want 1 evidence, got %d", len(evs))
		}
		if evs[0].Source != pkg_model.RemediationSourceCompile {
			t.Errorf("Source = %q, want %q", evs[0].Source, pkg_model.RemediationSourceCompile)
		}
	})

}

// TestEvidenceFromRejected_ParseStage verifies that a parse-stage rejection —
// topology-controller's own gate, before any Job runs — is routed to
// RemediationSourceParse and carries each node's contract kind and parser detail text
// alongside the location fields threaded from the candidate topology.
func TestEvidenceFromRejected_ParseStage(t *testing.T) {
	raw := []byte(`{"release_id":"rel-9","stage":"parse","reason":"invalid_sql",
	  "repo":"o/r","commit_sha":"sha","failing_nodes":["a.b","a.c"],
	  "per_node":[
	    {"node_id":"a.b","status":"failed","kind":"invalid_sql","detail":"Expecting )","file_path":"models/b.sql","project":"s","node_type":"dbt-model"},
	    {"node_id":"a.c","status":"failed","kind":"unqualified_reference","detail":"Unqualified table reference 'orders'","file_path":"models/c.sql","project":"s","node_type":"dbt-model"}
	  ]}`)
	evs, err := evidenceFromRejected(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 2 {
		t.Fatalf("want 2 evidence, got %d", len(evs))
	}
	if evs[0].Source != pkg_model.RemediationSourceParse || evs[0].ParseKind != pkg_model.ParseFailureKindInvalidSQL || evs[0].Detail != "Expecting )" {
		t.Errorf("first evidence: %+v", evs[0])
	}
	if evs[0].FilePath != "models/b.sql" || evs[0].Project != "s" || evs[0].NodeType != "dbt-model" || evs[0].Repo != "o/r" {
		t.Errorf("location not threaded: %+v", evs[0])
	}
	if evs[1].ParseKind != pkg_model.ParseFailureKindUnqualifiedReference {
		t.Errorf("second evidence kind: %q", evs[1].ParseKind)
	}
}

// TestEvidenceFromRejected_ParseExportLegRejections verifies that the two
// parse-export-leg rejection reasons — parse_rehearsal_failed and
// artifact_upload_failed — produce no FailureEvidence even though they carry
// stage:"compile" and a failed per_node entry. Neither is fixable by a model
// change (a rehearsal miss is a project property; an upload failure is
// continuo-internal), so no heal trigger must be produced. A compile_failed
// rejection on the same stage must still yield evidence.
func TestEvidenceFromRejected_ParseExportLegRejections(t *testing.T) {
	t.Run("parse_rehearsal_failed yields no evidence", func(t *testing.T) {
		raw := []byte(`{"release_id":"rel-10","stage":"compile","reason":"parse_rehearsal_failed",
		  "repo":"o/r","commit_sha":"sha","failing_nodes":["core"],
		  "per_node":[{"node_id":"core","status":"failed","dbt_log_uri":"s3://c.log"}]}`)
		evs, err := evidenceFromRejected(raw)
		if err != nil {
			t.Fatal(err)
		}
		if evs != nil {
			t.Fatalf("want nil evidence, got %+v", evs)
		}
	})

	t.Run("artifact_upload_failed yields no evidence", func(t *testing.T) {
		raw := []byte(`{"release_id":"rel-11","stage":"compile","reason":"artifact_upload_failed",
		  "repo":"o/r","commit_sha":"sha","failing_nodes":["core"],
		  "per_node":[{"node_id":"core","status":"failed","dbt_log_uri":"s3://c.log"}]}`)
		evs, err := evidenceFromRejected(raw)
		if err != nil {
			t.Fatal(err)
		}
		if evs != nil {
			t.Fatalf("want nil evidence, got %+v", evs)
		}
	})

	t.Run("compile_failed still yields evidence", func(t *testing.T) {
		raw := []byte(`{"release_id":"rel-12","stage":"compile","reason":"compile_failed",
		  "repo":"o/r","commit_sha":"sha","failing_nodes":["core"],
		  "per_node":[{"node_id":"core","status":"failed","dbt_log_uri":"s3://c.log"}]}`)
		evs, err := evidenceFromRejected(raw)
		if err != nil {
			t.Fatal(err)
		}
		if len(evs) != 1 {
			t.Fatalf("want 1 evidence, got %d", len(evs))
		}
		if evs[0].Source != pkg_model.RemediationSourceCompile {
			t.Errorf("Source = %q, want %q", evs[0].Source, pkg_model.RemediationSourceCompile)
		}
	})
}

// TestEvidenceFromRejected_SeedFilePathAndProject verifies that when the
// release.rejected:v1 payload carries file_path and project on a seed_build
// per-node entry, evidenceFromRejected threads them into FailureEvidence so
// the classifier can forward them to the remediation trigger — allowing the
// agent to locate the source file without querying GetNodeLocation.
func TestEvidenceFromRejected_SeedFilePathAndProject(t *testing.T) {
	raw := []byte(`{
		"release_id":"rel-seed","stage":"seed_build","reason":"seed_build_failed",
		"repo":"o/r","commit_sha":"sha1",
		"per_node":[
			{"node_id":"seed.svc.customers","status":"failed","dbt_log_uri":"s3://b/c.log",
			 "file_path":"seeds/customers.csv","project":"svc-data"},
			{"node_id":"seed.svc.products","status":"ok","dbt_log_uri":"s3://b/p.log"}
		]}`)
	got, err := evidenceFromRejected(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("want 1 failed evidence, got %d", len(got))
	}
	e := got[0]
	if e.Source != pkg_model.RemediationSourceSeedBuild {
		t.Errorf("Source = %q, want %q", e.Source, pkg_model.RemediationSourceSeedBuild)
	}
	if e.FilePath != "seeds/customers.csv" {
		t.Errorf("FilePath = %q, want seeds/customers.csv", e.FilePath)
	}
	if e.Project != "svc-data" {
		t.Errorf("Project = %q, want svc-data", e.Project)
	}
}

// TestEvidenceFromRejected_DuplicateTable verifies that a duplicate_table
// rejection — a parse-time gate rejection with no stage field and no dbt log —
// is routed to SourceDuplicateTable and carries the claimant project/file_path
// plus the competing other_project through to FailureEvidence.
func TestEvidenceFromRejected_DuplicateTable(t *testing.T) {
	raw := []byte(`{
	  "release_id": "rel-1",
	  "reason": "duplicate_table",
	  "repo": "owner/repo",
	  "commit_sha": "abc123",
	  "per_node": [{
	    "node_id": "analytics.orders_v2",
	    "relation_id": "analytics.orders",
	    "status": "failed",
	    "project": "marketing",
	    "file_path": "models/orders.sql",
	    "other_project": "finance"
	  }]
	}`)

	evs, err := evidenceFromRejected(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 {
		t.Fatalf("want 1 evidence, got %d", len(evs))
	}
	e := evs[0]
	if e.Source != pkg_model.RemediationSourceDuplicateTable {
		t.Errorf("Source = %q, want %q", e.Source, pkg_model.RemediationSourceDuplicateTable)
	}
	if e.NodeID != "analytics.orders_v2" {
		t.Errorf("NodeID = %q, want analytics.orders_v2", e.NodeID)
	}
	if e.RelationID != "analytics.orders" {
		t.Errorf("RelationID = %q, want analytics.orders", e.RelationID)
	}
	if e.Project != "marketing" {
		t.Errorf("Project = %q, want marketing", e.Project)
	}
	if e.FilePath != "models/orders.sql" {
		t.Errorf("FilePath = %q, want models/orders.sql", e.FilePath)
	}
	if e.OtherProject != "finance" {
		t.Errorf("OtherProject = %q, want finance", e.OtherProject)
	}
	if e.DBTLogURI != "" {
		t.Errorf("DBTLogURI = %q, want empty — a parse-time rejection has no dbt log", e.DBTLogURI)
	}
}

// TestEvidenceFromRejected_ParsePhaseReasonsStillDropped verifies that
// unbuildable_cross_project_upstream — a parse-phase reason that is not
// fixable by a model rename — yields no evidence. It is a declared reason the
// contract marks not healable, so the drop of such reasons removes it, and the
// stage-less branch of sourceFromPayload, which also matches duplicate_table,
// does not route it.
func TestEvidenceFromRejected_ParsePhaseReasonsStillDropped(t *testing.T) {
	for _, reason := range []string{"unbuildable_cross_project_upstream"} {
		raw := []byte(`{"release_id":"rel-1","reason":"` + reason +
			`","per_node":[{"node_id":"n1","status":"failed"}]}`)

		evs, err := evidenceFromRejected(raw)
		if err != nil {
			t.Fatal(err)
		}
		if len(evs) != 0 {
			t.Errorf("%s: want 0 evidence, got %d — not a model defect a fix could repair", reason, len(evs))
		}
	}
}

// TestEvidenceFromRejected_DropsADeclaredReasonThatIsNotHealable verifies that
// every reason the contract declares and marks not healable produces no
// evidence, however its stage and per-node entries read. The node it carries
// is failed and not a build from production, so it would yield evidence if
// nothing dropped the reason. upstream_build_from_prod_failed is the reason a release
// gets when the release check could not build an unchanged upstream from its production
// table, which a run of that node settles and no code change does.
func TestEvidenceFromRejected_DropsADeclaredReasonThatIsNotHealable(t *testing.T) {
	require.True(t, pkg_model.RejectReasonUpstreamBuildFromProdFailed.IsValid())
	require.False(t, pkg_model.RejectReasonUpstreamBuildFromProdFailed.Healable())

	notHealable := 0
	for _, reason := range pkg_model.RejectReasons() {
		if reason.Healable() {
			continue
		}
		notHealable++
		t.Run(string(reason), func(t *testing.T) {
			raw := []byte(`{"release_id":"rel-1","stage":"validation","reason":"` + string(reason) + `",
				"repo":"o/r","commit_sha":"sha","failing_nodes":["analytics.b"],
				"per_node":[{"node_id":"analytics.b","status":"failed","validation_op":"build_from_sql","dbt_log_uri":"s3://b/b.log"}]}`)
			evs, err := evidenceFromRejected(raw)
			require.NoError(t, err)
			require.Empty(t, evs, "a declared reason that is not healable yields no evidence")
		})
	}
	require.Positive(t, notHealable, "the contract declares reasons that are not healable")
}

// TestEvidenceFromRejected_DropsNonHealableParseRejections verifies that a
// parse-stage rejection whose reason is not healable (invalid_artifact: a
// manifest or contract the release ships unreadable or invalid, internal_error:
// continuo's own failure) yields no evidence even though its failed node
// carries a contract kind. A healable parse reason with the same shape still
// yields evidence, so the case is not vacuous.
func TestEvidenceFromRejected_DropsNonHealableParseRejections(t *testing.T) {
	rejection := func(reason, kind string) []byte {
		return []byte(`{"release_id":"rel-9","stage":"parse","reason":"` + reason + `",
		  "repo":"o/r","commit_sha":"sha","failing_nodes":["a.b"],
		  "per_node":[{"node_id":"a.b","status":"failed","kind":"` + kind + `","detail":"cannot read","file_path":"models/b.sql","project":"s","node_type":"dbt-model"}]}`)
	}

	t.Run("invalid_artifact", func(t *testing.T) {
		evs, err := evidenceFromRejected(rejection("invalid_artifact", "invalid_artifact"))
		require.NoError(t, err)
		require.Empty(t, evs)
	})
	t.Run("internal_error", func(t *testing.T) {
		evs, err := evidenceFromRejected(rejection("internal_error", "internal"))
		require.NoError(t, err)
		require.Empty(t, evs)
	})
	t.Run("a healable parse reason still yields evidence", func(t *testing.T) {
		evs, err := evidenceFromRejected(rejection("invalid_sql", "invalid_sql"))
		require.NoError(t, err)
		require.Len(t, evs, 1)
		assert.Equal(t, pkg_model.RemediationSourceParse, evs[0].Source)
	})
}

// TestEvidenceFromRejected_SkipsNodesBuiltFromProd verifies that in a release where a
// changed node and a node built from its production table both failed, only
// the changed node yields evidence. The reason stays validation_failed and the
// node built from production appears in per_node alone: no change to the release's code fixes
// a build from production.
func TestEvidenceFromRejected_SkipsNodesBuiltFromProd(t *testing.T) {
	raw := []byte(`{"release_id":"rel-1","stage":"validation","reason":"validation_failed",
		"repo":"o/r","commit_sha":"sha","failing_nodes":["analytics.s"],
		"per_node":[
			{"node_id":"analytics.s","status":"failed","validation_op":"build_from_sql","dbt_log_uri":"s3://b/s.log"},
			{"node_id":"analytics.b","status":"failed","validation_op":"build_from_prod","dbt_log_uri":"s3://b/b.log"}
		]}`)
	evs, err := evidenceFromRejected(raw)
	require.NoError(t, err)
	require.Len(t, evs, 1, "the node built from production is never fixed")
	assert.Equal(t, "analytics.s", evs[0].NodeID)
	assert.Equal(t, pkg_model.RemediationSourceValidation, evs[0].Source)
}

// TestEvidenceFromRejected_KeepsAFailedNodeNotBuiltFromProd verifies that a
// failed node yields evidence for every validation op except build_from_prod
// and when the producer sends no op at all (an older producer):
// only validation_op build_from_prod marks a node as built from production.
func TestEvidenceFromRejected_KeepsAFailedNodeNotBuiltFromProd(t *testing.T) {
	ops := []string{""}
	for _, op := range pkg_model.ValidationOps() {
		if op != pkg_model.ValidationOpBuildFromProd {
			ops = append(ops, string(op))
		}
	}
	for _, op := range ops {
		t.Run("validation_op "+op, func(t *testing.T) {
			raw := []byte(`{"release_id":"rel-1","stage":"validation","reason":"validation_failed",
				"per_node":[{"node_id":"analytics.s","status":"failed","validation_op":"` + op + `"}]}`)
			evs, err := evidenceFromRejected(raw)
			require.NoError(t, err)
			require.Len(t, evs, 1)
			assert.Equal(t, "analytics.s", evs[0].NodeID)
		})
	}
	t.Run("validation_op absent", func(t *testing.T) {
		raw := []byte(`{"release_id":"rel-1","stage":"validation","reason":"validation_failed",
			"per_node":[{"node_id":"analytics.s","status":"failed"}]}`)
		evs, err := evidenceFromRejected(raw)
		require.NoError(t, err)
		require.Len(t, evs, 1)
	})
}

// TestEvidenceFromRejected_KeepsAFailedNodeWithAnUndeclaredValidationOp
// verifies that a validation_op this build does not declare (a newer
// producer's) still decodes, since the field is a string, and that its failed
// node yields evidence: only build_from_prod marks a node as built from production.
func TestEvidenceFromRejected_KeepsAFailedNodeWithAnUndeclaredValidationOp(t *testing.T) {
	const op = "some_future_op"
	require.False(t, pkg_model.ValidationOp(op).IsValid(), "the op must be one this build does not declare")
	raw := []byte(`{"release_id":"rel-1","stage":"validation","reason":"validation_failed",
		"per_node":[{"node_id":"analytics.s","status":"failed","validation_op":"` + op + `"}]}`)
	evs, err := evidenceFromRejected(raw)
	require.NoError(t, err)
	require.Len(t, evs, 1)
	assert.Equal(t, "analytics.s", evs[0].NodeID)
	assert.Equal(t, pkg_model.RemediationSourceValidation, evs[0].Source)
}

// TestRejectionHandler_LogsARejectionWithNoNodeToClassifyAtDebug verifies that
// a rejection that yields no failed node to classify, here one whose reason
// the contract marks not healable, is acknowledged with one DEBUG line naming
// its stream, release, stage and reason, so an operator can tell why
// remediation proposed no fix.
func TestRejectionHandler_LogsARejectionWithNoNodeToClassifyAtDebug(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	h := newRejectionHandler(streams.ReleaseRejectedV1, handlers.Deps{}, logger)
	payload := `{"release_id":"rel-7","stage":"validation","reason":"upstream_build_from_prod_failed",
		"per_node":[{"node_id":"analytics.b","status":"failed","validation_op":"build_from_sql"}]}`

	require.NoError(t, h(context.Background(), goredis.XMessage{ID: "1-0", Values: map[string]any{"payload": payload}}))

	var line map[string]any
	require.NoError(t, json.Unmarshal(buf.Bytes(), &line), "exactly one log line: %s", buf.String())
	assert.Equal(t, "DEBUG", line["level"])
	assert.Equal(t, streams.ReleaseRejectedV1, line["stream"])
	assert.Equal(t, "rel-7", line["release_id"])
	assert.Equal(t, "validation", line["stage"])
	assert.Equal(t, "upstream_build_from_prod_failed", line["reason"])
}

// TestEvidenceFromRejected_UnknownReasonKeepsTodaysPath verifies that only a
// declared, non-healable reason is dropped before the stage decides: a message
// with an empty reason (an older producer, a retry replay) or a reason this
// build does not declare still yields evidence for its failed nodes.
func TestEvidenceFromRejected_UnknownReasonKeepsTodaysPath(t *testing.T) {
	for _, reason := range []string{"", "no-such-reason"} {
		t.Run("reason "+reason, func(t *testing.T) {
			raw := []byte(`{"release_id":"rel-1","stage":"validation","reason":"` + reason + `",
				"per_node":[{"node_id":"analytics.s","status":"failed","validation_op":"build_from_sql"}]}`)
			evs, err := evidenceFromRejected(raw)
			require.NoError(t, err)
			require.Len(t, evs, 1)
			assert.Equal(t, "analytics.s", evs[0].NodeID)
			assert.Equal(t, pkg_model.RemediationSourceValidation, evs[0].Source)
		})
	}
}

func TestEvidenceFromRejected_IgnoresUnknownTopLevelFields(t *testing.T) {
	raw := []byte(`{"release_id":"r","stage":"validation","reason":"validation_failed","future_field":true,
		"per_node":[{"node_id":"model.core.orders","status":"failed"}]}`)
	evs, err := evidenceFromRejected(raw)
	require.NoError(t, err)
	require.Len(t, evs, 1, "a field this binding does not model changes nothing")
}

func TestEvidenceFromRejected_DropsLegacyShadowRejection(t *testing.T) {
	// A pre-cutover fix's release check rejection carries shadow:true. Current
	// release-controller never emits one — a fix's failed release check rides
	// no release event — so it can only be a legacy backlog message, and it
	// must produce no evidence: classifying it would mint a remediation trigger
	// for a fix's release check id, which cannot be resolved.
	raw := []byte(`{"release_id":"r","stage":"validation","reason":"validation_failed","shadow":true,
		"per_node":[{"node_id":"model.core.orders","status":"failed"}]}`)
	evs, err := evidenceFromRejected(raw)
	require.NoError(t, err)
	require.Empty(t, evs, "a legacy shadow rejection is dropped, not classified")
}

// TestEvidenceFromRejected_CarriesCodeBundleURI verifies that a top-level
// code_bundle_uri on the release.rejected:v1 payload is threaded onto each
// failed node's FailureEvidence, so the remediation trigger can point the
// catalog's case base at the rejected release's code bundle.
func TestEvidenceFromRejected_CarriesCodeBundleURI(t *testing.T) {
	raw := []byte(`{"release_id":"rel-1","stage":"validation","reason":"validation_failed",
		"repo":"acme/dbt","commit_sha":"abc","code_bundle_uri":"s3://b/code-bundles/rel-1/bundle.json",
		"per_node":[{"node_id":"analytics.orders","status":"failed","dbt_log_uri":"s3://b/l.log"}]}`)
	evs, err := evidenceFromRejected(raw)
	require.NoError(t, err)
	require.Len(t, evs, 1)
	assert.Equal(t, "s3://b/code-bundles/rel-1/bundle.json", evs[0].CodeBundleURI)
}

// TestEvidenceFromRejected_CarriesChangedAncestorsWithTheirLocation pins the
// object shape of changed_ancestors. An id alone would send an upstream fix to
// wherever the PROMOTED graph places the ancestor, which for a node this
// release renamed or moved is not where the candidate declares it; the payload
// therefore carries the candidate's own path and project alongside each id.
func TestEvidenceFromRejected_CarriesChangedAncestorsWithTheirLocation(t *testing.T) {
	raw := []byte(`{
		"release_id":"r1","stage":"validation","reason":"validation_failed",
		"failing_nodes":["s.a"],"repo":"o/r","commit_sha":"abc",
		"per_node":[
			{"node_id":"s.a","status":"failed","dbt_log_uri":"s3://b/a.log",
			 "changed_ancestors":[
				{"node_id":"s.u","file_path":"models/marts/u_renamed.sql","project":"svc-b","depth":1},
				{"node_id":"s.v","file_path":"models/v.sql","project":"svc-b","depth":2}]},
			{"node_id":"s.ok","status":"ok"}
		]}`)

	got, err := evidenceFromRejected(raw)
	require.NoError(t, err)

	require.Len(t, got, 1)
	assert.Equal(t, []failure.ChangedAncestor{
		{NodeID: "s.u", FilePath: "models/marts/u_renamed.sql", Project: "svc-b", Depth: 1},
		{NodeID: "s.v", FilePath: "models/v.sql", Project: "svc-b", Depth: 2},
	}, got[0].ChangedAncestors)
}

// A validation rejection names in failing_nodes only the nodes that failed on
// the release's code. A table production lacks, which the check built from
// its own unchanged code (validation_op build_from_sql), that failed too is in
// per_node alone: no change to the release's code fixes it, so it yields no
// evidence.
func TestEvidenceFromRejected_SkipsAFailedNodeTheValidationRejectionDoesNotName(t *testing.T) {
	raw := []byte(`{"release_id":"rel-1","stage":"validation","reason":"validation_failed",
		"repo":"o/r","commit_sha":"sha","failing_nodes":["core.table_c"],
		"per_node":[
			{"node_id":"core.table_c","status":"failed","validation_op":"build_from_sql","dbt_log_uri":"s3://b/c.log"},
			{"node_id":"finance.table_b","status":"failed","validation_op":"build_from_sql","dbt_log_uri":"s3://b/b.log"}
		]}`)
	evs, err := evidenceFromRejected(raw)
	require.NoError(t, err)
	require.Len(t, evs, 1, "the upstream production lacks is never fixed")
	assert.Equal(t, "core.table_c", evs[0].NodeID)
}
