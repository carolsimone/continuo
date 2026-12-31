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
	pkgoutbox "github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/release-controller/adapters/serialization"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"github.com/carolsimone/continuo/release-controller/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// seedToParsing advances a release from Received to Parsing via
// ReceiveCandidate → AdvanceQueue → HandleCompileResult(ok).
// imageTags must have exactly one entry: {changedProject: imageTag}. Returns the deps and fakeStore.
func seedToParsing(t testing.TB, releaseID string, imageTags map[string]string) (*handlers.Deps, *fakeStore) {
	t.Helper()
	if len(imageTags) != 1 {
		t.Fatal("seedToParsing: imageTags must have exactly one entry {project: tag}")
	}
	var project, tag string
	for s, tg := range imageTags {
		project, tag = s, tg
	}
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"
	in := validRelease()
	in.Project = project
	in.ReleaseID = releaseID
	in.ImageTag = tag
	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, in))
	require.NoError(t, handlers.AdvanceQueue(context.Background(), deps))
	// Simulate the compile leg completing (Compiling → Parsing).
	require.NoError(t, handlers.HandleCompileResult(context.Background(), deps, handlers.HandleCompileResultInput{
		ReleaseID: releaseID,
		Status:    "ok",
	}))
	return deps, store
}

// seedToParsingBootstrap is seedToParsing for a bootstrap release.
// imageTags may have multiple entries when the test topology has cross-project nodes;
// only the first entry is used as the changed project, others get a production pointer beforehand.
func seedToParsingBootstrap(t *testing.T, releaseID string, imageTags map[string]string, opts ...func(*handlers.ReceiveCandidateInput)) (*handlers.Deps, *fakeStore) {
	t.Helper()
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"

	// Pick a stable "changed project" for bootstrap (use lexically-first project).
	var changedSvc, changedTag string
	for s, tg := range imageTags {
		if changedSvc == "" || s < changedSvc {
			changedSvc, changedTag = s, tg
		}
	}
	// Pre-seed other projects so AdvanceQueue can assemble the full image-tag map.
	for s, tg := range imageTags {
		if s == changedSvc {
			continue
		}
		store.SeedProductionPointer(release.NewProductionPointer(s, releaseID+"-prev", "s3://continuo/"+s+"/prev/manifest.json", release.Image{Tag: tg}, release.ManifestKindDbt, time.Unix(0, 0)))
	}

	in := validRelease()
	in.Project = changedSvc
	in.ReleaseID = releaseID
	in.ImageTag = changedTag
	in.Bootstrap = true
	for _, opt := range opts {
		opt(&in)
	}
	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, in))
	require.NoError(t, handlers.AdvanceQueue(context.Background(), deps))
	// Simulate the compile leg completing (Compiling → Parsing).
	require.NoError(t, handlers.HandleCompileResult(context.Background(), deps, handlers.HandleCompileResultInput{
		ReleaseID: releaseID,
		Status:    "ok",
	}))
	return deps, store
}

func TestHandleParsedManifest_OK_TransitionsToValidating(t *testing.T) {
	// Single-project topology avoids cross-project upstream rejection in bootstrap
	// (no prod snapshot means every cross-project upstream would be "new").
	deps, store := seedToParsing(t, "rA", map[string]string{"svc-a": "sha-a"})

	topo := release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", UpstreamUniqueIDs: []string{}},
		{UniqueID: "b", ProjectName: "svc-a", UpstreamUniqueIDs: []string{"a"}},
	}
	err := parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "rA",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "rA", topo),
	})
	require.NoError(t, err)

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusValidating, r.Status())

	validIDs := r.ValidationNodeIDs()
	assert.Contains(t, validIDs, "a")
	assert.Contains(t, validIDs, "b")

	entries := outboxEntries(store)
	require.Len(t, entries, 3) // CompileRequested + ReleaseRequested + ValidationRequested

	last := entries[2]
	assert.Equal(t, streams.ValidationRequestedV1, last.StreamName)

	var payload map[string]any
	require.NoError(t, json.Unmarshal(last.Payload, &payload))
	assert.Equal(t, "rA", payload["release_id"])
	assert.Equal(t, "validation", payload["mode"])
}

// TestHandleParsedManifest_OK_StoresCodeBundleURI verifies that handleParseOK
// persists CodeBundleURI (published by topology-controller on
// release.parsed:v1) onto the saved release on the normal
// (non-bootstrap) validating path, so it survives to be carried on
// release.promoted:v1 once validation passes.
func TestHandleParsedManifest_OK_StoresCodeBundleURI(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"svc-a": "sha-a"})

	topo := release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", UpstreamUniqueIDs: []string{}},
		{UniqueID: "b", ProjectName: "svc-a", UpstreamUniqueIDs: []string{"a"}},
	}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:     "rA",
		Status:        "ok",
		TopologyRef:   putTopology(t, deps, "rA", topo),
		CodeBundleURI: "s3://continuo/code-bundles/rA/bundle.json",
	}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusValidating, r.Status())
	assert.Equal(t, "s3://continuo/code-bundles/rA/bundle.json", r.CodeBundleURI())
}

// TestHandleParsedManifest_Bootstrap_StoresCodeBundleURI verifies that
// handleParseOK persists CodeBundleURI on the bootstrap path (promoteBootstrap),
// which skips validation entirely but still goes through the same
// r.SetCodeBundleURI call right after the artifact is read.
func TestHandleParsedManifest_Bootstrap_StoresCodeBundleURI(t *testing.T) {
	deps, store := seedToParsingBootstrap(t, "rBoot", map[string]string{"svc-a": "sha-a"})

	topo := release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", UpstreamUniqueIDs: []string{}},
	}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:     "rBoot",
		Status:        "ok",
		TopologyRef:   putTopology(t, deps, "rBoot", topo),
		CodeBundleURI: "s3://continuo/code-bundles/rBoot/bundle.json",
	}))

	r, err := store.GetRelease("rBoot")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusPromoted, r.Status())
	assert.Equal(t, "s3://continuo/code-bundles/rBoot/bundle.json", r.CodeBundleURI())
}

// The contract bundle reference and the continuo-contracts version of the parse
// are stored on the check on every path that reads an ok result: the validating
// path and the bootstrap path, which promotes at once.
func TestHandleParsedManifest_StoresTheContractBundleAndTheLibraryVersion(t *testing.T) {
	bundle := release.ContractBundleRef{
		URI:    "s3://continuo/tenants/default/topologies/%s/contracts.json.gz",
		SHA256: "9b0c4d1e7a52f3860be1d9c4a7f08e35b216d0a94c7e53f1a8b20d6e49c71f3a",
	}
	topo := release.Topology{{UniqueID: "a", ProjectName: "svc-a", UpstreamUniqueIDs: []string{}}}

	t.Run("validating", func(t *testing.T) {
		deps, store := seedToParsing(t, "rC", map[string]string{"svc-a": "sha-a"})
		ref := release.ContractBundleRef{URI: fmt.Sprintf(bundle.URI, "rC"), SHA256: bundle.SHA256}
		require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
			ReleaseID: "rC", Status: "ok", TopologyRef: putTopology(t, deps, "rC", topo),
			ContractBundle: ref, ContinuoContracts: "0.2.0",
		}))

		r, err := store.GetRelease("rC")
		require.NoError(t, err)
		assert.Equal(t, releasecheck.StatusValidating, r.Status())
		assert.Equal(t, ref, r.CandidateContractBundle())
		assert.Equal(t, "0.2.0", r.ContinuoContracts())
	})

	t.Run("bootstrap", func(t *testing.T) {
		deps, store := seedToParsingBootstrap(t, "rCB", map[string]string{"svc-a": "sha-a"})
		ref := release.ContractBundleRef{URI: fmt.Sprintf(bundle.URI, "rCB"), SHA256: bundle.SHA256}
		require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
			ReleaseID: "rCB", Status: "ok", TopologyRef: putTopology(t, deps, "rCB", topo),
			ContractBundle: ref, ContinuoContracts: "0.2.0",
		}))

		r, err := store.GetRelease("rCB")
		require.NoError(t, err)
		assert.Equal(t, releasecheck.StatusPromoted, r.Status())
		assert.Equal(t, ref, r.CandidateContractBundle())
		assert.Equal(t, "0.2.0", r.ContinuoContracts())
	})

	t.Run("a release parsed without a bundle holds none", func(t *testing.T) {
		deps, store := seedToParsing(t, "rCN", map[string]string{"svc-a": "sha-a"})
		require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
			ReleaseID: "rCN", Status: "ok", TopologyRef: putTopology(t, deps, "rCN", topo),
		}))

		r, err := store.GetRelease("rCN")
		require.NoError(t, err)
		assert.Equal(t, release.ContractBundleRef{}, r.CandidateContractBundle())
		assert.Empty(t, r.ContinuoContracts())
	})
}

// A parse that ends failed still says which library version read the contracts,
// and holds no bundle reference: topology-controller writes no bundle for a
// release it rejects.
func TestHandleParsedManifest_ARejectedParseStoresTheLibraryVersion(t *testing.T) {
	t.Run("a failed parse", func(t *testing.T) {
		deps, store := seedToParsing(t, "rF", map[string]string{"svc-a": "sha-a"})
		require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
			ReleaseID: "rF", Status: "failed", FailureKind: pkg_model.ParseFailureKindInvalidContract, Detail: "1 contract is invalid",
			ContinuoContracts: "0.2.0",
		}))

		r, err := store.GetRelease("rF")
		require.NoError(t, err)
		assert.Equal(t, releasecheck.StatusRejected, r.Status())
		assert.Equal(t, "0.2.0", r.ContinuoContracts())
		assert.Equal(t, release.ContractBundleRef{}, r.CandidateContractBundle())
	})

	t.Run("an ok result whose topology cannot be read", func(t *testing.T) {
		deps, store := seedToParsing(t, "rU", map[string]string{"svc-a": "sha-a"})
		require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
			ReleaseID: "rU", Status: "ok", ContinuoContracts: "0.2.0",
		}))

		r, err := store.GetRelease("rU")
		require.NoError(t, err)
		assert.Equal(t, releasecheck.StatusRejected, r.Status())
		assert.Equal(t, "internal_error", r.FailReason())
		assert.Equal(t, "0.2.0", r.ContinuoContracts())
	})
}

// The parse timings the result reports are stored on the check beside the
// contract bundle and the library version, on every path that reads a result:
// an ok parse that goes on to validation, a bootstrap that promotes at once, a
// failed parse and an ok result whose topology cannot be read.
func TestHandleParsedManifest_RecordsTheParseTimings(t *testing.T) {
	topo := release.Topology{{UniqueID: "a", ProjectName: "svc-a", UpstreamUniqueIDs: []string{}}}
	timings := release.NewParseTimings(4180, 1260, map[pkg_model.ContractFamily]int{"dbt": 3, "python": 2})
	wantMs := func(ms int64) *int64 { return &ms }

	t.Run("validating", func(t *testing.T) {
		deps, store := seedToParsing(t, "rT", map[string]string{"svc-a": "sha-a"})
		require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
			ReleaseID: "rT", Status: "ok", TopologyRef: putTopology(t, deps, "rT", topo), ParseTimings: timings,
		}))

		r, err := store.GetRelease("rT")
		require.NoError(t, err)
		assert.Equal(t, releasecheck.StatusValidating, r.Status())
		assert.Equal(t, wantMs(4180), r.ParseTimings().ParseMs)
		assert.Equal(t, wantMs(1260), r.ParseTimings().ContractsMs)
		assert.Equal(t, map[pkg_model.ContractFamily]int{"dbt": 3, "python": 2}, r.ParseTimings().ContractsByFamily)
	})

	t.Run("bootstrap", func(t *testing.T) {
		deps, store := seedToParsingBootstrap(t, "rTB", map[string]string{"svc-a": "sha-a"})
		require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
			ReleaseID: "rTB", Status: "ok", TopologyRef: putTopology(t, deps, "rTB", topo), ParseTimings: timings,
		}))

		r, err := store.GetRelease("rTB")
		require.NoError(t, err)
		assert.Equal(t, releasecheck.StatusPromoted, r.Status())
		assert.Equal(t, timings, r.ParseTimings())
	})

	t.Run("a failed parse keeps the durations and has no count", func(t *testing.T) {
		deps, store := seedToParsing(t, "rTF", map[string]string{"svc-a": "sha-a"})
		require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
			ReleaseID: "rTF", Status: "failed", FailureKind: pkg_model.ParseFailureKindInvalidSQL, Detail: "1 node failed to parse: a.b",
			ParseTimings: release.NewParseTimings(310, 45, nil),
		}))

		r, err := store.GetRelease("rTF")
		require.NoError(t, err)
		assert.Equal(t, releasecheck.StatusRejected, r.Status())
		assert.Equal(t, wantMs(310), r.ParseTimings().ParseMs)
		assert.Equal(t, wantMs(45), r.ParseTimings().ContractsMs)
		assert.Nil(t, r.ParseTimings().ContractsByFamily)
	})

	t.Run("an ok result whose topology cannot be read", func(t *testing.T) {
		deps, store := seedToParsing(t, "rTU", map[string]string{"svc-a": "sha-a"})
		require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
			ReleaseID: "rTU", Status: "ok", ParseTimings: timings,
		}))

		r, err := store.GetRelease("rTU")
		require.NoError(t, err)
		assert.Equal(t, "internal_error", r.FailReason())
		assert.Equal(t, timings, r.ParseTimings())
	})

	t.Run("a result that reports none leaves the check with none", func(t *testing.T) {
		deps, store := seedToParsing(t, "rTN", map[string]string{"svc-a": "sha-a"})
		require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
			ReleaseID: "rTN", Status: "ok", TopologyRef: putTopology(t, deps, "rTN", topo),
		}))

		r, err := store.GetRelease("rTN")
		require.NoError(t, err)
		assert.Equal(t, release.ParseTimings{}, r.ParseTimings())
	})
}

func TestHandleParsedManifest_Failed_RecordsTheParsingStageDuration(t *testing.T) {
	deps, _ := seedToParsing(t, "rP", map[string]string{"svc": "img"})
	spy := &stageSpy{}
	deps.Telemetry = spy
	deps.Clock.(*fakeClock).t = time.Unix(109, 0).UTC()

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "rP",
		Status:      "failed",
		FailureKind: pkg_model.ParseFailureKindInvalidSQL,
		Detail:      "1 node failed to parse: analytics.fx",
		FailedNodes: []handlers.ParsedFailedNode{{
			NodeID: "analytics.fx", Kind: pkg_model.ParseFailureKindInvalidSQL, Project: "svc",
			FilePath: "models/fx.sql", NodeType: "dbt-model", Detail: "Expecting ). Line 3, Col: 12.",
		}},
	}))

	assert.Equal(t, []stageCall{{"parsing", false, 9 * time.Second}}, spy.calls)
}

func TestHandleParsedManifest_Failed_InvalidSQL_RejectsWithParseStage(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"svc-a": "sha-a"})

	err := parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "rA",
		Status:      "failed",
		FailureKind: pkg_model.ParseFailureKindInvalidSQL,
		Detail:      "1 node failed to parse: analytics.fx",
		FailedNodes: []handlers.ParsedFailedNode{{
			NodeID: "analytics.fx", Kind: pkg_model.ParseFailureKindInvalidSQL, Project: "svc-a",
			FilePath: "models/fx.sql", NodeType: "dbt-model", Detail: "Expecting ). Line 3, Col: 12.",
		}},
	})
	require.NoError(t, err)

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, "invalid_sql", r.FailReason())
	assert.Equal(t, "1 node failed to parse: analytics.fx", r.FailDetail())
	assert.Equal(t, []string{"analytics.fx"}, r.FailingNodes())
	require.Len(t, r.PerNodeResults(), 1)
	// The parse leg has no log to point a reader at, so the parser's own
	// diagnostic — line and column included — is persisted on the per-node
	// result, which is what GET /releases/{id} exposes.
	assert.Equal(t, releasecheck.NodeValidationResult{
		Stage: "parse", NodeID: "analytics.fx", Status: "failed", FilePath: "models/fx.sql", NodeType: "dbt-model",
		Detail: "Expecting ). Line 3, Col: 12.",
	}, r.PerNodeResults()[0])

	entries := outboxEntries(store)
	require.Len(t, entries, 4) // CompileRequested + ReleaseRequested + ReleaseRejected + ReleaseCheckFinished
	assert.Equal(t, streams.ReleaseRejectedV1, entries[2].StreamName)
	var payload map[string]any
	require.NoError(t, json.Unmarshal(entries[2].Payload, &payload))
	assert.Equal(t, "parse", payload["stage"])
	assert.Equal(t, "invalid_sql", payload["reason"])
	assert.Equal(t, "acme/demo", payload["repo"]) // seedToParsing receives the candidate with this repo
	assert.Equal(t, "deadbeef", payload["commit_sha"])
	_, hasErrorClass := payload["error_class"]
	assert.False(t, hasErrorClass, "error_class has no reader and must not be emitted")
	perNode := payload["per_node"].([]any)
	require.Len(t, perNode, 1)
	assert.Equal(t, map[string]any{
		"node_id": "analytics.fx", "status": "failed", "kind": "invalid_sql",
		"detail": "Expecting ). Line 3, Col: 12.", "file_path": "models/fx.sql",
		"project": "svc-a", "node_type": "dbt-model",
	}, perNode[0])
	assert.JSONEq(t, string(entries[2].Payload), string(r.RejectionPayload()), "the stored rejection must be the emitted payload")
	assert.Equal(t, "rejected", outcomeOf(t, entries[3]))
}

func TestHandleParsedManifest_Failed_ReasonPerKind(t *testing.T) {
	cases := map[pkg_model.ParseFailureKind]string{
		pkg_model.ParseFailureKindInvalidSQL:           "invalid_sql",
		pkg_model.ParseFailureKindUnqualifiedReference: "unqualified_reference",
		pkg_model.ParseFailureKindInvalidContract:      "invalid_contract",
		pkg_model.ParseFailureKindInvalidArtifact:      "invalid_artifact",
		pkg_model.ParseFailureKindInternal:             "internal_error",
	}
	require.Len(t, cases, len(pkg_model.ParseFailureKinds()), "every contract kind needs a reason")
	for kind, want := range cases {
		deps, store := seedToParsing(t, "r-"+string(kind), map[string]string{"svc-a": "sha-a"})
		err := parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
			ReleaseID: "r-" + string(kind), Status: "failed", FailureKind: kind, Detail: "d",
		})
		require.NoError(t, err)
		r, err := store.GetRelease("r-" + string(kind))
		require.NoError(t, err)
		assert.Equal(t, want, r.FailReason(), "kind %s", kind)
		assert.Empty(t, r.PerNodeResults(), "no failed nodes → no stage results")
		rejected := findEntry(t, store, streams.ReleaseRejectedV1)
		var payload map[string]any
		require.NoError(t, json.Unmarshal(rejected.Payload, &payload))
		assert.Equal(t, "parse", payload["stage"])
		assert.Equal(t, want, payload["reason"])
		assert.Equal(t, []any{}, payload["per_node"])
	}
}

// A healable parse kind that names no failed node rejects the release and
// warns: the remediation classifier works per node, so with no failed nodes
// nothing downstream has a fix target and the operator gets no fix for a
// reason that otherwise offers one. The unhealable kinds carry no nodes by
// design and must stay silent.
func TestHandleParsedManifest_Failed_HealableKindWithoutNodesWarns(t *testing.T) {
	for kind, wantWarn := range map[pkg_model.ParseFailureKind]bool{
		pkg_model.ParseFailureKindInvalidSQL:           true,
		pkg_model.ParseFailureKindUnqualifiedReference: true,
		pkg_model.ParseFailureKindInvalidContract:      false,
		pkg_model.ParseFailureKindInvalidArtifact:      false,
		pkg_model.ParseFailureKindInternal:             false,
	} {
		releaseID := "r-nonodes-" + string(kind)
		deps, store := seedToParsing(t, releaseID, map[string]string{"svc-a": "sha-a"})
		var logBuf bytes.Buffer
		deps.Logger = slog.New(slog.NewTextHandler(&logBuf, nil))

		require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
			ReleaseID: releaseID, Status: "failed", FailureKind: kind, Detail: "d",
		}))

		r, err := store.GetRelease(releaseID)
		require.NoError(t, err)
		require.Equal(t, releasecheck.StatusRejected, r.Status(), "kind %s still rejects the release", kind)

		const warn = "release rejected without a remediation trigger"
		if wantWarn {
			assert.Contains(t, logBuf.String(), warn,
				"a healable kind with no failed nodes must warn; kind %s", kind)
			assert.Contains(t, logBuf.String(), string(kind),
				"the warning must name the kind it fired for; kind %s", kind)
			continue
		}
		assert.NotContains(t, logBuf.String(), warn,
			"an unhealable kind carries no nodes by design; kind %s must not warn", kind)
	}
}

// TestReleaseRejected_NeverCarriesErrorClass covers every rejection site this
// file can reach — the parse leg, duplicate_table, and
// unbuildable_cross_project_upstream — table-driven over one release.rejected:v1
// scenario per site, reusing the same seeding helper and topologies the
// site's own dedicated test uses. The compile and seed-build legs are
// asserted the same way in handle_compile_result_test.go and
// handle_seed_build_result_test.go.
func TestReleaseRejected_NeverCarriesErrorClass(t *testing.T) {
	cases := []struct {
		name string
		seed func(t *testing.T) *fakeStore
	}{
		{"parse failure", func(t *testing.T) *fakeStore {
			deps, store := seedToParsing(t, "rX", map[string]string{"svc-a": "sha-a"})
			require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
				ReleaseID: "rX", Status: "failed", FailureKind: pkg_model.ParseFailureKindInternal, Detail: "boom",
			}))
			return store
		}},
		{"duplicate_table", func(t *testing.T) *fakeStore {
			deps, store := seedToParsing(t, "rA", map[string]string{"marketing": "sha-m"})
			require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
				ReleaseID:     "rA",
				Status:        "ok",
				CodeBundleURI: "s3://continuo/code-bundles/rA/bundle.json",
				TopologyRef:   putTopology(t, deps, "rA", duplicateOrdersTopology()),
			}))
			return store
		}},
		{"unbuildable_cross_project_upstream", func(t *testing.T) *fakeStore {
			deps, store := seedToParsing(t, "rA", map[string]string{"svc-a": "sha-a"})
			require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
				ReleaseID:   "rA",
				Status:      "ok",
				TopologyRef: putTopology(t, deps, "rA", unbuildableUpstreamTopology()),
			}))
			return store
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := tc.seed(t)
			entry := findEntry(t, store, streams.ReleaseRejectedV1)
			var payload map[string]any
			require.NoError(t, json.Unmarshal(entry.Payload, &payload))
			_, has := payload["error_class"]
			assert.False(t, has, "error_class must not be emitted")
		})
	}
}

// seedToParsingFix mirrors seedToParsing but seeds a fix's release
// check, so a rejection emitted from the parsing leg can be asserted to carry
// the wire flag true — the signal remediation uses to avoid re-triggering
// itself on a failed fix's release check.
func seedToParsingFix(t *testing.T, releaseID string, imageTags map[string]string) (*handlers.Deps, *fakeStore) {
	t.Helper()
	return seedToParsingFixWithOverlay(t, releaseID, imageTags, "")
}

// seedToParsingFixWithOverlay is seedToParsingFix for a
// fix's release check that carries a source overlay: the S3 tarball of proposed
// source files the check's dbt Jobs lay over the checked-in project before
// running. An empty overlayURI registers the fix's release check without one.
func seedToParsingFixWithOverlay(t *testing.T, releaseID string, imageTags map[string]string, overlayURI string) (*handlers.Deps, *fakeStore) {
	t.Helper()
	if len(imageTags) != 1 {
		t.Fatal("seedToParsingFix: imageTags must have exactly one entry {project: tag}")
	}
	var project, tag string
	for s, tg := range imageTags {
		project, tag = s, tg
	}
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"
	store.SeedRelease(releasecheck.NewFix(releaseID, project, release.Image{Tag: tag}, "", 1, 1, overlayURI, release.ManifestKindDbt, deps.Clock.Now()))
	require.NoError(t, handlers.AdvanceQueue(context.Background(), deps))
	require.NoError(t, handlers.HandleCompileResult(context.Background(), deps, handlers.HandleCompileResultInput{
		ReleaseID: releaseID,
		Status:    "ok",
	}))
	return deps, store
}

// TestHandleParsedManifest_Failed_Fix_NoReleaseRejected_FinishedEmitted
// verifies that a fix's parse failure ends the check at Failed and
// emits no release.rejected:v1 at all (a fix's release check failure is never a
// release rejection — Global Constraint), so remediation cannot mistake it
// for a rejected candidate and re-trigger itself; the failure travels on
// release_check.finished:v1 alone.
func TestHandleParsedManifest_Failed_Fix_NoReleaseRejected_FinishedEmitted(t *testing.T) {
	deps, store := seedToParsingFix(t, "rVerify", map[string]string{"svc-a": "sha-a"})

	err := parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "rVerify",
		Status:      "failed",
		FailureKind: pkg_model.ParseFailureKindInvalidSQL,
		Detail:      "ref('missing') unresolved in service_1.table_a",
	})
	require.NoError(t, err)

	r, err := store.GetRelease("rVerify")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusFailed, r.Status())

	for _, e := range outboxEntries(store) {
		assert.NotEqual(t, streams.ReleaseRejectedV1, e.StreamName,
			"a fix's parse failure must not be reported as a release rejection")
	}
	assert.Equal(t, "failed", outcomeOf(t, findEntry(t, store, streams.ReleaseCheckFinishedV1)))
}

// TestHandleParsedManifest_OK_ValidationRequestedCarriesPerNodeFields asserts
// per-node fields are forwarded correctly in the outbound event. When the
// topology contains a new dbt-seed (no prod snapshot → in the changed-closure),
// B5 routing applies: the release routes to seed_building and
// seed.build.requested:v1 is emitted instead of validation.requested:v1. The
// seed node's per-node fields (unique_id, project_name, node_type, schema_name,
// table_name, image_tag) must appear in the "seeds" array.
//
// Note: the dbt-model node "a" is also new (no prod snapshot), but it is NOT a
// seed, so it does not appear in seed.build.requested. The model node will
// appear in validation.requested once seed.build.completed is handled (B6).
func TestHandleParsedManifest_OK_ValidationRequestedCarriesPerNodeFields(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{
		"svc-a": "sha-a",
	})

	topo := release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", NodeType: "dbt-model", SchemaName: "schema_a", TableName: "table_a", ImageTag: "sha-a"},
		{UniqueID: "b", ProjectName: "svc-a", NodeType: "dbt-seed", SchemaName: "schema_b", TableName: "table_b", UpstreamUniqueIDs: []string{"a"}, ImageTag: "sha-a"},
	}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "rA",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "rA", topo),
	}))

	// B5: a new dbt-seed routes to seed_building, not validating.
	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusSeedBuilding, r.Status())

	// seed.build.requested:v1 must be emitted; validation.requested must not.
	entries := outboxEntries(store)
	require.Len(t, entries, 3) // CompileRequested + ReleaseRequested + SeedBuildRequested
	require.Equal(t, streams.SeedBuildRequestedV1, entries[2].StreamName)

	var payload struct {
		ReleaseID string `json:"release_id"`
		Mode      string `json:"mode"`
		Seeds     []struct {
			UniqueID    string `json:"unique_id"`
			ProjectName string `json:"project_name"`
			NodeType    string `json:"node_type"`
			SchemaName  string `json:"schema_name"`
			TableName   string `json:"table_name"`
			ImageTag    string `json:"image_tag"`
		} `json:"seeds"`
	}
	require.NoError(t, json.Unmarshal(entries[2].Payload, &payload))

	assert.Equal(t, "rA", payload.ReleaseID)
	assert.Equal(t, "seed_build", payload.Mode)
	require.Len(t, payload.Seeds, 1, "only the seed node appears (model node is not a seed)")

	b := payload.Seeds[0]
	assert.Equal(t, "b", b.UniqueID)
	assert.Equal(t, "svc-a", b.ProjectName)
	assert.Equal(t, "dbt-seed", b.NodeType, "node_type is forwarded from the candidate topology")
	assert.Equal(t, "schema_b", b.SchemaName)
	assert.Equal(t, "table_b", b.TableName)
	assert.Equal(t, "sha-a", b.ImageTag, "b is in svc-a so it gets svc-a's image tag")
}

// TestHandleParsedManifest_OK_DerivesChangedSetFromContentHashDiff seeds a
// live release with known hashes, then submits a candidate where one
// existing node's hash changed and one node is new. The validation closure must
// contain the changed node, the new node, and the downstream of the changed
// node — but not an unchanged node that is neither.
func TestHandleParsedManifest_OK_DerivesChangedSetFromContentHashDiff(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"svc-a": "sha-a"})

	// Prod: a (hash h_a), b (hash h_b, downstream of a), c (hash h_c, isolated).
	seedProd(t, deps, store, "prev", release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", ContentHash: "h_a"},
		{UniqueID: "b", ProjectName: "svc-a", ContentHash: "h_b", UpstreamUniqueIDs: []string{"a"}},
		{UniqueID: "c", ProjectName: "svc-a", ContentHash: "h_c"},
	}, time.Unix(50, 0).UTC())

	// Candidate: a unchanged, b changed (h_b2), c unchanged, d new (downstream of c).
	topo := release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", ContentHash: "h_a"},
		{UniqueID: "b", ProjectName: "svc-a", ContentHash: "h_b2", UpstreamUniqueIDs: []string{"a"}},
		{UniqueID: "c", ProjectName: "svc-a", ContentHash: "h_c"},
		{UniqueID: "d", ProjectName: "svc-a", ContentHash: "h_d", UpstreamUniqueIDs: []string{"c"}},
	}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "rA",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "rA", topo),
	}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	validIDs := r.ValidationNodeIDs()

	assert.Contains(t, validIDs, "b", "b's hash changed -> seed")
	assert.Contains(t, validIDs, "d", "d is new -> seed")
	assert.Contains(t, validIDs, "a", "a is an intra-project ancestor of changed b -> pulled into build set so its ref()s resolve in the candidate schema")
	assert.Contains(t, validIDs, "c", "c is an intra-project ancestor of new node d -> pulled into build set so d's ref()s resolve in the candidate schema")

	// defer_state_uri is no longer emitted in validation.requested:v1.
	var rawPayload map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(findEntry(t, store, streams.ValidationRequestedV1).Payload, &rawPayload))
	_, hasDeferURI := rawPayload["defer_state_uri"]
	assert.False(t, hasDeferURI, "defer_state_uri must not appear in validation.requested:v1")
}

// unknownExternalProbeNode is the node topology-controller writes for a table a
// reader names and no node builds.
func unknownExternalProbeNode() release.Node {
	return release.Node{
		UniqueID: "raw.external_probe", SchemaName: "raw", TableName: "external_probe",
		ResolvedRelationID: "raw.external_probe", NodeType: "unknown-external",
		UpstreamUniqueIDs: []string{},
	}
}

// TestHandleParsedManifest_UnknownExternalUpstreamIsNotValidated pins that an unknown-external
// table a changed reader names is not part of the validation request: nothing
// builds it, so it is neither built from production nor built from SQL, and
// the reader is the only node validated.
func TestHandleParsedManifest_UnknownExternalUpstreamIsNotValidated(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"svc-a": "sha-a"})
	seedProd(t, deps, store, "prev", release.Topology{
		{UniqueID: "a.m", ProjectName: "svc-a", NodeType: "dbt-model", ContentHash: "h1", UpstreamUniqueIDs: []string{}},
	}, time.Unix(50, 0).UTC())

	topo := release.Topology{
		unknownExternalProbeNode(),
		{UniqueID: "a.m", SchemaName: "a", TableName: "m", ResolvedRelationID: "a.m", ProjectName: "svc-a", NodeType: "dbt-model",
			ContentHash: "h2", UpstreamUniqueIDs: []string{"raw.external_probe"}},
	}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "rA",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "rA", topo),
	}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusValidating, r.Status())
	assert.Equal(t, []string{"a.m"}, r.ValidationNodeIDs())

	nodes := decodeValidationRequestedNodes(t, store)
	require.Len(t, nodes, 1)
	assert.Equal(t, "a.m", nodes[0]["unique_id"])
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromSQL), nodes[0]["validation_op"])
	assert.Empty(t, nodes[0]["upstream_node_ids"], "the unknown-external edge gates nothing")
	for _, n := range nodes {
		assert.NotEqual(t, "unknown-external", n["node_type"])
	}
	var raw map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(findEntry(t, store, streams.ValidationRequestedV1).Payload, &raw))
	var order []string
	require.NoError(t, json.Unmarshal(raw["node_ids_in_order"], &order))
	assert.Equal(t, []string{"a.m"}, order)
}

// TestHandleParsedManifest_ATableANodeStartsBuildingIsValidated pins the move
// from an unknown-external table to a built one: production holds raw.x as an unknown-external
// node read by a.m, the candidate builds raw.x, so raw.x is a new node with
// content, is built from its SQL together with its reader, and no unknown-external node
// is part of the request.
func TestHandleParsedManifest_ATableANodeStartsBuildingIsValidated(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"svc-a": "sha-a"})
	seedProd(t, deps, store, "prev", release.Topology{
		{UniqueID: "raw.x", SchemaName: "raw", TableName: "x", ResolvedRelationID: "raw.x", NodeType: "unknown-external", UpstreamUniqueIDs: []string{}},
		{UniqueID: "a.m", ProjectName: "svc-a", NodeType: "dbt-model", ContentHash: "h1", UpstreamUniqueIDs: []string{"raw.x"}},
	}, time.Unix(50, 0).UTC())

	topo := release.Topology{
		{UniqueID: "raw.x", SchemaName: "raw", TableName: "x", ResolvedRelationID: "raw.x", ProjectName: "svc-a", NodeType: "dbt-model",
			ContentHash: "h2", UpstreamUniqueIDs: []string{}},
		{UniqueID: "a.m", SchemaName: "a", TableName: "m", ResolvedRelationID: "a.m", ProjectName: "svc-a", NodeType: "dbt-model",
			ContentHash: "h1", UpstreamUniqueIDs: []string{"raw.x"}},
	}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "rA",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "rA", topo),
	}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusValidating, r.Status())

	nodes := decodeValidationRequestedNodes(t, store)
	byID := indexNodesByUniqueID(t, nodes)
	require.Len(t, byID, 2)
	for _, id := range []string{"raw.x", "a.m"} {
		require.Contains(t, byID, id)
		assert.Equal(t, string(pkg_model.ValidationOpBuildFromSQL), byID[id]["validation_op"], id)
	}
	for _, n := range nodes {
		assert.NotEqual(t, "unknown-external", n["node_type"])
	}
}

// TestHandleParsedManifest_UnknownExternalNodeAloneIsNothingToValidate pins the first
// release that carries an unknown-external node: its reader is unchanged and the
// unknown-external node is new, yet nothing is validated. The release promotes at once,
// the promoted topology still holds the unknown-external node, and the promotion names
// no changed node.
func TestHandleParsedManifest_UnknownExternalNodeAloneIsNothingToValidate(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"svc-a": "sha-a"})
	reader := release.Node{UniqueID: "a.m", ProjectName: "svc-a", NodeType: "dbt-model", ContentHash: "h1", UpstreamUniqueIDs: []string{}}
	seedProd(t, deps, store, "prev", release.Topology{reader}, time.Unix(50, 0).UTC())

	reader.UpstreamUniqueIDs = []string{"raw.external_probe"}
	topo := release.Topology{unknownExternalProbeNode(), reader}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "rA",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "rA", topo),
	}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusPromoted, r.Status(), "nothing to validate -> promote directly")
	for _, e := range outboxEntries(store) {
		assert.NotEqual(t, streams.ValidationRequestedV1, e.StreamName)
		assert.NotEqual(t, streams.SeedBuildRequestedV1, e.StreamName)
	}

	var promoted map[string]any
	require.NoError(t, json.Unmarshal(findEntry(t, store, streams.ReleasePromotedV1).Payload, &promoted))
	assert.Empty(t, promoted["changed_node_ids"], "an unknown-external node is never a changed node")

	live := store.GetLiveRelease()
	assert.Equal(t, "rA", live.ReleaseID())
	prodTopo, err := deps.Topologies.Load(context.Background(), live.Topology())
	require.NoError(t, err)
	assert.Equal(t, byID(topo), byID(prodTopo), "the unknown-external node stays in the live release")
}

// TestHandleParsedManifest_UnknownExternalNodeIsNotADuplicateOfABuiltTable pins that
// the duplicate-table gate skips an unknown-external node: a node that resolves to the
// unknown-external node's table does not reject the release.
func TestHandleParsedManifest_UnknownExternalNodeIsNotADuplicateOfABuiltTable(t *testing.T) {
	deps, store := seedToParsingBootstrap(t, "rA", map[string]string{"svc-a": "sha-a"})

	topo := release.Topology{
		unknownExternalProbeNode(),
		{UniqueID: "a.m", SchemaName: "a", TableName: "m", ResolvedRelationID: "raw.external_probe", ProjectName: "svc-a", NodeType: "dbt-model",
			ContentHash: "h", UpstreamUniqueIDs: []string{}},
	}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "rA",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "rA", topo),
	}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusPromoted, r.Status(), "a bootstrap release carrying an unknown-external node promotes")
}

func byID(topo release.Topology) map[string]release.Node {
	out := make(map[string]release.Node, len(topo))
	for _, n := range topo {
		out[n.UniqueID] = n
	}
	return out
}

// findEntry returns the single outbox entry on the given stream, failing if
// there is not exactly one.
func findEntry(t *testing.T, store *fakeStore, stream string) *pkgoutbox.Entry {
	t.Helper()
	var match *pkgoutbox.Entry
	for _, e := range outboxEntries(store) {
		if e.StreamName == stream {
			require.Nil(t, match, "expected exactly one %s entry", stream)
			match = e
		}
	}
	require.NotNil(t, match, "no %s outbox entry written", stream)
	return match
}

// TestHandleParsedManifest_OK_ChangedNodePullsDownstream confirms a changed
// node drags its downstream descendants into the validation closure even when
// the downstream node's own hash is unchanged.
func TestHandleParsedManifest_OK_ChangedNodePullsDownstream(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"svc-a": "sha-a"})

	seedProd(t, deps, store, "prev", release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", ContentHash: "h_a"},
		{UniqueID: "b", ProjectName: "svc-a", ContentHash: "h_b", UpstreamUniqueIDs: []string{"a"}},
	}, time.Unix(50, 0).UTC())

	// a changed, b unchanged but downstream of a.
	topo := release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", ContentHash: "h_a2"},
		{UniqueID: "b", ProjectName: "svc-a", ContentHash: "h_b", UpstreamUniqueIDs: []string{"a"}},
	}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "rA",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "rA", topo),
	}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	validIDs := r.ValidationNodeIDs()
	assert.Contains(t, validIDs, "a")
	assert.Contains(t, validIDs, "b", "downstream of changed a is pulled in")
}

// TestHandleParsedManifest_OK_BootstrapValidatesAllNodes confirms that with no
// live release, every candidate node is treated as new -> validate-all.
func TestHandleParsedManifest_OK_BootstrapValidatesAllNodes(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"svc-a": "sha-a"})

	topo := release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", ContentHash: "h_a"},
		{UniqueID: "b", ProjectName: "svc-a", ContentHash: "h_b", UpstreamUniqueIDs: []string{"a"}},
		{UniqueID: "c", ProjectName: "svc-a", ContentHash: "h_c"},
	}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "rA",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "rA", topo),
	}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	validIDs := r.ValidationNodeIDs()
	assert.ElementsMatch(t, []string{"a", "b", "c"}, validIDs, "bootstrap validates every node")
}

// A candidate whose nodes all match prod (same hashes, no new nodes) has nothing
// to validate. The handler must promote directly — NOT emit an empty
// validation.requested, which execution-controller rejects as a permanent parse
// error, leaving no validation.completed and blocking the queue forever.
func TestHandleParsedManifest_OK_NothingToValidate_PromotesDirectly(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"svc-a": "sha-a"})
	seedProd(t, deps, store, "prev", release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", ContentHash: "h_a"},
		{UniqueID: "b", ProjectName: "svc-a", ContentHash: "h_b", UpstreamUniqueIDs: []string{"a"}},
	}, time.Unix(50, 0).UTC())

	topo := release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", ContentHash: "h_a"},
		{UniqueID: "b", ProjectName: "svc-a", ContentHash: "h_b", UpstreamUniqueIDs: []string{"a"}},
	}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:     "rA",
		Status:        "ok",
		TopologyRef:   putTopology(t, deps, "rA", topo),
		CodeBundleURI: "s3://continuo/code-bundles/rA/bundle.json",
	}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusPromoted, r.Status(), "nothing to validate -> promote directly")

	entries := outboxEntries(store)
	for _, e := range entries {
		assert.NotEqual(t, streams.ValidationRequestedV1, e.StreamName, "must not emit an empty validation request")
	}
	promoted := findEntry(t, store, streams.ReleasePromotedV1)

	var payload map[string]any
	require.NoError(t, json.Unmarshal(promoted.Payload, &payload))
	assert.Equal(t, "s3://continuo/code-bundles/rA/bundle.json", payload["code_bundle_uri"],
		"empty-diff promote-direct path must carry code_bundle_uri")
	assert.Equal(t, false, payload["bootstrap"], "non-bootstrap release must carry bootstrap=false")

	live := store.GetLiveRelease()
	assert.Equal(t, "rA", live.ReleaseID(), "the live release advanced to this release")

	assert.Equal(t, "promoted", outcomeOf(t, findEntry(t, store, streams.ReleaseCheckFinishedV1)))
}

// A fix's release check exists only to find out whether a proposed fix survives
// every leg, and its terminal "passed" status is what a human is
// shown as proof before being asked to merge that fix. What that proof
// requires depends on WHY the validation set is empty.
//
// A candidate whose nodes all match production has nothing to validate
// because it IS production's code — the passed, promoted baseline — so the
// fix is proven by identity with it. The fix's release check takes the same trivial
// pass a candidate release does and ends "passed" without touching prod. This
// is the shape of a fix that restores a compile-broken model to its promoted
// content: the fix's release check already proved the fix by compiling it, and
// there is nothing left to measure.
//
// A candidate that declares no node at all measured nothing and can prove
// nothing, so it fails instead — the outcome agent-remediation's gate poller
// already records as a failed try.
//
// The last subtest is the control: the same empty validation set on a
// candidate release must still promote directly, since emitting an empty
// validation request would block the release queue forever.
func TestHandleParsedManifest_OK_NothingToValidate_Fix(t *testing.T) {
	unchangedTopo := func() release.Topology {
		return release.Topology{
			{UniqueID: "a", ProjectName: "svc-a", ContentHash: "h_a"},
			{UniqueID: "b", ProjectName: "svc-a", ContentHash: "h_b", UpstreamUniqueIDs: []string{"a"}},
		}
	}

	t.Run("a fix's release check whose candidate matches production ends passed", func(t *testing.T) {
		deps, store := seedToParsingFix(t, "rVerify", map[string]string{"svc-a": "sha-a"})
		seedProd(t, deps, store, "prev", unchangedTopo(), time.Unix(50, 0).UTC())

		require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
			ReleaseID:   "rVerify",
			Status:      "ok",
			TopologyRef: putTopology(t, deps, "rVerify", unchangedTopo()),
		}))

		r, err := store.GetRelease("rVerify")
		require.NoError(t, err)
		assert.Equal(t, releasecheck.StatusPassed, r.Status(),
			"a candidate identical to production is production's passed code, so the fix it carries is proven")
		assert.Empty(t, r.FailReason())
		assert.Equal(t, 2, r.CandidateTopologyRef().NodeCount,
			"the parsed topology is persisted, so the release reports its real node count")
		assert.Empty(t, r.ValidationNodeIDs(), "nothing was sent to the validation leg")

		for _, e := range outboxEntries(store) {
			assert.NotEqual(t, streams.ValidationRequestedV1, e.StreamName, "must not emit an empty validation request")
			assert.NotEqual(t, streams.ReleasePromotedV1, e.StreamName, "a fix's release check never promotes")
			assert.NotEqual(t, streams.ReleaseRejectedV1, e.StreamName, "a proven fix must not be reported as a failed try")
		}

		assert.Equal(t, "prev", store.GetLiveRelease().ReleaseID(),
			"a fix's passed release check must not advance the live release")
		assert.Equal(t, "passed", outcomeOf(t, findEntry(t, store, streams.ReleaseCheckFinishedV1)))
	})

	t.Run("a fix's release check with an empty candidate topology fails instead of reported verified", func(t *testing.T) {
		deps, store := seedToParsingFix(t, "rVerify", map[string]string{"svc-a": "sha-a"})
		seedProd(t, deps, store, "prev", unchangedTopo(), time.Unix(50, 0).UTC())

		require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
			ReleaseID:   "rVerify",
			Status:      "ok",
			TopologyRef: putTopology(t, deps, "rVerify", release.Topology{}),
		}))

		r, err := store.GetRelease("rVerify")
		require.NoError(t, err)
		assert.Equal(t, releasecheck.StatusFailed, r.Status(),
			"a fix's release check that declares no node measured nothing and must not end in a status that means the fix is verified")
		assert.Equal(t, "nothing_to_validate", r.FailReason())
		assert.NotEmpty(t, r.FailDetail(), "the rejection must explain itself to an operator")

		for _, e := range outboxEntries(store) {
			assert.NotEqual(t, streams.ValidationRequestedV1, e.StreamName, "must not emit an empty validation request")
			assert.NotEqual(t, streams.ReleasePromotedV1, e.StreamName, "a fix's release check never promotes")
			assert.NotEqual(t, streams.ReleaseRejectedV1, e.StreamName,
				"a fix's failure is never a release rejection")
		}

		assert.Equal(t, "prev", store.GetLiveRelease().ReleaseID(),
			"a fix's failed release check must not advance the live release")
		assert.Equal(t, "failed", outcomeOf(t, findEntry(t, store, streams.ReleaseCheckFinishedV1)))
	})

	t.Run("candidate release with the same empty validation set still promotes", func(t *testing.T) {
		deps, store := seedToParsing(t, "rA", map[string]string{"svc-a": "sha-a"})
		seedProd(t, deps, store, "prev", unchangedTopo(), time.Unix(50, 0).UTC())

		require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
			ReleaseID:   "rA",
			Status:      "ok",
			TopologyRef: putTopology(t, deps, "rA", unchangedTopo()),
		}))

		r, err := store.GetRelease("rA")
		require.NoError(t, err)
		assert.Equal(t, releasecheck.StatusPromoted, r.Status(),
			"the empty-set trivial pass must be unchanged for a normal release")

		assert.NotNil(t, findEntry(t, store, streams.ReleasePromotedV1), "promotes directly")
		assert.Equal(t, "rA", store.GetLiveRelease().ReleaseID(), "the live release advanced to this release")
	})
}

// unbuildableUpstreamTopology returns a single-node candidate topology whose
// node references an upstream, "ghost_upstream", that does not appear
// anywhere in the candidate topology — a dangling reference that cannot be
// built into the candidate schema.
func unbuildableUpstreamTopology() release.Topology {
	return release.Topology{
		{UniqueID: "a2", ProjectName: "svc-a", ContentHash: "h_a2", UpstreamUniqueIDs: []string{"ghost_upstream"}},
	}
}

// TestHandleParseOK_RejectsUnbuildableCrossProjectUpstream verifies that a
// candidate where a changed node references an upstream that is absent from the
// candidate topology entirely is rejected early with reason
// "unbuildable_cross_project_upstream" and no validation.requested:v1 event is
// emitted. A cross-project upstream that IS present in the candidate topology
// is buildable and must NOT trigger rejection.
func TestHandleParseOK_RejectsUnbuildableCrossProjectUpstream(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"svc-a": "sha-a"})

	err := parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "rA",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "rA", unbuildableUpstreamTopology()),
	})
	require.NoError(t, err, "handler must return nil (graceful rejection, not an infrastructure error)")

	r, rErr := store.GetRelease("rA")
	require.NoError(t, rErr)
	assert.Equal(t, releasecheck.StatusRejected, r.Status(), "release must be Rejected")
	assert.Equal(t, "unbuildable_cross_project_upstream", r.FailReason())

	entries := outboxEntries(store)
	var rejectedEntry *pkgoutbox.Entry
	for _, e := range entries {
		assert.NotEqual(t, streams.ValidationRequestedV1, e.StreamName, "must NOT emit validation.requested:v1")
		if e.StreamName == streams.ReleaseRejectedV1 {
			rejectedEntry = e
		}
	}
	require.NotNil(t, rejectedEntry, "release.rejected:v1 outbox entry must be created")

	var payload map[string]any
	require.NoError(t, json.Unmarshal(rejectedEntry.Payload, &payload))
	assert.Equal(t, "unbuildable_cross_project_upstream", payload["reason"])
	assert.Equal(t, "rA", payload["release_id"])
	_, hasErrorClass := payload["error_class"]
	assert.False(t, hasErrorClass, "error_class has no reader and must not be emitted")
	assert.Equal(t, "rejected", outcomeOf(t, findEntry(t, store, streams.ReleaseCheckFinishedV1)))
}

// TestHandleParseOK_RejectsUnbuildableUpstreamOnDownstreamNode proves the guard
// covers the WHOLE validation build set, not just the changed seeds. A
// non-changed downstream node dragged into the closure, whose own upstream is
// absent from the candidate topology, must reject the release early rather than
// fail its dbt --empty job at runtime on a missing relation.
func TestHandleParseOK_RejectsUnbuildableUpstreamOnDownstreamNode(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"svc-a": "sha-a"})

	// Seed prod with c2 (unchanged hash) so only c1 is in the changed set. c2 is a
	// downstream of c1 (so it is pulled into the validation closure), and c2
	// references "ghost_upstream", which is absent from the candidate topology.
	seedProd(t, deps, store, "prev", release.Topology{
		{UniqueID: "c2", ProjectName: "svc-a", ContentHash: "h_c2"},
	}, time.Unix(50, 0).UTC())

	topo := release.Topology{
		{UniqueID: "c1", ProjectName: "svc-a", ContentHash: "h_c1_new"},
		{UniqueID: "c2", ProjectName: "svc-a", ContentHash: "h_c2", UpstreamUniqueIDs: []string{"c1", "ghost_upstream"}},
	}
	err := parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "rA",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "rA", topo),
	})
	require.NoError(t, err)

	r, rErr := store.GetRelease("rA")
	require.NoError(t, rErr)
	assert.Equal(t, releasecheck.StatusRejected, r.Status(),
		"a downstream node with an unbuildable upstream must reject the whole release")
	assert.Equal(t, "unbuildable_cross_project_upstream", r.FailReason())
}

// TestHandleParseOK_CrossProjectUpstreamInCandidatePromotes verifies that a
// changed node with a cross-project upstream that IS present in the candidate
// topology is NOT rejected. Under self-contained validation the upstream is
// built into the candidate schema, so the reference is resolvable.
func TestHandleParseOK_CrossProjectUpstreamInCandidatePromotes(t *testing.T) {
	// svc-a is the changed project. svc-b has a pre-existing production pointer
	// so AdvanceQueue assembles both image tags. Seed svc-b's production pointer BEFORE AdvanceQueue.
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"
	store.SeedProductionPointer(release.NewProductionPointer("svc-b", "prev", "s3://continuo/tenants/default/projects/svc-b/prev/manifest.json", release.Image{Tag: "sha-b"}, release.ManifestKindDbt, time.Unix(0, 0)))
	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, validRelease()))
	require.NoError(t, handlers.AdvanceQueue(context.Background(), deps))
	// Simulate the compile leg completing (Compiling → Parsing).
	require.NoError(t, handlers.HandleCompileResult(context.Background(), deps, handlers.HandleCompileResultInput{
		ReleaseID: "rA", Status: "ok",
	}))

	// a2 (svc-a) is new and depends on b_up (svc-b). b_up is present in the
	// candidate topology — it is buildable and must not cause a rejection.
	topo := release.Topology{
		{UniqueID: "b_up", ProjectName: "svc-b", ContentHash: "h_b"},
		{UniqueID: "a2", ProjectName: "svc-a", ContentHash: "h_a2", UpstreamUniqueIDs: []string{"b_up"}},
	}
	err := parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "rA",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "rA", topo),
	})
	require.NoError(t, err)

	r, rErr := store.GetRelease("rA")
	require.NoError(t, rErr)
	assert.Equal(t, releasecheck.StatusValidating, r.Status(), "cross-project upstream present in candidate must transition to Validating")

	// The check builds b_up, the cross-project table the changed a2 reads.
	validIDs := r.ValidationNodeIDs()
	assert.Contains(t, validIDs, "a2", "changed node is in validation set")
	assert.Contains(t, validIDs, "b_up", "cross-project upstream pulled into validation closure")

	// validation.requested:v1 must be emitted (not rejected), with b_up listed as
	// upstream_node_ids for a2.
	entry := findEntry(t, store, streams.ValidationRequestedV1)
	var rawPayload map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(entry.Payload, &rawPayload))
	var nodes []struct {
		UniqueID        string   `json:"unique_id"`
		UpstreamNodeIDs []string `json:"upstream_node_ids"`
	}
	require.NoError(t, json.Unmarshal(rawPayload["nodes"], &nodes))
	byID := map[string][]string{}
	for _, n := range nodes {
		byID[n.UniqueID] = n.UpstreamNodeIDs
	}
	assert.Equal(t, []string{"b_up"}, byID["a2"], "a2's upstream_node_ids carries cross-project b_up")
	assert.Empty(t, byID["b_up"], "b_up has no in-set upstreams")
}

// TestHandleParseOK_DerivesCandidateArtifactURIPerNode verifies each node's
// candidate_artifact_uri on validation.requested:v1 is derived from the check id,
// the node and its type — the key topology-controller wrote the object under —
// since the artifact carries no URIs. A dbt node's object is .sql, a python
// node's .json.
func TestHandleParseOK_DerivesCandidateArtifactURIPerNode(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"svc-a": "sha-a"})

	topo := release.Topology{
		{UniqueID: "a1", ProjectName: "svc-a", NodeType: "dbt-model", ContentHash: "h_a1", ImageTag: "sha-a",
			ManifestUniqueID: "model.svc_a.a1", ManifestReleaseID: "rA"},
		{UniqueID: "a2", ProjectName: "svc-a", NodeType: "python-node", ContentHash: "h_a2", ImageTag: "sha-a", UpstreamUniqueIDs: []string{"a1"}},
	}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rA", Status: "ok", TopologyRef: putTopology(t, deps, "rA", topo),
	}))

	entry := findEntry(t, store, streams.ValidationRequestedV1)
	var rawPayload map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(entry.Payload, &rawPayload))
	var nodes []struct {
		UniqueID             string `json:"unique_id"`
		CandidateArtifactURI string `json:"candidate_artifact_uri"`
		ValidationOp         string `json:"validation_op"`
	}
	require.NoError(t, json.Unmarshal(rawPayload["nodes"], &nodes))
	got := map[string]string{}
	op := map[string]string{}
	for _, n := range nodes {
		got[n.UniqueID] = n.CandidateArtifactURI
		op[n.UniqueID] = n.ValidationOp
	}
	assert.Equal(t, "s3://continuo/tenants/default/projects/svc-a/rA/compiled/model.svc_a.a1.sql", got["a1"])
	assert.Equal(t, "s3://continuo/tenants/default/candidate-sql/rA/candidate_a2.json", got["a2"])
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromSQL), op["a1"])
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromColumns), op["a2"])
}

// TestHandleParsedManifest_OK_TestCountSurvivesFromTheArtifact pins that
// test_count read from the artifact reaches the stored candidate topology.
func TestHandleParsedManifest_OK_TestCountSurvivesFromTheArtifact(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"svc-a": "sha-a"})
	topo := release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", TestCount: 3, ImageTag: "sha-a"},
		{UniqueID: "b", ProjectName: "svc-a", UpstreamUniqueIDs: []string{"a"}, TestCount: 0, ImageTag: "sha-a"},
	}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rA", Status: "ok", TopologyRef: putTopology(t, deps, "rA", topo),
	}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	byID := map[string]release.Node{}
	for _, n := range topologyOf(t, deps, r) {
		byID[n.UniqueID] = n
	}
	assert.Equal(t, 3, byID["a"].TestCount)
	assert.Equal(t, 0, byID["b"].TestCount)
}

// TestHandleParseOK_EmitsUpstreamNodeIDs_NoDeferURI verifies that the
// validation.requested:v1 payload carries upstream_node_ids per node and does
// NOT contain defer_state_uri. Single-project chain a1->a2, both changed.
func TestHandleParseOK_EmitsUpstreamNodeIDs_NoDeferURI(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"svc-a": "sha-a"})

	// a1 and a2 are both new (bootstrap, no prod snapshot), a2 depends on a1.
	topo := release.Topology{
		{UniqueID: "a1", ProjectName: "svc-a", ContentHash: "h_a1", UpstreamUniqueIDs: []string{}},
		{UniqueID: "a2", ProjectName: "svc-a", ContentHash: "h_a2", UpstreamUniqueIDs: []string{"a1"}},
	}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "rA",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "rA", topo),
	}))

	entry := findEntry(t, store, streams.ValidationRequestedV1)

	var rawPayload map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(entry.Payload, &rawPayload))

	_, hasDeferURI := rawPayload["defer_state_uri"]
	assert.False(t, hasDeferURI, "payload must NOT contain defer_state_uri")

	_, hasNodes := rawPayload["nodes"]
	assert.True(t, hasNodes, "payload must contain nodes array")

	var nodes []struct {
		UniqueID        string   `json:"unique_id"`
		UpstreamNodeIDs []string `json:"upstream_node_ids"`
	}
	require.NoError(t, json.Unmarshal(rawPayload["nodes"], &nodes))

	byID := map[string][]string{}
	for _, n := range nodes {
		byID[n.UniqueID] = n.UpstreamNodeIDs
	}

	assert.Empty(t, byID["a1"], "a1 has no in-set upstreams")
	assert.Equal(t, []string{"a1"}, byID["a2"], "a2 must carry a1 as its in-set upstream")
}

// TestHandleParseOK_UnknownRelease_DropsWithoutPanic guards against a stale or
// duplicate release.parsed:v1 message whose release row no longer exists (e.g.
// it was pruned, or the message was reclaimed from a previous consumer for a
// deleted release). ReleaseRepo.Get returns (nil, nil) for a missing release;
// the handler must ack and drop rather than dereference a nil aggregate and
// crash the consumer on reclaim.
func TestHandleParseOK_UnknownRelease_DropsWithoutPanic(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())

	err := parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "does-not-exist",
		Status:    "ok",
		TopologyRef: putTopology(t, deps, "does-not-exist", release.Topology{
			{UniqueID: "a", ProjectName: "svc-a"},
		}),
	})
	require.NoError(t, err, "unknown release must be dropped, not error")

	// Nothing was written: no validation.requested, no release.rejected, no promotion.
	require.Empty(t, outboxEntries(store))
	assert.Equal(t, "", store.GetLiveRelease().ReleaseID())
}

// TestHandleParsedManifest_ImageTagsComeFromTheArtifact pins that the image
// tags a check validates with are the ones its artifact carries: topology-controller
// joins the check's assembled tags onto every node (release.requested:v1
// carries them), and release-controller uses them as they are.
func TestHandleParsedManifest_ImageTagsComeFromTheArtifact(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"
	store.SeedProductionPointer(release.NewProductionPointer("svc-b", "prev", "s3://continuo/tenants/default/projects/svc-b/prev/manifest.json", release.Image{Tag: "tag-beta"}, release.ManifestKindDbt, time.Unix(0, 0)))
	in := validRelease()
	in.ImageTag = "tag-alpha"
	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, in))
	require.NoError(t, handlers.AdvanceQueue(context.Background(), deps))
	require.NoError(t, handlers.HandleCompileResult(context.Background(), deps, handlers.HandleCompileResultInput{ReleaseID: "rA", Status: "ok"}))
	seedProd(t, deps, store, "prev", release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", ContentHash: "h_a"},
	}, time.Unix(50, 0).UTC())

	topo := release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", NodeType: "dbt-model", UpstreamUniqueIDs: []string{}, ContentHash: "h_a", ImageTag: "tag-alpha"},
		{UniqueID: "b", ProjectName: "svc-b", NodeType: "dbt-model", UpstreamUniqueIDs: []string{"a"}, ContentHash: "h_b_new", ImageTag: "tag-beta"},
	}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rA", Status: "ok", TopologyRef: putTopology(t, deps, "rA", topo),
	}))

	nodes := decodeValidationRequestedNodes(t, store)
	byID := indexNodesByUniqueID(t, nodes)
	assert.Equal(t, "tag-alpha", byID["a"]["image_tag"])
	assert.Equal(t, "tag-beta", byID["b"]["image_tag"])
}

func TestHandleParsedManifest_Bootstrap_PromotesWithoutValidation(t *testing.T) {
	deps, store := seedToParsingBootstrap(t, "rBoot", map[string]string{"svc-a": "sha-a", "svc-b": "sha-b"})

	topo := release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", UpstreamUniqueIDs: []string{}},
		{UniqueID: "b", ProjectName: "svc-b", UpstreamUniqueIDs: []string{"a"}}, // cross-project upstream — bootstrap bypasses all guards
	}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:     "rBoot",
		Status:        "ok",
		TopologyRef:   putTopology(t, deps, "rBoot", topo),
		CodeBundleURI: "s3://continuo/code-bundles/rBoot/bundle.json",
	}))

	r, err := store.GetRelease("rBoot")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusPromoted, r.Status())
	// The candidate topology is recorded — promoteToProduction reads it to fill
	// the live release and the release.promoted:v1 payload; an empty one would
	// silently produce an empty prod snapshot.
	assert.Equal(t, 2, r.CandidateTopologyRef().NodeCount)

	// This release is the live release.
	assert.Equal(t, "rBoot", store.GetLiveRelease().ReleaseID())

	// Exactly CompileRequested + ReleaseRequested + ReleasePromoted + ReleaseCheckFinished;
	// NO validation_requested, NO rejection.
	entries := outboxEntries(store)
	require.Len(t, entries, 4)
	assert.Equal(t, streams.ReleasePromotedV1, entries[2].StreamName)
	assert.Equal(t, "promoted", outcomeOf(t, entries[3]))

	var payload map[string]any
	require.NoError(t, json.Unmarshal(entries[2].Payload, &payload))
	assert.Equal(t, "s3://continuo/code-bundles/rBoot/bundle.json", payload["code_bundle_uri"],
		"bootstrap promote path must carry code_bundle_uri")
	assert.Equal(t, true, payload["bootstrap"], "bootstrap release must carry bootstrap=true")
	assert.Equal(t, false, payload["rebaseline"], "a plain bootstrap release must carry rebaseline=false")

	// Assert the changed project's production pointer carries the correct values.
	// Changed project is the lexically-first project ("svc-a", tag "sha-a").
	pointer := store.GetProductionPointer("svc-a")
	require.NotNil(t, pointer)
	assert.Equal(t, "rBoot", pointer.ReleaseID())
	assert.Equal(t, "s3://continuo/tenants/default/projects/svc-a/rBoot/manifest.json", pointer.ManifestS3Key())
	assert.Equal(t, release.Image{Tag: "sha-a", Digest: testImageDigest}, pointer.Image())
}

// TestHandleParsedManifest_AssignsPerNodeValidationOp asserts the six
// dbt/python-node/python-csv x changed/unchanged quadrants:
//   - a changed dbt-model gets build_from_sql (prod_schema empty);
//   - a changed python-node gets build_from_columns (prod_schema empty) —
//     it has no compiled SQL to rewrite, only a JSON validation spec of
//     declared reads + output columns;
//   - a changed python-csv gets build_from_columns too — it is part of the
//     python family (IsPython), so it is classified the same as
//     python-node here;
//   - an unchanged upstream, dbt, python-node, or python-csv, is never
//     built from a candidate artifact: it gets build_from_prod with
//     prod_schema = its schema_name.
func TestHandleParsedManifest_AssignsPerNodeValidationOp(t *testing.T) {
	deps, store := seedToParsing(t, "rel-op-1", map[string]string{"shop": "sha-shop"})

	// prod has upstreams "model.core.dim", "python.core.stats", and
	// "csv.core.rates" (all unchanged); candidate adds changed
	// "model.shop.orders", "python.shop.enrich", and "csv.shop.fx", each
	// depending on its respective upstream.
	seedProd(t, deps, store, "prev", release.Topology{
		{UniqueID: "model.core.dim", ProjectName: "shop", NodeType: "dbt-model", SchemaName: "analytics", TableName: "dim", ContentHash: "hash-dim-OLD"},
		{UniqueID: "python.core.stats", ProjectName: "shop", NodeType: "python-node", SchemaName: "analytics", TableName: "stats", ContentHash: "hash-stats-OLD"},
		{UniqueID: "csv.core.rates", ProjectName: "shop", NodeType: "python-csv", SchemaName: "analytics", TableName: "rates", ContentHash: "hash-rates-OLD"},
	}, time.Unix(50, 0).UTC())

	topo := release.Topology{
		{UniqueID: "model.core.dim", ProjectName: "shop", NodeType: "dbt-model", SchemaName: "analytics", TableName: "dim", ContentHash: "hash-dim-OLD"},
		{UniqueID: "model.shop.orders", ProjectName: "shop", NodeType: "dbt-model", SchemaName: "shop", TableName: "orders", ContentHash: "hash-orders-NEW",
			UpstreamUniqueIDs: []string{"model.core.dim"}},
		{UniqueID: "python.core.stats", ProjectName: "shop", NodeType: "python-node", SchemaName: "analytics", TableName: "stats", ContentHash: "hash-stats-OLD"},
		{UniqueID: "python.shop.enrich", ProjectName: "shop", NodeType: "python-node", SchemaName: "shop", TableName: "enrich", ContentHash: "hash-enrich-NEW",
			UpstreamUniqueIDs: []string{"python.core.stats"}},
		{UniqueID: "csv.core.rates", ProjectName: "shop", NodeType: "python-csv", SchemaName: "analytics", TableName: "rates", ContentHash: "hash-rates-OLD"},
		{UniqueID: "csv.shop.fx", ProjectName: "shop", NodeType: "python-csv", SchemaName: "shop", TableName: "fx", ContentHash: "hash-fx-NEW",
			UpstreamUniqueIDs: []string{"csv.core.rates"}},
	}

	err := parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rel-op-1", Status: "ok", TopologyRef: putTopology(t, deps, "rel-op-1", topo),
	})
	require.NoError(t, err)

	nodes := decodeValidationRequestedNodes(t, store)
	byID := indexNodesByUniqueID(t, nodes)

	// dbt changed.
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromSQL), byID["model.shop.orders"]["validation_op"])
	assert.Equal(t, "", byID["model.shop.orders"]["prod_schema"])

	// dbt unchanged.
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromProd), byID["model.core.dim"]["validation_op"])
	assert.Equal(t, "analytics", byID["model.core.dim"]["prod_schema"])

	// python-node changed.
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromColumns), byID["python.shop.enrich"]["validation_op"])
	assert.Equal(t, "", byID["python.shop.enrich"]["prod_schema"])

	// python-node unchanged.
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromProd), byID["python.core.stats"]["validation_op"])
	assert.Equal(t, "analytics", byID["python.core.stats"]["prod_schema"])

	// python-csv changed.
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromColumns), byID["csv.shop.fx"]["validation_op"])
	assert.Equal(t, "", byID["csv.shop.fx"]["prod_schema"])

	// python-csv unchanged.
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromProd), byID["csv.core.rates"]["validation_op"])
	assert.Equal(t, "analytics", byID["csv.core.rates"]["prod_schema"])
}

// decodeValidationRequestedNodes finds the validation.requested:v1 outbox entry
// and unmarshals its "nodes" array as []map[string]any.
func decodeValidationRequestedNodes(t *testing.T, store *fakeStore) []map[string]any {
	t.Helper()
	entry := findEntry(t, store, streams.ValidationRequestedV1)
	var raw map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(entry.Payload, &raw))
	var nodes []map[string]any
	require.NoError(t, json.Unmarshal(raw["nodes"], &nodes))
	return nodes
}

// indexNodesByUniqueID indexes a []map[string]any by the "unique_id" key. A node
// whose unique_id is missing or not a string is a malformed payload and fails
// the test loudly rather than being silently dropped.
func indexNodesByUniqueID(t *testing.T, nodes []map[string]any) map[string]map[string]any {
	t.Helper()
	out := make(map[string]map[string]any, len(nodes))
	for i, n := range nodes {
		id, ok := n["unique_id"].(string)
		if !ok {
			t.Fatalf("node[%d] has missing or non-string unique_id: %#v", i, n["unique_id"])
		}
		out[id] = n
	}
	return out
}

// TestHandleParsedManifest_DbtTestGetsCheckBinds verifies a dbt-test node in
// the changed closure gets validation_op check_binds with an empty
// prod_schema — a test builds nothing, so it is neither build_from_sql/
// build_from_columns nor build_from_prod. "svc.m" is a changed model tested
// by "test.p.not_null_m_id.1" (upstream svc.m alone); "test.p.rel.2" also
// tests the relationship between svc.m and the UNCHANGED "svc.u" (upstreams
// svc.m, svc.u), so both tests land in the changed closure as svc.m's
// descendants while svc.u itself is pulled in only as an ancestor and stays
// build_from_prod.
func TestHandleParsedManifest_DbtTestGetsCheckBinds(t *testing.T) {
	deps, store := seedToParsing(t, "rel-test-op-1", map[string]string{"svc": "sha-svc"})

	seedProd(t, deps, store, "prev", release.Topology{
		{UniqueID: "svc.u", ProjectName: "svc", NodeType: "dbt-model", SchemaName: "analytics", TableName: "u", ContentHash: "hash-u"},
	}, time.Unix(50, 0).UTC())

	topo := release.Topology{
		{UniqueID: "svc.m", ProjectName: "svc", NodeType: "dbt-model", SchemaName: "analytics", TableName: "m", ContentHash: "hash-m-NEW"},
		{UniqueID: "svc.u", ProjectName: "svc", NodeType: "dbt-model", SchemaName: "analytics", TableName: "u", ContentHash: "hash-u"},
		{UniqueID: "test.p.not_null_m_id.1", ProjectName: "svc", NodeType: "dbt-test",
			UpstreamUniqueIDs: []string{"svc.m"}},
		{UniqueID: "test.p.rel.2", ProjectName: "svc", NodeType: "dbt-test",
			UpstreamUniqueIDs: []string{"svc.m", "svc.u"}},
	}

	err := parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rel-test-op-1", Status: "ok", TopologyRef: putTopology(t, deps, "rel-test-op-1", topo),
	})
	require.NoError(t, err)

	nodes := decodeValidationRequestedNodes(t, store)
	byID := indexNodesByUniqueID(t, nodes)

	assert.Equal(t, string(pkg_model.ValidationOpCheckBinds), byID["test.p.not_null_m_id.1"]["validation_op"])
	assert.Equal(t, "", byID["test.p.not_null_m_id.1"]["prod_schema"])

	assert.Equal(t, string(pkg_model.ValidationOpCheckBinds), byID["test.p.rel.2"]["validation_op"])
	assert.Equal(t, "", byID["test.p.rel.2"]["prod_schema"])

	assert.Equal(t, string(pkg_model.ValidationOpBuildFromSQL), byID["svc.m"]["validation_op"])
	assert.Equal(t, "", byID["svc.m"]["prod_schema"])

	assert.Equal(t, string(pkg_model.ValidationOpBuildFromProd), byID["svc.u"]["validation_op"])
	assert.Equal(t, "analytics", byID["svc.u"]["prod_schema"])
}

// TestHandleParsedManifest_NewSeedRoutesToSeedBuild verifies that when the
// changed-closure contains at least one dbt-seed node, handleParseOK transitions
// the release to SeedBuilding and emits seed.build.requested:v1 (seeds only),
// NOT validation.requested:v1.
func TestHandleParsedManifest_NewSeedRoutesToSeedBuild(t *testing.T) {
	deps, store := seedToParsing(t, "rel-seed-1", map[string]string{"core": "sha-core"})
	// No prod snapshot → the seed is new/changed.

	topo := release.Topology{
		{UniqueID: "seed.core.fx", ProjectName: "core", NodeType: "dbt-seed", SchemaName: "analytics", TableName: "fx", ContentHash: "hash-fx-NEW"},
		{UniqueID: "model.fin.report", ProjectName: "core", NodeType: "dbt-model", SchemaName: "fin", TableName: "report", ContentHash: "hash-rep-NEW",
			UpstreamUniqueIDs: []string{"seed.core.fx"}},
	}

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rel-seed-1", Status: "ok", TopologyRef: putTopology(t, deps, "rel-seed-1", topo),
	}))

	// Release must be in seed_building state.
	r, err := store.GetRelease("rel-seed-1")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusSeedBuilding, r.Status())

	// seed.build.requested:v1 must be emitted with only the seed node.
	entry := findEntry(t, store, streams.SeedBuildRequestedV1)
	var payload map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(entry.Payload, &payload))

	var seeds []map[string]any
	require.NoError(t, json.Unmarshal(payload["seeds"], &seeds))
	require.Len(t, seeds, 1, "only the seed node appears in the seeds array")
	assert.Equal(t, "seed.core.fx", seeds[0]["unique_id"])

	// validation.requested must NOT be emitted at this stage.
	for _, e := range outboxEntries(store) {
		assert.NotEqual(t, streams.ValidationRequestedV1, e.StreamName,
			"validation.requested must not be emitted when seeds need building first")
	}
}

// TestHandleParsedManifest_SeedBuildRequestedCarriesSourceOverlay verifies
// that a fix's seed-build request carries its source overlay. A
// proposed fix to a seed edits the team's CSV, so the seed Job must load the
// PROPOSED file; without the overlay on this leg the Job reloads the
// checked-in CSV and the fix fails its own release check.
func TestHandleParsedManifest_SeedBuildRequestedCarriesSourceOverlay(t *testing.T) {
	const overlay = "s3://continuo/core/verify-rel-seed-1/source-overlay.tar.gz"
	deps, store := seedToParsingFixWithOverlay(t, "verify-rel-seed-1",
		map[string]string{"core": "sha-core"}, overlay)

	topo := release.Topology{
		{UniqueID: "seed.core.fx", ProjectName: "core", NodeType: "dbt-seed", SchemaName: "analytics", TableName: "fx", ContentHash: "hash-fx-NEW"},
		{UniqueID: "model.fin.report", ProjectName: "core", NodeType: "dbt-model", SchemaName: "fin", TableName: "report", ContentHash: "hash-rep-NEW",
			UpstreamUniqueIDs: []string{"seed.core.fx"}},
	}

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "verify-rel-seed-1", Status: "ok", TopologyRef: putTopology(t, deps, "verify-rel-seed-1", topo),
	}))

	entry := findEntry(t, store, streams.SeedBuildRequestedV1)
	var payload map[string]any
	require.NoError(t, json.Unmarshal(entry.Payload, &payload))
	assert.Equal(t, overlay, payload["source_overlay_uri"],
		"the seed-build leg must carry the fix's overlay, like the compile leg does")
}

// TestHandleParsedManifest_SeedBuildRequestedOmitsAbsentSourceOverlay verifies
// that a production release (no overlay) emits the seed-build payload without
// the key at all, leaving the pre-overlay wire format byte-identical.
func TestHandleParsedManifest_SeedBuildRequestedOmitsAbsentSourceOverlay(t *testing.T) {
	deps, store := seedToParsing(t, "rel-seed-nooverlay", map[string]string{"core": "sha-core"})

	topo := release.Topology{
		{UniqueID: "seed.core.fx", ProjectName: "core", NodeType: "dbt-seed", SchemaName: "analytics", TableName: "fx", ContentHash: "hash-fx-NEW"},
	}

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rel-seed-nooverlay", Status: "ok", TopologyRef: putTopology(t, deps, "rel-seed-nooverlay", topo),
	}))

	entry := findEntry(t, store, streams.SeedBuildRequestedV1)
	var payload map[string]any
	require.NoError(t, json.Unmarshal(entry.Payload, &payload))
	_, present := payload["source_overlay_uri"]
	assert.False(t, present, "a release without an overlay must not emit the key")
}

// A fix's validation request carries its source overlay, whether validation
// follows the parse or the seed build: the team's own dbt builds the fixed
// model, so its Job lays the fix's files over the project first. The request
// of a candidate release carries none.
func TestValidationRequested_CarriesTheSourceOverlayOfAFix(t *testing.T) {
	const overlay = "s3://continuo/core/verify-rel-1/source-overlay.tar.gz"
	model := release.Node{UniqueID: "model.fin.report", ProjectName: "core", NodeType: "dbt-model", SchemaName: "fin", TableName: "report", ContentHash: "h1"}
	seed := release.Node{UniqueID: "seed.core.fx", ProjectName: "core", NodeType: "dbt-seed", SchemaName: "analytics", TableName: "fx", ContentHash: "h2"}
	tags := map[string]string{"core": "sha-core"}

	for name, tc := range map[string]struct {
		overlay string
		topo    release.Topology
	}{
		"a fix, after the parse":            {overlay, release.Topology{model}},
		"a fix, after the seed build":       {overlay, release.Topology{seed, model}},
		"a candidate, after the parse":      {"", release.Topology{model}},
		"a candidate, after the seed build": {"", release.Topology{seed, model}},
	} {
		t.Run(name, func(t *testing.T) {
			var deps *handlers.Deps
			var store *fakeStore
			if tc.overlay != "" {
				deps, store = seedToParsingFixWithOverlay(t, "rel-1", tags, tc.overlay)
			} else {
				deps, store = seedToParsing(t, "rel-1", tags)
			}
			require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
				ReleaseID: "rel-1", Status: "ok", TopologyRef: putTopology(t, deps, "rel-1", tc.topo),
			}))
			if len(tc.topo) > 1 {
				require.NoError(t, handlers.HandleSeedBuildResult(context.Background(), deps, handlers.HandleSeedBuildResultInput{ReleaseID: "rel-1", Status: "ok"}))
			}

			var payload map[string]any
			require.NoError(t, json.Unmarshal(findEntry(t, store, streams.ValidationRequestedV1).Payload, &payload))
			if tc.overlay == "" {
				assert.NotContains(t, payload, "source_overlay_uri")
				return
			}
			assert.Equal(t, tc.overlay, payload["source_overlay_uri"])
		})
	}
}

// TestHandleParsedManifest_NoNewSeedsGoesStraightToValidation verifies that
// when the changed-closure contains no dbt-seed nodes, the existing Part-A path
// is taken: release transitions to Validating and validation.requested:v1 is
// emitted directly.
func TestHandleParsedManifest_NoNewSeedsGoesStraightToValidation(t *testing.T) {
	deps, store := seedToParsing(t, "rel-noseed-1", map[string]string{"svc-a": "sha-a"})

	topo := release.Topology{
		{UniqueID: "model.a", ProjectName: "svc-a", NodeType: "dbt-model", SchemaName: "sc", TableName: "a", ContentHash: "h-new"},
	}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rel-noseed-1", Status: "ok", TopologyRef: putTopology(t, deps, "rel-noseed-1", topo),
	}))

	// validation.requested:v1 must be emitted (Part-A path, unchanged).
	var found bool
	for _, e := range outboxEntries(store) {
		if e.StreamName == streams.ValidationRequestedV1 {
			found = true
			break
		}
	}
	assert.True(t, found, "no new/changed seeds → validation.requested must be emitted directly")
}

// duplicateOrdersTopology returns a two-node candidate topology where "finance"
// and "marketing" both produce the relation analytics.orders — a two-claimant
// relation collision (release.DuplicateClaims).
func duplicateOrdersTopology() release.Topology {
	return release.Topology{
		{UniqueID: "analytics.orders", SchemaName: "analytics", TableName: "orders",
			ProjectName: "finance", OriginalFilePath: "models/orders.sql", ContentHash: "h1"},
		{UniqueID: "analytics.orders", SchemaName: "analytics", TableName: "orders",
			ProjectName: "marketing", OriginalFilePath: "models/orders.sql", ContentHash: "h2"},
	}
}

// A candidate topology where two projects claim analytics.orders is rejected
// before promotion, with both claimants named and no validation requested.
func TestHandleParsedManifest_DuplicateTableRejects(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"marketing": "sha-m"})

	err := parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:     "rA",
		Status:        "ok",
		CodeBundleURI: "s3://continuo/code-bundles/rA/bundle.json",
		TopologyRef:   putTopology(t, deps, "rA", duplicateOrdersTopology()),
	})
	require.NoError(t, err)

	r, rErr := store.GetRelease("rA")
	require.NoError(t, rErr)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, "duplicate_table", r.FailReason())
	assert.Contains(t, r.FailDetail(), "finance (models/orders.sql)")
	assert.Contains(t, r.FailDetail(), "marketing (models/orders.sql)")
	assert.Equal(t, []string{"analytics.orders"}, r.FailingNodes())

	for _, e := range outboxEntries(store) {
		assert.NotEqual(t, streams.ValidationRequestedV1, e.StreamName,
			"a rejected release must not request validation")
	}

	entry := findEntry(t, store, streams.ReleaseRejectedV1)
	var payload map[string]any
	require.NoError(t, json.Unmarshal(entry.Payload, &payload))
	assert.Equal(t, "duplicate_table", payload["reason"])
	_, hasErrorClass := payload["error_class"]
	assert.False(t, hasErrorClass, "error_class has no reader and must not be emitted")
	assert.Equal(t, "s3://continuo/code-bundles/rA/bundle.json", payload["code_bundle_uri"],
		"top-level code_bundle_uri must come from the release aggregate, set at parse time")
	assert.JSONEq(t, string(entry.Payload), string(r.RejectionPayload()),
		"the rejection payload stored on the release must match the one emitted on release.rejected:v1")
	assert.Equal(t, "rejected", outcomeOf(t, findEntry(t, store, streams.ReleaseCheckFinishedV1)))
}

// TestHandleParsedManifest_DuplicateTable_Fix_NoReleaseRejected_FinishedEmitted
// verifies that a fix's duplicate_table failure ends the check at
// Failed and emits no release.rejected:v1 at all (a fix's release check failure is
// never a release rejection — Global Constraint), so remediation cannot
// mistake it for a rejected candidate and re-trigger itself.
func TestHandleParsedManifest_DuplicateTable_Fix_NoReleaseRejected_FinishedEmitted(t *testing.T) {
	deps, store := seedToParsingFix(t, "rVerify", map[string]string{"marketing": "sha-m"})

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "rVerify",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "rVerify", duplicateOrdersTopology()),
	}))

	r, err := store.GetRelease("rVerify")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusFailed, r.Status())

	for _, e := range outboxEntries(store) {
		assert.NotEqual(t, streams.ReleaseRejectedV1, e.StreamName,
			"a fix's duplicate_table failure must not be reported as a release rejection")
	}
	assert.Equal(t, "failed", outcomeOf(t, findEntry(t, store, streams.ReleaseCheckFinishedV1)))
}

// The rejection payload carries the claimant a fix should target and the
// competing project, so remediation can build evidence without a second lookup.
func TestHandleParsedManifest_DuplicateTablePayloadNamesTargetAndOther(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"marketing": "sha-m"})

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rA",
		Status:    "ok",
		TopologyRef: putTopology(t, deps, "rA", release.Topology{
			{UniqueID: "analytics.orders", ProjectName: "finance", OriginalFilePath: "models/orders.sql", NodeType: "dbt-model"},
			{UniqueID: "analytics.orders", ProjectName: "marketing", OriginalFilePath: "models/orders.sql", NodeType: "python-node"},
		}),
	}))

	entry := findEntry(t, store, streams.ReleaseRejectedV1)
	var payload map[string]any
	require.NoError(t, json.Unmarshal(entry.Payload, &payload))
	perNode, ok := payload["per_node"].([]any)
	require.True(t, ok, "per_node must be present so remediation can build evidence")
	require.Len(t, perNode, 1)
	node := perNode[0].(map[string]any)
	assert.Equal(t, "analytics.orders", node["node_id"])
	assert.Equal(t, "failed", node["status"])
	assert.Equal(t, "marketing", node["project"], "the changed project is the rename target")
	assert.Equal(t, "models/orders.sql", node["file_path"])
	assert.Equal(t, "python-node", node["node_type"], "the target claimant's kind, so remediation can skip an unfixable python target")
	assert.Equal(t, "finance", node["other_project"])
	assert.Equal(t, "models/orders.sql", node["other_file_path"])
}

// DuplicateClaims supports two nodes in the SAME project colliding. In that
// case project and other_project are both "marketing" — degenerate and not by
// itself enough to tell the claimants apart — so other_file_path must carry
// the one datum (the competing source file) that lets a downstream consumer
// identify the competitor without parsing error_detail.
func TestHandleParsedManifest_DuplicateTablePayloadSameProjectCarriesBothFilePaths(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"marketing": "sha-m"})

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rA",
		Status:    "ok",
		TopologyRef: putTopology(t, deps, "rA", release.Topology{
			{UniqueID: "analytics.orders", ProjectName: "marketing", OriginalFilePath: "models/orders.sql"},
			{UniqueID: "analytics.orders", ProjectName: "marketing", OriginalFilePath: "models/orders_v2.sql"},
		}),
	}))

	entry := findEntry(t, store, streams.ReleaseRejectedV1)
	var payload map[string]any
	require.NoError(t, json.Unmarshal(entry.Payload, &payload))
	perNode, ok := payload["per_node"].([]any)
	require.True(t, ok, "per_node must be present so remediation can build evidence")
	require.Len(t, perNode, 1)
	node := perNode[0].(map[string]any)
	assert.Equal(t, "marketing", node["project"])
	assert.Equal(t, "marketing", node["other_project"], "both claimants are in the same project")
	assert.Equal(t, "models/orders.sql", node["file_path"])
	assert.Equal(t, "models/orders_v2.sql", node["other_file_path"])
	assert.NotEqual(t, node["file_path"], node["other_file_path"],
		"the two claimants must remain distinguishable by file path even when their project names collide")
}

// Bootstrap skips validation and promotes directly, so the gate must run above
// that branch or a colliding bootstrap topology reaches the live release.
func TestHandleParsedManifest_DuplicateTableRejectsBootstrap(t *testing.T) {
	deps, store := seedToParsingBootstrap(t, "rBoot", map[string]string{"finance": "sha-f"})

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rBoot",
		Status:    "ok",
		TopologyRef: putTopology(t, deps, "rBoot", release.Topology{
			{UniqueID: "analytics.orders", ProjectName: "finance", OriginalFilePath: "models/orders.sql"},
			{UniqueID: "analytics.orders", ProjectName: "marketing", OriginalFilePath: "models/orders.sql"},
		}),
	}))

	r, rErr := store.GetRelease("rBoot")
	require.NoError(t, rErr)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, "duplicate_table", r.FailReason())
	assert.Equal(t, "", store.GetLiveRelease().ReleaseID(), "nothing may be promoted")
}

// A model copied verbatim into a second project produces a duplicate
// unique_id whose content_hash matches the live release for BOTH claimants, so
// DerivedChangedNodeIDs finds nothing changed and validationIDs is empty —
// the route that promotes directly via the len(validationIDs)==0
// short-circuit further down in handleParseOK. This pins the gate above that
// specific route, independent of the bootstrap branch: unlike
// TestHandleParsedManifest_DuplicateTableRejectsBootstrap, this release is
// NOT a bootstrap, so it only reaches this route, never the bootstrap one.
func TestHandleParsedManifest_DuplicateTablePinsNothingToValidateShortCircuit(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"marketing": "sha-m"})
	seedProd(t, deps, store, "prev", release.Topology{
		{UniqueID: "analytics.orders", ProjectName: "finance", OriginalFilePath: "models/orders.sql", ContentHash: "h1"},
	}, time.Unix(50, 0).UTC())

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rA",
		Status:    "ok",
		TopologyRef: putTopology(t, deps, "rA", release.Topology{
			{UniqueID: "analytics.orders", ProjectName: "finance", OriginalFilePath: "models/orders.sql", ContentHash: "h1"},
			{UniqueID: "analytics.orders", ProjectName: "marketing", OriginalFilePath: "models/orders_copy.sql", ContentHash: "h1"},
		}),
	}))

	r, rErr := store.GetRelease("rA")
	require.NoError(t, rErr)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, "duplicate_table", r.FailReason())
	assert.Equal(t, "prev", store.GetLiveRelease().ReleaseID(), "the live release must not move")
}

// A three-way collision cannot be fixed by one rename fix: renaming the
// target still leaves the relation claimed by the other two. It still
// rejects, naming and failing every claimant, but contributes no per_node
// entry — remediation would otherwise build evidence and open a trigger for a
// fix that could never clear the gate on its own.
func TestHandleParsedManifest_DuplicateTableThreeWayEmitsNoPerNodeEntry(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"marketing": "sha-m"})

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rA",
		Status:    "ok",
		TopologyRef: putTopology(t, deps, "rA", release.Topology{
			{UniqueID: "analytics.orders", ProjectName: "finance", OriginalFilePath: "models/orders.sql"},
			{UniqueID: "analytics.orders", ProjectName: "marketing", OriginalFilePath: "models/orders.sql"},
			{UniqueID: "analytics.orders", ProjectName: "sales", OriginalFilePath: "models/orders.sql"},
		}),
	}))

	r, rErr := store.GetRelease("rA")
	require.NoError(t, rErr)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, "duplicate_table", r.FailReason())
	assert.Contains(t, r.FailDetail(), "finance (models/orders.sql)")
	assert.Contains(t, r.FailDetail(), "marketing (models/orders.sql)")
	assert.Contains(t, r.FailDetail(), "sales (models/orders.sql)")
	assert.Equal(t, []string{"analytics.orders"}, r.FailingNodes(),
		"all three claimants share this unique_id here, so it appears once, deduplicated")

	entry := findEntry(t, store, streams.ReleaseRejectedV1)
	var payload map[string]any
	require.NoError(t, json.Unmarshal(entry.Payload, &payload))
	perNode, ok := payload["per_node"].([]any)
	require.True(t, ok, "per_node must be present, even though empty")
	assert.Empty(t, perNode, "a three-way collision must not propose a rename")
}

// A release mixing a two-way and a three-way collision proposes a rename only
// for the fixable one; the three-way claim still rejects the release and is
// fully named in the detail, it just contributes no per_node entry.
func TestHandleParsedManifest_DuplicateTableMixedTwoAndThreeWayEmitsOnlyTheTwoWayPerNodeEntry(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"marketing": "sha-m"})

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rA",
		Status:    "ok",
		TopologyRef: putTopology(t, deps, "rA", release.Topology{
			// Two-way collision: analytics.customers.
			{UniqueID: "analytics.customers", ProjectName: "finance", OriginalFilePath: "models/customers.sql"},
			{UniqueID: "analytics.customers", ProjectName: "marketing", OriginalFilePath: "models/customers.sql"},
			// Three-way collision: analytics.orders.
			{UniqueID: "analytics.orders", ProjectName: "finance", OriginalFilePath: "models/orders.sql"},
			{UniqueID: "analytics.orders", ProjectName: "marketing", OriginalFilePath: "models/orders.sql"},
			{UniqueID: "analytics.orders", ProjectName: "sales", OriginalFilePath: "models/orders.sql"},
		}),
	}))

	entry := findEntry(t, store, streams.ReleaseRejectedV1)
	var payload map[string]any
	require.NoError(t, json.Unmarshal(entry.Payload, &payload))
	perNode, ok := payload["per_node"].([]any)
	require.True(t, ok)
	require.Len(t, perNode, 1, "only the two-way claim proposes a rename")
	node := perNode[0].(map[string]any)
	assert.Equal(t, "analytics.customers", node["node_id"])
}

// Two nodes with the same unique_id but different resolved relations (an
// alias override on one of them) is an identity collision, not a relation
// one: unique_id is the identity key for every downstream lookup keyed on
// it, so this must reject even though the two nodes write different
// warehouse tables. It emits no per_node entry — no rename a fixer can
// express changes a unique_id, so a fix here could never clear the
// gate — but it still names both claimants and both unique_ids in the
// detail and failing_nodes so an operator can resolve it by hand.
func TestHandleParsedManifest_DuplicateTableIdentityCollisionRejectsWithNoPerNodeEntry(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"marketing": "sha-m"})

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rA",
		Status:    "ok",
		TopologyRef: putTopology(t, deps, "rA", release.Topology{
			{UniqueID: "analytics.orders", ResolvedRelationID: "analytics.orders_finance",
				ProjectName: "finance", OriginalFilePath: "models/orders.sql"},
			{UniqueID: "analytics.orders", ResolvedRelationID: "analytics.orders_marketing",
				ProjectName: "marketing", OriginalFilePath: "models/orders_v2.sql"},
		}),
	}))

	r, rErr := store.GetRelease("rA")
	require.NoError(t, rErr)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, "duplicate_table", r.FailReason())
	assert.Contains(t, r.FailDetail(), "unique_id analytics.orders is declared by")
	assert.Contains(t, r.FailDetail(), "finance (models/orders.sql)")
	assert.Contains(t, r.FailDetail(), "marketing (models/orders_v2.sql)")
	assert.Equal(t, []string{"analytics.orders"}, r.FailingNodes(),
		"both claimants share this unique_id, so it appears once, deduplicated")

	entry := findEntry(t, store, streams.ReleaseRejectedV1)
	var payload map[string]any
	require.NoError(t, json.Unmarshal(entry.Payload, &payload))
	perNode, ok := payload["per_node"].([]any)
	require.True(t, ok, "per_node must be present, even though empty")
	assert.Empty(t, perNode, "an identity collision must not propose a rename")
}

// The relation_id field on a per_node entry carries the contested relation
// itself, distinct from node_id (the target claimant's own unique_id) —
// remediation needs the relation for its classification signature and the
// remediation agent needs it for the rename prompt, and in the alias case
// the two differ.
func TestHandleParsedManifest_DuplicateTablePayloadCarriesRelationID(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"marketing": "sha-m"})

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rA",
		Status:    "ok",
		TopologyRef: putTopology(t, deps, "rA", release.Topology{
			{UniqueID: "analytics.orders_v1", ResolvedRelationID: "analytics.orders",
				ProjectName: "finance", OriginalFilePath: "models/orders_v1.sql"},
			{UniqueID: "analytics.orders_v2", ResolvedRelationID: "analytics.orders",
				ProjectName: "marketing", OriginalFilePath: "models/orders_v2.sql"},
		}),
	}))

	entry := findEntry(t, store, streams.ReleaseRejectedV1)
	var payload map[string]any
	require.NoError(t, json.Unmarshal(entry.Payload, &payload))
	perNode, ok := payload["per_node"].([]any)
	require.True(t, ok)
	require.Len(t, perNode, 1)
	node := perNode[0].(map[string]any)
	assert.Equal(t, "analytics.orders_v2", node["node_id"], "the target's own unique_id")
	assert.Equal(t, "analytics.orders", node["relation_id"], "the contested relation, distinct from node_id")
}

// A release can trip a relation collision and an identity collision on
// different pairs of nodes at once. Both are rejected and both are named in
// error_detail; only the relation collision proposes a rename.
func TestHandleParsedManifest_DuplicateTableRelationAndIdentityBothNamedOnlyRelationGetsPerNode(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"marketing": "sha-m"})

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rA",
		Status:    "ok",
		TopologyRef: putTopology(t, deps, "rA", release.Topology{
			// Relation collision: different unique_ids, same resolved relation.
			{UniqueID: "analytics.orders_v1", ResolvedRelationID: "analytics.orders",
				ProjectName: "finance", OriginalFilePath: "models/orders_v1.sql"},
			{UniqueID: "analytics.orders_v2", ResolvedRelationID: "analytics.orders",
				ProjectName: "marketing", OriginalFilePath: "models/orders_v2.sql"},
			// Identity collision: same unique_id, different resolved relations.
			{UniqueID: "analytics.customers", ResolvedRelationID: "analytics.customers_finance",
				ProjectName: "finance", OriginalFilePath: "models/customers.sql"},
			{UniqueID: "analytics.customers", ResolvedRelationID: "analytics.customers_sales",
				ProjectName: "sales", OriginalFilePath: "models/customers.sql"},
		}),
	}))

	r, rErr := store.GetRelease("rA")
	require.NoError(t, rErr)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Contains(t, r.FailDetail(), "analytics.orders is produced by",
		"relation collision named as a relation")
	assert.Contains(t, r.FailDetail(), "unique_id analytics.customers is declared by",
		"identity collision named as an identity")

	entry := findEntry(t, store, streams.ReleaseRejectedV1)
	var payload map[string]any
	require.NoError(t, json.Unmarshal(entry.Payload, &payload))
	perNode, ok := payload["per_node"].([]any)
	require.True(t, ok)
	require.Len(t, perNode, 1, "only the relation collision proposes a rename")
	node := perNode[0].(map[string]any)
	assert.Equal(t, "analytics.orders", node["relation_id"])
}

// A clean topology is unaffected: the gate must not reject a release whose
// relations each have a single producer. Asserted against the specific
// StatusValidating outcome (not merely "not Rejected") and against a real
// validation.requested:v1 entry, so a gate that over-rejects anything —
// including deleting the gate check itself, which would leave the status
// unconstrained rather than pinned to Validating — cannot pass this test
// unnoticed.
func TestHandleParsedManifest_DistinctRelationsPassTheGate(t *testing.T) {
	deps, store := seedToParsing(t, "rOK", map[string]string{"marketing": "sha-m"})

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rOK",
		Status:    "ok",
		TopologyRef: putTopology(t, deps, "rOK", release.Topology{
			{UniqueID: "analytics.orders", SchemaName: "analytics", TableName: "orders",
				ProjectName: "finance", OriginalFilePath: "models/orders.sql", ContentHash: "h1"},
			{UniqueID: "marketing.orders", SchemaName: "marketing", TableName: "orders",
				ProjectName: "marketing", OriginalFilePath: "models/orders.sql", ContentHash: "h2"},
		}),
	}))

	r, rErr := store.GetRelease("rOK")
	require.NoError(t, rErr)
	assert.Equal(t, releasecheck.StatusValidating, r.Status())

	entry := findEntry(t, store, streams.ValidationRequestedV1)
	assert.NotNil(t, entry, "a clean topology must still request validation")
}

// --- fix build-set derivation ---
//
// A fix's release check re-measures a node when it differs from the live release AND
// either the fix touched it (it differs from the rejected candidate too) or the
// rejected release did not record it as failing. A fix spanning two projects
// submits one check per edited project, and each check assembles the OTHER edited
// project's node unchanged — still carrying its not-yet-fixed failure at the
// exact content_hash it had in the rejected candidate, and listed in that
// release's failing_nodes — so it is left out and built from production. A
// node the rejected release changed and validated ok is rebuilt from the
// candidate, so the fix is measured against the shape the release produced.

const (
	verifyEID = "svc2.ftable_e" // service-2's broken/fixed node
	verifyGID = "svc3.ftable_g" // service-3's broken node (the sibling failure)
	verifyUID = "shared.u"      // an unchanged upstream present in production
)

// seedReleaseInParsing installs a check already advanced to Parsing so a
// HandleParsedManifest call exercises handleParseOK directly. Rehydrate pins
// exactly the fields the changed-set baseline reads (Kind, VerifiesReleaseID,
// ChangedProject) without driving the receive/advance/compile legs.
func seedReleaseInParsing(store *fakeStore, id, project string, fix bool, verifiesID string) {
	kind := releasecheck.KindCandidate
	if fix {
		kind = releasecheck.KindFix
	}
	store.SeedRelease(releasecheck.Rehydrate(releasecheck.RehydrateInput{
		ID:                id,
		Kind:              kind,
		Status:            releasecheck.StatusParsing,
		ImageTags:         map[string]string{project: "img-" + project},
		ChangedProject:    project,
		VerifiesReleaseID: verifiesID,
		ManifestKind:      release.ManifestKindDbt,
		Round:             1,
		CreatedAt:         time.Unix(90, 0).UTC(),
		Transitions:       []releasecheck.Transition{{To: releasecheck.StatusParsing, At: time.Unix(90, 0).UTC()}},
	}))
}

// seedRejectedOriginal installs the rejected release a fix's release
// check verifies: its candidate topology and the nodes its validation recorded not ok
// (failing_nodes). A node the fix did not touch is re-measured by the
// fix's release check only when it is absent from failing — the rejected release
// already proved it.
func seedRejectedOriginal(store *fakeStore, id, project string, candidate release.Topology, failing []string) {
	// A rejected release that never recorded a topology holds no reference.
	var ref release.TopologyRef
	if candidate != nil {
		ref = store.storeTopology(id, candidate)
	}
	store.SeedRelease(releasecheck.Rehydrate(releasecheck.RehydrateInput{
		ID:                id,
		Status:            releasecheck.StatusRejected,
		ImageTags:         map[string]string{project: "img-" + project},
		ChangedProject:    project,
		CandidateTopology: ref,
		FailingNodes:      failing,
		ManifestKind:      release.ManifestKindDbt,
		Round:             1,
		CreatedAt:         time.Unix(80, 0).UTC(),
		Transitions:       []releasecheck.Transition{{To: releasecheck.StatusRejected, At: time.Unix(85, 0).UTC()}},
	}))
}

// verifyProdTopo is production BEFORE the rejected release: it advanced past
// neither broken node, holding only the unchanged upstream.
func verifyProdTopo() release.Topology {
	return release.Topology{{UniqueID: verifyUID, ProjectName: "shared", ContentHash: "h_u"}}
}

// verifyRejectedCandidate is the rejected release's candidate: its own
// service-2 delta (broken ftable_e) plus service-3's ftable_g assembled
// unchanged from that project's production pointer (also broken).
func verifyRejectedCandidate() release.Topology {
	return release.Topology{
		{UniqueID: verifyUID, ProjectName: "shared", ContentHash: "h_u"},
		{UniqueID: verifyEID, ProjectName: "service-2", NodeType: "dbt-model", ContentHash: "e_broken"},
		{UniqueID: verifyGID, ProjectName: "service-3", NodeType: "dbt-model", ContentHash: "g_broken"},
	}
}

// verifyParsedTopo is the service-2 fix's assembled+parsed
// topology: the FIXED ftable_e (new hash) plus service-3's ftable_g still
// assembled UNCHANGED (identical to the rejected candidate's hash).
func verifyParsedTopo() release.Topology {
	return release.Topology{
		{UniqueID: verifyUID, ProjectName: "shared", ContentHash: "h_u"},
		{UniqueID: verifyEID, ProjectName: "service-2", NodeType: "dbt-model", ContentHash: "e_fixed"},
		{UniqueID: verifyGID, ProjectName: "service-3", NodeType: "dbt-model", ContentHash: "g_broken"},
	}
}

// TestHandleParsedManifest_OK_FixBaselinesOnVerifiedCandidate: a
// fix's release check verifying a rejected release re-checks only the nodes
// its fix changed relative to both the live release and the rejected candidate.
// The fixed node is checked; the sibling's still-broken node,
// byte-identical to the rejected candidate, is not.
func TestHandleParsedManifest_OK_FixBaselinesOnVerifiedCandidate(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"

	seedProd(t, deps, store, "prev", verifyProdTopo(), time.Unix(50, 0).UTC())
	seedRejectedOriginal(store, "orig", "service-2", verifyRejectedCandidate(), []string{verifyEID, verifyGID})
	seedReleaseInParsing(store, "verify2", "service-2", true, "orig")

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "verify2",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "verify2", verifyParsedTopo()),
	}))

	r, err := store.GetRelease("verify2")
	require.NoError(t, err)
	validIDs := r.ValidationNodeIDs()
	assert.Contains(t, validIDs, verifyEID,
		"the fix's own edit departs from the rejected candidate -> checked")
	assert.NotContains(t, validIDs, verifyGID,
		"the sibling's still-broken node matches the rejected candidate -> NOT checked again")
	assert.NotContains(t, validIDs, verifyUID,
		"an unchanged upstream is neither changed nor pulled into the build set")
}

// TestHandleParsedManifest_OK_CandidateDiffsAgainstProdOnly pins that the
// seed-set exclusion is confined to the fix-with-verifies path: a
// candidate release with the identical topology still diffs against
// the live release alone, so both nodes absent from production read as changed.
func TestHandleParsedManifest_OK_CandidateDiffsAgainstProdOnly(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"

	seedProd(t, deps, store, "prev", verifyProdTopo(), time.Unix(50, 0).UTC())
	seedReleaseInParsing(store, "prodrel", "service-2", false, "")

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "prodrel",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "prodrel", verifyParsedTopo()),
	}))

	r, err := store.GetRelease("prodrel")
	require.NoError(t, err)
	validIDs := r.ValidationNodeIDs()
	assert.Contains(t, validIDs, verifyEID, "a candidate release diffs against prod only")
	assert.Contains(t, validIDs, verifyGID,
		"absent from production, the sibling node is changed for a candidate release")
}

// TestHandleParsedManifest_OK_FixWithoutVerifiesDiffsAgainstProdOnly
// pins that a fix's release check that names no verified release keeps today's
// behavior (diff against the live release), so the seed-set derivation is
// genuinely gated on VerifiesReleaseID.
func TestHandleParsedManifest_OK_FixWithoutVerifiesDiffsAgainstProdOnly(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"

	seedProd(t, deps, store, "prev", verifyProdTopo(), time.Unix(50, 0).UTC())
	seedReleaseInParsing(store, "verifynv", "service-2", true, "")

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "verifynv",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "verifynv", verifyParsedTopo()),
	}))

	r, err := store.GetRelease("verifynv")
	require.NoError(t, err)
	validIDs := r.ValidationNodeIDs()
	assert.Contains(t, validIDs, verifyEID)
	assert.Contains(t, validIDs, verifyGID,
		"a fix's release check naming no verified release still diffs against prod, so the sibling is changed")
}

// TestHandleParsedManifest_OK_FixFallsBackWhenVerifiedReleaseUnreadable
// pins the graceful degradation: a fix's release check whose verified release
// cannot be read diffs against production instead of failing, so the sibling
// node is checked (a weaker but running check), mirroring
// assembleFor.
func TestHandleParsedManifest_OK_FixFallsBackWhenVerifiedReleaseUnreadable(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"

	seedProd(t, deps, store, "prev", verifyProdTopo(), time.Unix(50, 0).UTC())
	// "missing" is never seeded, so ReleaseCheckRepo().Get returns (nil, nil).
	seedReleaseInParsing(store, "verifymiss", "service-2", true, "missing")

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "verifymiss",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "verifymiss", verifyParsedTopo()),
	}))

	r, err := store.GetRelease("verifymiss")
	require.NoError(t, err)
	validIDs := r.ValidationNodeIDs()
	assert.Contains(t, validIDs, verifyEID)
	assert.Contains(t, validIDs, verifyGID,
		"an unreadable verified release falls back to a production diff, so the sibling is changed")
}

// TestHandleParsedManifest_OK_FixFallsBackWhenVerifiedCandidateEmpty
// pins the second fallback: a verified release that never parsed far enough
// to hold a candidate topology yields no rejected candidate to measure
// against, so the fix's release check diffs against production alone.
func TestHandleParsedManifest_OK_FixFallsBackWhenVerifiedCandidateEmpty(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"

	seedProd(t, deps, store, "prev", verifyProdTopo(), time.Unix(50, 0).UTC())
	seedRejectedOriginal(store, "origempty", "service-2", nil, nil) // no candidate topology
	seedReleaseInParsing(store, "verifyempty", "service-2", true, "origempty")

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "verifyempty",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "verifyempty", verifyParsedTopo()),
	}))

	r, err := store.GetRelease("verifyempty")
	require.NoError(t, err)
	validIDs := r.ValidationNodeIDs()
	assert.Contains(t, validIDs, verifyEID)
	assert.Contains(t, validIDs, verifyGID,
		"an empty verified candidate falls back to a production diff, so the sibling is changed")
}

// TestHandleParsedManifest_OK_FixRestoringProductionAfterCompileRejectionPasses
// pins the compile-lane fix path within the parse leg. The verified
// release was rejected at compile, so it never parsed and holds no candidate
// topology; the fix's release check therefore diffs against production alone.
// The fix restores the broken model to exactly its promoted content, so that
// diff is empty — and because the fix's topology is
// production's own code, the fix is proven (the fix's release check already
// compiled it), so the check ends passed rather than failed as unmeasured.
func TestHandleParsedManifest_OK_FixRestoringProductionAfterCompileRejectionPasses(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"

	prod := release.Topology{
		{UniqueID: "core.read_order", ProjectName: "core", NodeType: "dbt-model", ContentHash: "h_read_order"},
	}
	seedProd(t, deps, store, "prev", prod, time.Unix(50, 0).UTC())
	seedRejectedOriginal(store, "origcompile", "core", nil, nil) // rejected at compile: no candidate topology
	seedReleaseInParsing(store, "verifyfix", "core", true, "origcompile")

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "verifyfix",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "verifyfix", prod), // the fix restored the model to its promoted content
	}))

	r, err := store.GetRelease("verifyfix")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusPassed, r.Status(),
		"a fix that restores a compile-broken model to its promoted content is proven, not unmeasured")
	assert.Empty(t, r.FailReason())
	assert.Equal(t, 1, r.CandidateTopologyRef().NodeCount, "the parsed topology is persisted on the fix's passed release check")
	for _, e := range outboxEntries(store) {
		assert.NotEqual(t, streams.ReleaseRejectedV1, e.StreamName, "a proven fix must not be reported as a failed try")
		assert.NotEqual(t, streams.ReleasePromotedV1, e.StreamName, "a fix's release check never promotes")
	}
	assert.Equal(t, "prev", store.GetLiveRelease().ReleaseID(),
		"a fix's passed release check must not advance the live release")
	assert.Equal(t, "passed", outcomeOf(t, findEntry(t, store, streams.ReleaseCheckFinishedV1)))
}

// verifyHID is a node owned by neither the fix's own project nor
// the sibling failure: an unrelated node that another release promoted to
// production AFTER the rejection this fix's release check verifies.
const verifyHID = "svc4.ftable_h"

// TestHandleParsedManifest_OK_FixBaselinePrefersNewerProdOverRejectedCandidate
// covers the live release advancing past a node between the rejection and this
// fix's parse (an unrelated project promoting in the
// meantime). The fix's release check assembles that node at its live
// production hash, so it matches the live release and is absent from the
// diff against it — never a seed even though it still differs from the
// rejected candidate's stale copy. Without that, a live, already-promoted
// node would be dragged into a fix-only release check.
func TestHandleParsedManifest_OK_FixBaselinePrefersNewerProdOverRejectedCandidate(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"

	// The live release already carries H's NEW hash: some other release promoted it
	// after the rejection below.
	prod := release.Topology{
		{UniqueID: verifyUID, ProjectName: "shared", ContentHash: "h_u"},
		{UniqueID: verifyHID, ProjectName: "service-4", NodeType: "dbt-model", ContentHash: "h_new"},
	}
	// The rejected candidate is a point-in-time snapshot from before that
	// promotion: it still holds H's OLD hash.
	rejectedCandidate := release.Topology{
		{UniqueID: verifyUID, ProjectName: "shared", ContentHash: "h_u"},
		{UniqueID: verifyEID, ProjectName: "service-2", NodeType: "dbt-model", ContentHash: "e_broken"},
		{UniqueID: verifyGID, ProjectName: "service-3", NodeType: "dbt-model", ContentHash: "g_broken"},
		{UniqueID: verifyHID, ProjectName: "service-4", NodeType: "dbt-model", ContentHash: "h_old"},
	}
	// The fix's release check assembles H from the live release (its NEW hash), same
	// as any other unrelated, already-live node.
	parsed := release.Topology{
		{UniqueID: verifyUID, ProjectName: "shared", ContentHash: "h_u"},
		{UniqueID: verifyEID, ProjectName: "service-2", NodeType: "dbt-model", ContentHash: "e_fixed"},
		{UniqueID: verifyGID, ProjectName: "service-3", NodeType: "dbt-model", ContentHash: "g_broken"},
		{UniqueID: verifyHID, ProjectName: "service-4", NodeType: "dbt-model", ContentHash: "h_new"},
	}

	seedProd(t, deps, store, "prev", prod, time.Unix(50, 0).UTC())
	seedRejectedOriginal(store, "origpromoted", "service-2", rejectedCandidate, []string{verifyEID, verifyGID})
	seedReleaseInParsing(store, "verifypromoted", "service-2", true, "origpromoted")

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "verifypromoted",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "verifypromoted", parsed),
	}))

	r, err := store.GetRelease("verifypromoted")
	require.NoError(t, err)
	validIDs := r.ValidationNodeIDs()
	assert.Contains(t, validIDs, verifyEID,
		"the fix's own edit still departs from the rejected candidate -> checked")
	assert.NotContains(t, validIDs, verifyGID,
		"the sibling's still-broken node matches the rejected candidate -> NOT checked again")
	assert.NotContains(t, validIDs, verifyHID,
		"an unrelated node promoted to production since the rejection matches the live release, so it is absent from the changed-vs-prod set and never a seed, over the stale rejected candidate -> NOT checked again")
}

// verifySID is an ESTABLISHED sibling node: the sibling project's failing
// node MODIFIES a node that already exists in production, so the live release
// holds it at its pre-rejection hash rather than it being absent. This is
// the case the absent-sibling fixture (verifyGID, new in production) does
// not cover.
const verifySID = "svc3.ftable_s"

// TestHandleParsedManifest_OK_FixExcludesEstablishedSiblingModification
// is the established-sibling case: a two-project fix where the sibling
// project's failing node edits an EXISTING production node. The live release
// holds that node at its pre-rejection hash (s_old), the rejected candidate
// holds the sibling's still-broken edit (s_broken), and this fix's release
// check (for the OTHER project) assembles the sibling unchanged from the
// rejected candidate (s_broken). The sibling differs from the live release, so a
// baseline of the live release alone, or one where the live release wins, would re-validate it and
// re-fail the fix's release check on a node its fix was never about — sinking
// the good fix. The sibling is in the rejected release's failing_nodes and the
// fix did not touch it (it matches the rejected candidate), so FixBuildSets
// leaves it out and builds it from production. The fix's own node, which the
// fix touched, is still checked.
func TestHandleParsedManifest_OK_FixExcludesEstablishedSiblingModification(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"

	// The live release holds the sibling node S at its pre-rejection hash: the
	// sibling's failure MODIFIES this existing node rather than adding it.
	prod := release.Topology{
		{UniqueID: verifyUID, ProjectName: "shared", ContentHash: "h_u"},
		{UniqueID: verifySID, ProjectName: "service-3", NodeType: "dbt-model", ContentHash: "s_old"},
	}
	// The rejected candidate carries this project's own broken delta (e_broken)
	// plus the sibling's still-broken modification (s_broken).
	rejectedCandidate := release.Topology{
		{UniqueID: verifyUID, ProjectName: "shared", ContentHash: "h_u"},
		{UniqueID: verifyEID, ProjectName: "service-2", NodeType: "dbt-model", ContentHash: "e_broken"},
		{UniqueID: verifySID, ProjectName: "service-3", NodeType: "dbt-model", ContentHash: "s_broken"},
	}
	// This fix's release check fixes service-2 (e_fixed) and assembles the
	// sibling UNCHANGED from the rejected candidate (s_broken), because
	// service-3's fix ships on a separate release check.
	parsed := release.Topology{
		{UniqueID: verifyUID, ProjectName: "shared", ContentHash: "h_u"},
		{UniqueID: verifyEID, ProjectName: "service-2", NodeType: "dbt-model", ContentHash: "e_fixed"},
		{UniqueID: verifySID, ProjectName: "service-3", NodeType: "dbt-model", ContentHash: "s_broken"},
	}

	seedProd(t, deps, store, "prev", prod, time.Unix(50, 0).UTC())
	seedRejectedOriginal(store, "origestab", "service-2", rejectedCandidate, []string{verifyEID, verifySID})
	seedReleaseInParsing(store, "verifyestab", "service-2", true, "origestab")

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "verifyestab",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "verifyestab", parsed),
	}))

	r, err := store.GetRelease("verifyestab")
	require.NoError(t, err)
	validIDs := r.ValidationNodeIDs()
	assert.Contains(t, validIDs, verifyEID,
		"the fix's own edit departs from both the live release and the rejected candidate -> checked")
	assert.NotContains(t, validIDs, verifySID,
		"the sibling's still-broken modification differs from the live release (which holds it at its pre-rejection hash) but matches the rejected candidate and is in its failing_nodes, so the seed set leaves it out and builds it from production -> NOT checked again")
	assert.NotContains(t, validIDs, verifyUID,
		"an unchanged upstream is neither changed nor pulled into the build set")
}

// TestHandleParsedManifest_OK_FixRebuildsTheRejectedReleasesValidatedChange:
// the rejected release changed verifyMID (validated ok) and that change broke
// its consumer verifyDID in another project. A fix's release check of a fix at
// verifyDID must rebuild verifyMID from the candidate — build_from_sql, not
// build_from_prod — or the consumer is measured against production's old shape.
func TestHandleParsedManifest_OK_FixRebuildsTheRejectedReleasesValidatedChange(t *testing.T) {
	const (
		verifyMID = "svc2.changed_ok"
		verifyDID = "svc3.consumer"
	)
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"

	prod := release.Topology{
		{UniqueID: verifyUID, ProjectName: "shared", ContentHash: "h_u"},
		{UniqueID: verifyMID, ProjectName: "service-2", NodeType: "dbt-model", ContentHash: "m_old"},
		{UniqueID: verifyDID, ProjectName: "service-3", NodeType: "dbt-model", ContentHash: "d_old", UpstreamUniqueIDs: []string{verifyMID}},
	}
	rejected := release.Topology{
		{UniqueID: verifyUID, ProjectName: "shared", ContentHash: "h_u"},
		{UniqueID: verifyMID, ProjectName: "service-2", NodeType: "dbt-model", ContentHash: "m_new"},
		{UniqueID: verifyDID, ProjectName: "service-3", NodeType: "dbt-model", ContentHash: "d_old", UpstreamUniqueIDs: []string{verifyMID}},
	}
	parsed := release.Topology{
		{UniqueID: verifyUID, ProjectName: "shared", ContentHash: "h_u"},
		{UniqueID: verifyMID, ProjectName: "service-2", NodeType: "dbt-model", ContentHash: "m_new"},
		{UniqueID: verifyDID, ProjectName: "service-3", NodeType: "dbt-model", ContentHash: "d_fixed", UpstreamUniqueIDs: []string{verifyMID}},
	}

	seedProd(t, deps, store, "prev", prod, time.Unix(50, 0).UTC())
	seedRejectedOriginal(store, "origok", "service-2", rejected, []string{verifyDID})
	seedReleaseInParsing(store, "verifyok", "service-3", true, "origok")

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "verifyok",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "verifyok", parsed),
	}))

	r, err := store.GetRelease("verifyok")
	require.NoError(t, err)
	validIDs := r.ValidationNodeIDs()
	assert.Contains(t, validIDs, verifyMID, "the rejected release changed it and validated it ok -> rebuilt from the candidate")
	assert.Contains(t, validIDs, verifyDID, "the fix's own edit -> rebuilt")
	assert.NotContains(t, validIDs, verifyUID, "an unchanged node is neither changed nor pulled in")

	entry := findEntry(t, store, streams.ValidationRequestedV1)
	require.NotNil(t, entry)
	var payload struct {
		Nodes []struct {
			UniqueID     string `json:"unique_id"`
			ValidationOp string `json:"validation_op"`
			ChangedByFix bool   `json:"changed_by_fix"`
		} `json:"nodes"`
	}
	require.NoError(t, json.Unmarshal(entry.Payload, &payload))
	ops := map[string]string{}
	changedByFix := map[string]bool{}
	for _, n := range payload.Nodes {
		ops[n.UniqueID] = n.ValidationOp
		changedByFix[n.UniqueID] = n.ChangedByFix
	}
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromSQL), ops[verifyMID], "the validated change is built from its candidate SQL, never built from production")
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromSQL), ops[verifyDID])
	assert.True(t, changedByFix[verifyDID], "the fix's own edit runs the fix's code")
	assert.False(t, changedByFix[verifyMID], "the rejected release's validated change is not the fix's code: its project's own login builds it")
}

// TestHandleParsedManifest_OK_FixLeavesTheRejectedReleasesSkippedNodeAlone:
// a node the rejected release changed but SKIPPED (its own upstream failed) is
// as unproven as a failed one. Untouched by the fix, it is not re-measured.
func TestHandleParsedManifest_OK_FixLeavesTheRejectedReleasesSkippedNodeAlone(t *testing.T) {
	const (
		verifyXID = "svc3.broken_upstream"
		verifyKID = "svc3.skipped_consumer"
	)
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"

	prod := release.Topology{
		{UniqueID: verifyUID, ProjectName: "shared", ContentHash: "h_u"},
		{UniqueID: verifyXID, ProjectName: "service-3", NodeType: "dbt-model", ContentHash: "x_old"},
		{UniqueID: verifyKID, ProjectName: "service-3", NodeType: "dbt-model", ContentHash: "k_old", UpstreamUniqueIDs: []string{verifyXID}},
	}
	rejected := release.Topology{
		{UniqueID: verifyUID, ProjectName: "shared", ContentHash: "h_u"},
		{UniqueID: verifyEID, ProjectName: "service-2", NodeType: "dbt-model", ContentHash: "e_broken"},
		{UniqueID: verifyXID, ProjectName: "service-3", NodeType: "dbt-model", ContentHash: "x_broken"},
		{UniqueID: verifyKID, ProjectName: "service-3", NodeType: "dbt-model", ContentHash: "k_new", UpstreamUniqueIDs: []string{verifyXID}},
	}
	parsed := release.Topology{
		{UniqueID: verifyUID, ProjectName: "shared", ContentHash: "h_u"},
		{UniqueID: verifyEID, ProjectName: "service-2", NodeType: "dbt-model", ContentHash: "e_fixed"},
		{UniqueID: verifyXID, ProjectName: "service-3", NodeType: "dbt-model", ContentHash: "x_broken"},
		{UniqueID: verifyKID, ProjectName: "service-3", NodeType: "dbt-model", ContentHash: "k_new", UpstreamUniqueIDs: []string{verifyXID}},
	}

	seedProd(t, deps, store, "prev", prod, time.Unix(50, 0).UTC())
	seedRejectedOriginal(store, "origskip", "service-2", rejected, []string{verifyEID, verifyXID, verifyKID})
	seedReleaseInParsing(store, "verifyskip", "service-2", true, "origskip")

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "verifyskip",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "verifyskip", parsed),
	}))

	r, err := store.GetRelease("verifyskip")
	require.NoError(t, err)
	validIDs := r.ValidationNodeIDs()
	assert.Contains(t, validIDs, verifyEID, "the fix's own edit -> rebuilt")
	assert.NotContains(t, validIDs, verifyXID, "the sibling's still-broken node is left to its own release check")
	assert.NotContains(t, validIDs, verifyKID, "a node the rejected release skipped is unproven and untouched -> not re-measured")
}

// TestHandleParsedManifest_OK_FixDoesNotDragASiblingInThroughAContextRebuild:
// the connected-sibling case. A shared ancestor A (verifyAncID) is changed by
// the rejected release and validated ok, and its change broke TWO consumers in
// two other projects: B (verifyFixID), which this check fixes, and C (verifySibID),
// whose fix ships on a separate check and is still broken. Rebuilding A for
// context must NOT expand this check's validation scope down A's OTHER edge to C:
// only A's descendants that are also in the fix's own closure belong to this
// check. Were A a scope seed, DescendantsClosure(A) would pull C back in as
// build_from_sql and re-fail this check on C's unfixed fault.
func TestHandleParsedManifest_OK_FixDoesNotDragASiblingInThroughAContextRebuild(t *testing.T) {
	const (
		verifyAncID = "svc2.shared_ancestor"  // A: changed by the rejected release, validated ok
		verifyFixID = "svc3.fixed_consumer"   // B: this check's fix, downstream of A
		verifySibID = "svc4.sibling_consumer" // C: still-broken sibling, downstream of A, separate check
	)
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"

	prod := release.Topology{
		{UniqueID: verifyUID, ProjectName: "shared", ContentHash: "h_u"},
		{UniqueID: verifyAncID, ProjectName: "service-2", NodeType: "dbt-model", ContentHash: "a_old"},
		{UniqueID: verifyFixID, ProjectName: "service-3", NodeType: "dbt-model", ContentHash: "b_old", UpstreamUniqueIDs: []string{verifyAncID}},
		{UniqueID: verifySibID, ProjectName: "service-4", NodeType: "dbt-model", ContentHash: "c_old", UpstreamUniqueIDs: []string{verifyAncID}},
	}
	// The rejected release changed A (validated ok) which broke B and C.
	rejected := release.Topology{
		{UniqueID: verifyUID, ProjectName: "shared", ContentHash: "h_u"},
		{UniqueID: verifyAncID, ProjectName: "service-2", NodeType: "dbt-model", ContentHash: "a_new"},
		{UniqueID: verifyFixID, ProjectName: "service-3", NodeType: "dbt-model", ContentHash: "b_old", UpstreamUniqueIDs: []string{verifyAncID}},
		{UniqueID: verifySibID, ProjectName: "service-4", NodeType: "dbt-model", ContentHash: "c_broken", UpstreamUniqueIDs: []string{verifyAncID}},
	}
	// This service-3 fix's release check fixes B, rebuilds A at its candidate shape for
	// context, and assembles C UNCHANGED (still broken) from the rejected candidate.
	parsed := release.Topology{
		{UniqueID: verifyUID, ProjectName: "shared", ContentHash: "h_u"},
		{UniqueID: verifyAncID, ProjectName: "service-2", NodeType: "dbt-model", ContentHash: "a_new"},
		{UniqueID: verifyFixID, ProjectName: "service-3", NodeType: "dbt-model", ContentHash: "b_fixed", UpstreamUniqueIDs: []string{verifyAncID}},
		{UniqueID: verifySibID, ProjectName: "service-4", NodeType: "dbt-model", ContentHash: "c_broken", UpstreamUniqueIDs: []string{verifyAncID}},
	}

	seedProd(t, deps, store, "prev", prod, time.Unix(50, 0).UTC())
	seedRejectedOriginal(store, "origconn", "service-2", rejected, []string{verifyFixID, verifySibID})
	seedReleaseInParsing(store, "verifyconn", "service-3", true, "origconn")

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "verifyconn",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "verifyconn", parsed),
	}))

	r, err := store.GetRelease("verifyconn")
	require.NoError(t, err)
	validIDs := r.ValidationNodeIDs()
	assert.Contains(t, validIDs, verifyFixID, "the fix's own edit -> scope, rebuilt")
	assert.Contains(t, validIDs, verifyAncID, "the changed ancestor is rebuilt for context, as an ancestor of the fix")
	assert.NotContains(t, validIDs, verifySibID,
		"the still-broken sibling is downstream of the shared ancestor but not of the fix, so the context rebuild must not drag it into this check")

	entry := findEntry(t, store, streams.ValidationRequestedV1)
	require.NotNil(t, entry)
	var payload struct {
		Nodes []struct {
			UniqueID     string `json:"unique_id"`
			ValidationOp string `json:"validation_op"`
		} `json:"nodes"`
	}
	require.NoError(t, json.Unmarshal(entry.Payload, &payload))
	ops := map[string]string{}
	for _, n := range payload.Nodes {
		ops[n.UniqueID] = n.ValidationOp
	}
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromSQL), ops[verifyAncID], "the context ancestor is built from its candidate SQL")
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromSQL), ops[verifyFixID])
	_, sawSibling := ops[verifySibID]
	assert.False(t, sawSibling, "the still-broken sibling is not in the validation request at all; nodes=%v", ops)
}

// An artifact that is gone can never be read: the release is rejected with
// internal_error through the parse failure path and the check is not left parsing.
func TestHandleParsedManifest_MissingArtifactRejectsAsInternalError(t *testing.T) {
	deps, store := seedToParsing(t, "rMiss", map[string]string{"svc-a": "sha-a"})

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rMiss", Status: "ok",
		TopologyRef: release.TopologyRef{URI: "s3://continuo/tenants/default/topologies/rMiss/topology.json.gz", SHA256: "abc", NodeCount: 2},
	}))

	r, err := store.GetRelease("rMiss")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, string(pkg_model.RejectReasonInternalError), r.FailReason())
	assert.Contains(t, r.FailDetail(), "rMiss/topology.json.gz")
	require.NotNil(t, findEntry(t, store, streams.ReleaseRejectedV1))
	assert.Equal(t, "rejected", outcomeOf(t, lastEntryOn(store, streams.ReleaseCheckFinishedV1)))
}

func TestHandleParsedManifest_CorruptArtifactRejectsAsInternalError(t *testing.T) {
	deps, store := seedToParsing(t, "rBad", map[string]string{"svc-a": "sha-a"})
	ref := putTopology(t, deps, "rBad", release.Topology{{UniqueID: "a", ProjectName: "svc-a", ImageTag: "sha-a"}})
	ref.SHA256 = "0000"

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rBad", Status: "ok", TopologyRef: ref,
	}))

	r, err := store.GetRelease("rBad")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, string(pkg_model.RejectReasonInternalError), r.FailReason())
}

func TestHandleParsedManifest_ResultNamingNoArtifactRejects(t *testing.T) {
	deps, store := seedToParsing(t, "rNone", map[string]string{"svc-a": "sha-a"})

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rNone", Status: "ok",
	}))

	r, err := store.GetRelease("rNone")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, string(pkg_model.RejectReasonInternalError), r.FailReason())
}

// An unreachable object store is not the release's fault: the handler returns
// the error (the consumer pauses and redelivers) and the check stays parsing.
func TestHandleParsedManifest_UnreachableArtifactStoreLeavesTheCheckParsing(t *testing.T) {
	deps, store := seedToParsing(t, "rDown", map[string]string{"svc-a": "sha-a"})
	ref := putTopology(t, deps, "rDown", release.Topology{{UniqueID: "a", ProjectName: "svc-a", ImageTag: "sha-a"}})
	store.topologies.failLoad(ref.URI, storeOutage{})
	before := len(store.OutboxEntries())

	err := parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rDown", Status: "ok", TopologyRef: ref,
	})
	require.Error(t, err)
	var status interface{ HTTPStatusCode() int }
	require.True(t, errors.As(err, &status), "the outage must keep its status code so the consumer classifies it as infrastructure")

	r, getErr := store.GetRelease("rDown")
	require.NoError(t, getErr)
	assert.Equal(t, releasecheck.StatusParsing, r.Status())
	assert.Len(t, store.OutboxEntries(), before, "nothing is emitted for a parse result that could not be read")
}

// A resolved topology with no nodes is still a topology: its artifact
// (node_count 0) is a reference like any other, never mistaken for "no
// artifact", so the release is not rejected as unreadable.
func TestHandleParsedManifest_OK_ZeroNodeArtifactIsAReference(t *testing.T) {
	deps, store := seedToParsing(t, "rEmpty", map[string]string{"svc-a": "sha-a"})
	ref := putTopology(t, deps, "rEmpty", release.Topology{})
	require.Equal(t, 0, ref.NodeCount)

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rEmpty", Status: "ok", TopologyRef: ref,
	}))

	r, err := store.GetRelease("rEmpty")
	require.NoError(t, err)
	assert.NotEqual(t, string(pkg_model.RejectReasonInternalError), r.FailReason(), "an empty topology is not an unreadable one")
	assert.Equal(t, ref, r.CandidateTopologyRef())
}

func TestHandleParsedManifest_OK_RecordsTheTopologyRef(t *testing.T) {
	deps, store := seedToParsing(t, "rRef", map[string]string{"svc-a": "sha-a"})
	ref := putTopology(t, deps, "rRef", release.Topology{{UniqueID: "a", ProjectName: "svc-a", ImageTag: "sha-a", UpstreamUniqueIDs: []string{}}})

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rRef", Status: "ok", TopologyRef: ref,
	}))

	r, err := store.GetRelease("rRef")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusValidating, r.Status())
	assert.Equal(t, ref, r.CandidateTopologyRef())
}

// A fix's release check baseline is the verified release's artifact. When
// that artifact cannot be read the fix's release check still runs, measured against
// production alone, exactly as when the verified release is gone.
func TestHandleParsedManifest_OK_FixFallsBackWhenTheVerifiedArtifactIsUnreadable(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"
	seedProd(t, deps, store, "prev", verifyProdTopo(), time.Unix(50, 0).UTC())
	seedRejectedOriginal(store, "origcorrupt", "service-2", verifyRejectedCandidate(), []string{verifyEID})
	orig, err := store.GetRelease("origcorrupt")
	require.NoError(t, err)
	store.topologies.failLoad(orig.CandidateTopologyRef().URI, fmt.Errorf("%w: tampered", ports.ErrTopologyArtifactCorrupt))
	seedReleaseInParsing(store, "verifycorrupt", "service-2", true, "origcorrupt")

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "verifycorrupt", Status: "ok", TopologyRef: putTopology(t, deps, "verifycorrupt", verifyParsedTopo()),
	}))

	r, err := store.GetRelease("verifycorrupt")
	require.NoError(t, err)
	assert.Contains(t, r.ValidationNodeIDs(), verifyGID,
		"an unreadable verified artifact falls back to a production diff, so the sibling is changed")
}

// An unreachable store while reading the verified release's artifact is not a
// reason to measure a fix against the wrong baseline: the handler returns the
// error and the check stays parsing until the store answers.
func TestHandleParsedManifest_OK_FixWaitsForAnUnreachableArtifactStore(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"
	seedProd(t, deps, store, "prev", verifyProdTopo(), time.Unix(50, 0).UTC())
	seedRejectedOriginal(store, "origdown", "service-2", verifyRejectedCandidate(), []string{verifyEID})
	orig, err := store.GetRelease("origdown")
	require.NoError(t, err)
	store.topologies.failLoad(orig.CandidateTopologyRef().URI, storeOutage{})
	seedReleaseInParsing(store, "verifydown", "service-2", true, "origdown")

	err = parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "verifydown", Status: "ok", TopologyRef: putTopology(t, deps, "verifydown", verifyParsedTopo()),
	})
	require.Error(t, err)
	r, getErr := store.GetRelease("verifydown")
	require.NoError(t, getErr)
	assert.Equal(t, releasecheck.StatusParsing, r.Status())
}

// The diff against production reads the live release's artifact: a
// node whose hash matches the production artifact is not changed, so only the
// new node is in scope and its unchanged upstream is built as its ancestor.
func TestHandleParsedManifest_DiffReadsTheProductionArtifact(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"svc-a": "sha-a"})
	seedProd(t, deps, store, "prev", release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", ContentHash: "h", UpstreamUniqueIDs: []string{}},
	}, time.Unix(50, 0).UTC())

	topo := release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", ContentHash: "h", UpstreamUniqueIDs: []string{}},
		{UniqueID: "b", ProjectName: "svc-a", ContentHash: "new", UpstreamUniqueIDs: []string{"a"}},
	}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rA", Status: "ok", TopologyRef: putTopology(t, deps, "rA", topo),
	}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"a", "b"}, r.ValidationNodeIDs(), "b is new; a is validated only as b's upstream")
}

// A live release that names a release but references no artifact gives the
// parse no topology to diff against: it fails loudly instead of treating
// production as empty and validating everything.
func TestHandleParsedManifest_ProdWithoutArtifactIsAnError(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"svc-a": "sha-a"})
	store.SeedLiveRelease(release.RehydrateLiveRelease("rLegacy", release.TopologyRef{}, 0, time.Unix(50, 0).UTC()))

	topo := release.Topology{{UniqueID: "a", ProjectName: "svc-a", UpstreamUniqueIDs: []string{}}}
	err := parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rA", Status: "ok", TopologyRef: putTopology(t, deps, "rA", topo),
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "live release rLegacy references no topology artifact")
}

func TestHandleParsedManifest_Rebaseline_PromotesWithBothFlags(t *testing.T) {
	deps, store := seedToParsingBootstrap(t, "rRebase", map[string]string{"svc-a": "sha-a"},
		func(in *handlers.ReceiveCandidateInput) { in.Rebaseline = true })
	topo := release.Topology{{UniqueID: "a", ProjectName: "svc-a", UpstreamUniqueIDs: []string{}}}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rRebase", Status: "ok", TopologyRef: putTopology(t, deps, "rRebase", topo),
		CodeBundleURI: "s3://continuo/code-bundles/rRebase/bundle.json",
	}))
	p := promotedEvent(t, lastEntryOn(store, streams.ReleasePromotedV1))
	assert.True(t, p.Bootstrap)
	assert.True(t, p.Rebaseline)
}

// fxReleaseTopologies returns the design's seed reload example: production
// holds analytics.seed_fx_rates_eur, and the candidate adds the column source
// to it, beside two views and a table that read it.
func fxReleaseTopologies() (candidate, prod release.Topology) {
	yes := true
	prodSeed := release.Node{UniqueID: "analytics.seed_fx_rates_eur", ProjectName: "finance", NodeType: "dbt-seed", Materialized: "seed", FullRefresh: &yes,
		SchemaName: "analytics", TableName: "seed_fx_rates_eur", ContentHash: "sha256:9c2b", SeedColumnsHash: "sha256:e5a0", Schedule: "seed",
		SeedColumns: []release.SeedColumn{{Name: "currency"}, {Name: "rate_date"}, {Name: "rate_to_eur"}}}
	candSeed := prodSeed
	candSeed.ContentHash, candSeed.SeedColumnsHash = "sha256:71fe", "sha256:0d3c"
	candSeed.SeedColumns = append(append([]release.SeedColumn{}, prodSeed.SeedColumns...), release.SeedColumn{Name: "source"})
	candidate = release.Topology{
		candSeed,
		{UniqueID: "analytics.fx_rates_current", ProjectName: "finance", NodeType: "dbt-model", Materialized: "view", Schedule: "hourly",
			SchemaName: "analytics", TableName: "fx_rates_current", ContentHash: "sha256:c1", UpstreamUniqueIDs: []string{"analytics.seed_fx_rates_eur"}},
		{UniqueID: "analytics.fx_rates_latest_eur", ProjectName: "finance", NodeType: "dbt-model", Materialized: "view", Schedule: "hourly",
			SchemaName: "analytics", TableName: "fx_rates_latest_eur", ContentHash: "sha256:c2", UpstreamUniqueIDs: []string{"analytics.fx_rates_current"}},
		{UniqueID: "analytics.fx_transactions_eur", ProjectName: "finance", NodeType: "dbt-model", Materialized: "table", Schedule: "daily",
			SchemaName: "analytics", TableName: "fx_transactions_eur", ContentHash: "sha256:c3", UpstreamUniqueIDs: []string{"analytics.seed_fx_rates_eur"}},
	}
	return candidate, release.Topology{prodSeed}
}

func TestHandleParsedManifest_StoresTheNoticesOfEachDroppingSeed(t *testing.T) {
	deps, store := seedToParsing(t, "rel-notice", map[string]string{"finance": "sha-f"})
	candidate, prod := fxReleaseTopologies()
	seedProd(t, deps, store, "prev", prod, time.Unix(50, 0).UTC())

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rel-notice", Status: "ok", TopologyRef: putTopology(t, deps, "rel-notice", candidate),
	}))

	r, err := store.GetRelease("rel-notice")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusSeedBuilding, r.Status())
	require.Len(t, r.Notices(), 1)
	n := r.Notices()[0]
	assert.Equal(t, "analytics.seed_fx_rates_eur", n.NodeID)
	assert.Equal(t, "reloads", n.Prediction)
	assert.False(t, n.Unvalidated)
	assert.Len(t, n.Rebuilds, 2)
}

func TestEmitSeedBuildRequested_CarriesAReportDependentsCheckForEachNoticedSeed(t *testing.T) {
	deps, store := seedToParsing(t, "rel-dependents-check", map[string]string{"finance": "sha-f"})
	candidate, prod := fxReleaseTopologies()
	// A second changed seed whose load drops nothing has no notice.
	prodZones := release.Node{UniqueID: "analytics.seed_zones", ProjectName: "finance", NodeType: "dbt-seed", Materialized: "seed",
		SchemaName: "analytics", TableName: "seed_zones", ContentHash: "sha256:aa01", SeedColumnsHash: "sha256:bb02", Schedule: "seed"}
	candZones := prodZones
	candZones.ContentHash = "sha256:aa02"
	candidate = append(candidate, candZones)
	prod = append(prod, prodZones)
	seedProd(t, deps, store, "prev", prod, time.Unix(50, 0).UTC())

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rel-dependents-check", Status: "ok", TopologyRef: putTopology(t, deps, "rel-dependents-check", candidate),
	}))

	var payload struct {
		Seeds []map[string]json.RawMessage `json:"seeds"`
	}
	require.NoError(t, json.Unmarshal(findEntry(t, store, streams.SeedBuildRequestedV1).Payload, &payload))
	require.Len(t, payload.Seeds, 2)
	assert.JSONEq(t, `"analytics.seed_fx_rates_eur"`, string(payload.Seeds[0]["unique_id"]))
	assert.JSONEq(t, `{"mode":"report","engine_family":"schema_bound","relation":"analytics.seed_fx_rates_eur","allowed":["analytics.fx_rates_current","analytics.fx_rates_latest_eur"],"acknowledged":[]}`,
		string(payload.Seeds[0]["dependents_check"]))
	assert.JSONEq(t, `"analytics.seed_zones"`, string(payload.Seeds[1]["unique_id"]))
	assert.NotContains(t, payload.Seeds[1], "dependents_check")
}

func TestHandleParsedManifest_ABootstrapStoresNoticesToo(t *testing.T) {
	deps, store := seedToParsingBootstrap(t, "rel-boot-notice", map[string]string{"finance": "sha-f"})
	candidate, prod := fxReleaseTopologies()
	seedProd(t, deps, store, "prev", prod, time.Unix(50, 0).UTC())

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rel-boot-notice", Status: "ok", TopologyRef: putTopology(t, deps, "rel-boot-notice", candidate),
	}))

	r, err := store.GetRelease("rel-boot-notice")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusPromoted, r.Status())
	require.Len(t, r.Notices(), 1)
	assert.True(t, r.Notices()[0].Unvalidated, "a bootstrap skips validation, so its column change is unvalidated")
}

// A bootstrap with nothing in production has no seed to compare against, so
// it has no notice.
func TestHandleParsedManifest_ABootstrapOnAnEmptyProductionHasNoNotice(t *testing.T) {
	deps, store := seedToParsingBootstrap(t, "rel-boot-empty", map[string]string{"finance": "sha-f"})
	candidate, _ := fxReleaseTopologies()

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rel-boot-empty", Status: "ok", TopologyRef: putTopology(t, deps, "rel-boot-empty", candidate),
	}))

	r, err := store.GetRelease("rel-boot-empty")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusPromoted, r.Status())
	assert.Empty(t, r.Notices())
}

func TestHandleParsedManifest_ARebaselineStoresNoNotices(t *testing.T) {
	deps, store := seedToParsingBootstrap(t, "rel-rebase-notice", map[string]string{"finance": "sha-f"},
		func(in *handlers.ReceiveCandidateInput) { in.Rebaseline = true })
	var logBuf bytes.Buffer
	deps.Logger = slog.New(slog.NewTextHandler(&logBuf, nil))
	candidate, prod := fxReleaseTopologies()
	seedProd(t, deps, store, "prev", prod, time.Unix(50, 0).UTC())

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rel-rebase-notice", Status: "ok", TopologyRef: putTopology(t, deps, "rel-rebase-notice", candidate),
	}))

	r, err := store.GetRelease("rel-rebase-notice")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusPromoted, r.Status())
	assert.Empty(t, r.Notices())
	// GET /releases/{id} renders the stored notices through this mapping.
	body, err := json.Marshal(map[string]any{"notices": serialization.NoticesFromDomain(r.Notices())})
	require.NoError(t, err)
	assert.JSONEq(t, `{"notices":[]}`, string(body))
	assert.Contains(t, logBuf.String(), "rebaseline release: no seed reload notices")
	assert.Contains(t, logBuf.String(), "release_id=rel-rebase-notice")
}

// Every leg request names the project the release check releases, whose
// roles its compile and schema Jobs run with, and says whether the check is a
// fix's; a fix's validation request marks the node the fix changed, whose
// Job runs the fix's code with the releasing project's verify login.
func TestHandleParsedManifest_LegRequestsNameTheReleasingProjectAndTheFixMark(t *testing.T) {
	seedTopo := release.Topology{
		{UniqueID: "seed.core.fx", ProjectName: "core", NodeType: "dbt-seed", SchemaName: "analytics", TableName: "fx", ContentHash: "hash-fx-NEW"},
	}
	modelTopo := release.Topology{
		{UniqueID: "model.core.report", ProjectName: "core", NodeType: "dbt-model", SchemaName: "fin", TableName: "report", ContentHash: "hash-rep-NEW"},
	}
	for _, c := range []struct {
		name   string
		fix    bool
		topo   release.Topology
		stream string
	}{
		{"a fix's seed build", true, seedTopo, streams.SeedBuildRequestedV1},
		{"a candidate release's seed build", false, seedTopo, streams.SeedBuildRequestedV1},
		{"a fix's validation", true, modelTopo, streams.ValidationRequestedV1},
		{"a candidate release's validation", false, modelTopo, streams.ValidationRequestedV1},
	} {
		t.Run(c.name, func(t *testing.T) {
			id := "rel-project-" + strings.ReplaceAll(c.name, " ", "-")
			deps, store := seedToParsing(t, id, map[string]string{"core": "sha-core"})
			if c.fix {
				deps, store = seedToParsingFixWithOverlay(t, id, map[string]string{"core": "sha-core"}, "s3://continuo/core/"+id+"/source-overlay.tar.gz")
			}
			require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
				ReleaseID: id, Status: "ok", TopologyRef: putTopology(t, deps, id, c.topo),
			}))
			var payload map[string]any
			require.NoError(t, json.Unmarshal(findEntry(t, store, c.stream).Payload, &payload))
			assert.Equal(t, "core", payload["project"])
			assert.Equal(t, c.fix, payload["fix"])
			if c.stream == streams.ValidationRequestedV1 {
				nodes := payload["nodes"].([]any)
				require.Len(t, nodes, 1)
				assert.Equal(t, c.fix, nodes[0].(map[string]any)["changed_by_fix"] == true,
					"a fix's changed node is marked; a candidate release marks none")
			}
		})
	}
}

// TestHandleParseOK_PlansOnlyTheTablesARebuiltNodeReads drives dev's chain
// of project-py:
//
//	seed_fx_rates_eur [finance] → fx_transactions_eur [finance] → daily_transactions [core] → py_daily_kpis [project-py] → dbt_daily_kpis [core]
//
// The release changes py_daily_kpis. validation.requested:v1 lists the
// planned nodes with their ops and upstreams: py_daily_kpis and
// dbt_daily_kpis rebuilt, daily_transactions built from its production shape
// and waiting for nothing, nothing of finance's. The stored validation_node_ids match the payload.
func TestHandleParseOK_PlansOnlyTheTablesARebuiltNodeReads(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"svc-a": "sha-a"})
	prod := release.Topology{
		{UniqueID: "finance.seed_fx_rates_eur", ResolvedRelationID: "finance.seed_fx_rates_eur", ProjectName: "finance", NodeType: "dbt-seed", SchemaName: "finance", ContentHash: "h1"},
		{UniqueID: "finance.fx_transactions_eur", ResolvedRelationID: "finance.fx_transactions_eur", ProjectName: "finance", NodeType: "dbt-model", SchemaName: "finance", ContentHash: "h2", UpstreamUniqueIDs: []string{"finance.seed_fx_rates_eur"}},
		{UniqueID: "core.daily_transactions", ResolvedRelationID: "core.daily_transactions", ProjectName: "core", NodeType: "dbt-model", SchemaName: "core", ContentHash: "h3", UpstreamUniqueIDs: []string{"finance.fx_transactions_eur"}},
		{UniqueID: "py.py_daily_kpis", ResolvedRelationID: "py.py_daily_kpis", ProjectName: "svc-a", NodeType: "python-node", SchemaName: "py", ContentHash: "h4", UpstreamUniqueIDs: []string{"core.daily_transactions"}},
		{UniqueID: "core.dbt_daily_kpis", ResolvedRelationID: "core.dbt_daily_kpis", ProjectName: "core", NodeType: "dbt-model", SchemaName: "core", ContentHash: "h5", UpstreamUniqueIDs: []string{"py.py_daily_kpis"}},
	}
	seedProd(t, deps, store, "prev", prod, time.Unix(50, 0).UTC())
	candidate := append(release.Topology{}, prod...)
	candidate[3].ContentHash = "h4-comment-changed"

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "rA",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "rA", candidate),
	}))

	want := []string{"core.daily_transactions", "core.dbt_daily_kpis", "py.py_daily_kpis"}
	var payload struct {
		NodeIDsInOrder []string `json:"node_ids_in_order"`
		Nodes          []struct {
			UniqueID        string      `json:"unique_id"`
			ValidationOp    string      `json:"validation_op"`
			ProdSchema      string      `json:"prod_schema"`
			CandidateTables [][2]string `json:"candidate_tables"`
			UpstreamNodeIDs []string    `json:"upstream_node_ids"`
		} `json:"nodes"`
	}
	require.NoError(t, json.Unmarshal(findEntry(t, store, streams.ValidationRequestedV1).Payload, &payload))
	assert.Equal(t, want, payload.NodeIDsInOrder)
	tables := map[string][][2]string{}
	for _, n := range payload.Nodes {
		tables[n.UniqueID] = n.CandidateTables
	}
	assert.Equal(t, map[string][][2]string{
		"core.daily_transactions": {},
		"py.py_daily_kpis":        {{"core", "daily_transactions"}},
		"core.dbt_daily_kpis":     {{"py", "py_daily_kpis"}},
	}, tables, "a node built from its production shape reads no candidate table")
	type planned struct {
		op, prodSchema string
		upstreams      []string
	}
	got := map[string]planned{}
	for _, n := range payload.Nodes {
		got[n.UniqueID] = planned{n.ValidationOp, n.ProdSchema, n.UpstreamNodeIDs}
	}
	assert.Equal(t, map[string]planned{
		"core.daily_transactions": {string(pkg_model.ValidationOpBuildFromProd), "core", nil},
		"py.py_daily_kpis":        {string(pkg_model.ValidationOpBuildFromColumns), "", []string{"core.daily_transactions"}},
		"core.dbt_daily_kpis":     {string(pkg_model.ValidationOpBuildFromSQL), "", []string{"py.py_daily_kpis"}},
	}, got)

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, want, r.ValidationNodeIDs(), "the stored validation_node_ids are the nodes the payload lists")
}

// TestHandleParseOK_AProductionShapeNodesMissingUpstreamDoesNotReject proves
// the unbuildable-upstream guard covers only the nodes built from their code.
// up is built from its production shape, which reads none of its upstreams,
// so its own upstream missing from the candidate topology rejects nothing, and
// the check validates.
func TestHandleParseOK_AProductionShapeNodesMissingUpstreamDoesNotReject(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"svc-a": "sha-a"})
	seedProd(t, deps, store, "prev", release.Topology{
		{UniqueID: "up", ProjectName: "svc-b", ContentHash: "h_up", UpstreamUniqueIDs: []string{"ghost_upstream"}},
		{UniqueID: "m", ProjectName: "svc-a", ContentHash: "h_m", UpstreamUniqueIDs: []string{"up"}},
	}, time.Unix(50, 0).UTC())

	topo := release.Topology{
		{UniqueID: "up", ProjectName: "svc-b", ContentHash: "h_up", UpstreamUniqueIDs: []string{"ghost_upstream"}},
		{UniqueID: "m", ProjectName: "svc-a", ContentHash: "h_m_new", UpstreamUniqueIDs: []string{"up"}},
	}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   "rA",
		Status:      "ok",
		TopologyRef: putTopology(t, deps, "rA", topo),
	}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusValidating, r.Status())
	assert.Equal(t, []string{"m", "up"}, r.ValidationNodeIDs())
}
