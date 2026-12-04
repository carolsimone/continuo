package http

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestResolvedAt_PassedIsResolved verifies that resolvedAt treats
// StatusPassed as a terminal transition — the same as promoted, rejected,
// and superseded — so a fix's list item carries a non-empty
// resolved_at once it reaches its terminal status.
func TestResolvedAt_PassedIsResolved(t *testing.T) {
	at := time.Unix(42, 0).UTC()
	r := releasecheck.Rehydrate(releasecheck.RehydrateInput{
		ID:     "rVAL",
		Status: releasecheck.StatusPassed,
		Transitions: []releasecheck.Transition{
			{To: releasecheck.StatusReceived, At: time.Unix(1, 0).UTC()},
			{To: releasecheck.StatusValidating, At: time.Unix(2, 0).UTC()},
			{To: releasecheck.StatusPassed, At: at},
		},
	})

	got := resolvedAt(r)
	require.NotNil(t, got)
	assert.Equal(t, at, got.UTC())
}

// TestToReleaseListItem_CarriesProvenance verifies the list row exposes the
// release's source repo and commit SHA, so the UI can resolve the commit author
// without a follow-up per-release detail fetch.
func TestToReleaseListItem_CarriesProvenance(t *testing.T) {
	r := releasecheck.Rehydrate(releasecheck.RehydrateInput{
		ID:        "rel-1",
		Status:    releasecheck.StatusPromoted,
		Repo:      "acme/dbt",
		CommitSHA: "abc123",
	})

	item := toReleaseListItem(r)

	assert.Equal(t, "acme/dbt", item.Repo)
	assert.Equal(t, "abc123", item.CommitSHA)
}

// TestHandleListReleases_OmitsReleaseChecks verifies that GET /releases
// scopes its listing to candidates: a fix's release check occupying the same
// check collection must not appear in the release history, since it is read
// through GET /release-checks instead.
func TestHandleListReleases_OmitsReleaseChecks(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	deps, releases := newRetryRemediationDeps(now)
	releases.releases["rel-1"] = releasecheck.NewCandidate("rel-1", "finance", release.Image{Tag: "tag"}, false, false, "owner/repo", "abc123", release.ManifestKindDbt, now)
	releases.releases["verify-1"] = releasecheck.NewFix("verify-1", "finance", release.Image{Tag: "tag"}, "rel-0", 1, 1, "", release.ManifestKindDbt, now)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/releases", nil)
	newTestServer(deps).Routes().ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	var resp struct {
		Releases []map[string]any `json:"releases"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	require.Len(t, resp.Releases, 1)
	assert.Equal(t, "rel-1", resp.Releases[0]["release_id"])
}

// An install with no releases answers an empty array, never null: the ui's
// Releases tab reads the list's length, and a nil slice would marshal to null
// and fail the whole page.
func TestHandleListReleases_NoReleasesIsAnEmptyArray(t *testing.T) {
	deps, _ := newRetryRemediationDeps(time.Unix(100, 0).UTC())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/releases", nil)
	newTestServer(deps).Routes().ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	var resp map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	assert.JSONEq(t, `[]`, string(resp["releases"]))
}

// The release list reports a check's node count from its topology reference, so
// listing never reads an artifact.
func TestToReleaseListItem_NodeCountComesFromTheTopologyRef(t *testing.T) {
	r := releasecheck.Rehydrate(releasecheck.RehydrateInput{
		ID:     "rel-1",
		Status: releasecheck.StatusValidating,
		CandidateTopology: release.TopologyRef{
			URI: "s3://continuo/tenants/default/topologies/rel-1/topology.json.gz", SHA256: "ab", NodeCount: 133,
		},
	})
	assert.Equal(t, 133, toReleaseListItem(r).NodeCount)
}
