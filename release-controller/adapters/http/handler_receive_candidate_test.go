package http

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/liveness"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/uow"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func postCandidate(srv *Server, in ReceiveCandidateRequest) *httptest.ResponseRecorder {
	body, _ := json.Marshal(in)
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/releases", bytes.NewReader(body)))
	return rec
}

// testImageDigest is the image digest the tests' releases name: a release of a
// project that runs its image must name one.
const testImageDigest = "sha256:0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d"

func validCandidateInput() ReceiveCandidateRequest {
	return ReceiveCandidateRequest{Project: "core", ReleaseID: "rel-1", ImageTag: "img:1", ImageDigest: testImageDigest, Repo: "org/r", CommitSHA: "sha"}
}

func TestHandleReceiveCandidate_Accepted(t *testing.T) {
	deps, releases := newRetryRemediationDeps(time.Unix(100, 0).UTC())

	rec := postCandidate(newTestServer(deps), validCandidateInput())

	require.Equal(t, http.StatusAccepted, rec.Code)
	assert.NotNil(t, releases.releases["rel-1"])
}

// POST /releases takes the image's digest in image_digest and stores it beside
// the tag; a digest that is not one is refused as the caller's mistake.
func TestHandleReceiveCandidate_StoresTheImageDigestAndRefusesAMalformedOne(t *testing.T) {
	deps, releases := newRetryRemediationDeps(time.Unix(100, 0).UTC())
	srv := newTestServer(deps)

	rec := postCandidateBody(srv, `{"project":"core","release_id":"rel-1","image_tag":"img:1",`+
		`"image_digest":"sha256:e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7","repo":"org/r","commit_sha":"sha"}`)
	require.Equal(t, http.StatusAccepted, rec.Code, rec.Body.String())
	assert.Equal(t, release.Image{Tag: "img:1", Digest: "sha256:e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7"}, releases.releases["rel-1"].Image("core"))

	rec = postCandidateBody(srv, `{"project":"core","release_id":"rel-2","image_tag":"img:1",`+
		`"image_digest":"img:1","repo":"org/r","commit_sha":"sha"}`)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	assert.Contains(t, rec.Body.String(), `image_digest "img:1" is not an image digest: sha256: followed by 64 lowercase hex digits`)
	assert.Nil(t, releases.releases["rel-2"])
}

func postCandidateBody(srv *Server, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/releases", bytes.NewReader([]byte(body))))
	return rec
}

// A release names its project in the field project: a body that names it
// only in a field called service is refused as a client error naming
// project, and stores nothing, while the same body with project is accepted.
func TestHandleReceiveCandidate_RequiresProjectAndRefusesABodyThatNamesOnlyService(t *testing.T) {
	const rest = `"release_id":"rel-1","image_tag":"img:1","image_digest":"` + testImageDigest + `","repo":"org/r","commit_sha":"sha"`

	deps, releases := newRetryRemediationDeps(time.Unix(100, 0).UTC())
	rec := postCandidateBody(newTestServer(deps), `{"service":"core",`+rest+`}`)

	require.Equal(t, http.StatusBadRequest, rec.Code)
	assert.Contains(t, rec.Body.String(), "project is required")
	assert.Empty(t, releases.releases)

	deps, releases = newRetryRemediationDeps(time.Unix(100, 0).UTC())
	rec = postCandidateBody(newTestServer(deps), `{"project":"core",`+rest+`}`)

	require.Equal(t, http.StatusAccepted, rec.Code)
	require.NotNil(t, releases.releases["rel-1"])
	assert.Equal(t, "core", releases.releases["rel-1"].ChangedProject())
}

// A submission the caller got wrong is a client error naming the field.
func TestHandleReceiveCandidate_ValidationFailureIs400(t *testing.T) {
	for name, tc := range map[string]struct {
		mutate func(*ReceiveCandidateRequest)
		want   string
	}{
		"missing image_tag": {func(in *ReceiveCandidateRequest) { in.ImageTag = "" }, "image_tag is required"},
		"missing project":   {func(in *ReceiveCandidateRequest) { in.Project = "" }, "project is required"},
		"unknown kind":      {func(in *ReceiveCandidateRequest) { in.Kind = "yaml" }, ""},
	} {
		t.Run(name, func(t *testing.T) {
			deps, releases := newRetryRemediationDeps(time.Unix(100, 0).UTC())
			in := validCandidateInput()
			tc.mutate(&in)

			rec := postCandidate(newTestServer(deps), in)

			require.Equal(t, http.StatusBadRequest, rec.Code)
			assert.Contains(t, rec.Body.String(), tc.want)
			assert.Empty(t, releases.releases)
		})
	}
}

// While the install's ontology switch is off, POST /releases refuses the kind
// ontology as a client error whose body is the message, and stores nothing.
func TestHandleReceiveCandidate_RefusesOntologyWhileTheSwitchIsOffWith400(t *testing.T) {
	deps, releases := newRetryRemediationDeps(time.Unix(100, 0).UTC())
	in := validCandidateInput()
	in.Kind = "ontology"

	rec := postCandidate(newTestServer(deps), in)

	require.Equal(t, http.StatusBadRequest, rec.Code)
	assert.Equal(t, `kind "ontology" is accepted only when the install's ontology switch is on (contracts.ontology.enabled)`+"\n", rec.Body.String())
	assert.Empty(t, releases.releases)
}

func TestHandleReceiveCandidate_AcceptsOntologyWhileTheSwitchIsOn(t *testing.T) {
	deps, releases := newRetryRemediationDeps(time.Unix(100, 0).UTC())
	deps.OntologyEnabled = true
	in := validCandidateInput()
	in.Kind = "ontology"

	rec := postCandidate(newTestServer(deps), in)

	require.Equal(t, http.StatusAccepted, rec.Code)
	assert.Equal(t, release.ManifestKindOntology, releases.releases["rel-1"].ManifestKind())
}

// The rules about the ontology project are conflicts with what the install
// holds, so POST /releases answers each with 409 and the message as the body.
func TestHandleReceiveCandidate_OntologyConflictsAre409(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	t.Run("a second ontology project", func(t *testing.T) {
		deps, releases := newRetryRemediationDeps(now)
		deps.OntologyEnabled = true
		seedProductionPointer(t, deps, release.NewProductionPointer("ontology-a", "rel-0", "s3://b/ontology-a/rel-0/ontology.yaml", release.Image{Tag: "img:1"},
			release.ManifestKindOntology, now))
		in := validCandidateInput()
		in.Project, in.Kind = "ontology-b", "ontology"

		rec := postCandidate(newTestServer(deps), in)

		require.Equal(t, http.StatusConflict, rec.Code)
		assert.Equal(t, `project "ontology-a" is the install's ontology: an install has one ontology project`+"\n", rec.Body.String())
		assert.Empty(t, releases.releases)
	})

	t.Run("a dbt project released as the ontology", func(t *testing.T) {
		deps, releases := newRetryRemediationDeps(now)
		deps.OntologyEnabled = true
		seedProductionPointer(t, deps, release.NewProductionPointer("core", "rel-0", "s3://b/core/rel-0/manifest.json", release.Image{Tag: "img:1"},
			release.ManifestKindDbt, now))
		in := validCandidateInput()
		in.Kind = "ontology"

		rec := postCandidate(newTestServer(deps), in)

		require.Equal(t, http.StatusConflict, rec.Code)
		assert.Equal(t, `project "core" is released as kind "dbt": a project cannot change between kind "ontology" and a node kind`+"\n", rec.Body.String())
		assert.Empty(t, releases.releases)
	})

	t.Run("the ontology project released as python", func(t *testing.T) {
		deps, releases := newRetryRemediationDeps(now)
		deps.OntologyEnabled = true
		seedProductionPointer(t, deps, release.NewProductionPointer("core", "rel-0", "s3://b/core/rel-0/ontology.yaml", release.Image{Tag: "img:1"},
			release.ManifestKindOntology, now))
		in := validCandidateInput()
		in.Kind = "python"

		rec := postCandidate(newTestServer(deps), in)

		require.Equal(t, http.StatusConflict, rec.Code)
		assert.Equal(t, `project "core" is released as kind "ontology": a project cannot change between kind "ontology" and a node kind`+"\n", rec.Body.String())
		assert.Empty(t, releases.releases)
	})
}

// beginFailsUoW stands in for a database that cannot open a transaction; its
// error text carries an internal address that must never reach a caller.
type beginFailsUoW struct{ *fakeUoW }

func (beginFailsUoW) Begin(context.Context) error {
	return errors.New("dial tcp 10.1.2.3:5432: connection refused")
}

// A storage failure is the server's fault: the caller gets a generic 500 and
// the cause is logged, never returned.
func TestHandleReceiveCandidate_StorageFailureIs500WithoutInternalText(t *testing.T) {
	deps, releases := newRetryRemediationDeps(time.Unix(100, 0).UTC())
	failing := beginFailsUoW{&fakeUoW{releases: releases, productionPointer: newFakeProductionPointerRepo(), outbox: &fakeOutboxRepo{}}}
	deps.NewUoW = func() uow.UnitOfWork { return failing }
	var logged bytes.Buffer
	srv := NewServer(liveness.NewRegistry(), "0", slog.New(slog.NewTextHandler(&logged, nil)))
	srv.ServeAPI(deps)

	rec := postCandidate(srv, validCandidateInput())

	require.Equal(t, http.StatusInternalServerError, rec.Code)
	assert.Equal(t, "internal error\n", rec.Body.String())
	assert.NotContains(t, rec.Body.String(), "10.1.2.3")
	assert.Contains(t, logged.String(), "connection refused")
}

// The request DTO decodes the same wire field names the application input is
// built from, so the POST /releases body format is pinned here.
func TestReceiveCandidateRequest_DecodesEveryWireField(t *testing.T) {
	raw := `{"project":"core","release_id":"rel-1","image_tag":"img:1","bootstrap":true,"rebaseline":true,` +
		`"repo":"org/r","commit_sha":"sha","kind":"python","shadow":true,` +
		`"source_overlay_uri":"s3://x","verifies_release_id":"rel-0"}`
	var body ReceiveCandidateRequest
	require.NoError(t, json.Unmarshal([]byte(raw), &body))
	in := body.toInput()
	assert.Equal(t, "core", in.Project)
	assert.Equal(t, "rel-1", in.ReleaseID)
	assert.Equal(t, "img:1", in.ImageTag)
	assert.True(t, in.Bootstrap)
	assert.True(t, in.Rebaseline)
	assert.Equal(t, "org/r", in.Repo)
	assert.Equal(t, "sha", in.CommitSHA)
	assert.Equal(t, "python", in.Kind)
	assert.True(t, in.Shadow)
	assert.Equal(t, "s3://x", in.SourceOverlayURI)
	assert.Equal(t, "rel-0", in.VerifiesReleaseID)
}

// A release id resubmitted with the same facts is accepted again.
func TestHandleReceiveCandidate_IdenticalResubmitIs202(t *testing.T) {
	deps, _ := newRetryRemediationDeps(time.Unix(100, 0).UTC())
	srv := newTestServer(deps)

	require.Equal(t, http.StatusAccepted, postCandidate(srv, validCandidateInput()).Code)
	require.Equal(t, http.StatusAccepted, postCandidate(srv, validCandidateInput()).Code)
}

// A release id that already names a candidate with different facts is a
// conflict, answered with the reason, and leaves the stored candidate as it was.
func TestHandleReceiveCandidate_ConflictingResubmitIs409(t *testing.T) {
	deps, releases := newRetryRemediationDeps(time.Unix(100, 0).UTC())
	srv := newTestServer(deps)
	require.Equal(t, http.StatusAccepted, postCandidate(srv, validCandidateInput()).Code)

	in := validCandidateInput()
	in.ImageTag = "img:2"
	rec := postCandidate(srv, in)

	require.Equal(t, http.StatusConflict, rec.Code)
	assert.Equal(t, "release id already names a different candidate: \"rel-1\" has a different project, image tag or digest, kind, bootstrap or rebaseline flag, or source change\n", rec.Body.String())
	assert.Equal(t, "img:1", releases.releases["rel-1"].ImageTags()["core"])
}

// A candidate that has already left the queue still answers an identical
// resubmit with 202.
func TestHandleReceiveCandidate_IdenticalResubmitOfAnAdvancedCandidateIs202(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	deps, releases := newRetryRemediationDeps(now)
	r := releasecheck.NewCandidate("rel-1", "core", release.Image{Tag: "img:1", Digest: testImageDigest}, false, false, "org/r", "sha", release.ManifestKindDbt, now)
	r.SetAssembledImages(map[string]release.Image{"core": {Tag: "img:1", Digest: testImageDigest}, "billing": {Tag: "img:9"}})
	require.NoError(t, r.TransitionToParsing(now))
	releases.releases["rel-1"] = r

	rec := postCandidate(newTestServer(deps), validCandidateInput())

	require.Equal(t, http.StatusAccepted, rec.Code)
}

func TestHandleReceiveCandidate_RebaselineWithoutBootstrapIs400(t *testing.T) {
	deps, releases := newRetryRemediationDeps(time.Unix(100, 0).UTC())
	in := validCandidateInput()
	in.Rebaseline = true
	rec := postCandidate(newTestServer(deps), in)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	assert.Contains(t, rec.Body.String(), "rebaseline is accepted only together with bootstrap")
	assert.Empty(t, releases.releases)
}

// A release of a project whose nodes run in Jobs (kind dbt or python) must name
// its image's digest: POST /releases answers one without it with HTTP 400,
// naming the project, and stores nothing. An ontology runs no Job, so its
// release is accepted without one.
func TestHandleReceiveCandidate_RefusesAReleaseWithoutAnImageDigest(t *testing.T) {
	for _, kind := range []string{"", "dbt", "python"} {
		t.Run("kind "+kind, func(t *testing.T) {
			deps, releases := newRetryRemediationDeps(time.Unix(100, 0).UTC())
			in := validCandidateInput()
			in.ImageDigest = ""
			in.Kind = kind

			rec := postCandidate(newTestServer(deps), in)

			require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
			assert.Equal(t, "invalid candidate: project \"core\" names its image without a digest: "+
				"send image_digest, the digest (sha256:<64 hex>) your registry reported for the image image_tag names\n",
				rec.Body.String())
			assert.Nil(t, releases.releases["rel-1"])
		})
	}

	t.Run("kind ontology", func(t *testing.T) {
		deps, releases := newRetryRemediationDeps(time.Unix(100, 0).UTC())
		deps.OntologyEnabled = true
		in := validCandidateInput()
		in.ImageDigest = ""
		in.Kind = "ontology"

		rec := postCandidate(newTestServer(deps), in)

		require.Equal(t, http.StatusAccepted, rec.Code, rec.Body.String())
		assert.NotNil(t, releases.releases["rel-1"])
	})
}
