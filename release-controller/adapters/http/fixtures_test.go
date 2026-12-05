package http

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

// testImageDigest is the image digest the tests' releases name: a release of a
// project that runs its image must name one.
const testImageDigest = "sha256:0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d"

// validRelease is a POST /releases body for a release of the dbt project core
// that the server accepts: it sets every field a release requires. A test sets
// only the fields its case is about. A field a release comes to require is
// added here, and every test that submits a release carries it.
func validRelease() ReceiveCandidateRequest {
	return ReceiveCandidateRequest{
		Project:     "core",
		ReleaseID:   "rel-1",
		ImageTag:    "img:1",
		ImageDigest: testImageDigest,
		Repo:        "org/r",
		CommitSHA:   "sha",
	}
}

// validFixCheck is a POST /release-checks body for a fix's release check of the
// dbt project core that the server accepts: it sets every field a fix's release
// check requires, and the source overlay a dbt project's check carries. A test
// sets only the fields its case is about. A field a fix's release check comes
// to require is added here, and every test that submits one carries it.
func validFixCheck() ReceiveFixRequest {
	return ReceiveFixRequest{
		CheckID:           "verify-rel-1-core-r1-t1",
		Project:           "core",
		ImageTag:          "img:1",
		ImageDigest:       testImageDigest,
		Kind:              "dbt",
		VerifiesReleaseID: "rel-1",
		Round:             1,
		Try:               1,
		SourceOverlayURI:  "s3://b/core/verify-rel-1-core-r1-t1/source-overlay.tar.gz",
	}
}

// wireFields is the JSON object a request body marshals to, keyed by wire field
// name, for a test that sets or removes a field by the name a caller sends.
func wireFields(t *testing.T, body any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(body)
	require.NoError(t, err)
	var fields map[string]any
	require.NoError(t, json.Unmarshal(raw, &fields))
	return fields
}

// postJSON sends body, marshalled to JSON, to path with POST.
func postJSON(srv *Server, path string, body any) *httptest.ResponseRecorder {
	raw, _ := json.Marshal(body)
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, bytes.NewReader(raw)))
	return rec
}
