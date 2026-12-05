//go:build integration

package integration_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"

	httpinfra "github.com/carolsimone/continuo/release-controller/adapters/http"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
)

// testImageDigest is the image digest the tests' releases name: a release of a
// project that runs its image must name one.
const testImageDigest = "sha256:0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d"

// validRelease is a submission of a release of the dbt project service-1 that
// release-controller accepts: it sets every field a release requires. A test
// sets only the fields its case is about, and submits it through
// handlers.ReceiveCandidate or, with postRelease, through POST /releases. A
// field a release comes to require is added here, and every test that submits
// a release carries it.
func validRelease() handlers.ReceiveCandidateInput {
	return handlers.ReceiveCandidateInput{
		Project:     "service-1",
		ReleaseID:   "rA",
		ImageTag:    "sha-rA",
		ImageDigest: testImageDigest,
		Repo:        "acme/demo",
		CommitSHA:   "deadbeefcafe1234",
	}
}

// validFixCheck is a submission of a fix's release check of the dbt project
// service-1 that release-controller accepts: it sets every field a fix's
// release check requires. A test sets only the fields its case is about. A
// field a fix's release check comes to require is added here, and every test
// that submits one carries it.
func validFixCheck() handlers.ReceiveFixInput {
	return handlers.ReceiveFixInput{
		CheckID:           "verify-rA-r1-t1",
		Project:           "service-1",
		ImageTag:          "sha-rA",
		ImageDigest:       testImageDigest,
		Kind:              "dbt",
		VerifiesReleaseID: "rA",
		Round:             1,
		Try:               1,
	}
}

// postRelease sends in to POST /releases as the request body. The request DTO
// carries the same fields as the handler's input, so in converts to it.
func postRelease(srv *httpinfra.Server, in handlers.ReceiveCandidateInput) *httptest.ResponseRecorder {
	body, _ := json.Marshal(httpinfra.ReceiveCandidateRequest(in))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/releases", bytes.NewReader(body)))
	return rec
}
