package handlers_test

import "github.com/carolsimone/continuo/release-controller/service/handlers"

// testImageDigest is the image digest the tests' releases name: a release of a
// project that runs its image must name one.
const testImageDigest = "sha256:0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d"

// validRelease is a submission of a release of the dbt project svc-a that
// ReceiveCandidate accepts: it sets every field a release requires. A test sets
// only the fields its case is about. A field a release comes to require is
// added here, and every test that submits a release carries it.
func validRelease() handlers.ReceiveCandidateInput {
	return handlers.ReceiveCandidateInput{
		Project:     "svc-a",
		ReleaseID:   "rA",
		ImageTag:    "sha-a",
		ImageDigest: testImageDigest,
		Repo:        "acme/demo",
		CommitSHA:   "deadbeef",
	}
}

// validFixCheck is a submission of a fix's release check of the dbt project
// core that ReceiveFix accepts: it sets every field a fix's release check
// requires, and the source overlay a dbt project's check carries. A test sets
// only the fields its case is about. A field a fix's release check comes to
// require is added here, and every test that submits one carries it.
func validFixCheck() handlers.ReceiveFixInput {
	return handlers.ReceiveFixInput{
		CheckID:           "verify-rel-1-core-r2-t1",
		Project:           "core",
		ImageTag:          "img:1",
		ImageDigest:       testImageDigest,
		Kind:              "dbt",
		VerifiesReleaseID: "rel-1",
		Round:             2,
		Try:               1,
		SourceOverlayURI:  "s3://b/core/verify-rel-1-core-r2-t1/source-overlay.tar.gz",
	}
}
