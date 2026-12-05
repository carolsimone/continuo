//go:build integration

package integration_test

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"testing"

	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ontologyRequest is a release of the kind ontology for project.
func ontologyRequest(releaseID, project string) handlers.ReceiveCandidateInput {
	in := validRelease()
	in.Project = project
	in.ReleaseID = releaseID
	in.Kind = "ontology"
	return in
}

// With the switch on, the ontology project releases through the whole path
// against real Postgres: POST /releases activates it straight into Parsing with
// the ontology file as its artifact, and a parse that names no node change
// promotes it and stores its production pointer with the kind ontology. While
// it is the install's ontology, a second ontology project and a node kind for
// the same project are conflicts.
func TestIntegration_OntologyRelease_PromotesWithNoNodes(t *testing.T) {
	srv, deps, db := setup(t)
	defer db.Close()
	deps.OntologyEnabled = true
	ctx := context.Background()

	require.Equal(t, http.StatusAccepted, postRelease(srv, ontologyRequest("it-ont-1", "company-ontology")).Code)

	r, err := deps.NewUoW().ReleaseCheckRepo().Get(ctx, "it-ont-1")
	require.NoError(t, err)
	require.NotNil(t, r)
	assert.Equal(t, releasecheck.StatusParsing, r.Status(), "an ontology release has no compile leg")
	assert.Equal(t, release.ManifestKindOntology, r.ManifestKind())

	entries, err := deps.NewUoW().OutboxRepo().GetPendingBatch(ctx, 10)
	require.NoError(t, err)
	require.Len(t, entries, 1, "exactly one outbox row: release.requested:v1")
	assert.Equal(t, streams.ReleaseRequestedV1, entries[0].StreamName)
	var requested struct {
		ManifestKeys []struct {
			Project string `json:"project"`
			S3URI   string `json:"s3_uri"`
			Kind    string `json:"kind"`
		} `json:"manifest_keys"`
	}
	require.NoError(t, json.Unmarshal(entries[0].Payload, &requested))
	require.Len(t, requested.ManifestKeys, 1)
	assert.Equal(t, "ontology", requested.ManifestKeys[0].Kind)
	assert.Equal(t, "s3://test-bucket/company-ontology/it-ont-1/ontology.yaml", requested.ManifestKeys[0].S3URI)

	ref, err := deps.Topologies.Write(ctx, "it-ont-1", release.Topology{})
	require.NoError(t, err)
	require.NoError(t, handlers.HandleParsedManifest(ctx, deps, handlers.HandleParsedManifestInput{
		ReleaseID: "it-ont-1", Status: "ok", TopologyRef: ref,
	}))

	r, err = deps.NewUoW().ReleaseCheckRepo().Get(ctx, "it-ont-1")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusPromoted, r.Status(), "nothing to validate: the ontology release promotes")
	var kind, key string
	require.NoError(t, db.QueryRow(`SELECT manifest_kind, manifest_s3_key FROM production_pointers WHERE project_name = 'company-ontology'`).Scan(&kind, &key))
	assert.Equal(t, "ontology", kind)
	assert.Equal(t, "s3://test-bucket/company-ontology/it-ont-1/ontology.yaml", key)

	other := postRelease(srv, ontologyRequest("it-ont-2", "another-ontology"))
	require.Equal(t, http.StatusConflict, other.Code)
	assert.Equal(t, "project \"company-ontology\" is the install's ontology: an install has one ontology project\n", other.Body.String())

	dbt := validRelease()
	dbt.Project = "company-ontology"
	dbt.ReleaseID = "it-ont-3"
	asDbt := postRelease(srv, dbt)
	require.Equal(t, http.StatusConflict, asDbt.Code)
	assert.Equal(t, "project \"company-ontology\" is released as kind \"ontology\": a project cannot change between kind \"ontology\" and a node kind\n", asDbt.Body.String())

	require.Equal(t, http.StatusAccepted, postRelease(srv, ontologyRequest("it-ont-4", "company-ontology")).Code,
		"the ontology project releases again")
}

// Two first submissions of the kind ontology for two projects race through
// ReceiveCandidate against real Postgres. Both may find no other ontology
// project when they read, so only the release-queue lock lets exactly one be
// accepted: the other is answered ErrOntologyProjectConflict and stores nothing.
func TestIntegration_ConcurrentOntologySubmissionsOfTwoProjectsHaveOneWinner(t *testing.T) {
	_, deps, db := setup(t)
	defer db.Close()
	deps.OntologyEnabled = true

	for round := 0; round < 20; round++ {
		_, err := db.Exec("DELETE FROM release_checks")
		require.NoError(t, err)

		projects := []string{"ontology-a", "ontology-b"}
		errs := make([]error, len(projects))
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i, project := range projects {
			wg.Add(1)
			go func(i int, project string) {
				defer wg.Done()
				<-start
				errs[i] = handlers.ReceiveCandidate(context.Background(), deps, ontologyRequest("race-"+project, project))
			}(i, project)
		}
		close(start)
		wg.Wait()

		winners := 0
		for _, err := range errs {
			if err == nil {
				winners++
				continue
			}
			require.ErrorIs(t, err, handlers.ErrOntologyProjectConflict, "round %d", round)
		}
		require.Equal(t, 1, winners, "round %d: errs %v", round, errs)

		var checks int
		require.NoError(t, db.QueryRow(`SELECT count(*) FROM release_checks`).Scan(&checks))
		assert.Equal(t, 1, checks, "round %d: the loser stores nothing", round)
	}
}
