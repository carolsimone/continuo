package handlers_test

import (
	"context"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/events"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/artifacts"
	"github.com/carolsimone/continuo/execution-controller/service/handlers"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCompileRequestedHandler_EnqueuesOneCompileDeployment(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}

	evt := events.CompileRequested{
		ReleaseID: "rel-compile-2026",
		Project:   "finance",
		ImageTag:  "sha-compile-1",
		Bucket:    "my-artifacts-bucket",
	}

	msgProcID := uuid.New()
	h := handlers.NewCompileRequestedHandler(discardLogger())
	require.NoError(t, h.Handle(context.Background(), u, evt, msgProcID))
	require.Len(t, depl.added, 1, "exactly one compile deployment must be enqueued")

	dep := depl.added[0]
	assert.Equal(t, model.ModeCompile, dep.Mode(),
		"handler must enqueue ModeCompile deployment")
	assert.Equal(t, model.StatusPending, dep.Status(),
		"compile deployment always starts pending — single root node")
	require.NotNil(t, dep.MessageProcessingID())
	assert.Equal(t, msgProcID, *dep.MessageProcessingID())
	assert.True(t, dep.IsDeployable())

	cmd := dep.ValidationCommand()
	assert.Equal(t, "rel-compile-2026", cmd.ReleaseID)
	assert.Equal(t, "finance", cmd.NodeID,
		"NodeID must equal the project name for compile")
	assert.Equal(t, "finance", cmd.ProjectName)
	assert.Equal(t, "sha-compile-1", cmd.ImageTag)
	assert.NotEmpty(t, cmd.JobName, "handler must populate JobName via BuildValidationJobName")
	assert.Equal(t,
		"s3://my-artifacts-bucket/finance/rel-compile-2026/manifest.json",
		cmd.ManifestS3URI,
		"ManifestS3URI must be s3://<bucket>/<project>/<release_id>/manifest.json",
	)
}

// The compile deployment keeps the team image's digest, so its Job runs the
// image by digest.
func TestCompileRequestedHandler_ThreadsTheImageDigest(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}
	evt := events.CompileRequested{ReleaseID: "rel-1", Project: "finance", ImageTag: "sha-1",
		ImageDigest: "sha256:6553655365536553655365536553655365536553655365536553655365536553", Bucket: "b"}

	require.NoError(t, handlers.NewCompileRequestedHandler(discardLogger()).Handle(context.Background(), u, evt, uuid.Nil))

	require.Len(t, depl.added, 1)
	assert.Equal(t, "sha256:6553655365536553655365536553655365536553655365536553655365536553", depl.added[0].ValidationCommand().ImageDigest)
}

// The compile leg of a release that names its image's digest stores the
// production parse cache under that digest, where runs of the image look.
func TestCompileRequestedHandler_KeysTheProdParseCacheByTheImagesDigest(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}
	evt := events.CompileRequested{ReleaseID: "rel-1", Project: "finance", ImageTag: "sha-1",
		ImageDigest: "sha256:6553655365536553655365536553655365536553655365536553655365536553", Bucket: "b", CandidateSchema: "_candidate_rel_1"}

	require.NoError(t, handlers.NewCompileRequestedHandler(discardLogger()).Handle(context.Background(), u, evt, uuid.Nil))

	require.Len(t, depl.added, 1)
	assert.Equal(t, "s3://b/finance/parse-cache/sha256-6553655365536553655365536553655365536553655365536553655365536553/partial_parse.msgpack",
		depl.added[0].ValidationCommand().ParseProdS3URI)
}

func TestCompileRequestedHandler_MsgProcIDNilAllowed(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}

	evt := events.CompileRequested{
		ReleaseID: "rel-nil",
		Project:   "analytics",
		ImageTag:  "sha-t1",
		Bucket:    "bucket-x",
	}

	h := handlers.NewCompileRequestedHandler(discardLogger())
	require.NoError(t, h.Handle(context.Background(), u, evt, uuid.Nil))
	require.Len(t, depl.added, 1)
	assert.Nil(t, depl.added[0].MessageProcessingID(),
		"uuid.Nil msgProcID must store nil pointer on deployment")
}

func TestCompileRequestedHandler_JobNameDeterministic(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}

	evt := events.CompileRequested{
		ReleaseID: "rel-abc",
		Project:   "shop",
		ImageTag:  "sha-2",
		Bucket:    "bkt",
	}

	h := handlers.NewCompileRequestedHandler(discardLogger())
	require.NoError(t, h.Handle(context.Background(), u, evt, uuid.Nil))
	require.Len(t, depl.added, 1)

	// Verify job name matches BuildValidationJobName(releaseID, project)
	expected := handlers.BuildValidationJobName("rel-abc", "shop")
	assert.Equal(t, expected, depl.added[0].ValidationCommand().JobName)
}

func TestCompileRequestedHandler_ThreadsCandidateSchemaAndParseCacheURIs(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}

	evt := events.CompileRequested{
		ReleaseID:       "rel-parse-1",
		Project:         "finance",
		ImageTag:        "sha-parse-1",
		Bucket:          "my-artifacts-bucket",
		CandidateSchema: "_candidate_rel_parse_1",
	}

	h := handlers.NewCompileRequestedHandler(discardLogger())
	require.NoError(t, h.Handle(context.Background(), u, evt, uuid.Nil))
	require.Len(t, depl.added, 1)

	cmd := depl.added[0].ValidationCommand()
	assert.Equal(t, "_candidate_rel_parse_1", cmd.CandidateSchema)
	assert.Equal(t,
		artifacts.ParseCacheProdURI(evt.Bucket, evt.Project, evt.ImageTag, ""),
		cmd.ParseProdS3URI,
	)
	assert.Equal(t,
		artifacts.ParseCacheCandidateURI(evt.Bucket, evt.Project, evt.ReleaseID),
		cmd.ParseCandidateS3URI,
	)
}

func TestCompileRequestedHandler_EmptyCandidateSchemaDisablesParseCacheLeg(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}

	evt := events.CompileRequested{
		ReleaseID: "rel-parse-2",
		Project:   "finance",
		ImageTag:  "sha-parse-2",
		Bucket:    "my-artifacts-bucket",
		// CandidateSchema deliberately absent: older compile.requested wire format.
	}

	h := handlers.NewCompileRequestedHandler(discardLogger())
	require.NoError(t, h.Handle(context.Background(), u, evt, uuid.Nil))
	require.Len(t, depl.added, 1)

	cmd := depl.added[0].ValidationCommand()
	assert.Empty(t, cmd.CandidateSchema, "no candidate_schema on the wire means the parse-export leg stays off")
	assert.Empty(t, cmd.ParseProdS3URI)
	assert.Empty(t, cmd.ParseCandidateS3URI)
}

func TestCompileRequestedHandler_ThreadsSourceOverlayURI(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}

	evt := events.CompileRequested{
		ReleaseID:        "verify-rel-1-svc-a1",
		Project:          "finance",
		ImageTag:         "sha-verify-1",
		Bucket:           "my-artifacts-bucket",
		SourceOverlayURI: "s3://my-artifacts-bucket/finance/verify-rel-1-svc-a1/source-overlay.tar.gz",
	}

	h := handlers.NewCompileRequestedHandler(discardLogger())
	require.NoError(t, h.Handle(context.Background(), u, evt, uuid.Nil))
	require.Len(t, depl.added, 1)

	cmd := depl.added[0].ValidationCommand()
	assert.Equal(t, evt.SourceOverlayURI, cmd.SourceOverlayURI)
}

// A fix's compile stores no production parse cache: dbt parses the fix's
// unreviewed overlay, and every dbt task of the image reads the production
// parse cache with the warehouse login, whose stamp would vouch for it. Its
// candidate parse cache, which only the fix's own release check reads, is
// stored as for any compile.
func TestCompileRequestedHandler_AFixsCompileStoresNoProductionParseCache(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}

	evt := events.CompileRequested{
		ReleaseID:        "verify-rel-1-svc-a1",
		Project:          "finance",
		ImageTag:         "sha-verify-1",
		Bucket:           "my-artifacts-bucket",
		CandidateSchema:  "_candidate_verify_rel_1_svc_a1",
		SourceOverlayURI: "s3://my-artifacts-bucket/finance/verify-rel-1-svc-a1/source-overlay.tar.gz",
	}

	h := handlers.NewCompileRequestedHandler(discardLogger())
	require.NoError(t, h.Handle(context.Background(), u, evt, uuid.Nil))
	require.Len(t, depl.added, 1)

	cmd := depl.added[0].ValidationCommand()
	assert.Empty(t, cmd.ParseProdS3URI, "no production parse cache from unreviewed code")
	assert.Equal(t, artifacts.ParseCacheCandidateURI(evt.Bucket, evt.Project, evt.ReleaseID), cmd.ParseCandidateS3URI)
}
