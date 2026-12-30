package handlers_test

import (
	"context"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/events"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/handlers"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSeedBuildRequestedHandler_EnqueuesOneSeedBuildDeploymentPerSeed(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}

	evt := events.SeedBuildRequested{
		ReleaseID:       "rel-seed-2026",
		Project:         "shop",
		Mode:            "seed_build",
		CandidateSchema: "_candidate_rel_seed_2026",
		Seeds: []events.SeedBuildNode{
			{
				NodeID:      "seed.shop.country_codes",
				ProjectName: "shop",
				SchemaName:  "public",
				TableName:   "country_codes",
				NodeType:    pkg_model.NodeTypeDbtSeed,
				ImageTag:    "sha-seed1",
			},
		},
		SeedIDsInOrder: []string{"seed.shop.country_codes"},
	}

	msgProcID := uuid.New()
	h := handlers.NewSeedBuildRequestedHandler(discardLogger(), &recordedSchemas{})
	require.NoError(t, h.Handle(context.Background(), u, evt, msgProcID))
	require.Len(t, depl.added, 1)

	dep := depl.added[0]
	assert.Equal(t, model.ModeSeedBuild, dep.Mode(),
		"handler must enqueue ModeSeedBuild deployments, not ModeValidation")
	assert.Equal(t, model.StatusGated, dep.Status(),
		"a seed-build deployment waits for the candidate schema")
	require.NotNil(t, dep.MessageProcessingID())
	assert.Equal(t, msgProcID, *dep.MessageProcessingID())
	assert.True(t, dep.IsDeployable(), "seed-build row must be immediately deployable")

	cmd := dep.ValidationCommand()
	assert.Equal(t, "rel-seed-2026", cmd.ReleaseID)
	assert.Equal(t, "seed.shop.country_codes", cmd.NodeID)
	assert.Equal(t, "shop", cmd.ProjectName)
	assert.Equal(t, "public", cmd.SchemaName)
	assert.Equal(t, "country_codes", cmd.TableName)
	assert.Equal(t, string(pkg_model.NodeTypeDbtSeed), cmd.NodeType)
	assert.Equal(t, "sha-seed1", cmd.ImageTag)
	assert.Equal(t, "_candidate_rel_seed_2026", cmd.CandidateSchema)
	assert.NotEmpty(t, cmd.JobName, "handler must populate JobName via BuildValidationJobName")
	// The seed's check in the validation leg is a Job of the same release and
	// node, so the seed build's Job has a name of its own: the worker refuses
	// a Job whose name another attempt holds.
	assert.NotEqual(t, handlers.BuildValidationJobName("rel-seed-2026", "seed.shop.country_codes"), cmd.JobName)
	// Seed-build tasks have no SQL URI, upstreams, validation op, or prod schema.
	assert.Empty(t, cmd.CandidateArtifactURI)
	assert.Empty(t, cmd.UpstreamNodeIDs)
	assert.Empty(t, cmd.ValidationOp)
	assert.Empty(t, cmd.ProdSchema)
}

func TestSeedBuildRequestedHandler_MultipleSeeds(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}

	evt := events.SeedBuildRequested{
		ReleaseID:       "rel-multi",
		Project:         "shop",
		CandidateSchema: "_candidate_rel_multi",
		Seeds: []events.SeedBuildNode{
			{
				NodeID: "seed.shop.a", ProjectName: "shop", SchemaName: "public",
				TableName: "a", NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "t1",
			},
			{
				NodeID: "seed.shop.b", ProjectName: "shop", SchemaName: "public",
				TableName: "b", NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "t2",
			},
		},
	}

	h := handlers.NewSeedBuildRequestedHandler(discardLogger(), &recordedSchemas{})
	require.NoError(t, h.Handle(context.Background(), u, evt, uuid.Nil))
	require.Len(t, depl.added, 2)

	seen := map[string]bool{}
	for _, dep := range depl.added {
		assert.Equal(t, model.ModeSeedBuild, dep.Mode())
		assert.Equal(t, model.StatusGated, dep.Status(), "every seed waits for the candidate schema")
		seen[dep.ValidationCommand().NodeID] = true
	}
	assert.True(t, seen["seed.shop.a"])
	assert.True(t, seen["seed.shop.b"])
}

func TestSeedBuildRequestedHandler_MsgProcIDNilAllowed(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}

	evt := events.SeedBuildRequested{
		ReleaseID:       "rel-nil",
		Project:         "shop",
		CandidateSchema: "_cand",
		Seeds: []events.SeedBuildNode{
			{NodeID: "seed.s.x", ProjectName: "s", SchemaName: "sc", TableName: "x",
				NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "t"},
		},
	}

	h := handlers.NewSeedBuildRequestedHandler(discardLogger(), &recordedSchemas{})
	require.NoError(t, h.Handle(context.Background(), u, evt, uuid.Nil))
	require.Len(t, depl.added, 1)
	// uuid.Nil msgProcID → nil pointer stored on deployment
	assert.Nil(t, depl.added[0].MessageProcessingID())
}

// TestSeedBuildRequestedHandler_ThreadsSourceOverlayURI verifies the handler
// puts a fix's source overlay on every enqueued seed-build
// task, which is what carries it onto the seed Job's pod spec.
func TestSeedBuildRequestedHandler_ThreadsSourceOverlayURI(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}

	evt := events.SeedBuildRequested{
		ReleaseID:       "verify-rel-seed-1-shop-a1",
		Project:         "shop",
		Mode:            "seed_build",
		CandidateSchema: "_candidate_verify_rel_seed_1",
		Seeds: []events.SeedBuildNode{
			{NodeID: "seed.shop.country_codes", ProjectName: "shop", SchemaName: "public",
				TableName: "country_codes", NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "sha-seed1", ChangedByFix: true},
			{NodeID: "seed.shop.currencies", ProjectName: "shop", SchemaName: "public",
				TableName: "currencies", NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "sha-seed1", ChangedByFix: true},
			// A seed of another project that production lacks: the fix did not
			// change it, so its Job runs no fix's code.
			{NodeID: "seed.finance.rates", ProjectName: "finance", SchemaName: "finance",
				TableName: "rates", NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "sha-fin"},
		},
		SeedIDsInOrder:   []string{"seed.shop.country_codes", "seed.shop.currencies", "seed.finance.rates"},
		SourceOverlayURI: "s3://continuo/shop/verify-rel-seed-1-shop-a1/source-overlay.tar.gz",
		Fix:              true,
	}

	h := handlers.NewSeedBuildRequestedHandler(discardLogger(), &recordedSchemas{})
	require.NoError(t, h.Handle(context.Background(), u, evt, uuid.Nil))
	require.Len(t, depl.added, 3)
	for _, dep := range depl.added[:2] {
		assert.Equal(t, evt.SourceOverlayURI, dep.ValidationCommand().SourceOverlayURI, "a seed the fix changed loads the fix's file")
		assert.True(t, dep.ValidationCommand().ChangedByFix)
	}
	other := depl.added[2].ValidationCommand()
	assert.Empty(t, other.SourceOverlayURI, "a seed the fix did not change gets no overlay")
	assert.False(t, other.ChangedByFix)
}

// Each seed's deployment keeps its image's digest, so its Job runs the team
// image by digest.
func TestSeedBuildRequestedHandler_ThreadsEachSeedsImageDigest(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}
	evt := events.SeedBuildRequested{
		ReleaseID: "rel-1", Project: "shop", Mode: "seed_build", CandidateSchema: "_candidate_rel_1",
		Seeds: []events.SeedBuildNode{
			{NodeID: "seed.shop.country_codes", ProjectName: "shop", SchemaName: "public", TableName: "country_codes",
				NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "sha-seed1", ImageDigest: "sha256:6553655365536553655365536553655365536553655365536553655365536553"},
		},
		SeedIDsInOrder: []string{"seed.shop.country_codes"},
	}

	require.NoError(t, handlers.NewSeedBuildRequestedHandler(discardLogger(), &recordedSchemas{}).Handle(context.Background(), u, evt, uuid.Nil))

	require.Len(t, depl.added, 1)
	assert.Equal(t, "sha256:6553655365536553655365536553655365536553655365536553655365536553", depl.added[0].ValidationCommand().ImageDigest)
}

// Each seed's dependents check is stored on its deployment's command, so the Job
// created for it runs the check.
func TestSeedBuildRequestedHandler_StoresEachSeedsDependentsCheck(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}
	pf := &seedreload.DependentsCheck{Mode: seedreload.ReportMode, Family: warehouse.SchemaBound, Relation: "public.country_codes"}
	evt := events.SeedBuildRequested{
		ReleaseID: "rel-seed-2026", Project: "shop", Mode: "seed_build", CandidateSchema: "_candidate_rel_seed_2026",
		Seeds: []events.SeedBuildNode{
			{NodeID: "seed.shop.country_codes", ProjectName: "shop", SchemaName: "public", TableName: "country_codes",
				NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "sha-seed1", DependentsCheck: pf},
			{NodeID: "seed.shop.currencies", ProjectName: "shop", SchemaName: "public", TableName: "currencies",
				NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "sha-seed2"},
		},
	}

	require.NoError(t, handlers.NewSeedBuildRequestedHandler(discardLogger(), &recordedSchemas{}).Handle(context.Background(), u, evt, uuid.New()))

	require.Len(t, depl.added, 2)
	assert.Same(t, pf, depl.added[0].ValidationCommand().DependentsCheck)
	assert.Nil(t, depl.added[1].ValidationCommand().DependentsCheck)
}

// Every seed build of a request names the releasing project and carries the
// fix mark, and so does the schema Job that creates its candidate schema.
func TestSeedBuildRequestedHandler_EveryRowCarriesTheReleasingProjectAndTheFixMark(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}
	schemas := &recordedSchemas{}
	evt := events.SeedBuildRequested{
		ReleaseID: "rel", Project: "shop", Fix: true, Mode: "seed_build", CandidateSchema: "_candidate_rel",
		Seeds: []events.SeedBuildNode{{NodeID: "seed.shop.fx", ProjectName: "shop", SchemaName: "public",
			TableName: "fx", NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "t"}},
		SeedIDsInOrder: []string{"seed.shop.fx"},
	}
	require.NoError(t, handlers.NewSeedBuildRequestedHandler(discardLogger(), schemas).Handle(context.Background(), u, evt, uuid.Nil))
	require.Len(t, depl.added, 1)
	assert.Equal(t, "shop", depl.added[0].ValidationCommand().ReleaseProject)
	assert.True(t, depl.added[0].ValidationCommand().Fix)
	assert.Equal(t, []string{"shop"}, schemas.projects)
}

// A seed-build request that names no releasing project (one an earlier
// release-controller wrote) takes the project of the release's compile.
func TestSeedBuildRequestedHandler_ARequestWithNoProjectTakesTheProjectItsCompileCompiled(t *testing.T) {
	depl := &stubDeploymentsRepo{compiledProjects: map[string]string{"rel": "shop"}}
	schemas := &recordedSchemas{}
	evt := events.SeedBuildRequested{
		ReleaseID: "rel", Mode: "seed_build", CandidateSchema: "_candidate_rel",
		Seeds: []events.SeedBuildNode{{NodeID: "seed.shop.fx", ProjectName: "shop", SchemaName: "public",
			TableName: "fx", NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "t"}},
		SeedIDsInOrder: []string{"seed.shop.fx"},
	}
	require.NoError(t, handlers.NewSeedBuildRequestedHandler(discardLogger(), schemas).Handle(context.Background(),
		&fakes.FakeUnitOfWork{Deployments: depl}, evt, uuid.Nil))
	require.Len(t, depl.added, 1)
	assert.Equal(t, "shop", depl.added[0].ValidationCommand().ReleaseProject)
	assert.Equal(t, []string{"shop"}, schemas.projects)
}

// Each seed's deployment keeps the memory and the CPU the seed asks for, so
// its Job gets them.
func TestSeedBuildRequestedHandler_StoresTheSizeEachSeedAsksFor(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}
	asked := pkg_model.JobAmounts{MemoryBytes: 2 << 30, CPUMillicores: 1500}
	evt := events.SeedBuildRequested{
		ReleaseID: "rel-1", Project: "shop", Mode: "seed_build", CandidateSchema: "_candidate_rel_1",
		Seeds: []events.SeedBuildNode{
			{NodeID: "seed.shop.country_codes", ProjectName: "shop", SchemaName: "public", TableName: "country_codes",
				NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "sha-seed1", Asked: asked},
			{NodeID: "seed.shop.currencies", ProjectName: "shop", SchemaName: "public", TableName: "currencies",
				NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "sha-seed1"},
		},
	}

	require.NoError(t, handlers.NewSeedBuildRequestedHandler(discardLogger(), &recordedSchemas{}).Handle(context.Background(), u, evt, uuid.New()))

	require.Len(t, depl.added, 2)
	assert.Equal(t, asked, depl.added[0].ValidationCommand().ToValidationJobSpec().Asked)
	assert.Zero(t, depl.added[1].ValidationCommand().Asked)
}
