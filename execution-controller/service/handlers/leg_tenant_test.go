package handlers_test

import (
	"context"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/events"
	"github.com/carolsimone/continuo/execution-controller/service/handlers"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every deployment a leg request enqueues is stored under the tenant that
// asked for the leg, so its Jobs run for that tenant and its result is
// published under it.
func TestLegRequestHandlers_StoreEachDeploymentUnderTheRequestsTenant(t *testing.T) {
	ctx := context.Background()
	cases := map[string]func(u *fakes.FakeUnitOfWork) error{
		"compile": func(u *fakes.FakeUnitOfWork) error {
			return handlers.NewCompileRequestedHandler(discardLogger()).Handle(ctx, u, events.CompileRequested{
				TenantID: "acme", ReleaseID: "rel-1", Project: "shop", ImageTag: "sha-1", Bucket: "b",
			}, uuid.New())
		},
		"seed build": func(u *fakes.FakeUnitOfWork) error {
			return handlers.NewSeedBuildRequestedHandler(discardLogger(), &recordedSchemas{}, nil).Handle(ctx, u, events.SeedBuildRequested{
				TenantID: "acme", ReleaseID: "rel-1", Project: "shop", Mode: "seed_build", CandidateSchema: "_candidate_rel_1",
				Seeds: []events.SeedBuildNode{
					{NodeID: "seed.shop.a", ProjectName: "shop", SchemaName: "s", TableName: "a", NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "sha-1"},
					{NodeID: "seed.shop.b", ProjectName: "shop", SchemaName: "s", TableName: "b", NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "sha-1"},
				},
			}, uuid.New())
		},
		"validation": func(u *fakes.FakeUnitOfWork) error {
			return handlers.NewValidationRequestedHandler(discardLogger(), &recordedSchemas{}, nil).Handle(ctx, u, events.ValidationRequested{
				TenantID: "acme", ReleaseID: "rel-1", Project: "shop", Mode: "validation", CandidateSchema: "_candidate_rel_1",
				Nodes: []events.ValidationNode{
					{NodeID: "model.shop.a", ProjectName: "shop", SchemaName: "s", TableName: "a", NodeType: pkg_model.NodeTypeDbtModel, ImageTag: "sha-1"},
					{NodeID: "model.shop.b", ProjectName: "shop", SchemaName: "s", TableName: "b", NodeType: pkg_model.NodeTypeDbtModel, ImageTag: "sha-1", UpstreamNodeIDs: []string{"model.shop.a"}},
				},
			}, uuid.New())
		},
	}
	for name, handle := range cases {
		t.Run(name, func(t *testing.T) {
			depl := &stubDeploymentsRepo{}
			require.NoError(t, handle(&fakes.FakeUnitOfWork{Deployments: depl}))
			require.NotEmpty(t, depl.added)
			for _, d := range depl.added {
				assert.Equal(t, "acme", d.TenantID(), "deployment %s", d.ValidationCommand().NodeID)
			}
		})
	}
}
