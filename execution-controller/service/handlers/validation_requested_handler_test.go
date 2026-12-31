package handlers_test

import (
	"context"
	"log/slog"
	"os"
	"regexp"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/events"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/handlers"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
}

func TestValidationRequestedHandler_EnqueuesOneRowPerNode(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}

	evt := events.ValidationRequested{
		ReleaseID:       "rel-2026-05-29",
		Project:         "shop",
		Mode:            "validation",
		CandidateSchema: "public_candidate",
		Nodes: []events.ValidationNode{
			{
				NodeID:      "model.shop.orders",
				ProjectName: "dbt", SchemaName: "public", TableName: "orders",
				NodeType: pkg_model.NodeTypeDbtModel, ImageTag: "sha-orders",
			},
			{
				NodeID:      "model.shop.customers",
				ProjectName: "dbt", SchemaName: "public", TableName: "customers",
				NodeType: pkg_model.NodeTypeDbtModel, ImageTag: "sha-customers",
			},
		},
	}

	msgProcID := uuid.New()
	schemas := &recordedSchemas{}
	h := handlers.NewValidationRequestedHandler(discardLogger(), schemas)
	require.NoError(t, h.Handle(context.Background(), u, evt, msgProcID))
	require.Len(t, depl.added, 2)
	assert.Equal(t, []string{"rel-2026-05-29/public_candidate/validation"}, schemas.created,
		"the transaction writes the schema Job that creates the candidate schema")

	seen := map[string]bool{}
	for _, dep := range depl.added {
		assert.Equal(t, model.ModeValidation, dep.Mode())
		assert.Equal(t, model.StatusGated, dep.Status(), "every row waits for the candidate schema")
		require.NotNil(t, dep.MessageProcessingID())
		assert.Equal(t, msgProcID, *dep.MessageProcessingID())

		cmd := dep.ValidationCommand()
		assert.Equal(t, "rel-2026-05-29", cmd.ReleaseID)
		assert.Equal(t, "public_candidate", cmd.CandidateSchema)
		assert.NotEmpty(t, cmd.JobName, "every enqueued node carries a K8s Job name")
		assert.True(t, dep.IsDeployable(), "validation rows must be deployable")
		seen[cmd.NodeID] = true

		switch cmd.NodeID {
		case "model.shop.orders":
			assert.Equal(t, "orders", cmd.TableName)
			assert.Equal(t, "sha-orders", cmd.ImageTag)
			assert.Equal(t, string(pkg_model.NodeTypeDbtModel), cmd.NodeType)
		case "model.shop.customers":
			assert.Equal(t, "customers", cmd.TableName)
			assert.Equal(t, "sha-customers", cmd.ImageTag)
		}
	}
	assert.True(t, seen["model.shop.orders"])
	assert.True(t, seen["model.shop.customers"])
}

func TestValidationRequestedHandler_RootNodeEnqueuesPending(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}

	// A request that names no candidate schema holds no row behind a gate.
	evt := events.ValidationRequested{
		ReleaseID: "rel-1",
		Project:   "shop",
		Nodes: []events.ValidationNode{
			{NodeID: "model.shop.orders", NodeType: pkg_model.NodeTypeDbtModel, ImageTag: "sha-1"},
		},
	}

	h := handlers.NewValidationRequestedHandler(discardLogger(), &recordedSchemas{})
	require.NoError(t, h.Handle(context.Background(), u, evt, uuid.New()))
	require.Len(t, depl.added, 1)

	assert.Equal(t, model.StatusPending, depl.added[0].Status(),
		"root node with no upstreams must start pending")
}

// TestValidationRequestedHandler_BlocksGatedNodes verifies that a node with
// intra-project upstreams starts blocked while a root node starts pending.
// This is the core gating invariant: hasUpstreams drives NewValidationDeployment
// and determines whether dispatch is immediate (pending) or held (blocked).
func TestValidationRequestedHandler_BlocksGatedNodes(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}

	h := handlers.NewValidationRequestedHandler(discardLogger(), &recordedSchemas{})
	// A request that names no candidate schema holds no row behind a gate;
	// OpenGate queues a held row the same way (TestOpenGate_*).
	evt := events.ValidationRequested{
		ReleaseID: "rel", Project: "shop", Mode: "validation",
		Nodes: []events.ValidationNode{
			{NodeID: "a1", ProjectName: "s", SchemaName: "sc", TableName: "a1",
				NodeType: pkg_model.NodeTypeDbtModel, ImageTag: "t"},
			{NodeID: "a2", ProjectName: "s", SchemaName: "sc", TableName: "a2",
				NodeType: pkg_model.NodeTypeDbtModel, ImageTag: "t",
				UpstreamNodeIDs: []string{"a1"}},
		},
	}

	require.NoError(t, h.Handle(context.Background(), u, evt, uuid.Nil))
	require.Len(t, depl.added, 2)

	// Find both deployments by their NodeID.
	byNode := map[string]*model.Deployment{}
	for _, dep := range depl.added {
		byNode[dep.ValidationCommand().NodeID] = dep
	}

	a1 := byNode["a1"]
	require.NotNil(t, a1, "a1 must be enqueued")
	assert.Equal(t, model.StatusPending, a1.Status(),
		"root node with no upstreams starts pending")

	a2 := byNode["a2"]
	require.NotNil(t, a2, "a2 must be enqueued")
	assert.Equal(t, model.StatusBlocked, a2.Status(),
		"node with upstreams starts blocked")

	// The UpstreamNodeIDs are persisted in the command.
	assert.Equal(t, []string{"a1"}, a2.ValidationCommand().UpstreamNodeIDs)
}

func TestValidationRequestedHandler_ThreadsOp(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}

	evt := events.ValidationRequested{
		ReleaseID:       "rel",
		Project:         "shop",
		CandidateSchema: "_candidate_rel",
		Nodes: []events.ValidationNode{
			{
				NodeID: "model.core.dim", ProjectName: "s", SchemaName: "sc",
				TableName: "dim", NodeType: pkg_model.NodeTypeDbtModel, ImageTag: "t",
				ValidationOp: string(pkg_model.ValidationOpBuildFromProd), ProdSchema: "analytics",
			},
		},
	}

	h := handlers.NewValidationRequestedHandler(discardLogger(), &recordedSchemas{})
	require.NoError(t, h.Handle(context.Background(), u, evt, uuid.Nil))
	require.Len(t, depl.added, 1)

	cmd := depl.added[0].ValidationCommand()
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromProd), cmd.ValidationOp)
	assert.Equal(t, "analytics", cmd.ProdSchema)
}

func TestBuildValidationJobName_TruncationKeepsDeterministicHash(t *testing.T) {
	longRelease := "release-abcdefghijklmnopqrstuvwxyz0123456789"
	longNode := "model.very_long_service_name.an_extremely_long_table_identifier_indeed"

	a := handlers.BuildValidationJobName(longRelease, longNode)
	b := handlers.BuildValidationJobName(longRelease, longNode)

	assert.LessOrEqual(t, len(a), 63, "K8s Job name must be <= 63 chars")
	assert.Equal(t, a, b, "job name must be deterministic for the same inputs")

	// A different node must yield a different name even after truncation,
	// because the hash tail is derived from (release, node).
	c := handlers.BuildValidationJobName(longRelease, longNode+"_x")
	assert.NotEqual(t, a, c, "hash tail differentiates distinct nodes post-truncation")
}

func TestBuildValidationJobName_K8sCharsOnly(t *testing.T) {
	rfc1123 := regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?$`)

	cases := []struct{ release, node string }{
		{"Rel_2026.05.29", "model.SHOP.Orders"},
		{"REL", "X"},
		{"a", "b"},
		{"release/with/slashes", "model.with.DOTS_and_under"},
		{"   ", "model.x"},
	}
	for _, tc := range cases {
		name := handlers.BuildValidationJobName(tc.release, tc.node)
		assert.Regexp(t, rfc1123, name,
			"job name for (%q,%q) must be a valid RFC1123 label: got %q", tc.release, tc.node, name)
		assert.LessOrEqual(t, len(name), 63)
	}
}

func TestValidationRequestedHandler_ThreadsTheCandidateTables(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}

	evt := events.ValidationRequested{
		ReleaseID:       "rel",
		Project:         "shop",
		CandidateSchema: "_candidate_rel",
		Nodes: []events.ValidationNode{{
			NodeID: "core.orders", ProjectName: "s", SchemaName: "core", TableName: "orders",
			NodeType: pkg_model.NodeTypeDbtModel, ImageTag: "t",
			CandidateArtifactURI: "s3://b/tenants/default/projects/s/rel/compiled/model.s.orders.sql",
			CandidateTables:      [][2]string{{"core", "stg_orders"}},
		}},
	}

	h := handlers.NewValidationRequestedHandler(discardLogger(), &recordedSchemas{})
	require.NoError(t, h.Handle(context.Background(), u, evt, uuid.Nil))
	require.Len(t, depl.added, 1)

	cmd := depl.added[0].ValidationCommand()
	assert.Equal(t, [][2]string{{"core", "stg_orders"}}, cmd.CandidateTables)
	assert.Equal(t, [][2]string{{"core", "stg_orders"}}, cmd.ToValidationJobSpec().CandidateTables)
}

// Every row of a validation request keeps the project the release check
// releases beside the project of its node, and carries the fix mark; the
// schema Job that creates the candidate schema runs with the releasing
// project's login.
func TestValidationRequestedHandler_EveryRowCarriesTheReleasingProjectAndTheFixMark(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}
	schemas := &recordedSchemas{}
	h := handlers.NewValidationRequestedHandler(discardLogger(), schemas)
	evt := events.ValidationRequested{
		ReleaseID: "rel", Project: "shop", Fix: true, Mode: "validation", CandidateSchema: "_candidate_rel",
		Nodes: []events.ValidationNode{
			{NodeID: "model.shop.orders", ProjectName: "shop", SchemaName: "sc", TableName: "orders",
				NodeType: pkg_model.NodeTypeDbtModel, ImageTag: "t"},
			{NodeID: "model.crm.churn", ProjectName: "crm", SchemaName: "sc", TableName: "churn",
				NodeType: pkg_model.NodeTypeDbtModel, ImageTag: "t", ValidationOp: "build_from_prod", ProdSchema: "sc"},
		},
	}
	require.NoError(t, h.Handle(context.Background(), u, evt, uuid.Nil))
	require.Len(t, depl.added, 2)
	for _, dep := range depl.added {
		cmd := dep.ValidationCommand()
		assert.Equal(t, "shop", cmd.ReleaseProject, cmd.NodeID)
		assert.True(t, cmd.Fix, cmd.NodeID)
	}
	assert.Equal(t, "crm", depl.added[1].ValidationCommand().ProjectName, "the node keeps its own project")
	assert.Equal(t, []string{"shop"}, schemas.projects)
}

// Each row keeps whether the fix changed its node, so its Job runs the fix's
// code with the releasing project's verify login and every other node's Job
// with its own project's login.
func TestValidationRequestedHandler_EachRowKeepsWhetherTheFixChangedItsNode(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}
	h := handlers.NewValidationRequestedHandler(discardLogger(), &recordedSchemas{})
	evt := events.ValidationRequested{
		ReleaseID: "rel", Project: "shop", Fix: true, Mode: "validation", CandidateSchema: "_candidate_rel",
		Nodes: []events.ValidationNode{
			{NodeID: "model.shop.orders", ProjectName: "shop", SchemaName: "sc", TableName: "orders",
				NodeType: pkg_model.NodeTypeDbtModel, ImageTag: "t", ChangedByFix: true},
			{NodeID: "model.crm.churn", ProjectName: "crm", SchemaName: "sc", TableName: "churn",
				NodeType: pkg_model.NodeTypeDbtModel, ImageTag: "t"},
		},
	}
	require.NoError(t, h.Handle(context.Background(), u, evt, uuid.Nil))
	require.Len(t, depl.added, 2)
	assert.True(t, depl.added[0].ValidationCommand().ChangedByFix, "model.shop.orders")
	assert.False(t, depl.added[1].ValidationCommand().ChangedByFix, "model.crm.churn")
}

// A validation request that names no releasing project (one an earlier
// release-controller wrote) takes the project of the release's compile, the
// project it released, so its rows and its schema Job still name a login.
func TestValidationRequestedHandler_ARequestWithNoProjectTakesTheProjectItsCompileCompiled(t *testing.T) {
	depl := &stubDeploymentsRepo{compiledProjects: map[string]string{"rel": "shop"}}
	u := &fakes.FakeUnitOfWork{Deployments: depl}
	schemas := &recordedSchemas{}
	h := handlers.NewValidationRequestedHandler(discardLogger(), schemas)
	evt := events.ValidationRequested{
		ReleaseID: "rel", Mode: "validation", CandidateSchema: "_candidate_rel",
		Nodes: []events.ValidationNode{{NodeID: "model.crm.churn", ProjectName: "crm", SchemaName: "sc", TableName: "churn",
			NodeType: pkg_model.NodeTypeDbtModel, ImageTag: "t"}},
	}
	require.NoError(t, h.Handle(context.Background(), u, evt, uuid.Nil))
	require.Len(t, depl.added, 1)
	assert.Equal(t, "shop", depl.added[0].ValidationCommand().ReleaseProject)
	assert.Equal(t, []string{"shop"}, schemas.projects)
}

// A validation request that names no releasing project, of a release no
// compile of which this install holds (a Python release), is refused for
// good: none of its Jobs could name a login.
func TestValidationRequestedHandler_ARequestWithNoProjectAndNoCompileIsRefusedForGood(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	h := handlers.NewValidationRequestedHandler(discardLogger(), &recordedSchemas{})
	err := h.Handle(context.Background(), &fakes.FakeUnitOfWork{Deployments: depl}, events.ValidationRequested{
		ReleaseID: "rel-py", Mode: "validation", CandidateSchema: "_candidate_rel_py",
		Nodes: []events.ValidationNode{{NodeID: "py.n", ProjectName: "py", SchemaName: "sc", TableName: "n",
			NodeType: pkg_model.NodeTypePythonNode, ImageTag: "t"}},
	}, uuid.Nil)
	require.ErrorIs(t, err, pkgevents.ErrPermanent)
	assert.ErrorContains(t, err, "names no releasing project")
	assert.Empty(t, depl.added)
}

// Each row keeps what the team's own dbt needs to build its node: dbt's names
// of the node, the digest of the team image, the size the node asks for and,
// for every node of the project a fix changes, the fix's proposed source files:
// dbt loads the whole project to build one node.
func TestValidationRequestedHandler_EachRowKeepsWhatTheTeamsDbtNeeds(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}
	h := handlers.NewValidationRequestedHandler(discardLogger(), &recordedSchemas{})
	asked := pkg_model.JobAmounts{MemoryBytes: 2 << 30, CPUMillicores: 500}
	evt := events.ValidationRequested{
		ReleaseID: "rel", Project: "shop", Fix: true, Mode: "validation", CandidateSchema: "_candidate_rel",
		SourceOverlayURI: "s3://b/overlay.tar.gz",
		Nodes: []events.ValidationNode{
			{NodeID: "model.shop.orders", ProjectName: "shop", SchemaName: "sc", TableName: "orders_v2", DbtName: "orders.v2",
				ManifestUniqueID: "model.shop.orders.v2", OriginalFilePath: "models/orders_v2.sql",
				NodeType: pkg_model.NodeTypeDbtModel, ImageTag: "t", ImageDigest: "sha256:f1", Asked: asked, ChangedByFix: true},
			{NodeID: "model.crm.churn", ProjectName: "crm", SchemaName: "sc", TableName: "churn",
				NodeType: pkg_model.NodeTypeDbtModel, ImageTag: "t"},
			{NodeID: "model.shop.report", ProjectName: "shop", SchemaName: "sc", TableName: "report",
				NodeType: pkg_model.NodeTypeDbtModel, ImageTag: "t"},
		},
	}

	require.NoError(t, h.Handle(context.Background(), u, evt, uuid.Nil))

	require.Len(t, depl.added, 3)
	spec := depl.added[0].ValidationCommand().ToValidationJobSpec()
	assert.Equal(t, "orders_v2", spec.TableName)
	assert.Equal(t, "orders.v2", spec.DbtName)
	assert.Equal(t, "model.shop.orders.v2", spec.ManifestUniqueID)
	assert.Equal(t, "models/orders_v2.sql", spec.OriginalFilePath)
	assert.Equal(t, "sha256:f1", spec.ImageDigest)
	assert.Equal(t, asked, spec.Asked)
	assert.Equal(t, "s3://b/overlay.tar.gz", spec.SourceOverlayURI)
	assert.Empty(t, depl.added[1].ValidationCommand().SourceOverlayURI, "the fix is of another project")
	below := depl.added[2].ValidationCommand()
	assert.Equal(t, "s3://b/overlay.tar.gz", below.SourceOverlayURI, "dbt loads the fixed project to build a node below the fix")
	assert.False(t, below.ChangedByFix)
}
