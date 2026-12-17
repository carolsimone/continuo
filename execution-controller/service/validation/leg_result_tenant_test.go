package validation_test

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/validation"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// legTenant is the tenant the legs of these tests run for.
const legTenant = "acme"

// legResultBody returns the JSON body of a leg result row and requires the row
// to store it under legTenant.
func legResultBody(t *testing.T, e *outbox.Entry) []byte {
	t.Helper()
	require.NotNil(t, e, "expected a leg result outbox row")
	tenantID, body, err := outbox.UnwrapTenant(e.Payload)
	require.NoError(t, err, "a leg result row stores its tenant beside its body")
	require.Equal(t, legTenant, tenantID)
	return body
}

// settledLeg returns a leg deployment of legTenant whose node ended with outcome.
func settledLeg(t *testing.T, mode model.Mode, nodeID, outcome string) *model.Deployment {
	t.Helper()
	now := time.Now()
	cmd := command.ValidationDeployTask{
		TenantID: legTenant, ReleaseID: "rel", NodeID: nodeID, CandidateSchema: "_candidate_rel",
		JobName: "j-" + nodeID, NodeType: "dbt-model", ImageTag: "t",
	}
	var d *model.Deployment
	switch mode {
	case model.ModeValidation:
		d = model.NewValidationDeployment(cmd, nil, now, false)
	case model.ModeSeedBuild:
		d = model.NewSeedBuildDeployment(cmd, nil, now)
	case model.ModeCompile:
		d = model.NewCompileDeployment(cmd, nil, now)
	}
	require.NoError(t, d.Reserve())
	require.NoError(t, handToWorker(d, now))
	require.NoError(t, d.RecordOutcome(outcome, "", "", "", now))
	return d
}

// Each leg's combined result is stored under the tenant its deployments carry,
// so it is published under the tenant that asked for the leg.
func TestLegResults_TheCombinedResultIsStoredUnderTheLegsTenant(t *testing.T) {
	ctx := context.Background()
	cases := map[model.Mode]func(dep *fakeDepRepo, out *captureOutbox) error{
		model.ModeValidation: func(dep *fakeDepRepo, out *captureOutbox) error {
			return validation.EmitValidationAggregateIfComplete(ctx, dep, out, &fakeAggRepo{won: true}, validation.DedupNamespace, legCheck("rel"), time.Now())
		},
		model.ModeSeedBuild: func(dep *fakeDepRepo, out *captureOutbox) error {
			return validation.EmitSeedBuildAggregateIfComplete(ctx, dep, out, &fakeAggRepo{won: true}, legCheck("rel"), time.Now())
		},
		model.ModeCompile: func(dep *fakeDepRepo, out *captureOutbox) error {
			return validation.SettleCompileNodeTerminal(ctx, dep, out, &fakeAggRepo{won: true}, legCheck("rel"), "shop", "ok", time.Now())
		},
	}
	for mode, emit := range cases {
		t.Run(string(mode), func(t *testing.T) {
			dep := &fakeDepRepo{results: []*model.Deployment{settledLeg(t, mode, "shop", "ok")}}
			out := &captureOutbox{}
			require.NoError(t, emit(dep, out))
			require.Len(t, out.all, 1)
			assert.Contains(t, string(legResultBody(t, out.last)), `"release_id":"rel"`)
		})
	}
}

// Every per-node row of a validation leg, the settled node's and those of the
// nodes its failure skipped, is stored under the leg's tenant, and so is the
// combined result that follows them.
func TestLegResults_EveryPerNodeRowIsStoredUnderTheLegsTenant(t *testing.T) {
	failed := settledLeg(t, model.ModeValidation, "node.a", "failed")
	cmd := failed.ValidationCommand()
	cmd.NodeID, cmd.JobName, cmd.UpstreamNodeIDs = "node.b", "j-node.b", []string{"node.a"}
	blocked := model.NewValidationDeployment(cmd, nil, time.Now(), true)
	log := &callLog{}
	out := &captureOutbox{}

	require.NoError(t, validation.SettleNodeTerminal(context.Background(),
		newChainDepRepo(log, failed, blocked), out, &orderedAggRepo{won: true, log: log},
		validation.DedupNamespace, legCheck("rel"), "node.a", "failed", time.Now()))

	require.Len(t, out.all, 3, "the failed node's row, the skipped node's row and the combined result")
	for _, e := range out.all {
		legResultBody(t, e)
	}
}
