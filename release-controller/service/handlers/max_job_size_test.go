package handlers_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const gib = int64(1) << 30

// tellMaxJobSize has the default tenant's worker tell most, the way the event
// from execution-controller does.
func tellMaxJobSize(t *testing.T, deps *handlers.Deps, tenant string, most pkg_model.MaxJobSizes) {
	t.Helper()
	require.NoError(t, handlers.HandleMaxJobSizeTold(context.Background(), deps, handlers.HandleMaxJobSizeToldInput{
		TenantID: tenant, ToldAt: time.Unix(50, 0).UTC(), MaxJobSizes: most,
	}))
}

// mlTopology is project ml's candidate, whose churn_score asks for asked,
// beside a node of project finance that asks for 32Gi of memory.
func mlTopology(asked pkg_model.JobAmounts) release.Topology {
	return release.Topology{
		{UniqueID: "finance.big", ProjectName: "finance", NodeType: "dbt-model", ContentHash: "h1", Asked: pkg_model.JobAmounts{MemoryBytes: 32 * gib}},
		{UniqueID: "ml.churn_score", ProjectName: "ml", NodeType: "python-node", ContentHash: "h2", Asked: asked},
		{UniqueID: "ml.plain", ProjectName: "ml", NodeType: "dbt-model", ContentHash: "h3"},
	}
}

func eightGib() pkg_model.MaxJobSizes {
	return pkg_model.MaxJobSizes{Default: pkg_model.JobAmounts{MemoryBytes: 8 * gib, CPUMillicores: 4000}}
}

const churnScoreTooBig = "ml.churn_score asks for 32Gi of memory, the maximum for project ml is 8Gi. An admin can raise it (worker.maxJobSize)"

func parseOK(t *testing.T, deps *handlers.Deps, releaseID string, topo release.Topology) {
	t.Helper()
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: releaseID, Status: "ok", TopologyRef: putTopology(t, deps, releaseID, topo),
	}))
}

// A release whose node asks for more than its project's maximum is rejected
// right after the parse, naming the node, both sizes and the setting.
func TestHandleParsedManifest_NodeOverTheMaximumJobSize_RejectsTheRelease(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"ml": "sha-ml"})
	tellMaxJobSize(t, deps, events.DefaultTenantID, eightGib())

	parseOK(t, deps, "rA", mlTopology(pkg_model.JobAmounts{MemoryBytes: 32 * gib}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, "job_size_over_maximum", r.FailReason())
	assert.Equal(t, churnScoreTooBig, r.FailDetail())
	assert.Equal(t, []string{"ml.churn_score"}, r.FailingNodes())
	assert.Nil(t, lastEntryOn(store, streams.ValidationRequestedV1), "nothing is validated")
	assert.Equal(t, "rejected", outcomeOf(t, lastEntryOn(store, streams.ReleaseCheckFinishedV1)))

	rejected := findEntry(t, store, streams.ReleaseRejectedV1)
	assert.JSONEq(t, `{
		"release_id": "rA", "reason": "job_size_over_maximum", "error_detail": "`+churnScoreTooBig+`",
		"failing_nodes": ["ml.churn_score"], "repo": "acme/demo", "commit_sha": "deadbeef", "code_bundle_uri": ""
	}`, string(tenantless(t, rejected.Payload)))
}

// tenantless is an outbox payload without the tenant that wraps it.
func tenantless(t *testing.T, payload json.RawMessage) json.RawMessage {
	t.Helper()
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(payload, &fields))
	delete(fields, "tenant_id")
	out, err := json.Marshal(fields)
	require.NoError(t, err)
	return out
}

// The maximum is checked over every node of the releasing project, so a
// release that changes nothing but one node's memory is rejected too.
func TestHandleParsedManifest_OnlyTheMemoryChanged_IsRejectedOverTheMaximum(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"ml": "sha-ml"})
	seedProd(t, deps, store, "prev", mlTopology(pkg_model.JobAmounts{}), time.Unix(1, 0).UTC())
	tellMaxJobSize(t, deps, events.DefaultTenantID, eightGib())

	parseOK(t, deps, "rA", mlTopology(pkg_model.JobAmounts{MemoryBytes: 32 * gib}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, "job_size_over_maximum", r.FailReason())
}

// The releases the maximum lets through: a node at the maximum, one within its
// project's own, one another project's node is over, and any while the
// tenant's worker has told no maximum.
func TestHandleParsedManifest_WithinTheMaximumJobSize_IsPromoted(t *testing.T) {
	big := pkg_model.JobAmounts{MemoryBytes: 32 * gib}
	mlRaised := eightGib()
	mlRaised.Projects = map[string]pkg_model.JobAmounts{"ml": {MemoryBytes: 64 * gib}}
	for name, tc := range map[string]struct {
		asked  pkg_model.JobAmounts
		tenant string
		most   pkg_model.MaxJobSizes
	}{
		"at the maximum, while another project's node is over it": {pkg_model.JobAmounts{MemoryBytes: 8 * gib, CPUMillicores: 4000}, events.DefaultTenantID, eightGib()},
		"within the project's own maximum":                        {big, events.DefaultTenantID, mlRaised},
		"no maximum told by this tenant's worker":                 {big, "another-tenant", eightGib()},
	} {
		t.Run(name, func(t *testing.T) {
			deps, store := seedToParsing(t, "rA", map[string]string{"ml": "sha-ml"})
			seedProd(t, deps, store, "prev", mlTopology(pkg_model.JobAmounts{}), time.Unix(1, 0).UTC())
			tellMaxJobSize(t, deps, tc.tenant, tc.most)

			parseOK(t, deps, "rA", mlTopology(tc.asked))

			r, err := store.GetRelease("rA")
			require.NoError(t, err)
			assert.Equal(t, releasecheck.StatusPromoted, r.Status(), "only the asked size changed, so nothing is validated: %s", r.FailDetail())
			assert.Nil(t, lastEntryOn(store, streams.ValidationRequestedV1))
		})
	}
}

// A bootstrap release skips validation, not the maximum.
func TestHandleParsedManifest_BootstrapOverTheMaximumJobSize_IsRejected(t *testing.T) {
	deps, store := seedToParsingBootstrap(t, "rA", map[string]string{"ml": "sha-ml"})
	tellMaxJobSize(t, deps, events.DefaultTenantID, eightGib())

	parseOK(t, deps, "rA", mlTopology(pkg_model.JobAmounts{MemoryBytes: 32 * gib}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, churnScoreTooBig, r.FailDetail())
}

// A fix whose code asks for more than the maximum ends its own release check
// failed, and rejects no release.
func TestHandleParsedManifest_FixOverTheMaximumJobSize_FailsTheCheck(t *testing.T) {
	deps, store := seedToParsingFix(t, "rVerify", map[string]string{"ml": "sha-ml"})
	tellMaxJobSize(t, deps, events.DefaultTenantID, eightGib())

	parseOK(t, deps, "rVerify", mlTopology(pkg_model.JobAmounts{MemoryBytes: 32 * gib}))

	r, err := store.GetRelease("rVerify")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusFailed, r.Status())
	assert.Equal(t, "job_size_over_maximum", r.FailReason())
	assert.Equal(t, churnScoreTooBig, r.FailDetail())
	assert.Nil(t, lastEntryOn(store, streams.ReleaseRejectedV1))
	assert.Equal(t, "failed", outcomeOf(t, lastEntryOn(store, streams.ReleaseCheckFinishedV1)))
}

// The seeds a release check builds carry the memory and CPU each asks for.
func TestHandleParsedManifest_SeedBuildCarriesTheAskedSize(t *testing.T) {
	deps, store := seedToParsing(t, "rA", map[string]string{"ml": "sha-ml"})

	parseOK(t, deps, "rA", release.Topology{
		{UniqueID: "ml.big_seed", ProjectName: "ml", NodeType: "dbt-seed", ImageTag: "sha-ml", Asked: pkg_model.JobAmounts{MemoryBytes: 2 * gib, CPUMillicores: 500}},
		{UniqueID: "ml.seed", ProjectName: "ml", NodeType: "dbt-seed", ImageTag: "sha-ml"},
	})

	var payload struct {
		Seeds []map[string]any `json:"seeds"`
	}
	require.NoError(t, json.Unmarshal(findEntry(t, store, streams.SeedBuildRequestedV1).Payload, &payload))
	require.Len(t, payload.Seeds, 2)
	assert.InDelta(t, 2*gib, payload.Seeds[0]["memory_bytes"], 0)
	assert.InDelta(t, 500, payload.Seeds[0]["cpu_millicores"], 0)
	assert.NotContains(t, payload.Seeds[1], "memory_bytes")
	assert.NotContains(t, payload.Seeds[1], "cpu_millicores")
}
