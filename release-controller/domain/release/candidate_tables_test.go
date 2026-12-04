package release_test

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/release-controller/domain/release"
)

// candidateSQLCase is one case of testdata/candidate_sql_cases.json: a dbt node
// of topology-controller's test releases, or one read of a Python node, with
// the node's upstreams in the topology and the table list its validation pod is
// given. continuo-python-runtime holds a copy of
// the same file and checks that, given the node's compiled SQL and that list, its
// rewrite prints the SQL the case names byte for byte.
type candidateSQLCase struct {
	Release   string `json:"release"`
	UniqueID  string `json:"unique_id"`
	Upstreams []struct {
		UniqueID           string `json:"unique_id"`
		NodeType           string `json:"node_type"`
		ResolvedRelationID string `json:"resolved_relation_id"`
	} `json:"upstreams"`
	Tables [][2]string `json:"tables"`
}

func TestCandidateTables_GivesEachCaseTheTableListThatRewritesItsSQLByteForByte(t *testing.T) {
	raw, err := os.ReadFile("testdata/candidate_sql_cases.json")
	require.NoError(t, err)
	var doc struct {
		Cases []candidateSQLCase `json:"cases"`
	}
	require.NoError(t, json.Unmarshal(raw, &doc))
	require.NotEmpty(t, doc.Cases)

	for _, c := range doc.Cases {
		node := release.Node{UniqueID: c.UniqueID, NodeType: "dbt-model"}
		topo := release.Topology{}
		for _, up := range c.Upstreams {
			node.UpstreamUniqueIDs = append(node.UpstreamUniqueIDs, up.UniqueID)
			topo = append(topo, release.Node{UniqueID: up.UniqueID, NodeType: up.NodeType, ResolvedRelationID: up.ResolvedRelationID})
		}
		topo = append(topo, node)

		want := c.Tables
		if want == nil {
			want = [][2]string{}
		}
		assert.Equal(t, want, release.CandidateTables(topo, c.UniqueID), "%s: %s", c.Release, c.UniqueID)
	}
}

func TestCandidateTables_NeverListsTheNodesOwnTable(t *testing.T) {
	// An incremental model reads its own table ({{ this }}). The validation pod
	// drops and builds that table in the candidate schema, so a read of it stays
	// on production.
	topo := release.Topology{
		{UniqueID: "analytics.orders", NodeType: "dbt-model", ResolvedRelationID: "analytics.orders",
			UpstreamUniqueIDs: []string{"analytics.orders", "analytics.stg_orders"}},
		{UniqueID: "analytics.stg_orders", NodeType: "dbt-model", ResolvedRelationID: "analytics.stg_orders"},
	}

	assert.Equal(t, [][2]string{{"analytics", "stg_orders"}}, release.CandidateTables(topo, "analytics.orders"))
}

func TestCandidateTables_LeavesOutAnUnknownExternalTable(t *testing.T) {
	topo := release.Topology{
		{UniqueID: "analytics.orders", NodeType: "dbt-model", ResolvedRelationID: "analytics.orders",
			UpstreamUniqueIDs: []string{"raw.events", "analytics.stg_orders"}},
		{UniqueID: "raw.events", NodeType: "unknown-external", ResolvedRelationID: "raw.events"},
		{UniqueID: "analytics.stg_orders", NodeType: "dbt-model", ResolvedRelationID: "analytics.stg_orders"},
	}

	assert.Equal(t, [][2]string{{"analytics", "stg_orders"}}, release.CandidateTables(topo, "analytics.orders"))
}

func TestCandidateTables_NamesTheTableAnAliasWrites(t *testing.T) {
	topo := release.Topology{
		{UniqueID: "analytics.orders", NodeType: "dbt-model", ResolvedRelationID: "analytics.orders",
			UpstreamUniqueIDs: []string{"analytics.customers"}},
		{UniqueID: "analytics.customers", NodeType: "dbt-model", TableName: "customers",
			RelationName: "Customers_Tbl", ResolvedRelationID: "analytics.customers_tbl"},
	}

	assert.Equal(t, [][2]string{{"analytics", "customers_tbl"}}, release.CandidateTables(topo, "analytics.orders"))
}

func TestCandidateTables_OfANodeTheTopologyDoesNotHoldIsEmpty(t *testing.T) {
	assert.Equal(t, [][2]string{}, release.CandidateTables(release.Topology{}, "analytics.missing"))
}
