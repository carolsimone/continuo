package handlers

import (
	"testing"

	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/stretchr/testify/assert"
)

func TestValidationNodesInOrder_CarriesRelationNameOnlyWhenSet(t *testing.T) {
	topo := release.Topology{
		{UniqueID: "analytics.orders", SchemaName: "analytics", TableName: "orders", RelationName: "Orders_Tbl", NodeType: "dbt-model", ProjectName: "s", ImageTag: "t"},
		{UniqueID: "analytics.dim.v2", SchemaName: "analytics", TableName: "dim.v2", RelationName: "dim_v2", NodeType: "dbt-model", ProjectName: "s", ImageTag: "t"},
		{UniqueID: "analytics.plain", SchemaName: "analytics", TableName: "plain", NodeType: "dbt-model", ProjectName: "s", ImageTag: "t"},
	}
	ids := []string{"analytics.dim.v2", "analytics.orders", "analytics.plain"}
	in := map[string]bool{"analytics.dim.v2": true, "analytics.orders": true, "analytics.plain": true}
	got := validationNodesInOrder("b", "rel-1", topo, ids, in, release.ValidationPlan{Rebuilt: in}, nil)
	assert.Equal(t, "dim_v2", got[0]["relation_name"])
	assert.Equal(t, "dim.v2", got[0]["table_name"])
	assert.Equal(t, "Orders_Tbl", got[1]["relation_name"])
	assert.NotContains(t, got[2], "relation_name")
}

func TestValidationNodesInOrder_CarriesEachNodesCandidateTables(t *testing.T) {
	topo := release.Topology{
		{UniqueID: "analytics.orders", SchemaName: "analytics", TableName: "orders", NodeType: "dbt-model", ProjectName: "s", ImageTag: "t",
			ResolvedRelationID: "analytics.orders", UpstreamUniqueIDs: []string{"analytics.stg_orders", "raw.events"},
			ManifestUniqueID: "model.s.orders", ManifestReleaseID: "rel-1"},
		{UniqueID: "analytics.stg_orders", SchemaName: "analytics", TableName: "stg_orders", NodeType: "dbt-model", ProjectName: "s", ImageTag: "t",
			ResolvedRelationID: "analytics.stg_orders"},
		{UniqueID: "raw.events", SchemaName: "raw", TableName: "events", NodeType: "unknown-external", ResolvedRelationID: "raw.events"},
	}
	ids := []string{"analytics.orders", "analytics.stg_orders"}
	in := map[string]bool{"analytics.orders": true, "analytics.stg_orders": true}
	got := validationNodesInOrder("b", "rel-1", topo, ids, in, release.ValidationPlan{Rebuilt: map[string]bool{"analytics.orders": true}}, nil)
	assert.Equal(t, [][2]string{{"analytics", "stg_orders"}}, got[0]["candidate_tables"])
	assert.Equal(t, "s3://b/tenants/default/projects/s/rel-1/compiled/model.s.orders.sql", got[0]["candidate_artifact_uri"])
	assert.Equal(t, [][2]string{}, got[1]["candidate_tables"])
}
