package handlers

import (
	"testing"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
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

// The team's own dbt builds a changed model or snapshot, so its entry names
// the node as dbt knows it (unique id and file) and carries the size it asks
// for. No other entry does: the runtime builds those alone.
func TestValidationNodesInOrder_NamesToDbtTheNodesTheTeamsDbtBuilds(t *testing.T) {
	asked := pkg_model.JobAmounts{MemoryBytes: 2 << 30, CPUMillicores: 500}
	node := func(id, nodeType, materialized string) release.Node {
		return release.Node{UniqueID: id, SchemaName: "analytics", TableName: id, NodeType: nodeType, ProjectName: "s", ImageTag: "t",
			ManifestUniqueID: "dbt." + id, OriginalFilePath: "files/" + id, Asked: asked, Materialized: materialized}
	}
	topo := release.Topology{
		node("history", "dbt-snapshot", "snapshot"), node("orders", "dbt-model", "table"), node("rates", "dbt-seed", "seed"),
		node("score", "python-node", ""), node("test", "dbt-test", "test"), node("upstream", "dbt-model", "table"),
	}
	ids := []string{"history", "orders", "rates", "score", "test", "upstream"}
	in, rebuilt := map[string]bool{}, map[string]bool{}
	for _, id := range ids {
		in[id], rebuilt[id] = true, id != "upstream"
	}

	got := validationNodesInOrder("b", "rel-1", topo, ids, in, release.ValidationPlan{Rebuilt: rebuilt}, nil)

	for i, id := range ids {
		if id != "history" && id != "orders" {
			for _, key := range []string{"manifest_unique_id", "original_file_path", "memory_bytes", "cpu_millicores"} {
				assert.NotContains(t, got[i], key, id)
			}
			continue
		}
		assert.Equal(t, "dbt."+id, got[i]["manifest_unique_id"])
		assert.Equal(t, "files/"+id, got[i]["original_file_path"])
		assert.EqualValues(t, 2<<30, got[i]["memory_bytes"])
		assert.EqualValues(t, 500, got[i]["cpu_millicores"])
	}
}

// The team's own dbt builds a model only when dbt's build of it makes one table
// or view of the warehouse: an external model would write production's file, an
// ephemeral one makes no table, and what a team's own materialization does
// continuo cannot tell.
func TestValidationNodesInOrder_NamesNoModelToDbtWhoseBuildIsMoreOrLessThanItsTable(t *testing.T) {
	for materialized, builtByDbt := range map[string]bool{
		"table": true, "view": true, "incremental": true, "materialized_view": true,
		"ephemeral": false, "external": false, "table_function": false, "insert_by_period": false, "": false,
	} {
		topo := release.Topology{{UniqueID: "orders", SchemaName: "a", TableName: "orders", NodeType: "dbt-model", ProjectName: "s", ImageTag: "t",
			ManifestUniqueID: "model.s.orders", ManifestReleaseID: "rel-1", OriginalFilePath: "models/orders.sql", Materialized: materialized,
			Asked: pkg_model.JobAmounts{MemoryBytes: 1 << 30}}}
		in := map[string]bool{"orders": true}

		got := validationNodesInOrder("b", "rel-1", topo, []string{"orders"}, in, release.ValidationPlan{Rebuilt: in}, nil)[0]

		assert.Equal(t, "build_from_sql", got["validation_op"], materialized)
		assert.NotEmpty(t, got["candidate_artifact_uri"], materialized)
		for _, key := range []string{"manifest_unique_id", "original_file_path", "memory_bytes"} {
			if builtByDbt {
				assert.Contains(t, got, key, materialized)
			} else {
				assert.NotContains(t, got, key, materialized)
			}
		}
	}
}

// A node that asks for no size carries none.
func TestValidationNodesInOrder_CarriesNoSizeWhenNoneIsAsked(t *testing.T) {
	topo := release.Topology{{UniqueID: "orders", SchemaName: "a", TableName: "orders", NodeType: "dbt-model", ProjectName: "s", ImageTag: "t",
		ManifestUniqueID: "model.s.orders", OriginalFilePath: "models/orders.sql", Materialized: "table"}}
	in := map[string]bool{"orders": true}
	got := validationNodesInOrder("b", "rel-1", topo, []string{"orders"}, in, release.ValidationPlan{Rebuilt: in}, nil)
	assert.Contains(t, got[0], "manifest_unique_id")
	assert.NotContains(t, got[0], "memory_bytes")
	assert.NotContains(t, got[0], "cpu_millicores")
}
