package topology_test

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func count(n int) *int { return &n }

func spec(schema, table, nodeType string, upstream ...string) topology.NodeSpec {
	return topology.NodeSpec{
		UniqueID: schema + "." + table, ProjectName: "svc", SchemaName: schema, TableName: table,
		NodeType: nodeType, TestCount: count(0), ContentHash: "h-" + schema + "-" + table, ImageTag: "svc:1",
		ScheduleName: "daily", UpstreamUniqueIDs: upstream,
	}
}

func testSpec(name, upstream string) topology.NodeSpec {
	return topology.NodeSpec{
		UniqueID: "test.svc." + name, ProjectName: "svc", SchemaName: "stg", TableName: name,
		NodeType: "dbt-test", UpstreamUniqueIDs: []string{upstream},
	}
}

func TestKeyOf_LowercasesSchemaAndTable(t *testing.T) {
	assert.Equal(t, topology.NodeKey("raw.orders"), topology.KeyOf("RAW", "Orders"))
}

func TestNewRelease_DropsTestsAndSortsNodesByKey(t *testing.T) {
	rel, err := topology.NewRelease("default", "rel-1", 7, "s3://continuo/k", "ab12", []topology.NodeSpec{
		spec("stg", "orders", "dbt-model", "raw.orders"),
		testSpec("not_null_orders_id", "stg.orders"),
		spec("raw", "orders", "dbt-seed"),
	})
	require.NoError(t, err)

	assert.Equal(t, "default", rel.TenantID)
	assert.Equal(t, "rel-1", rel.ReleaseID)
	assert.Equal(t, int64(7), rel.PromotionSeq)
	assert.Equal(t, "s3://continuo/k", rel.TopologyURI)
	require.Len(t, rel.Nodes, 2)
	assert.Equal(t, topology.NodeKey("raw.orders"), rel.Nodes[0].Key)
	assert.Equal(t, topology.Node{
		Key: "stg.orders", UniqueID: "stg.orders", ProjectName: "svc", SchemaName: "stg", TableName: "orders",
		NodeType: "dbt-model", TestCount: count(0), ContentHash: "h-stg-orders", ImageTag: "svc:1", ScheduleName: "daily",
	}, rel.Nodes[1])
}

// A node keeps the image digest its release named beside the tag.
func TestNewRelease_KeepsEachNodesImageDigest(t *testing.T) {
	const digest = "sha256:51c951c951c951c951c951c951c951c951c951c951c951c951c951c951c951c9"
	withDigest := spec("stg", "orders", "dbt-model")
	withDigest.ImageDigest = digest
	rel, err := topology.NewRelease("default", "rel-1", 1, "u", "s", []topology.NodeSpec{withDigest, spec("raw", "orders", "dbt-seed")})
	require.NoError(t, err)
	assert.Equal(t, "", rel.Nodes[0].ImageDigest)
	assert.Equal(t, digest, rel.Nodes[1].ImageDigest)
}

// A node keeps the memory and the CPU its contract asks for.
func TestNewRelease_KeepsTheSizeEachNodeAsksFor(t *testing.T) {
	asked := model.JobAmounts{MemoryBytes: 8 << 30, CPUMillicores: 2500}
	big := spec("stg", "orders", "dbt-model")
	big.Asked = asked
	rel, err := topology.NewRelease("default", "rel-1", 1, "u", "s", []topology.NodeSpec{big, spec("raw", "orders", "dbt-seed")})
	require.NoError(t, err)
	assert.Zero(t, rel.Nodes[0].Asked)
	assert.Equal(t, asked, rel.Nodes[1].Asked)
}

// A Python node keeps how it writes its table, and only the mode replace says
// that a run of it replaces the table.
func TestNewRelease_KeepsEachPythonNodesModeType(t *testing.T) {
	inMode := func(table string, mode model.ModeType) topology.NodeSpec {
		s := spec("ml", table, "python-node")
		s.ModeType = mode
		return s
	}
	rel, err := topology.NewRelease("default", "rel-1", 1, "u", "s", []topology.NodeSpec{
		inMode("a_replace", model.ModeTypeReplace), inMode("b_append", model.ModeTypeAppend), inMode("c_upsert", model.ModeTypeUpsert),
		inMode("d_unstated", ""), spec("stg", "orders", "dbt-model"),
	})
	require.NoError(t, err)
	var modes []model.ModeType
	var replaced []bool
	for _, n := range rel.Nodes {
		modes, replaced = append(modes, n.ModeType), append(replaced, n.ModeType.ReplacesTable())
	}
	assert.Equal(t, []model.ModeType{model.ModeTypeReplace, model.ModeTypeAppend, model.ModeTypeUpsert, "", ""}, modes)
	assert.Equal(t, []bool{true, false, false, false, false}, replaced)
}

// An upstream that names a dbt test or a node the release does not hold yields
// no edge, and a repeated upstream yields one.
func TestNewRelease_DerivesEdgesBetweenNonTestNodes(t *testing.T) {
	rel, err := topology.NewRelease("default", "rel-1", 1, "u", "s", []topology.NodeSpec{
		spec("mart", "revenue", "dbt-model", "stg.orders", "stg.orders", "raw.customers", "test.svc.not_null_orders_id", "ext.unknown"),
		spec("stg", "orders", "dbt-model", "raw.orders"),
		spec("raw", "orders", "dbt-seed"),
		spec("raw", "customers", "dbt-seed"),
		testSpec("not_null_orders_id", "stg.orders"),
	})
	require.NoError(t, err)
	assert.Equal(t, []topology.Edge{
		{Upstream: "raw.customers", Downstream: "mart.revenue"},
		{Upstream: "raw.orders", Downstream: "stg.orders"},
		{Upstream: "stg.orders", Downstream: "mart.revenue"},
	}, rel.Edges)
}

func TestNewRelease_WithoutUpstreamsHasNoEdges(t *testing.T) {
	rel, err := topology.NewRelease("default", "rel-1", 1, "u", "s", []topology.NodeSpec{spec("raw", "orders", "dbt-seed")})
	require.NoError(t, err)
	assert.NotNil(t, rel.Edges)
	assert.Empty(t, rel.Edges)
}

func TestNewRelease_RejectsTwoNodesWithOneKey(t *testing.T) {
	_, err := topology.NewRelease("default", "rel-1", 1, "u", "s", []topology.NodeSpec{
		spec("raw", "orders", "dbt-seed"),
		{UniqueID: "RAW.Orders", ProjectName: "svc-2", SchemaName: "RAW", TableName: "Orders", NodeType: "python-csv"},
	})
	require.Error(t, err)
	assert.ErrorIs(t, err, topology.ErrDuplicateNodeKey)
	assert.Contains(t, err.Error(), `"raw.orders"`)
}

// A dbt test is dropped before keys are compared, so a test that shares its
// model's schema and table is not a collision.
func TestNewRelease_TestsNeverCollide(t *testing.T) {
	rel, err := topology.NewRelease("default", "rel-1", 1, "u", "s", []topology.NodeSpec{
		spec("stg", "orders", "dbt-model"),
		testSpec("orders", "stg.orders"),
	})
	require.NoError(t, err)
	assert.Len(t, rel.Nodes, 1)
}

func TestNewRelease_LowercasesTheChecksum(t *testing.T) {
	rel, err := topology.NewRelease("default", "rel-1", 1, "u", "ABCDEF01", nil)
	require.NoError(t, err)
	assert.Equal(t, "abcdef01", rel.TopologySHA256)
	assert.Empty(t, rel.Nodes)
}

// An unknown test count stays unknown, and a known one is copied rather than
// shared with the caller's spec.
func TestNewRelease_CopiesTheTestCount(t *testing.T) {
	unknown := spec("raw", "a", "dbt-seed")
	unknown.TestCount = nil
	known := spec("raw", "b", "dbt-seed")
	known.TestCount = count(3)

	rel, err := topology.NewRelease("default", "rel-1", 1, "u", "s", []topology.NodeSpec{unknown, known})
	require.NoError(t, err)
	*known.TestCount = 9

	assert.Nil(t, rel.Nodes[0].TestCount)
	require.NotNil(t, rel.Nodes[1].TestCount)
	assert.Equal(t, 3, *rel.Nodes[1].TestCount)
}

// A declared timeout is copied onto the stored node, an undeclared one stays
// nil, and the stored value is not shared with the caller's spec.
func TestNewRelease_CopiesTheTimeout(t *testing.T) {
	undeclared := spec("raw", "a", "dbt-seed")
	declared := spec("raw", "b", "dbt-seed")
	declared.TimeoutSeconds = count(28800)

	rel, err := topology.NewRelease("default", "rel-1", 1, "u", "s", []topology.NodeSpec{undeclared, declared})
	require.NoError(t, err)
	*declared.TimeoutSeconds = 1

	assert.Nil(t, rel.Nodes[0].TimeoutSeconds)
	require.NotNil(t, rel.Nodes[1].TimeoutSeconds)
	assert.Equal(t, 28800, *rel.Nodes[1].TimeoutSeconds)
}

func TestPointer_IsZero(t *testing.T) {
	assert.True(t, topology.Pointer{}.IsZero())
	assert.False(t, topology.Pointer{ReleaseID: "rel-1", PromotionSeq: 1}.IsZero())
}

func TestDecidePointer(t *testing.T) {
	live := topology.Pointer{ReleaseID: "rel-1", PromotionSeq: 5}
	cases := []struct {
		name      string
		live      topology.Pointer
		releaseID string
		seq       int64
		want      topology.PointerOutcome
	}{
		{"no live release", topology.Pointer{}, "rel-1", 1, topology.PointerMoved},
		{"a higher seq of another release", live, "rel-2", 6, topology.PointerMoved},
		{"a higher seq of the live release", live, "rel-1", 6, topology.PointerMoved},
		{"the live promotion again", live, "rel-1", 5, topology.PointerRedelivered},
		{"another release under the live seq", live, "rel-2", 5, topology.PointerConflict},
		{"a lower seq of another release", live, "rel-0", 4, topology.PointerStale},
		{"a lower seq of the live release", live, "rel-1", 4, topology.PointerStale},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, topology.DecidePointer(tc.live, tc.releaseID, tc.seq))
		})
	}
}

func TestPointerOutcome_String(t *testing.T) {
	assert.Equal(t, "moved", topology.PointerMoved.String())
	assert.Equal(t, "redelivered", topology.PointerRedelivered.String())
	assert.Equal(t, "stale", topology.PointerStale.String())
	assert.Equal(t, "conflict", topology.PointerConflict.String())
	assert.Equal(t, "unknown", topology.PointerOutcome(0).String())
}

// An unknown-external node is a table a node reads and no node builds. It has no
// project, no content hash, no schedule and no image, and it is a node of the
// release like any other: it is kept with every field as the artifact states
// it, and the node that reads it has an edge from it.
func TestNewRelease_KeepsAnUnknownExternalNode(t *testing.T) {
	unknownExternal := topology.NodeSpec{
		UniqueID: "raw.external_probe", SchemaName: "raw", TableName: "external_probe", NodeType: "unknown-external", TestCount: count(0),
	}
	rel, err := topology.NewRelease("default", "rel-1", 1, "u", "s", []topology.NodeSpec{
		spec("stg", "orders", "dbt-model", "raw.external_probe"),
		unknownExternal,
	})
	require.NoError(t, err)

	require.Len(t, rel.Nodes, 2)
	assert.Equal(t, topology.Node{
		Key: "raw.external_probe", UniqueID: "raw.external_probe", SchemaName: "raw", TableName: "external_probe",
		NodeType: "unknown-external", TestCount: count(0),
	}, rel.Nodes[0], "empty project name, content hash, image tag and schedule name are kept empty")
	assert.Equal(t, []topology.Edge{{Upstream: "raw.external_probe", Downstream: "stg.orders"}}, rel.Edges)
}

func TestNewRelease_CopiesSeedColumnsHash(t *testing.T) {
	rel, err := topology.NewRelease("default", "rel-1", 1, "s3://b/k", "abc", []topology.NodeSpec{
		{UniqueID: "raw.countries", SchemaName: "raw", TableName: "countries", NodeType: "dbt-seed", ContentHash: "sha256:a", SeedColumnsHash: "sha256:e5a0"}})
	require.NoError(t, err)
	assert.Equal(t, "sha256:e5a0", rel.Nodes[0].SeedColumnsHash)
}

// A node is dormant when continuo builds it and it belongs to no schedule. An
// unknown-external node, which no node builds, and a node of a schedule are
// not dormant.
func TestNode_IsDormant(t *testing.T) {
	for _, tc := range []struct {
		nodeType, schedule string
		want               bool
	}{
		{"dbt-model", "", true},
		{"dbt-snapshot", "", true},
		{"python-node", "", true},
		{"dbt-model", "daily", false},
		{"dbt-seed", "seed", false},
		{"unknown-external", "", false},
		{"dbt-macro", "", false},
	} {
		n := topology.Node{Key: "stg.n", NodeType: tc.nodeType, ScheduleName: tc.schedule}
		assert.Equal(t, tc.want, n.IsDormant(), "%s of schedule %q", tc.nodeType, tc.schedule)
	}
}

func TestNodeRelation_FallsBackToTheKey(t *testing.T) {
	assert.Equal(t, "stg.orders", topology.Node{Key: "stg.orders"}.Relation())
	assert.Equal(t, "stg.alias", topology.Node{Key: "stg.orders", ResolvedRelationID: "stg.alias"}.Relation())
}

func TestNewRelease_CopiesMaterializedFullRefreshAndRelation(t *testing.T) {
	yes := true
	seed := spec("raw", "countries", "dbt-seed")
	seed.Materialized, seed.FullRefresh = "seed", &yes
	view := spec("stg", "v", "dbt-model", "raw.countries")
	view.Materialized, view.ResolvedRelationID = "view", "stg.v_alias"

	rel, err := topology.NewRelease("default", "rel-1", 1, "s3://b/k", "abc", []topology.NodeSpec{seed, view})
	require.NoError(t, err)

	assert.Equal(t, "seed", rel.Nodes[0].Materialized)
	require.NotNil(t, rel.Nodes[0].FullRefresh)
	assert.True(t, *rel.Nodes[0].FullRefresh)
	assert.NotSame(t, seed.FullRefresh, rel.Nodes[0].FullRefresh, "the release owns its copy of the flag")
	assert.Equal(t, "stg.v_alias", rel.Nodes[1].Relation())
	assert.Nil(t, rel.Nodes[1].FullRefresh)
}

// A view and a materialized view are the relations a run builds again when a
// table they read is created again; no other materialization is.
func TestNode_IsView(t *testing.T) {
	for materialized, want := range map[string]bool{
		"view": true, "materialized_view": true, "table": false, "incremental": false, "ephemeral": false, "seed": false, "": false,
	} {
		assert.Equal(t, want, topology.Node{Materialized: materialized}.IsView(), materialized)
	}
}
