// execution-controller/adapters/redis/validation_requested_parser_test.go
package redis

import (
	"encoding/json"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/events"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// validationPayload mirrors the flat JSON body release-controller emits in the
// "payload" field of a validation.requested:v1 message (see
// release-controller/service/handlers/handle_parsed_manifest.go). Per-node
// identity is keyed by "unique_id". candidate_artifact_uri carries an S3 URI
// pointing to the compiled SQL its compile Job stored for model/snapshot nodes.
func validationPayload() map[string]any {
	return map[string]any{
		"release_id": "rel-123",
		"mode":       "validation",
		"project":    "shop",
		"nodes": []map[string]any{
			{
				"unique_id":              "model.shop.orders",
				"project_name":           "shop",
				"node_type":              "dbt-model",
				"schema_name":            "public",
				"table_name":             "orders",
				"image_tag":              "sha-abc",
				"candidate_artifact_uri": "s3://continuo-artifacts/tenants/default/projects/shop/rel-123/compiled/model.shop.orders.sql",
				"candidate_tables":       [][]string{{"public", "stg_orders"}},
			},
			{
				"unique_id":    "model.shop.customers",
				"project_name": "shop",
				"node_type":    "dbt-seed",
				"schema_name":  "public",
				"table_name":   "customers",
				"image_tag":    "sha-def",
			},
		},
		"node_ids_in_order": []string{"model.shop.orders", "model.shop.customers"},
		"image_tags":        map[string]string{"shop": "sha-abc"},
		"candidate_schema":  "_candidate_rel_123",
		"dbt_flags":         []string{"--empty"},
	}
}

// validationMsg builds a validation.requested:v1 entry whose "payload" field
// holds the marshaled JSON body beside its envelope, matching the outbox
// publisher's wire format.
func validationMsg(t *testing.T, payload map[string]any, outboxEntryID string) goredis.XMessage {
	t.Helper()
	body, err := json.Marshal(payload)
	require.NoError(t, err)
	return legRequestMsg(t, "1-0", legTenant, body, outboxEntryID)
}

func TestParseValidationRequested_HappyPath(t *testing.T) {
	outboxEntryID := uuid.New()
	msg := validationMsg(t, validationPayload(), outboxEntryID.String())

	evt, err := ParseValidationRequested(msg)
	require.NoError(t, err)

	assert.Equal(t, outboxEntryID, evt.OutboxEntryID)
	assert.Equal(t, "rel-123", evt.ReleaseID)
	assert.Equal(t, "validation", evt.Mode)
	assert.Equal(t, "_candidate_rel_123", evt.CandidateSchema)
	assert.Equal(t, []string{"--empty"}, evt.DBTFlags)
	assert.Equal(t, map[string]string{"shop": "sha-abc"}, evt.ImageTags)
	assert.Equal(t, []string{"model.shop.orders", "model.shop.customers"}, evt.NodeIDsInOrder)

	require.Len(t, evt.Nodes, 2)
	assert.Equal(t, "model.shop.orders", evt.Nodes[0].NodeID)
	assert.Equal(t, "shop", evt.Nodes[0].ProjectName)
	assert.Equal(t, "public", evt.Nodes[0].SchemaName)
	assert.Equal(t, "orders", evt.Nodes[0].TableName)
	assert.Equal(t, pkg_model.NodeTypeDbtModel, evt.Nodes[0].NodeType)
	assert.Equal(t, "sha-abc", evt.Nodes[0].ImageTag)
	assert.Equal(t, "s3://continuo-artifacts/tenants/default/projects/shop/rel-123/compiled/model.shop.orders.sql", evt.Nodes[0].CandidateArtifactURI,
		"candidate_artifact_uri must round-trip from wire payload to ValidationNode")
	assert.Equal(t, [][2]string{{"public", "stg_orders"}}, evt.Nodes[0].CandidateTables)
	assert.Empty(t, evt.Nodes[1].CandidateTables)
	assert.Equal(t, "model.shop.customers", evt.Nodes[1].NodeID)
	assert.Equal(t, pkg_model.NodeTypeDbtSeed, evt.Nodes[1].NodeType)
	assert.Empty(t, evt.Nodes[1].CandidateArtifactURI,
		"seed node without candidate_artifact_uri must have empty string")
}

func TestParseValidationRequested_OutboxEntryIDAbsentIsNilUUID(t *testing.T) {
	msg := validationMsg(t, validationPayload(), "")
	evt, err := ParseValidationRequested(msg)
	require.NoError(t, err)
	assert.Equal(t, uuid.Nil, evt.OutboxEntryID,
		"absent outbox_entry_id is uuid.Nil so dedup degrades to (msg.ID, stream_name)")
}

func TestParseValidationRequested_OutboxEntryIDInvalidIsError(t *testing.T) {
	msg := validationMsg(t, validationPayload(), "not-a-uuid")
	_, err := ParseValidationRequested(msg)
	require.Error(t, err)
}

func TestParseValidationRequested_MissingPayloadIsError(t *testing.T) {
	_, err := ParseValidationRequested(goredis.XMessage{ID: "1-0", Values: map[string]interface{}{}})
	require.Error(t, err)
}

func TestParseValidationRequested_MalformedPayloadIsError(t *testing.T) {
	_, err := ParseValidationRequested(goredis.XMessage{ID: "1-0", Values: map[string]interface{}{
		"payload": "{not json",
	}})
	require.Error(t, err)
}

func TestParseValidationRequested_MissingReleaseID(t *testing.T) {
	p := validationPayload()
	delete(p, "release_id")
	_, err := ParseValidationRequested(validationMsg(t, p, ""))
	require.Error(t, err)
}

func TestParseValidationRequested_WrongMode(t *testing.T) {
	p := validationPayload()
	p["mode"] = "deploy"
	_, err := ParseValidationRequested(validationMsg(t, p, ""))
	require.Error(t, err)
}

func TestParseValidationRequested_EmptyNodes(t *testing.T) {
	p := validationPayload()
	p["nodes"] = []map[string]any{}
	p["node_ids_in_order"] = []string{}
	_, err := ParseValidationRequested(validationMsg(t, p, ""))
	require.Error(t, err)
}

func TestParseValidationRequested_NodeMissingField(t *testing.T) {
	p := validationPayload()
	nodes := p["nodes"].([]map[string]any)
	delete(nodes[0], "schema_name")
	_, err := ParseValidationRequested(validationMsg(t, p, ""))
	require.Error(t, err)
}

func TestParseValidationRequested_NodeMissingUniqueID(t *testing.T) {
	p := validationPayload()
	nodes := p["nodes"].([]map[string]any)
	delete(nodes[0], "unique_id")
	_, err := ParseValidationRequested(validationMsg(t, p, ""))
	require.Error(t, err)
}

func TestParseValidationRequested_InvalidNodeType(t *testing.T) {
	p := validationPayload()
	nodes := p["nodes"].([]map[string]any)
	nodes[0]["node_type"] = "no_such_type"
	_, err := ParseValidationRequested(validationMsg(t, p, ""))
	require.Error(t, err)
}

// An unknown-external node is a table nothing builds, so release-controller never
// validates one. A message that names one anyway is refused naming the node and
// the reason, whether or not the rest of its fields are present.
func TestParseValidationRequested_RefusesAnUnknownExternalNode(t *testing.T) {
	for name, edit := range map[string]func(map[string]any){
		"a complete node": func(n map[string]any) { n["node_type"] = "unknown-external" },
		"a node with no project name": func(n map[string]any) {
			n["node_type"] = "unknown-external"
			delete(n, "project_name")
		},
	} {
		t.Run(name, func(t *testing.T) {
			p := validationPayload()
			nodes := p["nodes"].([]map[string]any)
			edit(nodes[1])
			_, err := ParseValidationRequested(validationMsg(t, p, ""))
			require.Error(t, err)
			assert.Contains(t, err.Error(), "unknown-external")
			assert.Contains(t, err.Error(), "model.shop.customers")
		})
	}
}

// TestParseValidationRequested_UpstreamNodeIDsRoundTrip verifies that per-node
// upstream_node_ids present in the payload are threaded onto the parsed
// ValidationNode and absent upstream_node_ids produce a nil/empty slice rather
// than an error.
func TestParseValidationRequested_UpstreamNodeIDsRoundTrip(t *testing.T) {
	p := validationPayload()
	// Set upstream_node_ids on the second node; leave the first without the field.
	nodes := p["nodes"].([]map[string]any)
	nodes[1]["upstream_node_ids"] = []string{"model.shop.orders"}

	evt, err := ParseValidationRequested(validationMsg(t, p, ""))
	require.NoError(t, err)

	// First node has no upstream_node_ids in payload → empty slice.
	assert.Empty(t, evt.Nodes[0].UpstreamNodeIDs,
		"node without upstream_node_ids must have empty slice")

	// Second node has upstream_node_ids threaded through.
	assert.Equal(t, []string{"model.shop.orders"}, evt.Nodes[1].UpstreamNodeIDs,
		"upstream_node_ids must round-trip from wire payload to ValidationNode")
}

func TestParseValidationRequested_NodesMismatchOrderList(t *testing.T) {
	p := validationPayload()
	// node_ids_in_order references a node not present in nodes[].unique_id.
	p["node_ids_in_order"] = []string{"model.shop.orders", "model.shop.missing"}
	_, err := ParseValidationRequested(validationMsg(t, p, ""))
	require.Error(t, err)
}

func TestParseValidationRequested_CarriesValidationOpAndProdSchema(t *testing.T) {
	payload := `{
	  "release_id":"rel-1","project":"s","mode":"validation",
	  "node_ids_in_order":["model.core.dim","model.shop.orders"],
	  "nodes":[
	    {"unique_id":"model.core.dim","project_name":"core","node_type":"dbt-model",
	     "schema_name":"analytics","table_name":"dim","image_tag":"t1",
	     "validation_op":"build_from_prod","prod_schema":"analytics"},
	    {"unique_id":"model.shop.orders","project_name":"shop","node_type":"dbt-model",
	     "schema_name":"shop","table_name":"orders","image_tag":"t2",
	     "candidate_artifact_uri":"s3://b/o.sql","validation_op":"build_from_sql","prod_schema":""}
	  ]}`
	msg := legRequestMsg(t, "1-0", legTenant, []byte(payload), "")

	evt, err := ParseValidationRequested(msg)
	require.NoError(t, err)
	byID := map[string]events.ValidationNode{}
	for _, n := range evt.Nodes {
		byID[n.NodeID] = n
	}
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromProd), byID["model.core.dim"].ValidationOp)
	assert.Equal(t, "analytics", byID["model.core.dim"].ProdSchema)
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromSQL), byID["model.shop.orders"].ValidationOp)
	assert.Equal(t, "", byID["model.shop.orders"].ProdSchema)
}

// Each node carries whether the fix changed it (changed_by_fix), beside the
// project it belongs to; a node that does not say is not changed by a fix.
func TestParseValidationRequested_CarriesTheFixMarkOfEachNode(t *testing.T) {
	payload := `{
	  "release_id":"rel-1","project":"shop","fix":true,"mode":"validation",
	  "node_ids_in_order":["model.finance.fx","model.shop.orders"],
	  "nodes":[
	    {"unique_id":"model.finance.fx","project_name":"finance","node_type":"dbt-model",
	     "schema_name":"finance","table_name":"fx","image_tag":"t1",
	     "candidate_artifact_uri":"s3://b/fx.sql","validation_op":"build_from_sql"},
	    {"unique_id":"model.shop.orders","project_name":"shop","node_type":"dbt-model",
	     "schema_name":"shop","table_name":"orders","image_tag":"t2",
	     "candidate_artifact_uri":"s3://b/o.sql","validation_op":"build_from_sql","changed_by_fix":true}
	  ]}`
	evt, err := ParseValidationRequested(legRequestMsg(t, "1-0", legTenant, []byte(payload), ""))
	require.NoError(t, err)
	byID := map[string]events.ValidationNode{}
	for _, n := range evt.Nodes {
		byID[n.NodeID] = n
	}
	assert.False(t, byID["model.finance.fx"].ChangedByFix)
	assert.Equal(t, "finance", byID["model.finance.fx"].ProjectName)
	assert.True(t, byID["model.shop.orders"].ChangedByFix)
}

// Missing op/prod_schema keys must parse cleanly (back-compat / default path).
func TestParseValidationRequested_AbsentOpDefaultsEmpty(t *testing.T) {
	payload := `{"release_id":"r","project":"s","mode":"validation","node_ids_in_order":["model.a"],
	  "nodes":[{"unique_id":"model.a","project_name":"s","node_type":"dbt-model",
	  "schema_name":"sc","table_name":"a","image_tag":"t"}]}`
	evt, err := ParseValidationRequested(legRequestMsg(t, "1-0", legTenant, []byte(payload), ""))
	require.NoError(t, err)
	assert.Equal(t, "", evt.Nodes[0].ValidationOp)
	assert.Equal(t, "", evt.Nodes[0].ProdSchema)
}

// TestParseValidationRequested_LegacyKeyNotDecoded pins that the rename from
// candidate_sql_uri to candidate_artifact_uri carries no compatibility alias:
// a wire payload still using the legacy key must decode to an empty
// CandidateArtifactURI, not silently populate it.
func TestParseValidationRequested_LegacyKeyNotDecoded(t *testing.T) {
	payload := `{"release_id":"r","project":"s","mode":"validation","node_ids_in_order":["model.a"],
	  "nodes":[{"unique_id":"model.a","project_name":"s","node_type":"dbt-model",
	  "schema_name":"sc","table_name":"a","image_tag":"t",
	  "candidate_sql_uri":"s3://b/o.sql"}]}`
	evt, err := ParseValidationRequested(legRequestMsg(t, "1-0", legTenant, []byte(payload), ""))
	require.NoError(t, err)
	assert.Empty(t, evt.Nodes[0].CandidateArtifactURI,
		"the legacy candidate_sql_uri key must not be decoded — no compatibility alias is read")
}

func TestParseValidationRequested_TableNameIsTheRelationName(t *testing.T) {
	p := validationPayload()
	node := p["nodes"].([]map[string]any)[0]
	node["table_name"], node["relation_name"] = "dim.v2", "dim_v2"
	ev, err := ParseValidationRequested(validationMsg(t, p, ""))
	require.NoError(t, err)
	assert.Equal(t, "dim_v2", ev.Nodes[0].TableName)
}

func TestParseValidationRequested_TableNameFallsBackToTableName(t *testing.T) {
	ev, err := ParseValidationRequested(validationMsg(t, validationPayload(), ""))
	require.NoError(t, err)
	assert.Equal(t, "orders", ev.Nodes[0].TableName)
	assert.Equal(t, "customers", ev.Nodes[1].TableName)
}

// A node the team's own dbt builds carries dbt's names of it, the digest of
// the team image and the size it asks for, and the request the fix's proposed
// source files. A request of an earlier release-controller has none of them.
func TestParseValidationRequested_CarriesWhatTheTeamsDbtNeeds(t *testing.T) {
	const digest = "sha256:f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1"
	p := validationPayload()
	p["source_overlay_uri"] = "s3://b/overlay.tar.gz"
	node := p["nodes"].([]map[string]any)[0]
	node["table_name"], node["relation_name"] = "dim.v2", "dim_v2"
	node["manifest_unique_id"], node["original_file_path"] = "model.shop.dim.v2", "models/dim_v2.sql"
	node["image_digest"] = digest
	node["memory_bytes"], node["cpu_millicores"] = int64(2<<30), 500

	ev, err := ParseValidationRequested(validationMsg(t, p, ""))

	require.NoError(t, err)
	assert.Equal(t, "s3://b/overlay.tar.gz", ev.SourceOverlayURI)
	got := ev.Nodes[0]
	assert.Equal(t, "dim_v2", got.TableName)
	assert.Equal(t, "dim.v2", got.DbtName)
	assert.Equal(t, "model.shop.dim.v2", got.ManifestUniqueID)
	assert.Equal(t, "models/dim_v2.sql", got.OriginalFilePath)
	assert.Equal(t, digest, got.ImageDigest)
	assert.Equal(t, pkg_model.JobAmounts{MemoryBytes: 2 << 30, CPUMillicores: 500}, got.Asked)

	ev, err = ParseValidationRequested(validationMsg(t, validationPayload(), ""))
	require.NoError(t, err)
	assert.Empty(t, ev.SourceOverlayURI)
	assert.Empty(t, ev.Nodes[0].ManifestUniqueID)
	assert.Empty(t, ev.Nodes[0].OriginalFilePath)
	assert.Empty(t, ev.Nodes[0].DbtName, "the validation runtime builds the node, not dbt")
	assert.Empty(t, ev.Nodes[0].ImageDigest)
	assert.Zero(t, ev.Nodes[0].Asked)
}

func TestParseValidationRequested_RefusesADigestOrASizeNoJobCanHave(t *testing.T) {
	for key, value := range map[string]any{"image_digest": "sha256:short", "memory_bytes": -1, "cpu_millicores": -1} {
		p := validationPayload()
		p["nodes"].([]map[string]any)[0][key] = value
		_, err := ParseValidationRequested(validationMsg(t, p, ""))
		require.Error(t, err, key)
		assert.Contains(t, err.Error(), "model.shop.orders", key)
	}
}
