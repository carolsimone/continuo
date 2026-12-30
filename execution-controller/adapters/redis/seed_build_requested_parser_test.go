// execution-controller/adapters/redis/seed_build_requested_parser_test.go
package redis

import (
	"encoding/json"
	"testing"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// seedBuildPayload mirrors the flat JSON body release-controller emits in the
// "payload" field of a seed.build.requested:v1 message. Seeds have no
// upstream_node_ids or candidate_artifact_uri.
func seedBuildPayload() map[string]any {
	return map[string]any{
		"release_id": "rel-456",
		"mode":       "seed_build",
		"project":    "shop",
		"seeds": []map[string]any{
			{
				"unique_id":    "seed.shop.country_codes",
				"project_name": "shop",
				"node_type":    "dbt-seed",
				"schema_name":  "public",
				"table_name":   "country_codes",
				"image_tag":    "sha-seed1",
			},
			{
				"unique_id":    "seed.shop.currencies",
				"project_name": "shop",
				"node_type":    "dbt-seed",
				"schema_name":  "public",
				"table_name":   "currencies",
				"image_tag":    "sha-seed2",
			},
		},
		"seed_ids_in_order": []string{"seed.shop.country_codes", "seed.shop.currencies"},
		"image_tags":        map[string]string{"shop": "sha-seed1"},
		"candidate_schema":  "_candidate_rel_456",
	}
}

// seedBuildMsg builds a seed.build.requested:v1 entry whose "payload" field
// holds the marshaled JSON body beside its envelope, matching the outbox
// publisher's wire format.
func seedBuildMsg(t *testing.T, payload map[string]any, outboxEntryID string) goredis.XMessage {
	t.Helper()
	body, err := json.Marshal(payload)
	require.NoError(t, err)
	return legRequestMsg(t, "2-0", legTenant, body, outboxEntryID)
}

func TestParseSeedBuildRequested_HappyPath(t *testing.T) {
	outboxEntryID := uuid.New()
	msg := seedBuildMsg(t, seedBuildPayload(), outboxEntryID.String())

	evt, err := ParseSeedBuildRequested(msg)
	require.NoError(t, err)

	assert.Equal(t, outboxEntryID, evt.OutboxEntryID)
	assert.Equal(t, "rel-456", evt.ReleaseID)
	assert.Equal(t, "seed_build", evt.Mode)
	assert.Equal(t, "_candidate_rel_456", evt.CandidateSchema)
	assert.Equal(t, map[string]string{"shop": "sha-seed1"}, evt.ImageTags)
	assert.Equal(t, []string{"seed.shop.country_codes", "seed.shop.currencies"}, evt.SeedIDsInOrder)

	require.Len(t, evt.Seeds, 2)
	assert.Equal(t, "seed.shop.country_codes", evt.Seeds[0].NodeID)
	assert.Equal(t, "shop", evt.Seeds[0].ProjectName)
	assert.Equal(t, "public", evt.Seeds[0].SchemaName)
	assert.Equal(t, "country_codes", evt.Seeds[0].TableName)
	assert.Equal(t, pkg_model.NodeTypeDbtSeed, evt.Seeds[0].NodeType)
	assert.Equal(t, "sha-seed1", evt.Seeds[0].ImageTag)

	assert.Equal(t, "seed.shop.currencies", evt.Seeds[1].NodeID)
	assert.Equal(t, pkg_model.NodeTypeDbtSeed, evt.Seeds[1].NodeType)
}

// Each seed carries its image's digest when its release named one.
func TestParseSeedBuildRequested_ReadsEachSeedsImageDigest(t *testing.T) {
	p := seedBuildPayload()
	p["seeds"].([]map[string]any)[0]["image_digest"] = "sha256:6553655365536553655365536553655365536553655365536553655365536553"
	evt, err := ParseSeedBuildRequested(seedBuildMsg(t, p, ""))
	require.NoError(t, err)
	assert.Equal(t, "sha256:6553655365536553655365536553655365536553655365536553655365536553", evt.Seeds[0].ImageDigest)
	assert.Empty(t, evt.Seeds[1].ImageDigest)
}

// A seed whose digest is not one can never run: the request is refused.
func TestParseSeedBuildRequested_AMalformedImageDigestIsError(t *testing.T) {
	p := seedBuildPayload()
	p["seeds"].([]map[string]any)[1]["image_digest"] = "sha256:abc"
	_, err := ParseSeedBuildRequested(seedBuildMsg(t, p, ""))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "sha256:abc")
}

func TestParseSeedBuildRequested_OutboxEntryIDAbsentIsNilUUID(t *testing.T) {
	msg := seedBuildMsg(t, seedBuildPayload(), "")
	evt, err := ParseSeedBuildRequested(msg)
	require.NoError(t, err)
	assert.Equal(t, uuid.Nil, evt.OutboxEntryID,
		"absent outbox_entry_id is uuid.Nil so dedup degrades to (msg.ID, stream_name)")
}

func TestParseSeedBuildRequested_OutboxEntryIDInvalidIsError(t *testing.T) {
	msg := seedBuildMsg(t, seedBuildPayload(), "not-a-uuid")
	_, err := ParseSeedBuildRequested(msg)
	require.Error(t, err)
}

func TestParseSeedBuildRequested_MissingPayloadIsError(t *testing.T) {
	_, err := ParseSeedBuildRequested(goredis.XMessage{ID: "2-0", Values: map[string]interface{}{}})
	require.Error(t, err)
}

func TestParseSeedBuildRequested_MalformedPayloadIsError(t *testing.T) {
	_, err := ParseSeedBuildRequested(goredis.XMessage{ID: "2-0", Values: map[string]interface{}{
		"payload": "{not json",
	}})
	require.Error(t, err)
}

func TestParseSeedBuildRequested_MissingReleaseID(t *testing.T) {
	p := seedBuildPayload()
	delete(p, "release_id")
	_, err := ParseSeedBuildRequested(seedBuildMsg(t, p, ""))
	require.Error(t, err)
}

func TestParseSeedBuildRequested_WrongMode(t *testing.T) {
	p := seedBuildPayload()
	p["mode"] = "validation"
	_, err := ParseSeedBuildRequested(seedBuildMsg(t, p, ""))
	require.Error(t, err)
}

func TestParseSeedBuildRequested_EmptySeeds(t *testing.T) {
	p := seedBuildPayload()
	p["seeds"] = []map[string]any{}
	p["seed_ids_in_order"] = []string{}
	_, err := ParseSeedBuildRequested(seedBuildMsg(t, p, ""))
	require.Error(t, err)
}

func TestParseSeedBuildRequested_SeedMissingUniqueID(t *testing.T) {
	p := seedBuildPayload()
	seeds := p["seeds"].([]map[string]any)
	delete(seeds[0], "unique_id")
	_, err := ParseSeedBuildRequested(seedBuildMsg(t, p, ""))
	require.Error(t, err)
}

func TestParseSeedBuildRequested_SeedMissingField(t *testing.T) {
	p := seedBuildPayload()
	seeds := p["seeds"].([]map[string]any)
	delete(seeds[0], "schema_name")
	_, err := ParseSeedBuildRequested(seedBuildMsg(t, p, ""))
	require.Error(t, err)
}

func TestParseSeedBuildRequested_NonDbtSeedNodeTypeIsError(t *testing.T) {
	p := seedBuildPayload()
	seeds := p["seeds"].([]map[string]any)
	seeds[0]["node_type"] = "dbt-model"
	_, err := ParseSeedBuildRequested(seedBuildMsg(t, p, ""))
	require.Error(t, err, "non-dbt-seed node_type must be rejected in seed build event")
}

// An unknown-external node is a table nothing builds, so release-controller never sends
// one in a seed build. A message that names one anyway is refused as an unknown-external
// node, not as a node that is merely not a seed, whether or not the rest of its
// fields are present.
func TestParseSeedBuildRequested_RefusesAnUnknownExternalNode(t *testing.T) {
	for name, edit := range map[string]func(map[string]any){
		"a complete seed": func(s map[string]any) { s["node_type"] = "unknown-external" },
		"a seed with no project name": func(s map[string]any) {
			s["node_type"] = "unknown-external"
			delete(s, "project_name")
		},
	} {
		t.Run(name, func(t *testing.T) {
			p := seedBuildPayload()
			seeds := p["seeds"].([]map[string]any)
			edit(seeds[1])
			_, err := ParseSeedBuildRequested(seedBuildMsg(t, p, ""))
			require.Error(t, err)
			assert.Contains(t, err.Error(), "is an unknown-external node")
			assert.Contains(t, err.Error(), "seed.shop.currencies")
		})
	}
}

func TestParseSeedBuildRequested_InvalidNodeTypeIsError(t *testing.T) {
	p := seedBuildPayload()
	seeds := p["seeds"].([]map[string]any)
	seeds[0]["node_type"] = "no_such_type"
	_, err := ParseSeedBuildRequested(seedBuildMsg(t, p, ""))
	require.Error(t, err)
}

func TestParseSeedBuildRequested_SeedsMismatchOrderList(t *testing.T) {
	p := seedBuildPayload()
	p["seed_ids_in_order"] = []string{"seed.shop.country_codes", "seed.shop.missing"}
	_, err := ParseSeedBuildRequested(seedBuildMsg(t, p, ""))
	require.Error(t, err)
}

// Verify seeds have no upstream_node_ids or candidate_artifact_uri fields — they
// are simply absent from the SeedBuildNode struct (no validation needed, just
// confirming the parsed struct has no stray fields).
func TestParseSeedBuildRequested_SeedHasNoUpstreamsOrSQLURI(t *testing.T) {
	msg := seedBuildMsg(t, seedBuildPayload(), "")
	evt, err := ParseSeedBuildRequested(msg)
	require.NoError(t, err)
	require.Len(t, evt.Seeds, 2)
	// SeedBuildNode has no UpstreamNodeIDs / CandidateArtifactURI fields by design.
	// Just confirm the parse succeeds and node identity is correct.
	assert.Equal(t, "seed.shop.country_codes", evt.Seeds[0].NodeID)
}

// TestParseSeedBuildRequested_CarriesSourceOverlayURI verifies the parser
// decodes a fix's source overlay, so a proposed seed fix
// reaches the seed-build Job that verifies it.
func TestParseSeedBuildRequested_CarriesSourceOverlayURI(t *testing.T) {
	p := seedBuildPayload()
	p["source_overlay_uri"] = "s3://continuo/shop/verify-rel-456-shop-a1/source-overlay.tar.gz"

	evt, err := ParseSeedBuildRequested(seedBuildMsg(t, p, ""))
	require.NoError(t, err)
	assert.Equal(t, "s3://continuo/shop/verify-rel-456-shop-a1/source-overlay.tar.gz", evt.SourceOverlayURI)
}

// TestParseSeedBuildRequested_AbsentSourceOverlayURIIsEmpty verifies a payload
// without the key — every production release — parses to an empty overlay
// rather than failing, keeping the pre-overlay wire format valid.
func TestParseSeedBuildRequested_AbsentSourceOverlayURIIsEmpty(t *testing.T) {
	evt, err := ParseSeedBuildRequested(seedBuildMsg(t, seedBuildPayload(), ""))
	require.NoError(t, err)
	assert.Empty(t, evt.SourceOverlayURI)
}

func TestParseSeedBuildRequested_ReadsEachSeedsDependentsCheck(t *testing.T) {
	p := seedBuildPayload()
	seeds := p["seeds"].([]map[string]any)
	seeds[0]["dependents_check"] = map[string]any{
		"mode": "report", "engine_family": "late_binding", "relation": "public.country_codes",
		"allowed": []string{"public.country_names"}, "acknowledged": []string{},
	}

	evt, err := ParseSeedBuildRequested(seedBuildMsg(t, p, ""))

	require.NoError(t, err)
	require.NotNil(t, evt.Seeds[0].DependentsCheck)
	assert.Equal(t, seedreload.DependentsCheck{
		Mode: seedreload.ReportMode, Family: warehouse.LateBinding, Relation: "public.country_codes",
		Allowed: []string{"public.country_names"}, Acknowledged: []string{},
	}, *evt.Seeds[0].DependentsCheck)
	assert.Nil(t, evt.Seeds[1].DependentsCheck, "a seed without the key asks for no dependents check")
}

// A seed of a fix's release check that the fix changed says so; any other
// seed does not.
func TestParseSeedBuildRequested_ReadsWhichSeedsTheFixChanged(t *testing.T) {
	p := seedBuildPayload()
	p["seeds"].([]map[string]any)[0]["changed_by_fix"] = true
	evt, err := ParseSeedBuildRequested(seedBuildMsg(t, p, ""))
	require.NoError(t, err)
	assert.True(t, evt.Seeds[0].ChangedByFix)
	assert.False(t, evt.Seeds[1].ChangedByFix)
}

// Each seed carries the memory and the CPU its own contract asks for.
func TestParseSeedBuildRequested_ReadsTheSizeEachSeedAsksFor(t *testing.T) {
	p := seedBuildPayload()
	seed := p["seeds"].([]map[string]any)[0]
	seed["memory_bytes"], seed["cpu_millicores"] = 2147483648, 1500
	evt, err := ParseSeedBuildRequested(seedBuildMsg(t, p, ""))
	require.NoError(t, err)
	assert.Equal(t, pkg_model.JobAmounts{MemoryBytes: 2147483648, CPUMillicores: 1500}, evt.Seeds[0].Asked)
	assert.Zero(t, evt.Seeds[1].Asked)
}

// A size below zero is one no node can ask for: the request is refused.
func TestParseSeedBuildRequested_ASizeBelowZeroIsAnError(t *testing.T) {
	for _, field := range []string{"memory_bytes", "cpu_millicores"} {
		p := seedBuildPayload()
		p["seeds"].([]map[string]any)[1][field] = -1
		_, err := ParseSeedBuildRequested(seedBuildMsg(t, p, ""))
		assert.ErrorContains(t, err, "seed[1] (seed.shop.currencies) asks for a size below zero", field)
	}
}
