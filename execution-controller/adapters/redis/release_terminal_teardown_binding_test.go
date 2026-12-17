package redis_test

import (
	"context"
	"errors"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"log/slog"
	"strings"
	"testing"
	"time"

	redis "github.com/carolsimone/continuo/execution-controller/adapters/redis"
	"github.com/carolsimone/continuo/pkg/events"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// --- release.rejected:v1 teardown ---

func TestReleaseRejectedTeardownBinding_DropsCandidateSchema(t *testing.T) {
	var dropped string
	var check model.ReleaseCheckKey
	cleaner := redis.SchemaDrop(func(ctx context.Context, c model.ReleaseCheckKey, schema string) error {
		check, dropped = c, schema
		return nil
	})
	h := redis.NewReleaseRejectedTeardownBinding(cleaner, slog.Default())
	msg := goredis.XMessage{Values: map[string]any{
		"payload": `{"release_id":"rel","reason":"seed_build_failed","candidate_schema":"_candidate_rel"}`,
	}}
	require.NoError(t, h(context.Background(), msg))
	require.Equal(t, "_candidate_rel", dropped)
	require.Equal(t, model.ReleaseCheckKey{TenantID: "default", ReleaseID: "rel"}, check,
		"a message whose envelope names no tenant is the tenant default's")

	msg.Values["tenant_id"] = "globex"
	require.NoError(t, h(context.Background(), msg))
	require.Equal(t, model.ReleaseCheckKey{TenantID: "globex", ReleaseID: "rel"}, check,
		"the drop names the release check of the tenant the envelope names")
}

// A drop that cannot be written is returned, so the message is delivered
// again.
func TestReleaseRejectedTeardownBinding_ReturnsADropThatCannotBeWritten(t *testing.T) {
	cleaner := redis.SchemaDrop(func(ctx context.Context, _ model.ReleaseCheckKey, schema string) error { return errors.New("boom") })
	h := redis.NewReleaseRejectedTeardownBinding(cleaner, slog.Default())
	msg := goredis.XMessage{Values: map[string]any{
		"payload": `{"release_id":"rel","candidate_schema":"_candidate_rel"}`,
	}}
	require.Error(t, h(context.Background(), msg))
}

func TestReleaseRejectedTeardownBinding_NoSchemaIsNoop(t *testing.T) {
	called := false
	cleaner := redis.SchemaDrop(func(ctx context.Context, _ model.ReleaseCheckKey, schema string) error { called = true; return nil })
	h := redis.NewReleaseRejectedTeardownBinding(cleaner, slog.Default())
	msg := goredis.XMessage{Values: map[string]any{"payload": `{"release_id":"rel","reason":"seed_build_failed"}`}}
	require.NoError(t, h(context.Background(), msg))
	require.False(t, called) // no candidate_schema => nothing to drop
}

func TestReleaseRejectedTeardownBinding_MissingPayloadIsNoop(t *testing.T) {
	called := false
	cleaner := redis.SchemaDrop(func(ctx context.Context, _ model.ReleaseCheckKey, schema string) error { called = true; return nil })
	h := redis.NewReleaseRejectedTeardownBinding(cleaner, slog.Default())
	msg := goredis.XMessage{Values: map[string]any{}}
	require.NoError(t, h(context.Background(), msg))
	require.False(t, called)
}

// --- release.promoted:v1 teardown ---

// releasePromotedFields renders one release.promoted:v1 entry naming
// candidateSchema ("" for an announced topology, which has none).
func releasePromotedFields(t *testing.T, candidateSchema string) map[string]any {
	t.Helper()
	at := time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)
	fields, err := events.ReleasePromotedFields(events.DefaultTenantID, "release-controller", at, events.ReleasePromoted{
		ReleaseID:       "rel",
		PromotedAt:      at,
		PromotionSeq:    3,
		TopologyURI:     "s3://continuo/tenants/default/topologies/rel/topology.json.gz",
		TopologySHA256:  strings.Repeat("a", 64),
		ChangedNodeIDs:  []string{},
		CandidateSchema: candidateSchema,
	})
	require.NoError(t, err)
	return fields
}

func TestReleasePromotedTeardownBinding_DropsCandidateSchema(t *testing.T) {
	var dropped string
	cleaner := redis.SchemaDrop(func(ctx context.Context, _ model.ReleaseCheckKey, schema string) error { dropped = schema; return nil })
	h := redis.NewReleasePromotedTeardownBinding(cleaner, slog.Default())
	require.NoError(t, h(context.Background(), goredis.XMessage{ID: "1-0", Values: releasePromotedFields(t, "_candidate_rel")}))
	require.Equal(t, "_candidate_rel", dropped)
}

// A drop that cannot be written is returned, so the message is delivered
// again.
func TestReleasePromotedTeardownBinding_ReturnsADropThatCannotBeWritten(t *testing.T) {
	cleaner := redis.SchemaDrop(func(ctx context.Context, _ model.ReleaseCheckKey, schema string) error { return errors.New("boom") })
	h := redis.NewReleasePromotedTeardownBinding(cleaner, slog.Default())
	require.Error(t, h(context.Background(), goredis.XMessage{ID: "1-0", Values: releasePromotedFields(t, "_candidate_rel")}))
}

func TestReleasePromotedTeardownBinding_NoSchemaIsNoop(t *testing.T) {
	// An announced topology (announce-topology) carries no candidate schema.
	called := false
	cleaner := redis.SchemaDrop(func(ctx context.Context, _ model.ReleaseCheckKey, schema string) error { called = true; return nil })
	h := redis.NewReleasePromotedTeardownBinding(cleaner, slog.Default())
	require.NoError(t, h(context.Background(), goredis.XMessage{ID: "1-0", Values: releasePromotedFields(t, "")}))
	require.False(t, called)
}

func TestReleasePromotedTeardownBinding_UnreadableEntryIsAcknowledged(t *testing.T) {
	cases := map[string]map[string]any{
		"no fields": {},
		// A v1-shaped entry has a payload but no envelope: the binding reads the
		// v2 envelope only, so it drops nothing even though the payload names a schema.
		"v1 payload without envelope": {"payload": `{"release_id":"rel","topology":[],"candidate_schema":"_candidate_rel"}`},
	}
	for name, values := range cases {
		t.Run(name, func(t *testing.T) {
			called := false
			cleaner := redis.SchemaDrop(func(ctx context.Context, _ model.ReleaseCheckKey, schema string) error { called = true; return nil })
			h := redis.NewReleasePromotedTeardownBinding(cleaner, slog.Default())
			require.NoError(t, h(context.Background(), goredis.XMessage{ID: "1-0", Values: values}))
			require.False(t, called)
		})
	}
}
