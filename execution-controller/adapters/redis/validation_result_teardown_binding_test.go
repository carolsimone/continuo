package redis_test

import (
	"context"
	"errors"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"log/slog"
	"testing"

	redis "github.com/carolsimone/continuo/execution-controller/adapters/redis"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestValidationResultTeardownBinding_CompleteDropsCandidateSchema(t *testing.T) {
	var dropped string
	cleaner := redis.SchemaDrop(func(ctx context.Context, _ model.ReleaseCheckKey, schema string) error { dropped = schema; return nil })
	h := redis.NewValidationResultTeardownBinding(cleaner, slog.Default())
	msg := goredis.XMessage{Values: map[string]any{
		"payload": `{"kind":"complete","release_id":"rel","aggregate_status":"ok","candidate_schema":"_candidate_rel"}`,
	}}
	require.NoError(t, h(context.Background(), msg))
	require.Equal(t, "_candidate_rel", dropped)
}

// A drop that cannot be written is returned, so the message is delivered
// again.
func TestValidationResultTeardownBinding_ReturnsADropThatCannotBeWritten(t *testing.T) {
	cleaner := redis.SchemaDrop(func(ctx context.Context, _ model.ReleaseCheckKey, schema string) error { return errors.New("boom") })
	h := redis.NewValidationResultTeardownBinding(cleaner, slog.Default())
	msg := goredis.XMessage{Values: map[string]any{
		"payload": `{"kind":"complete","release_id":"rel","candidate_schema":"_candidate_rel"}`,
	}}
	require.Error(t, h(context.Background(), msg))
}

func TestValidationResultTeardownBinding_CompleteNoSchemaIsNoop(t *testing.T) {
	called := false
	cleaner := redis.SchemaDrop(func(ctx context.Context, _ model.ReleaseCheckKey, schema string) error { called = true; return nil })
	h := redis.NewValidationResultTeardownBinding(cleaner, slog.Default())
	msg := goredis.XMessage{Values: map[string]any{"payload": `{"kind":"complete","release_id":"rel"}`}}
	require.NoError(t, h(context.Background(), msg))
	require.False(t, called) // no candidate_schema => nothing to drop
}

// A "kind":"node" per-node row must be acked without ever touching the
// candidate schema — dropping it mid-validation would break the still
// in-flight sibling nodes on the same release.
func TestValidationResultTeardownBinding_NodeKindIsAckedWithoutDrop(t *testing.T) {
	called := false
	cleaner := redis.SchemaDrop(func(ctx context.Context, _ model.ReleaseCheckKey, schema string) error { called = true; return nil })
	h := redis.NewValidationResultTeardownBinding(cleaner, slog.Default())
	msg := goredis.XMessage{Values: map[string]any{
		"payload": `{"kind":"node","release_id":"rel","stage":"validation","node_id":"n1","status":"ok","candidate_schema":"_candidate_rel"}`,
	}}
	require.NoError(t, h(context.Background(), msg))
	require.False(t, called, "per-node rows must never trigger candidate-schema teardown")
}

// An unrecognized/missing kind is acked without any teardown action, matching
// the teardown contract: only a "complete" row triggers a drop.
func TestValidationResultTeardownBinding_UnknownKindIsAckedWithoutDrop(t *testing.T) {
	called := false
	cleaner := redis.SchemaDrop(func(ctx context.Context, _ model.ReleaseCheckKey, schema string) error { called = true; return nil })
	h := redis.NewValidationResultTeardownBinding(cleaner, slog.Default())
	msg := goredis.XMessage{Values: map[string]any{
		"payload": `{"release_id":"rel","candidate_schema":"_candidate_rel"}`,
	}}
	require.NoError(t, h(context.Background(), msg))
	require.False(t, called)
}
