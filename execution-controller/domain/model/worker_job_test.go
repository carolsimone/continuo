package model_test

import (
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func schemaCreate(t *testing.T, try int) *model.Deployment {
	t.Helper()
	d, err := model.NewWorkerJob(model.ModeSchemaCreate, command.WorkerJob{TenantID: "acme", ReleaseID: "rel-1",
		CandidateSchema: "_candidate_rel_1", Gates: string(model.ModeValidation), Try: try}, time.Now())
	require.NoError(t, err)
	return d
}

// Every try's Job has a name of its own, so the worker never adopts an
// earlier try's Job for a later one.
func TestNewWorkerJob_EachTryNamesAJobOfItsOwn(t *testing.T) {
	a, b := schemaCreate(t, 1), schemaCreate(t, 1)
	assert.NotEqual(t, a.JobName(), b.JobName())
	assert.True(t, strings.HasPrefix(a.JobName(), "ensure-schema-candidate-rel-1-"), a.JobName())
	long, err := model.NewWorkerJob(model.ModeSchemaDrop, command.WorkerJob{TenantID: "acme", ReleaseID: "rel",
		CandidateSchema: "_candidate_" + strings.Repeat("a1b2c3d4e5", 8), Try: 1}, time.Now())
	require.NoError(t, err)
	assert.LessOrEqual(t, len(long.JobName()), 52, "the pod name Kubernetes derives stays within a label's 63 characters")
	assert.True(t, strings.HasPrefix(long.JobName(), "drop-schema-candidate-"), long.JobName())
	dependents, err := model.NewWorkerJob(model.ModeDependentsDrop, command.WorkerJob{TenantID: "acme", DropFor: "x",
		Schema: "analytics", Table: "fx_rates", Try: 1}, time.Now())
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(dependents.JobName(), "drop-dependents-analytics-fx-rates-"), dependents.JobName())
}

// A failed create is tried again after a short wait, up to three tries; a
// failed drop again later, up to six tries, each wait twice the last.
func TestNextTry_WaitsLongerEachTimeUntilTheTriesAreSpent(t *testing.T) {
	now := time.Now()
	next, ok := schemaCreate(t, 1).NextTry(now)
	require.True(t, ok)
	assert.Equal(t, 2, next.WorkerJob().Try)
	assert.Equal(t, model.StatusPending, next.Status())
	assert.Equal(t, now.Add(5*time.Second), next.NextAttemptAt())
	assert.Equal(t, "_candidate_rel_1", next.WorkerJob().CandidateSchema)
	next, ok = schemaCreate(t, 2).NextTry(now)
	require.True(t, ok)
	assert.Equal(t, now.Add(10*time.Second), next.NextAttemptAt())
	_, ok = schemaCreate(t, 3).NextTry(now)
	assert.False(t, ok, "three tries of a create are spent")

	drop := func(try int) *model.Deployment {
		d, err := model.NewWorkerJob(model.ModeSchemaDrop, command.WorkerJob{TenantID: "acme", ReleaseID: "rel-1",
			CandidateSchema: "_candidate_rel_1", Try: try}, now)
		require.NoError(t, err)
		return d
	}
	next, ok = drop(1).NextTry(now)
	require.True(t, ok)
	assert.Equal(t, now.Add(time.Minute), next.NextAttemptAt())
	next, ok = drop(5).NextTry(now)
	require.True(t, ok)
	assert.Equal(t, now.Add(16*time.Minute), next.NextAttemptAt())
	_, ok = drop(6).NextTry(now)
	assert.False(t, ok, "six tries of a drop are spent")

	dependents, err := model.NewWorkerJob(model.ModeDependentsDrop, command.WorkerJob{TenantID: "acme", DropFor: "x", Schema: "a", Table: "b", Try: 1}, now)
	require.NoError(t, err)
	_, ok = dependents.NextTry(now)
	assert.False(t, ok, "a dependents drop is tried once: its seed load waits for it no longer than 40 seconds")
}

func validationRow(t *testing.T, upstreams ...string) *model.Deployment {
	t.Helper()
	return model.NewValidationDeployment(command.ValidationDeployTask{TenantID: "acme", ReleaseID: "rel-1",
		NodeID: "model.shop.orders", UpstreamNodeIDs: upstreams}, nil, time.Now(), len(upstreams) > 0)
}

// A leg's row held for its candidate schema queues, once the schema exists,
// as it would have queued without the gate: a root due now, a node with
// upstreams blocked behind them.
func TestOpenGate_QueuesTheRowAsItWouldHaveQueuedWithoutTheGate(t *testing.T) {
	now := time.Now().Add(time.Minute)
	root := validationRow(t)
	require.NoError(t, root.HoldForSchema())
	assert.Equal(t, model.StatusGated, root.Status())
	require.NoError(t, root.OpenGate(now))
	assert.Equal(t, model.StatusPending, root.Status())
	assert.Equal(t, now, root.NextAttemptAt())

	child := validationRow(t, "model.shop.customers")
	require.NoError(t, child.HoldForSchema())
	require.NoError(t, child.OpenGate(now))
	assert.Equal(t, model.StatusBlocked, child.Status())

	seed := model.NewSeedBuildDeployment(command.ValidationDeployTask{TenantID: "acme", ReleaseID: "rel-1", NodeID: "seed.shop.fx"}, nil, time.Now())
	require.NoError(t, seed.HoldForSchema())
	require.NoError(t, seed.OpenGate(now))
	assert.Equal(t, model.StatusPending, seed.Status())
}

// A row whose candidate schema could not be created never ran: it ends
// skipped with the schema Job's message.
func TestSkipForSchema_EndsTheRowSkippedWithTheMessage(t *testing.T) {
	d := validationRow(t)
	require.NoError(t, d.HoldForSchema())
	require.NoError(t, d.SkipForSchema("permission denied for database warehouse", time.Now()))
	assert.Equal(t, model.StatusSkipped, d.Status())
	assert.Equal(t, "skipped", d.Outcome())
	require.NotNil(t, d.ErrorMessage())
	assert.Equal(t, "permission denied for database warehouse", *d.ErrorMessage())

	open := validationRow(t)
	assert.Error(t, open.SkipForSchema("x", time.Now()), "only a row held for its schema is skipped for it")
	compile := model.NewCompileDeployment(command.ValidationDeployTask{TenantID: "acme", ReleaseID: "rel-1", NodeID: "shop"}, nil, time.Now())
	assert.Error(t, compile.HoldForSchema(), "the compile leg creates no schema of its own")
}
