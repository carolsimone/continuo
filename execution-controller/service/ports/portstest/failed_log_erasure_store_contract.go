package portstest

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// SeededFailedLogErasureStore is a ports.FailedLogErasureStore with a way to set what it
// holds: Put stores d as it is, and Connect gives worker workerID of tenantID
// a lease, valid when live and run out otherwise.
type SeededFailedLogErasureStore interface {
	ports.FailedLogErasureStore
	Put(t *testing.T, d *model.Deployment)
	Connect(t *testing.T, tenantID, workerID string, live bool)
}

// FailedLogErasureFixtureTime is when the deployments the failed-log erasure fixtures build were
// created and ended.
var FailedLogErasureFixtureTime = time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC)

// FailedAttempt builds the production deployment of attempt number attempt
// of task taskID under tenantID, in status, holding failure text when it has
// ended: a failure message, an error message, the addresses of its
// failed-log copy and result block, and a last report that repeats them.
func FailedAttempt(tenantID string, taskID uuid.UUID, attempt int, status model.Status) *model.Deployment {
	at := FailedLogErasureFixtureTime
	cmd := command.DeployTask{TenantID: tenantID, TaskID: taskID.String(), RunID: uuid.NewString(),
		ProjectName: "shop", SchemaName: "public", TableName: "orders", JobName: "dbt-orders", NodeType: "dbt-model", Attempt: attempt}
	if !status.Ended() {
		return model.ReconstituteProduction(model.AttemptID(cmd.TaskID, attempt), nil, cmd, status, 0, 3, at, at, nil, nil, "", nil, model.AttemptFacts{})
	}
	id := model.AttemptID(cmd.TaskID, attempt)
	exit := int32(1)
	msg := "duplicate key (email)=(jane@example.com)"
	facts := model.AttemptFacts{StartedAt: &at, FinishedAt: &at, ExitCode: &exit, Message: "container dbt-job exited 1",
		LogKey: "logs/task-executions/shop/public/orders/" + id.String() + ".log", RunResultsKey: "run-results/task-executions/shop/public/orders/" + id.String() + ".json",
		LogMessage: msg, CustomerLog: "s3://" + tenantID + "-logs/dbt-orders/dbt-job.log", Reason: pkgmodel.FailureReasonExitCode}
	d := model.ReconstituteProduction(id, nil, cmd, status, 0, 3, at, at, &at, &msg, "failed", &at, facts)
	d.RecordReport(d.ReportOf(pkgmodel.AttemptStatusFailed, msg))
	return d
}

// FailedLeg builds a release check leg's node of mode under tenantID, for
// releaseID and nodeID, in status, holding failure text when it has ended.
func FailedLeg(tenantID string, mode model.Mode, releaseID, nodeID string, status model.Status) *model.Deployment {
	at := FailedLogErasureFixtureTime
	id := uuid.New()
	cmd := command.ValidationDeployTask{TenantID: tenantID, ReleaseID: releaseID, NodeID: nodeID, JobName: "leg-" + id.String()[:8],
		ProjectName: "shop", SchemaName: "public", TableName: "fct_orders", NodeType: "dbt-model", ImageTag: "shop:1"}
	reconstitute := map[model.Mode]func(uuid.UUID, *uuid.UUID, command.ValidationDeployTask, model.Status, int, int, time.Time, time.Time,
		*time.Time, *string, string, string, string, string, *time.Time, model.AttemptFacts) *model.Deployment{
		model.ModeValidation: model.ReconstituteValidation, model.ModeSeedBuild: model.ReconstituteSeedBuild,
		model.ModeCompile: model.ReconstituteCompile, model.ModeTableCheck: model.ReconstituteTableCheck,
	}[mode]
	if !status.Ended() {
		return reconstitute(id, nil, cmd, status, 0, 3, at, at, nil, nil, "", "", "", "", nil, model.AttemptFacts{})
	}
	logKey := "logs/task-executions/shop/public/fct_orders/" + id.String() + ".log"
	results := "run-results/task-executions/shop/public/fct_orders/" + id.String() + ".json"
	return reconstitute(id, nil, cmd, status, 0, 3, at, at, &at, nil, "failed", logKey, results, "", &at,
		model.AttemptFacts{LogKey: logKey, RunResultsKey: results, LogMessage: "column jane@example.com does not exist"})
}

func ids(ds []*model.Deployment) []uuid.UUID {
	out := make([]uuid.UUID, len(ds))
	for i, d := range ds {
		out[i] = d.ID()
	}
	return out
}

func sortedIDs(ds ...*model.Deployment) []uuid.UUID {
	out := ids(ds)
	slices.SortFunc(out, func(a, b uuid.UUID) int { return strings.Compare(a.String(), b.String()) })
	return out
}

// RunFailedLogErasureStoreContract holds the store newStore builds to the behaviour
// every ports.FailedLogErasureStore shares. Each test gets a store of its own, holding
// nothing, from newStore.
func RunFailedLogErasureStoreContract(t *testing.T, newStore func(t *testing.T) SeededFailedLogErasureStore) {
	t.Helper()
	ctx := context.Background()

	t.Run("a tenant's deployments are read page by page in id order, and no other tenant's", func(t *testing.T) {
		s := newStore(t)
		var mine []*model.Deployment
		for i := range 3 {
			d := FailedAttempt("acme", uuid.New(), i, model.StatusDone)
			s.Put(t, d)
			mine = append(mine, d)
		}
		leg := FailedLeg("acme", model.ModeValidation, "rel-7", "model.shop.fct_orders", model.StatusDone)
		s.Put(t, leg)
		mine = append(mine, leg)
		s.Put(t, FailedAttempt("globex", uuid.New(), 0, model.StatusDone))

		first, err := s.PageOfTenant(ctx, "acme", uuid.Nil, 3)
		require.NoError(t, err)
		require.Len(t, first, 3)
		rest, err := s.PageOfTenant(ctx, "acme", first[2].ID(), 3)
		require.NoError(t, err)
		assert.Equal(t, sortedIDs(mine...), append(ids(first), ids(rest)...))
		last, err := s.PageOfTenant(ctx, "acme", rest[len(rest)-1].ID(), 3)
		require.NoError(t, err)
		assert.Empty(t, last)
		for _, d := range append(first, rest...) {
			assert.Equal(t, "acme", d.TenantID())
		}
	})

	t.Run("the deployments of a tenant that have not ended are found, of any mode", func(t *testing.T) {
		s := newStore(t)
		running := FailedAttempt("acme", uuid.New(), 0, model.StatusRunning)
		gated := FailedLeg("acme", model.ModeSeedBuild, "rel-7", "seed.shop.fx", model.StatusGated)
		s.Put(t, running)
		s.Put(t, gated)
		s.Put(t, FailedAttempt("acme", uuid.New(), 0, model.StatusDone))
		s.Put(t, FailedAttempt("globex", uuid.New(), 0, model.StatusPending))

		open, err := s.OpenOfTenant(ctx, "acme", 10)
		require.NoError(t, err)
		assert.Equal(t, sortedIDs(running, gated), ids(open))
		one, err := s.OpenOfTenant(ctx, "acme", 1)
		require.NoError(t, err)
		assert.Len(t, one, 1)
		none, err := s.OpenOfTenant(ctx, "initech", 10)
		require.NoError(t, err)
		assert.Empty(t, none)
	})

	t.Run("an attempt is found by its task and number under its own tenant only", func(t *testing.T) {
		s := newStore(t)
		taskID := uuid.New()
		want := FailedAttempt("acme", taskID, 3, model.StatusDone)
		s.Put(t, want)
		s.Put(t, FailedAttempt("acme", taskID, 2, model.StatusDone))

		got, found, err := s.AttemptOfTenant(ctx, "acme", taskID, 3)
		require.NoError(t, err)
		require.True(t, found)
		assert.Equal(t, want.ID(), got.ID())
		assert.Equal(t, 3, got.Command().Attempt)
		assert.Equal(t, want.Facts().LogMessage, got.Facts().LogMessage)

		_, found, err = s.AttemptOfTenant(ctx, "globex", taskID, 3)
		require.NoError(t, err)
		assert.False(t, found, "another tenant's attempt")
		_, found, err = s.AttemptOfTenant(ctx, "acme", taskID, 4)
		require.NoError(t, err)
		assert.False(t, found, "an attempt it does not hold")
	})

	t.Run("a node's leg deployments of a release are found, and none of another node, release or tenant", func(t *testing.T) {
		s := newStore(t)
		validation := FailedLeg("acme", model.ModeValidation, "rel-7", "model.shop.fct_orders", model.StatusDone)
		seedBuild := FailedLeg("acme", model.ModeSeedBuild, "rel-7", "model.shop.fct_orders", model.StatusDone)
		s.Put(t, validation)
		s.Put(t, seedBuild)
		s.Put(t, FailedLeg("acme", model.ModeValidation, "rel-7", "model.shop.dim_customers", model.StatusDone))
		s.Put(t, FailedLeg("acme", model.ModeValidation, "rel-8", "model.shop.fct_orders", model.StatusDone))
		s.Put(t, FailedLeg("globex", model.ModeTableCheck, "rel-7", "model.shop.fct_orders", model.StatusDone))
		compile := FailedLeg("acme", model.ModeCompile, "rel-7", "shop", model.StatusDone)
		s.Put(t, compile)

		got, err := s.LegsOfReleaseNode(ctx, "acme", "rel-7", "model.shop.fct_orders")
		require.NoError(t, err)
		assert.Equal(t, sortedIDs(validation, seedBuild), ids(got))
		compiles, err := s.LegsOfReleaseNode(ctx, "acme", "rel-7", "shop")
		require.NoError(t, err)
		assert.Equal(t, []uuid.UUID{compile.ID()}, ids(compiles), "a compile's node is its project")
		none, err := s.LegsOfReleaseNode(ctx, "acme", "rel-9", "model.shop.fct_orders")
		require.NoError(t, err)
		assert.Empty(t, none)
	})

	t.Run("an erased deployment is saved without its failure text and keeps how it ended", func(t *testing.T) {
		s := newStore(t)
		attempt := FailedAttempt("acme", uuid.New(), 1, model.StatusDone)
		leg := FailedLeg("acme", model.ModeValidation, "rel-7", "model.shop.fct_orders", model.StatusDone)
		s.Put(t, attempt)
		s.Put(t, leg)
		for _, d := range []*model.Deployment{attempt, leg} {
			_, err := d.EraseFailureText()
			require.NoError(t, err)
			require.NoError(t, s.SaveErased(ctx, d))
		}

		got, err := s.PageOfTenant(ctx, "acme", uuid.Nil, 10)
		require.NoError(t, err)
		require.Len(t, got, 2)
		for _, d := range got {
			assert.True(t, d.FailureText().Empty(), "deployment %s keeps failure text: %+v", d.ID(), d.FailureText())
			assert.Equal(t, model.StatusDone, d.Status())
			assert.Equal(t, "failed", d.Outcome())
			assert.NotNil(t, d.OutcomeAt())
			if d.Mode() == model.ModeProduction {
				require.NotNil(t, d.LastReport())
				assert.Equal(t, pkgmodel.AttemptStatusFailed, d.LastReport().Status)
				assert.Equal(t, pkgmodel.FailureReasonExitCode, d.LastReport().FailureReason)
				assert.Equal(t, pkgmodel.FailureReasonExitCode, d.Facts().Reason)
				require.NotNil(t, d.Facts().ExitCode)
				assert.Equal(t, int32(1), *d.Facts().ExitCode)
				assert.Equal(t, "s3://acme-logs/dbt-orders/dbt-job.log", d.Facts().CustomerLog)
			}
		}
	})

	t.Run("a failed-log erasure is not saved over a deployment that has not ended", func(t *testing.T) {
		s := newStore(t)
		taskID := uuid.New()
		s.Put(t, FailedAttempt("acme", taskID, 0, model.StatusRunning))
		// The same attempt as a failed-log erasure read it once it had ended, while the
		// store holds it running.
		ended := FailedAttempt("acme", taskID, 0, model.StatusDone)
		_, err := ended.EraseFailureText()
		require.NoError(t, err)

		require.NoError(t, s.SaveErased(ctx, ended))

		got, found, err := s.AttemptOfTenant(ctx, "acme", taskID, 0)
		require.NoError(t, err)
		require.True(t, found)
		assert.Equal(t, model.StatusRunning, got.Status())
		assert.Nil(t, got.LastReport())
	})

	t.Run("a worker is connected while its lease is held and valid", func(t *testing.T) {
		s := newStore(t)
		s.Connect(t, "acme", "edge-b", true)
		s.Connect(t, "acme", "edge-a", true)
		s.Connect(t, "acme", "gone", false)
		s.Connect(t, "globex", "edge", true)

		got, err := s.ConnectedWorkers(ctx, "acme")
		require.NoError(t, err)
		assert.Equal(t, []string{"edge-a", "edge-b"}, got)
		none, err := s.ConnectedWorkers(ctx, "initech")
		require.NoError(t, err)
		assert.Empty(t, none)
	})
}
