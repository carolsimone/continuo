package portstest

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// WatchedAttempts is a ports.AttemptWatchReader with a way to set what it
// reads: Put makes a the production attempt number of task, and PutLegNode
// the attempt of the node nodeID of a leg of the release check of releaseID,
// each with its worker's lease as a says.
type WatchedAttempts interface {
	ports.AttemptWatchReader
	Put(t *testing.T, taskID uuid.UUID, attempt int, a model.WatchedAttempt)
	PutLegNode(t *testing.T, releaseID, nodeID string, a model.WatchedAttempt)
}

// RunAttemptWatchReaderContract holds the reader newReader builds to the
// behaviour every ports.AttemptWatchReader shares. Each test gets a reader
// of its own, holding no attempt, from newReader.
func RunAttemptWatchReaderContract(t *testing.T, newReader func(t *testing.T) WatchedAttempts) {
	t.Helper()
	ctx := context.Background()
	accepted := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	down := accepted.Add(5 * time.Minute)
	normalize := func(a model.WatchedAttempt) model.WatchedAttempt {
		for _, ts := range []**time.Time{&a.AcceptedAt, &a.WorkerDownSince} {
			if *ts != nil {
				u := (*ts).UTC()
				*ts = &u
			}
		}
		return a
	}

	t.Run("a production attempt is found by its task and number, and by its id", func(t *testing.T) {
		r, taskID := newReader(t), uuid.New()
		want := model.WatchedAttempt{ID: uuid.New(), TenantID: "acme", WorkerID: "w1", AcceptedAt: &accepted,
			Status: pkgmodel.AttemptStatusRunning, WorkerUp: true}
		r.Put(t, taskID, 1, want)
		got, found, err := r.ProductionAttempt(ctx, taskID, 1)
		require.NoError(t, err)
		require.True(t, found)
		assert.Equal(t, want, normalize(got))
		byID, found, err := r.Attempt(ctx, want.ID)
		require.NoError(t, err)
		require.True(t, found)
		assert.Equal(t, want, normalize(byID))
	})

	t.Run("a worker that is down says since when", func(t *testing.T) {
		r, taskID := newReader(t), uuid.New()
		want := model.WatchedAttempt{ID: uuid.New(), TenantID: "acme", WorkerID: "w1", Status: pkgmodel.AttemptStatusFailed,
			WorkerDownSince: &down}
		r.Put(t, taskID, 0, want)
		got, _, err := r.ProductionAttempt(ctx, taskID, 0)
		require.NoError(t, err)
		assert.Equal(t, want, normalize(got))
	})

	t.Run("an attempt that ended says where the customer's bucket holds its log", func(t *testing.T) {
		r, taskID := newReader(t), uuid.New()
		want := model.WatchedAttempt{ID: uuid.New(), TenantID: "acme", WorkerID: "w1", Status: pkgmodel.AttemptStatusSucceeded,
			WorkerUp: true, CustomerLog: "s3://acme-logs/continuo-logs/job-1/a-1/dbt-job.log", CustomerLogComplete: true}
		r.Put(t, taskID, 0, want)
		got, _, err := r.ProductionAttempt(ctx, taskID, 0)
		require.NoError(t, err)
		assert.Equal(t, want, normalize(got))
	})

	t.Run("a release check leg's node is found by its id, with where the customer's bucket holds its log", func(t *testing.T) {
		r := newReader(t)
		want := model.WatchedAttempt{ID: uuid.New(), TenantID: "acme", WorkerID: "w1", Status: pkgmodel.AttemptStatusSucceeded,
			WorkerUp: true, CustomerLog: "s3://acme-logs/continuo-logs/val-1/a-2/dbt-job.log", CustomerLogComplete: true}
		r.PutLegNode(t, "rel-1", "e2e_schema.orders", want)
		got, found, err := r.Attempt(ctx, want.ID)
		require.NoError(t, err)
		require.True(t, found)
		assert.Equal(t, want, normalize(got))
	})

	t.Run("several production attempts of a tenant are found in one read, by their tasks and numbers", func(t *testing.T) {
		r, orders, customers := newReader(t), uuid.New(), uuid.New()
		first := model.WatchedAttempt{ID: uuid.New(), TenantID: "acme", WorkerID: "w1", Status: pkgmodel.AttemptStatusFailed}
		again := model.WatchedAttempt{ID: uuid.New(), TenantID: "acme", WorkerID: "w1", Status: pkgmodel.AttemptStatusRunning}
		waiting := model.WatchedAttempt{ID: uuid.New(), TenantID: "acme"}
		r.Put(t, orders, 0, first)
		r.Put(t, orders, 1, again)
		r.Put(t, customers, 0, waiting)
		r.PutLegNode(t, "rel-1", "e2e_schema.orders", model.WatchedAttempt{ID: uuid.New(), TenantID: "acme"})
		got, err := r.ProductionAttempts(ctx, "acme", []model.TaskAttempt{{TaskID: orders, Attempt: 1}, {TaskID: customers, Attempt: 0},
			{TaskID: customers, Attempt: 1}, {TaskID: uuid.New(), Attempt: 0}})
		require.NoError(t, err)
		assert.Equal(t, map[model.TaskAttempt]uuid.UUID{{TaskID: orders, Attempt: 1}: again.ID, {TaskID: customers, Attempt: 0}: waiting.ID}, got,
			"only the attempts named, without the ones it does not hold")
	})

	t.Run("another tenant's attempts are left out of a read of several", func(t *testing.T) {
		r, own, foreign := newReader(t), uuid.New(), uuid.New()
		a := model.WatchedAttempt{ID: uuid.New(), TenantID: "acme"}
		r.Put(t, own, 0, a)
		r.Put(t, foreign, 0, model.WatchedAttempt{ID: uuid.New(), TenantID: "globex"})
		both := []model.TaskAttempt{{TaskID: own, Attempt: 0}, {TaskID: foreign, Attempt: 0}}
		got, err := r.ProductionAttempts(ctx, "acme", both)
		require.NoError(t, err)
		assert.Equal(t, map[model.TaskAttempt]uuid.UUID{both[0]: a.ID}, got)
		got, err = r.ProductionAttempts(ctx, "", both)
		require.NoError(t, err)
		assert.Empty(t, got, "no tenant names no attempt")
	})

	t.Run("a read of no attempt finds none", func(t *testing.T) {
		got, err := newReader(t).ProductionAttempts(ctx, "acme", nil)
		require.NoError(t, err)
		assert.Empty(t, got)
	})

	t.Run("an attempt it does not hold is not found", func(t *testing.T) {
		r, taskID := newReader(t), uuid.New()
		r.Put(t, taskID, 0, model.WatchedAttempt{ID: uuid.New(), TenantID: "acme"})
		_, found, err := r.ProductionAttempt(ctx, taskID, 1)
		require.NoError(t, err)
		assert.False(t, found)
		_, found, err = r.Attempt(ctx, uuid.New())
		require.NoError(t, err)
		assert.False(t, found)
	})
}
