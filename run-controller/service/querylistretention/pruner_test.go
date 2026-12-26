package querylistretention_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/repository/repositorytest"
	"github.com/carolsimone/continuo/run-controller/service/querylistretention"
	"github.com/carolsimone/continuo/run-controller/service/uow"
)

const ninetyDays = 90 * 24 * time.Hour

var pruneNow = time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)

type pruneClock struct{}

func (pruneClock) Now() time.Time { return pruneNow }

// The pruner deletes the query lists stored longer ago than the retention, on
// run-controller's clock, at most the limit it is given, the oldest first.
func TestPruner_DeletesTheListsOlderThanTheRetention(t *testing.T) {
	ctx := context.Background()
	taskID := uuid.New()
	attempts := &repositorytest.FakeAttempts{}
	for number, age := range []time.Duration{ninetyDays + time.Second, 2 * ninetyDays, ninetyDays, 0, 3 * ninetyDays} {
		telemetry := run.AttemptTelemetry{Measured: model.NodeTelemetry{Queries: []model.ListedQuery{{Position: 1, Kind: "SELECT"}}}}
		attempt := run.Attempt{TaskID: taskID, Number: int32(number), Status: run.AttemptSucceeded, Telemetry: &telemetry}
		require.NoError(t, attempts.AddAttempts(ctx, []run.Attempt{attempt}))
		require.NoError(t, attempts.SaveAttempt(ctx, attempt, pruneNow.Add(-age)))
	}
	u := &uow.FakeUnitOfWork{QueryListRepo: attempts}
	u.SetClock(pruneClock{})
	pruner := querylistretention.NewPruner(func() uow.UnitOfWork { return u })
	deleted := func() (numbers []int32) {
		for number := range int32(5) {
			read, err := attempts.GetAttemptQueries(ctx, "", taskID, number)
			require.NoError(t, err)
			if read.ListDeleted {
				numbers = append(numbers, number)
			}
		}
		return numbers
	}

	n, err := pruner.Prune(ctx, ninetyDays, 2)
	require.NoError(t, err)
	assert.Equal(t, int64(2), n)
	assert.Equal(t, []int32{1, 4}, deleted())

	n, err = pruner.Prune(ctx, ninetyDays, 2)
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)
	assert.Equal(t, []int32{0, 1, 4}, deleted(), "a list of exactly the retention stays")
}
