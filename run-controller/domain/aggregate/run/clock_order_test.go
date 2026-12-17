package run_test

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/runplan"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Two run-controller replicas read two clocks: the one that starts a run can
// be behind the one that created it. The run starts when it was created, so
// its start is never before its creation.
func TestStart_ByAClockBehindTheRunsCreationStartsItWhenItWasCreated(t *testing.T) {
	g := failureSchedule()
	plan, err := runplan.WholeSchedule{Operation: model.OperationRun}.Select(g)
	require.NoError(t, err)
	r := newCronRun(t, model.OperationRun)
	tc := newFakeTaskCollection()
	tc.derived = true

	_, err = r.Start(context.Background(), tc, plan, g, taskDefaults, startNow.Add(-time.Second))
	require.NoError(t, err)

	require.NotNil(t, r.StartedAt())
	assert.Equal(t, startNow, *r.StartedAt(), "the run starts when it was created, not before")
	require.NotNil(t, r.PlannedAt())
	assert.Equal(t, startNow, *r.PlannedAt(), "the run is planned when it starts")
}

// A run ended by a clock behind the one that started it ends when it started,
// so its end is never before its start.
func TestMarkDispatchTerminal_ByAClockBehindTheRunsStartEndsItWhenItStarted(t *testing.T) {
	tc := newFakeTaskCollection()
	started := time.Date(2026, 10, 23, 9, 0, 0, 0, time.UTC)
	r := dispatchedRun(t, tc, started, uuid.New())

	_, err := r.MarkDispatchTerminal(false, run.RunFailureEmptySelection, "empty_projection", started.Add(-time.Second))
	require.NoError(t, err)

	require.NotNil(t, r.CompletedAt())
	assert.Equal(t, started, *r.CompletedAt(), "the run ends when it started, not before")
}

// A cancel by a clock behind the run's start ends the run when it started; the
// cancel keeps the time its own clock read.
func TestCancel_ByAClockBehindTheRunsStartEndsItWhenItStarted(t *testing.T) {
	tc := newFakeTaskCollection()
	started := time.Date(2026, 10, 23, 9, 0, 0, 0, time.UTC)
	r := dispatchedRun(t, tc, started, uuid.New(), uuid.New())
	cancelAt := started.Add(-time.Second)

	_, err := r.Cancel(context.Background(), tc, "alice", "bad data", cancelAt)
	require.NoError(t, err)

	assert.Equal(t, run.RunStatusCancelled, r.Status(), "nothing was in flight, so the run is cancelled at once")
	require.NotNil(t, r.CompletedAt())
	assert.Equal(t, started, *r.CompletedAt(), "the run ends when it started, not before")
	require.NotNil(t, r.CancelledAt())
	assert.Equal(t, cancelAt, *r.CancelledAt())
}
