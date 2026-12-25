package runreads_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/repository"
	"github.com/carolsimone/continuo/run-controller/domain/repository/repositorytest"
	"github.com/carolsimone/continuo/run-controller/service/runreads"
)

// A read of an attempt's queries says what became of the list, and how many
// queries the totals count, listed or not.
func TestQueryLists_SayWhatBecameOfTheList(t *testing.T) {
	ctx := context.Background()
	at := func(seconds int) time.Time { return time.Date(2026, 12, 25, 9, 0, seconds, 0, time.UTC) }
	second := time.Second
	split := model.NodeTelemetry{RuntimeStart: &second, WarehouseTime: &second, RuntimeWork: &second}
	totals := []model.QueryTotals{{Kind: "SELECT", Count: 311, Time: second}, {Kind: "CREATE", Count: 1}}
	list := []model.ListedQuery{{Position: 7, Kind: "SELECT", Time: second}, {Position: 312, Kind: "CREATE"}}
	withQueries := split
	withQueries.QueryTotals, withQueries.Queries = totals, list
	withTotals := split
	withTotals.QueryTotals = totals

	for name, tc := range map[string]struct {
		status    run.AttemptStatus
		telemetry *run.AttemptTelemetry
		deleted   bool
		want      runreads.QueryList
	}{
		"the list is there": {
			status: run.AttemptSucceeded, telemetry: &run.AttemptTelemetry{Measured: withQueries},
			want: runreads.QueryList{State: model.QueryListStateListed, Queries: list, TotalCount: 312, Totals: totals},
		},
		"no query was told": {
			status: run.AttemptSucceeded, telemetry: &run.AttemptTelemetry{Measured: split},
			want: runreads.QueryList{State: model.QueryListStateListed},
		},
		"the list was deleted": {
			status: run.AttemptSucceeded, telemetry: &run.AttemptTelemetry{Measured: withQueries}, deleted: true,
			want: runreads.QueryList{State: model.QueryListStateDeleted, TotalCount: 312, Totals: totals},
		},
		"no report brought the list": {
			status: run.AttemptSucceeded, telemetry: &run.AttemptTelemetry{Measured: withTotals},
			want: runreads.QueryList{State: model.QueryListStateLost, TotalCount: 312, Totals: totals},
		},
		"the attempt goes on": {
			status: run.AttemptRunning, telemetry: &run.AttemptTelemetry{},
			want: runreads.QueryList{State: model.QueryListStateNotEnded},
		},
		"nobody told how the runtime's time splits up": {
			status: run.AttemptSucceeded, telemetry: &run.AttemptTelemetry{},
			want: runreads.QueryList{State: model.QueryListStateNoBreakdown},
		},
		"the attempt keeps no node telemetry": {
			status: run.AttemptSucceeded,
			want:   runreads.QueryList{State: model.QueryListStateNoBreakdown},
		},
	} {
		t.Run(name, func(t *testing.T) {
			attempts := &repositorytest.FakeAttempts{TenantID: "acme"}
			attempt := run.Attempt{TaskID: uuid.New(), Number: 2, Status: run.AttemptDispatched, DispatchedAt: new(at(0)), Telemetry: tc.telemetry}
			require.NoError(t, attempts.AddAttempts(ctx, []run.Attempt{attempt}))
			attempt.Status = tc.status
			require.NoError(t, attempts.SaveAttempt(ctx, attempt, at(30)))
			if tc.deleted {
				_, err := attempts.DeleteStoredBefore(ctx, at(31), 1)
				require.NoError(t, err)
			}

			read, err := runreads.NewQueryLists(attempts).GetAttemptQueries(ctx, "acme", attempt.TaskID, 2)

			require.NoError(t, err)
			assert.Equal(t, tc.want, read)
		})
	}
}

// An attempt the tenant does not have is not found.
func TestQueryLists_AnAttemptTheTenantDoesNotHaveIsNotFound(t *testing.T) {
	_, err := runreads.NewQueryLists(&repositorytest.FakeAttempts{TenantID: "acme"}).
		GetAttemptQueries(context.Background(), "acme", uuid.New(), 0)
	assert.ErrorIs(t, err, repository.ErrAttemptNotFound)
}
