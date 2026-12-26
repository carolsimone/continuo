package runservice_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
)

// endedWith stores attempt 1 of a task of tenantA, ended with what was measured
// of it, and returns the task's id.
func (s *fakeStore) endedWith(t *testing.T, measured model.NodeTelemetry) uuid.UUID {
	t.Helper()
	ctx := context.Background()
	ended := run.Attempt{
		TaskID: uuid.New(), Number: 1, Status: run.AttemptDispatched, DispatchedAt: &base,
		Telemetry: &run.AttemptTelemetry{},
	}
	require.NoError(t, s.queryLists.AddAttempts(ctx, []run.Attempt{ended}))
	ended.Status, ended.StartedAt = run.AttemptSucceeded, ptr(base.Add(time.Second))
	ended.Telemetry = &run.AttemptTelemetry{Measured: measured}
	require.NoError(t, s.queryLists.SaveAttempt(ctx, ended, base.Add(time.Minute)))
	return ended.TaskID
}

func TestListAttemptQueries_MapsEveryField(t *testing.T) {
	store := newStore()
	taskID := store.endedWith(t, model.NodeTelemetry{
		RuntimeStart: ptr(8 * time.Second), WarehouseTime: ptr(16 * time.Second), RuntimeWork: ptr(3 * time.Second),
		QueryTotals: []model.QueryTotals{
			{Kind: "SELECT", Count: 311, Time: 300512 * time.Microsecond, Rows: ptr(int64(14))},
			{Kind: "CREATE", Count: 1, Time: 16 * time.Second},
		},
		Queries: []model.ListedQuery{
			{Position: 1, Kind: "SELECT", SentAfter: 7250 * time.Millisecond, Time: 512 * time.Microsecond, Rows: ptr(int64(14)), BeforeCodeStart: true},
			{Position: 312, Kind: "CREATE", Table: "analytics.orders", SentAfter: 9 * time.Second, Time: 16 * time.Second, Failed: true},
		},
	})

	resp, err := newServer(store).ListAttemptQueries(ctxOf(tenantA), &runv1.ListAttemptQueriesRequest{TaskId: taskID.String(), Attempt: 1})

	require.NoError(t, err)
	want := &runv1.ListAttemptQueriesResponse{
		State: "listed",
		Queries: []*runv1.ListedQuery{
			{Position: 1, Kind: "SELECT", SentAfterMilliseconds: 7250, Milliseconds: 0.512, Rows: ptr(int64(14)), BeforeCodeStart: true},
			{Position: 312, Kind: "CREATE", Table: "analytics.orders", SentAfterMilliseconds: 9000, Milliseconds: 16000, Failed: true},
		},
		TotalCount: 312,
		Totals: []*runv1.QueryTotals{
			{Kind: "SELECT", Count: 311, Milliseconds: 300.512, Rows: ptr(int64(14))},
			{Kind: "CREATE", Count: 1, Milliseconds: 16000},
		},
	}
	assert.True(t, proto.Equal(want, resp), "want %v, got %v", want, resp)
}

// A list that is gone says so, and the totals of its queries stay.
func TestListAttemptQueries_ADeletedListKeepsItsTotals(t *testing.T) {
	store := newStore()
	taskID := store.endedWith(t, model.NodeTelemetry{
		RuntimeStart: ptr(time.Second), WarehouseTime: ptr(time.Second), RuntimeWork: ptr(time.Second),
		QueryTotals: []model.QueryTotals{{Kind: "SELECT", Count: 1, Time: time.Second}},
		Queries:     []model.ListedQuery{{Position: 1, Kind: "SELECT", Time: time.Second}},
	})
	_, err := store.queryLists.DeleteStoredBefore(context.Background(), base.Add(time.Hour), 1)
	require.NoError(t, err)

	resp, err := newServer(store).ListAttemptQueries(ctxOf(tenantA), &runv1.ListAttemptQueriesRequest{TaskId: taskID.String(), Attempt: 1})

	require.NoError(t, err)
	want := &runv1.ListAttemptQueriesResponse{
		State: "deleted", TotalCount: 1, Totals: []*runv1.QueryTotals{{Kind: "SELECT", Count: 1, Milliseconds: 1000}},
	}
	assert.True(t, proto.Equal(want, resp), "want %v, got %v", want, resp)
}

// An attempt the tenant does not have is not found: one that was never
// dispatched, and another tenant's.
func TestListAttemptQueries_AnAttemptTheTenantDoesNotHaveIsNotFound(t *testing.T) {
	store := newStore()
	taskID := store.endedWith(t, model.NodeTelemetry{}).String()
	srv := newServer(store)

	_, err := srv.ListAttemptQueries(ctxOf(tenantA), &runv1.ListAttemptQueriesRequest{TaskId: taskID, Attempt: 2})
	assert.Equal(t, codes.NotFound, status.Code(err), "an attempt that was never dispatched")
	_, err = srv.ListAttemptQueries(ctxOf(tenantB), &runv1.ListAttemptQueriesRequest{TaskId: taskID, Attempt: 1})
	assert.Equal(t, codes.NotFound, status.Code(err), "another tenant's attempt")
}

func TestListAttemptQueries_RefusesAMalformedRequest(t *testing.T) {
	srv := newServer(newStore())
	for name, req := range map[string]*runv1.ListAttemptQueriesRequest{
		"no task_id":          {},
		"a malformed task_id": {TaskId: "nope"},
		"a negative attempt":  {TaskId: uuid.NewString(), Attempt: -1},
	} {
		_, err := srv.ListAttemptQueries(ctxOf(tenantA), req)
		assert.Equal(t, codes.InvalidArgument, status.Code(err), name)
	}
}
