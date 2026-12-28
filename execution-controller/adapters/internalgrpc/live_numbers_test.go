package internalgrpc_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	executionv1 "github.com/carolsimone/continuo/execution-controller/api/execution/v1"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
)

// listLiveNumbers calls ListLiveNumbers for the attempts, and returns the answers by
// the attempt each one names.
func listLiveNumbers(t *testing.T, client executionv1.WorkerQueryClient, attempts ...*executionv1.AttemptRef) (map[model.TaskAttempt]*executionv1.AttemptLiveNumbers, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	call, err := client.ListLiveNumbers(ctx, &executionv1.ListLiveNumbersRequest{Attempts: attempts})
	require.NoError(t, err)
	got := map[model.TaskAttempt]*executionv1.AttemptLiveNumbers{}
	for {
		answer, err := call.Recv()
		if errors.Is(err, io.EOF) {
			return got, nil
		}
		if err != nil {
			return got, err
		}
		taskID, err := uuid.Parse(answer.GetAttempt().GetTaskId())
		require.NoError(t, err)
		named := model.TaskAttempt{TaskID: taskID, Attempt: int(answer.GetAttempt().GetAttempt())}
		require.NotContains(t, got, named, "one message for each attempt")
		got[named] = answer
	}
}

// ref is the wire form of the attempt named.
func ref(named model.TaskAttempt) *executionv1.AttemptRef {
	return &executionv1.AttemptRef{TaskId: named.TaskID.String(), Attempt: int32(named.Attempt)} //nolint:gosec // a test's small number
}

// ListLiveNumbers sends the live numbers and the query list of each attempt named, one
// message for each, and leaves out the attempt that sent none, the one of another
// tenant and the one execution-controller does not hold.
func TestListLiveNumbers_SendsTheNumbersOfEachAttempt(t *testing.T) {
	r := serveWatch(t)
	put := func(tenant string, attempt int, numbers *model.KeptNumbers) model.TaskAttempt {
		named := model.TaskAttempt{TaskID: uuid.New(), Attempt: attempt}
		a := model.WatchedAttempt{ID: uuid.New(), TenantID: tenant, WorkerID: "w1", Status: pkgmodel.AttemptStatusRunning}
		r.attempts.Put(t, named.TaskID, attempt, a)
		if numbers != nil {
			require.NoError(t, r.numbers.Keep(t.Context(), a.ID, *numbers))
		}
		return named
	}
	example := portstest.LiveNumbersExample()
	bare := model.KeptNumbers{At: example.At, LiveNumbers: pkgmodel.LiveNumbers{Stage: pkgmodel.AttemptStageRuntime}}
	full, plain := put(events.DefaultTenantID, 0, &example), put(events.DefaultTenantID, 2, &bare)
	silent, foreign := put(events.DefaultTenantID, 0, nil), put("globex", 0, &example)

	got, err := listLiveNumbers(t, r.client, ref(full), ref(plain), ref(silent), ref(foreign), ref(full), &executionv1.AttemptRef{TaskId: uuid.NewString()})
	require.NoError(t, err)
	want := map[model.TaskAttempt]*executionv1.AttemptLiveNumbers{
		full: {Attempt: ref(full),
			Queries: &executionv1.QueryList{Queries: []*executionv1.ListedQuery{
				{Position: 1, Kind: "SHOW", SentAfterMilliseconds: 1000, Milliseconds: 750, BeforeCodeStart: true},
				{Position: 2, Kind: "CREATE", Table: "analytics.orders", SentAfterMilliseconds: 2000, Milliseconds: 1250, Rows: new(int64(0)), Failed: true}}},
			Numbers: &executionv1.LiveNumbers{
				At: timestamppb.New(example.At), Stage: "warehouse_time", MemoryBytes: new(int64(671088640)), MemoryPeakBytes: new(int64(734003200)),
				CpuTimeMilliseconds: new(int64(70000)), RuntimeStartMilliseconds: new(int64(1250)), WarehouseTimeMilliseconds: new(int64(12000)), RuntimeWorkMilliseconds: new(int64(0)),
				Waiting:     &executionv1.WaitingQuery{Position: 3, Kind: "INSERT", Milliseconds: 10000.25},
				QueryTotals: []*executionv1.QueryTotals{{Kind: "SHOW", Count: 1, Milliseconds: 750}, {Kind: "CREATE", Count: 1, Milliseconds: 1250, Rows: new(int64(0))}}}},
		plain: {Attempt: ref(plain), Queries: &executionv1.QueryList{}, Numbers: &executionv1.LiveNumbers{At: timestamppb.New(bare.At), Stage: "runtime"}},
	}
	require.Len(t, got, len(want))
	for named, w := range want {
		assert.True(t, proto.Equal(w, got[named]), "want %v\ngot  %v", w, got[named])
	}
}

// A call that names no attempt answers none; a task id that is no id is
// INVALID_ARGUMENT.
func TestListLiveNumbers_OfNoAttemptAndOfNoID(t *testing.T) {
	r := serveWatch(t)
	got, err := listLiveNumbers(t, r.client)
	require.NoError(t, err)
	assert.Empty(t, got)
	_, err = listLiveNumbers(t, r.client, &executionv1.AttemptRef{TaskId: "orders"})
	assert.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
}

// A port built without live output answers UNIMPLEMENTED.
func TestListLiveNumbers_WithoutLiveOutputIsUnimplemented(t *testing.T) {
	_, err := listLiveNumbers(t, serve(t, statuses{}))
	assert.Equal(t, codes.Unimplemented, status.Code(err), "%v", err)
}
