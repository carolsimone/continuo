package grpccarrier_test

import (
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/telemetry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// fakeNumbers is what the fake execution-controller got on the Numbers calls,
// every message as it came, and how it answers.
type fakeNumbers struct {
	mu       sync.Mutex
	messages []*workerv1.LiveNumbers
	refuse   string
	// endWith, when set, ends a call with that status once it took the call.
	endWith error
}

func (n *fakeNumbers) got() []*workerv1.LiveNumbers {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]*workerv1.LiveNumbers(nil), n.messages...)
}

// Numbers answers the first message, with its refusal when it has one, then
// keeps every message.
func (f *fakeEC) Numbers(s workerv1.WorkerConnection_NumbersServer) error {
	n := &f.numbers
	for first := true; ; first = false {
		m, err := s.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		n.mu.Lock()
		n.messages = append(n.messages, m)
		refuse, end := n.refuse, n.endWith
		n.mu.Unlock()
		if !first {
			continue
		}
		if err := s.Send(&workerv1.NumbersAnswer{Refused: refuse}); err != nil || refuse != "" {
			return err
		}
		if end != nil {
			return end
		}
	}
}

// An attempt's live numbers cross the carrier: the first message names the
// attempt and holds nothing else, and each later one holds the numbers it was
// given, with what is missing left unset.
func TestAnAttemptsLiveNumbersCrossTheCarrier(t *testing.T) {
	f := startFakeEC(t)
	stream, _ := openStream(t, f)

	call, refused, err := stream.Numbers(t.Context(), "a-1")
	require.NoError(t, err)
	assert.Empty(t, refused)
	defer call.Close()
	require.NoError(t, call.Send(pkgmodel.LiveNumbers{Stage: pkgmodel.AttemptStageWarehouseTime, MemoryBytes: new(int64(640)),
		Waiting: &pkgmodel.WaitingQuery{Position: 2, Kind: "INSERT", Time: 1500 * time.Millisecond},
		SoFar: pkgmodel.NodeTelemetry{CPUTime: new(4 * time.Second), MemoryPeakBytes: new(int64(900)),
			RuntimeStart: new(1250 * time.Millisecond), WarehouseTime: new(6 * time.Second), RuntimeWork: new(1750 * time.Microsecond),
			QueryTotals: []pkgmodel.QueryTotals{{Kind: "SHOW", Count: 1, Time: time.Second}},
			Queries:     []pkgmodel.ListedQuery{{Position: 1, Kind: "SHOW", SentAfter: time.Second, Time: time.Second, BeforeCodeStart: true}}}}))
	require.NoError(t, call.Send(pkgmodel.LiveNumbers{Stage: pkgmodel.AttemptStageRuntime, SameQueries: true}))

	want := []*workerv1.LiveNumbers{
		{Attempt: "a-1"},
		{Stage: "warehouse_time", MemoryBytes: new(int64(640)), Waiting: &workerv1.WaitingQuery{Position: 2, Kind: "INSERT", Time: durationpb.New(1500 * time.Millisecond)},
			SoFar: &workerv1.NodeTelemetry{CpuTime: durationpb.New(4 * time.Second), MemoryPeakBytes: new(int64(900)),
				RuntimeStart: durationpb.New(1250 * time.Millisecond), WarehouseTime: durationpb.New(6 * time.Second), RuntimeWork: durationpb.New(1750 * time.Microsecond),
				QueryTotals: []*workerv1.QueryTotals{{Kind: "SHOW", Count: 1, Time: durationpb.New(time.Second)}},
				Queries: []*workerv1.ListedQuery{{Position: 1, Kind: "SHOW", SentAfter: durationpb.New(time.Second), Time: durationpb.New(time.Second),
					BeforeCodeStart: true}}}},
		{Stage: "runtime", SoFar: &workerv1.NodeTelemetry{}, SameQueries: true},
	}
	require.Eventually(t, func() bool { return len(f.numbers.got()) == len(want) }, 10*time.Second, 10*time.Millisecond)
	for i, m := range f.numbers.got() {
		assert.True(t, proto.Equal(want[i], m), "message %d: %v", i, m)
	}
}

// The fullest numbers a pod can tell fit into a message: the totals of every kind of
// query, and a query list as long as its budget allows, of short queries and of
// queries with the longest table names alike.
func TestTheFullestNumbersFitIntoAMessage(t *testing.T) {
	f := startFakeEC(t)
	stream, _ := openStream(t, f)
	call, _, err := stream.Numbers(t.Context(), "a-1")
	require.NoError(t, err)
	defer call.Close()

	long := 100*time.Hour + 999_999*time.Microsecond
	numbers := pkgmodel.LiveNumbers{Stage: pkgmodel.AttemptStageWarehouseTime, MemoryBytes: new(int64(1 << 50)),
		Waiting: &pkgmodel.WaitingQuery{Position: 1 << 40, Kind: "TRUNCATE", Time: long},
		SoFar:   pkgmodel.NodeTelemetry{CPUTime: &long, MemoryPeakBytes: new(int64(1 << 50)), RuntimeStart: &long, WarehouseTime: &long, RuntimeWork: &long}}
	for _, kind := range nodetelemetry.DBOperationNameValues {
		numbers.SoFar.QueryTotals = append(numbers.SoFar.QueryTotals, pkgmodel.QueryTotals{Kind: kind, Count: 1 << 40, Time: long, Rows: new(int64(1 << 50))})
	}
	lists := map[string]pkgmodel.ListedQuery{
		"the shortest queries":     {Position: 1, Kind: "SET"},
		"the shortest times":       {Position: 1, Kind: "SET", SentAfter: time.Microsecond, Time: time.Microsecond},
		"the largest numbers":      {Position: 1 << 40, Kind: "TRUNCATE", SentAfter: long, Time: long, Rows: new(int64(1 << 50)), BeforeCodeStart: true, Failed: true},
		"the longest table's name": {Position: 1, Kind: "INSERT", Table: strings.Repeat("t", 1<<10), SentAfter: long, Time: long},
	}
	sent := 1
	for name, query := range lists {
		full := make([]pkgmodel.ListedQuery, 1000)
		for i := range full {
			full[i] = query
		}
		numbers.SoFar.Queries = telemetry.SlowestWithin(full, attempt.MaxQueryListBytes, attempt.QueryCost)
		require.Less(t, len(numbers.SoFar.Queries), len(full), "%s: the budget cuts the list", name)
		require.NoError(t, call.Send(numbers), name)
		sent++
		require.Eventually(t, func() bool { return len(f.numbers.got()) == sent }, 10*time.Second, 10*time.Millisecond)
		size := proto.Size(f.numbers.got()[sent-1])
		t.Logf("%s: %d queries, %d bytes", name, len(numbers.SoFar.Queries), size)
		assert.LessOrEqual(t, size, workerprotocol.NumbersBytes, name)
	}
}

// A refused call returns execution-controller's reason.
func TestARefusedNumbersCallSaysWhy(t *testing.T) {
	f := startFakeEC(t)
	f.numbers.refuse = "attempt a-1 is not an attempt of worker worker"
	stream, _ := openStream(t, f)
	call, refused, err := stream.Numbers(t.Context(), "a-1")
	require.NoError(t, err)
	defer call.Close()
	assert.Equal(t, "attempt a-1 is not an attempt of worker worker", refused)
}

// Once execution-controller ended a call, sending on it fails with the reason it
// ended the call for.
func TestSendingNumbersOnAnEndedCallSaysWhyItEnded(t *testing.T) {
	f := startFakeEC(t)
	f.numbers.endWith = status.Error(codes.Unavailable, "the live numbers cannot be taken now")
	stream, _ := openStream(t, f)
	call, _, err := stream.Numbers(t.Context(), "a-1")
	require.NoError(t, err)
	defer call.Close()
	require.Eventually(t, func() bool {
		err = call.Send(pkgmodel.LiveNumbers{Stage: pkgmodel.AttemptStageRuntime})
		return err != nil
	}, 10*time.Second, 10*time.Millisecond)
	assert.ErrorContains(t, err, "the live numbers cannot be taken now")
}
