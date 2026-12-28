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

// LiveNumbersExample are the live numbers of an attempt that waits for its second
// query, with every number there is.
func LiveNumbersExample() model.KeptNumbers {
	return model.KeptNumbers{At: time.Date(2026, 12, 26, 6, 9, 10, 123_456_000, time.UTC), LiveNumbers: pkgmodel.LiveNumbers{
		Stage: pkgmodel.AttemptStageWarehouseTime, MemoryBytes: new(int64(640 << 20)),
		Waiting: &pkgmodel.WaitingQuery{Position: 3, Kind: "INSERT", Time: 10*time.Second + 250*time.Microsecond},
		SoFar: pkgmodel.NodeTelemetry{CPUTime: new(70 * time.Second), MemoryPeakBytes: new(int64(700 << 20)),
			RuntimeStart: new(1250 * time.Millisecond), WarehouseTime: new(12*time.Second + 250*time.Microsecond), RuntimeWork: new(time.Duration(0)),
			QueryTotals: []pkgmodel.QueryTotals{{Kind: "SHOW", Count: 1, Time: 750 * time.Millisecond}, {Kind: "CREATE", Count: 1, Time: 1250 * time.Millisecond, Rows: new(int64(0))}},
			Queries: []pkgmodel.ListedQuery{
				{Position: 1, Kind: "SHOW", SentAfter: time.Second, Time: 750 * time.Millisecond, BeforeCodeStart: true},
				{Position: 2, Kind: "CREATE", Table: "analytics.orders", SentAfter: 2 * time.Second, Time: 1250 * time.Millisecond, Rows: new(int64(0)), Failed: true}}}}}
}

// RunLiveNumbersStoreContract holds the store newStore builds to the behaviour
// every ports.LiveNumbersStore shares.
func RunLiveNumbersStoreContract(t *testing.T, newStore func(t *testing.T) ports.LiveNumbersStore) {
	t.Helper()
	ctx := context.Background()
	read := func(t *testing.T, s ports.LiveNumbersStore, attempt uuid.UUID) model.KeptNumbers {
		t.Helper()
		held, err := s.Read(ctx, attempt)
		require.NoError(t, err)
		require.Contains(t, held, attempt, "it holds numbers of the attempt")
		return held[attempt]
	}

	t.Run("the numbers come back as they were given", func(t *testing.T) {
		s, attempt := newStore(t), uuid.New()
		require.NoError(t, s.Keep(ctx, attempt, LiveNumbersExample()))
		assert.Equal(t, LiveNumbersExample(), read(t, s, attempt))
	})

	t.Run("a number that is missing stays missing", func(t *testing.T) {
		s, attempt := newStore(t), uuid.New()
		bare := model.KeptNumbers{At: LiveNumbersExample().At, LiveNumbers: pkgmodel.LiveNumbers{Stage: pkgmodel.AttemptStageRuntime}}
		require.NoError(t, s.Keep(ctx, attempt, bare))
		assert.Equal(t, bare, read(t, s, attempt))
	})

	t.Run("it holds the newest numbers only", func(t *testing.T) {
		s, attempt := newStore(t), uuid.New()
		require.NoError(t, s.Keep(ctx, attempt, LiveNumbersExample()))
		later := LiveNumbersExample()
		later.At, later.Stage, later.Waiting = later.At.Add(time.Second), pkgmodel.AttemptStageRuntimeWork, nil
		later.SoFar.Queries = later.SoFar.Queries[1:]
		require.NoError(t, s.Keep(ctx, attempt, later))
		assert.Equal(t, later, read(t, s, attempt))
	})

	t.Run("numbers that leave out the query list keep the one it holds", func(t *testing.T) {
		s, attempt := newStore(t), uuid.New()
		require.NoError(t, s.Keep(ctx, attempt, LiveNumbersExample()))
		later := LiveNumbersExample()
		later.At, later.MemoryBytes = later.At.Add(time.Second), new(int64(9))
		want := later
		later.SoFar.Queries, later.SameQueries = nil, true
		require.NoError(t, s.Keep(ctx, attempt, later))
		assert.Equal(t, want, read(t, s, attempt))
	})

	t.Run("an empty query list takes the place of the one it holds", func(t *testing.T) {
		s, attempt := newStore(t), uuid.New()
		require.NoError(t, s.Keep(ctx, attempt, LiveNumbersExample()))
		later := LiveNumbersExample()
		later.SoFar.Queries = nil
		require.NoError(t, s.Keep(ctx, attempt, later))
		assert.Empty(t, read(t, s, attempt).SoFar.Queries)
	})

	t.Run("it takes no numbers that leave out a query list it does not hold", func(t *testing.T) {
		s, attempt := newStore(t), uuid.New()
		numbers := LiveNumbersExample()
		numbers.SoFar.Queries, numbers.SameQueries = nil, true
		assert.ErrorIs(t, s.Keep(ctx, attempt, numbers), ports.ErrNoQueryList)
		held, err := s.Read(ctx, attempt)
		require.NoError(t, err)
		assert.Empty(t, held)
	})

	t.Run("each attempt is held on its own", func(t *testing.T) {
		s, attempt := newStore(t), uuid.New()
		require.NoError(t, s.Keep(ctx, attempt, LiveNumbersExample()))
		held, err := s.Read(ctx, uuid.New())
		require.NoError(t, err)
		assert.Empty(t, held, "it holds nothing of an attempt it took no numbers of")
	})

	t.Run("one read answers several attempts, each with its own numbers", func(t *testing.T) {
		s, first, second, unknown := newStore(t), uuid.New(), uuid.New(), uuid.New()
		require.NoError(t, s.Keep(ctx, first, LiveNumbersExample()))
		other := LiveNumbersExample()
		other.MemoryBytes, other.SoFar.Queries = new(int64(9)), other.SoFar.Queries[:1]
		require.NoError(t, s.Keep(ctx, second, other))
		held, err := s.Read(ctx, second, unknown, first)
		require.NoError(t, err)
		assert.Equal(t, map[uuid.UUID]model.KeptNumbers{first: LiveNumbersExample(), second: other}, held,
			"an attempt it holds no numbers of is left out")
	})

	t.Run("a read of no attempt answers none", func(t *testing.T) {
		held, err := newStore(t).Read(ctx)
		require.NoError(t, err)
		assert.Empty(t, held)
	})
}
