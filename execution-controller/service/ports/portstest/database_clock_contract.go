package portstest

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
)

// RunDatabaseClockContract holds the clock newClock builds to the behaviour
// every ports.DatabaseClock shares. pass lets at least d go by on that clock.
func RunDatabaseClockContract(t *testing.T, newClock func(t *testing.T) (clock ports.DatabaseClock, pass func(d time.Duration))) {
	t.Helper()
	t.Run("a later read tells the time that passed", func(t *testing.T) {
		clock, pass := newClock(t)
		first, err := clock.Read(context.Background())
		require.NoError(t, err)
		pass(20 * time.Millisecond)
		second, err := clock.Read(context.Background())
		require.NoError(t, err)
		assert.GreaterOrEqual(t, second.Sub(first), 20*time.Millisecond)
	})
	t.Run("a read whose context ended is an error", func(t *testing.T) {
		clock, _ := newClock(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := clock.Read(ctx)
		require.ErrorIs(t, err, context.Canceled)
	})
}
