package epoch_test

import (
	"testing"

	"github.com/carolsimone/continuo/worker/domain/epoch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The guard keeps the highest epoch it has seen, from Welcome and from
// intents, and refuses a message with an older one (K40).
func TestAMessageWithAnOlderEpochIsRefused(t *testing.T) {
	var g epoch.Guard
	require.NoError(t, g.Welcome(5))
	require.NoError(t, g.Intent(true, 5))
	require.NoError(t, g.Intent(true, 7), "an intent may carry a newer epoch")

	err := g.Intent(true, 6)
	assert.ErrorIs(t, err, epoch.ErrOlder)
	assert.ErrorContains(t, err, "epoch 6")
	assert.ErrorContains(t, err, "epoch 7")
	assert.ErrorIs(t, g.Welcome(6), epoch.ErrOlder, "a Welcome older than an intent already seen is refused")
	assert.Equal(t, uint64(7), g.Highest())
}

// The highest epoch outlives a connection: a Welcome on a new connection that
// is older than one seen on an earlier connection is refused, and an equal
// or newer one is taken.
func TestTheHighestEpochOutlivesAConnection(t *testing.T) {
	var g epoch.Guard
	require.NoError(t, g.Welcome(3))

	assert.ErrorIs(t, g.Welcome(2), epoch.ErrOlder)
	assert.NoError(t, g.Welcome(3))
	assert.NoError(t, g.Welcome(4))
	assert.Equal(t, uint64(4), g.Highest())
}

// Before Welcome the worker knows no epoch for the connection, so an intent
// is refused whatever epoch it carries (K65), and it raises nothing.
func TestAnIntentBeforeWelcomeIsRefused(t *testing.T) {
	var g epoch.Guard
	require.NoError(t, g.Welcome(2))

	err := g.Intent(false, 9)

	assert.ErrorIs(t, err, epoch.ErrBeforeWelcome)
	assert.Equal(t, uint64(2), g.Highest())
}
