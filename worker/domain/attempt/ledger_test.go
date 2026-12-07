package attempt_test

import (
	"testing"

	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/stretchr/testify/assert"
)

// The worker acts on intents in number order and skips one it acted on.
func TestTheLedgerActsInNumberOrder(t *testing.T) {
	var l attempt.Ledger
	l.Welcomed(4)
	assert.False(t, l.Due(4), "acted on before this connection")
	assert.True(t, l.Due(5))
	l.Acted(5)
	assert.False(t, l.Due(5))
	assert.Equal(t, uint64(5), l.DoneUpTo())
	l.Welcomed(3)
	assert.Equal(t, uint64(5), l.DoneUpTo(), "an older saved number lowers nothing")
}

// "Done up to" never passes an intent whose answer is pending (a Run that got
// no Job whose record waits to be stored, or a Claim that waits for the Jobs
// to be listed), so an answer execution-controller never stored leaves the
// intent above the saved number and it is sent again; the record itself
// carries the highest number it may.
func TestTheLedgerHoldsDoneUpToBelowAPendingIntent(t *testing.T) {
	var l attempt.Ledger
	l.Acted(1)
	l.Pending(2)
	assert.Equal(t, uint64(1), l.DoneUpTo(), "the pending intent waits")
	assert.Equal(t, uint64(2), l.DoneUpToWith(2), "stored with its record, it covers itself")
	l.Acted(3)
	l.Pending(4)
	assert.Equal(t, uint64(1), l.DoneUpTo())
	assert.Equal(t, uint64(3), l.DoneUpToWith(2), "below the other pending intent")
	assert.Equal(t, uint64(1), l.DoneUpToWith(4), "below the earlier pending intent")
	l.Settled(2)
	assert.Equal(t, uint64(3), l.DoneUpTo())
	l.Settled(4)
	assert.Equal(t, uint64(4), l.DoneUpTo())
}
