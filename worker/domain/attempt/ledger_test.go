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

// "Done up to" never passes a Run that got no Job while its record waits to
// be stored, so a record execution-controller never stored is still above
// the saved number and its Run is sent again; the record itself carries the
// highest number it may (K62).
func TestTheLedgerHoldsDoneUpToBelowAnUnstoredRefusal(t *testing.T) {
	var l attempt.Ledger
	l.Acted(1)
	l.Refused(2)
	assert.Equal(t, uint64(1), l.DoneUpTo(), "the refusal waits")
	assert.Equal(t, uint64(2), l.DoneUpToWith(2), "stored with its record, it covers itself")
	l.Acted(3)
	l.Refused(4)
	assert.Equal(t, uint64(1), l.DoneUpTo())
	assert.Equal(t, uint64(3), l.DoneUpToWith(2), "below the other refusal that waits")
	assert.Equal(t, uint64(1), l.DoneUpToWith(4), "below the earlier refusal that waits")
	l.Confirmed(2)
	assert.Equal(t, uint64(3), l.DoneUpTo())
	l.Confirmed(4)
	assert.Equal(t, uint64(4), l.DoneUpTo())
}
