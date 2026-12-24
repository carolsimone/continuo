package clockoffset_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/clockoffset"
	"github.com/stretchr/testify/assert"
)

var noon = time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)

// exchange is a message that left this program at sent and the answer it got.
// The other program's clock is ahead of this one's by ahead. The message took
// out to arrive, the other program held it for held, and the answer took back.
func exchange(sent time.Time, ahead, out, held, back time.Duration) clockoffset.Exchange {
	received := sent.Add(out)
	answered := received.Add(held)
	return clockoffset.Exchange{Sent: sent, Received: received.Add(ahead), Answered: answered.Add(ahead), Got: answered.Add(back)}
}

// The offset is the other program's clock less this one's, with the time both
// messages were on their way, and the time the other program held the first
// one, taken out. Before any exchange it is unknown.
func TestAnExchangeGivesTheOffsetWithoutTheNetworksDelay(t *testing.T) {
	var e clockoffset.Estimate
	_, known := e.Offset()
	assert.False(t, known)

	e.Note(clockoffset.Exchange{
		Sent:     noon,
		Received: noon.Add(120 * time.Millisecond),
		Answered: noon.Add(7120 * time.Millisecond),
		Got:      noon.Add(7040 * time.Millisecond),
	})

	offset, known := e.Offset()
	assert.True(t, known)
	assert.Equal(t, 100*time.Millisecond, offset)
}

// An exchange that misses one of its four times says nothing of the clocks.
func TestAnExchangeWithATimeMissingChangesNothing(t *testing.T) {
	whole := exchange(noon, 15*time.Second, 0, 0, 0)
	for name, broken := range map[string]clockoffset.Exchange{
		"sent":     {Received: whole.Received, Answered: whole.Answered, Got: whole.Got},
		"received": {Sent: whole.Sent, Answered: whole.Answered, Got: whole.Got},
		"answered": {Sent: whole.Sent, Received: whole.Received, Got: whole.Got},
		"got":      {Sent: whole.Sent, Received: whole.Received, Answered: whole.Answered},
	} {
		var e clockoffset.Estimate
		e.Note(broken)
		_, known := e.Offset()
		assert.False(t, known, name)
	}
}

// Of two readings the surer one holds, whichever came first. Two that cannot
// both be true show that a clock was set, and the later one holds. A reading
// gets less sure with its age, because a clock runs a little fast or slow.
func TestTheEstimateHoldsTheSurestReading(t *testing.T) {
	const quick, slow = 20 * time.Millisecond, 420 * time.Millisecond
	first := exchange(noon, 100*time.Millisecond, quick, 0, quick)
	for name, c := range map[string]struct {
		first, second clockoffset.Exchange
		want          time.Duration
	}{
		"a later message that waited does not replace a surer reading": {
			first, exchange(noon.Add(time.Second), 100*time.Millisecond, slow, 0, quick), 100 * time.Millisecond,
		},
		"a quicker exchange replaces the reading of one that waited": {
			exchange(noon, 100*time.Millisecond, slow, 0, quick), exchange(noon.Add(time.Second), 100*time.Millisecond, quick, 0, quick), 100 * time.Millisecond,
		},
		"a clock that was set shows at once, however slow the exchange": {
			first, exchange(noon.Add(time.Second), -15*time.Second, slow, 0, slow), -15 * time.Second,
		},
		"a slower exchange does not replace a reading 15 seconds old": {
			first, exchange(noon.Add(15*time.Second), 105*time.Millisecond, 2*quick, 0, 2*quick), 100 * time.Millisecond,
		},
		"a slower exchange replaces a reading ten minutes old": {
			first, exchange(noon.Add(10*time.Minute), 105*time.Millisecond, 2*quick, 0, 2*quick), 105 * time.Millisecond,
		},
	} {
		t.Run(name, func(t *testing.T) {
			var e clockoffset.Estimate
			e.Note(c.first)
			e.Note(c.second)
			offset, known := e.Offset()
			assert.True(t, known)
			assert.Equal(t, c.want, offset)
		})
	}
}
