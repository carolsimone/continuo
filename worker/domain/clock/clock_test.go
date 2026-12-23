package clock_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/domain/clock"
	"github.com/stretchr/testify/assert"
)

var dbTime = time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)

// exchange is the exchange of a worker whose clock is offset ahead of the
// database's: the worker's message left at sent on the database's clock and
// took out to arrive, execution-controller answered it held later, and the
// answer took back to arrive.
func exchange(sent time.Time, offset, out, held, back time.Duration) clock.Exchange {
	received := sent.Add(out)
	replied := received.Add(held)
	return clock.Exchange{WorkerSent: sent.Add(offset), ServerReceived: received, ServerSent: replied, WorkerReceived: replied.Add(back).Add(offset)}
}

// The offset is the worker's clock minus the database's, with the time both
// messages were on their way, and the time execution-controller held the first
// one before it answered, taken out. A worker 100 ms ahead whose messages take
// 20 ms each way reads 100 ms: not 120, and not the seven seconds between the
// two messages. Before any exchange the offset is unknown, and an unknown
// offset is not off.
func TestAnExchangeGivesTheWorkersClockOffsetWithoutTheNetworksDelay(t *testing.T) {
	var g clock.Gauge
	assert.Equal(t, clock.Reading{}, g.Read())
	assert.False(t, g.Read().Off())

	was, now := g.Note(clock.Exchange{
		WorkerSent:     dbTime.Add(100 * time.Millisecond),
		ServerReceived: dbTime.Add(20 * time.Millisecond),
		ServerSent:     dbTime.Add(7020 * time.Millisecond),
		WorkerReceived: dbTime.Add(7140 * time.Millisecond),
	})

	assert.Equal(t, clock.Reading{}, was)
	assert.Equal(t, clock.Reading{Offset: 100 * time.Millisecond, Known: true}, now)
	assert.Equal(t, now, g.Read())
}

// An exchange that misses one of its four times says nothing of the clock: the
// reading held stays, and with none held the offset stays unknown.
func TestAnExchangeWithATimeMissingChangesNothing(t *testing.T) {
	whole := exchange(dbTime, 15*time.Second, 0, 0, 0)
	for name, broken := range map[string]clock.Exchange{
		"worker sent":     {ServerReceived: whole.ServerReceived, ServerSent: whole.ServerSent, WorkerReceived: whole.WorkerReceived},
		"server received": {WorkerSent: whole.WorkerSent, ServerSent: whole.ServerSent, WorkerReceived: whole.WorkerReceived},
		"server sent":     {WorkerSent: whole.WorkerSent, ServerReceived: whole.ServerReceived, WorkerReceived: whole.WorkerReceived},
		"worker received": {WorkerSent: whole.WorkerSent, ServerReceived: whole.ServerReceived, ServerSent: whole.ServerSent},
	} {
		var g clock.Gauge
		was, now := g.Note(broken)
		assert.Equal(t, clock.Reading{}, was, name)
		assert.Equal(t, clock.Reading{}, now, name)
	}
}

// A message that waited behind others on its way makes an exchange whose
// offset is wrong by up to half the wait. While both can be true, the surer
// reading stays: here the worker's heartbeat waits 400 ms at
// execution-controller, which alone would read as 200 ms behind the true
// offset.
func TestAReadingOfADelayedExchangeDoesNotReplaceASurerOne(t *testing.T) {
	var g clock.Gauge
	g.Note(exchange(dbTime, 100*time.Millisecond, 20*time.Millisecond, 0, 20*time.Millisecond))

	was, now := g.Note(exchange(dbTime.Add(15*time.Second), 100*time.Millisecond, 420*time.Millisecond, 0, 20*time.Millisecond))

	assert.Equal(t, clock.Reading{Offset: 100 * time.Millisecond, Known: true}, was)
	assert.Equal(t, was, now)
	assert.Equal(t, was, g.Read())
}

// A quicker exchange replaces the reading of a delayed one at once.
func TestASurerReadingReplacesTheReadingHeld(t *testing.T) {
	var g clock.Gauge
	_, first := g.Note(exchange(dbTime, 100*time.Millisecond, 420*time.Millisecond, 0, 20*time.Millisecond))
	assert.Equal(t, -100*time.Millisecond, first.Offset, "half of the 400 ms the message waited is taken for the clock's")

	_, now := g.Note(exchange(dbTime.Add(15*time.Second), 100*time.Millisecond, 20*time.Millisecond, 0, 20*time.Millisecond))

	assert.Equal(t, clock.Reading{Offset: 100 * time.Millisecond, Known: true}, now)
}

// A clock that moved, set by its machine, shows at the next exchange, however
// slow that one was: the two readings cannot both be true, so the later holds.
func TestAClockThatMovedShowsAtTheNextExchange(t *testing.T) {
	var g clock.Gauge
	g.Note(exchange(dbTime, 0, time.Millisecond, 0, time.Millisecond))

	_, now := g.Note(exchange(dbTime.Add(15*time.Second), 15*time.Second, 200*time.Millisecond, 0, 200*time.Millisecond))

	assert.Equal(t, clock.Reading{Offset: 15 * time.Second, Known: true}, now)
	assert.True(t, now.Off())
}

// A clock runs a little fast or slow, so a reading gets less sure as it ages,
// and a later one replaces it even when its exchange was slower: not after 15
// seconds, but after ten minutes.
func TestAReadingGivesWayToALaterOneAsItAges(t *testing.T) {
	const slower = 60 * time.Millisecond
	var g clock.Gauge
	g.Note(exchange(dbTime, 100*time.Millisecond, 10*time.Millisecond, 0, 10*time.Millisecond))

	_, soon := g.Note(exchange(dbTime.Add(15*time.Second), 105*time.Millisecond, slower/2, 0, slower/2))
	assert.Equal(t, 100*time.Millisecond, soon.Offset)

	_, late := g.Note(exchange(dbTime.Add(10*time.Minute), 105*time.Millisecond, slower/2, 0, slower/2))
	assert.Equal(t, 105*time.Millisecond, late.Offset)
}

// A moment on the worker's clock is told in continuo's server time: the
// database's clock, in whole milliseconds. While the offset is unknown, no
// moment can be told.
func TestAMomentIsToldInServerTimeOnceTheOffsetIsKnown(t *testing.T) {
	at := time.Date(2026, 12, 8, 11, 0, 0, 123_999_999, time.FixedZone("CET", 3600))

	got, ok := clock.Reading{Offset: 1500 * time.Millisecond, Known: true}.ServerTime(at)
	assert.True(t, ok)
	assert.Equal(t, time.Date(2026, 12, 8, 9, 59, 58, 623_000_000, time.UTC), got)

	got, ok = clock.Reading{}.ServerTime(at)
	assert.False(t, ok)
	assert.Zero(t, got)
}

// The clock is off past 10 seconds either way, not at 5.
func TestTheClockIsOffPastTenSeconds(t *testing.T) {
	for offset, off := range map[time.Duration]bool{
		5 * time.Second: false, -5 * time.Second: false, 10 * time.Second: false,
		15 * time.Second: true, -15 * time.Second: true,
	} {
		assert.Equal(t, off, clock.Reading{Offset: offset, Known: true}.Off(), "%s", offset)
	}
}

// The reading says how far the clock is off, and which way, in the words the
// refusal and the log carry.
func TestAReadingDescribesTheOffset(t *testing.T) {
	assert.Equal(t, "15s ahead of continuo's database clock", clock.Reading{Offset: 15 * time.Second, Known: true}.String())
	assert.Equal(t, "12.5s behind continuo's database clock", clock.Reading{Offset: -12500 * time.Millisecond, Known: true}.String())
	assert.Equal(t, "not measured yet", clock.Reading{}.String())
}
