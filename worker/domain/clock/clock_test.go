package clock_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/domain/clock"
	"github.com/stretchr/testify/assert"
)

var dbTime = time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)

// A heartbeat's database time against the worker's own clock gives the
// offset: positive when the worker's clock is ahead. Before any heartbeat the
// offset is unknown, and an unknown offset is not off.
func TestAHeartbeatGivesTheWorkersClockOffset(t *testing.T) {
	var g clock.Gauge
	assert.Equal(t, clock.Reading{}, g.Read())
	assert.False(t, g.Read().Off())

	was, now := g.Note(dbTime, dbTime.Add(15*time.Second))

	assert.Equal(t, clock.Reading{}, was)
	assert.Equal(t, clock.Reading{Offset: 15 * time.Second, Known: true}, now)
	assert.Equal(t, now, g.Read())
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
