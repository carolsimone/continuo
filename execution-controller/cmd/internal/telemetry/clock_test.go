package telemetry

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// lookAt has clock look at at, counted from when mask started, while the
// machine's clock is ahead by ahead.
func lookAt(clock *machineClock, at, ahead time.Duration) sinceStart {
	return clock.look(clock.started.Add(at), clock.started.Add(at+ahead))
}

// dbt writes the times the machine's clock has. No test can set that clock, so
// each case gives what it reads. The machine sets it 5.5 seconds after mask
// started, between the looks at 5 and at 6 seconds.
func TestAWrittenTimeCountsFromTheStartThoughTheMachineSetsItsClock(t *testing.T) {
	t.Parallel()
	const ms = time.Millisecond
	started := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	for name, c := range map[string]struct {
		set time.Duration
		// off is how far off a time from close to the change can be. A small change
		// can leave it between the two looks.
		off time.Duration
	}{
		"not at all":      {0, 0},
		"5 seconds ahead": {5 * time.Second, 0},
		"5 seconds back":  {-5 * time.Second, 0},
		"an hour back":    {-time.Hour, 0},
		"300 ms ahead":    {300 * ms, 300 * ms},
		"300 ms back":     {-300 * ms, 300 * ms},
	} {
		clock := newMachineClock(started)
		// The two clocks also run apart by a little.
		look := func(at, apart time.Duration) func(time.Time) time.Duration {
			since := lookAt(&clock, at, apart)
			return func(read time.Time) time.Duration { return since(read, 0) }
		}

		at := look(5000*ms, 20*ms)
		assert.Equal(t, 1200*ms, at(started.Add(1200*ms)), name)

		at = look(6000*ms, c.set-20*ms)
		// dbt can write a line a little later than the time in it, so the look at 5
		// seconds can come between the two.
		assert.InDelta(t, 4990*ms, at(started.Add(4990*ms)), float64(c.off+10*ms), name)
		assert.InDelta(t, 5100*ms, at(started.Add(5100*ms)), float64(c.off), name)
		assert.InDelta(t, 5400*ms, at(started.Add(5400*ms)), float64(c.off), name)
		assert.Equal(t, 5600*ms, at(started.Add(5600*ms+c.set)), name)
		assert.Equal(t, 5900*ms, at(started.Add(5900*ms+c.set)), name)
		// dbt can write a line between the look and the read.
		assert.InDelta(t, 6002*ms, at(started.Add(6002*ms+c.set)), float64(c.off+2*ms), name)

		at = look(7000*ms, c.set+20*ms)
		assert.Equal(t, 6500*ms, at(started.Add(6500*ms+c.set)), name)
		assert.Equal(t, 5990*ms, at(started.Add(5990*ms+c.set)), name)
		assert.Equal(t, 7002*ms, at(started.Add(7002*ms+c.set)), name)
	}
}

// The machine can set its clock before the first look. A time that a program read
// before that still counts with the setting the clock had when mask started.
func TestAWrittenTimeCountsFromTheStartThoughTheClockWasSetBeforeTheFirstLook(t *testing.T) {
	t.Parallel()
	const ms = time.Millisecond
	started := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	for name, set := range map[string]time.Duration{"5 seconds ahead": 5 * time.Second, "an hour back": -time.Hour, "300 ms ahead": 300 * ms} {
		clock := newMachineClock(started)

		at := lookAt(&clock, 500*ms, set)

		assert.Equal(t, 200*ms, at(started.Add(200*ms), 0), name)
		assert.Equal(t, 450*ms, at(started.Add(450*ms+set), 0), name)

		// The Python runtime writes a query's end down once it has ended, here after 3 seconds.
		lookAt(&clock, 2500*ms, set)
		at = lookAt(&clock, 3500*ms, set)

		assert.Equal(t, 100*ms, at(started.Add(100*ms), 3*time.Second), name)
	}
}

// The Python runtime writes a query's end down a little after it ended, so a look
// can come between the two. Here both queries ended 5 ms before the look at 6 seconds,
// and the machine set its clock 5.5 seconds after mask started.
func TestAQueryKeepsItsTimeThoughALookComesBeforeItsLine(t *testing.T) {
	t.Parallel()
	const ms = time.Millisecond
	started := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock, set := newMachineClock(started), 300*ms
	lookAt(&clock, 5000*ms, 0)
	lookAt(&clock, 6000*ms, set)

	at := lookAt(&clock, 7000*ms, set)

	assert.Equal(t, 1995*ms, at(started.Add(1995*ms), 4000*ms))
	assert.InDelta(t, 5745*ms, at(started.Add(5745*ms+set), 250*ms), float64(5*ms))
}

// When the machine sets its clock twice between two looks, nobody knows the time
// in between. What was written then stays between the two looks.
func TestAWrittenTimeStaysBetweenTheLooksThatEncloseIt(t *testing.T) {
	t.Parallel()
	started := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newMachineClock(started)
	lookAt(&clock, 5*time.Second, 0)

	at := lookAt(&clock, 6*time.Second, 10*time.Second)

	assert.Equal(t, 6*time.Second, at(started.Add(time.Hour), 0))
	assert.Equal(t, 5*time.Second, at(started.Add(-time.Hour), 0))
}
