package telemetry

import "time"

// clock tells the time as the machine's clock had it at origin, plus the time
// since. A machine can set its clock while the attempt runs, for example soon
// after it booted, and that moves none of the attempt's times.
type clock struct{ origin time.Time }

func (c clock) now() time.Time { return c.origin.Add(time.Since(c.origin)) }

// machineClock tells when another program of the pod wrote a line of its file.
// The program writes the time of the machine's clock into the line, and the
// machine can set that clock while the attempt runs.
type machineClock struct {
	// started is when mask started.
	started time.Time
	// set is how far the machine's clock was ahead of the attempt's when look was
	// last called, and looked is when that was, counted from started.
	set, looked time.Duration
}

// setBy is the unit in which look counts how far the clock was set. The two
// clocks run apart by much less while an attempt runs.
const setBy = 100 * time.Millisecond

// look notes how far the machine has set its clock: it reads wall when the
// attempt's clock reads now. Call it right before each read of what the program
// wrote. The function it returns turns the time written in a line of that read
// into the time since mask started.
func (c *machineClock) look(now, wall time.Time) func(written time.Time) time.Duration {
	last := *c
	c.set, c.looked = wall.Round(0).Sub(now.Round(0)).Round(setBy), now.Sub(c.started)
	this := *c
	// nearest is the time between the two looks that is nearest to at.
	nearest := func(at time.Duration) time.Duration { return min(max(at, last.looked), this.looked) }
	return func(written time.Time) time.Duration {
		after := written.Sub(this.started) - this.set
		if this.set == last.set {
			return after
		}
		// The machine set its clock since the last look. The program wrote the line
		// since then too, before the change or after it. The right one of the two
		// times lies between the looks, or a moment beside them.
		before := written.Sub(this.started) - last.set
		if (before - nearest(before)).Abs() < (after - nearest(after)).Abs() {
			return nearest(before)
		}
		return nearest(after)
	}
}
