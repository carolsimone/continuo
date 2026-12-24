package telemetry

import "time"

// clock tells the time as the machine's clock had it at origin, plus the time
// since. A machine can set its clock while the attempt runs, for example soon
// after it booted, and that moves none of the attempt's times.
type clock struct{ origin time.Time }

func (c clock) now() time.Time { return c.origin.Add(time.Since(c.origin)) }

// machineClock turns the times that another program of the pod writes into its
// files into times since mask started. The program takes them from the machine's
// clock, which the machine can set meanwhile.
type machineClock struct {
	// started is when mask started.
	started time.Time
	// set is how far the machine had set its clock by the last look, and looked
	// when that was, counted from started.
	set, looked time.Duration
}

// setBy is the unit in which look counts how far the clock was set. The two
// clocks run apart by much less while an attempt runs.
const setBy = 100 * time.Millisecond

// look looks at the machine's clock, which reads wall when the attempt's reads
// now. It comes right before each read of what the program wrote, and the
// function it returns turns the times in that.
func (c *machineClock) look(now, wall time.Time) func(written time.Time) time.Duration {
	last := *c
	c.set, c.looked = wall.Round(0).Sub(now.Round(0)).Round(setBy), now.Sub(c.started)
	this := *c
	between := func(at time.Duration) bool { return last.looked <= at && at <= this.looked }
	return func(written time.Time) time.Duration {
		at := written.Sub(this.started) - this.set
		if this.set == last.set || between(at) {
			return at
		}
		// The machine set its clock since the last look, and the program wrote this
		// since then too. It wrote it before the change when that puts the time
		// between the two looks.
		if before := written.Sub(this.started) - last.set; between(before) {
			return before
		}
		return min(max(at, last.looked), this.looked)
	}
}
