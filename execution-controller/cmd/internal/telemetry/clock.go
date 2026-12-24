package telemetry

import (
	"math"
	"time"
)

// clock tells the time as the machine's clock had it at origin, plus the time
// since. A machine can set its clock while the attempt runs, for example soon
// after it booted, and that moves none of the attempt's times.
type clock struct{ origin time.Time }

func (c clock) now() time.Time { return c.origin.Add(time.Since(c.origin)) }

// sinceStart turns a time in a line of another program's file into the time
// since mask started. read is what the machine's clock told the program, and
// took how much later it wrote the line.
type sinceStart func(read time.Time, took time.Duration) time.Duration

// machineClock makes a sinceStart for each read of such a file. The machine can
// set its clock while the attempt runs.
type machineClock struct {
	// started is when mask started, and looked when look was last called, counted
	// from started.
	started time.Time
	looked  time.Duration
	// settings are the ones the clock had, the oldest first. The first one is that
	// of mask's start.
	settings []setting
}

func newMachineClock(started time.Time) machineClock {
	return machineClock{started: started, settings: []setting{{until: noEnd}}}
}

// setting is how far the machine's clock was ahead of the attempt's until the
// machine set it again.
type setting struct {
	ahead time.Duration
	// The clock had the setting at no time before since and at none after until.
	// The machine sets its clock between two looks. So since is the look before the
	// one that found the setting, and until the one that found the next setting.
	since, until time.Duration
}

// noEnd is the until of the newest setting: no look has found a next one yet.
const noEnd = math.MaxInt64

// setBy is the unit in which look counts how far the clock was set. The two
// clocks run apart by much less while an attempt runs.
const setBy = 100 * time.Millisecond

// look notes how far the machine has set its clock: it reads wall when the
// attempt's clock reads now. Call it right before each read of what the program
// wrote. What it returns is for the lines of that read.
func (c *machineClock) look(now, wall time.Time) sinceStart {
	last, this := c.looked, now.Sub(c.started)
	c.looked = this
	ahead := wall.Round(0).Sub(now.Round(0)).Round(setBy)
	if newest := &c.settings[len(c.settings)-1]; newest.ahead != ahead {
		newest.until = this
		c.settings = append(c.settings, setting{ahead: ahead, since: last, until: noEnd})
	}
	return func(read time.Time, took time.Duration) time.Duration {
		// The program wrote the line since the last look. So it read the clock
		// between from and to, or a moment beside them. The settings the clock can
		// have had then are the ones that are left here.
		from, to := last-took, this-took
		settings := c.settings
		for len(settings) > 1 && settings[0].until <= from {
			settings = settings[1:]
		}
		for len(settings) > 1 && settings[len(settings)-1].since >= to {
			settings = settings[:len(settings)-1]
		}
		// under is the time that read stands for if the clock had the setting s.
		under := func(s setting) time.Duration { return read.Sub(c.started) - s.ahead }
		if len(settings) == 1 {
			return under(settings[0])
		}
		// The machine set its clock at about that time. With the setting s the time can
		// only lie between from and to, and between since and until. possible is the time
		// there that is nearest to under, and off how far the two are apart. The right
		// setting is the one for which they are the least far apart, and the newer one
		// when two are equally near.
		possible := func(s setting) time.Duration { return min(max(under(s), from, s.since), to, s.until) }
		off := func(s setting) time.Duration { return (under(s) - possible(s)).Abs() }
		right := settings[0]
		for _, s := range settings[1:] {
			if off(s) <= off(right) {
				right = s
			}
		}
		return possible(right)
	}
}
