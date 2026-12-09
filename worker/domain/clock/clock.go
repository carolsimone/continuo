// Package clock tells how far the worker's clock is off continuo's database
// clock, which every heartbeat of execution-controller carries. That is the
// clock execution-controller judges a Run's start-by time on, so while the
// worker's clock is more than workerprotocol.ClockOffsetLimit off, the worker
// cannot judge a start-by time: it is not ready, and refuses every Run with
// clock_off.
package clock

import (
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// Check is the failed check the worker's check results name while its clock
// is off, beside its start-up checks: a clock that is off makes the worker
// not ready as a failed start-up check does.
const Check = "clock"

// Reading is the worker's clock minus the database's, as the last heartbeat
// showed it: positive when the worker's clock is ahead. Known is false until
// a heartbeat arrived.
type Reading struct {
	Offset time.Duration
	Known  bool
}

// Off reports whether the clock is more than workerprotocol.ClockOffsetLimit
// off, either way. An offset not measured yet is not off.
func (r Reading) Off() bool {
	return r.Known && (r.Offset > workerprotocol.ClockOffsetLimit || r.Offset < -workerprotocol.ClockOffsetLimit)
}

// String says how far the clock is off and which way.
func (r Reading) String() string {
	if !r.Known {
		return "not measured yet"
	}
	way, d := "ahead of", r.Offset
	if d < 0 {
		way, d = "behind", -d
	}
	return strconv.FormatFloat(d.Round(100*time.Millisecond).Seconds(), 'f', -1, 64) + "s " + way + " continuo's database clock"
}

// Gauge holds the latest Reading. The connector notes each heartbeat on it
// and the attempt owner reads it before it acts on a Run; it is safe for
// concurrent use. Its zero value holds no reading.
type Gauge struct {
	mu sync.Mutex
	r  Reading
}

// Note records the reading a heartbeat sent at dbTime shows on the worker's
// clock at local, and returns the reading before it and the new one.
func (g *Gauge) Note(dbTime, local time.Time) (was, now Reading) {
	g.mu.Lock()
	defer g.mu.Unlock()
	was, g.r = g.r, Reading{Offset: local.Sub(dbTime), Known: true}
	return was, g.r
}

// Read returns the latest reading.
func (g *Gauge) Read() Reading {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.r
}

// Refusal is the text of the refusal of a Run while the clock reads r.
func Refusal(r Reading) string {
	return fmt.Sprintf("worker not ready: its clock is %s, more than %s off", r, workerprotocol.ClockOffsetLimit)
}
