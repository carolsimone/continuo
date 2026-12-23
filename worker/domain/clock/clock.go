// Package clock tells how far the worker's clock is off continuo's database
// clock, which every heartbeat of execution-controller carries. That is the
// clock execution-controller judges a Run's start-by time on, so while the
// worker's clock is more than workerprotocol.ClockOffsetLimit off, the worker
// cannot judge a start-by time: it is not ready, and refuses every Run with
// clock_off, unless its customer paused it, which it names instead. The worker
// also tells the moments of an attempt it saw on its own clock in continuo's
// server time with it (Reading.ServerTime).
package clock

import (
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// Exchange is one message of the worker to execution-controller and the answer
// it got, the four times the Network Time Protocol (NTP) measures a clock
// with. How long execution-controller held the message before it answered does
// not matter.
type Exchange struct {
	// WorkerSent is when the message left the worker, on the worker's clock,
	// and ServerReceived when it reached execution-controller, on the
	// database's clock.
	WorkerSent     time.Time
	ServerReceived time.Time
	// ServerSent is when the answer left execution-controller, on the
	// database's clock, and WorkerReceived when it reached the worker, on the
	// worker's clock.
	ServerSent     time.Time
	WorkerReceived time.Time
}

// whole reports whether x holds all four times.
func (x Exchange) whole() bool {
	return !x.WorkerSent.IsZero() && !x.ServerReceived.IsZero() && !x.ServerSent.IsZero() && !x.WorkerReceived.IsZero()
}

// offset is the worker's clock minus the database's, taking both messages to
// have been on their way equally long. It is wrong by at most x's margin.
func (x Exchange) offset() time.Duration {
	return (x.WorkerSent.Sub(x.ServerReceived) + x.WorkerReceived.Sub(x.ServerSent)) / 2
}

// margin is half the time the two messages were on their way together, which
// is what offset is wrong by when one of them took all of it. A clock set
// while they were on their way can make that time negative, and offset wrong
// by as much.
func (x Exchange) margin() time.Duration {
	return (x.WorkerReceived.Sub(x.WorkerSent) - x.ServerSent.Sub(x.ServerReceived)).Abs() / 2
}

// Reading is the worker's clock minus the database's, by the surest of the
// worker's exchanges (Gauge): positive when the worker's clock is ahead. Known
// is false until it was measured once.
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

// ServerTime is at, a time on the worker's clock, in continuo's server time:
// on the database's clock, in whole milliseconds. It reports false while the
// offset is unknown. It is for showing people where an attempt's time went;
// nothing is decided by comparing such a time with another clock's.
func (r Reading) ServerTime(at time.Time) (time.Time, bool) {
	if !r.Known {
		return time.Time{}, false
	}
	return at.Add(-r.Offset).UTC().Truncate(time.Millisecond), true
}

// driftFraction bounds how much a clock gains or loses on another: one part in
// driftFraction, 0.1 ms a second.
const driftFraction = 10_000

// Gauge holds the surest Reading of the worker's clock. The connector notes
// each exchange with execution-controller on it, and the attempt owner reads
// it before it acts on a Run and to tell an attempt's moments in server time;
// it is safe for concurrent use. Its zero value holds no reading.
type Gauge struct {
	mu sync.Mutex
	r  Reading
	// margin is how far r could be wrong when it was taken, takenAt on the
	// worker's clock.
	margin  time.Duration
	takenAt time.Time
}

// Note takes the reading of exchange x, and returns the reading held before
// and the one held now. The reading held stays when it is the surer of the two
// and both can be true, so an exchange whose messages waited behind others
// does not move the offset. A reading gets less sure with its age, by what a
// clock can drift. Two readings that cannot both be true show that a clock was
// set: the later one holds. An exchange with a time missing changes nothing.
func (g *Gauge) Note(x Exchange) (was, now Reading) {
	g.mu.Lock()
	defer g.mu.Unlock()
	was = g.r
	if !x.whole() {
		return was, was
	}
	offset, margin := x.offset(), x.margin()
	if was.Known {
		held := g.margin + x.WorkerReceived.Sub(g.takenAt).Abs()/driftFraction
		bothCanBeTrue := (offset - was.Offset).Abs() <= held+margin
		if held < margin && bothCanBeTrue {
			return was, was
		}
	}
	g.r, g.margin, g.takenAt = Reading{Offset: offset, Known: true}, margin, x.WorkerReceived
	return was, g.r
}

// Read returns the reading held.
func (g *Gauge) Read() Reading {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.r
}

// Refusal is the text of the refusal of a Run while the clock reads r.
func Refusal(r Reading) string {
	return fmt.Sprintf("worker not ready: its clock is %s, more than %s off", r, workerprotocol.ClockOffsetLimit)
}
