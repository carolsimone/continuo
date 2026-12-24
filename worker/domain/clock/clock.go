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

	"github.com/carolsimone/continuo/pkg/clockoffset"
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

// Gauge holds the surest Reading of the worker's clock
// (clockoffset.Estimate). The connector notes each exchange with
// execution-controller on it, and the attempt owner reads it before it acts on
// a Run and to tell an attempt's moments in server time; it is safe for
// concurrent use. Its zero value holds no reading.
type Gauge struct {
	mu       sync.Mutex
	database clockoffset.Estimate
}

// Note takes the reading of exchange x, and returns the reading held before
// and the one held now. clockoffset.Estimate says which of the two holds.
func (g *Gauge) Note(x Exchange) (was, now Reading) {
	g.mu.Lock()
	defer g.mu.Unlock()
	was = g.reading()
	g.database.Note(clockoffset.Exchange{Sent: x.WorkerSent, Received: x.ServerReceived, Answered: x.ServerSent, Got: x.WorkerReceived})
	return was, g.reading()
}

// Read returns the reading held.
func (g *Gauge) Read() Reading {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.reading()
}

// reading is the reading held: the estimate tells the database's clock less
// the worker's, and a Reading the worker's less the database's.
func (g *Gauge) reading() Reading {
	offset, known := g.database.Offset()
	return Reading{Offset: -offset, Known: known}
}

// Refusal is the text of the refusal of a Run while the clock reads r.
func Refusal(r Reading) string {
	return fmt.Sprintf("worker not ready: its clock is %s, more than %s off", r, workerprotocol.ClockOffsetLimit)
}
