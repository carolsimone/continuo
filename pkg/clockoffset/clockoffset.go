// Package clockoffset measures how far the clock of another program is off
// this program's own, as the Network Time Protocol (NTP) does: from the four
// times of one message and its answer.
package clockoffset

import "time"

// Exchange is one message this program sent to another, and the answer it got.
type Exchange struct {
	// Sent is when the message left this program, and Got when the answer
	// reached it, on this program's clock.
	Sent, Got time.Time
	// Received is when the message reached the other program, and Answered when
	// its answer left it, on the other program's clock. How long it held the
	// message in between does not matter.
	Received, Answered time.Time
}

// whole reports whether x holds all four times.
func (x Exchange) whole() bool {
	return !x.Sent.IsZero() && !x.Received.IsZero() && !x.Answered.IsZero() && !x.Got.IsZero()
}

// offset is the other program's clock less this one's, taking both messages to
// have been on their way equally long. It is wrong by at most x's margin.
func (x Exchange) offset() time.Duration {
	return (x.Received.Sub(x.Sent) + x.Answered.Sub(x.Got)) / 2
}

// margin is half the time the two messages were on their way together, which
// is what offset is wrong by when one of them took all of it. A clock set
// while they were on their way can make that time negative, and offset wrong
// by as much.
func (x Exchange) margin() time.Duration {
	return (x.Got.Sub(x.Sent) - x.Answered.Sub(x.Received)).Abs() / 2
}

// driftFraction bounds how much a clock gains or loses on another: one part in
// driftFraction, 0.1 ms a second.
const driftFraction = 10_000

// Estimate holds the surest reading of the other program's clock. Its zero
// value holds none. It is not safe for concurrent use.
type Estimate struct {
	offset time.Duration
	known  bool
	// margin is how far offset could be wrong when it was read, readAt on this
	// program's clock.
	margin time.Duration
	readAt time.Time
}

// Note takes the reading of exchange x. The reading held stays when it is the
// surer of the two and both can be true, so an exchange whose messages waited
// on their way does not move the offset. A reading gets less sure with its
// age, by what a clock can drift. Two readings that cannot both be true show
// that a clock was set: the later one holds. An exchange with a time missing
// changes nothing.
func (e *Estimate) Note(x Exchange) {
	if !x.whole() {
		return
	}
	offset, margin := x.offset(), x.margin()
	if e.known {
		held := e.margin + x.Got.Sub(e.readAt).Abs()/driftFraction
		bothCanBeTrue := (offset - e.offset).Abs() <= held+margin
		if held < margin && bothCanBeTrue {
			return
		}
	}
	*e = Estimate{offset: offset, known: true, margin: margin, readAt: x.Got}
}

// Offset returns the other program's clock less this program's, and false
// while it is unknown.
func (e *Estimate) Offset() (time.Duration, bool) { return e.offset, e.known }
