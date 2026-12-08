// Package reconnect decides how long a worker waits before it connects to
// execution-controller again.
package reconnect

import (
	"time"

	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

const (
	// First is the step of the first reconnect.
	First = time.Second
	// Max is the largest step; the step doubles from First up to it.
	Max = workerprotocol.ReconnectMaxWait
)

// Delay is the wait before the next connection after failures connections
// in a row failed (0 for the first reconnect after a connection that held):
// the step First doubled failures times, at most Max, of which the upper half
// is chosen at random. random returns a number in [0, 1).
func Delay(failures int, random func() float64) time.Duration {
	step := Max
	if failures < 7 {
		step = min(First<<failures, Max)
	}
	return step/2 + time.Duration(random()*float64(step/2))
}
