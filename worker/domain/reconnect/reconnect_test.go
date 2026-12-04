package reconnect_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/domain/reconnect"
	"github.com/stretchr/testify/assert"
)

// The wait before a reconnect starts at 1 second and doubles up to 60
// seconds; a random part spreads it over the upper half of each step, so
// thousands of workers do not reconnect in the same second.
func TestDelay_DoublesFromOneSecondToSixtyWithARandomPart(t *testing.T) {
	steps := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second,
		32 * time.Second, 60 * time.Second, 60 * time.Second}
	for failures, step := range steps {
		low := reconnect.Delay(failures, func() float64 { return 0 })
		high := reconnect.Delay(failures, func() float64 { return 0.999999 })
		assert.Equal(t, step/2, low, "failures=%d", failures)
		assert.InDelta(t, float64(step), float64(high), float64(time.Millisecond), "failures=%d", failures)
	}
	assert.Equal(t, 30*time.Second, reconnect.Delay(1000, func() float64 { return 0 }), "a long outage stays at the cap")
}
