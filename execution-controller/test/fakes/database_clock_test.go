package fakes_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
)

// The fake keeps the contract the database's clock keeps
// (TestDatabaseClock_KeepsTheContract).
func TestFakeDatabaseClock_KeepsTheContract(t *testing.T) {
	portstest.RunDatabaseClockContract(t, func(*testing.T) (ports.DatabaseClock, func(time.Duration)) {
		clock := fakes.NewFakeDatabaseClock(time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC))
		return clock, clock.Advance
	})
}
