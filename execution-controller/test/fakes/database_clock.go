package fakes

import (
	"context"
	"sync"
	"time"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
)

// FakeDatabaseClock is a database's clock that stands still until Advance
// moves it. Its real counterpart is postgres.NewDatabaseClock, which keeps the
// same contract (portstest.RunDatabaseClockContract).
type FakeDatabaseClock struct {
	mu  sync.Mutex
	now time.Time
}

var _ ports.DatabaseClock = (*FakeDatabaseClock)(nil)

// NewFakeDatabaseClock returns a clock that stands at now.
func NewFakeDatabaseClock(now time.Time) *FakeDatabaseClock { return &FakeDatabaseClock{now: now} }

// Read implements ports.DatabaseClock.
func (c *FakeDatabaseClock) Read(ctx context.Context) (time.Time, error) {
	if err := ctx.Err(); err != nil {
		return time.Time{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now, nil
}

// Advance moves the clock on by d.
func (c *FakeDatabaseClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}
