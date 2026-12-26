package ports

import (
	"context"
	"time"
)

// DatabaseClock reads the clock of continuo's database, which is continuo's
// server time.
type DatabaseClock interface {
	// Read returns the database's time at a moment between the call and its
	// return. The read writes nothing and waits for no lock, so the two are one
	// round trip apart.
	Read(ctx context.Context) (time.Time, error)
}
