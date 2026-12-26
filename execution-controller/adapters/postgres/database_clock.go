package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/jmoiron/sqlx"
)

type databaseClock struct{ db *sqlx.DB }

var _ ports.DatabaseClock = databaseClock{}

// NewDatabaseClock returns the ports.DatabaseClock of the Postgres db reaches.
func NewDatabaseClock(db *sqlx.DB) ports.DatabaseClock { return databaseClock{db: db} }

// Read implements ports.DatabaseClock, in a statement of its own.
func (c databaseClock) Read(ctx context.Context) (time.Time, error) {
	var at time.Time
	if err := c.db.QueryRowContext(ctx, `SELECT clock_timestamp()`).Scan(&at); err != nil {
		return time.Time{}, fmt.Errorf("read the database's clock: %w", err)
	}
	return at, nil
}
