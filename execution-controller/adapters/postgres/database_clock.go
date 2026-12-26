package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
)

// rowQuerier is the subset of *sqlx.DB the database clock uses.
type rowQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

type databaseClock struct{ db rowQuerier }

var _ ports.DatabaseClock = databaseClock{}

// NewDatabaseClock returns the ports.DatabaseClock of the Postgres db reaches.
// Pass it the pool, never a transaction, whose locks and commit are no part of
// a read.
func NewDatabaseClock(db rowQuerier) ports.DatabaseClock { return databaseClock{db: db} }

// Read implements ports.DatabaseClock, in a statement of its own.
func (c databaseClock) Read(ctx context.Context) (time.Time, error) {
	var at time.Time
	if err := c.db.QueryRowContext(ctx, `SELECT clock_timestamp()`).Scan(&at); err != nil {
		return time.Time{}, fmt.Errorf("read the database's clock: %w", err)
	}
	return at, nil
}
