//go:build integration

package postgres_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
)

// The database's clock keeps the contract its fake keeps
// (TestFakeDatabaseClock_KeepsTheContract).
func TestDatabaseClock_KeepsTheContract(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	portstest.RunDatabaseClockContract(t, func(*testing.T) (ports.DatabaseClock, func(time.Duration)) {
		return postgres.NewDatabaseClock(db), time.Sleep
	})
}
