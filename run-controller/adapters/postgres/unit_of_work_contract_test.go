//go:build integration

package postgres_test

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/uowtest"
	"github.com/carolsimone/continuo/run-controller/adapters/postgres"
	ports "github.com/carolsimone/continuo/run-controller/service/ports"
)

// PostgresUnitOfWork holds the transaction rules every unit of work shares.
// The suite writes no row: each transaction it opens and commits is empty.
func TestPostgresUnitOfWork_HoldsTheTransactionContract(t *testing.T) {
	db := newTestDB(t)
	uowtest.RunTransactionContract(t, func(*testing.T) uowtest.UnitOfWork {
		return postgres.NewPostgresUnitOfWork(db, ports.SystemClock{}, discardLogger(), nil)
	})
}
