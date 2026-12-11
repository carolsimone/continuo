//go:build integration

package postgres_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/pkg/uowtest"
)

// PostgresUnitOfWork holds the transaction rules every unit of work shares.
// The suite writes no row: each transaction it opens and commits is empty.
func TestPostgresUnitOfWork_HoldsTheTransactionContract(t *testing.T) {
	db, _ := setupPostgres(t)
	uowtest.RunTransactionContract(t, func(*testing.T) uowtest.UnitOfWork {
		return postgres.NewPostgresUnitOfWork(db, testLogger())
	})
}
