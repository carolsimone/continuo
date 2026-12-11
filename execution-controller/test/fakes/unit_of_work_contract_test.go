package fakes_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	"github.com/carolsimone/continuo/pkg/uowtest"
)

// The fake unit of work holds the transaction rules every unit of work shares,
// as PostgresUnitOfWork does (TestPostgresUnitOfWork_HoldsTheTransactionContract),
// so a handler test sees the functions AfterCommit registered run exactly when
// production would run them.
func TestFakeUnitOfWork_HoldsTheTransactionContract(t *testing.T) {
	uowtest.RunTransactionContract(t, func(*testing.T) uowtest.UnitOfWork {
		return &fakes.FakeUnitOfWork{}
	})
}
