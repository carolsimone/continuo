// Package uowtest holds the contract suite of the transaction rules every
// component's unit of work shares, so an in-memory fake unit of work and the
// Postgres one are held to the same rules by the same assertions.
package uowtest

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// UnitOfWork is the transaction part every component's unit of work has.
type UnitOfWork interface {
	Begin(ctx context.Context) error
	Commit() error
	Rollback() error
	AfterCommit(fn func())
}

// RunTransactionContract holds the unit of work newUoW builds to the
// transaction rules every unit of work shares. Each test gets a unit of work
// of its own from newUoW, with no transaction open.
func RunTransactionContract(t *testing.T, newUoW func(t *testing.T) UnitOfWork) {
	t.Helper()
	ctx := context.Background()
	// recorder returns the list the functions it builds append their name to
	// when they run.
	recorder := func() (*[]string, func(name string) func()) {
		ran := &[]string{}
		return ran, func(name string) func() { return func() { *ran = append(*ran, name) } }
	}

	t.Run("a commit runs the functions registered in its transaction, in order, once", func(t *testing.T) {
		u := newUoW(t)
		ran, fn := recorder()
		require.NoError(t, u.Begin(ctx))
		u.AfterCommit(fn("first"))
		u.AfterCommit(fn("second"))
		assert.Empty(t, *ran, "nothing runs before the commit")

		require.NoError(t, u.Commit())
		assert.Equal(t, []string{"first", "second"}, *ran)

		require.NoError(t, u.Begin(ctx))
		require.NoError(t, u.Commit())
		assert.Equal(t, []string{"first", "second"}, *ran, "the next commit runs none of them again")
	})

	t.Run("a rollback discards the functions registered in its transaction", func(t *testing.T) {
		u := newUoW(t)
		ran, fn := recorder()
		require.NoError(t, u.Begin(ctx))
		u.AfterCommit(fn("rolled back"))

		require.NoError(t, u.Rollback())
		require.NoError(t, u.Begin(ctx))
		require.NoError(t, u.Commit())

		assert.Empty(t, *ran)
	})

	t.Run("a begin discards the functions registered before it", func(t *testing.T) {
		u := newUoW(t)
		ran, fn := recorder()
		u.AfterCommit(fn("outside a transaction"))

		require.NoError(t, u.Begin(ctx))
		require.NoError(t, u.Commit())

		assert.Empty(t, *ran)
	})

	t.Run("a begin inside a transaction is an error and leaves the transaction open", func(t *testing.T) {
		u := newUoW(t)
		ran, fn := recorder()
		require.NoError(t, u.Begin(ctx))
		u.AfterCommit(fn("kept"))

		require.Error(t, u.Begin(ctx))

		require.NoError(t, u.Commit(), "the first transaction is still open")
		assert.Equal(t, []string{"kept"}, *ran)
	})

	t.Run("a commit with no transaction is an error", func(t *testing.T) {
		u := newUoW(t)
		require.Error(t, u.Commit())

		require.NoError(t, u.Begin(ctx))
		require.NoError(t, u.Commit())
		require.Error(t, u.Commit(), "a committed transaction is not committed twice")
	})

	t.Run("a rollback with no transaction does nothing", func(t *testing.T) {
		u := newUoW(t)
		require.NoError(t, u.Rollback())

		require.NoError(t, u.Begin(ctx))
		require.NoError(t, u.Commit())
		require.NoError(t, u.Rollback(), "a rollback after the commit, as a deferred one runs, does nothing")
	})

	t.Run("a rolled-back transaction leaves the unit of work ready for the next", func(t *testing.T) {
		u := newUoW(t)
		ran, fn := recorder()
		require.NoError(t, u.Begin(ctx))
		require.NoError(t, u.Rollback())

		require.NoError(t, u.Begin(ctx))
		u.AfterCommit(fn("next"))
		require.NoError(t, u.Commit())

		assert.Equal(t, []string{"next"}, *ran)
	})
}
