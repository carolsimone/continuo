package outbox_test

import (
	"context"
	"testing"

	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/outbox/outboxtest"
)

// storedOutbox is the repository the contract suite drives, bound to a
// transaction, with a way to read every row of the table in it.
type storedOutbox struct {
	outbox.Repository
	t  *testing.T
	tx *sqlx.Tx
}

func (s storedOutbox) Entries() []*outbox.Entry {
	s.t.Helper()
	entries, err := outbox.EntriesForTest(context.Background(), s.tx, testOutboxTable)
	require.NoError(s.t, err)
	return entries
}

// The Postgres repository holds the behaviour every outbox.Repository shares.
// Each test runs in a transaction that is rolled back, so it starts from the
// empty table dbForTest leaves and writes nothing another test sees.
func TestPostgresRepository_HoldsTheOutboxContract(t *testing.T) {
	db := dbForTest(t)
	outboxtest.RunRepositoryContract(t, func(t *testing.T) outboxtest.Store {
		tx, err := db.BeginTxx(context.Background(), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		return storedOutbox{Repository: outbox.NewPostgresRepository(tx, testOutboxTable, newTestLogger()), t: t, tx: tx}
	})
}
