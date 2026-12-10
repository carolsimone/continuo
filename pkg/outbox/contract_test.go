package outbox_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/outbox/outboxtest"
)

// The Postgres repository holds the behaviour every outbox.Repository shares.
// Each test runs in a transaction that is rolled back, so it starts from the
// empty table dbForTest leaves and writes nothing another test sees.
func TestPostgresRepository_HoldsTheOutboxContract(t *testing.T) {
	db := dbForTest(t)
	outboxtest.RunRepositoryContract(t, func(t *testing.T) outbox.Repository {
		tx, err := db.BeginTxx(context.Background(), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		return outbox.NewPostgresRepository(tx, testOutboxTable, newTestLogger())
	})
}
