package outbox_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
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
	var rows []struct {
		ID                  uuid.UUID  `db:"id"`
		MessageProcessingID *uuid.UUID `db:"message_processing_id"`
		AggregateType       string     `db:"aggregate_type"`
		AggregateID         uuid.UUID  `db:"aggregate_id"`
		EventType           string     `db:"event_type"`
		Payload             []byte     `db:"payload"`
		StreamName          string     `db:"stream_name"`
		Status              string     `db:"status"`
		RetryCount          int        `db:"retry_count"`
		CreatedAt           time.Time  `db:"created_at"`
		ProcessedAt         *time.Time `db:"processed_at"`
		ErrorMessage        *string    `db:"error_message"`
		NextAttemptAt       *time.Time `db:"next_attempt_at"`
	}
	require.NoError(s.t, s.tx.Select(&rows, `
		SELECT id, message_processing_id, aggregate_type, aggregate_id, event_type, payload, stream_name,
		       status, retry_count, created_at, processed_at, error_message, next_attempt_at
		FROM `+testOutboxTable+` ORDER BY created_at, id`))
	out := make([]*outbox.Entry, 0, len(rows))
	for _, r := range rows {
		out = append(out, &outbox.Entry{
			ID: r.ID, MessageProcessingID: r.MessageProcessingID, AggregateType: r.AggregateType, AggregateID: r.AggregateID,
			EventType: r.EventType, Payload: r.Payload, StreamName: r.StreamName, Status: r.Status, RetryCount: r.RetryCount,
			CreatedAt: r.CreatedAt, ProcessedAt: r.ProcessedAt, ErrorMessage: r.ErrorMessage, NextAttemptAt: r.NextAttemptAt,
		})
	}
	return out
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
