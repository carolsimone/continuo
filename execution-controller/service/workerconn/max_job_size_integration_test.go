//go:build integration

package workerconn_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/adapters/publisher"
	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/execution-controller/service/workerconn"
	ectest "github.com/carolsimone/continuo/execution-controller/test"
	"github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// maxJobSizesOn returns the MaxJobSizes of instance ec-1 on the real
// execution-controller Postgres.
func maxJobSizesOn(db *sqlx.DB) *workerconn.MaxJobSizes {
	return workerconn.NewMaxJobSizes(func() uow.UnitOfWork { return postgres.NewPostgresUnitOfWork(db, quiet()) }, "ec-1")
}

// storedMaxJobSize is what worker_connections holds of the maximum Job size a
// worker told.
type storedMaxJobSize struct {
	Sizes  sql.NullString `db:"max_job_sizes"`
	ToldAt sql.NullTime   `db:"max_job_sizes_told_at"`
}

func readMaxJobSize(t *testing.T, db *sqlx.DB, id domain.Identity) storedMaxJobSize {
	t.Helper()
	var got storedMaxJobSize
	require.NoError(t, db.Get(&got, `SELECT max_job_sizes, max_job_sizes_told_at FROM worker_connections WHERE tenant_id = $1 AND worker_id = $2`,
		id.TenantID, id.WorkerID))
	return got
}

// toldEvent is one entry of worker.max_job_size.told:v1 with its tenant.
type toldEvent struct {
	tenant string
	pkgevents.MaxJobSizeTold
}

// toldEvents are the entries the outbox holds for worker.max_job_size.told:v1,
// the oldest first, as the publisher renders them.
func toldEvents(t *testing.T, db *sqlx.DB) []toldEvent {
	t.Helper()
	rows, err := outbox.NewPostgresRepository(db, postgres.OutboxTable, quiet()).GetPendingBatch(context.Background(), 100)
	require.NoError(t, err)
	var out []toldEvent
	for _, row := range rows {
		require.Equal(t, streams.WorkerMaxJobSizeToldV1, row.StreamName)
		values, err := publisher.NewOutboxPublisher(nil, quiet()).Render(row)
		require.NoError(t, err)
		fields, err := outbox.StringifyFields(values)
		require.NoError(t, err)
		env, told, err := pkgevents.DecodeMaxJobSizeTold(fields)
		require.NoError(t, err)
		out = append(out, toldEvent{tenant: env.TenantID, MaxJobSizeTold: told})
	}
	return out
}

// The maximum Job size a worker told is stored on its row with the database's
// time and published under its tenant with the same time, in one transaction;
// a later one replaces it, with a later time.
func TestTheMaximumJobSizeAWorkerToldIsStoredAndPublished(t *testing.T) {
	db, cleanup := ectest.SetupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	s := sessionsOn(db)
	conn, _, err := s.Open(ctx, acme, helloOf(acme), "")
	require.NoError(t, err)
	_, _, err = s.Open(ctx, globex, helloOf(globex), "")
	require.NoError(t, err)
	assert.False(t, readMaxJobSize(t, db, acme).ToldAt.Valid, "a worker that told none has none")
	sizes := maxJobSizesOn(db)
	first := model.MaxJobSizes{Default: model.JobAmounts{MemoryBytes: 8 << 30, CPUMillicores: 4000}}
	raised := model.MaxJobSizes{Default: first.Default, Projects: map[string]model.JobAmounts{"ml": {MemoryBytes: 64 << 30}}}

	require.NoError(t, sizes.Told(ctx, conn.Lease, first))
	stored := readMaxJobSize(t, db, acme)
	require.NoError(t, sizes.Told(ctx, conn.Lease, raised))
	restored := readMaxJobSize(t, db, acme)

	assert.JSONEq(t, `{"default": {"memory_bytes": 8589934592, "cpu_millicores": 4000}}`, stored.Sizes.String)
	assert.JSONEq(t, `{"default": {"memory_bytes": 8589934592, "cpu_millicores": 4000}, "projects": {"ml": {"memory_bytes": 68719476736}}}`,
		restored.Sizes.String)
	assert.WithinDuration(t, time.Now(), stored.ToldAt.Time, time.Minute)
	assert.True(t, restored.ToldAt.Time.After(stored.ToldAt.Time))
	assert.Equal(t, []toldEvent{
		{"acme", pkgevents.MaxJobSizeTold{ToldAt: stored.ToldAt.Time.UTC(), MaxJobSizes: first}},
		{"acme", pkgevents.MaxJobSizeTold{ToldAt: restored.ToldAt.Time.UTC(), MaxJobSizes: raised}},
	}, toldEvents(t, db))
	assert.False(t, readMaxJobSize(t, db, globex).Sizes.Valid, "another tenant's worker keeps its own")
}

// A connection that lost the worker's lease to a newer one tells nothing any
// more: the newer connection's maximum Job size stays, and nothing is
// published.
func TestAConnectionThatLostTheLeaseTellsNoMaximumJobSize(t *testing.T) {
	db, cleanup := ectest.SetupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	s := sessionsOn(db)
	older, _, err := s.Open(ctx, acme, helloOf(acme), "")
	require.NoError(t, err)
	_, _, err = s.Open(ctx, acme, helloOf(acme), "")
	require.NoError(t, err)

	require.NoError(t, maxJobSizesOn(db).Told(ctx, older.Lease, model.MaxJobSizes{Default: model.JobAmounts{MemoryBytes: 1 << 30}}))

	assert.False(t, readMaxJobSize(t, db, acme).Sizes.Valid)
	assert.Empty(t, toldEvents(t, db))
}
