//go:build integration

package failedlogerasure_test

import (
	"context"
	"database/sql"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	pkgdb "github.com/carolsimone/continuo/pkg/db"
	"github.com/carolsimone/continuo/run-controller/adapters/postgres"
	"github.com/carolsimone/continuo/run-controller/domain/failuretext"
	"github.com/carolsimone/continuo/run-controller/service/failedlogerasure"
	"github.com/carolsimone/continuo/run-controller/service/ports"
	"github.com/carolsimone/continuo/run-controller/service/uow"
)

// pgFixture is the failed-log erasure service over a real run-controller database, with
// two tenants no other test uses, acme and globex; their runs, and with them
// their tasks and attempts, are deleted when the test ends.
type pgFixture struct {
	db           *sqlx.DB
	acme, globex string
	svc          *failedlogerasure.Service
}

func newPGFixture(t *testing.T, batchSize int) *pgFixture {
	t.Helper()
	db, err := pkgdb.Open(context.Background(), pkgconfig.LoadPostgres(&pkgconfig.Validator{}), pkgconfig.PoolConfig{MaxOpenConns: 10, MaxIdleConns: 2})
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	suffix := uuid.NewString()[:8]
	f := &pgFixture{db: db, acme: "acme-" + suffix, globex: "globex-" + suffix}
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM runs WHERE tenant_id = $1 OR tenant_id = $2`, f.acme, f.globex)
	})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	f.svc = failedlogerasure.New(func() uow.UnitOfWork {
		return postgres.NewPostgresUnitOfWork(db, ports.SystemClock{}, logger, nil)
	}, batchSize, logger)
	return f
}

// run stores a run of tenant in status and returns its id.
func (f *pgFixture) run(t *testing.T, tenant, status string) uuid.UUID {
	t.Helper()
	id := uuid.New()
	_, err := f.db.Exec(`
		INSERT INTO runs (tenant_id, run_id, schedule_name, status, created_at)
		VALUES ($1, $2, $3, $4, $5)`, tenant, id, "failed-log erasure-"+id.String()[:8], status, time.Now())
	require.NoError(t, err)
	return id
}

// attempt stores attempt n of task taskID (created when absent) in tenant's
// run runID, in status, holding a whole failure text when withText is set.
func (f *pgFixture) attempt(t *testing.T, tenant string, runID, taskID uuid.UUID, n int, status string, withText bool) failuretext.AttemptRef {
	t.Helper()
	_, err := f.db.Exec(`
		INSERT INTO tasks (tenant_id, task_id, run_id, project_name, schema_name, table_name, job_name, status, max_retries)
		VALUES ($1, $2, $3, 'svc', 'sch', 'tbl', 'job', 'failed', 3)
		ON CONFLICT (tenant_id, task_id) DO NOTHING`, tenant, taskID, runID)
	require.NoError(t, err)
	var message, logKey, results *string
	if withText {
		m, l, r := "duplicate key for bob@example.com", "failed-logs/"+taskID.String(), "s3://results/"+taskID.String()
		message, logKey, results = &m, &l, &r
	}
	_, err = f.db.Exec(`
		INSERT INTO task_attempts (tenant_id, task_id, attempt, job_name, status, failure_class, failure_reason,
		                           error_message, log_s3_key, run_results_uri, dispatched_at)
		VALUES ($1, $2, $3, 'job', $4, 'task', 'dbt_error', $5, $6, $7, $8)`,
		tenant, taskID, n, status, message, logKey, results, time.Now())
	require.NoError(t, err)
	return failuretext.AttemptRef{TaskID: taskID, Attempt: int32(n)}
}

// storedAttempt is what a test reads back of an attempt row.
type storedAttempt struct {
	Status        string         `db:"status"`
	FailureClass  sql.NullString `db:"failure_class"`
	FailureReason sql.NullString `db:"failure_reason"`
	Message       sql.NullString `db:"error_message"`
	LogKey        sql.NullString `db:"log_s3_key"`
	Results       sql.NullString `db:"run_results_uri"`
}

func (s storedAttempt) holdsText() bool { return s.Message.Valid || s.LogKey.Valid || s.Results.Valid }

func (f *pgFixture) read(t *testing.T, tenant string, ref failuretext.AttemptRef) storedAttempt {
	t.Helper()
	var row storedAttempt
	require.NoError(t, f.db.Get(&row, `
		SELECT status, failure_class, failure_reason, error_message, log_s3_key, run_results_uri
		FROM task_attempts WHERE tenant_id = $1 AND task_id = $2 AND attempt = $3`, tenant, ref.TaskID, ref.Attempt))
	return row
}

func TestEraseTenant_Postgres_BlanksAcmesAttemptsAndKeepsGlobexs(t *testing.T) {
	f := newPGFixture(t, 2)
	acmeRun, globexRun := f.run(t, f.acme, "failed"), f.run(t, f.globex, "failed")
	var acmeAttempts []failuretext.AttemptRef
	for range 5 {
		acmeAttempts = append(acmeAttempts, f.attempt(t, f.acme, acmeRun, uuid.New(), 0, "failed", true))
	}
	clean := f.attempt(t, f.acme, acmeRun, uuid.New(), 0, "succeeded", false)
	theirs := f.attempt(t, f.globex, globexRun, uuid.New(), 0, "failed", true)

	dry, err := f.svc.EraseTenant(context.Background(), failedlogerasure.TenantRequest{TenantID: f.acme, Reason: reason, DryRun: true})
	require.NoError(t, err)
	assert.Equal(t, int64(5), dry.FailureMessages)
	assert.True(t, f.read(t, f.acme, acmeAttempts[0]).holdsText(), "a dry run changes nothing")

	res, err := f.svc.EraseTenant(context.Background(), failedlogerasure.TenantRequest{TenantID: f.acme, Reason: reason, By: admin})

	require.NoError(t, err)
	assert.Equal(t, int64(5), res.FailureMessages)
	for _, ref := range append(acmeAttempts, clean) {
		got := f.read(t, f.acme, ref)
		assert.False(t, got.holdsText(), "acme's attempt %s still holds failure text", ref)
	}
	kept := f.read(t, f.acme, acmeAttempts[0])
	assert.Equal(t, "failed", kept.Status, "the failed-log erasure keeps the attempt's status")
	assert.Equal(t, "task", kept.FailureClass.String, "and its failure class")
	assert.Equal(t, "dbt_error", kept.FailureReason.String, "and its failure reason")
	assert.True(t, f.read(t, f.globex, theirs).holdsText(), "globex's attempt keeps its failure text")

	again, err := f.svc.EraseTenant(context.Background(), failedlogerasure.TenantRequest{TenantID: f.acme, Reason: reason, By: admin})
	require.NoError(t, err)
	assert.Zero(t, again.FailureMessages)
}

func TestEraseTenant_Postgres_IsRefusedWhileARunOfTheTenantHasNotEnded(t *testing.T) {
	f := newPGFixture(t, failedlogerasure.DefaultBatchSize)
	ended := f.attempt(t, f.acme, f.run(t, f.acme, "failed"), uuid.New(), 0, "failed", true)
	open := f.run(t, f.acme, "cancelling")

	_, err := f.svc.EraseTenant(context.Background(), failedlogerasure.TenantRequest{TenantID: f.acme, Reason: reason})

	require.ErrorIs(t, err, failuretext.ErrNotEnded)
	assert.Contains(t, err.Error(), open.String())
	assert.True(t, f.read(t, f.acme, ended).holdsText())
}

func TestEraseAttempts_Postgres_BlanksOnlyTheNamedAttemptOfAcme(t *testing.T) {
	f := newPGFixture(t, failedlogerasure.DefaultBatchSize)
	acmeRun, globexRun := f.run(t, f.acme, "failed"), f.run(t, f.globex, "failed")
	task := uuid.New()
	earlier := f.attempt(t, f.acme, acmeRun, task, 2, "failed", true)
	named := f.attempt(t, f.acme, acmeRun, task, 3, "failed", true)
	other := f.attempt(t, f.acme, acmeRun, uuid.New(), 3, "failed", true)
	theirs := f.attempt(t, f.globex, globexRun, task, 3, "failed", true)

	res, err := f.svc.EraseAttempts(context.Background(), failedlogerasure.AttemptsRequest{
		TenantID: f.acme, Attempts: []failuretext.AttemptRef{named, {TaskID: uuid.New(), Attempt: 0}}, Reason: reason, By: admin,
	})

	require.NoError(t, err)
	assert.Equal(t, int64(1), res.FailureMessages)
	assert.False(t, f.read(t, f.acme, named).holdsText())
	assert.True(t, f.read(t, f.acme, earlier).holdsText(), "another attempt of the task keeps its text")
	assert.True(t, f.read(t, f.acme, other).holdsText(), "another task's attempt 3 keeps its text")
	assert.True(t, f.read(t, f.globex, theirs).holdsText(), "globex's attempt with the same task id and number keeps its text")
}

func TestEraseAttempts_Postgres_IsRefusedWhileANamedAttemptHasNotEnded(t *testing.T) {
	f := newPGFixture(t, failedlogerasure.DefaultBatchSize)
	runID := f.run(t, f.acme, "running")
	task := uuid.New()
	ended := f.attempt(t, f.acme, runID, task, 0, "failed", true)
	open := f.attempt(t, f.acme, runID, task, 1, "running", false)

	_, err := f.svc.EraseAttempts(context.Background(), failedlogerasure.AttemptsRequest{
		TenantID: f.acme, Attempts: []failuretext.AttemptRef{ended, open}, Reason: reason,
	})

	require.ErrorIs(t, err, failuretext.ErrNotEnded)
	assert.Contains(t, err.Error(), open.String()+" (running)")
	assert.True(t, f.read(t, f.acme, ended).holdsText())
}
