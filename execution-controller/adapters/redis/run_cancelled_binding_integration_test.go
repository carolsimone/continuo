//go:build integration

package redis_test

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	ecredis "github.com/carolsimone/continuo/execution-controller/adapters/redis"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/handlers"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type noStopMetrics struct{}

func (noStopMetrics) AttemptStopped() {}

// countedStops is a ports.StopMetrics that counts the attempts reported
// stopped.
type countedStops struct{ stopped int }

func (c *countedStops) AttemptStopped() { c.stopped++ }

// countedNotifications counts the workers told of a new intent.
type countedNotifications struct{ told int }

func (c *countedNotifications) Notify(context.Context, workerconn.Identity) error {
	c.told++
	return nil
}

// runCancelledMessage is one run.cancelled:v1 entry of runID, as a new outbox
// row of run-controller.
func runCancelledMessage(t *testing.T, id string, runID uuid.UUID, attempts ...pkgevents.CancelledAttempt) goredis.XMessage {
	t.Helper()
	outboxID := uuid.New()
	fields, err := pkgevents.RunCancelledFields(outboxID.String(), "default", "run-controller", nowUTC(),
		pkgevents.RunCancelled{RunID: runID.String(), CancelledBy: "alice", Reason: "wrong window", Attempts: attempts})
	require.NoError(t, err)
	values := map[string]any{"outbox_entry_id": outboxID.String()}
	for k, v := range fields {
		values[k] = v
	}
	return goredis.XMessage{ID: id, Values: values}
}

// The binding applies the cancel in one transaction under the message's
// dedup row: the run is fenced, a started attempt of the worker moves to
// terminating and is named in the worker's StopRun, of which every instance
// is told once the transaction commits, and a named attempt it never
// received, of a tenant with no worker, is stored stopped under the dedup
// row. A duplicate delivery commits nothing new and tells no one.
func TestRunCancelledBinding_AppliesTheCancelOnceUnderItsDedupRow(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	logger := testDispatchLogger()
	runID := uuid.New()
	cmd := command.DeployTask{TenantID: "default", TaskID: uuid.NewString(), RunID: runID.String(), ScheduleName: "daily",
		ProjectName: "dbt", SchemaName: "public", TableName: "orders", JobName: "dbt-public-orders-" + runID.String()[:8],
		NodeType: "dbt-model", ImageTag: "sha-abc", Operation: "run", TimeoutSeconds: 3600}
	repo := postgres.NewDeploymentsRepository(db, logger)
	d := model.NewDeployment(cmd, nil, time.Now().Add(-time.Minute))
	_, err := repo.AddAttempt(ctx, d)
	require.NoError(t, err)
	require.NoError(t, d.Reserve())
	require.NoError(t, handToWorker(d, time.Now().Add(-30*time.Second)))
	require.NoError(t, repo.Save(ctx, d))
	notified := &countedNotifications{}
	newUoW := func() uow.UnitOfWork { return postgres.NewPostgresUnitOfWork(db, logger) }
	bind := ecredis.NewRunCancelledBinding(newUoW, handlers.NewRunCancelledHandler(noStopMetrics{}, logger, notified, testStartTimeout), logger)
	unseen := pkgevents.CancelledAttempt{TaskID: uuid.NewString(), Attempt: 0, JobName: "dbt-public-items-" + runID.String()[:8]}
	msg := runCancelledMessage(t, msgID(1), runID, unseen)

	require.NoError(t, bind(ctx, msg))
	require.NoError(t, bind(ctx, msg))

	got, found, err := repo.LoadByTaskAttempt(ctx, cmd.TaskID, 0)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, model.StatusTerminating, got.Status())
	assert.Equal(t, 1, countRows(t, db, `SELECT count(*) FROM worker_intents
		WHERE kind = 'stop_run' AND run_id = $1 AND $2 = ANY(attempts)`, runID, d.ID()), "one StopRun names the attempt")
	assert.Equal(t, 1, notified.told, "every instance is told of the StopRun once, after the commit")
	assert.Equal(t, 1, countRows(t, db, `SELECT count(*) FROM cancelled_runs WHERE run_id = $1`, runID))
	assert.Equal(t, "completed", dedupState(t, db, streams.RunCancelledV1))
	assert.Equal(t, 1, countRows(t, db, `SELECT count(*) FROM deployments d JOIN message_processing m
		ON m.id = d.message_processing_id WHERE d.task_id = $1 AND d.outcome = 'stopped'`, unseen.TaskID))
}

// A cancel that cannot be read is permanent: it is dead-lettered, and nothing
// is fenced.
func TestRunCancelledBinding_AnUnreadableCancelIsPermanent(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	logger := testDispatchLogger()
	newUoW := func() uow.UnitOfWork { return postgres.NewPostgresUnitOfWork(db, logger) }
	bind := ecredis.NewRunCancelledBinding(newUoW, handlers.NewRunCancelledHandler(noStopMetrics{}, logger, nil, testStartTimeout), logger)
	msg := runCancelledMessage(t, msgID(1), uuid.New())
	msg.Values["payload"] = `{"run_id":"not-a-uuid"}`

	err := bind(context.Background(), msg)

	require.ErrorIs(t, err, pkgevents.ErrPermanent)
	assert.Zero(t, countRows(t, db, `SELECT count(*) FROM cancelled_runs`))
}
