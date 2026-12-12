//go:build integration

package workerreports_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// earlierAttempt stores an attempt of tenant's dbt model, with a 60-second
// timeout, that an execution-controller of an earlier version started itself:
// of status, its Job created a minute ago, and no worker holding it.
func (f *fixture) earlierAttempt(t *testing.T, tenant string, status model.Status) *model.Deployment {
	t.Helper()
	d := model.NewDeployment(command.DeployTask{TenantID: tenant, TaskID: uuid.NewString(), RunID: uuid.NewString(),
		ScheduleName: "daily", ProjectName: "sales", SchemaName: "analytics", TableName: "fct_orders",
		JobName: "dbt-fct-orders-" + uuid.NewString()[:8], NodeType: "dbt-model", ImageTag: "v1", Attempt: 1,
		TimeoutSeconds: 60}, nil, time.Now())
	require.NoError(t, postgres.NewDeploymentsRepository(f.db, logger()).Add(context.Background(), d))
	_, err := f.db.Exec(`UPDATE deployments SET status = $2, deployed_at = now() - interval '1 minute' WHERE id = $1`, d.ID(), string(status))
	require.NoError(t, err)
	return d
}

type intentOf struct {
	Kind   string `db:"kind"`
	Worker string `db:"worker_id"`
}

func (f *fixture) intentsOf(t *testing.T, id uuid.UUID) []intentOf {
	t.Helper()
	var out []intentOf
	require.NoError(t, f.db.Select(&out, `SELECT kind, worker_id FROM worker_intents WHERE deployment_id = $1 ORDER BY id`, id))
	return out
}

// After an upgrade, every attempt an execution-controller of an earlier
// version started itself (starting, running or terminating, with no worker)
// is claimed from its tenant's worker: it is handed to that worker, as an
// attempt whose Claim the worker has not answered yet, its start-by time the
// claim's moment, with a Claim of it,
// and a terminating one with a Stop after its Claim, since its run was
// cancelled. An attempt of a tenant with no worker waits for one, and an
// attempt that awaits its launch or that a worker holds is left alone.
func TestClaimEarlierAttempts_ClaimsEveryStartedAttemptNoWorkerHolds(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	running := f.earlierAttempt(t, acme.TenantID, model.StatusRunning)
	starting := f.earlierAttempt(t, acme.TenantID, model.StatusStarting)
	terminating := f.earlierAttempt(t, acme.TenantID, model.StatusTerminating)
	noWorker := f.earlierAttempt(t, "globex", model.StatusRunning)
	pending := f.earlierAttempt(t, acme.TenantID, model.StatusPending)
	onWorker := f.handed(t)

	claimedAt := time.Date(2026, 12, 12, 9, 0, 0, 0, time.UTC)
	f.svc.SetNow(func() time.Time { return claimedAt })
	claimed, err := f.svc.ClaimEarlierAttempts(ctx)

	require.NoError(t, err)
	assert.Equal(t, 3, claimed)
	for status, d := range map[model.Status]*model.Deployment{model.StatusRunning: running, model.StatusStarting: starting} {
		got := f.load(t, d.ID())
		assert.Equal(t, acme.WorkerID, got.WorkerID())
		assert.Nil(t, got.DeployedAt(), "the worker has not adopted its Job yet")
		require.NotNil(t, got.StartBy())
		assert.True(t, claimedAt.Equal(*got.StartBy()), "no Job of it is created after the claim")
		assert.Equal(t, status, got.Status())
		assert.Equal(t, []intentOf{{Kind: workerconn.IntentKindClaim, Worker: acme.WorkerID}}, f.intentsOf(t, d.ID()))
	}
	assert.Equal(t, []intentOf{{Kind: workerconn.IntentKindClaim, Worker: acme.WorkerID}, {Kind: workerconn.IntentKindStop, Worker: acme.WorkerID}},
		f.intentsOf(t, terminating.ID()))
	var unheld []uuid.UUID
	require.NoError(t, f.db.Select(&unheld, `SELECT id FROM deployments WHERE worker_id IS NULL ORDER BY id`))
	assert.ElementsMatch(t, []uuid.UUID{noWorker.ID(), pending.ID()}, unheld)
	assert.Empty(t, f.intentsOf(t, noWorker.ID()))
	assert.Empty(t, f.intentsOf(t, pending.ID()))
	assert.Len(t, f.intentsOf(t, onWorker.ID()), 0, "an attempt the worker holds gets no Claim")
	assert.Contains(t, f.notified.workers, acme)

	again, err := f.svc.ClaimEarlierAttempts(ctx)
	require.NoError(t, err)
	assert.Zero(t, again, "a claimed attempt is not claimed again")
}

// A claimed attempt is followed to its end like any attempt of the worker:
// the Claim reaches the worker with the Job it may adopt, the worker's
// snapshot before it adopts that Job does not lose the attempt, and once the
// worker adopted the Job its exit record settles the attempt and reports it.
func TestClaimEarlierAttempts_TheWorkerSettlesAClaimedAttempt(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	d := f.earlierAttempt(t, acme.TenantID, model.StatusRunning)
	_, err := f.svc.ClaimEarlierAttempts(ctx)
	require.NoError(t, err)

	listed, err := postgres.NewWorkerIntentSender(f.db).NumberAndList(ctx, "ec-1", f.lease, 0)
	require.NoError(t, err)
	require.Len(t, listed, 1)
	cmd := d.Command()
	assert.Equal(t, workerconn.IntentKindClaim, listed[0].Kind)
	assert.Equal(t, workerconn.AdoptableJob{Name: cmd.JobName,
		Labels: map[string]string{"app": "dbt-job", "task-id": cmd.TaskID, "attempt": strconv.Itoa(cmd.Attempt)}}, listed[0].Adoptable)

	require.NoError(t, f.svc.SnapshotDone(ctx, "ec-1", f.lease, nil))
	require.Equal(t, model.StatusRunning, f.load(t, d.ID()).Status(), "a snapshot before the adoption loses nothing")

	require.NoError(t, f.svc.Progress(ctx, acme, workerconn.Progress{Attempt: d.ID(), AcceptedIntent: listed[0].Number}))
	require.NotNil(t, f.load(t, d.ID()).DeployedAt(), "the worker adopted the attempt's Job")
	require.NoError(t, f.svc.Exit(ctx, acme, d.ID(), ended(0, "Completed successfully")))

	got := f.load(t, d.ID())
	assert.Equal(t, model.StatusDone, got.Status())
	assert.Equal(t, "ok", got.Outcome())
	reports := f.reports(t)
	require.NotEmpty(t, reports)
	last := reports[len(reports)-1]
	assert.Equal(t, cmd.TaskID, last.TaskID)
	assert.Equal(t, pkgmodel.AttemptStatusSucceeded, last.Status)
}
