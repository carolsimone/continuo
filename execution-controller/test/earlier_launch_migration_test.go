package test

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// earlierLaunchMigration is the migration that counts a launch the previous
// release cut off as started.
const earlierLaunchMigration = "../../db/migration/execution/V13__earlier_launches_count_as_started.sql"

// A launch the previous release cut off left its deployment reserved, with no
// worker, while its Job may run. The upgrade's migration counts each such
// task's or leg's deployment as started, so the claim pass claims it from its
// tenant's worker: starting, or, when its run was cancelled, terminating and
// asked to stop at the cancel. A row in any other status, and a row a worker
// holds, is left as it is.
//
// The migration is one UPDATE and issues no DDL, so the test runs its
// statement on rows it seeded, under the suite's lock, on the schema the
// migrations built; no other way runs it against rows of the previous
// release's shape.
func TestTheUpgradeCountsALaunchThePreviousReleaseCutOffAsStarted(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewDeploymentsRepository(db, slog.New(slog.DiscardHandler))
	now := time.Now().UTC().Truncate(time.Microsecond)
	task := func(status model.Status) *model.Deployment {
		t.Helper()
		d := model.NewDeployment(command.DeployTask{TenantID: "default", TaskID: uuid.NewString(), RunID: uuid.NewString(),
			ScheduleName: "daily", ProjectName: "sales", SchemaName: "analytics", TableName: "fct_orders",
			JobName: "dbt-fct-orders-" + uuid.NewString()[:8], NodeType: "dbt-model", ImageTag: "v1", Attempt: 1,
			TimeoutSeconds: 60}, nil, now)
		require.NoError(t, repo.Add(ctx, d))
		if status != model.StatusPending {
			require.NoError(t, d.Reserve())
		}
		if status == model.StatusStarting {
			require.NoError(t, d.AssignToWorker("worker", now.Add(time.Minute)))
		}
		require.NoError(t, repo.Save(ctx, d))
		return d
	}
	cutOff := task(model.StatusReserved)
	cancelled := task(model.StatusReserved)
	cancelledAt := now.Add(-time.Minute)
	_, err := db.Exec(`INSERT INTO cancelled_runs (run_id, cancelled_at) VALUES ($1, $2)`, cancelled.Command().RunID, cancelledAt)
	require.NoError(t, err)
	pending := task(model.StatusPending)
	onWorker := task(model.StatusStarting)
	leg := model.NewValidationDeployment(command.ValidationDeployTask{TenantID: "default", ReleaseID: "r-1", NodeID: "n-1",
		JobName: "val-n-1", ImageTag: "v1"}, nil, now, false)
	require.NoError(t, repo.Add(ctx, leg))
	require.NoError(t, leg.Reserve())
	require.NoError(t, repo.Save(ctx, leg))

	migration, err := os.ReadFile(earlierLaunchMigration)
	require.NoError(t, err)
	_, err = db.Exec(string(migration))
	require.NoError(t, err)

	status := func(d *model.Deployment) model.Status {
		t.Helper()
		var s string
		require.NoError(t, db.Get(&s, `SELECT status FROM deployments WHERE id = $1`, d.ID()))
		return model.Status(s)
	}
	assert.Equal(t, model.StatusStarting, status(cutOff), "its Job may run: the claim pass claims it")
	assert.Equal(t, model.StatusStarting, status(leg), "a leg's Job may run too")
	assert.Equal(t, model.StatusTerminating, status(cancelled), "its run was cancelled: the claim pass writes a Stop after its Claim")
	got, found, err := repo.LoadByTaskAttempt(ctx, cancelled.Command().TaskID, 1)
	require.NoError(t, err)
	require.True(t, found)
	require.NotNil(t, got.Facts().StopRequestedAt, "it is asked to stop")
	assert.True(t, cancelledAt.Equal(*got.Facts().StopRequestedAt), "at its run's cancel")
	assert.False(t, got.RunsOnWorker(), "no worker holds it until the claim pass claims it")
	unfenced, _, err := repo.LoadByTaskAttempt(ctx, cutOff.Command().TaskID, 1)
	require.NoError(t, err)
	assert.Nil(t, unfenced.Facts().StopRequestedAt)
	assert.Equal(t, model.StatusPending, status(pending))
	assert.Equal(t, model.StatusStarting, status(onWorker))
	held, _, err := repo.LoadByTaskAttempt(ctx, onWorker.Command().TaskID, 1)
	require.NoError(t, err)
	assert.Equal(t, "worker", held.WorkerID())
}
