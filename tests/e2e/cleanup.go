package e2e

import (
	"context"
	"os/exec"
	"testing"

	pkgredis "github.com/carolsimone/continuo/pkg/redis"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/jmoiron/sqlx"
)

// cleanupTestData removes all test data from all systems
func cleanupTestData(t *testing.T, ctx context.Context, clients *testClients, scheduleName string) {
	t.Log("Cleaning up test data...")

	// Clean Redis streams before Postgres dedup tables: deleting message_processing
	// while a consumer still has pending messages re-enables those messages and
	// can trigger replays that recreate execution_outbox rows before the streams
	// are gone.
	cleanupRedis(t, ctx, clients)

	// Clean PostgreSQL databases
	cleanupPostgres(t, ctx, clients, scheduleName)

	// Clean Kubernetes jobs
	cleanupK8s(t, ctx)

	t.Log("✅ Cleanup complete")
}

// cleanupPostgres removes test data from all PostgreSQL databases
func cleanupPostgres(t *testing.T, ctx context.Context, clients *testClients, scheduleName string) {
	// Get scheduler ID first (needed for outbox cleanup)
	var schedulerID string
	_ = clients.runControllerDB.Get(&schedulerID, `
		SELECT run_id FROM runs WHERE schedule_name = $1
	`, scheduleName)

	// Clean the execution database. Order matters: execution_outbox carries a
	// FK to message_processing, so it goes first (deployments' FK clears itself
	// on delete). The harness owns these tables for the suite; leaving pending
	// outbox rows would make pkg/outbox.Processor retry them forever.
	_, _ = clients.executionDB.Exec("DELETE FROM execution_outbox")
	_, _ = clients.executionDB.Exec("DELETE FROM deployments")
	_, _ = clients.executionDB.Exec("DELETE FROM validation_aggregates")
	_, _ = clients.executionDB.Exec("DELETE FROM cancelled_runs")
	for _, db := range []*sqlx.DB{clients.runControllerDB, clients.executionDB} {
		_, _ = db.Exec("DELETE FROM message_processing")
	}

	// Clean the run's run_controller_outbox rows (its dispatches and cancellation)
	if schedulerID != "" {
		_, _ = clients.runControllerDB.Exec("DELETE FROM run_controller_outbox WHERE aggregate_id = $1", schedulerID)
	}

	// Clean run-controller tables (do last to preserve scheduler_id)
	_, _ = clients.runControllerDB.Exec("DELETE FROM tasks WHERE run_id = $1", schedulerID)
	_, _ = clients.runControllerDB.Exec("DELETE FROM runs WHERE schedule_name = $1", scheduleName)
}

// cleanupRedis empties the streams the tests publish to. It trims them rather
// than deleting them: the streams-init step created each stream with its
// consumer groups, and the components never recreate either.
func cleanupRedis(t *testing.T, ctx context.Context, clients *testClients) {
	testStreams := []string{
		streams.TaskDispatchV1,
		streams.RunCancelledV1,
	}

	for _, stream := range testStreams {
		clients.redisClient.XTrimMaxLen(ctx, pkgredis.Key(stream), 0)
	}

}

// cleanupK8s removes test jobs from Kubernetes
func cleanupK8s(t *testing.T, ctx context.Context) {
	// Delete every Job of a task or a release check leg, by its app=dbt-job label,
	// which the Jobs the worker creates from a recipe carry too
	cmd := exec.CommandContext(ctx, "kubectl", "delete", "jobs",
		"-n", "default",
		"-l", "app=dbt-job",
		"--ignore-not-found=true")
	if err := cmd.Run(); err != nil {
		t.Logf("Warning: Failed to cleanup k8s jobs: %v", err)
	}
}
