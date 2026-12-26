package e2e

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// verifyWorkerCreatedJobs checks that the worker created a Kubernetes Job,
// labelled app=dbt-job, for each of expectedTables.
func verifyWorkerCreatedJobs(
	t *testing.T,
	ctx context.Context,
	clients *testClients,
	expectedTables []string,
	scheduleName string,
) {
	// Use app=dbt-job rather than schedule=<name> because seed nodes
	// carry schedule_name="seed" in Neo4j regardless of the parent schedule,
	// so their Jobs get label schedule=seed. Filtering by the app label every
	// task recipe gives its Job, then checking table_name labels, avoids this
	// mismatch.
	pollUntil(t, ctx, 2*time.Minute, 2*time.Second, func() (bool, error) {
		jobList, err := getK8sJobs(ctx, "app=dbt-job")
		if err != nil {
			return false, err
		}

		if len(jobList.Items) < len(expectedTables) {
			return false, nil
		}

		// Extract table names from labels
		deployedTables := []string{}
		for _, job := range jobList.Items {
			if tableName, ok := job.Metadata.Labels["table_name"]; ok {
				deployedTables = append(deployedTables, tableName)
			}
		}

		return containsAll(deployedTables, expectedTables), nil
	}, fmt.Sprintf("Timeout waiting for the worker to create %d jobs", len(expectedTables)))

	t.Logf("✅ the worker created %d jobs", len(expectedTables))
}

// verifyJobsCompleted checks that all tasks have reached 'succeeded' status in
// the run-controller DB. Using the run-controller DB (rather than K8s job status) is more reliable:
// K8s jobs may be short-lived or cleaned up before the poll catches them.
func verifyJobsCompleted(
	t *testing.T,
	ctx context.Context,
	clients *testClients,
	tables []string,
	scheduleName string,
) {
	pollUntil(t, ctx, 8*time.Minute, 2*time.Second, func() (bool, error) {
		for _, table := range tables {
			var status string
			err := clients.runControllerDB.QueryRowContext(ctx, `
				SELECT tt.status
				FROM tasks tt
				JOIN runs st ON tt.run_id = st.run_id
				WHERE st.schedule_name = $1 AND tt.table_name = $2
			`, scheduleName, table).Scan(&status)
			if err != nil {
				return false, nil // row not yet present — retry
			}
			if status != "succeeded" {
				return false, nil
			}
		}
		return true, nil
	}, fmt.Sprintf("Timeout waiting for %d jobs to reach 'succeeded' status", len(tables)))

	t.Logf("✅ All %d jobs completed successfully", len(tables))
}

// verifyNextLevelDispatched checks that the next level nodes were dispatched on task.dispatch:v1
func verifyNextLevelDispatched(
	t *testing.T,
	ctx context.Context,
	dispatchTap *streamTap,
	nextLevelTables []string,
	scheduleID uuid.UUID,
) {
	// Wait for task.dispatch:v1 to contain the next level's dispatches. The tap
	// saw every entry since before the run was started, so a trim of consumed
	// entries cannot hide one.
	pollUntil(t, ctx, 60*time.Second, 1*time.Second, func() (bool, error) {
		matchCount := 0
		for _, d := range dispatchTap.Dispatches(t) {
			if d.RunID == scheduleID.String() && slices.Contains(nextLevelTables, d.TableName) {
				matchCount++
			}
		}
		return matchCount >= len(nextLevelTables), nil
	}, fmt.Sprintf("Timeout waiting for run-controller to dispatch %d nodes", len(nextLevelTables)))

	t.Logf("✅ run-controller dispatched %d nodes", len(nextLevelTables))
}

// getTopologyLevels returns happy-path topology nodes grouped by execution level.
func getTopologyLevels() [][]string {
	return [][]string{
		{"seed_table_1", "seed_table_2", "seed_table_3"},
		{"table_a", "table_b", "table_c"},
		{"table_d", "table_e", "table_f"},
		{"table_g", "table_h"},
		{"table_i", "table_j"},
	}
}

// verifyFullTopologyExecution verifies all 4 levels execute in order
func verifyFullTopologyExecution(
	t *testing.T,
	ctx context.Context,
	clients *testClients,
	dispatchTap *streamTap,
	scheduleID uuid.UUID,
) {
	levels := getTopologyLevels()

	for i, level := range levels {
		t.Logf("Verifying level %d: %v", i, level)

		// Wait for the worker to create these jobs
		verifyWorkerCreatedJobs(t, ctx, clients, level, testScheduleName)

		// Wait for jobs to complete
		verifyJobsCompleted(t, ctx, clients, level, testScheduleName)

		// If not last level, verify run-controller dispatched the next level
		if i < len(levels)-1 {
			verifyNextLevelDispatched(t, ctx, dispatchTap, levels[i+1], scheduleID)
		}
	}

	t.Log("✅ Full topology execution completed successfully")
}

// verifyDialectRouting asserts that production dbt Jobs are actually routed
// through the per-project command dialect configured in the dbt-commands file,
// rather than silently falling back to the built-in dialect. The file
// execution-controller reads in the e2e stack, config/dbt-commands.yaml
// (mounted by docker-compose.yml), maps service-1 to the "customname-dbt"
// alias while service-2/3 have no override and use built-in plain dbt.
// Without this assertion, a broken env var, volume mount, or file wiring would
// silently fall back to the built-in dialect for every project and the suite
// would stay green.
func verifyDialectRouting(t *testing.T, ctx context.Context) {
	t.Helper()

	// "!mode" excludes seed_build/compile/validation Jobs (which carry a mode
	// label) so only plain production query/seed Jobs — the ones this test's
	// topology actually deploys — are inspected.
	service1Jobs, err := getK8sJobs(ctx, "app=dbt-job,project_name=service-1,!mode")
	require.NoError(t, err, "Failed to query K8s jobs for service-1")
	require.NotEmpty(t, service1Jobs.Items, "Expected at least one service-1 job to assert dialect routing on")
	for _, job := range service1Jobs.Items {
		require.NotEmpty(t, job.Spec.Template.Spec.Containers, "service-1 job %s has no containers", job.Metadata.Name)
		command := unmasked(t, job.Spec.Template.Spec.Containers[0].Command)
		assert.Equal(t, "customname-dbt", command[0],
			"service-1 jobs must run through the customname-dbt dialect (config/dbt-commands.yaml wiring) — job %s ran %v instead",
			job.Metadata.Name, command)
	}

	builtinJobs, err := getK8sJobs(ctx, "app=dbt-job,project_name in (service-2,service-3),!mode")
	require.NoError(t, err, "Failed to query K8s jobs for service-2/3")
	require.NotEmpty(t, builtinJobs.Items, "Expected at least one service-2/3 job to assert built-in dialect fallback on")
	for _, job := range builtinJobs.Items {
		require.NotEmpty(t, job.Spec.Template.Spec.Containers, "job %s has no containers", job.Metadata.Name)
		command := unmasked(t, job.Spec.Template.Spec.Containers[0].Command)
		assert.Equal(t, "dbt", command[0],
			"service-2/3 jobs must run through the built-in plain dbt dialect — job %s ran %v instead",
			job.Metadata.Name, command)
	}

	t.Log("✅ dialect routing verified: service-1 jobs run customname-dbt, service-2/3 jobs run built-in dbt")
}

// verifyRootNodesDispatched verifies that run-controller dispatched attempt 0 of each
// expected root node to task.dispatch:v1 when it created the run, once.
func verifyRootNodesDispatched(
	t *testing.T,
	ctx context.Context,
	dispatchTap *streamTap,
	schedulerID uuid.UUID,
	expectedRootNodes []string,
) {
	t.Helper()
	expectedCount := len(expectedRootNodes)
	ofRun := func() []tappedDispatch {
		var out []tappedDispatch
		for _, d := range dispatchTap.Dispatches(t) {
			if d.RunID == schedulerID.String() {
				out = append(out, d)
			}
		}
		return out
	}

	// Wait for task.dispatch:v1 to contain the expected dispatches. The tap saw
	// every entry since before the run was started, so a trim of consumed
	// entries cannot hide one.
	pollUntil(t, ctx, 60*time.Second, 500*time.Millisecond, func() (bool, error) {
		return len(ofRun()) >= expectedCount, nil
	}, fmt.Sprintf("Timeout waiting for %d dispatches in task.dispatch:v1", expectedCount))

	dispatches := ofRun()
	require.Len(t, dispatches, expectedCount, "Expected exactly %d dispatches of this run in task.dispatch:v1", expectedCount)
	seenStreamTables := make(map[string]bool)
	for _, d := range dispatches {
		assert.NotEmpty(t, d.TaskID, "task_id must be present")
		assert.NotEmpty(t, d.JobName, "job_name must be present")
		assert.NotEmpty(t, d.OutboxEntryID, "outbox_entry_id must be present")
		assert.Equal(t, int32(0), d.Attempt, "a root node's first dispatch is its attempt 0")
		assert.Equal(t, model.AttemptStatusDispatched, d.KnownStatus)
		assert.Positive(t, d.TimeoutSeconds, "every dispatch carries its task timeout")
		assert.Contains(t, expectedRootNodes, d.TableName, "stream table_name must be a root node")
		assert.False(t, seenStreamTables[d.TableName], "Duplicate dispatch for table: %s", d.TableName)
		seenStreamTables[d.TableName] = true
	}

	t.Logf("✅ run-controller dispatched %d root nodes to task.dispatch:v1", expectedCount)
}

// verifyTasksSkipped polls run-controller DB until every task of schedulerID at one of
// tables is 'skipped': run-controller skipped it when an upstream failed for good.
func verifyTasksSkipped(t *testing.T, ctx context.Context, clients *testClients, schedulerID uuid.UUID, tables []string) {
	t.Helper()
	pollUntil(t, ctx, 2*time.Minute, time.Second, func() (bool, error) {
		var skipped int
		err := clients.runControllerDB.GetContext(ctx, &skipped, `
			SELECT count(*) FROM tasks
			WHERE run_id = $1 AND table_name = ANY($2) AND status = 'skipped'`,
			schedulerID, pq.Array(tables))
		if err != nil {
			return false, err
		}
		return skipped == len(tables), nil
	}, fmt.Sprintf("Timeout waiting for %v to be skipped", tables))
	t.Logf("✅ %v skipped", tables)
}

// verifyNodeExhaustedRetries waits until tableName's task of schedulerID has
// failed for good: every attempt its budget allowed (max_retries + 1) failed
// with a failure of class task, each the next attempt run-controller dispatched, and
// the task ended failed at its last attempt.
func verifyNodeExhaustedRetries(
	t *testing.T,
	ctx context.Context,
	clients *testClients,
	schedulerID uuid.UUID,
	tableName string,
) {
	t.Helper()
	lastSeen := ""
	var maxRetries int
	pollUntil(t, ctx, 10*time.Minute, 5*time.Second, func() (bool, error) {
		var taskID uuid.UUID
		var attempt int
		var status string
		err := clients.runControllerDB.QueryRowContext(ctx, `
			SELECT task_id, attempt, max_retries, status
			FROM tasks
			WHERE run_id = $1 AND table_name = $2
		`, schedulerID, tableName).Scan(&taskID, &attempt, &maxRetries, &status)
		if err != nil {
			return false, err
		}
		var rows []string
		if err := clients.runControllerDB.SelectContext(ctx, &rows, `
			SELECT attempt::text || ':' || status || ':' || coalesce(failure_class, '')
			FROM task_attempts
			WHERE task_id = $1
			ORDER BY attempt
		`, taskID); err != nil {
			return false, err
		}
		want := make([]string, 0, maxRetries+1)
		for n := 0; n <= maxRetries; n++ {
			want = append(want, fmt.Sprintf("%d:failed:task", n))
		}
		seen := fmt.Sprintf("tasks attempt=%d max_retries=%d status=%s; task_attempts [%s]",
			attempt, maxRetries, status, strings.Join(rows, ","))
		if seen != lastSeen {
			t.Logf("%s attempts: %s", tableName, seen)
			lastSeen = seen
		}
		return attempt == maxRetries && status == "failed" && strings.Join(rows, ",") == strings.Join(want, ","), nil
	}, fmt.Sprintf("Timeout waiting for %s to fail every attempt its budget allows with class task (see the last logged attempts line)", tableName))

	t.Logf("✅ %s failed all %d attempts its budget allows", tableName, maxRetries+1)
}

// taskOfRun returns the task_id of tableName's task in runID. run-controller writes
// every task of a run in the transaction that creates the run, so the row is
// there once the start has returned.
func taskOfRun(t *testing.T, ctx context.Context, clients *testClients, runID uuid.UUID, tableName string) uuid.UUID {
	t.Helper()
	var taskID uuid.UUID
	require.NoError(t, clients.runControllerDB.GetContext(ctx, &taskID,
		`SELECT task_id FROM tasks WHERE run_id = $1 AND table_name = $2`, runID, tableName),
		"run %s holds no task at %s", runID, tableName)
	return taskID
}

// attemptRows lists taskID's task_attempts rows in attempt order, each as
// "attempt:status", followed by ":class:reason" for a failed attempt.
func attemptRows(ctx context.Context, clients *testClients, taskID uuid.UUID) ([]string, error) {
	rows := []string{}
	err := clients.runControllerDB.SelectContext(ctx, &rows, `
		SELECT attempt::text || ':' || status
		       || coalesce(':' || failure_class || ':' || failure_reason, '')
		  FROM task_attempts
		 WHERE task_id = $1
		 ORDER BY attempt`, taskID)
	return rows, err
}

// endedTask is a task that has ended, with its attempts as attemptRows lists
// them.
type endedTask struct {
	status     string
	attempt    int
	maxRetries int
	attempts   []string
}

// taskEnded reports whether taskID's task has ended: succeeded, failed,
// cancelled or skipped.
func taskEnded(ctx context.Context, clients *testClients, taskID uuid.UUID) (bool, error) {
	var status string
	if err := clients.runControllerDB.GetContext(ctx, &status,
		`SELECT status FROM tasks WHERE task_id = $1`, taskID); err != nil {
		return false, err
	}
	switch status {
	case "succeeded", "failed", "cancelled", "skipped":
		return true, nil
	}
	return false, nil
}

// waitForTaskEnded waits until taskID's task has ended and returns it. The task
// and its attempt rows are logged under label whenever they change, so a
// timeout shows what the poll last saw. run-controller records a failed attempt and
// dispatches the next one in the same transaction, so the rows read once the
// task has ended are all the attempts it will ever have.
func waitForTaskEnded(t *testing.T, ctx context.Context, clients *testClients, taskID uuid.UUID, label string, timeout time.Duration) endedTask {
	t.Helper()
	var ended endedTask
	lastSeen := ""
	pollUntil(t, ctx, timeout, 2*time.Second, func() (bool, error) {
		var cur endedTask
		if err := clients.runControllerDB.QueryRowContext(ctx,
			`SELECT status, attempt, max_retries FROM tasks WHERE task_id = $1`, taskID).
			Scan(&cur.status, &cur.attempt, &cur.maxRetries); err != nil {
			return false, err
		}
		rows, err := attemptRows(ctx, clients, taskID)
		if err != nil {
			return false, err
		}
		cur.attempts = rows
		seen := fmt.Sprintf("tasks status=%s attempt=%d max_retries=%d; task_attempts [%s]",
			cur.status, cur.attempt, cur.maxRetries, strings.Join(rows, ","))
		if seen != lastSeen {
			t.Logf("%s: %s", label, seen)
			lastSeen = seen
		}
		switch cur.status {
		case "succeeded", "failed", "cancelled", "skipped":
			ended = cur
			return true, nil
		}
		return false, nil
	}, fmt.Sprintf("Timeout waiting for the task of %s to end (see the last logged line)", label))
	return ended
}

// attemptReportedAt returns when run-controller recorded the last report of attempt n of
// taskID: task_attempts.last_report_at, on run-controller's clock. For an attempt
// that has ended it is when run-controller learned how it ended.
func attemptReportedAt(t *testing.T, ctx context.Context, clients *testClients, taskID uuid.UUID, n int) time.Time {
	t.Helper()
	var at time.Time
	require.NoError(t, clients.runControllerDB.GetContext(ctx, &at,
		`SELECT last_report_at FROM task_attempts WHERE task_id = $1 AND attempt = $2`, taskID, n),
		"attempt %d of task %s has no report time", n, taskID)
	return at
}

// verifyNoJobsDeployed asserts that none of the given tables have K8s jobs.
// Called after table_e fails to confirm downstream nodes were never deployed.
func verifyNoJobsDeployed(
	t *testing.T,
	ctx context.Context,
	tables []string,
) {
	t.Helper()
	for _, table := range tables {
		jobList, err := getK8sJobs(ctx, fmt.Sprintf("table_name=%s", table))
		require.NoError(t, err, "Failed to query K8s jobs for table: %s", table)
		assert.Empty(t, jobList.Items, "Expected no K8s jobs for table %s but found %d", table, len(jobList.Items))
	}
	t.Logf("✅ Confirmed no K8s jobs deployed for: %v", tables)
}

// verifySchedulerSucceeded polls runs until the schedule reaches
// 'succeeded' status, confirming run-controller finalised the run correctly.
func verifySchedulerSucceeded(
	t *testing.T,
	ctx context.Context,
	clients *testClients,
	schedulerID uuid.UUID,
) {
	t.Helper()
	pollUntil(t, ctx, 2*time.Minute, 3*time.Second, func() (bool, error) {
		var status string
		err := clients.runControllerDB.Get(&status, `
			SELECT status FROM runs WHERE run_id = $1
		`, schedulerID)
		if err != nil {
			return false, err
		}
		return status == "succeeded", nil
	}, "Timeout waiting for scheduler to reach 'succeeded' status")

	t.Log("✅ Scheduler reached 'succeeded' status")
}

// verifySchedulerFailed polls runs until the schedule reaches
// 'failed' status.
func verifySchedulerFailed(
	t *testing.T,
	ctx context.Context,
	clients *testClients,
	schedulerID uuid.UUID,
) {
	t.Helper()
	pollUntil(t, ctx, 5*time.Minute, 3*time.Second, func() (bool, error) {
		var status string
		err := clients.runControllerDB.Get(&status, `
			SELECT status FROM runs WHERE run_id = $1
		`, schedulerID)
		if err != nil {
			return false, err
		}
		return status == "failed", nil
	}, "Timeout waiting for scheduler to reach 'failed' status")

	t.Log("✅ Scheduler reached 'failed' status")
}

// verifySchedulerSkipped polls runs until the schedule reaches
// 'skipped' status — the benign terminal for a Test run with no tests to run.
func verifySchedulerSkipped(
	t *testing.T,
	ctx context.Context,
	clients *testClients,
	schedulerID uuid.UUID,
) {
	t.Helper()
	pollUntil(t, ctx, 5*time.Minute, 3*time.Second, func() (bool, error) {
		var status string
		err := clients.runControllerDB.Get(&status, `
			SELECT status FROM runs WHERE run_id = $1
		`, schedulerID)
		if err != nil {
			return false, err
		}
		return status == "skipped", nil
	}, "Timeout waiting for scheduler to reach 'skipped' status")

	t.Log("✅ Scheduler reached 'skipped' status")
}

// unmasked is the command a Job container runs under mask: the words after
// `/continuo-bin/mask --`, which every container with a secret role starts
// with. It fails the test when command does not start so.
func unmasked(t *testing.T, command []string) []string {
	t.Helper()
	require.GreaterOrEqual(t, len(command), 3, "command %v", command)
	require.Equal(t, []string{"/continuo-bin/mask", "--"}, command[:2], "the container runs its command under mask: %v", command)
	return command[2:]
}
