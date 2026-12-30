package e2e

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os/exec"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/stretchr/testify/require"
)

// workerRuleBreaks are the recipe rules TestE2E_Worker_EachBrokenRuleIsRefusedAtTheConnection
// breaks, each with the change to the stored Run's recipe that breaks it and
// the start of the worker's sentence for it.
var workerRuleBreaks = []struct {
	rule     model.WorkerRefusal
	change   string
	sentence string
}{
	{model.WorkerRefusalImageWithoutDigest,
		`jsonb_set(recipe, '{containers,-1,image}', to_jsonb('localhost:5001/e2e-sales:v1'::text))`,
		"refused (image_without_digest): container "},
	{model.WorkerRefusalImageNotAllowed,
		`jsonb_set(recipe, '{containers,-1,image}', to_jsonb('registry.e2e.invalid/sales@sha256:` +
			`4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1'::text))`,
		"refused (image_not_allowed): container "},
	{model.WorkerRefusalDeadlineOverCap,
		`jsonb_set(jsonb_set(recipe, '{job,machine_timeout_seconds}', '86400'), '{job,deadline_seconds}', '612001')`,
		"refused (deadline_over_cap): the Job's deadline of 698401 seconds is over the worker's maximum (WORKER_MAX_DEADLINE_SECONDS)"},
	// The dbt container's command without its first two words, the mask
	// wrapper and its separator: it would print a secret unmasked.
	{model.WorkerRefusalMaskMissing,
		`jsonb_set(recipe, '{containers,-1,command}', (recipe #> '{containers,-1,command}') - 0 - 0)`,
		"refused (mask_missing): container dbt-job carries the role warehouse and does not run its command under mask"},
}

// workerRecordLine is one line of the worker's local record.
type workerRecordLine struct {
	Event  string `json:"event"`
	Rule   string `json:"rule"`
	Number uint64 `json:"number"`
}

// workerRecordedRefusal reports whether a worker pod's local record has the
// refusal of intent number for rule.
func workerRecordedRefusal(ctx context.Context, pod string, number uint64, rule model.WorkerRefusal) (bool, error) {
	out, err := exec.CommandContext(ctx, "kubectl", "logs", pod, "-n", "default").Output() //nolint:gosec // the pod's name is one the test read from Kubernetes
	if err != nil {
		return false, err
	}
	lines := bufio.NewScanner(bytes.NewReader(out))
	lines.Buffer(make([]byte, 1<<20), 1<<20)
	for lines.Scan() {
		var l workerRecordLine
		if json.Unmarshal(lines.Bytes(), &l) == nil && l.Event == "recipe_refused" && l.Number == number && l.Rule == string(rule) {
			return true, nil
		}
	}
	return false, lines.Err()
}

// refusalsCounted reads how many Runs execution-controller counted refused
// for rule, across every worker.
func refusalsCounted(ctx context.Context, clients *testClients, rule model.WorkerRefusal) (int64, error) {
	var total sql.NullInt64
	err := clients.executionDB.GetContext(ctx, &total, `SELECT sum(total) FROM worker_refusals WHERE rule = $1`, string(rule))
	return total.Int64, err
}

// TestE2E_Worker_EachBrokenRuleIsRefusedAtTheConnection proves that the
// worker refuses, on the real connection, a Run whose recipe breaks one of its
// rules, and that execution-controller fails the attempt for good, for each
// rule a recipe of continuo's can break by its content:
//
//	the worker is offline → a run of the deadline fixture starts, and its Run
//	waits unsent → the test writes the Run's recipe to break the rule (its
//	main container's image by tag, its image from a registry the worker does
//	not allow, its deadline over the worker's maximum) and moves its start-by
//	time ten minutes on
//	→ the worker returns, gets the Run, creates no Job and refuses it with
//	  the rule, writing the refusal in its local record
//	→ execution-controller stores the exit record: the attempt fails
//	  invalid:recipe_refused, which run-controller never retries, its message
//	  the worker's sentence naming the rule, and the refusal is counted for
//	  the rule.
func TestE2E_Worker_EachBrokenRuleIsRefusedAtTheConnection(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	clients := setupClients(t, ctx)
	defer cleanupTestData(t, ctx, clients, deadlineScheduleName)
	defer endDeadlineQuery(t, clients)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	scaleBackToOneWhenDone(t, "worker")

	for _, tc := range workerRuleBreaks {
		t.Run(string(tc.rule), func(t *testing.T) {
			counted, err := refusalsCounted(ctx, clients, tc.rule)
			require.NoError(t, err)
			o := startRunWhileWorkerOffline(t, ctx, clients)
			postponeStartBy(t, ctx, clients, o.run)
			broken, err := clients.executionDB.ExecContext(ctx,
				`UPDATE worker_intents SET recipe = `+tc.change+` WHERE id = $1 AND number IS NULL`, o.run.ID)
			require.NoError(t, err)
			rows, err := broken.RowsAffected()
			require.NoError(t, err)
			require.Equal(t, int64(1), rows, "the Run was still unsent when the test wrote it")

			scale(t, ctx, "worker", 1)
			waitForWorkerConnected(t, ctx, clients, o.connected.Epoch, 3*time.Minute)

			ended := waitForTaskEnded(t, ctx, clients, o.taskID, deadlineTable, 5*time.Minute)
			require.Equal(t, []string{fmt.Sprintf("0:failed:%s:%s", model.FailureClassInvalid, model.FailureReasonRecipeRefused)}, ended.attempts,
				"a refused recipe fails the attempt, and nothing retries it")
			var message string
			require.NoError(t, clients.runControllerDB.GetContext(ctx, &message,
				`SELECT coalesce(error_message, '') FROM task_attempts WHERE task_id = $1 AND attempt = 0`, o.taskID))
			require.Contains(t, message, tc.sentence)
			exit, err := exitOf(ctx, clients, o.run.Deployment)
			require.NoError(t, err)
			require.Equal(t, string(model.WorkerEndingRefused), exit.Ending)
			jobs, err := getK8sJobs(ctx, fmt.Sprintf("task-id=%s", o.taskID))
			require.NoError(t, err)
			require.Empty(t, jobs.Items, "the worker created no Job of the attempt")

			now, err := refusalsCounted(ctx, clients, tc.rule)
			require.NoError(t, err)
			require.Equal(t, counted+1, now, "execution-controller counted the refusal for its rule once")

			sent, err := readRunIntent(ctx, clients, o.taskID, 0)
			require.NoError(t, err)
			require.True(t, sent.Number.Valid, "the Run was sent")
			pods := workerPods(t, ctx)
			require.Len(t, pods, 1)
			pollUntil(t, ctx, time.Minute, time.Second, func() (bool, error) {
				return workerRecordedRefusal(ctx, pods[0], uint64(sent.Number.Int64), tc.rule) //nolint:gosec // G115: an intent number is positive
			}, fmt.Sprintf("worker pod %s never wrote the refusal of intent %d for %s in its local record", pods[0], sent.Number.Int64, tc.rule))
		})
	}
}
