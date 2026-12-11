package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// workerNotePrefix starts the name of every note the worker writes on a Job it
// follows (its attempt, intent, budgets, judgement and exit record).
const workerNotePrefix = "continuo-worker/"

// earlierAttemptJob is what the upgrade test reads of a Job or a pod: its name
// and the labels and notes the worker put on it.
type earlierAttemptJob struct {
	Metadata struct {
		Name        string            `json:"name"`
		Labels      map[string]string `json:"labels"`
		Annotations map[string]string `json:"annotations"`
	} `json:"metadata"`
}

// takeOffTheWorkersMarks takes the worker's label and every note it wrote off
// the Job or pod obj of kind, so it carries what an execution-controller of an
// earlier version gave the Jobs it created itself: the attempt's labels, no
// worker's.
func takeOffTheWorkersMarks(t *testing.T, ctx context.Context, kind string, obj earlierAttemptJob) {
	t.Helper()
	name := obj.Metadata.Name
	if _, ok := obj.Metadata.Labels[recipe.WorkerLabel]; ok {
		out, err := kubectlOut(ctx, "label", kind, name, recipe.WorkerLabel+"-")
		require.NoError(t, err, "take the worker's label off %s %s: %s", kind, name, out)
	}
	var notes []string
	for key := range obj.Metadata.Annotations {
		if strings.HasPrefix(key, workerNotePrefix) {
			notes = append(notes, key+"-")
		}
	}
	if len(notes) > 0 {
		out, err := kubectlOut(ctx, append([]string{"annotate", kind, name}, notes...)...)
		require.NoError(t, err, "take the worker's notes off %s %s: %s", kind, name, out)
	}
	t.Logf("%s %s carries no worker label and none of its %d notes", kind, name, len(notes))
}

// readEarlierAttemptObjects reads the Job of the name and the pods labelled
// with the attempt's task and number.
func readEarlierAttemptObjects(t *testing.T, ctx context.Context, jobName string, taskID uuid.UUID, attempt int) (earlierAttemptJob, []earlierAttemptJob) {
	t.Helper()
	out, err := kubectlOut(ctx, "get", "job", jobName, "-o", "json")
	require.NoError(t, err, "read Job %s: %s", jobName, out)
	var job earlierAttemptJob
	require.NoError(t, json.Unmarshal([]byte(out), &job))
	out, err = kubectlOut(ctx, "get", "pods", "-l", fmt.Sprintf("task-id=%s,attempt=%d", taskID, attempt), "-o", "json")
	require.NoError(t, err, "read the pods of Job %s: %s", jobName, out)
	var pods struct {
		Items []earlierAttemptJob `json:"items"`
	}
	require.NoError(t, json.Unmarshal([]byte(out), &pods))
	return job, pods.Items
}

// TestE2E_Upgrade_AJobAnEarlierExecutionControllerCreatedIsAdoptedAndSettles
// proves that an attempt an execution-controller of an earlier version started
// itself, before every Job ran on the worker, settles after an upgrade from the
// result its Job reaches. Such a version leaves behind a started deployments
// row that no worker holds, with no start-by time and no worker intent, and a
// Job labelled with the attempt (app=dbt-job, task-id, attempt, run-id) but not
// with a worker. The test makes one from a Job of the worker:
//
//	a Job of the worker runs attempt 0 of the deadline fixture → the worker is
//	scaled to zero → the Job and its pod lose the worker's label and every
//	continuo-worker/ note, and the attempt's row loses its worker, its start-by
//	time and its intents, keeping when it started (deployed_at) and its status
//	→ the worker returns; its snapshot does not list the attempt, which is no
//	  worker's, so nothing fails it job_missing
//	→ within a pass of execution-controller's claimer (every 30 seconds) the
//	  attempt is handed to the worker with a Claim that names the Job
//	→ the worker adopts the Job (labels it with its id and notes that it
//	  adopted it) and follows it to its end at its deadline
//	→ the attempt fails timeout:deadline_exceeded from the worker's exit record,
//	  not infra:job_missing or infra:attempt_lost, and is not retried.
//
// The test restores the worker it scaled in t.Cleanup, and must not run in
// parallel with another.
func TestE2E_Upgrade_AJobAnEarlierExecutionControllerCreatedIsAdoptedAndSettles(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	// The Job's deadline (start timeout + 1m), the worker's stop and return,
	// a claimer pass, the report and the topology, with headroom.
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Minute)
	defer cancel()
	clients := setupClients(t, ctx)
	defer cleanupTestData(t, ctx, clients, deadlineScheduleName)
	defer endDeadlineQuery(t, clients)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	scaleBackToOneWhenDone(t, "worker")

	a := startRunningAttempt(t, ctx, clients)
	connected := waitForWorkerConnected(t, ctx, clients, 0, 3*time.Minute)

	// With the worker offline, no instance sends it an intent and nothing
	// writes the Job or its pod while the test takes the worker's marks off.
	takeWorkerOffline(t, ctx, clients)
	job, pods := readEarlierAttemptObjects(t, ctx, a.job.Metadata.Name, a.taskID, 0)
	require.Equal(t, "worker", job.Metadata.Labels[recipe.WorkerLabel], "the worker created Job %s", job.Metadata.Name)
	// A pod Kubernetes already deleted at the Job's deadline is not listed.
	takeOffTheWorkersMarks(t, ctx, "job", job)
	for _, pod := range pods {
		takeOffTheWorkersMarks(t, ctx, "pod", pod)
	}

	// The row an earlier version wrote: started, accepted when its Job was
	// created, held by no worker, with no start-by time and no intent.
	tx, err := clients.executionDB.BeginTxx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	forgotten, err := tx.ExecContext(ctx, `UPDATE deployments SET worker_id = NULL, start_by = NULL
		WHERE id = $1 AND status = 'running' AND deployed_at IS NOT NULL`, a.deployment)
	require.NoError(t, err)
	rows, err := forgotten.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), rows, "the attempt was running, and accepted, when the test took its worker away")
	_, err = tx.ExecContext(ctx, `DELETE FROM worker_intents WHERE deployment_id = $1`, a.deployment)
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	t.Logf("attempt 0 of task %s is held by no worker, as an earlier execution-controller left it", a.taskID)

	scale(t, ctx, "worker", 1)
	waitForWorkerConnected(t, ctx, clients, connected.Epoch, 3*time.Minute)

	// The claimer hands the attempt to the worker with a Claim, which the
	// worker gets once it is connected.
	type claim struct {
		WorkerID string `db:"worker_id"`
		Claimed  bool   `db:"claimed"`
	}
	var c claim
	pollUntilDescribed(t, ctx, 3*time.Minute, time.Second, func() (bool, error) {
		err := clients.executionDB.GetContext(ctx, &c, `SELECT coalesce(d.worker_id, '') AS worker_id,
			EXISTS (SELECT 1 FROM worker_intents i WHERE i.deployment_id = d.id AND i.kind = 'claim' AND i.number IS NOT NULL) AS claimed
			FROM deployments d WHERE d.id = $1`, a.deployment)
		return err == nil && c.WorkerID == "worker" && c.Claimed, err
	}, func() string { return fmt.Sprintf("the attempt was never claimed from the worker: %+v", c) })

	// The worker adopts the Job: it carries the worker's label again, and the
	// note that the worker adopted it.
	pollUntil(t, ctx, 3*time.Minute, time.Second, func() (bool, error) {
		j, ok, err := getK8sJob(ctx, a.job.Metadata.Name)
		return err == nil && ok && j.Metadata.Labels[recipe.WorkerLabel] == "worker", err
	}, fmt.Sprintf("the worker never adopted Job %s", a.job.Metadata.Name))

	ended := waitForTaskEnded(t, ctx, clients, a.taskID, deadlineTable, 10*time.Minute)
	require.Equal(t, []string{"0:failed:timeout:deadline_exceeded"}, ended.attempts,
		"the adopted Job's own end settles the attempt: not job_missing or attempt_lost, and not retried")
	exit, err := exitOf(ctx, clients, a.deployment)
	require.NoError(t, err)
	require.Equal(t, "deadline_exceeded", exit.Ending, "the worker's exit record of the adopted Job is stored")
	adopted, ok, err := getK8sJob(ctx, a.job.Metadata.Name)
	require.NoError(t, err)
	require.True(t, ok, "the worker keeps the adopted Job for its debugging window")
	require.Equal(t, "worker", adopted.Metadata.Labels[recipe.WorkerLabel], "Job %s carries the worker's label again", adopted.Metadata.Name)
	require.Equal(t, "true", adopted.Metadata.Annotations[workerNotePrefix+"adopted"], "the worker notes that it adopted Job %s", adopted.Metadata.Name)
}
