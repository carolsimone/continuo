package e2e

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// The worker's Jobs on the real stack: a Job name another attempt's Job
// holds, a refusal whose exit record is lost on the way, and a Job kept for
// the debugging window once its exit record is stored. The first two run the
// deadline fixture (worker_reconnect_test.go), whose attempt here never gets
// a Job of its own; the third a single-node run of service-1's seed_table_1.

// runIntent is the Run intent execution-controller wrote for an attempt.
type runIntent struct {
	ID         int64         `db:"id"`
	Deployment uuid.UUID     `db:"deployment_id"`
	JobName    string        `db:"job_name"`
	Number     sql.NullInt64 `db:"number"`
}

// readRunIntent reads the Run intent of attempt n of taskID.
func readRunIntent(ctx context.Context, clients *testClients, taskID uuid.UUID, n int) (runIntent, error) {
	var in runIntent
	err := clients.executionDB.GetContext(ctx, &in, `
		SELECT i.id, i.deployment_id, i.recipe->'job'->>'name' AS job_name, i.number
		  FROM worker_intents i JOIN deployments d ON d.id = i.deployment_id
		 WHERE d.task_id = $1 AND d.attempt = $2 AND d.mode = 'production' AND i.kind = 'run'`, taskID, n)
	return in, err
}

// waitForRunIntent waits until execution-controller wrote the Run intent of
// attempt n of taskID and returns it.
func waitForRunIntent(t *testing.T, ctx context.Context, clients *testClients, taskID uuid.UUID, n int) runIntent {
	t.Helper()
	var in runIntent
	pollUntil(t, ctx, 2*time.Minute, 500*time.Millisecond, func() (bool, error) {
		var err error
		in, err = readRunIntent(ctx, clients, taskID, n)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return err == nil, err
	}, fmt.Sprintf("execution-controller wrote no Run intent of attempt %d of task %s", n, taskID))
	return in
}

// takeWorkerOffline scales the worker to zero and waits until its pod is gone
// and its lease is released, so execution-controller numbers none of its
// intents.
func takeWorkerOffline(t *testing.T, ctx context.Context, clients *testClients) {
	t.Helper()
	scale(t, ctx, "worker", 0)
	var last workerLease
	pollUntilDescribed(t, ctx, 3*time.Minute, 500*time.Millisecond, func() (bool, error) {
		l, err := readWorkerLease(ctx, clients)
		last = l
		return err == nil && !l.HeldBy.Valid && len(workerPods(t, ctx)) == 0, err
	}, func() string { return "the worker never went offline: " + last.String() })
}

// waitForWorkerSnapshotHandled waits until an execution-controller instance
// holds the worker's lease at an epoch above after and handled the end of the
// worker's snapshot on that connection, and returns the epoch. The worker
// sends its check results (its clock offset) right after its snapshot, on the
// same stream, and execution-controller handles a connection's messages in
// order; a new worker pod's Hello names no clock offset, so the offset stored
// at the connection's epoch is that report's.
func waitForWorkerSnapshotHandled(t *testing.T, ctx context.Context, clients *testClients, after int64) int64 {
	t.Helper()
	var last workerLease
	pollUntilDescribed(t, ctx, 3*time.Minute, 500*time.Millisecond, func() (bool, error) {
		l, err := readWorkerLease(ctx, clients)
		last = l
		return err == nil && l.HeldBy.Valid && l.ValidUntilFuture && l.Epoch > after && l.ClockOffsetKnown, err
	}, func() string {
		return fmt.Sprintf("the worker never reported its clock on a connection above epoch %d: %s", after, last)
	})
	return last.Epoch
}

// offlineRun is a run of the deadline fixture started while the worker was
// offline: the worker's lease before it went offline, the fixture's task and
// the Run intent of its attempt 0, still unsent.
type offlineRun struct {
	connected workerLease
	taskID    uuid.UUID
	run       runIntent
}

// startRunWhileWorkerOffline waits until the worker is connected, takes it
// offline and starts a run of the deadline fixture, whose attempt 0 is
// handed to the worker with a Run that waits unsent.
func startRunWhileWorkerOffline(t *testing.T, ctx context.Context, clients *testClients) offlineRun {
	t.Helper()
	cleanupTestData(t, ctx, clients, deadlineScheduleName)
	waitForRunControllerLiveRelease(t, ctx, clients, seedTopology(t, ctx, clients))
	o := offlineRun{connected: waitForWorkerConnected(t, ctx, clients, 0, 3*time.Minute)}
	takeWorkerOffline(t, ctx, clients)
	resp, err := clients.runClient.StartRun(ctx, &runv1.StartRunRequest{RequestId: uuid.NewString(), ScheduleName: deadlineScheduleName})
	require.NoError(t, err, "StartRun(%s)", deadlineScheduleName)
	runID, err := uuid.Parse(resp.RunId)
	require.NoError(t, err)
	o.taskID = taskOfRun(t, ctx, clients, runID, deadlineTable)
	o.run = waitForRunIntent(t, ctx, clients, o.taskID, 0)
	require.False(t, o.run.Number.Valid, "no instance holds the worker's lease, so the Run is not sent")
	return o
}

// postponeStartBy moves the start-by time of the attempt of an unsent Run
// ten minutes on, in its Run and in the attempt's row, so neither the worker
// (start_by_passed) nor execution-controller (an unanswered Run) acts on it
// while the test brings the worker back.
func postponeStartBy(t *testing.T, ctx context.Context, clients *testClients, run runIntent) {
	t.Helper()
	tx, err := clients.executionDB.BeginTxx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	moved, err := tx.ExecContext(ctx, `UPDATE worker_intents SET start_by = now() + interval '10 minutes' WHERE id = $1 AND number IS NULL`, run.ID)
	require.NoError(t, err)
	rows, err := moved.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), rows, "the Run was still unsent when the test moved its start-by time")
	_, err = tx.ExecContext(ctx, `UPDATE deployments SET start_by = now() + interval '10 minutes' WHERE id = $1`, run.Deployment)
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
}

// workerLogLine is one line the worker logged.
type workerLogLine struct {
	Msg    string `json:"msg"`
	Number uint64 `json:"number"`
	Error  string `json:"error"`
}

// workerRefusal returns the error the worker pod logged when it refused the
// recipe of intent number, and whether it logged one.
func workerRefusal(ctx context.Context, pod string, number uint64) (string, bool, error) {
	out, err := exec.CommandContext(ctx, "kubectl", "logs", pod, "-n", "default").Output() //nolint:gosec // the pod's name is one the test read from Kubernetes
	if err != nil {
		return "", false, err
	}
	lines := bufio.NewScanner(bytes.NewReader(out))
	lines.Buffer(make([]byte, 1<<20), 1<<20)
	for lines.Scan() {
		var l workerLogLine
		if json.Unmarshal(lines.Bytes(), &l) == nil && l.Msg == "Refusing a recipe the worker cannot follow" && l.Number == number {
			return l.Error, true, nil
		}
	}
	return "", false, lines.Err()
}

// workerRefusalWait bounds how long waitForWorkerRefusal waits: a worker pod
// that just started holds every Run until its first run of the start-up
// checks ends, at most 3 minutes (the attempt owner's FirstChecksWait), and
// only then refuses it.
const workerRefusalWait = 4 * time.Minute

// waitForWorkerRefusal waits until the worker pod logged that it refused the
// recipe of intent number, and returns the error it logged. It logs how long
// the refusal took, and on a timeout what the pod logged of its start-up
// checks and its refusals.
func waitForWorkerRefusal(t *testing.T, ctx context.Context, pod string, number uint64) string {
	t.Helper()
	var refusal string
	start := time.Now()
	pollUntilDescribed(t, ctx, workerRefusalWait, time.Second, func() (bool, error) {
		got, ok, err := workerRefusal(ctx, pod, number)
		refusal = got
		return ok, err
	}, func() string {
		return fmt.Sprintf("worker pod %s never refused the recipe of intent %d; what it logged of its checks and refusals:\n%s",
			pod, number, workerLogAbout(ctx, pod, "check", "Refus", "Holding intents"))
	})
	t.Logf("worker pod %s refused intent %d %s after the test began to wait", pod, number, time.Since(start).Round(time.Second))
	return refusal
}

// workerLogAbout returns the lines of the worker pod's log that hold one of
// words, for a test that failed to say what the worker did.
func workerLogAbout(ctx context.Context, pod string, words ...string) string {
	out, err := exec.CommandContext(ctx, "kubectl", "logs", pod, "-n", "default").Output() //nolint:gosec // the pod's name is one the test read from Kubernetes
	if err != nil {
		return fmt.Sprintf("(kubectl logs %s: %v)", pod, err)
	}
	var kept []string
	for _, line := range strings.Split(string(out), "\n") {
		for _, w := range words {
			if strings.Contains(line, w) {
				kept = append(kept, line)
				break
			}
		}
	}
	return strings.Join(kept, "\n")
}

// TestE2E_Worker_AJobNameAnotherAttemptHoldsFailsTheAttemptWithoutARetry
// proves that the worker never adopts, changes or deletes a Job that is not
// its attempt's:
//
//	the worker is offline → a run of the deadline fixture starts, and its
//	Run waits unsent; its start-by time moves ten minutes on, so the worker
//	has time to come back → a Job of the name the attempt's Run names is
//	created, with other task-id and attempt labels and none of the worker's
//	→ the worker returns and gets the Run: Kubernetes has a Job of the name,
//	  whose labels are not the recipe's, so the worker creates none and seals
//	  the exit record name_taken
//	→ execution-controller stores it and fails the attempt
//	  invalid:job_name_collision, which run-controller never retries
//	→ the other Job is the same Job, with its labels and no note of the
//	  worker.
func TestE2E_Worker_AJobNameAnotherAttemptHoldsFailsTheAttemptWithoutARetry(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	clients := setupClients(t, ctx)
	defer cleanupTestData(t, ctx, clients, deadlineScheduleName)
	defer endDeadlineQuery(t, clients)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	scaleBackToOneWhenDone(t, "worker")
	var foreignJob string
	t.Cleanup(func() {
		if foreignJob == "" {
			return
		}
		if out, err := kubectlOut(context.Background(), "delete", "job", foreignJob, "--ignore-not-found"); err != nil {
			t.Logf("delete the other attempt's Job %s: %v: %s", foreignJob, err, out)
		}
	})

	o := startRunWhileWorkerOffline(t, ctx, clients)
	taskID, run := o.taskID, o.run
	require.NotEmpty(t, run.JobName)
	postponeStartBy(t, ctx, clients, run)

	// Another attempt's Job of that name, as execution-controller's own path
	// creates one: suspended, so Kubernetes runs no pod of it, and without the
	// worker's label, since every Job that carries it is the worker's own to
	// follow, judge and delete. It keeps the worker's rules, as the worker's
	// admission policy in the namespace default requires of every Job.
	foreignJob = run.JobName
	otherTask := uuid.NewString()
	foreign := ruleKeepingJob(foreignJob, "default", recordedJobImage(t, "continuo-dbt:latest").ByDigest,
		map[string]string{"task-id": otherTask, "attempt": "7"}, false)
	foreign["spec"].(map[string]any)["suspend"] = true
	out, err := kubectlApply(ctx, manifest(t, foreign))
	require.NoError(t, err, out)
	before, ok, err := getK8sJob(ctx, foreignJob)
	require.NoError(t, err)
	require.True(t, ok, "the other attempt's Job %s exists", foreignJob)

	scale(t, ctx, "worker", 1)
	back := waitForWorkerConnected(t, ctx, clients, o.connected.Epoch, 3*time.Minute)
	t.Logf("the worker is back at epoch %d", back.Epoch)

	ended := waitForTaskEnded(t, ctx, clients, taskID, deadlineTable, 5*time.Minute)
	require.Equal(t, []string{fmt.Sprintf("0:failed:%s:%s", model.FailureClassInvalid, model.FailureReasonJobNameCollision)}, ended.attempts,
		"a Job of the name with other labels fails the attempt, and nothing retries it")
	exit, err := exitOf(ctx, clients, run.Deployment)
	require.NoError(t, err)
	require.Equal(t, string(model.WorkerEndingNameTaken), exit.Ending, "execution-controller stored the worker's exit record")
	require.NotEmpty(t, exit.Digest)

	after, ok, err := getK8sJob(ctx, foreignJob)
	require.NoError(t, err)
	require.True(t, ok, "the worker deleted the other attempt's Job %s", foreignJob)
	require.Equal(t, before.Metadata.UID, after.Metadata.UID, "the other attempt's Job is the same Job")
	require.Equal(t, before.Metadata.Labels, after.Metadata.Labels, "the other attempt's Job keeps its labels")
	require.Nil(t, after.Metadata.DeletionTimestamp, "nothing deletes the other attempt's Job")
	for key := range after.Metadata.Annotations {
		require.False(t, strings.HasPrefix(key, "continuo-worker/"), "the worker noted %s on a Job that is not its attempt's", key)
	}
	jobs, err := getK8sJobs(ctx, fmt.Sprintf("task-id=%s", taskID))
	require.NoError(t, err)
	require.Empty(t, jobs.Items, "the worker created no Job of the attempt")
}

// TestE2E_Worker_ARefusalNeverStoredIsSentAgainAndRefusedAgain proves that a
// refusal leaves the worker's "done up to" below its Run until
// execution-controller stores its exit record, so a refusal lost on the way
// is asked for again:
//
//	the worker is offline → a run of the deadline fixture starts → the test
//	writes its unsent Run as one the worker cannot follow (recipe version
//	999) and parks it under another worker id, so it is not sent when the
//	worker returns; the start-by time of the attempt moves ten minutes on,
//	so no start-by time passes during the test
//	→ the worker returns and its snapshot is handled → the forward proxy holds
//	  every byte the worker sends → the Run is given back to the worker, and
//	  sent
//	→ the worker refuses it recipe_unsupported, and its exit record waits in
//	  the proxy: nothing is stored, and the saved "done up to" stays below the
//	  Run
//	→ the worker pod is deleted, then the proxy released: the record is lost
//	  (a worker that keeps running would answer from memory instead, listing
//	  the record in its snapshot and skipping the Run sent again, so only a
//	  new worker process refuses again)
//	→ the new pod connects, the Run is sent again, and the new pod refuses it
//	  again with the same answer
//	→ execution-controller stores the record and the "done up to" it carries
//	  in one transaction: the attempt fails invalid:recipe_refused once, and
//	  the saved "done up to" covers the Run.
func TestE2E_Worker_ARefusalNeverStoredIsSentAgainAndRefusedAgain(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	clients := setupClients(t, ctx)
	defer cleanupTestData(t, ctx, clients, deadlineScheduleName)
	defer endDeadlineQuery(t, clients)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	scaleBackToOneWhenDone(t, "worker")
	t.Cleanup(func() {
		if out, err := postToProxyControl(context.Background(), "release"); err != nil {
			t.Logf("release the proxy: %v: %s", err, out)
		}
	})

	o := startRunWhileWorkerOffline(t, ctx, clients)
	taskID, run := o.taskID, o.run

	postponeStartBy(t, ctx, clients, run)
	parked, err := clients.executionDB.ExecContext(ctx, `
		UPDATE worker_intents SET worker_id = 'e2e-parked', recipe = jsonb_set(recipe, '{version}', '999')
		 WHERE id = $1 AND number IS NULL`, run.ID)
	require.NoError(t, err)
	rows, err := parked.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), rows, "the Run was still unsent when the test wrote it")

	scale(t, ctx, "worker", 1)
	epoch := waitForWorkerSnapshotHandled(t, ctx, clients, o.connected.Epoch)
	pods := workerPods(t, ctx)
	require.Len(t, pods, 1)
	first := pods[0]

	proxyControl(t, ctx, "hold")
	_, err = clients.executionDB.ExecContext(ctx, `UPDATE worker_intents SET worker_id = 'worker' WHERE id = $1`, run.ID)
	require.NoError(t, err)
	_, err = clients.executionDB.ExecContext(ctx, `SELECT pg_notify('worker_intents', 'default/worker')`)
	require.NoError(t, err)
	pollUntil(t, ctx, time.Minute, 500*time.Millisecond, func() (bool, error) {
		var err error
		run, err = readRunIntent(ctx, clients, taskID, 0)
		return err == nil && run.Number.Valid, err
	}, "the Run given back to the worker was never sent")
	number := uint64(run.Number.Int64) //nolint:gosec // G115: intent numbers are positive.
	refused := waitForWorkerRefusal(t, ctx, first, number)
	t.Logf("worker pod %s refused intent %d: %s", first, number, refused)

	// The refusal's exit record waits in the proxy, so nothing is stored; and
	// sending the Run did not move the saved "done up to" past it.
	exit, err := exitOf(ctx, clients, run.Deployment)
	require.NoError(t, err)
	require.Empty(t, exit.Digest, "the refusal's exit record cannot have passed the proxy")
	lease, err := readWorkerLease(ctx, clients)
	require.NoError(t, err)
	require.Less(t, lease.DoneUpTo, run.Number.Int64, "the worker's \"done up to\" stays below a refusal not stored")

	workerReadyWhenDone(t)
	out, err := kubectlOut(ctx, "delete", "pod", first, "--wait=true")
	require.NoError(t, err, out)
	proxyControl(t, ctx, "release")
	waitForWorkerConnected(t, ctx, clients, epoch, 3*time.Minute)
	pods = workerPods(t, ctx)
	require.Len(t, pods, 1)
	second := pods[0]
	require.NotEqual(t, first, second)

	// The record and the "done up to" it carries are stored together: no read
	// sees one without the other.
	pollUntilDescribed(t, ctx, 3*time.Minute, 200*time.Millisecond, func() (bool, error) {
		var seen struct {
			Stored   bool  `db:"stored"`
			DoneUpTo int64 `db:"done_up_to"`
		}
		err := clients.executionDB.GetContext(ctx, &seen, `
			SELECT d.exit_digest IS NOT NULL AS stored, w.done_up_to
			  FROM deployments d, worker_connections w
			 WHERE d.id = $1 AND w.tenant_id = 'default' AND w.worker_id = 'worker'`, run.Deployment)
		if err != nil {
			return false, err
		}
		require.Equal(t, seen.Stored, seen.DoneUpTo >= run.Number.Int64,
			"the exit record and the \"done up to\" it carries are saved in one transaction: stored=%t, done up to %d, Run %d",
			seen.Stored, seen.DoneUpTo, run.Number.Int64)
		return seen.Stored, nil
	}, func() string { return "the refusal's exit record was never stored" })

	again := waitForWorkerRefusal(t, ctx, second, number)
	require.Equal(t, refused, again, "the new worker pod refuses the Run sent again with the same answer")
	ended := waitForTaskEnded(t, ctx, clients, taskID, deadlineTable, 5*time.Minute)
	require.Equal(t, []string{fmt.Sprintf("0:failed:%s:%s", model.FailureClassInvalid, model.FailureReasonRecipeRefused)}, ended.attempts,
		"the attempt fails once, with the refusal's reason")
	exit, err = exitOf(ctx, clients, run.Deployment)
	require.NoError(t, err)
	require.Equal(t, string(model.WorkerEndingRefused), exit.Ending)
	lease, err = readWorkerLease(ctx, clients)
	require.NoError(t, err)
	require.GreaterOrEqual(t, lease.DoneUpTo, run.Number.Int64, "the saved \"done up to\" covers the Run once its refusal is stored")
}

// workerCleanupInterval is how often the worker deletes the Jobs whose
// debugging window passed (worker/service/attempts.Config.Cleanup).
const workerCleanupInterval = time.Minute

// The worker's notes on a Job that the tests read: the sealed exit record and
// when execution-controller stored it.
const (
	exitAnnotation         = "continuo-worker/exit"
	exitStoredAtAnnotation = "continuo-worker/exit-stored-at"
)

// sealedRecord is the part of the exit record the worker seals on a Job
// (annotation continuo-worker/exit) the test reads.
type sealedRecord struct {
	Attempt string `json:"attempt"`
	Ending  string `json:"ending"`
	Digest  string `json:"digest"`
}

// TestE2E_Worker_AJobIsKeptForTheDebuggingWindowOnceItsRecordIsStored proves
// what the worker leaves on a finished Job and when it deletes it:
//
//	a single-node run of seed_table_1 succeeds on the worker
//	→ its Job carries the sealed exit record, whose digest is the one
//	  execution-controller stored, and the time execution-controller stored
//	  it; Kubernetes' own time-to-live is the debugging window
//	  (JOB_TTL_SECONDS) plus a week
//	→ the stored time is moved back to two minutes short of the debugging
//	  window → after one full cleanup interval (the worker cleans up once a
//	  minute) the Job is still there
//	→ the stored time is moved back past the debugging window
//	→ the worker's next cleanup deletes the Job.
func TestE2E_Worker_AJobIsKeptForTheDebuggingWindowOnceItsRecordIsStored(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	clients := setupClients(t, ctx)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	ttl := workerJobTTL(t, ctx)

	cleanupTestData(t, ctx, clients, "single-node-run")
	seedTopology(t, ctx, clients)
	resp, err := clients.runClient.StartSingleNodeRun(ctx, &runv1.StartSingleNodeRunRequest{RequestId: uuid.NewString(),
		ProjectName: "service-1", SchemaName: "e2e_schema", TableName: "seed_table_1", MetadataSource: "latest"})
	require.NoError(t, err, "StartSingleNodeRun(seed_table_1)")
	runID, err := uuid.Parse(resp.RunId)
	require.NoError(t, err)
	defer cleanupSingleNodeRun(t, ctx, clients, runID, resp.ScheduleName)
	verifySchedulerSucceeded(t, ctx, clients, runID)
	taskID := taskOfRun(t, ctx, clients, runID, "seed_table_1")
	var deployment uuid.UUID
	require.NoError(t, clients.executionDB.GetContext(ctx, &deployment,
		`SELECT id FROM deployments WHERE task_id = $1 AND attempt = 0 AND mode = 'production'`, taskID))
	exit, err := exitOf(ctx, clients, deployment)
	require.NoError(t, err)
	require.NotEmpty(t, exit.Digest, "execution-controller stored the attempt's exit record")

	// The worker notes the stored time once execution-controller answered
	// that it stored the record.
	var job k8sJob
	pollUntil(t, ctx, time.Minute, time.Second, func() (bool, error) {
		jobs, err := getK8sJobs(ctx, fmt.Sprintf("task-id=%s,attempt=0", taskID))
		if err != nil || len(jobs.Items) != 1 {
			return false, err
		}
		job = jobs.Items[0]
		return job.Metadata.Annotations[exitStoredAtAnnotation] != "", nil
	}, fmt.Sprintf("the Job of task %s never carried the time its exit record was stored", taskID))
	var sealed sealedRecord
	require.NoError(t, json.Unmarshal([]byte(job.Metadata.Annotations[exitAnnotation]), &sealed),
		"the Job %s carries the sealed exit record", job.Metadata.Name)
	require.Equal(t, exit.Digest, sealed.Digest, "the record sealed on the Job is the one execution-controller stored")
	require.Equal(t, deployment.String(), sealed.Attempt)
	require.Equal(t, exit.Ending, sealed.Ending)
	storedAt, err := time.Parse(time.RFC3339Nano, job.Metadata.Annotations[exitStoredAtAnnotation])
	require.NoError(t, err)
	require.NotNil(t, job.Spec.TTLSecondsAfterFinished)
	require.Equal(t, int64((ttl + 7*24*time.Hour).Seconds()), *job.Spec.TTLSecondsAfterFinished,
		"Kubernetes deletes the Job only a week past the debugging window, when the worker never did")
	t.Logf("Job %s keeps its record, stored at %s, for the debugging window of %s", job.Metadata.Name, storedAt.Format(time.RFC3339), ttl)

	storedAgo := func(ago time.Duration) {
		t.Helper()
		at := time.Now().Add(-ago).UTC().Format(time.RFC3339Nano)
		out, err := kubectlOut(ctx, "annotate", "job", job.Metadata.Name, exitStoredAtAnnotation+"="+at, "--overwrite")
		require.NoError(t, err, out)
	}

	// Within its debugging window the Job outlives a whole cleanup interval.
	storedAgo(ttl - 2*time.Minute)
	time.Sleep(workerCleanupInterval + 10*time.Second)
	kept, ok, err := getK8sJob(ctx, job.Metadata.Name)
	require.NoError(t, err)
	require.True(t, ok, "the worker deleted Job %s within its debugging window", job.Metadata.Name)
	require.Nil(t, kept.Metadata.DeletionTimestamp, "the worker is deleting Job %s within its debugging window", job.Metadata.Name)

	storedAgo(ttl + time.Minute)
	// One cleanup interval, and the seconds its listing and deletion take.
	moved := time.Now()
	pollUntil(t, ctx, workerCleanupInterval+20*time.Second, time.Second, func() (bool, error) {
		got, ok, err := getK8sJob(ctx, job.Metadata.Name)
		return err == nil && (!ok || got.Metadata.DeletionTimestamp != nil), err
	}, fmt.Sprintf("the worker's next cleanup did not delete Job %s once its debugging window passed", job.Metadata.Name))
	t.Logf("the worker deleted Job %s %s after its stored time moved back", job.Metadata.Name, time.Since(moved).Round(time.Second))
}
