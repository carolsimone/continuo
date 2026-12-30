package e2e

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// The break-on-purpose tests of the worker connection run the deadline fixture,
// service-1's ftable_deadline: a dbt model the worker runs, which sleeps for
// ten minutes under a task timeout of one minute, so its pod runs until its
// deadline (the start timeout plus that minute, from the moment it is on a
// machine) and Kubernetes stops it there.
// That gives each test a Job that is running while it breaks something, and an
// ending that needs no help: the attempt fails timeout:deadline_exceeded, which
// run-controller never retries.

// runningAttempt is attempt 0 of the deadline fixture's task, running in the
// worker's cluster.
type runningAttempt struct {
	runID  uuid.UUID
	taskID uuid.UUID
	job    k8sJob
	// deployment is the id of execution-controller's row of the attempt.
	deployment uuid.UUID
}

// startRunningAttempt starts a run of the deadline schedule and waits until
// execution-controller knows its first attempt as running, which it learns from
// the worker once the attempt's main container started.
func startRunningAttempt(t *testing.T, ctx context.Context, clients *testClients) runningAttempt {
	t.Helper()
	cleanupTestData(t, ctx, clients, deadlineScheduleName)
	waitForRunControllerLiveRelease(t, ctx, clients, seedTopology(t, ctx, clients))

	resp, err := clients.runClient.StartRun(ctx, &runv1.StartRunRequest{RequestId: uuid.NewString(), ScheduleName: deadlineScheduleName})
	require.NoError(t, err, "StartRun(%s)", deadlineScheduleName)
	runID, err := uuid.Parse(resp.RunId)
	require.NoError(t, err, "StartRun must return the run's id")
	a := runningAttempt{runID: runID, taskID: taskOfRun(t, ctx, clients, runID, deadlineTable)}
	a.job = waitForAttemptJob(t, ctx, a.taskID, 0, 3*time.Minute)

	pollUntil(t, ctx, 3*time.Minute, time.Second, func() (bool, error) {
		var row struct {
			ID     uuid.UUID `db:"id"`
			Status string    `db:"status"`
		}
		err := clients.executionDB.GetContext(ctx, &row, `SELECT id, status FROM deployments WHERE task_id = $1 AND attempt = 0 AND mode = 'production'`, a.taskID)
		if err != nil {
			return false, nil
		}
		a.deployment = row.ID
		return row.Status == "running", nil
	}, "execution-controller never knew the attempt as running")
	t.Logf("attempt 0 of task %s runs in Job %s", a.taskID, a.job.Metadata.Name)
	return a
}

// attemptExit is what execution-controller stored of an attempt's exit record.
type attemptExit struct {
	Ending string `db:"exit_ending"`
	Digest string `db:"exit_digest"`
}

// exitOf reads the exit record execution-controller stored of the attempt, or
// an empty one when it holds none.
func exitOf(ctx context.Context, clients *testClients, deployment uuid.UUID) (attemptExit, error) {
	var e attemptExit
	err := clients.executionDB.GetContext(ctx, &e,
		`SELECT coalesce(exit_ending, '') AS exit_ending, coalesce(exit_digest, '') AS exit_digest FROM deployments WHERE id = $1`, deployment)
	return e, err
}

// scale sets the replicas of a Deployment of the default namespace.
func scale(t *testing.T, ctx context.Context, deployment string, replicas int) {
	t.Helper()
	out, err := kubectlOut(ctx, "scale", "deployment/"+deployment, fmt.Sprintf("--replicas=%d", replicas))
	require.NoError(t, err, out)
}

// scaleBackToOneWhenDone scales the Deployment back to one replica once the
// test ends, whatever it scaled it to, and waits until its pod is Ready: a
// worker pod is Ready once its start-up checks passed, so the next test finds
// a worker that takes work.
func scaleBackToOneWhenDone(t *testing.T, deployment string) {
	t.Helper()
	t.Cleanup(func() {
		if out, err := kubectlOut(context.Background(), "scale", "deployment/"+deployment, "--replicas=1"); err != nil {
			t.Logf("scale %s back to one replica: %v: %s", deployment, err, out)
		}
		rolledOutWhenDone(deployment)
	})
}

// rolledOutWhenDone waits, at most 5 minutes, until the Deployment's pod is
// Ready, and logs when it is not.
func rolledOutWhenDone(deployment string) {
	if out, err := kubectlOut(context.Background(), "rollout", "status", "deployment/"+deployment, "--timeout=300s"); err != nil {
		fmt.Printf("the pod of %s is not Ready after the test: %v: %s\n", deployment, err, out)
	}
}

// workerReadyWhenDone waits, once the test ends, until the worker's pod is
// Ready: a test that restarted the worker leaves the next test a worker whose
// start-up checks passed.
func workerReadyWhenDone(t *testing.T) {
	t.Helper()
	t.Cleanup(func() { rolledOutWhenDone("worker") })
}

// workerPods names the worker's pods.
func workerPods(t *testing.T, ctx context.Context) []string {
	t.Helper()
	out, err := kubectlOut(ctx, "get", "pods", "-l", "app=worker", "-o", "jsonpath={.items[*].metadata.name}")
	require.NoError(t, err, out)
	return strings.Fields(out)
}

// waitForJobEnded waits until the Job has ended: Kubernetes marked it Complete
// or Failed, or it is gone, which is what the worker's own deadline enforcement
// leaves when it deletes a Job that Kubernetes has not stopped.
func waitForJobEnded(t *testing.T, ctx context.Context, name string, timeout time.Duration) {
	t.Helper()
	pollUntil(t, ctx, timeout, 2*time.Second, func() (bool, error) {
		job, ok, err := getK8sJob(ctx, name)
		return err == nil && (!ok || job.finished()), err
	}, fmt.Sprintf("Job %s never ended", name))
}

// TestE2E_Worker_ADroppedConnectionLosesNoExitRecord proves that an attempt
// runs on, and ends, while nobody is connected, and that its exit record
// arrives once the connection is back:
//
//	a Job of the worker runs → the worker's only way to execution-controller,
//	the forward proxy's container, is stopped → the lease is released and the
//	worker cannot connect
//	→ Kubernetes stops the pod at its deadline, with execution-controller still
//	  holding the attempt as running
//	→ the proxy returns → the worker connects at a higher epoch and sends its
//	  snapshot, then the attempt's exit record
//	→ the attempt fails timeout:deadline_exceeded, with the exit record stored.
func TestE2E_Worker_ADroppedConnectionLosesNoExitRecord(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	// The pod's deadline (start timeout + 1m), the reconnect wait (up to 1m),
	// the log's delivery and the topology, with headroom.
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Minute)
	defer cancel()
	clients := setupClients(t, ctx)
	defer cleanupTestData(t, ctx, clients, deadlineScheduleName)
	defer endDeadlineQuery(t, clients)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	t.Cleanup(func() { startContainer(t, context.Background(), workerProxyContainer) })
	startTimeout := jobStartTimeout(t, ctx)

	a := startRunningAttempt(t, ctx, clients)
	connected := waitForWorkerConnected(t, ctx, clients, 0, 3*time.Minute)

	stopContainer(t, ctx, workerProxyContainer)
	var last workerLease
	pollUntilDescribed(t, ctx, 3*time.Minute, time.Second, func() (bool, error) {
		l, err := readWorkerLease(ctx, clients)
		last = l
		return err == nil && !l.HeldBy.Valid && l.DisconnectedSince.Valid, err
	}, func() string { return "the dropped connection never released the lease: " + last.String() })

	// The Job ends at its pod's deadline while nobody is connected, and
	// execution-controller still holds the attempt as running.
	waitForJobEnded(t, ctx, a.job.Metadata.Name, startTimeout+deadlineTimeoutMinutes*time.Minute+3*time.Minute)
	exit, err := exitOf(ctx, clients, a.deployment)
	require.NoError(t, err)
	require.Empty(t, exit.Digest, "no exit record can have arrived while the connection was down")

	startContainer(t, ctx, workerProxyContainer)
	back := waitForWorkerConnected(t, ctx, clients, connected.Epoch, 5*time.Minute)
	t.Logf("the worker holds its lease again at epoch %d (was %d)", back.Epoch, connected.Epoch)

	ended := waitForTaskEnded(t, ctx, clients, a.taskID, deadlineTable, 8*time.Minute)
	require.Equal(t, []string{"0:failed:timeout:deadline_exceeded"}, ended.attempts,
		"the exit record that arrived after the reconnect settles the attempt, and nothing retries it")
	exit, err = exitOf(ctx, clients, a.deployment)
	require.NoError(t, err)
	require.Equal(t, "deadline_exceeded", exit.Ending)
	require.NotEmpty(t, exit.Digest)
}

// TestE2E_Worker_ARestartedWorkerPodAdoptsItsJobs proves that the worker keeps
// no state of its own that a restart loses:
//
//	a Job of the worker runs → the worker pod is deleted → the new pod finds
//	the Job by its labels and notes, connects with the identity the old pod
//	kept, and lists the attempt in its snapshot
//	→ execution-controller keeps the attempt (it does not fail it job_missing)
//	→ the Job ends at its deadline and the new pod sends the exit record
//	→ the attempt fails timeout:deadline_exceeded, the same Job all along.
func TestE2E_Worker_ARestartedWorkerPodAdoptsItsJobs(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Minute)
	defer cancel()
	clients := setupClients(t, ctx)
	defer cleanupTestData(t, ctx, clients, deadlineScheduleName)
	defer endDeadlineQuery(t, clients)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)

	a := startRunningAttempt(t, ctx, clients)
	connected := waitForWorkerConnected(t, ctx, clients, 0, 3*time.Minute)
	before := workerPods(t, ctx)
	require.Len(t, before, 1)

	workerReadyWhenDone(t)
	out, err := kubectlOut(ctx, "delete", "pod", "-l", "app=worker", "--wait=true")
	require.NoError(t, err, out)
	back := waitForWorkerConnected(t, ctx, clients, connected.Epoch, 3*time.Minute)
	after := workerPods(t, ctx)
	require.Len(t, after, 1)
	require.NotEqual(t, before[0], after[0], "a new pod replaced the old one")
	t.Logf("pod %s replaced pod %s; the lease is at epoch %d", after[0], before[0], back.Epoch)

	// The same Job, still the attempt's only one.
	jobs, err := getK8sJobs(ctx, fmt.Sprintf("task-id=%s,attempt=0", a.taskID))
	require.NoError(t, err)
	require.Len(t, jobs.Items, 1)
	require.Equal(t, a.job.Metadata.Name, jobs.Items[0].Metadata.Name)
	require.True(t, a.job.Metadata.CreationTimestamp.Equal(jobs.Items[0].Metadata.CreationTimestamp), "the new pod created no Job of its own")

	ended := waitForTaskEnded(t, ctx, clients, a.taskID, deadlineTable, 8*time.Minute)
	require.Equal(t, []string{"0:failed:timeout:deadline_exceeded"}, ended.attempts,
		"the attempt ends with the new pod's exit record: not job_missing, and not retried")
	exit, err := exitOf(ctx, clients, a.deployment)
	require.NoError(t, err)
	require.Equal(t, "deadline_exceeded", exit.Ending)
}

// TestE2E_Worker_TheLeaseMovesWhenItsInstanceStops proves that stopping the
// execution-controller instance that holds the worker's lease loses no
// attempt:
//
//	two execution-controller instances, the compose containers
//	execution-controller and execution-controller-2 → a Job of the worker runs
//	→ the container of the instance that holds the worker's lease is stopped
//	→ the worker connects to the other through the proxy, whose lookup of
//	  execution-controller now reaches it alone, at a higher epoch
//	→ the attempt ends timeout:deadline_exceeded with the exit record the
//	  worker sent over its new connection, and is not retried.
//
// When it ends, execution-controller-2 is stopped and execution-controller runs
// again and holds the worker's lease.
func TestE2E_Worker_TheLeaseMovesWhenItsInstanceStops(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Minute)
	defer cancel()
	clients := setupClients(t, ctx)
	defer cleanupTestData(t, ctx, clients, deadlineScheduleName)
	defer endDeadlineQuery(t, clients)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	t.Cleanup(func() { restoreOneExecutionControllerInstance(t, clients) })

	startExecutionControllerInstance(t, ctx, secondExecutionControllerContainer)
	require.ElementsMatch(t, []string{executionControllerContainer, secondExecutionControllerContainer},
		executionControllerInstances(t, ctx), "both execution-controller instances run")

	a := startRunningAttempt(t, ctx, clients)
	held := waitForWorkerConnected(t, ctx, clients, 0, 3*time.Minute)
	holder := held.HeldBy.String
	require.Contains(t, executionControllerInstances(t, ctx), holder)
	t.Logf("instance %s holds the worker's lease at epoch %d", holder, held.Epoch)

	stopContainer(t, ctx, holder)

	moved := waitForWorkerConnected(t, ctx, clients, held.Epoch, 3*time.Minute)
	require.NotEqual(t, holder, moved.HeldBy.String, "the worker's lease moved to another instance")
	require.Contains(t, executionControllerInstances(t, ctx), moved.HeldBy.String)
	t.Logf("instance %s holds the worker's lease at epoch %d", moved.HeldBy.String, moved.Epoch)

	ended := waitForTaskEnded(t, ctx, clients, a.taskID, deadlineTable, 8*time.Minute)
	require.Equal(t, []string{"0:failed:timeout:deadline_exceeded"}, ended.attempts,
		"the attempt ends with the exit record the worker sent to the new instance: not job_missing, and not retried")
	exit, err := exitOf(ctx, clients, a.deployment)
	require.NoError(t, err)
	require.Equal(t, "deadline_exceeded", exit.Ending)
}

// TestE2E_Worker_AJobDeletedWhileTheWorkerPodIsDownFailsJobMissing proves what
// execution-controller does about an attempt whose Job no worker watched go:
//
//	a Job of the worker runs → the worker is scaled to zero → the Job is deleted
//	→ the worker returns and sends its snapshot, which does not list the attempt
//	→ at the snapshot's end execution-controller fails attempt 0 infra:job_missing
//	  and writes its Stop in the same transaction
//	→ the Stop reaches the worker before the retry's Run
//	→ run-controller retries: attempt 1 gets a Job, and attempt 0 has none.
func TestE2E_Worker_AJobDeletedWhileTheWorkerPodIsDownFailsJobMissing(t *testing.T) {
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

	a := startRunningAttempt(t, ctx, clients)
	connected := waitForWorkerConnected(t, ctx, clients, 0, 3*time.Minute)

	scale(t, ctx, "worker", 0)
	pollUntil(t, ctx, 3*time.Minute, time.Second, func() (bool, error) {
		return len(workerPods(t, ctx)) == 0, nil
	}, "the worker pod never went away")
	out, err := kubectlOut(ctx, "delete", "job", a.job.Metadata.Name, "--cascade=foreground", "--wait=true")
	require.NoError(t, err, out)
	scale(t, ctx, "worker", 1)
	waitForWorkerConnected(t, ctx, clients, connected.Epoch, 3*time.Minute)

	// At the snapshot's end the attempt fails job_missing, an infrastructure
	// failure run-controller retries.
	var rows []string
	pollUntilDescribed(t, ctx, 3*time.Minute, 2*time.Second, func() (bool, error) {
		var err error
		rows, err = attemptRows(ctx, clients, a.taskID)
		return err == nil && len(rows) > 0 && rows[0] == "0:failed:infra:job_missing", err
	}, func() string { return fmt.Sprintf("attempt 0 never failed job_missing: %v", rows) })

	// Its Stop was written in the same transaction, and the worker received it.
	pollUntilDescribed(t, ctx, 3*time.Minute, time.Second, func() (bool, error) {
		var numbered bool
		err := clients.executionDB.GetContext(ctx, &numbered,
			`SELECT number IS NOT NULL FROM worker_intents WHERE kind = 'stop' AND deployment_id = $1`, a.deployment)
		return err == nil && numbered, nil
	}, func() string { return "no numbered Stop of attempt 0" })

	// The retry runs, and the lost attempt has no Job beside it.
	retry := waitForAttemptJob(t, ctx, a.taskID, 1, 5*time.Minute)
	old, err := getK8sJobs(ctx, fmt.Sprintf("task-id=%s,attempt=0", a.taskID))
	require.NoError(t, err)
	require.Empty(t, old.Items, "attempt 0's Job stays deleted")
	require.NotEqual(t, a.job.Metadata.Name, retry.Metadata.Name)

	ended := waitForTaskEnded(t, ctx, clients, a.taskID, deadlineTable, 10*time.Minute)
	require.Equal(t, []string{"0:failed:infra:job_missing", "1:failed:timeout:deadline_exceeded"}, ended.attempts)
}

// TestE2E_Worker_ACancelWhileTheWorkerIsOfflineStopsItsJobWhenItReturns
// proves that a run cancelled while its worker is offline is stopped through
// the worker, once it is back:
//
//	a Job of the worker runs → the worker is scaled to zero, so its connection
//	closes and the lease is released → the run is cancelled
//	→ execution-controller moves attempt 0 to terminating and writes one
//	  StopRun naming it, with no number, and deletes nothing itself: the Job
//	  still runs
//	→ the worker returns → the StopRun is numbered and sent after its snapshot
//	→ the worker deletes the Job and waits until its pod is gone, then sends
//	  the exit record stopped, long before the Job's own deadline
//	→ attempt 0 ends stopped and the run ends cancelled.
func TestE2E_Worker_ACancelWhileTheWorkerIsOfflineStopsItsJobWhenItReturns(t *testing.T) {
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

	a := startRunningAttempt(t, ctx, clients)
	connected := waitForWorkerConnected(t, ctx, clients, 0, 3*time.Minute)

	takeWorkerOffline(t, ctx, clients)

	callCancelEndpoint(t, ctx, a.runID.String(), "cancel while the worker is offline")

	// The cancel commits with no worker to tell: one StopRun of the run, with
	// no number, names the attempt, which waits terminating; its Job runs on.
	type stopRun struct {
		Numbered bool   `db:"numbered"`
		Attempts string `db:"attempts"`
	}
	var sr stopRun
	pollUntilDescribed(t, ctx, time.Minute, 500*time.Millisecond, func() (bool, error) {
		err := clients.executionDB.GetContext(ctx, &sr, `SELECT number IS NOT NULL AS numbered, attempts::text AS attempts
			FROM worker_intents WHERE kind = 'stop_run' AND run_id = $1`, a.runID)
		return err == nil, nil
	}, func() string { return "the cancel wrote no StopRun of the run" })
	require.False(t, sr.Numbered, "no instance holds the worker's lease, so the StopRun is not sent")
	require.Contains(t, sr.Attempts, a.deployment.String())
	var status string
	require.NoError(t, clients.executionDB.GetContext(ctx, &status, `SELECT status FROM deployments WHERE id = $1`, a.deployment))
	require.Equal(t, "terminating", status)
	jobs, err := getK8sJobs(ctx, fmt.Sprintf("task-id=%s,attempt=0", a.taskID))
	require.NoError(t, err)
	require.Len(t, jobs.Items, 1, "execution-controller deletes no Job of the worker")
	require.False(t, jobs.Items[0].finished(), "the Job still runs while the worker is offline")

	scale(t, ctx, "worker", 1)
	back := waitForWorkerConnected(t, ctx, clients, connected.Epoch, 3*time.Minute)
	// The StopRun must reach the worker before the pod's own deadline (the
	// start timeout plus the fixture's one-minute task timeout), or the Job
	// ends deadline_exceeded on its own; the log shows how much was used.
	t.Logf("the worker is back at epoch %d, %s after the Job was created; its pod's deadline is %s after it got its machine",
		back.Epoch, time.Since(a.job.Metadata.CreationTimestamp).Round(time.Second), jobStartTimeout(t, ctx)+deadlineTimeoutMinutes*time.Minute)

	ended := waitForTaskEnded(t, ctx, clients, a.taskID, deadlineTable, 5*time.Minute)
	require.Equal(t, []string{"0:stopped"}, ended.attempts,
		"the worker's stop ends the attempt, not the Job's deadline")
	exit, err := exitOf(ctx, clients, a.deployment)
	require.NoError(t, err)
	require.Equal(t, "stopped", exit.Ending)
	waitForJobEnded(t, ctx, a.job.Metadata.Name, time.Minute)
	verifySchedulerCancelled(t, ctx, clients, a.runID)
}

// postToProxyControl posts to path on worker-proxy's control port
// (tests/e2e/worker-proxy), which the proxy's container alone reaches, from
// inside that container.
func postToProxyControl(ctx context.Context, path string) (string, error) {
	return dockerOut(ctx, "exec", workerProxyContainer, "wget", "-q", "-O", "-", "--post-data=", "http://127.0.0.1:3130/"+path)
}

// proxyControl asks worker-proxy to hold or release the tunnels.
func proxyControl(t *testing.T, ctx context.Context, action string) {
	t.Helper()
	out, err := postToProxyControl(ctx, action)
	require.NoError(t, err, out)
}

// TestE2E_Worker_AnUnansweredRunFailsWorkerOfflineAndItsRetryWaitsForTheStop
// proves that a Run whose answer never arrives fails fast, and that its retry
// never runs beside it:
//
//	the proxy holds every byte the worker sends → the run starts, and the
//	worker gets the Run and creates the Job, but its "accepted" waits in the
//	proxy → the worker is scaled to zero and the proxy released, so the
//	answer is lost and the worker is offline
//	→ 30 seconds after the Run's start-by time, not before, attempt 0 fails
//	  infra:worker_offline, and a Stop of it is written in the same
//	  transaction, since the Run was sent
//	→ run-controller retries; the worker returns and gets the Stop of attempt
//	  0, numbered before the Run of attempt 1: it deletes attempt 0's Job and
//	  waits until its pod is gone before it creates attempt 1's
//	→ attempt 1 runs to the fixture's deadline.
func TestE2E_Worker_AnUnansweredRunFailsWorkerOfflineAndItsRetryWaitsForTheStop(t *testing.T) {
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
	t.Cleanup(func() {
		if out, err := postToProxyControl(context.Background(), "release"); err != nil {
			t.Logf("release the proxy: %v: %s", err, out)
		}
		defer rolledOutWhenDone("worker")
		if out, err := kubectlOut(context.Background(), "scale", "deployment/worker", "--replicas=1"); err != nil {
			t.Logf("scale the worker back to one replica: %v: %s", err, out)
		}
	})

	cleanupTestData(t, ctx, clients, deadlineScheduleName)
	waitForRunControllerLiveRelease(t, ctx, clients, seedTopology(t, ctx, clients))
	connected := waitForWorkerConnected(t, ctx, clients, 0, 3*time.Minute)

	proxyControl(t, ctx, "hold")
	resp, err := clients.runClient.StartRun(ctx, &runv1.StartRunRequest{RequestId: uuid.NewString(), ScheduleName: deadlineScheduleName})
	require.NoError(t, err, "StartRun(%s)", deadlineScheduleName)
	runID, err := uuid.Parse(resp.RunId)
	require.NoError(t, err)
	taskID := taskOfRun(t, ctx, clients, runID, deadlineTable)
	job := waitForAttemptJob(t, ctx, taskID, 0, 40*time.Second)

	scale(t, ctx, "worker", 0)
	pollUntil(t, ctx, 3*time.Minute, time.Second, func() (bool, error) {
		return len(workerPods(t, ctx)) == 0, nil
	}, "the worker pod never went away")
	proxyControl(t, ctx, "release")

	// execution-controller never heard that the Job exists: the attempt waits
	// for an answer, starting and not accepted.
	type attemptRow struct {
		ID        uuid.UUID  `db:"id"`
		Status    string     `db:"status"`
		Accepted  bool       `db:"accepted"`
		StartBy   time.Time  `db:"start_by"`
		OutcomeAt *time.Time `db:"outcome_at"`
	}
	read := func() (attemptRow, error) {
		var row attemptRow
		err := clients.executionDB.GetContext(ctx, &row, `SELECT id, status, deployed_at IS NOT NULL AS accepted, start_by, outcome_at
			FROM deployments WHERE task_id = $1 AND attempt = 0 AND mode = 'production'`, taskID)
		return row, err
	}
	first, err := read()
	require.NoError(t, err)
	require.False(t, first.Accepted, "the worker's answer was lost in the proxy")

	var rows []string
	pollUntilDescribed(t, ctx, 3*time.Minute, time.Second, func() (bool, error) {
		var err error
		rows, err = attemptRows(ctx, clients, taskID)
		return err == nil && len(rows) > 0 && rows[0] == "0:failed:infra:worker_offline", err
	}, func() string { return fmt.Sprintf("attempt 0 never failed worker_offline: %v", rows) })
	failed, err := read()
	require.NoError(t, err)
	require.NotNil(t, failed.OutcomeAt)
	require.GreaterOrEqual(t, failed.OutcomeAt.Sub(failed.StartBy), 30*time.Second,
		"an unanswered Run fails 30 seconds after its start-by time, not at it")
	type intent struct {
		Kind     string `db:"kind"`
		Numbered bool   `db:"numbered"`
	}
	var intents []intent
	require.NoError(t, clients.executionDB.SelectContext(ctx, &intents, `SELECT kind, number IS NOT NULL AS numbered
		FROM worker_intents WHERE deployment_id = $1 ORDER BY id`, first.ID))
	require.Equal(t, []intent{{Kind: "run", Numbered: true}, {Kind: "stop", Numbered: false}}, intents,
		"the Run was sent, so the failure wrote a Stop, which waits for the worker")

	scale(t, ctx, "worker", 1)
	back := waitForWorkerConnected(t, ctx, clients, connected.Epoch, 3*time.Minute)
	// The Stop must reach the worker before the own deadline of attempt 0's pod
	// (the start timeout plus the fixture's one-minute task timeout), or the Job
	// ends on its own and the Stop finds nothing to stop; the log shows the
	// margin.
	t.Logf("the worker is back at epoch %d, %s after attempt 0's Job was created; its pod's deadline is %s after it got its machine",
		back.Epoch, time.Since(job.Metadata.CreationTimestamp).Round(time.Second), jobStartTimeout(t, ctx)+deadlineTimeoutMinutes*time.Minute)

	retry := waitForAttemptJob(t, ctx, taskID, 1, 5*time.Minute)
	pods, err := getK8sPods(ctx, fmt.Sprintf("task-id=%s,attempt=0", taskID))
	require.NoError(t, err)
	// A pod of attempt 0 still listed has finished, and its containers ended no
	// later than attempt 1's Job was created (both times to the second).
	for _, p := range pods.Items {
		require.NotContains(t, []string{"Pending", "Running"}, p.Status.Phase,
			"attempt 0's pod %s still runs beside attempt 1's Job %s", p.Metadata.Name, retry.Metadata.Name)
		for _, c := range append(p.Status.InitContainerStatuses, p.Status.ContainerStatuses...) {
			if end := c.State.Terminated; end != nil {
				require.False(t, end.FinishedAt.After(retry.Metadata.CreationTimestamp),
					"attempt 0's container %s ended at %s, after attempt 1's Job was created at %s", c.Name, end.FinishedAt, retry.Metadata.CreationTimestamp)
			}
		}
	}
	old, err := getK8sJobs(ctx, fmt.Sprintf("task-id=%s,attempt=0", taskID))
	require.NoError(t, err)
	if len(old.Items) == 0 || !old.Items[0].finished() {
		t.Logf("attempt 0's Job was stopped by the worker's Stop (gone or being deleted, not ended by its own deadline)")
	} else {
		t.Logf("attempt 0's Job had already ended on its own deadline before the Stop reached the worker; the Stop found nothing to stop")
	}
	var stopBeforeRetry bool
	require.NoError(t, clients.executionDB.GetContext(ctx, &stopBeforeRetry, `
		SELECT s.number < r.number FROM worker_intents s, worker_intents r, deployments d
		WHERE s.deployment_id = $1 AND s.kind = 'stop'
		  AND d.task_id = $2 AND d.attempt = 1 AND d.mode = 'production' AND r.deployment_id = d.id AND r.kind = 'run'`,
		first.ID, taskID))
	require.True(t, stopBeforeRetry, "the worker acts on attempt 0's Stop before attempt 1's Run")

	ended := waitForTaskEnded(t, ctx, clients, taskID, deadlineTable, 10*time.Minute)
	require.Equal(t, []string{"0:failed:infra:worker_offline", "1:failed:timeout:deadline_exceeded"}, ended.attempts)
}
