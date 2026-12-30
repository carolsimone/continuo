package e2e

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/stretchr/testify/require"
)

// defaultMaxMemory is the memory of the maximum Job size the suite's worker
// runs with (k8s/worker-settings.yaml), the chart's default.
const defaultMaxMemory = "8Gi"

// settingsManifest is the worker's settings ConfigMap (k8s/worker-settings.yaml,
// WORKER_SETTINGS_CONFIGMAP in k8s/worker-deployment.yaml) with its pause
// switch on or off and maxMemory as the most memory a team may ask for one of
// its nodes.
func settingsManifest(paused bool, maxMemory string) []byte {
	return fmt.Appendf(nil, `apiVersion: v1
kind: ConfigMap
metadata:
  name: continuo-worker-settings
  namespace: default
data:
  paused: "%t"
  maxJobSize: '{"default":{"cpu":"4","memory":"%s"},"projects":{}}'
`, paused, maxMemory)
}

// setPaused turns the worker's pause switch on or off, as a customer would,
// and waits until the worker reported the change to execution-controller:
// not ready with the failed check pause, or ready.
func setPaused(t *testing.T, ctx context.Context, clients *testClients, paused bool) {
	t.Helper()
	out, err := kubectlApply(ctx, settingsManifest(paused, defaultMaxMemory))
	require.NoError(t, err, out)
	pollUntil(t, ctx, time.Minute, 500*time.Millisecond, func() (bool, error) {
		ready, failed, err := workerChecks(ctx, clients)
		if paused {
			return !ready && failed == string(model.WorkerCheckPause), err
		}
		return ready && failed == "", err
	}, fmt.Sprintf("the worker never reported the pause switch set to %t", paused))
}

// TestE2E_Worker_APauseLetsRunningJobsFinishAndRefusesNewRuns proves that the
// customer's pause switch stops new work and nothing else, with no restart:
//
//	a Job of the deadline fixture runs → the settings ConfigMap's key paused
//	is set to "true" → the worker reports itself not ready, naming the check
//	pause, while Kubernetes still counts its pod Ready
//	→ a single-node run of service-1's seed_table_1 fails every attempt
//	  infra:worker_not_ready, its message saying the worker is paused
//	→ the running Job runs on to its own deadline: the attempt fails
//	  timeout:deadline_exceeded from the worker's exit record, not stopped
//	→ the key is set to "false" → the worker is ready and the next run
//	  succeeds
//	→ throughout, the worker is the same pod, never restarted.
func TestE2E_Worker_APauseLetsRunningJobsFinishAndRefusesNewRuns(t *testing.T) {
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
	cleanupTestData(t, ctx, clients, "single-node-run")
	waitForWorkerConnected(t, ctx, clients, 0, 3*time.Minute)
	pods := workerPods(t, ctx)
	require.Len(t, pods, 1)
	pod := pods[0]
	restarts := workerRestarts(t, ctx, pod)
	startTimeout := jobStartTimeout(t, ctx)
	// Whatever happens, the worker ends the test not paused.
	t.Cleanup(func() {
		if out, err := kubectlApply(context.Background(), settingsManifest(false, defaultMaxMemory)); err != nil {
			t.Logf("turn the worker's pause off: %v: %s", err, out)
		}
	})

	// 1. A Job runs; the customer pauses the worker.
	running := startRunningAttempt(t, ctx, clients)
	setPaused(t, ctx, clients, true)
	ready, err := workerPodReady(ctx, pod)
	require.NoError(t, err)
	require.True(t, ready, "a paused worker is a healthy pod: Kubernetes still counts it Ready")

	// 2. Every new Run is refused, naming the pause, and tried again.
	_, taskID := runPolicyNode(t, ctx, clients)
	ended := waitForTaskEnded(t, ctx, clients, taskID, policyTable, 5*time.Minute)
	require.Equal(t, "failed", ended.status)
	for _, row := range ended.attempts {
		require.True(t, strings.HasSuffix(row, fmt.Sprintf(":failed:%s:%s", model.FailureClassInfra, model.FailureReasonWorkerNotReady)),
			"every attempt is refused while the worker is paused: %v", ended.attempts)
	}
	require.Greater(t, len(ended.attempts), 1, "run-controller tries a worker_not_ready attempt again")
	require.Contains(t, attemptError(t, ctx, clients, taskID, 0), "worker not ready: paused by the customer")

	// 3. The Job that ran when the pause began runs on to its own end, and its
	// exit record reaches execution-controller as usual.
	ended = waitForTaskEnded(t, ctx, clients, running.taskID, deadlineTable, startTimeout+deadlineTimeoutMinutes*time.Minute+5*time.Minute)
	require.Equal(t, []string{"0:failed:timeout:deadline_exceeded"}, ended.attempts,
		"the pause neither stops nor deletes a running Job: it ends at its own deadline")
	exit, err := exitOf(ctx, clients, running.deployment)
	require.NoError(t, err)
	require.Equal(t, "deadline_exceeded", exit.Ending)
	require.NotEmpty(t, exit.Digest, "the exit record is stored")
	ready, err = workerPodReady(ctx, pod)
	require.NoError(t, err)
	require.True(t, ready, "Kubernetes counts the paused worker's pod Ready throughout")

	// 4. The pause ends: the worker takes work again, with no restart.
	setPaused(t, ctx, clients, false)
	runID, _ := runPolicyNode(t, ctx, clients)
	verifySchedulerSucceeded(t, ctx, clients, runID)

	require.Equal(t, []string{pod}, workerPods(t, ctx), "the worker is the same pod")
	require.Equal(t, restarts, workerRestarts(t, ctx, pod), "the worker never restarted")
}
