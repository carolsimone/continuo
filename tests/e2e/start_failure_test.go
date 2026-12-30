package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/topologyartifact"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

const (
	// missingImageTable is a node the missing-image test adds to the default
	// topology. Its image is named by a digest no registry holds, so no attempt
	// of it reaches a container and no dbt project needs a model of it.
	missingImageTable = "missing_image_probe"
	// missingImageSchedule is that node's schedule and nothing else's.
	missingImageSchedule = "e2e-missing-image"

	// neverStartsTable is the default topology's node the machine-timeout and
	// start-timeout tests run: a model that succeeds whenever its pod starts.
	neverStartsTable = "ftable_a"
	// neverStartsSecret holds the warehouse login of that node's project, which
	// every pod of the node mounts.
	neverStartsSecret = "continuo-warehouse-service-1" //nolint:gosec // G101: the name of a Secret, no credential

	// noPodsQuota is the ResourceQuota the dormant-node test applies to the
	// namespace the Jobs run in.
	// deploy-worker.sh and cleanup-worker.sh delete it too, in case a killed
	// test run left it behind.
	noPodsQuota = "e2e-no-pods"
)

// everyMachine selects each machine of the cluster in a kubectl command:
// Kubernetes labels every one with its host name.
const everyMachine = "--selector=kubernetes.io/hostname"

// TestE2E_StartFailure_AMissingImageIsRetriedWithoutOverlap proves that a start
// failure is retried until the task's budget is spent, and that an attempt's
// Job is created only once no pod of the attempt before it can run:
//
//	missing_image_probe's image digest names an image that does not exist
//	→ StartSingleNodeRun → run-controller dispatches attempt 0
//	→ its pod cannot pull the image (ErrImagePull, ImagePullBackOff)
//	→ the worker deletes the Job and waits for its pod to stop, and
//	  execution-controller reports attempt 0 failed (start, image_pull)
//	→ run-controller dispatches attempt 1, and so on up to max_retries
//	→ the last failure fails the task and the run.
//
// While the run goes on, the test lists the task's Jobs and then its pods once
// or twice a second: once the Job, or a pod, of an attempt has been listed, no
// pod of an earlier attempt may be listed unless it has stopped for good.
func TestE2E_StartFailure_AMissingImageIsRetriedWithoutOverlap(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	// Topology (2m) + max_retries + 1 failed pulls on a cold stack (12m) + the
	// run's finalization, with headroom.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)

	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	cleanupTestData(t, ctx, clients, "single-node-run")

	// The default topology plus the node whose image does not exist. The default topology
	// is announced again at the end, so no later test sees the node.
	nodes, schedules := e2eTopology(t, ctx, clients)
	missingTag := "e2e-missing-" + uuid.NewString()[:8]
	nodes = append(nodes, topologyartifact.Node{
		UniqueID:           seedSchemaName + "." + missingImageTable,
		SchemaName:         seedSchemaName,
		TableName:          missingImageTable,
		ResolvedRelationID: seedSchemaName + "." + missingImageTable,
		ProjectName:        "service-1",
		NodeType:           "dbt-model",
		ImageTag:           missingTag,
		// A digest no image in the registry has: the worker's rules accept
		// it, and the pod's pull fails.
		ImageDigest:       "sha256:" + strings.Repeat("e", 64),
		Schedule:          missingImageSchedule,
		UpstreamUniqueIDs: []string{},
	})
	announced := announceTopology(t, ctx, "e2e-missing-image-"+uuid.NewString()[:8], nodes)
	defer func() {
		restoreCtx, restoreCancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer restoreCancel()
		waitForRunControllerLiveRelease(t, restoreCtx, clients, seedTopology(t, restoreCtx, clients))
	}()
	waitForAnnouncedTopology(t, ctx, clients, announced, append(schedules, missingImageSchedule))
	waitForRunControllerLiveRelease(t, ctx, clients, announced)

	resp, err := clients.runClient.StartSingleNodeRun(ctx, &runv1.StartSingleNodeRunRequest{RequestId: uuid.NewString(),
		ProjectName:    "service-1",
		SchemaName:     seedSchemaName,
		TableName:      missingImageTable,
		MetadataSource: "latest",
	})
	require.NoError(t, err, "StartSingleNodeRun(%s)", missingImageTable)
	runID, err := uuid.Parse(resp.RunId)
	require.NoError(t, err, "StartSingleNodeRun must return the run's id")
	defer cleanupSingleNodeRun(t, ctx, clients, runID, resp.ScheduleName)
	t.Logf("run %s of %s (image tag %s) started", runID, missingImageTable, missingTag)
	taskID := taskOfRun(t, ctx, clients, runID, missingImageTable)

	// latest is the highest attempt whose Job or pod has been listed so far; a
	// pod exists only once its attempt's Job does. The Jobs are listed before
	// the pods, so a pod of an earlier attempt listed in the same pass, or in
	// any later one, existed after that attempt's Job did. Such a pod overlaps
	// the later attempt unless it can never run again: its phase is Succeeded
	// or Failed, which is how the kubelet leaves a stopped pod until its object
	// is removed.
	selector := "task-id=" + taskID.String()
	latest := -1
	observed := map[int]bool{}
	var overlaps []string
	pollUntil(t, ctx, 12*time.Minute, 500*time.Millisecond, func() (bool, error) {
		jobs, err := getK8sJobs(ctx, selector)
		if err != nil {
			return false, err
		}
		pods, err := getK8sPods(ctx, selector)
		if err != nil {
			return false, err
		}
		for _, job := range jobs.Items {
			n := attemptLabel(job.Metadata.Labels)
			observed[n] = true
			latest = max(latest, n)
		}
		for _, pod := range pods.Items {
			n := attemptLabel(pod.Metadata.Labels)
			observed[n] = true
			latest = max(latest, n)
		}
		for _, pod := range pods.Items {
			n := attemptLabel(pod.Metadata.Labels)
			if n < latest && pod.Status.Phase != "Succeeded" && pod.Status.Phase != "Failed" {
				overlaps = append(overlaps, fmt.Sprintf("pod %s of attempt %d (phase %s) exists after attempt %d's Job was created",
					pod.Metadata.Name, n, pod.Status.Phase, latest))
			}
		}
		return taskEnded(ctx, clients, taskID)
	}, fmt.Sprintf("Timeout waiting for the task of %s to end", missingImageTable))

	ended := waitForTaskEnded(t, ctx, clients, taskID, missingImageTable, time.Minute)
	require.Positive(t, ended.maxRetries, "the e2e stack gives every task retries, so attempts can follow one another")
	want := make([]string, 0, ended.maxRetries+1)
	for n := 0; n <= ended.maxRetries; n++ {
		want = append(want, fmt.Sprintf("%d:failed:%s:%s", n, model.FailureClassStart, model.FailureReasonImagePull))
	}
	require.Equal(t, want, ended.attempts, "every attempt the budget allows fails to pull its image")
	require.Equal(t, "failed", ended.status)
	require.Equal(t, ended.maxRetries, ended.attempt, "the task fails at its last allowed attempt")

	require.Empty(t, overlaps, "no pod of an attempt that can still run may exist once the next attempt's Job does")
	for n := 1; n <= ended.maxRetries; n++ {
		require.True(t, observed[n],
			"neither attempt %d's Job nor a pod of it was ever listed, so its overlap with attempt %d went unchecked", n, n-1)
	}
	verifySchedulerFailed(t, ctx, clients, runID)
	t.Logf("✅ %s failed all %d attempts on its missing image, none overlapping the one before",
		missingImageTable, ended.maxRetries+1)
}

// TestE2E_StartFailure_AJobThatGetsNoMachineTimesOutWithoutARetry proves the
// machine timeout: an attempt whose pod gets no machine ends once the machine
// timeout has passed since its Job was created, says why Kubernetes gave it
// none, and is not retried.
//
//	every machine of the cluster is cordoned, so it takes no new pod
//	→ StartSingleNodeRun(ftable_a) → its attempt 0's Job gets a pod, which
//	  waits for a machine
//	→ at the machine timeout the worker deletes the Job, and
//	  execution-controller reports attempt 0 failed (timeout, machine_timeout)
//	  with Kubernetes' own reason
//	→ run-controller fails the task without a retry and fails the run.
//
// No new pod of any namespace starts while the machines are cordoned, so this
// test must never run in parallel with another.
func TestE2E_StartFailure_AJobThatGetsNoMachineTimesOutWithoutARetry(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	// Topology (2m) + the machine timeout + the report (5m) + the run's
	// finalization, with headroom.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)

	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	cleanupTestData(t, ctx, clients, "single-node-run")
	machineTimeout := jobMachineTimeout(t, ctx)

	waitForRunControllerLiveRelease(t, ctx, clients, seedTopology(t, ctx, clients))

	machines := cordonMachines(t, ctx)

	a := startAttemptThatNeverStarts(t, ctx, clients)
	waiting := waitForAttemptToEnd(t, ctx, clients, a, machineTimeout+5*time.Minute)
	uncordonMachines(t)
	require.Empty(t, waiting.machines, "no cordoned machine takes the attempt's pod")
	require.True(t, waiting.sawPod, "the attempt's pod waited for a machine")

	ended := waitForTaskEnded(t, ctx, clients, a.taskID, neverStartsTable, time.Minute)
	require.Equal(t, []string{
		fmt.Sprintf("0:failed:%s:%s", model.FailureClassTimeout, model.FailureReasonMachineTimeout),
	}, ended.attempts, "attempt 0 times out while it waits for a machine and no attempt follows it")
	require.Equal(t, "failed", ended.status)
	require.Equal(t, 0, ended.attempt)
	require.Regexp(t, fmt.Sprintf("no machine for %d minutes?: 0/%d nodes are available", int(machineTimeout.Minutes()), machines),
		attemptError(t, ctx, clients, a.taskID, 0),
		"the attempt's message says how long it waited and why Kubernetes gave it no machine")

	// It failed once the machine timeout had passed since its Job was created.
	elapsed := attemptReportedAt(t, ctx, clients, a.taskID, 0).Sub(a.job.Metadata.CreationTimestamp)
	t.Logf("attempt 0 reported failed %s after its Job was created (machine timeout %s)", elapsed.Round(time.Second), machineTimeout)
	require.GreaterOrEqual(t, elapsed, machineTimeout-clockTolerance,
		"the attempt must not time out before the machine timeout")
	require.Less(t, elapsed, machineTimeout+2*time.Minute,
		"the attempt ends soon after the machine timeout")

	verifySchedulerFailed(t, ctx, clients, a.runID)
	t.Logf("✅ %s got no machine and timed out after %s, without a retry", neverStartsTable, elapsed.Round(time.Second))
}

// TestE2E_StartFailure_APodThatNeverStartsTimesOutWithoutARetry proves the
// start timeout: an attempt whose pod has a machine and never starts a
// container ends once the start timeout has passed since the pod got its
// machine, and is not retried.
//
//	the Secret of service-1's warehouse login, which each of its pods mounts,
//	is deleted
//	→ StartSingleNodeRun(ftable_a) → its attempt 0's pod gets a machine, which
//	  waits for the Secret and starts no container
//	→ at the start timeout the worker deletes the Job, and execution-controller
//	  reports attempt 0 failed (timeout, start_timeout)
//	→ run-controller fails the task without a retry and fails the run.
//
// No pod of service-1 starts while the Secret is gone, so this test must never
// run in parallel with another; it creates the Secret again when it ends,
// however it ends.
func TestE2E_StartFailure_APodThatNeverStartsTimesOutWithoutARetry(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	// Topology (2m) + the start timeout + the report (5m) + the run's
	// finalization, with headroom.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)

	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	cleanupTestData(t, ctx, clients, "single-node-run")
	startTimeout := jobStartTimeout(t, ctx)

	waitForRunControllerLiveRelease(t, ctx, clients, seedTopology(t, ctx, clients))

	takeSecretAway(t, ctx, neverStartsSecret)

	a := startAttemptThatNeverStarts(t, ctx, clients)
	waiting := waitForAttemptToEnd(t, ctx, clients, a, startTimeout+5*time.Minute)
	require.Len(t, waiting.machines, 1, "the attempt's pod got a machine")
	require.False(t, waiting.started, "no container of the attempt's pod started")

	ended := waitForTaskEnded(t, ctx, clients, a.taskID, neverStartsTable, time.Minute)
	require.Equal(t, []string{
		fmt.Sprintf("0:failed:%s:%s", model.FailureClassTimeout, model.FailureReasonStartTimeout),
	}, ended.attempts, "attempt 0 times out before starting and no attempt follows it")
	require.Equal(t, "failed", ended.status)
	require.Equal(t, 0, ended.attempt)

	// It failed once the start timeout had passed since its pod got a machine.
	elapsed := attemptReportedAt(t, ctx, clients, a.taskID, 0).Sub(waiting.onMachineSince)
	t.Logf("attempt 0 reported failed %s after its pod got a machine (start timeout %s)", elapsed.Round(time.Second), startTimeout)
	require.GreaterOrEqual(t, elapsed, startTimeout-clockTolerance,
		"the attempt must not time out before the start timeout")
	require.Less(t, elapsed, startTimeout+2*time.Minute,
		"the attempt ends soon after the start timeout")

	verifySchedulerFailed(t, ctx, clients, a.runID)
	t.Logf("✅ %s timed out before starting, after %s, without a retry", neverStartsTable, elapsed.Round(time.Second))
}

// attemptThatNeverStarts is attempt 0 of a single-node run whose pod cannot
// start.
type attemptThatNeverStarts struct {
	runID, taskID uuid.UUID
	job           k8sJob
}

// startAttemptThatNeverStarts starts a single-node run of neverStartsTable and
// waits until its attempt 0 has a Job. The run is removed when the test ends.
func startAttemptThatNeverStarts(t *testing.T, ctx context.Context, clients *testClients) attemptThatNeverStarts {
	t.Helper()
	resp, err := clients.runClient.StartSingleNodeRun(ctx, &runv1.StartSingleNodeRunRequest{RequestId: uuid.NewString(),
		ProjectName:    "service-1",
		SchemaName:     seedSchemaName,
		TableName:      neverStartsTable,
		MetadataSource: "latest",
	})
	require.NoError(t, err, "StartSingleNodeRun(%s)", neverStartsTable)
	runID, err := uuid.Parse(resp.RunId)
	require.NoError(t, err, "StartSingleNodeRun must return the run's id")
	t.Cleanup(func() { cleanupSingleNodeRun(t, context.Background(), clients, runID, resp.ScheduleName) })
	t.Logf("run %s of %s started", runID, neverStartsTable)
	taskID := taskOfRun(t, ctx, clients, runID, neverStartsTable)
	return attemptThatNeverStarts{runID: runID, taskID: taskID, job: waitForAttemptJob(t, ctx, taskID, 0, 2*time.Minute)}
}

// waitForMachine is what the pods of an attempt showed until its task ended.
type waitForMachine struct {
	// sawPod is whether the attempt had a pod.
	sawPod bool
	// machines are the machines Kubernetes gave its pods, and onMachineSince
	// when it gave the last of them.
	machines       map[string]bool
	onMachineSince time.Time
	// started is whether a container of a pod, init or main, started.
	started bool
}

// waitForAttemptToEnd reads the attempt's pods every two seconds until its task
// has ended, and returns what they showed.
func waitForAttemptToEnd(t *testing.T, ctx context.Context, clients *testClients, a attemptThatNeverStarts, timeout time.Duration) waitForMachine {
	t.Helper()
	seen := waitForMachine{machines: map[string]bool{}}
	pollUntil(t, ctx, timeout, 2*time.Second, func() (bool, error) {
		pods, err := getK8sPods(ctx, "task-id="+a.taskID.String())
		if err != nil {
			return false, err
		}
		for _, pod := range pods.Items {
			seen.sawPod = true
			if pod.Spec.NodeName != "" {
				seen.machines[pod.Spec.NodeName] = true
			}
			if at, ok := pod.onMachineSince(); ok {
				seen.onMachineSince = at
			}
			for _, c := range append(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses...) {
				seen.started = seen.started || c.State.Running != nil || c.State.Terminated != nil
			}
		}
		return taskEnded(ctx, clients, a.taskID)
	}, fmt.Sprintf("Timeout waiting for the task of %s to end", neverStartsTable))
	return seen
}

// cordonMachines cordons every machine of the cluster, so none takes a new
// pod, and returns how many there are. The pods that run already run on. The
// machines are uncordoned when the test ends. deploy-worker.sh and
// cleanup-worker.sh uncordon them too, in case a killed test run left them
// cordoned.
func cordonMachines(t *testing.T, ctx context.Context) int {
	t.Helper()
	t.Cleanup(func() { uncordonMachines(t) })
	out, err := kubectlOut(ctx, "cordon", everyMachine)
	require.NoError(t, err, "cordon the machines: %s", out)
	names, err := kubectlOut(ctx, "get", "nodes", "-o", "jsonpath={.items[*].metadata.name}")
	require.NoError(t, err, names)
	machines := strings.Fields(names)
	t.Logf("the machines take no new pod: %s", strings.Join(machines, ", "))
	return len(machines)
}

// uncordonMachines lets every machine of the cluster take new pods again. A
// machine left cordoned would keep every later test's pods waiting, so a
// failure to uncordon one fails the test.
func uncordonMachines(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if out, err := kubectlOut(ctx, "uncordon", everyMachine); err != nil {
		t.Errorf("uncordon the machines: %v: %s", err, out)
	}
}

// takeSecretAway deletes the Secret name of the namespace the Jobs run in, and
// creates it again, with the same content, when the test ends. deploy-worker.sh
// creates the Secrets of the warehouse logins too, in case a killed test run
// left one deleted.
func takeSecretAway(t *testing.T, ctx context.Context, name string) {
	t.Helper()
	out, err := exec.CommandContext(ctx, "kubectl", "get", "secret", name, "-n", "default", "-o", "json").Output() //nolint:gosec // the tests pass fixed Secret names
	require.NoError(t, err, "read Secret %s", name)
	var secret struct {
		APIVersion string `json:"apiVersion"`
		Kind       string `json:"kind"`
		Metadata   struct {
			Name string `json:"name"`
		} `json:"metadata"`
		Type string            `json:"type"`
		Data map[string]string `json:"data"`
	}
	require.NoError(t, json.Unmarshal(out, &secret), "decode Secret %s", name)
	manifest, err := json.Marshal(secret)
	require.NoError(t, err)
	t.Cleanup(func() {
		if out, err := kubectlApply(context.Background(), manifest); err != nil {
			t.Errorf("create Secret %s again: %v: %s", name, err, out)
		}
	})
	deleted, err := kubectlOut(ctx, "delete", "secret", name)
	require.NoError(t, err, deleted)
	t.Logf("Secret %s is gone until the test ends", name)
}

// blockPodCreation applies a ResourceQuota of zero pods to the namespace the
// Jobs run in, so no new pod can be created there, and waits until the quota
// controller has recorded its limit. The quota is removed when the test ends.
func blockPodCreation(t *testing.T, ctx context.Context) {
	t.Helper()
	t.Cleanup(func() { unblockPodCreation(t) })
	quota := fmt.Sprintf(`apiVersion: v1
kind: ResourceQuota
metadata:
  name: %s
  namespace: default
spec:
  hard:
    pods: "0"
`, noPodsQuota)
	out, err := kubectlApply(ctx, []byte(quota))
	require.NoError(t, err, "apply ResourceQuota %s: %s", noPodsQuota, out)
	pollUntil(t, ctx, time.Minute, time.Second, func() (bool, error) {
		hard, err := exec.CommandContext(ctx, "kubectl", "get", "resourcequota", noPodsQuota,
			"-n", "default", "-o", "jsonpath={.status.hard.pods}").Output()
		if err != nil {
			return false, err
		}
		return strings.TrimSpace(string(hard)) == "0", nil
	}, fmt.Sprintf("Timeout waiting for ResourceQuota %s to take effect", noPodsQuota))
	t.Logf("ResourceQuota %s forbids new pods in the default namespace", noPodsQuota)
}

// unblockPodCreation deletes the ResourceQuota blockPodCreation applied; an
// absent quota is not an error. A quota left behind would keep every later
// test's pods from being created, so a failure to delete it fails the test.
func unblockPodCreation(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "kubectl", "delete", "resourcequota", noPodsQuota,
		"-n", "default", "--ignore-not-found").CombinedOutput()
	if err != nil {
		t.Errorf("delete ResourceQuota %s: %v: %s", noPodsQuota, err, out)
	}
}
