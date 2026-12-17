package e2e

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

const (
	// policyConfigMap is the ConfigMap of the worker's policy file
	// (WORKER_POLICY_CONFIGMAP in k8s/worker-deployment.yaml).
	policyConfigMap = "continuo-worker-policy"
	// policyChangeRead is what the worker logs once it read a change of its
	// policy file, and policyRead what it logs once it read a file again
	// after it had none.
	policyChangeRead = "The worker read a change of its policy file"
	policyRead       = "The worker read its policy file; it takes Runs again"
	// policyProject, policySchema and policyTable are the node the test runs:
	// service-1's seed_table_1, whose dbt container carries the warehouse
	// role in service-1's image.
	policyProject = "service-1"
	policySchema  = "e2e_schema"
	policyTable   = "seed_table_1"
)

// narrowedPolicy is e2e's policy file with the warehouse role given only to
// continuo's own images: service-1's image, whose dbt container carries the
// role, is listed for it no longer.
const narrowedPolicy = `apiVersion: v1
kind: ConfigMap
metadata:
  name: continuo-worker-policy
  namespace: default
data:
  policy.yaml: |
    roles:
      warehouse:
        - image: localhost:5001/ghcr.io/carolsimone
          commands: [[continuo-runtime, validation-op]]
      warehouse_verify: []
      csv_source: []
      api_secret: []
`

// workerPolicyLines counts the lines of the worker pod's log whose message is
// msg.
func workerPolicyLines(ctx context.Context, pod, msg string) (int, error) {
	out, err := kubectlOut(ctx, "logs", pod)
	if err != nil {
		return 0, fmt.Errorf("%w: %s", err, out)
	}
	n := 0
	lines := bufio.NewScanner(strings.NewReader(out))
	lines.Buffer(make([]byte, 1<<20), 1<<20)
	for lines.Scan() {
		var l struct {
			Msg string `json:"msg"`
		}
		if json.Unmarshal(lines.Bytes(), &l) == nil && l.Msg == msg {
			n++
		}
	}
	return n, lines.Err()
}

// applyPolicy applies manifest, a policy ConfigMap, and waits until the
// worker pod logged msg once more than before: the worker read the file.
func applyPolicy(t *testing.T, ctx context.Context, pod string, manifest []byte, msg string) {
	t.Helper()
	before, err := workerPolicyLines(ctx, pod, msg)
	require.NoError(t, err)
	out, err := kubectlApply(ctx, manifest)
	require.NoError(t, err, out)
	pollUntil(t, ctx, time.Minute, 500*time.Millisecond, func() (bool, error) {
		n, err := workerPolicyLines(ctx, pod, msg)
		return n > before, err
	}, fmt.Sprintf("the worker pod %s never logged %q after the policy file changed", pod, msg))
}

// e2ePolicy is e2e's own policy file (k8s/worker-policy.yaml).
func e2ePolicy(t *testing.T) []byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("k8s", "worker-policy.yaml"))
	require.NoError(t, err)
	return raw
}

// workerChecks reads the worker's check results as execution-controller
// stored them from its last report: whether it is ready and the check that
// failed.
func workerChecks(ctx context.Context, clients *testClients) (bool, string, error) {
	var row struct {
		Ready       bool   `db:"ready"`
		FailedCheck string `db:"failed_check"`
	}
	err := clients.executionDB.GetContext(ctx, &row,
		`SELECT ready, coalesce(failed_check, '') AS failed_check FROM worker_connections
		  WHERE tenant_id = 'default' AND worker_id = 'worker'`)
	return row.Ready, row.FailedCheck, err
}

// workerPodReady reports whether Kubernetes counts the worker pod Ready, which
// its /ready endpoint decides.
func workerPodReady(ctx context.Context, pod string) (bool, error) {
	out, err := kubectlOut(ctx, "get", "pod", pod, "-o", `jsonpath={.status.conditions[?(@.type=="Ready")].status}`)
	if err != nil {
		return false, fmt.Errorf("%w: %s", err, out)
	}
	return out == "True", nil
}

// runPolicyNode starts a single-node run of service-1's seed_table_1 and
// returns its run and its task.
func runPolicyNode(t *testing.T, ctx context.Context, clients *testClients) (uuid.UUID, uuid.UUID) {
	t.Helper()
	resp, err := clients.runClient.StartSingleNodeRun(ctx, &runv1.StartSingleNodeRunRequest{RequestId: uuid.NewString(),
		ProjectName: policyProject, SchemaName: policySchema, TableName: policyTable, MetadataSource: "latest"})
	require.NoError(t, err, "StartSingleNodeRun(%s)", policyTable)
	runID, err := uuid.Parse(resp.RunId)
	require.NoError(t, err)
	t.Cleanup(func() { cleanupSingleNodeRun(t, context.Background(), clients, runID, resp.ScheduleName) })
	return runID, taskOfRun(t, ctx, clients, runID, policyTable)
}

// attemptError is the error message attempt n of the task ended with.
func attemptError(t *testing.T, ctx context.Context, clients *testClients, taskID uuid.UUID, n int) string {
	t.Helper()
	var msg string
	require.NoError(t, clients.runControllerDB.GetContext(ctx, &msg,
		`SELECT coalesce(error_message, '') FROM task_attempts WHERE task_id = $1 AND attempt = $2`, taskID, n))
	return msg
}

// workerRestarts returns how many times the container of the worker pod
// restarted.
func workerRestarts(t *testing.T, ctx context.Context, pod string) string {
	t.Helper()
	out, err := kubectlOut(ctx, "get", "pod", pod, "-o", "jsonpath={.status.containerStatuses[0].restartCount}")
	require.NoError(t, err, out)
	return out
}

// TestE2E_Worker_ThePolicyFileDecidesWhatARoleRuns proves that the
// customer's policy file decides which images and commands receive a secret
// role, and that the worker applies every change of it with no restart:
//
//	the file no longer lists service-1's image for the warehouse role → a
//	single-node run of service-1's seed_table_1 → the worker refuses its
//	recipe policy_refused: the attempt fails invalid:recipe_refused once, and
//	its message names the role, the image and the command
//	→ e2e's file is restored → the next run succeeds
//	→ the ConfigMap is deleted → the worker reports itself not ready, naming
//	  the check policy_file, and Kubernetes counts its pod not Ready → a run
//	  fails every attempt infra:worker_not_ready, naming the policy file
//	→ the ConfigMap is created again → the worker is ready → the next run
//	  succeeds
//	→ throughout, the worker is the same pod, never restarted.
func TestE2E_Worker_ThePolicyFileDecidesWhatARoleRuns(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	clients := setupClients(t, ctx)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	cleanupTestData(t, ctx, clients, "single-node-run")
	seedTopology(t, ctx, clients)
	waitForWorkerConnected(t, ctx, clients, 0, 3*time.Minute)
	pods := workerPods(t, ctx)
	require.Len(t, pods, 1)
	pod := pods[0]
	restarts := workerRestarts(t, ctx, pod)
	// Whatever happens, the worker ends the test with e2e's own file.
	t.Cleanup(func() {
		if out, err := kubectlApply(context.Background(), e2ePolicy(t)); err != nil {
			t.Logf("restore the worker's policy file: %v: %s", err, out)
		}
	})

	// 1. A file that does not list service-1's image for the warehouse role.
	applyPolicy(t, ctx, pod, []byte(narrowedPolicy), policyChangeRead)
	_, taskID := runPolicyNode(t, ctx, clients)
	ended := waitForTaskEnded(t, ctx, clients, taskID, policyTable, 5*time.Minute)
	require.Equal(t, []string{fmt.Sprintf("0:failed:%s:%s", model.FailureClassInvalid, model.FailureReasonRecipeRefused)},
		ended.attempts, "the refused recipe fails its attempt once, and nothing retries it")
	refused := attemptError(t, ctx, clients, taskID, 0)
	for _, want := range []string{"policy_refused", "role warehouse may not go to localhost:5001/", "customname-dbt seed"} {
		require.Contains(t, refused, want, "the refusal names the rule, the role, the image and the command")
	}

	// 2. e2e's own file again: the next run succeeds.
	applyPolicy(t, ctx, pod, e2ePolicy(t), policyChangeRead)
	runID, _ := runPolicyNode(t, ctx, clients)
	verifySchedulerSucceeded(t, ctx, clients, runID)

	// 3. No file: the worker is not ready, and every attempt is refused.
	out, err := kubectlOut(ctx, "delete", "configmap", policyConfigMap)
	require.NoError(t, err, out)
	pollUntil(t, ctx, time.Minute, 500*time.Millisecond, func() (bool, error) {
		ready, failed, err := workerChecks(ctx, clients)
		return !ready && failed == "policy_file", err
	}, "the worker never reported itself not ready with the failed check policy_file")
	pollUntil(t, ctx, time.Minute, time.Second, func() (bool, error) {
		ready, err := workerPodReady(ctx, pod)
		return !ready, err
	}, "Kubernetes never counted the worker pod not Ready while its policy file was missing")
	_, taskID = runPolicyNode(t, ctx, clients)
	ended = waitForTaskEnded(t, ctx, clients, taskID, policyTable, 5*time.Minute)
	require.Equal(t, "failed", ended.status)
	for _, row := range ended.attempts {
		require.True(t, strings.HasSuffix(row, fmt.Sprintf(":failed:%s:%s", model.FailureClassInfra, model.FailureReasonWorkerNotReady)),
			"every attempt is refused while the worker has no policy file: %v", ended.attempts)
	}
	notReady := attemptError(t, ctx, clients, taskID, 0)
	require.Contains(t, notReady, "policy_file")
	require.Contains(t, notReady, "is missing")

	// 4. The file again: the worker is ready and takes work.
	applyPolicy(t, ctx, pod, e2ePolicy(t), policyRead)
	pollUntil(t, ctx, time.Minute, 500*time.Millisecond, func() (bool, error) {
		ready, failed, err := workerChecks(ctx, clients)
		return ready && failed == "", err
	}, "the worker never reported itself ready once its policy file was back")
	pollUntil(t, ctx, time.Minute, time.Second, func() (bool, error) {
		return workerPodReady(ctx, pod)
	}, "Kubernetes never counted the worker pod Ready once its policy file was back")
	runID, _ = runPolicyNode(t, ctx, clients)
	verifySchedulerSucceeded(t, ctx, clients, runID)

	require.Equal(t, []string{pod}, workerPods(t, ctx), "the worker is the same pod")
	require.Equal(t, restarts, workerRestarts(t, ctx, pod), "the worker never restarted")
}
