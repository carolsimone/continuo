package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/stretchr/testify/require"
)

// The logins the start-up checks test breaks, of projects whose Jobs no other
// step of the test runs: e2e-dup-collider's verify login leaves the group
// continuo_candidate, which shares the candidate schemas, and
// svc-py-mismatch-e2e's own login gets a password its Secret does not hold.
const (
	checksUnsharedProject = "e2e-dup-collider"
	checksLockedProject   = "svc-py-mismatch-e2e"
)

// unbrokenStartUpChecks are the start-up checks the test leaves passing while
// it breaks the warehouse logins.
var unbrokenStartUpChecks = []model.WorkerCheck{model.WorkerCheckKubernetesPermissions, model.WorkerCheckImages, model.WorkerCheckQuota,
	model.WorkerCheckNetworkPolicy}

// storedCheck is one check result as execution-controller stored it from the
// worker's last report (worker_connections.checks): off for a check the
// worker's settings switch off.
type storedCheck struct {
	Check     string     `json:"check"`
	Passed    bool       `json:"passed"`
	Problem   string     `json:"problem"`
	CheckedAt *time.Time `json:"checked_at"`
	Running   bool       `json:"running"`
	Off       bool       `json:"off"`
}

// workerReport reads the worker's readiness, the check that keeps it from
// work and every check's result, as execution-controller stored them.
func workerReport(ctx context.Context, clients *testClients) (bool, string, map[string]storedCheck, error) {
	var row struct {
		Ready       bool   `db:"ready"`
		FailedCheck string `db:"failed_check"`
		Checks      []byte `db:"checks"`
	}
	err := clients.executionDB.GetContext(ctx, &row, `SELECT ready, coalesce(failed_check, '') AS failed_check, checks
		FROM worker_connections WHERE tenant_id = 'default' AND worker_id = 'worker'`)
	if err != nil {
		return false, "", nil, err
	}
	var list []storedCheck
	if len(row.Checks) > 0 {
		if err := json.Unmarshal(row.Checks, &list); err != nil {
			return false, "", nil, err
		}
	}
	byName := map[string]storedCheck{}
	for _, c := range list {
		byName[c.Check] = c
	}
	return row.Ready, row.FailedCheck, byName, nil
}

// askChecksAgain presses the worker page's button: POST
// /api/workers/default/worker/checks, which the ui hands to
// execution-controller.
func askChecksAgain(t *testing.T, ctx context.Context, clients *testClients) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, clients.uiBase+"/api/workers/default/worker/checks", nil)
	require.NoError(t, err)
	res, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer res.Body.Close()
	require.Equal(t, http.StatusAccepted, res.StatusCode, "the ui takes the request to run the checks again")
}

// restoreCheckedLogins gives both logins back what the test took: the group
// that shares the candidate schemas and the password their Secrets hold.
func restoreCheckedLogins(ctx context.Context, clients *testClients) error {
	locked := warehouseLoginOf(checksLockedProject)
	_, err := clients.dbtDB.ExecContext(ctx, fmt.Sprintf(`GRANT continuo_candidate TO %s_verify; ALTER ROLE %s PASSWORD 'local-%s'`,
		warehouseLoginOf(checksUnsharedProject), locked, locked))
	return err
}

// TestE2E_Worker_StartUpChecksHoldWorkUntilTheyPass proves the worker's
// start-up checks on the real stack, with every e2e project's logins:
//
//	e2e-dup-collider's verify login leaves the group that shares the
//	candidate schemas, svc-py-mismatch-e2e's login gets another password →
//	the worker pod restarts → its warehouse check fails, naming both logins,
//	the password the warehouse refused and the grant → the worker reports
//	itself not ready, naming the check, and Kubernetes counts its pod not
//	Ready → every attempt of a run fails infra:worker_not_ready, naming the
//	check, and run-controller tries each again
//	→ both logins are mended and the worker page's button asks for the
//	  checks again → the worker is ready within a few minutes and the next
//	  run succeeds
//	→ the button, pressed again, runs every start-up check, the bucket
//	  check, the file folder check and the node telemetry check again: each
//	  check's last run moves past the press.
func TestE2E_Worker_StartUpChecksHoldWorkUntilTheyPass(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	clients := setupClients(t, ctx)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	cleanupTestData(t, ctx, clients, "single-node-run")
	seedTopology(t, ctx, clients)
	waitForWorkerReady(t, ctx, clients, 5*time.Minute)
	// Whatever happens, the logins are mended; a test that failed midway
	// restarts the worker, whose checks then pass, so the next test finds it
	// ready.
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 6*time.Minute)
		defer ccancel()
		if err := restoreCheckedLogins(cctx, clients); err != nil {
			t.Logf("mend the warehouse logins the test broke: %v", err)
		}
		if t.Failed() {
			if out, err := kubectlOut(cctx, "delete", "pod", "-l", "app=worker", "--wait=true"); err != nil {
				t.Logf("restart the worker: %v: %s", err, out)
			}
		}
		rolledOutWhenDone("worker")
	})

	// 1. Two broken logins, then a worker pod that checks its setup afresh.
	unshared, locked := warehouseLoginOf(checksUnsharedProject), warehouseLoginOf(checksLockedProject)
	_, err := clients.dbtDB.ExecContext(ctx, fmt.Sprintf(`REVOKE continuo_candidate FROM %s_verify; ALTER ROLE %s PASSWORD 'not-the-secrets'`,
		unshared, locked))
	require.NoError(t, err)
	out, err := kubectlOut(ctx, "delete", "pod", "-l", "app=worker", "--wait=true")
	require.NoError(t, err, out)
	var warehouse storedCheck
	var reported map[string]storedCheck
	pollUntilDescribed(t, ctx, 5*time.Minute, 2*time.Second, func() (bool, error) {
		ready, failed, checks, err := workerReport(ctx, clients)
		if err != nil {
			return false, err
		}
		reported, warehouse = checks, checks[string(model.WorkerCheckWarehouse)]
		for _, c := range unbrokenStartUpChecks {
			if r := checks[string(c)]; r.CheckedAt == nil || r.Running {
				return false, nil
			}
		}
		return !ready && failed == string(model.WorkerCheckWarehouse) && warehouse.CheckedAt != nil && !warehouse.Running, nil
	}, func() string {
		return fmt.Sprintf("the restarted worker never reported its first run of checks, the warehouse's failed: %+v", reported)
	})
	for _, want := range []string{
		"the login of " + checksLockedProject + " (warehouse) cannot reach the warehouse", "password authentication failed",
		"the login of " + checksUnsharedProject + " (warehouse_verify) cannot build a table in candidate schema _candidate_worker_default_worker_",
		"do not share the candidate schemas", "deploy/WAREHOUSE-LOGINS.md",
	} {
		require.Contains(t, warehouse.Problem, want, "the warehouse check names each broken login and why")
	}
	require.NotContains(t, warehouse.Problem, "local-", "no password reaches continuo")
	for _, c := range unbrokenStartUpChecks {
		require.True(t, reported[string(c)].Passed, "%s passes: %+v", c, reported[string(c)])
	}
	pods := workerPods(t, ctx)
	require.Len(t, pods, 1)
	ready, err := workerPodReady(ctx, pods[0])
	require.NoError(t, err)
	require.False(t, ready, "Kubernetes counts a worker that takes no work not Ready")

	// 2. A run while the worker is not ready: every attempt is refused, each
	// naming the check, and tried again.
	_, taskID := runPolicyNode(t, ctx, clients)
	ended := waitForTaskEnded(t, ctx, clients, taskID, policyTable, 5*time.Minute)
	require.Equal(t, "failed", ended.status)
	require.Greater(t, len(ended.attempts), 1, "run-controller tries a worker_not_ready attempt again: %v", ended.attempts)
	for _, row := range ended.attempts {
		require.True(t, strings.HasSuffix(row, fmt.Sprintf(":failed:%s:%s", model.FailureClassInfra, model.FailureReasonWorkerNotReady)),
			"every attempt is refused while the worker is not ready: %v", ended.attempts)
	}
	require.Contains(t, attemptError(t, ctx, clients, taskID, 0), "check warehouse failed")

	// 3. Both logins mended, and the checks asked for again from the worker
	// page: the worker is ready, and the next run succeeds.
	require.NoError(t, restoreCheckedLogins(ctx, clients))
	asked := time.Now()
	askChecksAgain(t, ctx, clients)
	pollUntilDescribed(t, ctx, 4*time.Minute, 2*time.Second, func() (bool, error) {
		r, _, _, err := workerReport(ctx, clients)
		return r, err
	}, func() string { return "the worker never became ready once its logins were mended" })
	t.Logf("the worker was ready %s after the checks were asked for again", time.Since(asked).Round(time.Second))
	runID, _ := runPolicyNode(t, ctx, clients)
	verifySchedulerSucceeded(t, ctx, clients, runID)

	// 4. The button again: every start-up check, the bucket check, the file
	// folder check and the node telemetry check run again.
	before := time.Now()
	askChecksAgain(t, ctx, clients)
	pollUntilDescribed(t, ctx, 4*time.Minute, 2*time.Second, func() (bool, error) {
		_, _, checks, err := workerReport(ctx, clients)
		if err != nil {
			return false, err
		}
		for _, c := range []model.WorkerCheck{model.WorkerCheckKubernetesPermissions, model.WorkerCheckImages,
			model.WorkerCheckWarehouse, model.WorkerCheckQuota, model.WorkerCheckNetworkPolicy, model.WorkerCheckLogBucket, model.WorkerCheckFileFolder,
			model.WorkerCheckNodeTelemetry} {
			r := checks[string(c)]
			if r.CheckedAt == nil || !r.CheckedAt.After(before.Add(-2*time.Second)) || !r.Passed {
				return false, nil
			}
		}
		return true, nil
	}, func() string {
		_, _, checks, _ := workerReport(ctx, clients)
		return fmt.Sprintf("the checks never ran again after the button: %+v", checks)
	})
}
