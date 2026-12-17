package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/stretchr/testify/require"
)

// jobNetworkPolicies are the two NetworkPolicies of the e2e Job network policy
// in the worker's namespace (k8s/job-network-policy.yaml).
var jobNetworkPolicies = []string{"job-egress", "check-job-egress"}

// savedJobNetworkPolicies returns the e2e Job network policy as a manifest
// that applies it again once deleted: its two NetworkPolicies with the fields
// the API server sets left out.
func savedJobNetworkPolicies(t *testing.T, ctx context.Context) []byte {
	t.Helper()
	out, err := kubectlOut(ctx, append([]string{"get", "networkpolicy", "-o", "json"}, jobNetworkPolicies...)...)
	require.NoError(t, err, out)
	var list struct {
		Items []map[string]any `json:"items"`
	}
	require.NoError(t, json.Unmarshal([]byte(out), &list))
	require.Len(t, list.Items, len(jobNetworkPolicies), "deploy-worker.sh applies the Job network policy")
	for _, item := range list.Items {
		meta, _ := item["metadata"].(map[string]any)
		for _, key := range []string{"resourceVersion", "uid", "creationTimestamp", "generation", "managedFields", "annotations"} {
			delete(meta, key)
		}
		delete(item, "status")
	}
	raw, err := json.Marshal(map[string]any{"apiVersion": "v1", "kind": "List", "items": list.Items})
	require.NoError(t, err)
	return raw
}

// setWorkerJobNetworkPolicy sets the worker's WORKER_JOB_NETWORK_POLICY and
// waits until its new pod is Ready, which it is once its start-up checks
// passed.
func setWorkerJobNetworkPolicy(ctx context.Context, value string) error {
	if out, err := kubectlOut(ctx, "set", "env", "deployment/worker", "WORKER_JOB_NETWORK_POLICY="+value); err != nil {
		return fmt.Errorf("%w: %s", err, out)
	}
	if out, err := kubectlOut(ctx, "rollout", "status", "deployment/worker", "--timeout=300s"); err != nil {
		return fmt.Errorf("%w: %s", err, out)
	}
	return nil
}

// workerPageCheck is the result of check on the worker page's route (GET
// /api/workers) for the tenant default's worker.
func workerPageCheck(t *testing.T, ctx context.Context, clients *testClients, check model.WorkerCheck) map[string]any {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, clients.uiBase+"/api/workers", nil)
	require.NoError(t, err)
	res, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, res.StatusCode, string(body))
	var page struct {
		Workers []struct {
			TenantID string           `json:"tenant_id"`
			WorkerID string           `json:"worker_id"`
			Checks   []map[string]any `json:"checks"`
		} `json:"workers"`
	}
	require.NoError(t, json.Unmarshal(body, &page))
	for _, w := range page.Workers {
		if w.TenantID != "default" || w.WorkerID != "worker" {
			continue
		}
		for _, c := range w.Checks {
			if c["check"] == string(check) {
				return c
			}
		}
	}
	t.Fatalf("the worker page lists no check %s of the worker default/worker: %s", check, body)
	return nil
}

// TestE2E_Worker_TheNetworkPolicyCheckHoldsWorkUntilJobPodsAreLimited proves
// the worker's network policy check on the real stack, whose kind cluster
// enforces NetworkPolicy (kindnet):
//
//	the e2e Job network policy is deleted, so nothing limits a Job pod, as on
//	a cluster that enforces no NetworkPolicy → the worker pod restarts → its
//	network policy check's Job reaches the Kubernetes API server and the
//	worker's status port → the worker reports the check failed, naming both,
//	and takes no work: every attempt of a run fails infra:worker_not_ready,
//	naming the check
//	→ the policy is applied again and the checks are asked for again from
//	  the worker page's route → the worker is ready, its network policy check
//	  passed
//	→ WORKER_JOB_NETWORK_POLICY off → the restarted worker is ready, and its
//	  network policy check is off, with the reason, in execution-controller
//	  and on the worker page.
func TestE2E_Worker_TheNetworkPolicyCheckHoldsWorkUntilJobPodsAreLimited(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Minute)
	defer cancel()
	clients := setupClients(t, ctx)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	cleanupTestData(t, ctx, clients, "single-node-run")
	seedTopology(t, ctx, clients)
	waitForWorkerReady(t, ctx, clients, 5*time.Minute)
	_, _, before, err := workerReport(ctx, clients)
	require.NoError(t, err)
	require.True(t, before[string(model.WorkerCheckNetworkPolicy)].Passed,
		"the worker's network policy check passes on the e2e cluster: %+v", before[string(model.WorkerCheckNetworkPolicy)])
	policies := savedJobNetworkPolicies(t, ctx)
	// Whatever happens, the policy and the setting are back, and the worker
	// is ready, for the next test.
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 8*time.Minute)
		defer ccancel()
		if out, err := kubectlApply(cctx, policies); err != nil {
			t.Logf("apply the Job network policy again: %v: %s", err, out)
		}
		if err := setWorkerJobNetworkPolicy(cctx, "on"); err != nil {
			t.Logf("switch the worker's network policy check on again: %v", err)
		}
		rolledOutWhenDone("worker")
	})

	// 1. No Job network policy, as on a cluster that enforces none, and a
	// worker pod that checks its setup afresh.
	out, err := kubectlOut(ctx, append([]string{"delete", "networkpolicy", "--wait=true"}, jobNetworkPolicies...)...)
	require.NoError(t, err, out)
	out, err = kubectlOut(ctx, "delete", "pod", "-l", "app=worker", "--wait=true")
	require.NoError(t, err, out)
	var network storedCheck
	pollUntilDescribed(t, ctx, 5*time.Minute, 2*time.Second, func() (bool, error) {
		ready, failed, checks, err := workerReport(ctx, clients)
		if err != nil {
			return false, err
		}
		network = checks[string(model.WorkerCheckNetworkPolicy)]
		return !ready && failed == string(model.WorkerCheckNetworkPolicy) && network.CheckedAt != nil && !network.Running, nil
	}, func() string {
		return fmt.Sprintf("the restarted worker never reported its network policy check failed: %+v", network)
	})
	for _, want := range []string{"a Job pod reached the Kubernetes API server at ", " and the worker's status port at ",
		"this cluster does not enforce network policies"} {
		require.Contains(t, network.Problem, want, "the network policy check names what a Job pod reached")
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
	for _, row := range ended.attempts {
		require.True(t, strings.HasSuffix(row, fmt.Sprintf(":failed:%s:%s", model.FailureClassInfra, model.FailureReasonWorkerNotReady)),
			"every attempt is refused while the worker is not ready: %v", ended.attempts)
	}
	require.Contains(t, attemptError(t, ctx, clients, taskID, 0), "check network_policy failed")

	// 3. The policy again, and the checks asked for again from the worker
	// page: the worker is ready, its network policy check passed.
	out, err = kubectlApply(ctx, policies)
	require.NoError(t, err, out)
	asked := time.Now()
	askChecksAgain(t, ctx, clients)
	pollUntilDescribed(t, ctx, 4*time.Minute, 2*time.Second, func() (bool, error) {
		ready, _, checks, err := workerReport(ctx, clients)
		network = checks[string(model.WorkerCheckNetworkPolicy)]
		return ready && network.Passed, err
	}, func() string {
		return fmt.Sprintf("the worker never became ready once the Job network policy was back: %+v", network)
	})
	// Asking again runs every start-up check: the warehouse check's Jobs for
	// each login of e2e's projects among them, 8 at once, so the round takes
	// longer than the network policy check's own Job. startupchecks' unit
	// tests hold that a failed check runs again on its own, at its retry
	// interval (a minute by default), and that the worker is ready once it
	// passes.
	t.Logf("the worker was ready %s after the checks were asked for again", time.Since(asked).Round(time.Second))

	// 4. The setting off: the restarted worker is ready, and its network
	// policy check is off, with the reason, in execution-controller and on
	// the worker page.
	require.NoError(t, setWorkerJobNetworkPolicy(ctx, "off"))
	pollUntilDescribed(t, ctx, 5*time.Minute, 2*time.Second, func() (bool, error) {
		ready, _, checks, err := workerReport(ctx, clients)
		network = checks[string(model.WorkerCheckNetworkPolicy)]
		return ready && network.Off, err
	}, func() string {
		return fmt.Sprintf("the worker never reported its network policy check off: %+v", network)
	})
	require.False(t, network.Passed)
	require.Contains(t, network.Problem, "WORKER_JOB_NETWORK_POLICY is off")
	page := workerPageCheck(t, ctx, clients, model.WorkerCheckNetworkPolicy)
	require.Equal(t, true, page["off"], "the worker page says the check is off: %v", page)
	require.Contains(t, page["problem"], "nothing limits what a Job pod reaches")
}
