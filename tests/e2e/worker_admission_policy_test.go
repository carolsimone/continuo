package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ruleKeepingJob is a Job made by hand, named name, in namespace ns, with
// labels, that runs dbt --version in image and keeps the worker's rules as the
// worker's admission policy checks them: the Job ServiceAccount continuo-job,
// Kubernetes' Restricted settings, a deadline, an image by digest from the
// local registry and no Secret. With token, its pod mounts the Job
// ServiceAccount's Kubernetes token, and keeps every other rule. kubectl takes
// it as JSON (manifest).
func ruleKeepingJob(name, ns, image string, labels map[string]string, token bool) map[string]any {
	return map[string]any{
		"apiVersion": "batch/v1", "kind": "Job",
		"metadata": map[string]any{"name": name, "namespace": ns, "labels": labels},
		"spec": map[string]any{
			"backoffLimit": 0, "activeDeadlineSeconds": 180, "ttlSecondsAfterFinished": 300,
			"template": map[string]any{
				"metadata": map[string]any{"labels": labels},
				"spec": map[string]any{
					"restartPolicy": "Never", "serviceAccountName": "continuo-job", "automountServiceAccountToken": token,
					"securityContext": map[string]any{"runAsNonRoot": true, "seccompProfile": map[string]any{"type": "RuntimeDefault"}},
					"containers": []map[string]any{{
						"name": "by-hand", "image": image, "imagePullPolicy": "Always", "command": []string{"dbt", "--version"},
						"securityContext": map[string]any{"allowPrivilegeEscalation": false, "capabilities": map[string]any{"drop": []string{"ALL"}}},
					}},
				},
			},
		},
	}
}

// manifest is job as the JSON kubectl reads.
func manifest(t *testing.T, job map[string]any) []byte {
	t.Helper()
	raw, err := json.Marshal(job)
	require.NoError(t, err)
	return raw
}

// kubectlCreateDryRun sends manifest to the API server as a server-side dry
// run, which runs every admission check and stores nothing, and returns what
// kubectl answered.
func kubectlCreateDryRun(ctx context.Context, manifest []byte) (string, error) {
	cmd := exec.CommandContext(ctx, "kubectl", "create", "--dry-run=server", "-f", "-")
	cmd.Stdin = bytes.NewReader(manifest)
	out, err := cmd.CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

// TestE2E_Worker_AJobByHandThatMountsAKubernetesTokenIsRefused creates by hand,
// as the kind cluster's admin, in each worker's namespace (the tenant
// default's and the second tenant's), a Job that keeps every rule of the
// worker but mounts a Kubernetes token: Kubernetes refuses it, naming the
// worker's admission policy of that namespace, which deploy-worker.sh applied,
// and the rule. The same Job without the token is admitted, so the token is
// what Kubernetes refused. Both creates are server-side dry runs, so nothing
// stays in the cluster.
func TestE2E_Worker_AJobByHandThatMountsAKubernetesTokenIsRefused(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	verifyK8sAvailable(t, ctx)
	image := recordedJobImage(t, "service-1:"+baselineImageTags(t)["service-1"]).ByDigest

	for _, ns := range []string{"default", secondTenant} {
		job := "e2e-by-hand-" + uuid.NewString()[:8]
		labels := map[string]string{"app": "e2e-by-hand"}
		out, err := kubectlCreateDryRun(ctx, manifest(t, ruleKeepingJob(job, ns, image, labels, true)))
		require.Error(t, err, "Kubernetes admitted, in %s, a Job that mounts a Kubernetes token: %s", ns, out)
		assert.Contains(t, out, "ValidatingAdmissionPolicy 'continuo-worker-jobs."+ns+"'",
			"the refusal in %s is the worker's admission policy's (tests/e2e/deploy-worker.sh applies it)", ns)
		assert.Contains(t, out, "mounts a Kubernetes token", "the refusal in %s names the rule", ns)

		out, err = kubectlCreateDryRun(ctx, manifest(t, ruleKeepingJob(job, ns, image, labels, false)))
		require.NoError(t, err, "Kubernetes refused, in %s, the same Job without the token: %s", ns, out)
	}
}
