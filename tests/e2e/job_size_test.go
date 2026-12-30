package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/streams"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// jobSizeProject owns jobSizeTable, whose dbt meta asks for
	// jobSizeMemory of memory and jobSizeCPU of CPU
	// (dbt/projects/service-1/dbt_project.yml).
	jobSizeProject = "service-1"
	jobSizeTable   = rowsOKTable
	jobSizeMemory  = "1536Mi"
	jobSizeCPU     = "500m"

	// jobSizeLowMaximum is a maximum Job size below what jobSizeTable asks for.
	jobSizeLowMaximum      = "1Gi"
	jobSizeLowMaximumBytes = 1 << 30
	defaultMaxMemoryBytes  = 8 << 30
)

// setMaxMemory sets the most memory a team may ask for one of its nodes, as an
// admin would, and waits until release-controller keeps it: the worker read
// the ConfigMap and told execution-controller, which published it.
func setMaxMemory(t *testing.T, ctx context.Context, clients *testClients, memory string, bytes int64) {
	t.Helper()
	out, err := kubectlApply(ctx, settingsManifest(false, memory))
	require.NoError(t, err, out)
	pollUntil(t, ctx, time.Minute, 500*time.Millisecond, func() (bool, error) {
		var kept int64
		err := clients.releaseDB.GetContext(ctx, &kept, `
			SELECT coalesce(max((max_job_sizes->'default'->>'memory_bytes')::bigint), 0)
			  FROM worker_max_job_sizes WHERE tenant_id = $1`, events.DefaultTenantID)
		return kept == bytes, err
	}, fmt.Sprintf("the maximum Job size of %s never reached release-controller", memory))
}

// startJobSizeNode starts a run of jobSizeTable alone and returns the run's id
// and its task's.
func startJobSizeNode(t *testing.T, ctx context.Context, clients *testClients) (runID, taskID uuid.UUID) {
	t.Helper()
	resp, err := clients.runClient.StartSingleNodeRun(ctx, &runv1.StartSingleNodeRunRequest{RequestId: uuid.NewString(),
		ProjectName: jobSizeProject, SchemaName: seedSchemaName, TableName: jobSizeTable, MetadataSource: "latest"})
	require.NoError(t, err, "StartSingleNodeRun(%s)", jobSizeTable)
	runID, err = uuid.Parse(resp.RunId)
	require.NoError(t, err)
	t.Cleanup(func() { cleanupSingleNodeRun(t, context.Background(), clients, runID, resp.ScheduleName) })
	return runID, taskOfRun(t, ctx, clients, runID, jobSizeTable)
}

// TestE2E_JobSize_AReleaseOverTheMaximumPassesOnceAnAdminRaisesIt proves that
// what a team asks for one node reaches its Job, up to the maximum Job size an
// admin changes while everything runs:
//
//	the maximum is lowered to 1Gi of memory in the worker's settings ConfigMap
//	→ POST /releases (service-1, whose ftable_rows_ok asks for 1536Mi and half
//	  a core and differs from production in nothing else) → compile → parse
//	  → rejected job_size_over_maximum, naming the node, both sizes and the
//	  setting, with nothing validated and no heal trigger
//	→ the maximum is raised to 8Gi → the same code, posted again, is promoted
//	  with no validation
//	→ a run of the node creates a Job whose main container requests 1536Mi and
//	  500m of CPU, and is limited to 1536Mi; the run succeeds
//	→ the maximum is lowered again → the worker refuses the node's next Job, and
//	  run-controller does not try it again
//	→ throughout, the worker is the same pod, never restarted.
func TestE2E_JobSize_AReleaseOverTheMaximumPassesOnceAnAdminRaisesIt(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Minute)
	defer cancel()
	clients := setupClients(t, ctx)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	requireReleaseControllerHealthy(t, clients)
	waitForWorkerConnected(t, ctx, clients, 0, 3*time.Minute)
	pods := workerPods(t, ctx)
	require.Len(t, pods, 1)
	pod := pods[0]
	restarts := workerRestarts(t, ctx, pod)

	allProjects := baselineProjects(t, ctx, clients)
	released, ok := allProjects[jobSizeProject]
	require.True(t, ok, "%s has no baseline manifest", jobSizeProject)
	// Production holds the baseline's own hash for every node, and no asked
	// size, so what ftable_rows_ok asks for is all the release changes.
	var prodNodes []map[string]string
	for project, info := range allProjects {
		for _, n := range info.nodes {
			prodNodes = append(prodNodes, map[string]string{"unique_id": n.uniqueID, "project": project, "content_hash": n.contentHash})
		}
	}
	validationTap := startStreamTap(t, ctx, clients.redisClient, streams.ValidationRequestedV1)
	resetReleaseControllerQueue(t, ctx, clients)
	seedLiveRelease(t, ctx, clients, prodNodes)
	seedProductionPointers(t, ctx, clients, allProjects)

	// Whatever happens, the suite goes on with the chart's maximum.
	defer setMaxMemory(t, context.Background(), clients, defaultMaxMemory, defaultMaxMemoryBytes)

	// 1. Over the maximum: rejected right after the parse.
	setMaxMemory(t, ctx, clients, jobSizeLowMaximum, jobSizeLowMaximumBytes)
	over := "e2e-size-over-" + uuid.NewString()[:8]
	postRelease(t, clients, jobSizeProject, over, released.imageTag, false)
	waitForReleaseRejected(t, ctx, clients, over, 10*time.Minute)
	rejected := getReleaseJSON(t, clients, over)
	node := seedSchemaName + "." + jobSizeTable
	assert.Equal(t, string(model.RejectReasonJobSizeOverMaximum), rejected["reject_reason"])
	assert.Equal(t, fmt.Sprintf("%s asks for %s of memory, the maximum for project %s is %s. An admin can raise it (worker.maxJobSize)",
		node, jobSizeMemory, jobSizeProject, jobSizeLowMaximum), rejected["reject_detail"])
	assert.Equal(t, []any{node}, rejected["failing_nodes"])

	// 2. The same code passes once the maximum is raised, with nothing to
	// validate: the asked size is no part of a node's content.
	setMaxMemory(t, ctx, clients, defaultMaxMemory, defaultMaxMemoryBytes)
	within := "e2e-size-within-" + uuid.NewString()[:8]
	postRelease(t, clients, jobSizeProject, within, released.imageTag, false)
	waitForReleasePromoted(t, ctx, clients, within, 10*time.Minute)
	assertNoValidationJobsDispatched(t, ctx, clients, within)
	for _, msg := range validationTap.Entries() {
		payload, _ := msg.Values["payload"].(string)
		var p struct {
			ReleaseID string `json:"release_id"`
		}
		require.NoError(t, json.Unmarshal([]byte(payload), &p))
		require.NotContains(t, []string{over, within}, p.ReleaseID, "neither release validates anything")
	}
	pollUntil(t, ctx, 2*time.Minute, time.Second, func() (bool, error) {
		var live string
		err := clients.runControllerDB.GetContext(ctx, &live, `SELECT release_id FROM live_release WHERE tenant_id = $1`, events.DefaultTenantID)
		return live == within, err
	}, "run-controller never stored the promoted release")

	// 3. The node's Job has the size it asks for.
	runID, taskID := startJobSizeNode(t, ctx, clients)
	job := waitForAttemptJob(t, ctx, taskID, 0, 3*time.Minute)
	require.Len(t, job.Spec.Template.Spec.Containers, 1)
	size := job.Spec.Template.Spec.Containers[0].Resources
	assert.Equal(t, map[string]string{"memory": jobSizeMemory, "cpu": jobSizeCPU}, size.Requests)
	assert.Equal(t, map[string]string{"memory": jobSizeMemory}, size.Limits)
	verifySchedulerSucceeded(t, ctx, clients, runID)

	// 4. A maximum lowered after the release: the worker refuses the Job, once.
	setMaxMemory(t, ctx, clients, jobSizeLowMaximum, jobSizeLowMaximumBytes)
	_, taskID = startJobSizeNode(t, ctx, clients)
	ended := waitForTaskEnded(t, ctx, clients, taskID, jobSizeTable, 5*time.Minute)
	assert.Equal(t, "failed", ended.status)
	assert.Equal(t, []string{fmt.Sprintf("0:failed:%s:%s", model.FailureClassInvalid, model.FailureReasonRecipeRefused)}, ended.attempts,
		"a refused Job is not tried again")
	assert.Contains(t, attemptError(t, ctx, clients, taskID, 0), fmt.Sprintf(
		"asks for %s of memory, the maximum for project %s is %s; an admin can raise it (worker.maxJobSize)", jobSizeMemory, jobSizeProject, jobSizeLowMaximum))

	assert.Equal(t, []string{pod}, workerPods(t, ctx), "the worker is the same pod")
	assert.Equal(t, restarts, workerRestarts(t, ctx, pod), "the worker never restarted")
}
