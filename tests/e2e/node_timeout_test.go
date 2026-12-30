package e2e

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/streams"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// timeoutOnlyReleaseProject is the project the release is posted for. Its
	// own code does not change.
	timeoutOnlyReleaseProject = "service-1"

	// timeoutOnlyDeclaringProject owns the node that declares the timeout. Its
	// manifest is staged under its production pointer rather than under the
	// released project's key, because a release's compile Job overwrites
	// <project>/<release_id>/manifest.json for the project it compiles.
	timeoutOnlyDeclaringProject = "service-2"

	// timeoutOnlyNodeKey is the declaring node's key in run-controller's topology.
	timeoutOnlyNodeKey = ftableEUniqueID

	// timeoutOnlyMinutes is the declared meta.timeout_minutes, and
	// timeoutOnlySeconds the same value as the topology carries it.
	timeoutOnlyMinutes = 480
	timeoutOnlySeconds = timeoutOnlyMinutes * 60
)

// TestE2E_ReleasePromote_ATimeoutOnlyChangePromotesWithoutValidation proves
// that declaring a node's task timeout is not a code change:
//
//	service-2's production manifest is a copy of its baseline whose ftable_e
//	declares config.meta.timeout_minutes = 480 and nothing else
//	→ POST /releases (service-1, unchanged code) → compile → topology-controller
//	  writes the assembled topology with timeout_seconds = 28800 on ftable_e
//	→ release-controller: every content_hash equals the live release's, so no node
//	  is changed and the release promotes with no validation.requested:v1 and
//	  no validation Job
//	→ release.promoted:v1 → run-controller stores the release's nodes, ftable_e carrying
//	  28800 and every other node NULL but service-1's ftable_deadline, which
//	  declares its own 60 seconds.
//
// meta is outside the content hash, so the seeded live release holds the
// baseline's own hashes for every node.
func TestE2E_ReleasePromote_ATimeoutOnlyChangePromotesWithoutValidation(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	// compile + parse + promote (10m) + run-controller applying the promotion (2m) +
	// the no-validation grace window, with headroom.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)

	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	requireReleaseControllerHealthy(t, clients)

	releaseID := "e2e-timeout-" + uuid.NewString()[:8]
	t.Logf("release_id=%s released_project=%s timeout_node=%s (project %s)",
		releaseID, timeoutOnlyReleaseProject, timeoutOnlyNodeKey, timeoutOnlyDeclaringProject)

	allProjects := baselineProjects(t, ctx, clients)
	require.NotEmpty(t, allProjects, "no baseline manifests in S3 — setup.sh must run before the e2e suite")
	released, ok := allProjects[timeoutOnlyReleaseProject]
	require.True(t, ok, "%s has no baseline manifest", timeoutOnlyReleaseProject)
	require.NotEmpty(t, released.imageTag)
	declaring, ok := allProjects[timeoutOnlyDeclaringProject]
	require.True(t, ok, "%s has no baseline manifest", timeoutOnlyDeclaringProject)

	// Production holds the baseline's own hash for every node, the declaring
	// node included.
	var prodNodes []map[string]string
	for svc, si := range allProjects {
		for _, n := range si.nodes {
			prodNodes = append(prodNodes, map[string]string{
				"unique_id":    n.uniqueID,
				"project":      svc,
				"content_hash": n.contentHash,
			})
		}
	}

	// Tap the stream before the release is posted: the trim loop removes
	// consumed entries, so the check below reads what the tap recorded.
	validationTap := startStreamTap(t, ctx, clients.redisClient, streams.ValidationRequestedV1)

	resetReleaseControllerQueue(t, ctx, clients)
	seedLiveRelease(t, ctx, clients, prodNodes)
	seedProductionPointers(t, ctx, clients, allProjects)

	// Copy service-2's baseline manifest, declare the timeout on one model, copy
	// the baseline's compile extras beside it, and pin service-2's production
	// pointer at the copy so the assembled set the release parses carries it.
	stagedReleaseID := releaseID + "-src"
	stagedKey := projectFileKey(fmt.Sprintf("%s/%s/manifest.json", timeoutOnlyDeclaringProject, stagedReleaseID))
	baselineKey := projectFileKey(fmt.Sprintf("%s/%s/manifest.json", timeoutOnlyDeclaringProject, e2eBaselineReleaseID))
	putS3Object(t, ctx, clients, stagedKey, manifestDeclaringTimeout(t, getS3Object(t, ctx, clients, baselineKey)))
	copyBaselineExtras(t, ctx, clients, timeoutOnlyDeclaringProject, stagedReleaseID)
	// Put the pointer back and drop the staged manifest so no later test reads
	// the declared timeout. Deferred, so it runs when the test function returns,
	// before the cleanup setupClients registered closes the pools.
	defer func() {
		_, err := clients.s3Client.DeleteObject(context.Background(), &s3.DeleteObjectInput{
			Bucket: aws.String(e2eS3Bucket),
			Key:    aws.String(stagedKey),
		})
		if err != nil {
			t.Logf("delete staged manifest s3://%s/%s: %v", e2eS3Bucket, stagedKey, err)
		}
	}()
	pinProductionPointer(t, ctx, clients, timeoutOnlyDeclaringProject, stagedReleaseID, declaring.imageTag)
	defer pinProductionPointer(t, context.Background(), clients,
		timeoutOnlyDeclaringProject, e2eBaselineReleaseID, declaring.imageTag)

	postRelease(t, clients, timeoutOnlyReleaseProject, releaseID, released.imageTag, false)

	// No node differs from production, so the release promotes with nothing to
	// validate: no validation.requested:v1 and no validation Job.
	waitForReleasePromoted(t, ctx, clients, releaseID, 10*time.Minute)
	assertNoValidationJobsDispatched(t, ctx, clients, releaseID)
	for _, msg := range validationTap.Entries() {
		payload, _ := msg.Values["payload"].(string)
		var p struct {
			ReleaseID string `json:"release_id"`
		}
		if json.Unmarshal([]byte(payload), &p) == nil {
			require.NotEqual(t, releaseID, p.ReleaseID,
				"a timeout-only release must not request validation")
		}
	}

	// run-controller's live release carries the declared timeout on that node and no
	// other node declares one.
	waitForNodeTimeoutSeconds(t, ctx, clients, releaseID, timeoutOnlyNodeKey, timeoutOnlySeconds)
	requireNoOtherNodeTimeout(t, ctx, clients, releaseID, timeoutOnlyNodeKey)
	t.Logf("✅ timeout-only release %s promoted without validation; %s carries timeout_seconds=%d",
		releaseID, timeoutOnlyNodeKey, timeoutOnlySeconds)
}

// waitForNodeTimeoutSeconds polls run-controller until its live release is releaseID and
// nodeKey carries timeout_seconds = want. The poll retries a missing row (the
// release is not stored yet) silently; any other error and the last observed
// value are kept for the failure message.
func waitForNodeTimeoutSeconds(t *testing.T, ctx context.Context, clients *testClients, releaseID, nodeKey string, want int64) {
	t.Helper()
	var (
		declared sql.NullInt64
		lastErr  error
		observed = "no row yet"
	)
	deadline := time.Now().Add(2 * time.Minute)
	for {
		err := clients.runControllerDB.GetContext(ctx, &declared, `
			SELECT n.timeout_seconds
			  FROM live_release l
			  JOIN topology_nodes n ON n.tenant_id = l.tenant_id AND n.release_id = l.release_id
			 WHERE l.tenant_id = $1 AND l.release_id = $2 AND n.node_key = $3`,
			events.DefaultTenantID, releaseID, nodeKey)
		switch {
		case errors.Is(err, sql.ErrNoRows):
		case err != nil:
			lastErr = err
		default:
			lastErr = nil
			observed = "timeout_seconds=NULL"
			if declared.Valid {
				observed = fmt.Sprintf("timeout_seconds=%d", declared.Int64)
			}
			if declared.Valid && declared.Int64 == want {
				return
			}
		}
		if time.Now().After(deadline) {
			require.FailNow(t, fmt.Sprintf(
				"timeout waiting for run-controller's live release %s to carry timeout_seconds=%d on %s: last observed %s, last query error: %v",
				releaseID, want, nodeKey, observed, lastErr))
		}
		select {
		case <-ctx.Done():
			require.FailNow(t, "context done while waiting for the declared timeout: "+ctx.Err().Error())
		case <-time.After(2 * time.Second):
		}
	}
}

// requireNoOtherNodeTimeout asserts that, in run-controller's copy of releaseID, no node
// other than nodeKey carries a timeout, but for the deadline fixture: service-1's
// ftable_deadline declares deadlineTimeoutMinutes in its model, so a release
// that holds service-1's models carries that timeout on it.
func requireNoOtherNodeTimeout(t *testing.T, ctx context.Context, clients *testClients, releaseID, nodeKey string) {
	t.Helper()
	var others []string
	require.NoError(t, clients.runControllerDB.SelectContext(ctx, &others, `
		SELECT n.node_key || '=' || n.timeout_seconds
		  FROM live_release l
		  JOIN topology_nodes n ON n.tenant_id = l.tenant_id AND n.release_id = l.release_id
		 WHERE l.tenant_id = $1 AND l.release_id = $2
		   AND n.node_key <> $3 AND n.timeout_seconds IS NOT NULL
		 ORDER BY n.node_key`,
		events.DefaultTenantID, releaseID, nodeKey))
	deadlineFixture := fmt.Sprintf("%s.%s=%d", seedSchemaName, deadlineTable, deadlineTimeoutMinutes*60)
	for _, other := range others {
		require.Equal(t, deadlineFixture, other,
			"no node other than %s declares a timeout, but the deadline fixture its model declares", nodeKey)
	}
}

const (
	// deadlineScheduleName is the schedule of the deadline fixture and its
	// downstream, and nothing else.
	deadlineScheduleName = "e2e-deadline"
	// deadlineTable is service-1's ftable_deadline: it declares a task timeout
	// of deadlineTimeoutMinutes and sleeps for ten minutes.
	deadlineTable = "ftable_deadline"
	// deadlineDownTable is service-1's ftable_deadline_down, which reads
	// ftable_deadline.
	deadlineDownTable = "ftable_deadline_down"
	// deadlineTimeoutMinutes is the meta.timeout_minutes ftable_deadline's model
	// declares; e2eTopology gives the node the same timeout in seconds.
	deadlineTimeoutMinutes = 1

	// clockTolerance absorbs the second-granular Kubernetes timestamps and the
	// skew between the clocks of the containers the e2e stack runs in.
	clockTolerance = 5 * time.Second
)

// deadlineMachineWait is how long the deadline test keeps the Job waiting for a
// machine: well under the machine timeout, and longer than clockTolerance, so
// a deadline counted from the Job's creation would show.
const deadlineMachineWait = 20 * time.Second

// TestE2E_NodeTimeout_ATaskPastItsDeadlineFailsWithoutARetry proves that a
// task's timeout stops it, that its wait for a machine takes nothing of that
// time, and that a timeout is not retried:
//
//	ftable_deadline declares a one-minute task timeout and sleeps for ten
//	→ every machine of the cluster is cordoned → StartRun(e2e-deadline) →
//	  run-controller dispatches attempt 0 with the node's timeout
//	→ its Job's pod carries an activeDeadlineSeconds of the start timeout plus
//	  that minute, and the Job one of the machine timeout on top
//	→ the pod waits for a machine for deadlineMachineWait → the machines are
//	  uncordoned → the pod runs
//	→ Kubernetes stops the pod at its deadline (DeadlineExceeded), counted from
//	  the moment it got a machine
//	→ execution-controller reports attempt 0 failed (timeout,
//	  deadline_exceeded), with a message that names the node's timeout
//	→ run-controller fails the task without a retry, skips ftable_deadline_down and
//	  fails the run.
//
// The attempt runs for about a minute, so its reports also show what the
// telemetry process in its pod tells: while the attempt runs, when its main
// container and the node's code started; once it has ended, what the main container
// used, and when and how it ended.
//
// No new pod of any namespace starts while the machines are cordoned, so this
// test must never run in parallel with another.
func TestE2E_NodeTimeout_ATaskPastItsDeadlineFailsWithoutARetry(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	// Topology (2m) + the wait for a machine + the pod's deadline (start
	// timeout + 1m) + the pod's stop and the report (6m) + the run's
	// finalization, with headroom.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)
	defer cleanupTestData(t, ctx, clients, deadlineScheduleName)
	// Kubernetes kills the pod at the deadline, but the warehouse runs a query
	// whose client is gone until the query ends: end the sleep with the test.
	defer endDeadlineQuery(t, clients)

	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	cleanupTestData(t, ctx, clients, deadlineScheduleName)
	machineTimeout, startTimeout := jobMachineTimeout(t, ctx), jobStartTimeout(t, ctx)
	require.Greater(t, machineTimeout, deadlineMachineWait+clockTolerance, "the attempt must not reach its machine timeout")

	waitForRunControllerLiveRelease(t, ctx, clients, seedTopology(t, ctx, clients))

	reports := startStreamTap(t, ctx, clients.redisClient, streams.TaskStatusUpdatedV1)
	cordonMachines(t, ctx)
	resp, err := clients.runClient.StartRun(ctx, &runv1.StartRunRequest{RequestId: uuid.NewString(), ScheduleName: deadlineScheduleName})
	require.NoError(t, err, "StartRun(%s)", deadlineScheduleName)
	runID, err := uuid.Parse(resp.RunId)
	require.NoError(t, err, "StartRun must return the run's id")
	t.Logf("run %s of %s started", runID, deadlineScheduleName)
	taskID := taskOfRun(t, ctx, clients, runID, deadlineTable)

	// The pod's deadline is the start timeout plus the node's own timeout; the
	// Job may wait for a machine besides.
	deadline := startTimeout + deadlineTimeoutMinutes*time.Minute
	job := waitForAttemptJob(t, ctx, taskID, 0, 3*time.Minute)
	podDeadline := job.Spec.Template.Spec.ActiveDeadlineSeconds
	require.NotNil(t, podDeadline, "the pod of Job %s must carry an active deadline", job.Metadata.Name)
	require.Equal(t, int64(deadline.Seconds()), *podDeadline,
		"the pod of Job %s runs up to the start timeout (%s) plus the node's task timeout (%d min)",
		job.Metadata.Name, startTimeout, deadlineTimeoutMinutes)
	require.NotNil(t, job.Spec.ActiveDeadlineSeconds, "Job %s must carry an active deadline", job.Metadata.Name)
	require.Equal(t, int64((machineTimeout + deadline).Seconds()), *job.Spec.ActiveDeadlineSeconds,
		"Job %s may wait for a machine (%s) besides the time of its pod (%s)", job.Metadata.Name, machineTimeout, deadline)

	// The pod waits for a machine, and gets one.
	selector := "task-id=" + taskID.String()
	pollUntil(t, ctx, deadlineMachineWait, time.Second, func() (bool, error) {
		pods, err := getK8sPods(ctx, selector)
		return err == nil && len(pods.Items) == 1, err
	}, "the Job got no pod")
	time.Sleep(time.Until(job.Metadata.CreationTimestamp.Add(deadlineMachineWait)))
	uncordonMachines(t)
	var onMachineSince time.Time
	pollUntil(t, ctx, time.Minute, time.Second, func() (bool, error) {
		pods, err := getK8sPods(ctx, selector)
		if err != nil || len(pods.Items) != 1 {
			return false, err
		}
		at, ok := pods.Items[0].onMachineSince()
		onMachineSince = at
		return ok, nil
	}, "the pod got no machine once the machines took new pods")
	waited := onMachineSince.Sub(job.Metadata.CreationTimestamp)
	require.GreaterOrEqual(t, waited, deadlineMachineWait-time.Second, "the pod got its machine only once the machines were uncordoned")
	t.Logf("the pod got a machine %s after its Job was created", waited)

	ended := waitForTaskEnded(t, ctx, clients, taskID, deadlineTable, deadline+6*time.Minute)
	require.Equal(t, []string{
		fmt.Sprintf("0:failed:%s:%s", model.FailureClassTimeout, model.FailureReasonDeadlineExceeded),
	}, ended.attempts, "attempt 0 fails at its deadline and no attempt follows it")
	require.Equal(t, "failed", ended.status)
	require.Equal(t, 0, ended.attempt)

	// It failed at the pod's deadline, counted from the moment the pod got its
	// machine: not sooner, and not much later than the pod takes to stop.
	elapsed := attemptReportedAt(t, ctx, clients, taskID, 0).Sub(onMachineSince)
	t.Logf("attempt 0 reported failed %s after its pod got a machine (deadline %s)", elapsed.Round(time.Second), deadline)
	require.GreaterOrEqual(t, elapsed, deadline-clockTolerance,
		"the attempt must not fail before its pod's deadline")
	require.Less(t, elapsed, deadline+3*time.Minute,
		"the attempt fails once its pod has stopped after the deadline")
	// Kubernetes ended the pod itself: neither the worker, which deletes the Job
	// and with it the pod, nor the Job's own deadline, at which Kubernetes
	// deletes the pod.
	pods, err := getK8sPods(ctx, selector)
	require.NoError(t, err)
	require.Len(t, pods.Items, 1, "a pod that ended at its own deadline stays until its Job is deleted")
	require.Equal(t, "Failed", pods.Items[0].Status.Phase)
	require.Equal(t, "DeadlineExceeded", pods.Items[0].Status.Reason, "Kubernetes ended the pod at the pod's own deadline")

	failed := waitForReport(t, ctx, reports, runID, model.AttemptStatusFailed)
	assert.True(t, strings.HasPrefix(failed.ErrorMessage, "stopped at its deadline: its timeout of 1 minute, plus the time its pod was given to start"),
		"the final report's message says first that the attempt was stopped at its deadline, and names the node's timeout: %q", failed.ErrorMessage)
	require.NotNil(t, failed.NodeTelemetry, "the final report carries what the pod told until the deadline")
	assert.NotNil(t, failed.NodeTelemetry.CPUTimeSeconds, "the main container's CPU time")
	assert.NotNil(t, failed.NodeTelemetry.MemoryPeakBytes, "the main container's memory peak")
	require.NotNil(t, failed.StartedAt, "the final report tells when the main container started")
	require.NotNil(t, failed.FinishedAt, "the final report tells when the main container ended")
	assert.False(t, failed.FinishedAt.Before(*failed.StartedAt), "the main container started at %s and ended at %s", failed.StartedAt, failed.FinishedAt)
	assert.NotNil(t, failed.ExecutionSeconds, "the final report tells how long the main container ran")
	assert.NotNil(t, failed.ExitCode, "the final report tells the main container's exit code")
	running := waitForReport(t, ctx, reports, runID, model.AttemptStatusRunning)
	assert.NotNil(t, running.MainContainerStartedAt, "while the attempt ran, a report told when its main container started")
	assert.NotNil(t, running.CodeStartedAt, "while the attempt ran, a report told when the node's code started")

	verifyTasksSkipped(t, ctx, clients, runID, []string{deadlineDownTable})
	verifyNoJobsDeployed(t, ctx, []string{deadlineDownTable})
	verifySchedulerFailed(t, ctx, clients, runID)
	t.Logf("✅ %s failed at its deadline without a retry; %s skipped", deadlineTable, deadlineDownTable)
}

// endDeadlineQuery terminates the warehouse backends still running
// ftable_deadline's sleep, and logs how many it ended.
func endDeadlineQuery(t *testing.T, clients *testClients) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var ended []bool
	err := clients.dbtDB.SelectContext(ctx, &ended, `
		SELECT pg_terminate_backend(pid)
		  FROM pg_stat_activity
		 WHERE datname = current_database() AND pid <> pg_backend_pid()
		   AND query LIKE '%' || $1 || '%' AND query LIKE '%pg_sleep%'`, deadlineTable)
	if err != nil {
		t.Logf("Warning: failed to end the warehouse query of %s: %v", deadlineTable, err)
		return
	}
	t.Logf("ended %d warehouse queries of %s", len(ended), deadlineTable)
}

// manifestDeclaringTimeout returns body, a dbt manifest.json, re-encoded with
// config.meta.timeout_minutes set on the timeoutOnlyNodeKey model and no other
// change. Numbers round-trip exactly (decodeJSONDoc keeps json.Number), so every
// other byte of every node's content stays what it was.
func manifestDeclaringTimeout(t *testing.T, body []byte) []byte {
	t.Helper()
	doc, err := decodeJSONDoc(body)
	require.NoError(t, err, "parse manifest.json")
	found := false
	for _, nv := range asObjectMap(doc["nodes"]) {
		n, ok := nv.(map[string]interface{})
		if !ok {
			continue
		}
		schema, _ := n["schema"].(string)
		name, _ := n["name"].(string)
		if resourceType, _ := n["resource_type"].(string); resourceType != "model" || schema+"."+name != timeoutOnlyNodeKey {
			continue
		}
		config, ok := n["config"].(map[string]interface{})
		require.True(t, ok, "%s must carry a config object", timeoutOnlyNodeKey)
		meta, ok := config["meta"].(map[string]interface{})
		require.True(t, ok, "%s must carry config.meta (its owner lives there)", timeoutOnlyNodeKey)
		require.NotContains(t, meta, "timeout_minutes", "%s must not already declare a timeout", timeoutOnlyNodeKey)
		meta["timeout_minutes"] = json.Number(fmt.Sprint(timeoutOnlyMinutes))
		found = true
	}
	require.True(t, found, "%s must exist in the %s baseline manifest", timeoutOnlyNodeKey, timeoutOnlyDeclaringProject)
	out, err := json.Marshal(doc)
	require.NoError(t, err, "encode manifest.json")
	return out
}
