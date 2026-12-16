package e2e

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/carolsimone/continuo/pkg/domain/model"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

const (
	// rowsScheduleName is the schedule of service-1's ftable_print_rows and
	// ftable_rows_ok and nothing else's.
	rowsScheduleName = "e2e-rows"
	// rowsTable prints 10,000 table rows, then fails; rowsOKTable prints
	// rowsOKMarker and succeeds.
	rowsTable    = "ftable_print_rows"
	rowsOKTable  = "ftable_rows_ok"
	rowsOKMarker = "e2e-rows-ok marker"
	// customerBucket is the e2e worker's customer bucket in MinIO
	// (WORKER_LOG_BUCKET in tests/e2e/k8s/worker-deployment.yaml).
	customerBucket = "continuo-worker-logs"
)

// TestE2E_Logs_TheCustomersBucketHoldsEveryLogAndContinuoTheFailedOnesCut
// proves where an attempt's log lives once the worker writes it into the
// customer's bucket:
//
//	StartRun(e2e-rows) → ftable_print_rows prints 10,000 rows and fails,
//	  ftable_rows_ok succeeds
//	→ the customer's bucket holds the failed attempt's full log, every row
//	  in it; continuo's copy (log_s3_key) holds its first 5 rows and a line
//	  counting the rest; the failure message holds the same cut and the error
//	→ the succeeded attempt has no log_s3_key; its log opens through the ui,
//	  which asks execution-controller, which asks the worker to read it from
//	  the bucket
//	→ with the worker scaled to zero, the same route says the worker is
//	  offline and names where the log lies in the bucket.
func TestE2E_Logs_TheCustomersBucketHoldsEveryLogAndContinuoTheFailedOnesCut(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	// Topology (2m) + each attempt of a model that fails at once (3 attempts,
	// 2m each on a cold stack) + the worker's restart, with headroom.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)
	defer cleanupTestData(t, ctx, clients, rowsScheduleName)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	cleanupTestData(t, ctx, clients, rowsScheduleName)
	waitForRunControllerLiveRelease(t, ctx, clients, seedTopology(t, ctx, clients))

	resp, err := clients.runClient.StartRun(ctx, &runv1.StartRunRequest{RequestId: uuid.NewString(), ScheduleName: rowsScheduleName})
	require.NoError(t, err, "StartRun(%s)", rowsScheduleName)
	runID, err := uuid.Parse(resp.RunId)
	require.NoError(t, err)
	failedTask, okTask := taskOfRun(t, ctx, clients, runID, rowsTable), taskOfRun(t, ctx, clients, runID, rowsOKTable)
	t.Logf("run %s, task %s of %s, task %s of %s", runID, failedTask, rowsTable, okTask, rowsOKTable)

	failed := waitForTaskEnded(t, ctx, clients, failedTask, rowsTable, 15*time.Minute)
	require.NotEmpty(t, failed.attempts)
	require.Equal(t, fmt.Sprintf("0:failed:%s:%s", model.FailureClassTask, model.FailureReasonExitCode), failed.attempts[0])
	ok := waitForTaskEnded(t, ctx, clients, okTask, rowsOKTable, 10*time.Minute)
	require.Equal(t, "succeeded", ok.status, "%s succeeds", rowsOKTable)

	// The failed attempt: every row in the customer's bucket, five in
	// continuo's copy and in the failure message.
	full := customerLogText(t, ctx, clients, failedTask)
	require.Equal(t, 10000, strings.Count(full, "@acme.example"), "the customer's bucket holds every row")
	var logKey, message string
	pollUntil(t, ctx, 2*time.Minute, 2*time.Second, func() (bool, error) {
		err := clients.runControllerDB.QueryRowContext(ctx,
			`SELECT coalesce(log_s3_key, ''), coalesce(error_message, '') FROM task_attempts WHERE task_id = $1 AND attempt = 0`, failedTask).
			Scan(&logKey, &message)
		return logKey != "", err
	}, "attempt 0 of "+rowsTable+" never stored continuo's copy of its log")
	ours := storedText(t, ctx, clients, logKey)
	require.Equal(t, 5, strings.Count(ours, "@acme.example"), "continuo's copy holds the first 5 rows")
	require.Contains(t, ours, "… 9,995 more rows like these were cut")
	require.Contains(t, ours, "invalid input syntax for type integer", "continuo's copy keeps the error")
	require.Equal(t, 5, strings.Count(message, "@acme.example"), "the failure message holds the first 5 rows: %s", message)
	require.Contains(t, message, "… 9,995 more rows like these were cut")
	require.Contains(t, message, "invalid input syntax for type integer", "the failure message keeps the error line")

	// Failed-log erasure, as an admin runs it for a deletion request: the
	// tenant's failed-log erasure is refused while its worker is connected, then the
	// failed attempt's failed-log erasure deletes continuo's copy and its failure
	// message, and leaves the customer's bucket alone.
	bin, env := failedLogErasureCLI(t, ctx)
	code, refused := runCLIRefused(t, ctx, bin, env, "erase", "tenant", "default", "--reason", "e2e failed-log erasure", "--dry-run")
	require.Equal(t, 4, code, "a tenant's failed-log erasure is a conflict while its worker is connected: %s", refused)
	require.Contains(t, refused, "execution-controller", "the refusal names the component: %s", refused)
	var erased failedLogErasureResult
	runCLI(t, ctx, bin, env, &erased, "erase", "attempts", fmt.Sprintf("%s/0", failedTask), "--reason", "e2e deletion request")
	require.False(t, erased.DryRun)
	require.Equal(t, int64(1), erased.Total.FailedLogCopies, "continuo's copy of the failed log is deleted: %+v", erased)
	require.Positive(t, erased.Total.FailureMessages, "the failure messages are removed: %+v", erased)
	requireObjectGone(t, ctx, clients, logKey)
	require.NoError(t, clients.runControllerDB.QueryRowContext(ctx,
		`SELECT coalesce(log_s3_key, ''), coalesce(error_message, '') FROM task_attempts WHERE task_id = $1 AND attempt = 0`, failedTask).
		Scan(&logKey, &message))
	require.Empty(t, logKey, "run-controller no longer names the deleted copy")
	require.Empty(t, message, "run-controller keeps no failure message")
	var factsMessage string
	require.NoError(t, clients.executionDB.QueryRowContext(ctx,
		`SELECT coalesce(facts ->> 'log_message', '') || coalesce(facts ->> 'message', '') || coalesce(facts ->> 'log_s3_key', '') || coalesce(error_message, '') || coalesce(dbt_log_uri, '') FROM deployments WHERE task_id = $1 AND mode = 'production' AND attempt = 0`, failedTask).
		Scan(&factsMessage))
	require.Empty(t, factsMessage, "execution-controller keeps no failure message, log address or error message")
	require.Equal(t, 10000, strings.Count(customerLogText(t, ctx, clients, failedTask), "@acme.example"), "the customer's bucket is never touched")
	var again failedLogErasureResult
	runCLI(t, ctx, bin, env, &again, "erase", "attempts", fmt.Sprintf("%s/0", failedTask), "--reason", "e2e deletion request")
	require.Zero(t, again.Total.FailedLogCopies+again.Total.FailureMessages+again.Total.FailureLines, "a second failed-log erasure erases nothing more: %+v", again)

	// The succeeded attempt: no copy of continuo's; its log opens through
	// the worker.
	var okKey string
	require.NoError(t, clients.runControllerDB.QueryRowContext(ctx,
		`SELECT coalesce(log_s3_key, '') FROM task_attempts WHERE task_id = $1 AND attempt = 0`, okTask).Scan(&okKey))
	require.Empty(t, okKey, "continuo keeps no copy of a succeeded attempt's log")
	status, body := getAttemptLog(t, ctx, clients, okTask)
	require.Equal(t, http.StatusOK, status, body)
	require.Contains(t, body, rowsOKMarker, "the succeeded attempt's log opens through the worker")
	require.Equal(t, customerLogText(t, ctx, clients, okTask), strings.TrimSpace(body), "the log read through the worker is the bucket's copy")

	// With the worker offline, the route names where the log lies.
	scaleBackToOneWhenDone(t, "worker")
	connected := waitForWorkerConnected(t, ctx, clients, 0, 3*time.Minute)
	out, err := kubectlOut(ctx, "scale", "deployment/worker", "--replicas=0")
	require.NoError(t, err, out)
	location := customerLogLocation(t, ctx, clients, okTask)
	pollUntil(t, ctx, 3*time.Minute, 2*time.Second, func() (bool, error) {
		status, body = getAttemptLog(t, ctx, clients, okTask)
		return status == http.StatusConflict, nil
	}, "the log route never said the worker is offline")
	require.Contains(t, body, "offline")
	require.Contains(t, body, location, "the route names where the log lies in the customer's bucket")
	out, err = kubectlOut(ctx, "scale", "deployment/worker", "--replicas=1")
	require.NoError(t, err, out)
	waitForWorkerConnected(t, ctx, clients, connected.Epoch, 3*time.Minute)
}

// customerLogLocation is where the customer's bucket holds attempt 0 of the
// task's log, as the attempt's exit record named it.
func customerLogLocation(t *testing.T, ctx context.Context, clients *testClients, taskID uuid.UUID) string {
	t.Helper()
	var location string
	pollUntil(t, ctx, 2*time.Minute, 2*time.Second, func() (bool, error) {
		err := clients.executionDB.QueryRowContext(ctx,
			`SELECT coalesce(facts ->> 'customer_log', '') FROM deployments WHERE task_id = $1 AND mode = 'production' AND attempt = 0`, taskID).
			Scan(&location)
		return location != "", err
	}, "attempt 0 never named its log in the customer's bucket")
	require.True(t, strings.HasPrefix(location, "s3://"+customerBucket+"/continuo-logs/"), location)
	return location
}

// customerLogText is the text of attempt 0 of the task's log in the
// customer's bucket.
func customerLogText(t *testing.T, ctx context.Context, clients *testClients, taskID uuid.UUID) string {
	t.Helper()
	return bucketText(t, ctx, clients, customerLogLocation(t, ctx, clients, taskID))
}

// bucketText is the text of the log at location (s3://<bucket>/<key>) in the
// customer's bucket.
func bucketText(t *testing.T, ctx context.Context, clients *testClients, location string) string {
	t.Helper()
	key := strings.TrimPrefix(location, "s3://"+customerBucket+"/")
	obj, err := clients.s3Client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(customerBucket), Key: aws.String(key)})
	require.NoError(t, err, "reading s3://%s/%s", customerBucket, key)
	defer obj.Body.Close()
	data, err := io.ReadAll(obj.Body)
	require.NoError(t, err)
	return strings.TrimSpace(string(data))
}

// getAttemptLog opens attempt 0 of the task's log through the ui, as the
// attempt's log link does, and returns the status and the text.
func getAttemptLog(t *testing.T, ctx context.Context, clients *testClients, taskID uuid.UUID) (int, string) {
	t.Helper()
	return getUILog(t, ctx, clients, fmt.Sprintf("/api/attempts/%s/0/log", taskID))
}

// getUILog opens the log at the ui's path and returns the status and the
// text.
func getUILog(t *testing.T, ctx context.Context, clients *testClients, path string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, clients.uiBase+path, nil)
	require.NoError(t, err)
	res, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	require.NoError(t, err)
	return res.StatusCode, string(body)
}
