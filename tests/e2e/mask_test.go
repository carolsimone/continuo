package e2e

import (
	"context"
	"fmt"
	"io"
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
	// maskScheduleName is the schedule of service-1's ftable_print_secret
	// and nothing else's.
	maskScheduleName = "e2e-mask"
	// maskTable prints the warehouse password its container receives and a
	// marker the e2e install's extra masking pattern matches, then fails.
	maskTable = "ftable_print_secret"
	// maskMarker is the marker it prints, which WORKER_MASK_PATTERNS of the
	// e2e worker (tests/e2e/k8s/worker-deployment.yaml, docker-compose.yml)
	// matches.
	maskMarker = "e2e-mask-marker-4711"
)

// TestE2E_Masking_APasswordAJobPrintsIsMaskedInEveryCopyOfItsOutput proves
// that a secret a Job prints never leaves its pod:
//
//	StartRun(e2e-mask) → ftable_print_secret's Job runs dbt under mask, with
//	  service-1's warehouse login, and dbt logs the login's password and a
//	  marker, then the model fails
//	→ the live output, the stored log of the attempt and its failure message
//	  each show "password=[MASKED]" and "marker=[MASKED]", and none holds the
//	  password or the marker
//	→ the attempt fails as any dbt error does (task exit_code), so mask passes
//	  dbt's exit code through.
func TestE2E_Masking_APasswordAJobPrintsIsMaskedInEveryCopyOfItsOutput(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	// Topology (2m) + each attempt of a model that fails at once (3 attempts,
	// 2m each on a cold stack), with headroom.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)
	defer cleanupTestData(t, ctx, clients, maskScheduleName)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	cleanupTestData(t, ctx, clients, maskScheduleName)
	waitForRunControllerLiveRelease(t, ctx, clients, seedTopology(t, ctx, clients))

	password := "local-" + warehouseLoginOf("service-1")
	resp, err := clients.runClient.StartRun(ctx, &runv1.StartRunRequest{RequestId: uuid.NewString(), ScheduleName: maskScheduleName})
	require.NoError(t, err, "StartRun(%s)", maskScheduleName)
	runID, err := uuid.Parse(resp.RunId)
	require.NoError(t, err)
	taskID := taskOfRun(t, ctx, clients, runID, maskTable)
	t.Logf("run %s, task %s of %s", runID, taskID, maskTable)

	conn := dialAttemptOutput(t, taskID.String(), 0, "")
	frames := readOutput(t, conn, 5*time.Minute, func(fs []outputFrame) bool {
		return len(fs) > 0 && fs[len(fs)-1].Type == "ended"
	})
	live := printedText(t, frames, "dbt-job")
	requireMasked(t, "the live output", live, password)

	ended := waitForTaskEnded(t, ctx, clients, taskID, maskTable, 10*time.Minute)
	require.NotEmpty(t, ended.attempts)
	require.Equal(t, fmt.Sprintf("0:failed:%s:%s", model.FailureClassTask, model.FailureReasonExitCode), ended.attempts[0],
		"dbt's failing exit code passes through mask: the attempt fails as any dbt error does")

	var logKey, message string
	pollUntil(t, ctx, 2*time.Minute, 2*time.Second, func() (bool, error) {
		err := clients.runControllerDB.QueryRowContext(ctx,
			`SELECT coalesce(log_s3_key, ''), coalesce(error_message, '') FROM task_attempts WHERE task_id = $1 AND attempt = 0`, taskID).
			Scan(&logKey, &message)
		return logKey != "", err
	}, "attempt 0 of "+maskTable+" never stored its log")
	requireMasked(t, "the stored log "+logKey, storedText(t, ctx, clients, logKey), password)
	require.NotContains(t, message, password, "the failure message holds no password")
	require.NotContains(t, message, maskMarker, "the failure message holds no marker")
}

// unmasked is the command a Job container runs under mask: the words after
// `/continuo-bin/mask --`, which every container with a secret role starts
// with. It fails the test when command does not start so.
func unmasked(t *testing.T, command []string) []string {
	t.Helper()
	require.GreaterOrEqual(t, len(command), 3, "command %v", command)
	require.Equal(t, []string{"/continuo-bin/mask", "--"}, command[:2], "the container runs its command under mask: %v", command)
	return command[2:]
}

// requireMasked requires that text, a copy of the attempt's output, shows
// [MASKED] in place of the password and of the marker, and holds neither.
func requireMasked(t *testing.T, what, text, password string) {
	t.Helper()
	require.Contains(t, text, "password=[MASKED]", "%s masks the password", what)
	require.Contains(t, text, "marker=[MASKED]", "%s masks the extra pattern's match", what)
	require.NotContains(t, text, password, "%s holds the password", what)
	require.NotContains(t, text, maskMarker, "%s holds the marker", what)
}

// storedText is the text of the object at key in the e2e bucket, an s3://
// address or a plain key.
func storedText(t *testing.T, ctx context.Context, clients *testClients, key string) string {
	t.Helper()
	if stripped := stripS3Prefix(key); stripped != "" {
		key = stripped
	}
	out, err := clients.s3Client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(e2eS3Bucket), Key: aws.String(key)})
	require.NoError(t, err, "reading %s", key)
	defer out.Body.Close()
	body, err := io.ReadAll(out.Body)
	require.NoError(t, err)
	return strings.TrimSpace(string(body))
}
