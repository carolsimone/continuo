package e2e

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/require"
)

// failedLogErasureResult is what `continuo erase` prints: each component's counts and
// their total.
type failedLogErasureResult struct {
	DryRun     bool `json:"dry_run"`
	Components []struct {
		Component       string `json:"component"`
		FailedLogCopies int64  `json:"failed_log_copies"`
		FailureMessages int64  `json:"failure_messages"`
		FailureLines    int64  `json:"failure_lines"`
	} `json:"components"`
	Total struct {
		FailedLogCopies int64 `json:"failed_log_copies"`
		FailureMessages int64 `json:"failure_messages"`
		FailureLines    int64 `json:"failure_lines"`
	} `json:"total"`
}

// failedLogErasureCLI builds the continuo binary and returns it with the environment
// that points it at the five components `continuo erase` calls, as an admin's
// port-forwards would.
func failedLogErasureCLI(t *testing.T, ctx context.Context) (string, []string) {
	t.Helper()
	env := []string{
		"CONTINUO_EXECUTION_CONTROLLER_ADDR=" + getEnv("EXECUTION_CONTROLLER_HOST", "execution-controller") + ":50058",
		"CONTINUO_CATALOG_ADDR=" + getEnv("CATALOG_HOST", "catalog") + ":50052",
		"CONTINUO_RELEASE_CONTROLLER_ADDR=" + getEnv("RELEASE_CONTROLLER_HOST", "release-controller") + ":50056",
		"CONTINUO_AGENT_REMEDIATION_ADDR=" + getEnv("AGENT_REMEDIATION_HOST", "agent-remediation") + ":50054",
		"CONTINUO_RUN_CONTROLLER_ADDR=" + getEnv("RUN_CONTROLLER_HOST", "run-controller") + ":50051",
		"CONTINUO_ACTOR=e2e-admin",
	}
	return buildCLI(t, ctx), env
}

// runCLIRefused runs the binary, requires it to exit with a code other than
// 0, and returns that code and what it printed on stderr.
func runCLIRefused(t *testing.T, ctx context.Context, bin string, env []string, args ...string) (int, string) {
	t.Helper()
	cmd := exec.CommandContext(ctx, bin, args...) //nolint:gosec // bin is the binary buildCLI just compiled
	cmd.Env = append(os.Environ(), env...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	var exit *exec.ExitError
	require.True(t, errors.As(err, &exit), "continuo %v was expected to be refused: err=%v stdout=%s stderr=%s", args, err, stdout.String(), stderr.String())
	return exit.ExitCode(), stdout.String() + stderr.String()
}

// requireObjectGone fails unless continuo's bucket holds no object at key.
func requireObjectGone(t *testing.T, ctx context.Context, clients *testClients, key string) {
	t.Helper()
	if stripped := stripS3Prefix(key); stripped != "" {
		key = stripped
	}
	_, err := clients.s3Client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(e2eS3Bucket), Key: aws.String(key)})
	var notFound *types.NotFound
	require.True(t, errors.As(err, &notFound), "object %s should be deleted, HeadObject said: %v", key, err)
}
