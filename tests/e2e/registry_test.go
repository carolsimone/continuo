package e2e

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// TestE2E_Registry_AJobNamedByDigestStartsInKind runs a Job whose image is
// service-1's dbt image named by the digest the local registry gave it
// (scripts/lib/registry.sh), and checks that the pod ran that very image: kind
// pulls from the registry, so a Job can name an image image@sha256:….
func TestE2E_Registry_AJobNamedByDigestStartsInKind(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	verifyK8sAvailable(t, ctx)

	image := recordedJobImage(t, "service-1:"+baselineImageTags(t)["service-1"])
	repository, digest, ok := strings.Cut(image.ByDigest, "@")
	require.True(t, ok, "%s names no digest", image.ByDigest)
	require.Regexp(t, `^sha256:[0-9a-f]{64}$`, digest)
	tagAt := strings.LastIndex(image.ByTag, ":")
	require.Greater(t, tagAt, strings.LastIndex(image.ByTag, "/"), "%s names no tag", image.ByTag)
	require.Equal(t, repository, image.ByTag[:tagAt],
		"the image by digest and the image by tag name one repository")

	job := "e2e-image-by-digest-" + uuid.NewString()[:8]
	t.Cleanup(func() {
		out, err := exec.Command("kubectl", "delete", "job", job, "-n", "default", //nolint:gosec // job is built above from a fixed prefix and a UUID
			"--ignore-not-found", "--wait=false").CombinedOutput()
		if err != nil {
			t.Logf("delete Job %s: %v: %s", job, err, out)
		}
	})
	manifest := fmt.Sprintf(`apiVersion: batch/v1
kind: Job
metadata:
  name: %[1]s
  namespace: default
  labels:
    app: e2e-image-by-digest
spec:
  backoffLimit: 0
  activeDeadlineSeconds: 180
  ttlSecondsAfterFinished: 300
  template:
    metadata:
      labels:
        app: e2e-image-by-digest
    spec:
      restartPolicy: Never
      containers:
        - name: by-digest
          image: %[2]s
          imagePullPolicy: Always
          command: ["dbt", "--version"]
`, job, image.ByDigest)
	apply := exec.CommandContext(ctx, "kubectl", "apply", "-f", "-")
	apply.Stdin = strings.NewReader(manifest)
	out, err := apply.CombinedOutput()
	require.NoError(t, err, "apply Job %s: %s", job, out)

	// The Job ends succeeded or failed (backoffLimit 0), so the wait stops at
	// whichever comes first rather than waiting out the deadline on a failure.
	// A pod that cannot pull its image fails the Job only at its deadline
	// (180 s), which the wait outlasts, so that failure reaches the pod
	// description below instead of a bare timeout.
	var status string
	require.Eventually(t, func() bool {
		out, err := exec.CommandContext(ctx, "kubectl", "get", "job", job, "-n", "default", //nolint:gosec // job is built above from a fixed prefix and a UUID
			"-o", "jsonpath={.status.succeeded}/{.status.failed}").Output()
		status = strings.TrimSpace(string(out))
		return err == nil && (strings.HasPrefix(status, "1/") || strings.HasSuffix(status, "/1"))
	}, 240*time.Second, 2*time.Second, "Job %s naming %s did not end", job, image.ByDigest)
	if !strings.HasPrefix(status, "1/") {
		pods, _ := exec.Command("kubectl", "describe", "pods", "-n", "default", "-l", "job-name="+job).CombinedOutput() //nolint:gosec // job is built above from a fixed prefix and a UUID
		require.FailNowf(t, "Job failed", "Job %s naming %s failed (succeeded/failed %s):\n%s", job, image.ByDigest, status, pods)
	}

	imageID, err := exec.CommandContext(ctx, "kubectl", "get", "pods", "-n", "default", "-l", "job-name="+job, //nolint:gosec // job is built above from a fixed prefix and a UUID
		"-o", "jsonpath={.items[0].status.containerStatuses[0].imageID}").Output()
	require.NoError(t, err, "read the image of Job %s's pod", job)
	// containerd reports the first repository digest it holds for the image,
	// which on a reused kind node can name another repository of the same
	// image, so only the digest is compared.
	require.True(t, strings.HasSuffix(strings.TrimSpace(string(imageID)), "@"+digest),
		"the pod runs the image the registry holds under %s, not %s", digest, imageID)
	t.Logf("Job %s ran %s", job, image.ByDigest)
}
