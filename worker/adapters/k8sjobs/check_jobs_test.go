package k8sjobs_test

import (
	"slices"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

// A check Job runs the way every Job of the worker runs: under the Job
// ServiceAccount with no token for the Kubernetes API, never retried by
// Kubernetes, kept 10 minutes by Kubernetes once finished, with the worker's
// check label and app=dbt-job and no worker label, so the attempt owner never
// sees it; each container leaves the end of its log as its termination message,
// asks for no room and has a memory limit, one with a secret role mounts it where
// mask reads it, and its pod meets the Restricted Pod Security Standard.
func TestACheckJobIsTheWorkersOwnAndRunsUnderMask(t *testing.T) {
	settings := goldenSettings(t)
	plan := checks.PlanWarehouse(checks.Warehouse{Engine: "postgres", WorkerID: "worker", Images: checks.Images{Worker: "w@sha256:1",
		ContinuoDbt: "d@sha256:2", Validation: "v@sha256:3"}}, checks.Logins(goldenSecretRoles))
	require.True(t, plan.Shared, "the golden roles map several logins")
	job := k8sjobs.CheckJobOf(settings, plan.CreateJob(), "worker-check-0123456789", time.Now())
	assert.Equal(t, "worker", job.Labels[checks.JobLabel])
	assert.Equal(t, "dbt-job", job.Spec.Template.Labels["app"])
	assert.NotContains(t, job.Labels, recipe.WorkerLabel)
	assert.Equal(t, int32(0), *job.Spec.BackoffLimit)
	assert.Equal(t, int64(180), *job.Spec.ActiveDeadlineSeconds)
	assert.Equal(t, int64(180), *job.Spec.Template.Spec.ActiveDeadlineSeconds, "every pod of the worker has a deadline of its own")
	assert.Equal(t, int32(600), *job.Spec.TTLSecondsAfterFinished)
	pod := job.Spec.Template.Spec
	assert.False(t, *pod.AutomountServiceAccountToken)
	for _, c := range append(slices.Clone(pod.InitContainers), pod.Containers...) {
		assert.Equal(t, corev1.TerminationMessageFallbackToLogsOnError, c.TerminationMessagePolicy, c.Name)
		require.Len(t, c.Resources.Requests, 2, "%s: Kubernetes copies a limit into a request that is not written", c.Name)
		assert.True(t, c.Resources.Requests.Cpu().IsZero() && c.Resources.Requests.Memory().IsZero(), "%s asks for no room", c.Name)
		assert.False(t, c.Resources.Limits.Memory().IsZero(), "%s has a memory limit", c.Name)
	}
	create := pod.Containers[0]
	assert.Equal(t, "create", create.Name)
	assert.Contains(t, create.VolumeMounts, corev1.VolumeMount{Name: "continuo-secret-0", MountPath: "/continuo/secrets/warehouse", ReadOnly: true},
		"mask reads the login's Secret")
	why, allowed := restrictedCheck(t, &job.Spec.Template)
	assert.True(t, allowed, "the pod breaks the Restricted standard: %s", why)
	images := k8sjobs.CheckJobOf(settings, checks.ImagesJob(checks.Images{Worker: "w@sha256:1", ContinuoDbt: "d@sha256:2", Validation: "v@sha256:3"}),
		"worker-check-9876543210", time.Now())
	why, allowed = restrictedCheck(t, &images.Spec.Template)
	assert.True(t, allowed, "the images check's pod breaks the Restricted standard: %s", why)
	assert.Len(t, images.Spec.Template.Spec.Containers, 3, "the three images start together")
}

// The network policy check's Job carries the labels of every check Job, the
// worker's check label and app=dbt-job, and the Job network label, so the Job
// network policy limits its pod as it limits the pod of every Job of the
// worker, and no worker label, so the attempt owner never sees it; its pod
// meets the Restricted Pod Security Standard.
func TestTheNetworkPolicyCheckJobIsLabelledAsEveryCheckJob(t *testing.T) {
	job := k8sjobs.CheckJobOf(goldenSettings(t), checks.NetworkJob(checks.Network{Image: "w@sha256:1",
		FileAddress: "worker.analytics.svc:8099", TelemetryAddress: "worker.analytics.svc:8101", StatusAddress: "10.244.0.5:8097"}), "worker-check-0123456789", time.Now())

	for _, labels := range []map[string]string{job.Labels, job.Spec.Template.Labels} {
		assert.Equal(t, "worker", labels[checks.JobLabel])
		assert.Equal(t, "worker", labels[recipe.JobNetworkLabel], "the Job network policy limits the check's pod as it limits every Job's")
		assert.Equal(t, "dbt-job", labels["app"])
		assert.Equal(t, "network-policy", labels["continuo.dev/check"])
		assert.NotContains(t, labels, recipe.WorkerLabel)
	}
	require.Len(t, job.Spec.Template.Spec.Containers, 1)
	assert.Equal(t, []string{"worker", "check-network", "worker.analytics.svc:8099", "worker.analytics.svc:8101", "10.244.0.5:8097"},
		job.Spec.Template.Spec.Containers[0].Command)
	why, allowed := restrictedCheck(t, &job.Spec.Template)
	assert.True(t, allowed, "the network policy check's pod breaks the Restricted standard: %s", why)
}
