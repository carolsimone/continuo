package k8sjobs_test

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
)

// podTokenMounts returns, for each container of the Job's pod that mounts a
// projected volume, its mount of it.
func podTokenMounts(job *batchv1.Job) map[string]corev1.VolumeMount {
	projected := map[string]bool{}
	for _, v := range projectedVolumes(job) {
		projected[v.Name] = true
	}
	out := map[string]corev1.VolumeMount{}
	spec := job.Spec.Template.Spec
	for _, c := range append(append([]corev1.Container{}, spec.InitContainers...), spec.Containers...) {
		for _, m := range c.VolumeMounts {
			if projected[m.Name] {
				out[c.Name] = m
			}
		}
	}
	return out
}

// projectedVolumes are the projected volumes of the Job's pod.
func projectedVolumes(job *batchv1.Job) []corev1.Volume {
	var out []corev1.Volume
	for _, v := range job.Spec.Template.Spec.Volumes {
		if v.Projected != nil {
			out = append(out, v)
		}
	}
	return out
}

// The main container of a task's Job, and no other container, has the pod
// token: a token Kubernetes writes for the worker alone, which lasts an hour,
// in a folder of its own, read-only and readable by the user of any image. The
// pod says only which token it asks for and holds none. No other kind of Job
// has it, and no check Job.
func TestOnlyTheMainContainerOfATasksJobHasThePodToken(t *testing.T) {
	settings := goldenSettings(t)
	hour, readable := int64(3600), int32(0o444)
	kinds := map[string]int{}
	for _, name := range goldenCases(t) {
		r := readGoldenRecipe(t, name)
		kinds[r.Job.Kind]++
		job := k8sjobs.JobOf(settings, r, "attempt-1", 1, goldenNow)
		if r.Job.Kind != recipe.KindTask {
			assert.Empty(t, projectedVolumes(job), "%s, a Job of kind %s", name, r.Job.Kind)
			continue
		}
		assert.Equal(t, []corev1.Volume{{Name: "continuo-pod-token", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
			DefaultMode: &readable,
			Sources: []corev1.VolumeProjection{{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
				Audience: "continuo-worker", ExpirationSeconds: &hour, Path: "token"}}},
		}}}}, projectedVolumes(job), name)
		assert.Equal(t, map[string]corev1.VolumeMount{
			r.Main().Name: {Name: "continuo-pod-token", MountPath: "/continuo/pod-token", ReadOnly: true},
		}, podTokenMounts(job), name)
	}
	assert.NotZero(t, kinds[recipe.KindTask], "no golden recipe is a task's")
	assert.Greater(t, len(kinds), 1, "every golden recipe is a task's")

	plan := checks.PlanWarehouse(checks.Warehouse{Engine: "postgres", WorkerID: "worker", Images: goldenImages}, checks.Logins(goldenSecretRoles))
	require.NotZero(t, plan.Logins())
	for name, r := range map[string]recipe.Recipe{
		"images": checks.ImagesJob(goldenImages), "create": plan.CreateJob(), "login": plan.LoginJob(0, true), "drop": plan.DropJob(),
		"network": checks.NetworkJob(checks.Network{Image: goldenImage, FileAddress: "worker.analytics.svc:8099",
			TelemetryAddress: "worker.analytics.svc:8101", StatusAddress: "10.244.0.5:8097"}),
	} {
		assert.Empty(t, projectedVolumes(k8sjobs.CheckJobOf(settings, r, "worker-check-"+name, goldenNow)), "the check Job %s", name)
	}
}
