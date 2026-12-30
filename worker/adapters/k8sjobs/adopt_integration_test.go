//go:build integration

package k8sjobs_test

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/ports/jobstest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// earlierTTL is the time-to-live after it finishes that an
// execution-controller of an earlier version gave its Jobs by default.
const earlierTTL = int32(30 * 60)

// HoldEarlier creates, as admin, the Job an execution-controller of an
// earlier version created itself: labels and no worker label, its
// time-to-live of earlierTTL, an active deadline when deadline is not zero,
// a main container with the memory limit jobstest.MemoryLimitBytes,
// and one pod, labelled as its Job, whose main container runs
// (jobstest.AdoptCluster).
func (c *apiCluster) HoldEarlier(t testing.TB, name string, labels map[string]string, deadline time.Duration) {
	t.Helper()
	ctx := context.Background()
	ttl := earlierTTL
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Spec: batchv1.JobSpec{TTLSecondsAfterFinished: &ttl,
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: podSpec(c.f.settings.JobServiceAccount)}}}
	job.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyNever
	job.Spec.Template.Spec.Containers[0].Resources = limited("main", "1Gi").Resources
	if deadline > 0 {
		seconds := int64(deadline.Seconds())
		job.Spec.ActiveDeadlineSeconds = &seconds
	}
	created, err := c.f.admin.BatchV1().Jobs(c.f.settings.Namespace).Create(ctx, job, metav1.CreateOptions{})
	require.NoError(t, err)
	c.pods[name] = startPod(t, c.f, created)
}

// The adapter keeps the adoption contract of ports.Jobs that the attempt
// owner's fake keeps (attempts.TestFakeJobsKeepsTheAdoptContract), as the
// worker's ServiceAccount with the Role the chart gives it: the merge patch
// that labels and notes the Job needs no permission the Role lacks.
func TestTheAdapterKeepsTheAdoptContract(t *testing.T) {
	jobstest.RunAdoptContract(t, func(t *testing.T) jobstest.AdoptCluster {
		f := watching(t)
		return &apiCluster{Jobs: f.jobs, f: f, pods: map[string]*corev1.Pod{}}
	})
}

// A Job the worker adopts is kept by Kubernetes after it finishes as long as
// a Job the worker created, not for the shorter time an execution-controller
// of an earlier version gave it, so the exit record sealed on it outlives an
// outage of the connection as long.
func TestAnAdoptedJobIsKeptAsLongAsAJobTheWorkerCreated(t *testing.T) {
	ctx := context.Background()
	f := watching(t)
	c := &apiCluster{Jobs: f.jobs, f: f, pods: map[string]*corev1.Pod{}}
	labels := map[string]string{"app": "dbt-job", "task-id": "t-1", "attempt": "1"}
	c.HoldEarlier(t, "job-e", labels, 75*time.Minute)
	own := readGoldenRecipe(t, "dbt-run")
	_, _, err := f.jobs.Create(ctx, "a-2", 1, own, nil, jobstest.NoMaximum)
	require.NoError(t, err)

	_, adopted, err := f.jobs.Adopt(ctx, "a-1", 7, protocol.AdoptableJob{Name: "job-e", Labels: labels})

	require.NoError(t, err)
	require.True(t, adopted)
	jobs := f.admin.BatchV1().Jobs(f.settings.Namespace)
	created, err := jobs.Get(ctx, own.Job.Name, metav1.GetOptions{})
	require.NoError(t, err)
	got, err := jobs.Get(ctx, "job-e", metav1.GetOptions{})
	require.NoError(t, err)
	require.NotNil(t, got.Spec.TTLSecondsAfterFinished)
	assert.Equal(t, *created.Spec.TTLSecondsAfterFinished, *got.Spec.TTLSecondsAfterFinished)
	assert.Greater(t, *got.Spec.TTLSecondsAfterFinished, earlierTTL)
}
