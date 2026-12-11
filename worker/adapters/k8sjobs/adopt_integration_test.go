//go:build integration

package k8sjobs_test

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/service/ports/jobstest"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// HoldEarlier creates, as admin, the Job an execution-controller of an
// earlier version created itself: labels and no worker label, an active
// deadline when deadline is not zero, and one pod, labelled as its Job, whose
// main container runs (jobstest.AdoptCluster).
func (c *apiCluster) HoldEarlier(t testing.TB, name string, labels map[string]string, deadline time.Duration) {
	t.Helper()
	ctx := context.Background()
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: podSpec(c.f.settings.JobServiceAccount)}}}
	job.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyNever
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
