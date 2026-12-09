package k8sjobs_test

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// The pods' statuses and logs these tests read are a kubelet's to write, and
// the API server the integration tests run (apiserver_test.go) runs none, so
// they read them from client-go's fake clientset; the e2e suite reads them
// from the pods of real Jobs. Every other call of the adapter is tested
// against a real API server (adapter_integration_test.go).

func newJobs(t *testing.T, objects ...any) (*k8sjobs.Jobs, *fake.Clientset) {
	t.Helper()
	cs := fake.NewClientset()
	for _, o := range objects {
		switch v := o.(type) {
		case *batchv1.Job:
			_, err := cs.BatchV1().Jobs(v.Namespace).Create(context.Background(), v, metav1.CreateOptions{})
			require.NoError(t, err)
		case *corev1.Pod:
			_, err := cs.CoreV1().Pods(v.Namespace).Create(context.Background(), v, metav1.CreateOptions{})
			require.NoError(t, err)
		}
	}
	return k8sjobs.New(cs, goldenSettings()), cs
}

// A live read turns the Job and its pods into an Observation.
func TestObserveReadsTheJobAndItsPods(t *testing.T) {
	started := metav1.NewTime(time.Date(2026, 12, 6, 10, 2, 9, 0, time.UTC))
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "job-1", Namespace: "continuo-jobs"},
		Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: "DeadlineExceeded"}}}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "job-1-x", Namespace: "continuo-jobs", Labels: map[string]string{"job-name": "job-1"}},
		Spec: corev1.PodSpec{InitContainers: []corev1.Container{{Name: "setup"}}, Containers: []corev1.Container{{Name: "dbt-job"}}},
		Status: corev1.PodStatus{Phase: corev1.PodFailed, Reason: "Evicted", Message: "low memory",
			InitContainerStatuses: []corev1.ContainerStatus{{Name: "setup", State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, StartedAt: started, FinishedAt: started}}}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "dbt-job", State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "OOMKilled", StartedAt: started, FinishedAt: started}}}}}}
	jobs, _ := newJobs(t, job, pod)

	o, err := jobs.Observe(context.Background(), "job-1")
	require.NoError(t, err)
	assert.True(t, o.JobPresent)
	assert.True(t, o.JobFailed)
	assert.Equal(t, "DeadlineExceeded", o.JobFailureReason)
	require.Len(t, o.Pods, 1)
	p := o.Pods[0]
	assert.Equal(t, attempt.PhaseFailed, p.Phase)
	assert.Equal(t, "Evicted", p.Reason)
	require.Len(t, p.Inits, 1)
	assert.True(t, p.Inits[0].Terminated)
	assert.Equal(t, "dbt-job", p.Main.Name)
	assert.Equal(t, int32(137), p.Main.ExitCode)
	assert.Equal(t, "OOMKilled", p.Main.Reason)
	assert.Equal(t, started.Time, *p.Main.StartedAt)

	gone, err := jobs.Observe(context.Background(), "job-2")
	require.NoError(t, err)
	assert.False(t, gone.JobPresent)
	assert.Empty(t, gone.Pods)
}

// The log is the named container's, init or main.
func TestReadLogReadsTheNamedContainer(t *testing.T) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "job-1-x", Namespace: "continuo-jobs", Labels: map[string]string{"job-name": "job-1"}},
		Spec: corev1.PodSpec{InitContainers: []corev1.Container{{Name: "dependents-check"}}, Containers: []corev1.Container{{Name: "dbt-job"}}}}
	jobs, _ := newJobs(t, pod)
	for _, container := range []string{"dbt-job", "dependents-check"} {
		log, complete, err := jobs.ReadLog(context.Background(), "job-1", container)
		require.NoError(t, err)
		assert.True(t, complete)
		assert.Equal(t, "fake logs", log, "the fake clientset's log of every container")
	}

	none, _, err := jobs.ReadLog(context.Background(), "job-2", "dbt-job")
	require.NoError(t, err)
	assert.Empty(t, none, "a Job with no pod has no log")
}
