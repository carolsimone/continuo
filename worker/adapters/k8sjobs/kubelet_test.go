//go:build integration

package k8sjobs_test

import (
	"context"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// No Job controller and no kubelet run beside the test API server
// (apiserver_test.go), so a test that needs a Job's pod, or a pod's
// containers to run and end, writes them as admin, as those two would.

// runningJobs creates n Jobs of the worker, each of the golden dbt-run recipe
// under a name of its own, with the pod of each running its main container,
// and returns the Jobs' names.
func runningJobs(t testing.TB, f workerFixture, n int) []string {
	t.Helper()
	ctx := context.Background()
	r := readGoldenRecipe(t, "dbt-run")
	names := make([]string, 0, n)
	for i := range n {
		r.Job.Name = fmt.Sprintf("job-%03d", i)
		job, err := f.admin.BatchV1().Jobs(f.settings.Namespace).Create(ctx,
			k8sjobs.JobOf(f.settings, r, fmt.Sprintf("a-%03d", i), uint64(i+1), time.Now()), metav1.CreateOptions{})
		require.NoError(t, err)
		startPod(t, f, job)
		names = append(names, job.Name)
	}
	return names
}

// addPod creates the pod of job, as the Job controller would.
func addPod(t testing.TB, f workerFixture, job *batchv1.Job) *corev1.Pod {
	t.Helper()
	labels := maps.Clone(job.Spec.Template.Labels)
	labels["job-name"] = job.Name
	pod, err := f.admin.CoreV1().Pods(f.settings.Namespace).Create(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: job.Name + "-x", Labels: labels},
		Spec:       job.Spec.Template.Spec,
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	return pod
}

// findNoMachine writes on pod why no machine can take it, as the scheduler
// would, and returns pod as Kubernetes then holds it.
func findNoMachine(t testing.TB, f workerFixture, pod *corev1.Pod, why string) *corev1.Pod {
	t.Helper()
	pod = pod.DeepCopy()
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
		Reason: corev1.PodReasonUnschedulable, Message: why, LastTransitionTime: metav1.Now()}}
	pod, err := f.admin.CoreV1().Pods(f.settings.Namespace).UpdateStatus(context.Background(), pod, metav1.UpdateOptions{})
	require.NoError(t, err)
	return pod
}

// giveMachine gives pod the machine of the name, as the scheduler would, and
// returns pod as Kubernetes then holds it.
func giveMachine(t testing.TB, f workerFixture, pod *corev1.Pod, machine string) *corev1.Pod {
	t.Helper()
	ctx := context.Background()
	pods := f.admin.CoreV1().Pods(f.settings.Namespace)
	require.NoError(t, pods.Bind(ctx, &corev1.Binding{ObjectMeta: metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace},
		Target: corev1.ObjectReference{Kind: "Node", Name: machine}}, metav1.CreateOptions{}))
	pod, err := pods.Get(ctx, pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	return pod
}

// startPod creates the pod of job, as the Job controller would, and writes
// its status as the kubelet would once its main container started: every
// init container ended with exit code 0 and the main container runs.
func startPod(t testing.TB, f workerFixture, job *batchv1.Job) *corev1.Pod {
	t.Helper()
	ctx := context.Background()
	pod := addPod(t, f, job)
	started := metav1.NewTime(time.Now().Truncate(time.Second))
	pod.Status = corev1.PodStatus{Phase: corev1.PodRunning, StartTime: &started}
	for _, c := range pod.Spec.InitContainers {
		pod.Status.InitContainerStatuses = append(pod.Status.InitContainerStatuses, corev1.ContainerStatus{Name: c.Name, Image: c.Image,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, Reason: "Completed",
				StartedAt: started, FinishedAt: started}}})
	}
	main := pod.Spec.Containers[0]
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: main.Name, Image: main.Image, Ready: true,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: started}}}}
	pod, err := f.admin.CoreV1().Pods(f.settings.Namespace).UpdateStatus(ctx, pod, metav1.UpdateOptions{})
	require.NoError(t, err)
	return pod
}

// endPod writes the status of pod as the kubelet would once its main
// container exited with exit: the pod succeeded on 0 and failed otherwise.
func endPod(t testing.TB, f workerFixture, pod *corev1.Pod, exit int32) *corev1.Pod {
	t.Helper()
	pod = pod.DeepCopy()
	running := pod.Status.ContainerStatuses[0]
	reason := "Completed"
	pod.Status.Phase = corev1.PodSucceeded
	if exit != 0 {
		reason, pod.Status.Phase = "Error", corev1.PodFailed
	}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: running.Name, Image: running.Image,
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: exit, Reason: reason,
			StartedAt: running.State.Running.StartedAt, FinishedAt: metav1.NewTime(time.Now().Truncate(time.Second))}}}}
	pod, err := f.admin.CoreV1().Pods(f.settings.Namespace).UpdateStatus(context.Background(), pod, metav1.UpdateOptions{})
	require.NoError(t, err)
	return pod
}

// completeJob writes the status of the Job of the name as the Job controller
// would once its one pod succeeded.
func completeJob(t testing.TB, f workerFixture, name string) {
	t.Helper()
	ctx := context.Background()
	job, err := f.admin.BatchV1().Jobs(f.settings.Namespace).Get(ctx, name, metav1.GetOptions{})
	require.NoError(t, err)
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	job.Status = batchv1.JobStatus{StartTime: &job.CreationTimestamp, CompletionTime: &now, Succeeded: 1,
		Conditions: []batchv1.JobCondition{
			{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue, LastProbeTime: now, LastTransitionTime: now},
			{Type: batchv1.JobComplete, Status: corev1.ConditionTrue, LastProbeTime: now, LastTransitionTime: now},
		}}
	_, err = f.admin.BatchV1().Jobs(f.settings.Namespace).UpdateStatus(ctx, job, metav1.UpdateOptions{})
	require.NoError(t, err)
}
