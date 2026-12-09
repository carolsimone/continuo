package watch

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

const ns = "jobs"

func job(name string) *batchv1.Job {
	return &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns,
		Labels: map[string]string{"app": "dbt-job", "task-id": "t1"}}}
}

func pod(name, jobName string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns,
			Labels: map[string]string{"app": "dbt-job", batchv1.JobNameLabel: jobName}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "dbt-job", Image: "svc:v1",
			Env: []corev1.EnvVar{{Name: "AWS_SECRET_ACCESS_KEY", Value: "secret"}}}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{
			Name: "dbt-job", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(time.Unix(100, 0))}}}}},
	}
}

// next waits for the queue's next name.
func next(t *testing.T, q *Queue) string {
	t.Helper()
	got := make(chan string, 1)
	go func() {
		name, _ := q.Get()
		got <- name
	}()
	select {
	case name := <-got:
		q.Done(name)
		return name
	case <-time.After(5 * time.Second):
		t.Fatal("no name queued within 5s")
		return ""
	}
}

func startWatch(t *testing.T, cs *fake.Clientset) (*Watch, *Queue) {
	t.Helper()
	q := NewQueue()
	t.Cleanup(q.ShutDown)
	w, err := New(cs, ns, q)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	w.Start(ctx)
	require.True(t, w.WaitForCacheSync(ctx))
	require.True(t, w.Synced())
	return w, q
}

// The watch queues every Job that exists when it starts, so the observer
// judges every Job, including one whose deployment it does not resync.
func TestWatch_AJobThatExistsWhenItStartsIsQueued(t *testing.T) {
	cs := fake.NewClientset(job("svc-s-t-1a2b3c4d"))
	_, q := startWatch(t, cs)
	assert.Equal(t, "svc-s-t-1a2b3c4d", next(t, q))
}

func TestWatch_AJobAndItsPodsEnqueueTheJobAndAreObserved(t *testing.T) {
	cs := fake.NewClientset()
	w, q := startWatch(t, cs)
	ctx := context.Background()

	_, err := cs.BatchV1().Jobs(ns).Create(ctx, job("svc-s-t-7f3e1a2b"), metav1.CreateOptions{})
	require.NoError(t, err)
	assert.Equal(t, "svc-s-t-7f3e1a2b", next(t, q))

	_, err = cs.CoreV1().Pods(ns).Create(ctx, pod("svc-s-t-7f3e1a2b-x1", "svc-s-t-7f3e1a2b"), metav1.CreateOptions{})
	require.NoError(t, err)
	assert.Equal(t, "svc-s-t-7f3e1a2b", next(t, q), "a pod enqueues its Job's name")

	obs := w.Observe("svc-s-t-7f3e1a2b")
	assert.True(t, obs.JobPresent)
	require.Len(t, obs.Pods, 1)
	assert.Equal(t, model.PodRunning, obs.Pods[0].Phase)
	assert.True(t, obs.MainStarted())

	require.NoError(t, cs.CoreV1().Pods(ns).Delete(ctx, "svc-s-t-7f3e1a2b-x1", metav1.DeleteOptions{}))
	assert.Equal(t, "svc-s-t-7f3e1a2b", next(t, q), "a pod's deletion enqueues its Job's name")
	assert.Empty(t, w.Observe("svc-s-t-7f3e1a2b").Pods)
}

func TestWatch_AJobNotInTheCacheIsObservedAbsent(t *testing.T) {
	w, _ := startWatch(t, fake.NewClientset())
	obs := w.Observe("no-such-job")
	assert.False(t, obs.JobPresent)
	assert.Empty(t, obs.Pods)
	assert.True(t, obs.Ended(), "nothing of it is left in the cache")
}

func TestWatch_OnlyLabelledObjectsAreWatched(t *testing.T) {
	unlabelled := job("schema-op")
	unlabelled.Labels = map[string]string{"app": "continuo-schema-op"}
	w, _ := startWatch(t, fake.NewClientset(unlabelled))
	assert.False(t, w.Observe("schema-op").JobPresent, "a schema-operation Job is not a deployment's attempt")
}

// ObserveLive reads the Job and its pods from the API, past the cache: it needs
// no started informer, and finds pods that carry only the legacy job-name
// label.
func TestWatch_ObserveLiveReadsTheAPIPastTheCache(t *testing.T) {
	legacy := pod("svc-s-old-7f3e1a2b-x1", "")
	legacy.Labels = map[string]string{"app": "dbt-job", "job-name": "svc-s-old-7f3e1a2b"}
	cs := fake.NewClientset(job("svc-s-t-7f3e1a2b"), pod("svc-s-t-7f3e1a2b-x1", "svc-s-t-7f3e1a2b"),
		pod("svc-s-t-7f3e1a2b-x2", "svc-s-t-7f3e1a2b"), pod("svc-s-u-7f3e1a2b-x1", "svc-s-u-7f3e1a2b"),
		job("svc-s-old-7f3e1a2b"), legacy)
	w, err := New(cs, ns, NewQueue())
	require.NoError(t, err)
	ctx := context.Background()

	obs, err := w.ObserveLive(ctx, "svc-s-t-7f3e1a2b")
	require.NoError(t, err)
	assert.True(t, obs.JobPresent)
	assert.Len(t, obs.Pods, 2, "the Job's own pods, not another Job's")

	old, err := w.ObserveLive(ctx, "svc-s-old-7f3e1a2b")
	require.NoError(t, err)
	assert.Len(t, old.Pods, 1)

	gone, err := w.ObserveLive(ctx, "svc-s-gone-7f3e1a2b")
	require.NoError(t, err)
	assert.False(t, gone.JobPresent)
	assert.Empty(t, gone.Pods)
}

// ObserveLive never shows a Job of the worker nor its pods, as the watch
// never does: the worker follows and stops them, so a dispatch handled
// without a record of the attempt never adopts one onto execution-controller's
// own path.
func TestWatch_ObserveLiveLeavesOutAJobOfTheWorker(t *testing.T) {
	workerJob, workerPod := job("svc-s-w-7f3e1a2b"), pod("svc-s-w-7f3e1a2b-x1", "svc-s-w-7f3e1a2b")
	workerJob.Labels[recipe.WorkerLabel] = "worker"
	workerPod.Labels[recipe.WorkerLabel] = "worker"
	w, err := New(fake.NewClientset(workerJob, workerPod), ns, NewQueue())
	require.NoError(t, err)

	obs, err := w.ObserveLive(context.Background(), "svc-s-w-7f3e1a2b")
	require.NoError(t, err)
	assert.False(t, obs.JobPresent)
	assert.Empty(t, obs.Pods)
}

// JobNames lists every Job the cache holds, the ones that exist when it
// starts and the ones created since; the observer's resync queues them all.
func TestWatch_JobNamesListsEveryCachedJob(t *testing.T) {
	cs := fake.NewClientset(job("svc-s-t-1a2b3c4d"))
	w, _ := startWatch(t, cs)
	_, err := cs.BatchV1().Jobs(ns).Create(context.Background(), job("svc-s-t-7f3e1a2b"), metav1.CreateOptions{})
	require.NoError(t, err)

	require.Eventually(t, func() bool { return len(w.JobNames()) == 2 }, 5*time.Second, 10*time.Millisecond)
	assert.ElementsMatch(t, []string{"svc-s-t-1a2b3c4d", "svc-s-t-7f3e1a2b"}, w.JobNames())
}

// JobNames leaves out a Job that has finished (Complete or Failed) or is being
// deleted: no pod of it runs again, so the resync has nothing of it to stop.
// A Job whose failure is only targeted still has pods terminating and stays.
func TestWatch_JobNamesLeavesOutFinishedAndDeletingJobs(t *testing.T) {
	withCondition := func(name string, c batchv1.JobConditionType, s corev1.ConditionStatus) *batchv1.Job {
		j := job(name)
		j.Status.Conditions = []batchv1.JobCondition{{Type: c, Status: s}}
		return j
	}
	deleting := job("svc-s-deleting-1a2b3c4d")
	now := metav1.NewTime(time.Unix(100, 0))
	deleting.DeletionTimestamp = &now
	deleting.Finalizers = []string{"batch.kubernetes.io/job-tracking"}
	cs := fake.NewClientset(
		job("svc-s-live-1a2b3c4d"),
		withCondition("svc-s-complete-1a2b3c4d", batchv1.JobComplete, corev1.ConditionTrue),
		withCondition("svc-s-failed-1a2b3c4d", batchv1.JobFailed, corev1.ConditionTrue),
		withCondition("svc-s-not-failed-1a2b3c4d", batchv1.JobFailed, corev1.ConditionFalse),
		withCondition("svc-s-failing-1a2b3c4d", batchv1.JobFailureTarget, corev1.ConditionTrue),
		deleting,
	)
	w, _ := startWatch(t, cs)

	assert.ElementsMatch(t, []string{"svc-s-live-1a2b3c4d", "svc-s-not-failed-1a2b3c4d", "svc-s-failing-1a2b3c4d"}, w.JobNames())
}

// inRun labels o with the run runID.
func inRun[T metav1.Object](o T, runID string) T {
	labels := o.GetLabels()
	labels["run-id"] = runID
	o.SetLabels(labels)
	return o
}

// ObserveRun reads a run's Jobs and pods with one LIST of each, by the run's
// label: each Job with its pods, a pod whose Job is gone under the Job name
// its labels carry (the legacy job-name label included), and nothing of
// another run, nor a Job of the worker or its pod: the worker stops those.
func TestWatch_ObserveRunReadsTheRunsJobsAndPodsInOnePass(t *testing.T) {
	ofWorker := func(o metav1.Object) {
		labels := o.GetLabels()
		labels[recipe.WorkerLabel] = "worker"
		o.SetLabels(labels)
	}
	workerJob, workerPod := inRun(job("j-worker"), "run-1"), inRun(pod("p-worker", "j-worker"), "run-1")
	ofWorker(workerJob)
	ofWorker(workerPod)
	legacy := pod("p-legacy", "")
	legacy.Labels["job-name"] = "j-legacy"
	delete(legacy.Labels, batchv1.JobNameLabel)
	cs := fake.NewClientset(
		inRun(job("j-live"), "run-1"), inRun(pod("p-live", "j-live"), "run-1"),
		inRun(pod("p-jobless", "j-gone"), "run-1"),
		inRun(legacy, "run-1"),
		inRun(job("j-other"), "run-2"), inRun(pod("p-other", "j-other"), "run-2"),
		workerJob, workerPod,
	)
	w, err := New(cs, ns, NewQueue())
	require.NoError(t, err)
	cs.ClearActions()

	got, err := w.ObserveRun(context.Background(), "run-1")
	require.NoError(t, err)

	actions := cs.Actions()
	require.Len(t, actions, 2, "one LIST of the Jobs and one of the pods")
	for _, a := range actions {
		assert.Equal(t, "list", a.GetVerb())
	}
	live := got.Of("j-live")
	assert.True(t, live.JobPresent)
	assert.Equal(t, "run-1", live.JobRunID)
	require.Len(t, live.Pods, 1)
	jobless := got.Of("j-gone")
	assert.False(t, jobless.JobPresent)
	require.Len(t, jobless.Pods, 1)
	assert.True(t, jobless.HasUnfinishedPod())
	assert.Len(t, got.Of("j-legacy").Pods, 1, "a pod carrying only the legacy label is held under its Job")
	assert.Equal(t, model.JobObservation{}, got.Of("j-other"), "another run's Job is not read")
	assert.Equal(t, model.JobObservation{}, got.Of("j-worker"), "a Job of the worker is not read")
}
