package k8sjobs_test

import (
	"context"
	"maps"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/service/ports/jobstest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// These tests read client-go's fake clientset, so they choose what the watch
// delivers and when. The contract the adapter keeps with a real API server
// (jobstest.RunReadContract) gives a pod its machine as the scheduler does.

// jobPod is the pod of job, waiting for a machine.
func jobPod(job *batchv1.Job, name string) *corev1.Pod {
	labels := maps.Clone(job.Spec.Template.Labels)
	labels["job-name"] = job.Name
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: job.Namespace, Labels: labels, UID: types.UID("uid-of-" + name)},
		Spec: job.Spec.Template.Spec, Status: corev1.PodStatus{Phase: corev1.PodPending}}
}

// onMachine is pod once Kubernetes gave it machine, at the time at.
func onMachine(pod *corev1.Pod, machine string, at time.Time) *corev1.Pod {
	pod = pod.DeepCopy()
	pod.Spec.NodeName = machine
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(at)}}
	return pod
}

// goldenJob is the Job of the golden dbt-run recipe for attempt a-1.
func goldenJob(t *testing.T) *batchv1.Job {
	t.Helper()
	return k8sjobs.JobOf(goldenSettings(t), readGoldenRecipe(t, "dbt-run"), "a-1", 7, goldenNow)
}

func watchUntilTheTestEnds(t *testing.T, jobs *k8sjobs.Jobs) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	require.NoError(t, jobs.Watch(ctx))
}

func updatePod(t *testing.T, cs *fake.Clientset, pod *corev1.Pod) {
	t.Helper()
	_, err := cs.CoreV1().Pods(pod.Namespace).Update(context.Background(), pod, metav1.UpdateOptions{})
	require.NoError(t, err)
}

// anHourAgo is a time Kubernetes gives in these tests, in whole seconds, far
// from the worker's own clock, so a test sees which of the two a moment is.
func anHourAgo() time.Time { return time.Now().Add(-time.Hour).Truncate(time.Second) }

// hasMachine reports whether o tells since when its one pod has a machine: the
// machine's name can show an instant before.
func hasMachine(o attempt.Observation) bool {
	return len(o.Pods) == 1 && !o.Pods[0].HasMachineAt.IsZero()
}

// A pod that gets its machine while the worker watches it has it since the
// moment the watch showed it, on the worker's own clock, whatever later
// changes of the pod arrive. The time Kubernetes gives comes beside it.
func TestAPodHasItsMachineSinceTheWatchShowedIt(t *testing.T) {
	job := goldenJob(t)
	pod := jobPod(job, "job-1-x")
	jobs, cs := newJobs(t, job, pod)
	watchUntilTheTestEnds(t, jobs)
	waiting, err := jobs.Observe(context.Background(), job.Name)
	require.NoError(t, err)
	require.Len(t, waiting.Pods, 1)
	assert.Equal(t, "job-1-x", waiting.Pods[0].Name)
	assert.Empty(t, waiting.Pods[0].MachineName, "the pod waits for a machine")
	assert.Zero(t, waiting.Pods[0].HasMachineAt)

	before, scheduled := time.Now(), anHourAgo()
	placed := onMachine(pod, "machine-1", scheduled)
	updatePod(t, cs, placed)
	seen := jobstest.ObservedOnceChanged(t, jobs, job.Name, hasMachine)

	assert.Equal(t, "machine-1", seen.Pods[0].MachineName)
	assert.WithinRange(t, seen.Pods[0].HasMachineAt, before, time.Now())
	assert.True(t, scheduled.Equal(seen.Pods[0].ScheduledAt), "got %s, want %s", seen.Pods[0].ScheduledAt, scheduled)

	running := placed.DeepCopy()
	running.Status.Phase = corev1.PodRunning
	updatePod(t, cs, running)
	later := jobstest.ObservedOnceChanged(t, jobs, job.Name, func(o attempt.Observation) bool {
		return hasMachine(o) && o.Pods[0].Phase == string(corev1.PodRunning)
	})
	assert.Equal(t, seen.Pods[0].HasMachineAt, later.Pods[0].HasMachineAt)
	live, err := jobs.ObserveLive(context.Background(), job.Name)
	require.NoError(t, err)
	assert.Equal(t, seen.Pods[0].HasMachineAt, live.Pods[0].HasMachineAt, "a live read tells the same moment")
}

// A pod that had its machine before the worker watched it has it since the
// time Kubernetes says: a worker that restarted missed the moment itself. The
// first read after Watch returned tells it already.
func TestAPodPlacedBeforeTheWatchHasItsMachineSinceKubernetesSays(t *testing.T) {
	job, at := goldenJob(t), anHourAgo()
	jobs, _ := newJobs(t, job, onMachine(jobPod(job, "job-1-x"), "machine-1", at))
	watchUntilTheTestEnds(t, jobs)

	seen, err := jobs.Observe(context.Background(), job.Name)

	require.NoError(t, err)
	require.Len(t, seen.Pods, 1)
	assert.Equal(t, "machine-1", seen.Pods[0].MachineName)
	assert.True(t, at.Equal(seen.Pods[0].HasMachineAt), "got %s, want %s", seen.Pods[0].HasMachineAt, at)
}

// A pod that was given its machine without the scheduler carries no scheduled
// condition at first: since when it has its machine shows once Kubernetes says
// it.
func TestAPodWhoseMachineHasNoTimeYetShowsNoTime(t *testing.T) {
	job, at := goldenJob(t), anHourAgo()
	placed := onMachine(jobPod(job, "job-1-x"), "machine-1", at)
	untimed := placed.DeepCopy()
	untimed.Status.Conditions = nil
	jobs, cs := newJobs(t, job, untimed)
	watchUntilTheTestEnds(t, jobs)
	seen, err := jobs.Observe(context.Background(), job.Name)
	require.NoError(t, err)
	require.Len(t, seen.Pods, 1)
	assert.Equal(t, "machine-1", seen.Pods[0].MachineName)
	assert.Zero(t, seen.Pods[0].HasMachineAt)
	assert.Zero(t, seen.Pods[0].ScheduledAt)

	updatePod(t, cs, placed)
	seen = jobstest.ObservedOnceChanged(t, jobs, job.Name, hasMachine)

	assert.True(t, at.Equal(seen.Pods[0].HasMachineAt), "got %s, want %s", seen.Pods[0].HasMachineAt, at)
}

// A pod the scheduler keeps waiting without a sentence of its own, as one with
// a scheduling gate, shows the word Kubernetes gives.
func TestAPodThatWaitsWithNoSentenceShowsKubernetesWord(t *testing.T) {
	job := goldenJob(t)
	pod := jobPod(job, "job-1-x")
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonSchedulingGated}}
	jobs, _ := newJobs(t, job, pod)

	seen, err := jobs.ObserveLive(context.Background(), job.Name)

	require.NoError(t, err)
	require.Len(t, seen.Pods, 1)
	assert.Equal(t, "SchedulingGated", seen.Pods[0].NoMachineReason)
}

// A live read that runs ahead of the watch shows the machine with the time
// Kubernetes gives alone: the watch has not said since when the pod has it.
func TestALiveReadAheadOfTheWatchShowsTheMachineWithKubernetesTimeAlone(t *testing.T) {
	job, scheduled := goldenJob(t), anHourAgo()
	pod := jobPod(job, "job-1-x")
	jobs, cs := newJobs(t, job, pod)
	deliver := watch.NewFake()
	cs.PrependWatchReactor("pods", func(k8stesting.Action) (bool, watch.Interface, error) { return true, deliver, nil })
	watchUntilTheTestEnds(t, jobs)
	placed := onMachine(pod, "machine-1", scheduled)
	updatePod(t, cs, placed)

	ahead, err := jobs.ObserveLive(context.Background(), job.Name)
	require.NoError(t, err)
	require.Len(t, ahead.Pods, 1)
	assert.Equal(t, "machine-1", ahead.Pods[0].MachineName)
	assert.Zero(t, ahead.Pods[0].HasMachineAt)
	assert.True(t, scheduled.Equal(ahead.Pods[0].ScheduledAt), "got %s, want %s", ahead.Pods[0].ScheduledAt, scheduled)

	before := time.Now()
	deliver.Modify(placed)
	seen := jobstest.ObservedOnceChanged(t, jobs, job.Name, hasMachine)
	assert.WithinRange(t, seen.Pods[0].HasMachineAt, before, time.Now())
}

// The watch never delivers the pod of a Job the worker adopted, which carries
// no worker label: Kubernetes tells since when it has its machine.
func TestTheMachineOfAnAdoptedJobsPodIsSinceKubernetesSays(t *testing.T) {
	job, at := goldenJob(t), anHourAgo()
	job.Annotations["continuo-worker/adopted"] = "true"
	pod := onMachine(jobPod(job, "job-1-x"), "machine-1", at)
	delete(pod.Labels, recipe.WorkerLabel)
	jobs, _ := newJobs(t, job, pod)
	watchUntilTheTestEnds(t, jobs)

	seen, err := jobs.Observe(context.Background(), job.Name)

	require.NoError(t, err)
	require.Len(t, seen.Pods, 1)
	assert.Equal(t, "machine-1", seen.Pods[0].MachineName)
	assert.True(t, at.Equal(seen.Pods[0].HasMachineAt), "got %s, want %s", seen.Pods[0].HasMachineAt, at)
}
