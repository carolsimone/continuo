//go:build integration

package k8sjobs_test

import (
	"context"
	"maps"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/jobstest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// watching returns the fixture of a test with the adapter's watch running
// until the test ends, its first list done.
func watching(t *testing.T) workerFixture {
	t.Helper()
	f := newWorkerFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	require.NoError(t, f.jobs.Watch(ctx))
	return f
}

// One check of 50 held Jobs, the work the attempt owner does every 5
// seconds, reads the watch's copy of each Job and its pod and sends the API
// server no request.
func TestACheckOf50HeldJobsSendsNoRequest(t *testing.T) {
	f := newWorkerFixture(t)
	names := runningJobs(t, f, heldJobs)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, f.jobs.Watch(ctx))
	f.requests.reset()

	for _, name := range names {
		obs, err := f.jobs.Observe(ctx, name)
		require.NoError(t, err)
		assert.True(t, obs.JobPresent, name)
		_, running := obs.MainRunningSince()
		assert.True(t, running, "the main container of %s runs", name)
	}
	assert.Empty(t, f.requests.counted(), "requests of one check of %d held Jobs", heldJobs)
}

// Once the change of a pod whose main container ended reaches Changes,
// Observe shows the container's end from the watch's copy, with no request.
func TestObserveShowsAContainersEndFromTheWatchsCopy(t *testing.T) {
	f := watching(t)
	ctx := context.Background()
	r := readGoldenRecipe(t, "dbt-run")
	_, _, err := f.jobs.Create(ctx, "a-1", 1041, r, nil, jobstest.NoMaximum)
	require.NoError(t, err)
	job, err := f.admin.BatchV1().Jobs(f.settings.Namespace).Get(ctx, r.Job.Name, metav1.GetOptions{})
	require.NoError(t, err)
	pod := startPod(t, f, job)
	jobstest.ObservedOnceChanged(t, f.jobs, r.Job.Name, func(o attempt.Observation) bool { _, ok := o.MainRunningSince(); return ok })
	f.requests.reset()

	endPod(t, f, pod, 3)
	obs := jobstest.ObservedOnceChanged(t, f.jobs, r.Job.Name, func(o attempt.Observation) bool { return o.Decided() })
	require.Len(t, obs.Pods, 1)
	assert.Equal(t, attempt.PhaseFailed, obs.Pods[0].Phase)
	assert.True(t, obs.Pods[0].Main.Terminated)
	assert.Equal(t, int32(3), obs.Pods[0].Main.ExitCode)
	assert.Empty(t, f.requests.counted(), "the watch's copy answered")
}

// A container's start and end are the times Kubernetes gives, as they come back
// from the API server. It gives neither for a container it cannot find any more,
// whose end is ContainerStatusUnknown, and the kubelet writes the start of a
// container that could not start as 1970.
func TestObserveTellsOnlyTheTimesKubernetesGivesOfAContainer(t *testing.T) {
	f := newWorkerFixture(t)
	started, finished := time.Date(2026, 12, 6, 10, 2, 9, 0, time.UTC), time.Date(2026, 12, 6, 10, 3, 20, 0, time.UTC)
	for name, c := range map[string]struct {
		shown             corev1.ContainerStateTerminated
		started, finished *time.Time
	}{
		"both": {corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", StartedAt: metav1.NewTime(started), FinishedAt: metav1.NewTime(finished)},
			&started, &finished},
		"start-and-no-end": {corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", StartedAt: metav1.NewTime(started)},
			&started, nil},
		"neither": {corev1.ContainerStateTerminated{ExitCode: 137, Reason: "ContainerStatusUnknown"}, nil, nil},
		"start-of-1970": {corev1.ContainerStateTerminated{ExitCode: 128, Reason: "StartError", StartedAt: metav1.NewTime(time.Unix(0, 0)),
			FinishedAt: metav1.NewTime(finished)}, nil, &finished},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			pods := f.admin.CoreV1().Pods(f.settings.Namespace)
			pod, err := pods.Create(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name + "-1", Labels: map[string]string{"job-name": name}},
				Spec: podSpec(f.settings.JobServiceAccount)}, metav1.CreateOptions{})
			require.NoError(t, err)
			pod.Status = corev1.PodStatus{Phase: corev1.PodFailed, ContainerStatuses: []corev1.ContainerStatus{
				{Name: "main", State: corev1.ContainerState{Terminated: &c.shown}}}}
			_, err = pods.UpdateStatus(ctx, pod, metav1.UpdateOptions{})
			require.NoError(t, err)

			obs, err := f.jobs.Observe(ctx, name)

			require.NoError(t, err)
			require.Len(t, obs.Pods, 1)
			main := obs.Pods[0].Main
			assert.True(t, main.Terminated)
			assert.Equal(t, c.shown.ExitCode, main.ExitCode)
			assert.Equal(t, c.shown.Reason, main.Reason)
			assert.Equal(t, inUTC(c.started), inUTC(main.StartedAt))
			assert.Equal(t, inUTC(c.finished), inUTC(main.FinishedAt))
		})
	}
}

// inUTC is t in UTC, as the API server's times come back in the machine's zone;
// nil when t is.
func inUTC(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	return new(t.UTC())
}

// unwatchedJob creates, as admin, a Job of the name with one pod, both
// labelled with another worker's id, so the adapter's watch never delivers
// them.
func unwatchedJob(t testing.TB, f workerFixture, name string) {
	t.Helper()
	labels := map[string]string{recipe.WorkerLabel: "another-worker"}
	createJob(t, f.admin, f.settings.Namespace, name, labels)
	_, err := f.admin.CoreV1().Pods(f.settings.Namespace).Create(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name + "-1", Labels: map[string]string{recipe.WorkerLabel: "another-worker", "job-name": name}},
		Spec:       podSpec(f.settings.JobServiceAccount)}, metav1.CreateOptions{})
	require.NoError(t, err)
}

// A Job the watch's copy does not hold, here because it does not carry the
// worker's label, is read live: Observe returns the Job and its pod, with a
// Get of the Job and a List of its pods.
func TestObserveReadsLiveAJobTheWatchsCopyDoesNotHold(t *testing.T) {
	f := watching(t)
	ctx := context.Background()
	unwatchedJob(t, f, "job-x")
	f.requests.reset()

	obs, err := f.jobs.Observe(ctx, "job-x")
	require.NoError(t, err)
	assert.True(t, obs.JobPresent)
	require.Len(t, obs.Pods, 1)
	assert.Equal(t, "job-x-1", obs.Pods[0].Name)
	assert.Equal(t, map[string]int{"get jobs": 1, "list pods": 1}, f.requests.counted())
}

// apiCluster is the adapter against the test API server, as jobstest's
// contract changes a Job: the test writes the pod and the statuses the Job
// controller and the kubelet would.
type apiCluster struct {
	*k8sjobs.Jobs
	f    workerFixture
	pods map[string]*corev1.Pod
}

// job is the Job of the name as Kubernetes holds it.
func (c *apiCluster) job(t testing.TB, name string) *batchv1.Job {
	t.Helper()
	job, err := c.f.admin.BatchV1().Jobs(c.f.settings.Namespace).Get(context.Background(), name, metav1.GetOptions{})
	require.NoError(t, err)
	return job
}

func (c *apiCluster) AddPod(t testing.TB, name string) {
	t.Helper()
	c.pods[name] = addPod(t, c.f, c.job(t, name))
}

func (c *apiCluster) FindNoMachine(t testing.TB, name, why string) {
	t.Helper()
	c.pods[name] = findNoMachine(t, c.f, c.pods[name], why)
}

func (c *apiCluster) GiveMachine(t testing.TB, name, machine string) {
	t.Helper()
	c.pods[name] = giveMachine(t, c.f, c.pods[name], machine)
}

func (c *apiCluster) StartMain(t testing.TB, name string) {
	t.Helper()
	c.pods[name] = startPod(t, c.f, c.job(t, name))
}

func (c *apiCluster) EndMain(t testing.TB, name string) {
	t.Helper()
	endPod(t, c.f, c.pods[name], 0)
	completeJob(t, c.f, name)
}

func (c *apiCluster) HoldUnwatched(t testing.TB, name string) {
	t.Helper()
	unwatchedJob(t, c.f, name)
}

// The adapter keeps the read contract of ports.Jobs that the attempt owner's
// fake keeps (attempts.TestFakeJobsKeepsTheReadContract).
func TestTheAdapterKeepsTheReadContract(t *testing.T) {
	jobstest.RunReadContract(t, func(t *testing.T) jobstest.Cluster {
		f := watching(t)
		return &apiCluster{Jobs: f.jobs, f: f, pods: map[string]*corev1.Pod{}}
	})
}

// A worker that restarts missed the moment the pod of a Job it holds got its
// machine: the pod has it since the time Kubernetes noted when the scheduler
// gave it, in whole seconds, and the first read after Watch returned tells it.
func TestAWorkerThatRestartsTellsTheMachineSinceKubernetesSays(t *testing.T) {
	f := newWorkerFixture(t)
	ctx := context.Background()
	r := readGoldenRecipe(t, "dbt-run")
	_, _, err := f.jobs.Create(ctx, "a-1", 1041, r, nil, jobstest.NoMaximum)
	require.NoError(t, err)
	job, err := f.admin.BatchV1().Jobs(f.settings.Namespace).Get(ctx, r.Job.Name, metav1.GetOptions{})
	require.NoError(t, err)
	pod := giveMachine(t, f, addPod(t, f, job), "machine-1")
	var noted time.Time
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled {
			noted = c.LastTransitionTime.Time
		}
	}
	require.False(t, noted.IsZero(), "the API server notes when it gave the machine: %+v", pod.Status.Conditions)

	watched, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	require.NoError(t, f.jobs.Watch(watched))
	obs, err := f.jobs.Observe(ctx, r.Job.Name)

	require.NoError(t, err)
	require.Len(t, obs.Pods, 1)
	assert.Equal(t, "machine-1", obs.Pods[0].MachineName)
	assert.True(t, noted.Equal(obs.Pods[0].HasMachineAt), "got %s, want %s", obs.Pods[0].HasMachineAt, noted)
}

// One attempt, from its Run to its sealed exit record, sends the API server
// these requests, the attempt owner over the adapter: the Job's creation, one
// live read of the Job and its pods once the watch's copy shows the attempt
// ended, one log read of the stage-in step, for what became of each input
// (no kubelet runs here, so the API server answers it with an error; the
// recipe's own containers are read by their passes as they print, which this
// owner, given no bucket logs service, does not run), and the note that seals
// the record. Each change of the Job or its
// pod in between is read from the watch's copy. The record is sealed once the
// pod succeeded, before the Job's Complete condition, which the Job
// controller would set a moment later.
func TestOneAttemptSendsTheseRequests(t *testing.T) {
	f := watching(t)
	ctx := context.Background()
	owner := owning(t, f.jobs)
	f.requests.reset()

	r := readGoldenRecipe(t, "dbt-run")
	require.NoError(t, owner.Take(ctx, runOf(r)))
	accepted := nextOut(t, owner)
	require.NotNil(t, accepted.Progress)
	assert.Equal(t, uint64(1), accepted.Progress.AcceptedIntent)
	job, err := f.admin.BatchV1().Jobs(f.settings.Namespace).Get(ctx, r.Job.Name, metav1.GetOptions{})
	require.NoError(t, err)
	pod := startPod(t, f, job)
	started := nextOut(t, owner)
	require.NotNil(t, started.Progress)
	require.NotNil(t, started.Progress.Running, "the main container's start is reported")

	endPod(t, f, pod, 0)
	ended := nextOut(t, owner)
	require.NotNil(t, ended.Exit)
	assert.Equal(t, pkgmodel.WorkerEndingNone, ended.Exit.Ending)
	assert.False(t, ended.Exit.JobSucceeded, "the Job's Complete condition is not set yet")
	assert.Equal(t, map[string]int{"create jobs": 1, "get jobs": 1, "list pods": 1, "get pods/log": 1, "patch jobs": 1},
		f.requests.counted())
}

// Every read of a Job's pods lists them by name, from the watch's copy and
// live alike, and ReadLog reads the log of the first: the copy keeps no
// order of its own.
func TestReadsListAJobsPodsByName(t *testing.T) {
	f := watching(t)
	ctx := context.Background()
	r := readGoldenRecipe(t, "dbt-run")
	_, _, err := f.jobs.Create(ctx, "a-1", 1041, r, nil, jobstest.NoMaximum)
	require.NoError(t, err)
	job, err := f.admin.BatchV1().Jobs(f.settings.Namespace).Get(ctx, r.Job.Name, metav1.GetOptions{})
	require.NoError(t, err)
	labels := maps.Clone(job.Spec.Template.Labels)
	labels["job-name"] = job.Name
	for _, suffix := range []string{"-c", "-a", "-b"} {
		_, err := f.admin.CoreV1().Pods(f.settings.Namespace).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: job.Name + suffix, Labels: labels},
			Spec:       podSpec(f.settings.JobServiceAccount)}, metav1.CreateOptions{})
		require.NoError(t, err)
	}
	jobstest.ObservedOnceChanged(t, f.jobs, job.Name, func(o attempt.Observation) bool { return len(o.Pods) == 3 })
	want := []string{job.Name + "-a", job.Name + "-b", job.Name + "-c"}
	names := func(o attempt.Observation) []string {
		var out []string
		for _, p := range o.Pods {
			out = append(out, p.Name)
		}
		return out
	}

	// The copy keeps the pods in a map, whose order changes from one read to
	// the next: many reads would show any other order.
	for range 20 {
		copied, err := f.jobs.Observe(ctx, job.Name)
		require.NoError(t, err)
		require.Equal(t, want, names(copied), "the watch's copy, by name")
	}
	live, err := f.jobs.ObserveLive(ctx, job.Name)
	require.NoError(t, err)
	assert.Equal(t, want, names(live), "a live read, by name")
	f.requests.reset()
	// No kubelet runs here to serve the log, so the read's result tells
	// nothing; the request it sends names the pod.
	if log, err := f.jobs.ReadLog(ctx, job.Name, "main"); err == nil {
		_ = log.Close()
	}
	assert.Equal(t, []string{"/api/v1/namespaces/" + f.settings.Namespace + "/pods/" + job.Name + "-a/log"}, f.requests.paths(),
		"the log read is the first pod's by name, found in the watch's copy")
}

// The worker's Job runs one pod to one completion and never runs another
// (Kubernetes' defaults of completions and parallelism, and no retry), which
// attempt.Observation.Ended counts on when a succeeded pod ends the attempt.
func TestTheWorkersJobRunsOnePodToOneCompletion(t *testing.T) {
	f := newWorkerFixture(t)
	ctx := context.Background()
	r := readGoldenRecipe(t, "dbt-run")
	_, _, err := f.jobs.Create(ctx, "a-1", 1041, r, nil, jobstest.NoMaximum)
	require.NoError(t, err)
	job, err := f.admin.BatchV1().Jobs(f.settings.Namespace).Get(ctx, r.Job.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.NotNil(t, job.Spec.Completions)
	require.NotNil(t, job.Spec.Parallelism)
	require.NotNil(t, job.Spec.BackoffLimit)
	assert.Equal(t, int32(1), *job.Spec.Completions)
	assert.Equal(t, int32(1), *job.Spec.Parallelism)
	assert.Equal(t, int32(0), *job.Spec.BackoffLimit)
	assert.Equal(t, corev1.RestartPolicyNever, job.Spec.Template.Spec.RestartPolicy)
}

// An attempt the worker ends itself, here past its machine timeout with no
// pod, sends the API server these requests: the Job's creation, one live
// read before it judges the attempt, the note of the judgement and the
// Delete, one live read once the watch's copy shows the Job deleting, and
// the note that seals the record. The Job is noted and deleted once, though
// the change of the note may arrive before the copy shows the deletion.
func TestAnAttemptTheWorkerEndsSendsTheseRequests(t *testing.T) {
	f := watching(t)
	ctx := context.Background()
	owner := owning(t, f.jobs)
	f.requests.reset()

	r := readGoldenRecipe(t, "dbt-run")
	r.Job.MachineTimeoutSeconds = 1
	require.NoError(t, owner.Take(ctx, runOf(r)))
	accepted := nextOut(t, owner)
	require.NotNil(t, accepted.Progress)
	time.Sleep(2 * time.Second)
	// A change of the Job wakes the check that finds the machine timeout
	// passed; the test's own request is not the worker's.
	_, err := f.admin.BatchV1().Jobs(f.settings.Namespace).Patch(ctx, r.Job.Name, types.MergePatchType,
		[]byte(`{"metadata":{"annotations":{"test/wake":"1"}}}`), metav1.PatchOptions{})
	require.NoError(t, err)

	ended := nextOut(t, owner)
	require.NotNil(t, ended.Exit)
	assert.Equal(t, pkgmodel.WorkerEndingMachineTimeout, ended.Exit.Ending)
	assert.Equal(t, map[string]int{"create jobs": 1, "get jobs": 2, "list pods": 2, "patch jobs": 2, "delete jobs": 1},
		f.requests.counted())
}

// The log of a pod that is gone is ErrLogGone, so a follower stops; the
// worker's Role lets it follow a log.
func TestFollowingTheLogOfAGonePodIsErrLogGone(t *testing.T) {
	f := watching(t)
	f.requests.reset()
	_, err := f.jobs.FollowLog(context.Background(), "job-gone-a", "dbt-job")
	require.ErrorIs(t, err, ports.ErrLogGone)
	assert.Equal(t, []string{"/api/v1/namespaces/" + f.settings.Namespace + "/pods/job-gone-a/log"}, f.requests.paths())
}
