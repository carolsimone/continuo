//go:build integration

package k8sjobs_test

import (
	"context"
	"io"
	"log/slog"
	"maps"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/policy"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/jobstest"
	"github.com/carolsimone/continuo/worker/service/ports/policytest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
	_, _, err := f.jobs.Create(ctx, "a-1", 1041, r)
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

func (c *apiCluster) StartMain(t testing.TB, name string) {
	t.Helper()
	job, err := c.f.admin.BatchV1().Jobs(c.f.settings.Namespace).Get(context.Background(), name, metav1.GetOptions{})
	require.NoError(t, err)
	c.pods[name] = startPod(t, c.f, job)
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

// noLogStore takes every log and stores none.
type noLogStore struct{}

func (noLogStore) DeliverLog(context.Context, string, io.Reader) (string, string, error) {
	return "", "", nil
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
	owner := owning(t, f)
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

// owning returns the attempt owner over the adapter of f, running until the
// test ends, with no 5-second checks: only the watch's changes wake it.
func owning(t *testing.T, f workerFixture) *attempts.Owner {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	owner := attempts.New(attempts.Config{Check: time.Hour}, f.jobs, slog.New(slog.NewTextHandler(io.Discard, nil)),
		attempts.WithRules(goldenSettings(t).Rules), attempts.WithPolicy(allowingPolicy(t, goldenSettings(t).Rules.AllowedImages)))
	require.NoError(t, owner.Restore(ctx))
	go owner.Run(ctx, noLogStore{}, nil, nil)
	return owner
}

// runOf is the Run intent number 1 of attempt a-1 with recipe r, due within
// a minute.
func runOf(r recipe.Recipe) protocol.Intent {
	return protocol.Intent{Number: 1, Epoch: 1, Run: &protocol.Run{Attempt: "a-1", StartBy: time.Now().Add(time.Minute), Recipe: r}}
}

// nextOut returns the next message the owner hands the connector.
func nextOut(t *testing.T, owner *attempts.Owner) protocol.Outgoing {
	t.Helper()
	select {
	case m := <-owner.Out():
		return m
	case <-time.After(30 * time.Second):
		require.FailNow(t, "the owner sent nothing")
		return protocol.Outgoing{}
	}
}

// Every read of a Job's pods lists them by name, from the watch's copy and
// live alike, and ReadLog reads the log of the first: the copy keeps no
// order of its own.
func TestReadsListAJobsPodsByName(t *testing.T) {
	f := watching(t)
	ctx := context.Background()
	r := readGoldenRecipe(t, "dbt-run")
	_, _, err := f.jobs.Create(ctx, "a-1", 1041, r)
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
	_, _, err := f.jobs.Create(ctx, "a-1", 1041, r)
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

// An attempt the worker ends itself, here past its start timeout with no
// pod, sends the API server these requests: the Job's creation, one live
// read before it judges the attempt, the note of the judgement and the
// Delete, one live read once the watch's copy shows the Job deleting, and
// the note that seals the record. The Job is noted and deleted once, though
// the change of the note may arrive before the copy shows the deletion.
func TestAnAttemptTheWorkerEndsSendsTheseRequests(t *testing.T) {
	f := watching(t)
	ctx := context.Background()
	owner := owning(t, f)
	f.requests.reset()

	r := readGoldenRecipe(t, "dbt-run")
	r.Job.StartTimeoutSeconds = 1
	require.NoError(t, owner.Take(ctx, runOf(r)))
	accepted := nextOut(t, owner)
	require.NotNil(t, accepted.Progress)
	time.Sleep(2 * time.Second)
	// A change of the Job wakes the check that finds the start timeout
	// passed; the test's own request is not the worker's.
	_, err := f.admin.BatchV1().Jobs(f.settings.Namespace).Patch(ctx, r.Job.Name, types.MergePatchType,
		[]byte(`{"metadata":{"annotations":{"test/wake":"1"}}}`), metav1.PatchOptions{})
	require.NoError(t, err)

	ended := nextOut(t, owner)
	require.NotNil(t, ended.Exit)
	assert.Equal(t, pkgmodel.WorkerEndingStartTimeout, ended.Exit.Ending)
	assert.Equal(t, map[string]int{"create jobs": 1, "get jobs": 2, "list pods": 2, "patch jobs": 2, "delete jobs": 1},
		f.requests.counted())
}

// allowingPolicy is a policy file that gives every role to every repository
// of repos, to run dbt and continuo-runtime: the owner's policy check passes
// the golden recipes, and these tests count the requests of the Job alone.
func allowingPolicy(t *testing.T, repos []string) *policytest.Fake {
	t.Helper()
	var entries []policy.Entry
	for _, repo := range repos {
		entries = append(entries, policy.Entry{Image: repo, Commands: [][]string{{"dbt"}, {"continuo-runtime"}}})
	}
	roles := map[string][]policy.Entry{}
	for _, role := range pkgmodel.SecretRoles() {
		roles[string(role)] = entries
	}
	file, err := policy.New(roles)
	require.NoError(t, err)
	fake := policytest.NewFake("ConfigMap continuo-worker-policy, key policy.yaml")
	fake.Hold(file)
	return fake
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
