package k8sjobs_test

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/clock"
	"github.com/carolsimone/continuo/worker/domain/policy"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/ports/jobstest"
	"github.com/carolsimone/continuo/worker/service/ports/policytest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// These tests run the attempt owner over the adapter, as the worker does, on
// client-go's fake clientset.

// noLogStore takes every log and stores none.
type noLogStore struct{}

func (noLogStore) DeliverLog(context.Context, string, io.Reader) (string, string, error) {
	return "", "", nil
}

// owning returns the attempt owner over the adapter jobs, running until the
// test ends, with no 5-second checks: only the watch's changes wake it.
func owning(t *testing.T, jobs *k8sjobs.Jobs, opts ...attempts.Option) *attempts.Owner {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	owner := attempts.New(attempts.Config{Check: time.Hour}, jobs, slog.New(slog.NewTextHandler(io.Discard, nil)),
		append([]attempts.Option{attempts.WithRules(goldenSettings(t).Rules),
			attempts.WithPolicy(allowingPolicy(t, goldenSettings(t).Rules.AllowedImages))}, opts...)...)
	require.NoError(t, owner.Restore(ctx))
	go owner.Run(ctx, noLogStore{}, nil, nil, nil)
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

// allowingPolicy is a policy file that gives every role to every repository
// of repos, to run dbt and continuo-runtime, so the owner's policy check
// passes the golden recipes.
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

// onTime is the gauge of a worker whose clock agrees with continuo's.
func onTime() *clock.Gauge {
	var gauge clock.Gauge
	now := time.Now()
	gauge.Note(clock.Exchange{WorkerSent: now, ServerReceived: now, ServerSent: now, WorkerReceived: now})
	return &gauge
}

// aMinuteAgo is a time Kubernetes gives in these tests, in whole seconds, far
// from the worker's own clock and well within an attempt's start timeout.
func aMinuteAgo() time.Time { return time.Now().Add(-time.Minute).Truncate(time.Second).UTC() }

// accepted is an owner over the adapter jobs that acted on the Run of attempt
// a-1, whose Job Kubernetes notes as created at createdAt, the Job, its pod,
// which waits for a machine and which the test has yet to put in Kubernetes, and
// the Progress that told the Run accepted.
func accepted(t *testing.T, jobs *k8sjobs.Jobs, cs *fake.Clientset, createdAt time.Time) (*attempts.Owner, *batchv1.Job, *corev1.Pod, protocol.Progress) {
	t.Helper()
	cs.PrependReactor("create", "jobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
		action.(k8stesting.CreateAction).GetObject().(*batchv1.Job).CreationTimestamp = metav1.NewTime(createdAt)
		return false, nil, nil
	})
	watchUntilTheTestEnds(t, jobs)
	owner := owning(t, jobs, attempts.WithClock(onTime()))
	ctx, r := context.Background(), readGoldenRecipe(t, "dbt-run")
	require.NoError(t, owner.Take(ctx, runOf(r)))
	told := nextOut(t, owner).Progress
	require.NotNil(t, told)
	job, err := cs.BatchV1().Jobs(goldenSettings(t).Namespace).Get(ctx, r.Job.Name, metav1.GetOptions{})
	require.NoError(t, err)
	return owner, job, jobPod(job, "job-1-x"), *told
}

// The worker tells both moments of an attempt as it sees them, to the
// millisecond on its own clock, and not the whole seconds Kubernetes notes:
// when the call that created the Job returned, and when its watch showed that
// the pod has a machine.
func TestTheWorkerTellsAnAttemptsMomentsAsItSeesThem(t *testing.T) {
	jobs, cs := newJobs(t)
	noted, asked := aMinuteAgo(), time.Now().Truncate(time.Millisecond)
	owner, _, pod, first := accepted(t, jobs, cs, noted)
	assert.WithinRange(t, first.Telemetry.JobCreatedAt, asked, time.Now())

	_, err := cs.CoreV1().Pods(pod.Namespace).Create(context.Background(), pod, metav1.CreateOptions{})
	require.NoError(t, err)
	given := time.Now().Truncate(time.Millisecond)
	updatePod(t, cs, onMachine(pod, "machine-1", noted))

	placed := nextOut(t, owner).Progress
	require.NotNil(t, placed)
	assert.Equal(t, "job-1-x", placed.Telemetry.PodName)
	assert.Equal(t, "machine-1", placed.Telemetry.MachineName)
	assert.WithinRange(t, placed.Telemetry.PodHasMachineAt, given, time.Now())
	assert.Equal(t, first.Telemetry.JobCreatedAt, placed.Telemetry.JobCreatedAt)
}

// The worker's pod watch broke before the pod got its machine, a second after
// its Job was created, and shows it a minute later, once it works again: the
// worker tells the time Kubernetes noted, not when the watch came back.
func TestAMachineABrokenWatchShowsLateIsToldAsKubernetesNotedIt(t *testing.T) {
	job, created := goldenJob(t), aMinuteAgo()
	job.CreationTimestamp = metav1.NewTime(created)
	pod := jobPod(job, "job-1-x")
	jobs, cs := newJobs(t, job, pod)
	pods := watch.NewFake()
	cs.PrependWatchReactor("pods", func(k8stesting.Action) (bool, watch.Interface, error) { return true, pods, nil })
	watchUntilTheTestEnds(t, jobs)
	owner := owning(t, jobs, attempts.WithClock(onTime()))

	pods.Modify(onMachine(pod, "machine-1", created.Add(time.Second)))

	told := nextOut(t, owner).Progress
	require.NotNil(t, told)
	assert.Equal(t, attempt.Telemetry{JobCreatedAt: created, MemoryLimitBytes: jobstest.MemoryLimitBytes, PodHasMachineAt: created.Add(time.Second),
		PodName: "job-1-x", MachineName: "machine-1"}, told.Telemetry)
}

// The worker's pod watch delivers nothing while the pod gets its machine, runs
// and ends, though the Job's end arrives: the live read the worker ends the
// attempt on shows the machine and since when Kubernetes says the pod has it,
// and the worker tells both, then once more with the exit record.
func TestAMachineTheWatchNeverShowedIsToldOnceTheAttemptEnded(t *testing.T) {
	jobs, cs := newJobs(t)
	cs.PrependWatchReactor("pods", func(k8stesting.Action) (bool, watch.Interface, error) { return true, watch.NewFake(), nil })
	placedAt := aMinuteAgo()
	owner, job, pod, _ := accepted(t, jobs, cs, placedAt)
	ctx := context.Background()

	pod = onMachine(pod, "machine-1", placedAt)
	pod.Status.Phase = corev1.PodSucceeded
	_, err := cs.CoreV1().Pods(pod.Namespace).Create(ctx, pod, metav1.CreateOptions{})
	require.NoError(t, err)
	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	_, err = cs.BatchV1().Jobs(job.Namespace).UpdateStatus(ctx, job, metav1.UpdateOptions{})
	require.NoError(t, err)

	told := nextOut(t, owner).Progress
	require.NotNil(t, told)
	assert.Equal(t, "machine-1", told.Telemetry.MachineName)
	assert.True(t, placedAt.Equal(told.Telemetry.PodHasMachineAt), "got %s, want %s", told.Telemetry.PodHasMachineAt, placedAt)
	ended := nextOut(t, owner).Exit
	require.NotNil(t, ended)
	assert.Equal(t, told.Telemetry, ended.Telemetry)
}

// A worker that restarted saw neither moment of a Job it finds: it tells the
// times Kubernetes noted, in whole seconds.
func TestAWorkerThatRestartedTellsTheMomentsKubernetesNoted(t *testing.T) {
	job, created := goldenJob(t), aMinuteAgo()
	job.CreationTimestamp = metav1.NewTime(created)
	jobs, _ := newJobs(t, job, onMachine(jobPod(job, "job-1-x"), "machine-1", created.Add(2*time.Second)))
	watchUntilTheTestEnds(t, jobs)
	owner := owning(t, jobs, attempts.WithClock(onTime()))

	told := nextOut(t, owner).Progress

	require.NotNil(t, told)
	assert.Equal(t, attempt.Telemetry{JobCreatedAt: created, MemoryLimitBytes: jobstest.MemoryLimitBytes, PodHasMachineAt: created.Add(2 * time.Second),
		PodName: "job-1-x", MachineName: "machine-1"}, told.Telemetry)
}
