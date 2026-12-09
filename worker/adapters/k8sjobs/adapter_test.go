package k8sjobs_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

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

// A Run's Job is created once; a Run sent again adopts it; a name another
// attempt's Job holds is taken.
func TestCreateCreatesAdoptsOrFindsTheNameTaken(t *testing.T) {
	jobs, cs := newJobs(t)
	r := readGoldenRecipe(t, "dbt-run")
	ctx := context.Background()

	_, adopted, err := jobs.Create(ctx, "a-1", 1041, r)
	require.NoError(t, err)
	assert.False(t, adopted)
	job, err := cs.BatchV1().Jobs("continuo-jobs").Get(ctx, r.Job.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, "worker", job.Labels[recipe.WorkerLabel])

	_, adopted, err = jobs.Create(ctx, "a-1", 1042, r)
	require.NoError(t, err)
	assert.True(t, adopted)

	other := r
	other.Job.Labels = map[string]string{"app": "dbt-job", "task-id": "someone-else", "attempt": "1"}
	_, _, err = jobs.Create(ctx, "a-2", 1043, other)
	assert.True(t, errors.Is(err, ports.ErrNameTaken), "%v", err)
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

// The worker's notes and the sealed record on its Jobs survive a restart:
// List reads them back.
func TestTheNotesOnAJobAreReadBack(t *testing.T) {
	jobs, _ := newJobs(t)
	ctx := context.Background()
	r := readGoldenRecipe(t, "dbt-run")
	_, _, err := jobs.Create(ctx, "a-1", 1041, r)
	require.NoError(t, err)
	at := time.Date(2026, 12, 6, 10, 4, 51, 0, time.UTC)
	rec := attempt.Record{Attempt: "a-1", Intent: 1041, Ending: pkgmodel.WorkerEndingNone, LastLines: "done",
		Containers: []attempt.ContainerEnd{{Name: "dependents-check", Init: true, Terminated: true, StartedAt: &at, FinishedAt: &at,
			ResultBlock: `{"op": "dependents_check"}`}, {Name: "dbt-job", Terminated: true, StartedAt: &at, FinishedAt: &at}},
		Output:     []attempt.OutputTotal{{Container: "dbt-job", Bytes: 4, Complete: true}}}.Sealed()

	held, err := jobs.List(ctx)
	require.NoError(t, err)
	require.Len(t, held, 1)
	assert.Equal(t, "a-1", held[0].Attempt)
	assert.Equal(t, uint64(1041), held[0].Intent)
	assert.Equal(t, r.Job.Labels[recipe.RunLabel], held[0].Run, "the attempt's run, from the Job's run-id label")
	assert.NotEmpty(t, held[0].Run)
	assert.Equal(t, 15*time.Minute, held[0].StartTimeout)
	assert.Equal(t, 75*time.Minute, held[0].Deadline)
	assert.True(t, held[0].StopOnStartError)
	assert.Nil(t, held[0].Sealed)

	require.NoError(t, jobs.Seal(ctx, r.Job.Name, rec))
	require.NoError(t, jobs.MarkStored(ctx, r.Job.Name, at))
	held, err = jobs.List(ctx)
	require.NoError(t, err)
	require.NotNil(t, held[0].Sealed)
	assert.Equal(t, rec, *held[0].Sealed)
	require.NotNil(t, held[0].StoredAt)
	assert.Equal(t, at, *held[0].StoredAt)

	require.NoError(t, jobs.Delete(ctx, r.Job.Name))
	require.NoError(t, jobs.Delete(ctx, r.Job.Name), "deleting a Job that is gone is no error")
	held, err = jobs.List(ctx)
	require.NoError(t, err)
	assert.Empty(t, held)
}

// What the worker judged before it deleted a Job to end its attempt is noted
// on the Job, and List reads it back; a Job with no such note, or one whose
// note does not parse, is listed with none.
func TestTheJudgedEndingIsNotedOnTheJobAndReadBack(t *testing.T) {
	jobs, cs := newJobs(t)
	ctx := context.Background()
	r := readGoldenRecipe(t, "dbt-run")
	_, _, err := jobs.Create(ctx, "a-1", 1041, r)
	require.NoError(t, err)

	held, err := jobs.List(ctx)
	require.NoError(t, err)
	require.Len(t, held, 1)
	assert.Nil(t, held[0].Judged)

	judged := attempt.Judged{Ending: pkgmodel.WorkerEndingStopped, Text: "execution-controller asked the worker to stop the attempt"}
	require.NoError(t, jobs.Judge(ctx, r.Job.Name, judged))
	held, err = jobs.List(ctx)
	require.NoError(t, err)
	require.NotNil(t, held[0].Judged)
	assert.Equal(t, judged, *held[0].Judged)

	patch := `{"metadata":{"annotations":{"continuo-worker/judged":"not json"}}}`
	_, err = cs.BatchV1().Jobs("continuo-jobs").Patch(ctx, r.Job.Name, types.MergePatchType, []byte(patch), metav1.PatchOptions{})
	require.NoError(t, err)
	held, err = jobs.List(ctx)
	require.NoError(t, err)
	assert.Nil(t, held[0].Judged, "a note that does not parse is no judgement")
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

// The largest record the budgets allow seals far below the 256 KiB
// Kubernetes allows for all of a Job's annotations.
func TestTheLargestRecordFitsTheJobsAnnotations(t *testing.T) {
	jobs, cs := newJobs(t)
	ctx := context.Background()
	r := readGoldenRecipe(t, "dbt-run")
	_, _, err := jobs.Create(ctx, "a-1", 1, r)
	require.NoError(t, err)
	var ends []attempt.ContainerEnd
	for i := 0; i < 4; i++ {
		ends = append(ends, attempt.ContainerEnd{Name: "c", Init: true, Terminated: true, Message: strings.Repeat("m", 4096),
			ResultBlock: strings.Repeat("\"", (attempt.MaxResultBlocksBytes-attempt.MaxResultBlockBytes)/8)})
	}
	rec := attempt.Record{Attempt: "a-1", Ending: pkgmodel.WorkerEndingNone, Containers: ends,
		ResultBlock: strings.Repeat("\"", attempt.MaxResultBlockBytes/2), LastLines: strings.Repeat("\x01", attempt.MaxLastLinesBytes/6),
		PlatformText: strings.Repeat("&", attempt.MaxPlatformTextBytes)}.Bounded().Sealed()

	require.NoError(t, jobs.Seal(ctx, r.Job.Name, rec))
	job, err := cs.BatchV1().Jobs("continuo-jobs").Get(ctx, r.Job.Name, metav1.GetOptions{})
	require.NoError(t, err)
	total := 0
	for k, v := range job.Annotations {
		total += len(k) + len(v)
	}
	assert.Less(t, total, 256<<10, "Kubernetes' limit for a Job's annotations")
}
