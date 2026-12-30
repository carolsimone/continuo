//go:build integration

package k8sjobs_test

import (
	"context"
	"maps"
	"math"
	"strings"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/telemetry"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/jobstest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

// The Job the worker builds from each golden recipe is one the API server
// accepts, under the chart's Role: every container, profile, Secret reference,
// folder and stage step of each kind of dbt task, each Python kind, each
// release check leg, each schema Job and the dependents drop passes the API
// server's validation, and the Job it keeps references the Secret of each
// secret role its project maps, whole or by key, with the role's plain values,
// and mounts that Secret read-only where mask reads it, with the worker's
// extra masking patterns, in each container that carries the role.
func TestTheAPIServerAcceptsTheJobOfEachGoldenRecipe(t *testing.T) {
	for _, name := range goldenCases(t) {
		t.Run(name, func(t *testing.T) {
			f := newWorkerFixture(t)
			jobs, admin, s := f.jobs, f.admin, f.settings
			r := readGoldenRecipe(t, name)
			_, adopted, err := jobs.Create(context.Background(), "a-1", 1041, r, nil, jobstest.NoMaximum)
			require.NoError(t, err)
			assert.False(t, adopted)
			got, err := admin.BatchV1().Jobs(s.Namespace).Get(context.Background(), r.Job.Name, metav1.GetOptions{})
			require.NoError(t, err)
			assertRoleSecrets(t, r, got)
			assertRoleSecretMounts(t, r, got, s.MaskPatterns)
		})
	}
}

// assertRoleSecretMounts checks that each container of job that carries a
// role mounts, read-only at the role's folder under recipe.SecretsRoot, a
// volume of the Secret goldenSecretRoles maps the role to, holding only the
// mapped keys when the mapping names keys, and gets the extra masking
// patterns; a container without a role mounts no Secret and gets none.
func assertRoleSecretMounts(t *testing.T, r recipe.Recipe, job *batchv1.Job, patterns []string) {
	t.Helper()
	spec := job.Spec.Template.Spec
	volumes := map[string]corev1.Volume{}
	for _, v := range spec.Volumes {
		volumes[v.Name] = v
	}
	byName := map[string]corev1.Container{}
	for _, c := range append(append([]corev1.Container{}, spec.InitContainers...), spec.Containers...) {
		byName[c.Name] = c
	}
	for _, c := range r.Containers {
		got := byName[c.Name]
		mounts := map[string]corev1.VolumeMount{}
		for _, m := range got.VolumeMounts {
			if v, ok := volumes[m.Name]; ok && v.Secret != nil {
				mounts[m.MountPath] = m
			}
		}
		require.Len(t, mounts, len(c.Roles), "container %s mounts one Secret per role", c.Name)
		for _, role := range c.Roles {
			m, ok := mounts[role.SecretsFolder()]
			require.True(t, ok, "container %s mounts the Secret of %s at %s", c.Name, role, role.SecretsFolder())
			assert.True(t, m.ReadOnly, "container %s mounts the Secret of %s read-only", c.Name, role)
			mapping, ok := goldenSecretRoles.Find(r.Job.Project, role)
			require.True(t, ok)
			source := volumes[m.Name].Secret
			assert.Equal(t, mapping.Secret, source.SecretName, "container %s, role %s", c.Name, role)
			keys := []string{}
			for _, item := range source.Items {
				keys = append(keys, item.Key)
			}
			want := []string{}
			for _, k := range mapping.Keys {
				want = append(want, k.Key)
			}
			assert.Equal(t, want, keys, "container %s, role %s: only the mapped keys", c.Name, role)
		}
		hasPatterns := false
		for _, e := range got.Env {
			hasPatterns = hasPatterns || e.Name == recipe.MaskPatternsEnv
		}
		assert.Equal(t, len(c.Roles) > 0 && len(patterns) > 0, hasPatterns, "container %s and the extra masking patterns", c.Name)
	}
}

// assertRoleSecrets checks that each container of job references the Secret
// of each role its recipe container names, as goldenSecretRoles maps it for
// the recipe's project: the whole Secret, or each key under its environment
// name, and each plain value of the role.
func assertRoleSecrets(t *testing.T, r recipe.Recipe, job *batchv1.Job) {
	t.Helper()
	spec := job.Spec.Template.Spec
	byName := map[string]corev1.Container{}
	for _, c := range append(append([]corev1.Container{}, spec.InitContainers...), spec.Containers...) {
		byName[c.Name] = c
	}
	for _, c := range r.Containers {
		got, ok := byName[c.Name]
		require.True(t, ok, "the Job has no container %s", c.Name)
		for _, role := range c.Roles {
			mapping, ok := goldenSecretRoles.Find(r.Job.Project, role)
			require.True(t, ok, "%s: the golden roles map no %s for %s", c.Name, role, r.Job.Project)
			if len(mapping.Keys) == 0 {
				assert.Contains(t, got.EnvFrom, corev1.EnvFromSource{SecretRef: &corev1.SecretEnvSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: mapping.Secret}}}, "%s: %s", c.Name, role)
			}
			for _, k := range mapping.Keys {
				assert.Contains(t, got.Env, corev1.EnvVar{Name: k.Env, ValueFrom: &corev1.EnvVarSource{
					SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: mapping.Secret}, Key: k.Key}}},
					"%s: %s", c.Name, role)
			}
			for _, v := range mapping.Values {
				assert.Contains(t, got.Env, corev1.EnvVar{Name: v.Env, Value: v.Value}, "%s: %s", c.Name, role)
			}
		}
	}
}

// A Run's Job is created with the API server's own creation time; a Run sent
// again adopts the Job of its name and returns that Job's creation time; a
// Job of the name that carries other labels, or the same labels for another
// attempt, is taken, and left as it was.
func TestCreateCreatesAdoptsOrFindsTheNameTakenOnTheAPIServer(t *testing.T) {
	f := newWorkerFixture(t)
	jobs, admin, s := f.jobs, f.admin, f.settings
	ctx := context.Background()
	r := readGoldenRecipe(t, "dbt-run")

	held, adopted, err := jobs.Create(ctx, "a-1", 1041, r, nil, jobstest.NoMaximum)
	require.NoError(t, err)
	assert.False(t, adopted)
	created, err := admin.BatchV1().Jobs(s.Namespace).Get(ctx, r.Job.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.True(t, held.CreatedAt.Equal(created.CreationTimestamp.Time),
		"Create returns the Job's own creation time %s, not %s", created.CreationTimestamp.Time, held.CreatedAt)
	assert.Equal(t, s.WorkerID, created.Labels[recipe.WorkerLabel])
	assert.Equal(t, s.WorkerID, created.Labels[recipe.JobNetworkLabel])
	assert.Equal(t, s.WorkerID, created.Spec.Template.Labels[recipe.JobNetworkLabel],
		"the Job network policy limits the pod of every Job of the worker")
	for k, v := range r.Job.Labels {
		assert.Equal(t, v, created.Labels[k], "the recipe's label %s", k)
	}
	assert.Equal(t, "a-1", created.Annotations["continuo-worker/attempt"])
	assert.Equal(t, "1041", created.Annotations["continuo-worker/intent"])
	require.NotNil(t, created.Spec.TTLSecondsAfterFinished)
	assert.Equal(t, int32((s.JobTTL + 7*24*time.Hour).Seconds()), *created.Spec.TTLSecondsAfterFinished,
		"Kubernetes' own time-to-live is a week past the worker's debugging window")

	// The API server counts creation times in whole seconds: once a second has
	// passed, an adoption that answered the time of the call would show.
	time.Sleep(1100 * time.Millisecond)
	again, adopted, err := jobs.Create(ctx, "a-1", 1042, r, nil, jobstest.NoMaximum)
	require.NoError(t, err)
	assert.True(t, adopted, "a Run sent again adopts its attempt's Job")
	assert.True(t, again.CreatedAt.Equal(created.CreationTimestamp.Time),
		"an adopted Job's start timeout counts from its own creation %s, not %s", created.CreationTimestamp.Time, again.CreatedAt)

	other := r
	other.Job.Labels = maps.Clone(r.Job.Labels)
	other.Job.Labels["task-id"] = "3f9c2a7e-0000-4000-8000-0000000000ff"
	other.Job.Labels["attempt"] = "1"
	_, _, err = jobs.Create(ctx, "a-2", 1043, other, nil, jobstest.NoMaximum)
	require.ErrorIs(t, err, ports.ErrNameTaken)
	kept, err := admin.BatchV1().Jobs(s.Namespace).Get(ctx, r.Job.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, created.UID, kept.UID, "the Job of the name is the same Job")
	assert.Equal(t, created.Labels, kept.Labels)
	assert.Equal(t, created.Annotations, kept.Annotations)

	_, _, err = jobs.Create(ctx, "a-3", 1044, r, nil, jobstest.NoMaximum)
	require.ErrorIs(t, err, ports.ErrNameTaken, "a Job is adopted only by its own attempt")
	kept, err = admin.BatchV1().Jobs(s.Namespace).Get(ctx, r.Job.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, created.Annotations, kept.Annotations)
}

// The sealed exit record and the worker's notes survive a read from the API
// server: the largest record the budgets allow fits the 256 KiB Kubernetes
// allows for all of a Job's annotations, which the API server enforces.
func TestTheSealedRecordAndTheNotesSurviveAReadFromTheAPIServer(t *testing.T) {
	jobs := newWorkerFixture(t).jobs
	ctx := context.Background()
	r := readGoldenRecipe(t, "dbt-run")
	_, _, err := jobs.Create(ctx, "a-1", 1041, r, nil, jobstest.NoMaximum)
	require.NoError(t, err)

	largest := largestRecord()
	require.NoError(t, jobs.Seal(ctx, r.Job.Name, largest),
		"the largest record the budgets allow fits the annotations of a Job")
	judged := attempt.Judged{Ending: pkgmodel.WorkerEndingStopped, Text: "execution-controller asked the worker to stop the attempt"}
	require.NoError(t, jobs.Judge(ctx, r.Job.Name, judged))
	stored := time.Date(2026, 12, 6, 10, 4, 51, 123456789, time.UTC)
	require.NoError(t, jobs.MarkStored(ctx, r.Job.Name, stored))

	held, err := jobs.List(ctx)
	require.NoError(t, err)
	require.Len(t, held, 1)
	require.NotNil(t, held[0].Sealed)
	assert.Equal(t, largest, *held[0].Sealed)
	require.NotNil(t, held[0].Judged)
	assert.Equal(t, judged, *held[0].Judged)
	require.NotNil(t, held[0].StoredAt)
	assert.True(t, stored.Equal(*held[0].StoredAt), "stored at %s, read back %s", stored, *held[0].StoredAt)

	// A record no budget bounds is refused by the API server, and the sealed
	// record stays as it was.
	unbounded := attempt.Record{Attempt: "a-1", Intent: 1041, Ending: pkgmodel.WorkerEndingNone,
		PlatformText: strings.Repeat("x", 300<<10)}.Sealed()
	err = jobs.Seal(ctx, r.Job.Name, unbounded)
	require.Error(t, err)
	assert.True(t, k8serrors.IsInvalid(err), "the API server refuses annotations over its limit as invalid: %v", err)
	held, err = jobs.List(ctx)
	require.NoError(t, err)
	require.NotNil(t, held[0].Sealed)
	assert.Equal(t, largest, *held[0].Sealed)
}

// largestRecord is the largest exit record the budgets allow: every bounded
// text at its budget, counted in escaped bytes, so each byte costs the most
// it can in JSON, and a query list that fills its budget.
func largestRecord() attempt.Record {
	var ends []attempt.ContainerEnd
	for i := 0; i < 4; i++ {
		ends = append(ends, attempt.ContainerEnd{Name: "c", Init: true, Terminated: true, Message: strings.Repeat("m", 4096),
			ResultBlock: strings.Repeat("\"", (attempt.MaxResultBlocksBytes-attempt.MaxResultBlockBytes)/8)})
	}
	return attempt.Record{Attempt: "a-1", Intent: 1041, Ending: pkgmodel.WorkerEndingNone, Containers: ends,
		ResultBlock: strings.Repeat("\"", attempt.MaxResultBlockBytes/2), LastLines: strings.Repeat("\x01", attempt.MaxLastLinesBytes/6),
		PlatformText: strings.Repeat("&", attempt.MaxPlatformTextBytes), Telemetry: measured().Telemetry, NodeTelemetry: largestNodeTelemetry()}.Bounded().Sealed()
}

// largestNodeTelemetry has more queries than fit, and the totals of every kind.
func largestNodeTelemetry() pkgmodel.NodeTelemetry {
	n := measured().NodeTelemetry
	n.QueryTotals = nil
	for _, kind := range nodetelemetry.DBOperationNameValues {
		n.QueryTotals = append(n.QueryTotals, pkgmodel.QueryTotals{Kind: kind, Count: math.MaxInt64, Time: time.Duration(math.MaxInt64).Truncate(time.Microsecond), Rows: new(int64(math.MaxInt64))})
	}
	n.Queries = nil
	for i := range int64(telemetry.MaxQueries) {
		n.Queries = append(n.Queries, pkgmodel.ListedQuery{Position: i + 1, Kind: "TRUNCATE", Table: strings.Repeat("\"", 100), Time: time.Second})
	}
	return n
}

// List returns only the Jobs labelled with the worker's id, with their notes;
// a note that does not parse is listed as absent.
func TestListListsOnlyTheWorkersJobsWithTheirNotes(t *testing.T) {
	f := newWorkerFixture(t)
	jobs, admin, s := f.jobs, f.admin, f.settings
	ctx := context.Background()
	r := readGoldenRecipe(t, "dbt-run")
	_, _, err := jobs.Create(ctx, "a-1", 1041, r, nil, jobstest.NoMaximum)
	require.NoError(t, err)
	createJob(t, admin, s.Namespace, "another-workers-job", map[string]string{recipe.WorkerLabel: "another-worker"})
	createJob(t, admin, s.Namespace, "no-workers-job", map[string]string{"app": "dbt-job"})

	held, err := jobs.List(ctx)
	require.NoError(t, err)
	require.Len(t, held, 1, "only the worker's own Job: %+v", held)
	h := held[0]
	created, err := admin.BatchV1().Jobs(s.Namespace).Get(ctx, r.Job.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, r.Job.Name, h.Name)
	assert.Equal(t, "a-1", h.Attempt)
	assert.Equal(t, uint64(1041), h.Intent)
	assert.Equal(t, r.Job.Labels[recipe.RunLabel], h.Run, "the attempt's run, from the Job's run-id label")
	assert.True(t, created.CreationTimestamp.Equal(&metav1.Time{Time: h.CreatedAt}))
	assert.Equal(t, attempt.Limits{Machine: time.Hour, Start: 15 * time.Minute, Deadline: 75 * time.Minute}, h.Limits)
	assert.True(t, h.StopOnStartError)
	assert.Nil(t, h.Judged)
	assert.Nil(t, h.Sealed)
	assert.Nil(t, h.StoredAt)

	patch := `{"metadata":{"annotations":{"continuo-worker/judged":"not json","continuo-worker/exit":"not json","continuo-worker/exit-stored-at":"yesterday"}}}`
	_, err = admin.BatchV1().Jobs(s.Namespace).Patch(ctx, r.Job.Name, types.MergePatchType, []byte(patch), metav1.PatchOptions{})
	require.NoError(t, err)
	held, err = jobs.List(ctx)
	require.NoError(t, err)
	require.Len(t, held, 1)
	assert.Equal(t, "a-1", held[0].Attempt, "the notes that parse are read")
	assert.Nil(t, held[0].Judged, "a judgement that does not parse is none")
	assert.Nil(t, held[0].Sealed, "a record that does not parse is none")
	assert.Nil(t, held[0].StoredAt, "a time that does not parse is none")
}

// Delete deletes a Job in the foreground, its pods first; deleting a Job that
// is gone is no error.
func TestDeleteDeletesInTheForegroundAndAGoneJobIsNoError(t *testing.T) {
	f := newWorkerFixture(t)
	jobs, admin, s := f.jobs, f.admin, f.settings
	ctx := context.Background()
	r := readGoldenRecipe(t, "dbt-run")
	_, _, err := jobs.Create(ctx, "a-1", 1041, r, nil, jobstest.NoMaximum)
	require.NoError(t, err)

	require.NoError(t, jobs.Delete(ctx, r.Job.Name))
	deleting, err := admin.BatchV1().Jobs(s.Namespace).Get(ctx, r.Job.Name, metav1.GetOptions{})
	require.NoError(t, err, "no garbage collector runs here, so a foreground deletion waits")
	assert.NotNil(t, deleting.DeletionTimestamp)
	assert.Contains(t, deleting.Finalizers, metav1.FinalizerDeleteDependents,
		"a foreground deletion keeps the Job until its pods are gone")

	// The garbage collector would end the deletion once no pod of the Job is
	// left: end it as it would.
	_, err = admin.BatchV1().Jobs(s.Namespace).Patch(ctx, r.Job.Name, types.MergePatchType,
		[]byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, err := admin.BatchV1().Jobs(s.Namespace).Get(ctx, r.Job.Name, metav1.GetOptions{})
		return k8serrors.IsNotFound(err)
	}, 10*time.Second, 100*time.Millisecond)
	require.NoError(t, jobs.Delete(ctx, r.Job.Name), "deleting a Job that is gone is no error")
	held, err := jobs.List(ctx)
	require.NoError(t, err)
	assert.Empty(t, held)
}

// The watch, under the chart's Role, sends the name of each of the worker's
// Jobs that changed and of the Job each of its labelled pods belongs to; it
// sends nothing of another worker's Job.
func TestWatchSendsTheNameOfEachJobWhoseJobOrPodsChanged(t *testing.T) {
	f := newWorkerFixture(t)
	jobs, admin, s := f.jobs, f.admin, f.settings
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	require.NoError(t, jobs.Watch(ctx), "the watch's first list of the worker's Jobs and pods")
	r := readGoldenRecipe(t, "dbt-run")

	_, _, err := jobs.Create(ctx, "a-1", 1041, r, nil, jobstest.NoMaximum)
	require.NoError(t, err)
	waitForChange(t, jobs, r.Job.Name)

	require.NoError(t, jobs.Judge(ctx, r.Job.Name, attempt.Judged{Ending: pkgmodel.WorkerEndingStartTimeout}))
	waitForChange(t, jobs, r.Job.Name)

	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "job-of-a-pod-x", Labels: map[string]string{
		recipe.WorkerLabel: s.WorkerID, "job-name": "job-of-a-pod"}}, Spec: podSpec(s.JobServiceAccount)}
	_, err = admin.CoreV1().Pods(s.Namespace).Create(ctx, pod, metav1.CreateOptions{})
	require.NoError(t, err)
	waitForChange(t, jobs, "job-of-a-pod")

	// Another worker's Job, then a change of the worker's own: both reach the
	// same watch in order, so the first is never sent.
	createJob(t, admin, s.Namespace, "another-workers-job", map[string]string{recipe.WorkerLabel: "another-worker"})
	require.NoError(t, jobs.Judge(ctx, r.Job.Name, attempt.Judged{Ending: pkgmodel.WorkerEndingStopped}))
	seen := waitForChange(t, jobs, r.Job.Name)
	assert.NotContains(t, seen, "another-workers-job")

	require.NoError(t, jobs.Delete(ctx, r.Job.Name))
	waitForChange(t, jobs, r.Job.Name)
}

// waitForChange reads Changes until it receives name, and returns every name
// it received.
func waitForChange(t *testing.T, jobs *k8sjobs.Jobs, name string) []string {
	t.Helper()
	var seen []string
	timeout := time.After(30 * time.Second)
	for {
		select {
		case got := <-jobs.Changes():
			seen = append(seen, got)
			if got == name {
				return seen
			}
		case <-timeout:
			require.FailNow(t, "no change of Job "+name+" reached the watch", "received %v", seen)
		}
	}
}

// createJob creates, as admin, a Job of name with labels and a pod template
// no controller here ever runs.
func createJob(t testing.TB, admin kubernetes.Interface, namespace, name string, labels map[string]string) {
	t.Helper()
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: podSpec("")}}}
	job.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyNever
	_, err := admin.BatchV1().Jobs(namespace).Create(context.Background(), job, metav1.CreateOptions{})
	require.NoError(t, err)
}

func podSpec(serviceAccount string) corev1.PodSpec {
	automount := false
	return corev1.PodSpec{ServiceAccountName: serviceAccount, AutomountServiceAccountToken: &automount,
		Containers: []corev1.Container{{Name: "main", Image: "registry.k8s.io/pause:3.10"}}}
}

// A recipe with outputs makes a Job the API server accepts, its own
// containers run as init containers and the stage-out step as the pod's main
// container, and List reads the outputs back from the Job's notes; a sealed
// record says what became of each file, and that survives a read too.
func TestAJobWithOutputsAndARecordWithFilesSurviveTheAPIServer(t *testing.T) {
	jobs := newWorkerFixture(t).jobs
	ctx := context.Background()
	r := readGoldenRecipe(t, "dbt-run")
	r.Scratch = append(r.Scratch, "out")
	r.Outputs = []recipe.File{{ID: "manifest", Scratch: "out", Name: "manifest.json", StampName: recipe.StampName{Release: "rel-1", Path: "sales/manifest.json"}},
		{ID: "extras", Scratch: "out", Name: "extras.json", Optional: true, StampName: recipe.StampName{Release: "rel-1", Path: "sales/extras.json"}}}
	require.NoError(t, r.Check())
	_, _, err := jobs.Create(ctx, "a-1", 1041, r, nil, jobstest.NoMaximum)
	require.NoError(t, err)

	rec := attempt.Record{Attempt: "a-1", Intent: 1041, Ending: pkgmodel.WorkerEndingNone,
		CustomerLog: "s3://acme-logs/continuo-logs/" + r.Job.Name + "/a-1/dbt-job.log", CustomerLogComplete: true, Files: []attempt.FileEnd{
			{File: "parse-cache", State: pkgmodel.WorkerFileStateStaged},
			{File: "manifest", Output: true, State: pkgmodel.WorkerFileStateStored, Location: "s3://continuo/sales/r42/manifest.json"},
			{File: "extras", Output: true, State: pkgmodel.WorkerFileStateMissing, Detail: "the stage-out step did not hand it to the worker"},
		}}.Sealed()
	require.NoError(t, jobs.Seal(ctx, r.Job.Name, rec))

	held, err := jobs.List(ctx)
	require.NoError(t, err)
	require.Len(t, held, 1)
	assert.Equal(t, []recipe.File{{ID: "manifest", StampName: r.Outputs[0].StampName}, {ID: "extras", Optional: true, StampName: r.Outputs[1].StampName}},
		held[0].Outputs, "each output with the name the worker stamps it under")
	assert.Equal(t, []recipe.File{{ID: "parse-cache", Optional: true}}, held[0].Inputs)
	require.NotNil(t, held[0].Sealed)
	assert.Equal(t, rec, *held[0].Sealed)
}
