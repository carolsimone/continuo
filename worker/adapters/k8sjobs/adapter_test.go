package k8sjobs_test

import (
	"context"
	"fmt"
	"io"
	"slices"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/filelink"
	"github.com/carolsimone/continuo/worker/domain/jobsize"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// These tests read client-go's fake clientset. A pod's log is a kubelet's
// alone, and the API server the integration tests run (apiserver_test.go) has
// none beside it, so ReadLog's log is read only here and, from the pods of
// real Jobs, in the e2e suite. How Observe maps a pod's containers and which
// addresses PodAddresses returns are checked here too, on pods written whole;
// the integration tests (adapter_integration_test.go,
// watch_copy_integration_test.go) read pods whose statuses they write as the
// kubelet would (kubelet_test.go), and test every other call of the adapter.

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
	return k8sjobs.New(cs, goldenSettings(t)), cs
}

// A read turns the Job and its pods into an Observation; before the watch
// runs, Observe reads them live.
func TestObserveReadsTheJobAndItsPods(t *testing.T) {
	started := metav1.NewTime(time.Date(2026, 12, 6, 10, 2, 9, 0, time.UTC))
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "job-1", Namespace: "continuo-jobs"},
		Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: "DeadlineExceeded"}}}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "job-1-x", Namespace: "continuo-jobs", Labels: map[string]string{"job-name": "job-1"}},
		Spec: corev1.PodSpec{InitContainers: []corev1.Container{{Name: "setup"}}, Containers: []corev1.Container{limited("dbt-job", "2Gi")}},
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
	assert.Equal(t, "2Gi", p.Main.MemoryLimit)
	assert.Empty(t, p.Inits[0].MemoryLimit, "a container with no limit")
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
		assert.Equal(t, "fake logs", readLog(t, jobs, "job-1", container), "the fake clientset's log of every container")
	}
	assert.Empty(t, readLog(t, jobs, "job-2", "dbt-job"), "a Job with no pod has no log")
}

// readLog reads the whole log ReadLog opens.
func readLog(t *testing.T, jobs *k8sjobs.Jobs, name, container string) string {
	t.Helper()
	log, err := jobs.ReadLog(context.Background(), name, container)
	require.NoError(t, err)
	defer func() { _ = log.Close() }()
	data, err := io.ReadAll(log)
	require.NoError(t, err)
	return string(data)
}

// FollowLog asks for the named container's log of the pod, followed as it
// grows, and hands over the stream. The test reads the request the fake
// clientset recorded, since the request's options are what the adapter
// decides and no state shows them: the fake answers every log read with the
// same text, and the real API server of the integration tests has no kubelet
// to serve a log. That text ends in no line break, so the follow is followed
// by a read of the log's end.
func TestFollowLogFollowsTheNamedContainer(t *testing.T) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "job-1-x", Namespace: "continuo-jobs", Labels: map[string]string{"job-name": "job-1"}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "dbt-job"}}}}
	jobs, cs := newJobs(t, pod)
	cs.ClearActions()
	log, err := jobs.FollowLog(context.Background(), "job-1-x", "dbt-job")
	require.NoError(t, err)
	data, err := io.ReadAll(log)
	require.NoError(t, err)
	require.NoError(t, log.Close())
	assert.Equal(t, "fake logs", string(data))

	require.Len(t, cs.Actions(), 2)
	entries := int64(2)
	for i, want := range []*corev1.PodLogOptions{{Container: "dbt-job", Follow: true}, {Container: "dbt-job", TailLines: &entries}} {
		got := cs.Actions()[i].(k8stesting.GenericAction)
		assert.Equal(t, "log", got.GetSubresource())
		assert.Equal(t, want, got.GetValue())
	}
}

// A recipe with outputs runs every container of its own as an init
// container and the stage-out step last, as the pod's main container, and
// its Job notes the outputs.
func TestAJobWithOutputsRunsTheStageOutStepLast(t *testing.T) {
	settings := goldenSettings(t)
	r := readGoldenRecipe(t, "dbt-run")
	r.Scratch = append(r.Scratch, "out")
	r.Outputs = []recipe.File{{ID: "manifest", Scratch: "out", Name: "manifest.json", StampName: recipe.StampName{Release: "rel-1", Path: "sales/manifest.json"}},
		{ID: "extras", Scratch: "out", Name: "extras.json", Optional: true}}
	require.NoError(t, r.Check())

	job := k8sjobs.JobOf(settings, r, "a-1", 7, goldenNow)
	spec := job.Spec.Template.Spec
	names := []string{}
	for _, c := range spec.InitContainers {
		names = append(names, c.Name)
	}
	assert.Equal(t, []string{"mask-setup", "stage-in", "dbt-job"}, names, "the recipe's main container runs as the last init container")
	require.Len(t, spec.Containers, 1)
	out := spec.Containers[0]
	assert.Equal(t, "stage-out", out.Name)
	assert.Equal(t, []string{"worker", "stage-out"}, out.Command)
	assert.Equal(t, goldenImage, out.Image)
	assert.Equal(t, []corev1.VolumeMount{{Name: "out", MountPath: "/stage/out", ReadOnly: true}}, out.VolumeMounts)
	require.Len(t, out.Env, 1)
	token := settings.Steps.Links.Token(filelink.Link{Job: r.Job.Name, Attempt: "a-1", File: "manifest", Out: true, Expires: goldenNow.Add(r.Job.Lifetime())})
	assert.Contains(t, out.Env[0].Value, `{"file":"manifest","url":"`+goldenFileURL+`/files/`+token+`","path":"/stage/out/manifest.json"}`)
	assert.Contains(t, out.Env[0].Value, `"path":"/stage/out/extras.json","optional":true}`)
	assert.Equal(t, `[{"id":"manifest","stamp_name":{"release":"rel-1","path":"sales/manifest.json"}},`+
		`{"id":"extras","optional":true}]`, job.Annotations["continuo-worker/outputs"], "an output that names no stamp name is noted with none")
}

// The stage-in step runs right after the recipe's mask-setup step, which needs
// no network, so the pod's network usually knows the pod's address by then. It
// runs first in a recipe that starts with another container, and in one whose
// mask-setup step mounts a folder an input is staged into: a container that
// reads an input always finds it, and an input never replaces a program
// mask-setup copied. A recipe with no input gets no stage-in step.
func TestTheStageInStepRunsRightAfterMaskSetupAndElseFirst(t *testing.T) {
	names := func(r recipe.Recipe) []string {
		spec := k8sjobs.JobOf(goldenSettings(t), r, "a-1", 7, goldenNow).Spec.Template.Spec
		var out []string
		for _, c := range slices.Concat(spec.InitContainers, spec.Containers) {
			out = append(out, c.Name)
		}
		return out
	}
	assert.Equal(t, []string{"mask-setup", "stage-in", "dependents-check", "dbt-job"}, names(readGoldenRecipe(t, "seed-build")))

	r := readGoldenRecipe(t, "seed-build")
	r.Containers = r.Containers[1:]
	assert.Equal(t, []string{"stage-in", "dependents-check", "dbt-job"}, names(r), "no mask-setup step")

	r = readGoldenRecipe(t, "seed-build")
	r.Containers[0], r.Containers[1] = r.Containers[1], r.Containers[0]
	assert.Equal(t, []string{"stage-in", "dependents-check", "mask-setup", "dbt-job"}, names(r), "mask-setup is not the first container")

	r = readGoldenRecipe(t, "seed-build")
	r.Containers[0].Mounts = append(r.Containers[0].Mounts, recipe.Mount{Scratch: r.Inputs[0].Scratch, Path: "/inputs", ReadOnly: true})
	assert.Equal(t, []string{"stage-in", "mask-setup", "dependents-check", "dbt-job"}, names(r), "mask-setup mounts the folder of an input")

	r = readGoldenRecipe(t, "seed-build")
	r.Inputs = append(r.Inputs, recipe.File{ID: "program", Scratch: r.Containers[0].Mounts[0].Scratch, Name: "mask"})
	assert.Equal(t, []string{"stage-in", "mask-setup", "dependents-check", "dbt-job"}, names(r), "an input goes into the folder mask-setup writes")

	r = readGoldenRecipe(t, "seed-build")
	r.Inputs = nil
	assert.Equal(t, []string{"mask-setup", "dependents-check", "dbt-job"}, names(r), "no input")
}

// The pod of an attempt that follows a memory kill requests and may use twice
// the memory in the recipe's own containers, with the same CPU; continuo's own
// steps are as in every pod.
func TestAMemoryKillDoublesTheMemoryOfTheNextJobsOwnContainers(t *testing.T) {
	settings := goldenSettings(t)
	settings.Sizes = jobsize.Defaults().UpTo(pkgmodel.JobAmounts{MemoryBytes: 8 << 30})
	sizes := func(kills int32) map[string]string {
		r := readGoldenRecipe(t, "seed-dependents-check")
		r.Job.MemoryKills = kills
		spec := k8sjobs.JobOf(settings, r, "a-1", 7, goldenNow).Spec.Template.Spec
		out := map[string]string{}
		for _, c := range slices.Concat(spec.InitContainers, spec.Containers) {
			out[c.Name] = fmt.Sprintf("cpu %s memory %s of %s", c.Resources.Requests.Cpu(), c.Resources.Requests.Memory(), c.Resources.Limits.Memory())
		}
		return out
	}
	const step = "cpu 10m memory 32Mi of 256Mi"
	assert.Equal(t, map[string]string{"mask-setup": step, "stage-in": step,
		"dependents-check": "cpu 250m memory 256Mi of 1Gi", "dbt-job": "cpu 250m memory 256Mi of 1Gi"}, sizes(0))
	assert.Equal(t, map[string]string{"mask-setup": step, "stage-in": step,
		"dependents-check": "cpu 250m memory 512Mi of 2Gi", "dbt-job": "cpu 250m memory 512Mi of 2Gi"}, sizes(1))
}

// The link of an input a container with a Secret reads names the stamp the
// input must match before the worker serves it; in a Job that runs a fix's
// code it names none. The Job notes each input and whether it is optional, so a
// worker that restarts still knows which refused input refuses the recipe.
func TestTheLinkOfAnInputASecretContainerReadsNamesItsStamp(t *testing.T) {
	settings := goldenSettings(t)
	r := readGoldenRecipe(t, "dbt-run")
	name := recipe.StampName{Path: "sales/parse-cache/sha256-4be1/partial_parse.msgpack"}
	r.Inputs[0].StampName = name
	for fix, want := range map[bool]filelink.Link{
		false: {Stamped: true, StampName: name},
		true:  {},
	} {
		r.Job.Fix = fix
		job := k8sjobs.JobOf(settings, r, "a-1", 7, goldenNow)
		stageIn := job.Spec.Template.Spec.InitContainers[1]
		require.Equal(t, "stage-in", stageIn.Name)
		token := settings.Steps.Links.Token(filelink.Link{Job: r.Job.Name, Attempt: "a-1", File: "parse-cache",
			CacheKey: r.Inputs[0].CacheKey, Expires: goldenNow.Add(r.Job.Lifetime()), Stamped: want.Stamped, StampName: want.StampName})
		assert.Contains(t, stageIn.Env[0].Value, `/files/`+token+`"`, "fix=%v", fix)
		assert.Equal(t, `[{"id":"parse-cache","optional":true}]`, job.Annotations["continuo-worker/inputs"])
	}
}

// A restarted worker reads back from the Job's notes each input, whether it is
// optional, and each output with its stamp name, when it names one, and
// whether it is an archive.
func TestTheNotesOfAJobsFilesAreReadBack(t *testing.T) {
	settings := goldenSettings(t)
	r := readGoldenRecipe(t, "dbt-run")
	r.Scratch = append(r.Scratch, "out")
	out := recipe.File{ID: "compiled-code", Scratch: "out", Name: "compiled-code.tar", Archive: true,
		StampName: recipe.StampName{Release: "rel-1", Path: "sales/compiled"}}
	r.Outputs = []recipe.File{out, {ID: "compile-extras", Scratch: "out", Name: "compile-extras.json"}}
	jobs, _ := newJobs(t, k8sjobs.JobOf(settings, r, "a-1", 7, goldenNow))
	held, err := jobs.List(context.Background())
	require.NoError(t, err)
	require.Len(t, held, 1)
	assert.Equal(t, []recipe.File{{ID: "parse-cache", Optional: true}}, held[0].Inputs)
	assert.Equal(t, []recipe.File{{ID: "compiled-code", Archive: true, StampName: out.StampName}, {ID: "compile-extras"}}, held[0].Outputs)
}

// limited is a container of the name that may use memory.
func limited(name, memory string) corev1.Container {
	return corev1.Container{Name: name, Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(memory)}}}
}

// In the pod of a recipe with outputs, the recipe's main container, the last
// init container, is read as the pod's main container, and the stage-out
// step on its own.
func TestObserveReadsTheRecipesMainContainerBeforeTheStageOutStep(t *testing.T) {
	started := metav1.NewTime(time.Date(2026, 12, 9, 10, 2, 9, 0, time.UTC))
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "job-1-x", Namespace: "continuo-jobs", Labels: map[string]string{"job-name": "job-1"}},
		Spec: corev1.PodSpec{InitContainers: []corev1.Container{limited("stage-in", "256Mi"), limited("compile", "2Gi")},
			Containers: []corev1.Container{limited("stage-out", "128Mi")}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning,
			InitContainerStatuses: []corev1.ContainerStatus{
				{Name: "stage-in", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{StartedAt: started, FinishedAt: started}}},
				{Name: "compile", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, StartedAt: started, FinishedAt: started}}}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "stage-out", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: started}}}}}}
	jobs, _ := newJobs(t, pod)
	o, err := jobs.Observe(context.Background(), "job-1")
	require.NoError(t, err)
	require.Len(t, o.Pods, 1)
	p := o.Pods[0]
	assert.Equal(t, "compile", p.Main.Name)
	assert.True(t, p.Main.Terminated)
	require.Len(t, p.Inits, 1)
	assert.Equal(t, "stage-in", p.Inits[0].Name)
	require.NotNil(t, p.StageOut)
	assert.Equal(t, started.Time, *p.StageOut.StartedAt)
	assert.Equal(t, []string{"256Mi", "2Gi", "128Mi"}, []string{p.Inits[0].MemoryLimit, p.Main.MemoryLimit, p.StageOut.MemoryLimit})
	assert.True(t, o.StageOutRan())
	assert.True(t, o.Decided(), "the recipe's main container ended: a stop no longer changes the attempt's end")
	assert.False(t, o.Ended(), "the attempt ends once the stage-out step finished too")
}

// The pods that may use a Job's links are its pods that are running or about
// to: a finished pod's address may already belong to another pod, and a pod
// of another Job never counts.
func TestPodAddressesNameTheJobsUnfinishedPods(t *testing.T) {
	pod := func(name, job, ip string, phase corev1.PodPhase) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "continuo-jobs", Labels: map[string]string{"job-name": job}},
			Status: corev1.PodStatus{Phase: phase, PodIP: ip, PodIPs: []corev1.PodIP{{IP: ip}}}}
	}
	jobs, _ := newJobs(t, pod("x-1", "job-x", "10.244.0.17", corev1.PodRunning),
		pod("x-0", "job-x", "10.244.0.9", corev1.PodFailed),
		pod("y-1", "job-y", "10.244.0.18", corev1.PodPending))
	got, err := jobs.PodAddresses(context.Background(), "job-x")
	require.NoError(t, err)
	assert.Equal(t, []string{"10.244.0.17"}, got)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, jobs.Watch(ctx))
	got, err = jobs.PodAddresses(context.Background(), "job-y")
	require.NoError(t, err)
	assert.Equal(t, []string{"10.244.0.18"}, got, "read from the watch's copy once it runs")
	got, err = jobs.PodAddresses(context.Background(), "job-z")
	require.NoError(t, err)
	assert.Empty(t, got)
}
