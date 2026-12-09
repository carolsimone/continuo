package k8s

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestProbeJob_RunsTheProbeOpOnTheOutsideViews(t *testing.T) {
	t.Setenv("VALIDATION_IMAGE", "ghcr.io/carolsimone/continuo-python-runtime-trino:v0.18.0")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "continuo-warehouse-validation")
	job, err := probeJob(ports.ProbeRequest{JobName: "finance-analytics-seed-fx-rates-eur-6f1c-0", NodeID: "analytics.seed_fx_rates_eur",
		Views: []string{"bi.fx_rates_report"}}, "default")
	require.NoError(t, err)
	assert.Equal(t, "continuo-probe", job.Labels["app"])
	assert.Equal(t, int64(30), *job.Spec.ActiveDeadlineSeconds, "under the observer's 40 s probe timeout, so the log can still be read")
	assert.Equal(t, int32(120), *job.Spec.TTLSecondsAfterFinished)
	require.Len(t, job.Spec.Template.Spec.Containers, 1)
	assert.Equal(t, "probe-views", job.Spec.Template.Spec.Containers[0].Name)
	env := job.Spec.Template.Spec.Containers[0].Env
	assert.Subset(t, env, []corev1.EnvVar{
		{Name: "VALIDATION_OP", Value: "probe_views"}, {Name: "PROBE_VIEWS", Value: `["bi.fx_rates_report"]`},
		{Name: "NODE_ID", Value: "analytics.seed_fx_rates_eur"}})
	for _, e := range env {
		assert.False(t, strings.HasPrefix(e.Name, "DEPENDENTS_CHECK_"), "probe_views reads only PROBE_VIEWS and NODE_ID: %s", e.Name)
	}
	assert.LessOrEqual(t, len(probeJobName(strings.Repeat("x", 63))), 52)
	assert.Equal(t, probeJobName("a"), probeJobName("a"))
}

func TestProbeJobName_KeepsTwoLongParentsApart(t *testing.T) {
	head := strings.Repeat("x", 60)
	a, b := probeJobName(head+"-0"), probeJobName(head+"-1")
	assert.NotEqual(t, a, b)
	assert.LessOrEqual(t, len(a), 52)
	assert.True(t, strings.HasPrefix(probeJobName("Fin_Seed"), "probe-fin-seed"))
}

func TestProbeJob_RefusesAMissingImage(t *testing.T) {
	t.Setenv("VALIDATION_IMAGE", "")
	_, err := probeJob(ports.ProbeRequest{JobName: "j", NodeID: "a.b", Views: []string{"bi.v"}}, "default")
	require.Error(t, err)
}

// The Job watch selects JobSelector; a probe Job and its pods must not match
// it, or the observer would take the probe for an attempt.
func TestProbeJob_IsInvisibleToTheJobWatch(t *testing.T) {
	t.Setenv("VALIDATION_IMAGE", "ghcr.io/x/runtime:v1")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh")
	sel, err := labels.Parse(JobSelector)
	require.NoError(t, err)
	job, err := probeJob(ports.ProbeRequest{JobName: "j", NodeID: "a.b", Views: []string{"bi.v"}}, "default")
	require.NoError(t, err)
	assert.False(t, sel.Matches(labels.Set(job.Labels)))
	assert.False(t, sel.Matches(labels.Set(job.Spec.Template.Labels)))
}

func probeTestProber(t *testing.T, cs *fake.Clientset) ports.ViewProber {
	t.Helper()
	t.Setenv("VALIDATION_IMAGE", "ghcr.io/x/runtime:v1")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	c := &K8sClient{logger: logger}
	c.setClientsetForTest(cs)
	return NewViewProber(c, "ns", logger)
}

var probeReq = ports.ProbeRequest{JobName: "seed-job-0", NodeID: "analytics.seed", Views: []string{"bi.v"}}

// generatingClientset is a fake clientset that names a Job created with
// generateName as the API server does: the prefix and a suffix of its own.
func generatingClientset() *fake.Clientset {
	cs := fake.NewSimpleClientset()
	var n atomic.Int32
	cs.PrependReactor("create", "jobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
		job := action.(k8stesting.CreateAction).GetObject().(*batchv1.Job)
		if job.Name == "" && job.GenerateName != "" {
			job.Name = fmt.Sprintf("%s%05d", job.GenerateName, n.Add(1))
		}
		return false, nil, nil
	})
	return cs
}

// probeJobs returns the names of the probe Jobs of probeReq that exist.
func probeJobs(t *testing.T, cs *fake.Clientset) []string {
	t.Helper()
	list, err := cs.BatchV1().Jobs("ns").List(context.Background(), metav1.ListOptions{})
	require.NoError(t, err)
	var names []string
	for _, j := range list.Items {
		if strings.HasPrefix(j.Name, probeJobName(probeReq.JobName)+"-") {
			names = append(names, j.Name)
		}
	}
	return names
}

// awaitProbeJobs waits until n probe Jobs of probeReq exist and returns
// their names.
func awaitProbeJobs(t *testing.T, cs *fake.Clientset, n int) []string {
	t.Helper()
	var names []string
	require.Eventually(t, func() bool { names = probeJobs(t, cs); return len(names) == n }, 5*time.Second, 5*time.Millisecond)
	return names
}

// complete gives the Job of that name its pod and marks it complete.
func complete(t *testing.T, cs *fake.Clientset, name string) {
	t.Helper()
	ctx := context.Background()
	_, err := cs.CoreV1().Pods("ns").Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name + "-pod", Namespace: "ns", Labels: map[string]string{"job-name": name}}}, metav1.CreateOptions{})
	require.NoError(t, err)
	job, err := cs.BatchV1().Jobs("ns").Get(ctx, name, metav1.GetOptions{})
	require.NoError(t, err)
	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	_, err = cs.BatchV1().Jobs("ns").UpdateStatus(ctx, job, metav1.UpdateOptions{})
	require.NoError(t, err)
}

func TestViewProber_ReturnsThePodLogOfTheFinishedJobAndDeletesIt(t *testing.T) {
	cs := generatingClientset()
	prober := probeTestProber(t, cs)
	go func() { complete(t, cs, awaitProbeJobs(t, cs, 1)[0]) }()
	// A helper that fails in its goroutine leaves the Job unfinished; the
	// deadline ends the probe then, so the test fails instead of hanging.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	log, err := prober.ProbeViews(ctx, probeReq)

	require.NoError(t, err)
	assert.Equal(t, "fake logs", log, "the fake clientset serves this body for every pod log")
	assert.Empty(t, probeJobs(t, cs), "the probe Job is deleted once its log is read")
}

func TestViewProber_ReturnsAnErrorWhenTheContextEndsBeforeTheJobDoes(t *testing.T) {
	cs := generatingClientset()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	_, err := probeTestProber(t, cs).ProbeViews(ctx, probeReq)

	require.Error(t, err)
	assert.True(t, errors.Is(err, context.DeadlineExceeded), "got %v", err)
	assert.Empty(t, probeJobs(t, cs), "an unfinished probe Job is deleted too")
}

// Two probes of one attempt, such as the probes of one exit record handled
// on a worker's old connection and on its new one, each run a Job of their
// own: the first ending, and deleting its Job, never ends the second.
func TestViewProber_TwoProbesOfOneAttemptEachOwnTheirJob(t *testing.T) {
	cs := generatingClientset()
	prober := probeTestProber(t, cs)
	firstCtx, cancelFirst := context.WithCancel(context.Background())
	firstDone := make(chan error, 1)
	go func() { _, err := prober.ProbeViews(firstCtx, probeReq); firstDone <- err }()
	first := awaitProbeJobs(t, cs, 1)[0]

	secondDone := make(chan error, 1)
	var secondLog string
	secondCtx, cancelSecond := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelSecond()
	go func() {
		var err error
		secondLog, err = prober.ProbeViews(secondCtx, probeReq)
		secondDone <- err
	}()
	names := awaitProbeJobs(t, cs, 2)
	cancelFirst()
	require.Error(t, <-firstDone)
	second := names[0]
	if second == first {
		second = names[1]
	}
	assert.Equal(t, []string{second}, probeJobs(t, cs), "the first probe deleted only its own Job")
	complete(t, cs, second)

	require.NoError(t, <-secondDone)
	assert.Equal(t, "fake logs", secondLog)
}
