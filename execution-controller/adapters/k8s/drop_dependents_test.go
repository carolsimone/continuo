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

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/validationresult"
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

func TestDropJob_RunsTheDropOpOnTheAcknowledgedObjects(t *testing.T) {
	t.Setenv("VALIDATION_IMAGE", "ghcr.io/carolsimone/continuo-python-runtime-trino:v0.18.0")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "continuo-warehouse-validation")
	job, err := dropJob(ports.DropRequest{JobName: "finance-analytics-seed-fx-rates-eur-6f1c-0",
		DependentsDrop: model.DependentsDrop{Schema: "analytics", Table: "seed_fx_rates_eur", Objects: []string{"bi.fx_rates_report"}}}, "default")
	require.NoError(t, err)
	assert.Equal(t, "continuo-dependents-drop", job.Labels["app"])
	assert.Equal(t, int64(30), *job.Spec.ActiveDeadlineSeconds, "10 s under the 40 s the drop may take, so the log can still be read")
	assert.Equal(t, 40*time.Second, ports.DropTimeout)
	assert.Equal(t, int32(120), *job.Spec.TTLSecondsAfterFinished)
	assert.Equal(t, int32(0), *job.Spec.BackoffLimit, "a drop that failed is never run again by Kubernetes")
	require.Len(t, job.Spec.Template.Spec.Containers, 1)
	assert.Equal(t, "drop-dependents", job.Spec.Template.Spec.Containers[0].Name)
	env := job.Spec.Template.Spec.Containers[0].Env
	assert.ElementsMatch(t, []corev1.EnvVar{
		{Name: "VALIDATION_OP", Value: "drop_dependents"}, {Name: "PROD_SCHEMA", Value: "analytics"},
		{Name: "TABLE_NAME", Value: "seed_fx_rates_eur"}, {Name: "DROP_DEPENDENTS_OBJECTS", Value: `["bi.fx_rates_report"]`},
		{Name: "NODE_ID", Value: "analytics.seed_fx_rates_eur"}}, env)
	assert.Equal(t, "continuo-warehouse-validation", job.Spec.Template.Spec.Containers[0].EnvFrom[0].SecretRef.Name)
	assert.LessOrEqual(t, len(dropJobName(strings.Repeat("x", 63))), 52)
	assert.Equal(t, dropJobName("a"), dropJobName("a"))
}

func TestDropJobName_KeepsTwoLongParentsApart(t *testing.T) {
	head := strings.Repeat("x", 60)
	a, b := dropJobName(head+"-0"), dropJobName(head+"-1")
	assert.NotEqual(t, a, b)
	assert.LessOrEqual(t, len(a), 52)
	assert.True(t, strings.HasPrefix(dropJobName("Fin_Seed"), "drop-fin-seed"))
}

func TestDropJob_RefusesAMissingImage(t *testing.T) {
	t.Setenv("VALIDATION_IMAGE", "")
	_, err := dropJob(ports.DropRequest{JobName: "j", DependentsDrop: model.DependentsDrop{Schema: "a", Table: "b", Objects: []string{"bi.v"}}}, "default")
	require.Error(t, err)
	assert.ErrorIs(t, err, events.ErrPermanent, "a missing image fails the attempt for good")
}

// The Job watch selects JobSelector; a drop Job and its pods must not match
// it, or the observer would take the drop for an attempt.
func TestDropJob_IsInvisibleToTheJobWatch(t *testing.T) {
	t.Setenv("VALIDATION_IMAGE", "ghcr.io/x/runtime:v1")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh")
	sel, err := labels.Parse(JobSelector)
	require.NoError(t, err)
	job, err := dropJob(ports.DropRequest{JobName: "j", DependentsDrop: model.DependentsDrop{Schema: "a", Table: "b", Objects: []string{"bi.v"}}}, "default")
	require.NoError(t, err)
	assert.False(t, sel.Matches(labels.Set(job.Labels)))
	assert.False(t, sel.Matches(labels.Set(job.Spec.Template.Labels)))
}

// dropBlock frames body as the result block the drop prints last.
func dropBlock(body string) string {
	return "INFO drop_dependents analytics.seed: dropped bi.v\n" + validationresult.SentinelBegin + "\n" + body + "\n" + validationresult.SentinelEnd + "\n"
}

// The drop's block (continuo-python-runtime 0.16.0 and later) names each
// object it dropped, failed to drop or skipped; a failed drop still reports
// the others.
func TestDropsOf_ReadsWhatTheDropDidToEachObject(t *testing.T) {
	drops, err := dropsOf(dropBlock(`{"schema_version":1,"status":"error","message":"drop_failed: could not drop bi.fx_daily (Access Denied)","failures":1,` +
		`"unique_id":"analytics.seed","reason":"drop_failed","op":"drop_dependents","drop_semantics":"late_binding",` +
		`"dropped":[{"schema":"bi","name":"fx_report","kind":"view","depth":2}],"skipped":["bi.Old_View"],` +
		`"failed":[{"schema":"bi","name":"fx_daily","kind":"view","depth":1,"error":"Access Denied"}]}`))
	require.NoError(t, err)
	assert.Equal(t, []seedreload.Drop{
		{Schema: "bi", Name: "fx_report", Kind: "view", Outcome: pkgmodel.DependentsDropOutcomeDropped},
		{Schema: "bi", Name: "fx_daily", Kind: "view", Outcome: pkgmodel.DependentsDropOutcomeFailed, Error: "Access Denied"},
		{Schema: "bi", Name: "Old_View", Outcome: pkgmodel.DependentsDropOutcomeSkipped},
	}, drops)
}

// A drop that tried no object is an error with the block's message: the
// warehouse was not reached, its listing failed, or the op could not run.
func TestDropsOf_ADropThatTriedNothingIsAnError(t *testing.T) {
	for name, c := range map[string]struct{ log, want string }{
		"unreachable": {dropBlock(`{"schema_version":1,"status":"error","message":"warehouse_unreachable: connection refused","failures":1,` +
			`"unique_id":"analytics.seed","reason":"warehouse_unreachable","op":"drop_dependents","drop_semantics":"late_binding","dropped":[],"skipped":[],"failed":[]}`),
			"warehouse_unreachable: connection refused"},
		"listing failed": {dropBlock(`{"schema_version":1,"status":"error","message":"listing the objects that read analytics.seed failed: boom","failures":1,` +
			`"unique_id":"analytics.seed","op":"drop_dependents","drop_semantics":"late_binding","dropped":[],"skipped":[],"failed":[]}`),
			"listing the objects that read analytics.seed failed: boom"},
		"no block":   {"Traceback (most recent call last):\n", "the drop printed no result"},
		"another op": {dropBlock(`{"schema_version":1,"status":"success","message":"","failures":0,"unique_id":"x","op":"dependents_check","checked":true}`), "the drop printed no drop result"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := dropsOf(c.log)
			require.Error(t, err)
			assert.Equal(t, c.want, err.Error())
		})
	}
}

func dropTestDropper(t *testing.T, cs *fake.Clientset) *dependentsDropper {
	t.Helper()
	t.Setenv("VALIDATION_IMAGE", "ghcr.io/x/runtime:v1")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	c := &K8sClient{logger: logger}
	c.setClientsetForTest(cs)
	return &dependentsDropper{client: c, namespace: "ns", logger: logger}
}

var dropReq = ports.DropRequest{JobName: "seed-job-0", DependentsDrop: model.DependentsDrop{Schema: "analytics", Table: "seed", Objects: []string{"bi.v"}}}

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

// dropJobs returns the names of the drop Jobs of dropReq that exist.
func dropJobs(t *testing.T, cs *fake.Clientset) []string {
	t.Helper()
	list, err := cs.BatchV1().Jobs("ns").List(context.Background(), metav1.ListOptions{})
	require.NoError(t, err)
	var names []string
	for _, j := range list.Items {
		if strings.HasPrefix(j.Name, dropJobName(dropReq.JobName)+"-") {
			names = append(names, j.Name)
		}
	}
	return names
}

// awaitDropJobs waits until n drop Jobs of dropReq exist and returns their
// names.
func awaitDropJobs(t *testing.T, cs *fake.Clientset, n int) []string {
	t.Helper()
	var names []string
	require.Eventually(t, func() bool { names = dropJobs(t, cs); return len(names) == n }, 5*time.Second, 5*time.Millisecond)
	return names
}

// complete gives the Job of that name its pod and marks it complete.
func complete(cs *fake.Clientset, name string) error {
	ctx := context.Background()
	if _, err := cs.CoreV1().Pods("ns").Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name + "-pod", Namespace: "ns", Labels: map[string]string{"job-name": name}}}, metav1.CreateOptions{}); err != nil {
		return err
	}
	job, err := cs.BatchV1().Jobs("ns").Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	_, err = cs.BatchV1().Jobs("ns").UpdateStatus(ctx, job, metav1.UpdateOptions{})
	return err
}

// completeTheFirstDrop waits until a drop Job of dropReq exists and completes
// it; it runs off the test's goroutine, so it reports a failure instead of
// failing the test.
func completeTheFirstDrop(cs *fake.Clientset) error {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		list, err := cs.BatchV1().Jobs("ns").List(context.Background(), metav1.ListOptions{})
		if err != nil {
			return err
		}
		for _, j := range list.Items {
			if strings.HasPrefix(j.Name, dropJobName(dropReq.JobName)+"-") {
				return complete(cs, j.Name)
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	return errors.New("no drop Job was created")
}

func TestDependentsDropper_ReadsThePodLogOfTheFinishedJobAndDeletesIt(t *testing.T) {
	cs := generatingClientset()
	dropper := dropTestDropper(t, cs)
	completed := make(chan error, 1)
	go func() { completed <- completeTheFirstDrop(cs) }()
	// A Job never completed leaves the drop waiting; the deadline ends it
	// then, so the test fails instead of hanging.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	log, err := dropper.run(ctx, dropReq)

	require.NoError(t, <-completed)
	require.NoError(t, err)
	assert.Equal(t, "fake logs", log, "the fake clientset serves this body for every pod log")
	assert.Empty(t, dropJobs(t, cs), "the drop Job is deleted once its log is read")
}

func TestDependentsDropper_ReturnsAnErrorWhenTheContextEndsBeforeTheJobDoes(t *testing.T) {
	cs := generatingClientset()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	_, err := dropTestDropper(t, cs).DropDependents(ctx, dropReq)

	require.Error(t, err)
	assert.True(t, errors.Is(err, context.DeadlineExceeded), "got %v", err)
	assert.Empty(t, dropJobs(t, cs), "an unfinished drop Job is deleted too")
}

// Two drops of one attempt, such as the drops of one exit record handled on
// a worker's old connection and on its new one, each run a Job of their own:
// the first ending, and deleting its Job, never ends the second.
func TestDependentsDropper_TwoDropsOfOneAttemptEachOwnTheirJob(t *testing.T) {
	cs := generatingClientset()
	dropper := dropTestDropper(t, cs)
	firstCtx, cancelFirst := context.WithCancel(context.Background())
	firstDone := make(chan error, 1)
	go func() { _, err := dropper.run(firstCtx, dropReq); firstDone <- err }()
	first := awaitDropJobs(t, cs, 1)[0]

	secondDone := make(chan error, 1)
	var secondLog string
	secondCtx, cancelSecond := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelSecond()
	go func() {
		var err error
		secondLog, err = dropper.run(secondCtx, dropReq)
		secondDone <- err
	}()
	names := awaitDropJobs(t, cs, 2)
	cancelFirst()
	require.Error(t, <-firstDone)
	second := names[0]
	if second == first {
		second = names[1]
	}
	assert.Equal(t, []string{second}, dropJobs(t, cs), "the first drop deleted only its own Job")
	require.NoError(t, complete(cs, second))

	require.NoError(t, <-secondDone)
	assert.Equal(t, "fake logs", secondLog)
}
