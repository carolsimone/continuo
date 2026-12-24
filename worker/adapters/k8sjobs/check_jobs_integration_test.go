//go:build integration

package k8sjobs_test

import (
	"context"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/adapters/internal/apiservertest"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/service/ports/checkjobstest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// checkCluster is the adapter's check Jobs in a namespace of the test's own,
// with a kubelet the test plays: once a check Job is created, it writes the
// Job's pod, as the Job controller would, and its containers' states, as the
// kubelet would, the way the next Behaviour says.
type checkCluster struct {
	*k8sjobs.Jobs
	settings k8sjobs.Settings
	admin    kubernetes.Interface
	requests *requestLog

	mu   sync.Mutex
	next []checkjobstest.Behaviour
}

var _ checkjobstest.Cluster = (*checkCluster)(nil)

// newCheckCluster returns the adapter as the worker's ServiceAccount under
// the chart's Role, reading a check Job's pod every 100 milliseconds, and
// starts the test's kubelet until the test ends.
func newCheckCluster(t *testing.T) *checkCluster {
	t.Helper()
	settings := k8sjobs.Settings{Namespace: apiservertest.Namespace("checks"), WorkerID: "worker", JobServiceAccount: "continuo-job",
		JobTTL: 30 * time.Minute, Steps: goldenSettings(t).Steps, ScratchSizeLimitBytes: 64 << 20, CheckPoll: 100 * time.Millisecond}
	requests := &requestLog{}
	cfg := apiservertest.WorkerConfig(t, settings.Namespace, nil, []string{settings.JobServiceAccount}, requests.recording)
	worker, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	c := &checkCluster{Jobs: k8sjobs.New(worker, settings), settings: settings, admin: apiservertest.Admin(t), requests: requests}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.kubelet(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return c
}

func (c *checkCluster) Next(_ testing.TB, b checkjobstest.Behaviour) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.next = append(c.next, b)
}

// Leave creates a check Job of the worker as admin, as an earlier worker
// would have left it.
func (c *checkCluster) Leave(t testing.TB, name string) {
	t.Helper()
	job := k8sjobs.CheckJobOf(c.settings, checks.ImagesJob(checks.Images{Worker: "w@sha256:1", ContinuoDbt: "d@sha256:2", Validation: "v@sha256:3"}),
		name, time.Now())
	job.Labels["continuo.dev/kubelet-skips"] = "true"
	_, err := c.admin.BatchV1().Jobs(c.settings.Namespace).Create(context.Background(), job, metav1.CreateOptions{})
	require.NoError(t, err)
}

// Left lists the check Jobs of the worker that are not being deleted: no
// garbage collector runs beside the test API server, so a Job deleted in the
// foreground keeps its deletion timestamp and stays listed.
func (c *checkCluster) Left(t testing.TB) []string {
	t.Helper()
	jobs, err := c.admin.BatchV1().Jobs(c.settings.Namespace).List(context.Background(), metav1.ListOptions{LabelSelector: checks.JobLabel + "=worker"})
	require.NoError(t, err)
	var out []string
	for _, j := range jobs.Items {
		if j.DeletionTimestamp == nil {
			out = append(out, j.Name)
		}
	}
	return out
}

// kubelet writes the pod of every check Job the adapter creates, until ctx
// ends.
func (c *checkCluster) kubelet(ctx context.Context) {
	handled := map[string]bool{}
	for ctx.Err() == nil {
		jobs, err := c.admin.BatchV1().Jobs(c.settings.Namespace).List(ctx, metav1.ListOptions{LabelSelector: checks.JobLabel + "=worker"})
		if err == nil {
			for _, j := range jobs.Items {
				if handled[j.Name] || j.Labels["continuo.dev/kubelet-skips"] == "true" {
					continue
				}
				handled[j.Name] = true
				c.mu.Lock()
				var b checkjobstest.Behaviour
				if len(c.next) > 0 {
					b, c.next = c.next[0], c.next[1:]
				}
				c.mu.Unlock()
				if !b.NoPod {
					c.runPod(ctx, &j, b)
				}
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// runPod creates job's pod and writes its containers' states as b says: an
// init container that cannot start or fails keeps every later container
// waiting, and the pod ends once its main containers ended.
func (c *checkCluster) runPod(ctx context.Context, job *batchv1.Job, b checkjobstest.Behaviour) {
	pod, err := c.admin.CoreV1().Pods(c.settings.Namespace).Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: job.Name + "-x", Labels: maps.Clone(job.Spec.Template.Labels)},
		Spec:       job.Spec.Template.Spec,
	}, metav1.CreateOptions{})
	if err != nil {
		return
	}
	at := metav1.NewTime(time.Now().Truncate(time.Second))
	state := func(e checkjobstest.Ending) corev1.ContainerState {
		if e.Waiting != "" {
			reason, message, _ := strings.Cut(e.Waiting, ": ")
			return corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: message}}
		}
		return corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: e.Exit, Message: e.Message, StartedAt: at, FinishedAt: at}}
	}
	waiting := corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "PodInitializing"}}
	blocked, failed, running := false, false, false
	for _, ic := range pod.Spec.InitContainers {
		s := waiting
		if !blocked {
			e := b.Containers[ic.Name]
			s = state(e)
			blocked = e.Waiting != "" || e.Exit != 0
			failed = failed || e.Exit != 0
		}
		pod.Status.InitContainerStatuses = append(pod.Status.InitContainerStatuses, corev1.ContainerStatus{Name: ic.Name, Image: ic.Image, State: s})
	}
	for _, mc := range pod.Spec.Containers {
		s := waiting
		if !blocked {
			e := b.Containers[mc.Name]
			s = state(e)
			running = running || e.Waiting != ""
			failed = failed || e.Exit != 0
		}
		pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{Name: mc.Name, Image: mc.Image, State: s})
	}
	switch {
	case blocked && failed:
		pod.Status.Phase = corev1.PodFailed
	case blocked || running:
		pod.Status.Phase = corev1.PodPending
	case failed:
		pod.Status.Phase = corev1.PodFailed
	default:
		pod.Status.Phase = corev1.PodSucceeded
	}
	_, _ = c.admin.CoreV1().Pods(c.settings.Namespace).UpdateStatus(ctx, pod, metav1.UpdateOptions{})
}

func TestTheAdapterKeepsTheCheckJobsContract(t *testing.T) {
	checkjobstest.RunContract(t, func(t *testing.T) checkjobstest.Cluster { return newCheckCluster(t) })
}

// A check Job sends the API server its creation, one list of its pod at each
// read, and its deletion: no log is read, since each container leaves the end
// of what it printed as its termination message.
func TestOneCheckJobSendsTheseRequests(t *testing.T) {
	c := newCheckCluster(t)
	_, err := c.RunCheckJob(context.Background(), checks.ImagesJob(checks.Images{Worker: "w@sha256:1", ContinuoDbt: "d@sha256:2", Validation: "v@sha256:3"}))
	require.NoError(t, err)
	got := c.requests.counted()
	assert.Equal(t, 1, got["create jobs"])
	assert.Equal(t, 1, got["delete jobs"])
	assert.GreaterOrEqual(t, got["list pods"], 1)
	assert.Equal(t, []string{"create jobs", "delete jobs", "list pods"}, slices.Sorted(maps.Keys(got)), "no other request")
}

// The API server accepts the network policy check's Job from the worker's
// account under the chart's Role, and the verdict its container leaves as its
// termination message is the check's problem.
func TestTheNetworkPolicyCheckJobIsOneTheAPIServerAccepts(t *testing.T) {
	c := newCheckCluster(t)
	verdict := "a Job pod reached the Kubernetes API server at 10.96.0.1:443: this cluster does not enforce network policies, " +
		"the worker's namespace has no Job network policy, or a destination of the Job network policy holds that address"
	c.Next(t, checkjobstest.Behaviour{Containers: map[string]checkjobstest.Ending{"network": {Exit: 1, Message: verdict + "\n"}}})

	o, err := c.RunCheckJob(context.Background(), checks.NetworkJob(checks.Network{Image: "w@sha256:1",
		FileAddress: "worker.checks.svc:8099", TelemetryAddress: "worker.checks.svc:8101", StatusAddress: "10.244.0.5:8097"}))
	require.NoError(t, err)
	assert.Empty(t, o.Problem, "the Job was created and its pod ran")
	assert.Equal(t, verdict, checks.NetworkProblem(o))
	assert.Empty(t, c.Left(t))
	// The Job and its pod carry the labels of every check Job, the Job
	// network label, which the Job network policy selects as it selects the
	// pod of every Job of the worker, and never the worker's own label, so no
	// attempt's watch sees them.
	jobs, err := c.admin.BatchV1().Jobs(c.settings.Namespace).List(context.Background(), metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, jobs.Items, 1)
	for _, labels := range []map[string]string{jobs.Items[0].Labels, jobs.Items[0].Spec.Template.Labels} {
		assert.Equal(t, "worker", labels[checks.JobLabel])
		assert.Equal(t, "worker", labels[recipe.JobNetworkLabel])
		assert.Equal(t, "dbt-job", labels["app"])
		assert.Equal(t, "network-policy", labels["continuo.dev/check"])
		assert.NotContains(t, labels, recipe.WorkerLabel)
	}
}
