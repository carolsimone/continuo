//go:build integration

package telemetryport_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/adapters/clusterkeys"
	"github.com/carolsimone/continuo/worker/adapters/internal/apiservertest"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	workermetrics "github.com/carolsimone/continuo/worker/adapters/metrics"
	"github.com/carolsimone/continuo/worker/adapters/telemetryport"
	"github.com/carolsimone/continuo/worker/service/telemetrysends"
)

const jobAccount = "continuo-job"

// TestMain stops the API server once the package's tests end.
func TestMain(m *testing.M) { os.Exit(runTests(m)) }

func runTests(m *testing.M) int {
	defer apiservertest.Stop()
	return m.Run()
}

// newClusterRig returns the telemetry port of a worker in a namespace of its own
// of a real API server. The worker reads the keys and watches its Jobs as its own
// ServiceAccount, under the chart's Role, so a page or an object it may not read
// fails the test.
func newClusterRig(t *testing.T) (*rig, kubernetes.Interface, string) {
	t.Helper()
	ns := apiservertest.Namespace("telemetry-port")
	worker, err := kubernetes.NewForConfig(apiservertest.WorkerConfig(t, ns, nil, []string{jobAccount}, nil))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	r := &rig{metrics: pkgmetrics.New("worker"), logs: &logs{}}
	logger := slog.New(slog.NewTextHandler(r.logs, nil))
	jobs := k8sjobs.New(worker, k8sjobs.Settings{Namespace: ns, WorkerID: "worker"})
	require.NoError(t, jobs.Watch(ctx))
	r.service = telemetrysends.New(telemetrysends.Config{}, clusterkeys.New(worker), jobs, workermetrics.New(r.metrics), logger)
	ended := make(chan struct{})
	go func() { defer close(ended); r.service.Run(ctx) }()
	server := httptest.NewServer(telemetryport.Handler(r.service, logger))
	r.url = server.URL
	t.Cleanup(func() { server.Close(); cancel(); within(t, ended, "the service never ended") })
	return r, apiservertest.Admin(t), ns
}

var jobPodSpec = corev1.PodSpec{ServiceAccountName: jobAccount, RestartPolicy: corev1.RestartPolicyNever,
	Containers: []corev1.Container{{Name: "main", Image: "registry.k8s.io/pause:3.10"}}}

// addJob creates the worker's Job of the name and returns it as the controller
// of its pods. No Job controller runs beside the test API server, so the test
// writes a Job's pods too (runPod).
func addJob(t *testing.T, admin kubernetes.Interface, ns, name string) metav1.OwnerReference {
	t.Helper()
	labels := map[string]string{recipe.WorkerLabel: "worker"}
	job, err := admin.BatchV1().Jobs(ns).Create(context.Background(), &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels, Annotations: map[string]string{"continuo-worker/attempt": "a-1"}},
		Spec:       batchv1.JobSpec{Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: jobPodSpec}}}, metav1.CreateOptions{})
	require.NoError(t, err)
	return jobAsController(name, string(job.UID))
}

// runPod creates the running pod of the name with the labels the pods of the
// worker's Job job-1 have, and with the owners given.
func runPod(t *testing.T, admin kubernetes.Interface, ns, name string, owners ...metav1.OwnerReference) *corev1.Pod {
	t.Helper()
	ctx := context.Background()
	labels := map[string]string{recipe.WorkerLabel: "worker", "job-name": "job-1"}
	pod, err := admin.CoreV1().Pods(ns).Create(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels, OwnerReferences: owners}, Spec: jobPodSpec}, metav1.CreateOptions{})
	require.NoError(t, err)
	pod.Status.Phase = corev1.PodRunning
	pod, err = admin.CoreV1().Pods(ns).UpdateStatus(ctx, pod, metav1.UpdateOptions{})
	require.NoError(t, err)
	return pod
}

func (r *rig) sendToken(t *testing.T, token string) answer {
	t.Helper()
	return r.send(t, nodetelemetry.PortMetricsPath, "Bearer "+token, usage(t))
}

// The port takes a token as Kubernetes itself mints it for a pod of the worker's
// Jobs, and refuses the others Kubernetes mints: they are all signed with the
// same key.
func TestThePortTakesTheTokenKubernetesMintsForALiveJobPodAlone(t *testing.T) {
	r, admin, ns := newClusterRig(t)
	// The worker hears of the pods in the order they were made, so it knows
	// other once it takes what pod sends.
	other := runPod(t, admin, ns, "job-1-stray")
	pod := runPod(t, admin, ns, "job-1-x", addJob(t, admin, ns, "job-1"))
	token := apiservertest.PodToken(t, pod, "continuo-worker")

	require.Eventually(t, func() bool { return r.sendToken(t, token).status == http.StatusOK }, wait, 20*time.Millisecond,
		"the port never took the token of the Job's pod: %s", r.logs)

	a := r.sendToken(t, apiservertest.PodToken(t, pod, "https://kubernetes.default.svc.cluster.local"))
	assert.Equal(t, http.StatusUnauthorized, a.status, "a token for the API server")
	assert.Equal(t, 1, r.refused(t, "other_audience"))

	before := r.refused(t, "no_live_pod")
	a = r.sendToken(t, apiservertest.PodToken(t, other, "continuo-worker"))
	assert.Equal(t, http.StatusForbidden, a.status, "a pod that has no Job as its controller: %s", a.body)
	assert.Equal(t, before+1, r.refused(t, "no_live_pod"))

	now := int64(0)
	require.NoError(t, admin.CoreV1().Pods(ns).Delete(context.Background(), pod.Name, metav1.DeleteOptions{GracePeriodSeconds: &now}))
	require.Eventually(t, func() bool { return r.sendToken(t, token).status == http.StatusForbidden }, wait, 20*time.Millisecond,
		"the port still takes the token of a deleted pod")
	assert.Zero(t, r.refused(t, "unknown_key")+r.refused(t, "keys_unreadable"))
}
