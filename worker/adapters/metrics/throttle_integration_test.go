//go:build integration

package metrics

import (
	"context"
	"os"
	"regexp"
	"strconv"
	"testing"

	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/carolsimone/continuo/worker/adapters/internal/apiservertest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// TestMain stops the API server once the package's tests end.
func TestMain(m *testing.M) { os.Exit(runTests(m)) }

func runTests(m *testing.M) int {
	defer apiservertest.Stop()
	return m.Run()
}

// A Kubernetes client of 1 request a second with a burst of 1 makes its
// second and third requests wait about a second each, and the worker's
// metrics record each of the three waits under GET, as client-go reports
// them to the hook RecordKubernetesClientWaits registers, against the real
// API server. The hook is registered once the test's namespace is set up, so
// it hears the test's client alone.
func TestEachWaitOfARealClientIsRecorded(t *testing.T) {
	ns := apiservertest.Namespace("metrics")
	cfg := apiservertest.WorkerConfig(t, ns, nil, nil, nil)
	cfg.QPS, cfg.Burst = 1, 1
	clientset, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	reg := pkgmetrics.New("worker")
	m := New(reg)
	m.RecordKubernetesClientWaits()

	for range 3 {
		_, err := clientset.BatchV1().Jobs(ns).List(context.Background(), metav1.ListOptions{})
		require.NoError(t, err)
	}

	body := scrape(reg)
	count := regexp.MustCompile(`continuo_worker_kubernetes_api_throttle_seconds_count\{component="worker",verb="GET"\} (\d+)\n`).FindStringSubmatch(body)
	require.NotNil(t, count, "no GET waits recorded:\n%s", body)
	assert.Equal(t, "3", count[1], "each of the three GETs is recorded")
	halfSecond := regexp.MustCompile(`continuo_worker_kubernetes_api_throttle_seconds_bucket\{component="worker",verb="GET",le="0.5"\} (\d+)\n`).FindStringSubmatch(body)
	require.NotNil(t, halfSecond)
	quick, err := strconv.Atoi(halfSecond[1])
	require.NoError(t, err)
	assert.Less(t, quick, 3, "at least one GET waited over 0.5 s for the limit of 1 a second")
}
