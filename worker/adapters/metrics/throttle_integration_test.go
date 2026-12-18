//go:build integration

package metrics

import (
	"context"
	"os"
	"regexp"
	"strconv"
	"sync"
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

// hookedRegistry is the registry of the worker's metrics whose hook client-go
// holds. client-go takes the first registration of a process and ignores every
// later one, so the package registers once and each test reads what its own
// requests added.
var hookedRegistry = sync.OnceValue(func() *pkgmetrics.Registry {
	reg := pkgmetrics.New("worker")
	New(reg).RecordKubernetesClientWaits()
	return reg
})

var (
	getWaits      = regexp.MustCompile(`continuo_worker_kubernetes_api_throttle_seconds_count\{component="worker",verb="GET"\} (\d+)\n`)
	getHalfSecond = regexp.MustCompile(`continuo_worker_kubernetes_api_throttle_seconds_bucket\{component="worker",verb="GET",le="0.5"\} (\d+)\n`)
)

// recorded returns how many GET waits reg holds, and how many of them took at
// most 0.5 s; a series not exported yet holds none.
func recorded(t *testing.T, reg *pkgmetrics.Registry) (all, quick int) {
	t.Helper()
	body := scrape(reg)
	read := func(re *regexp.Regexp) int {
		m := re.FindStringSubmatch(body)
		if m == nil {
			return 0
		}
		n, err := strconv.Atoi(m[1])
		require.NoError(t, err)
		return n
	}
	return read(getWaits), read(getHalfSecond)
}

// A Kubernetes client of 1 request a second with a burst of 1 makes its
// second and third requests wait about a second each, and the worker's
// metrics record each of the three waits under GET, as client-go reports
// them to the hook RecordKubernetesClientWaits registers, against the real
// API server. The counts are read right before and after the three requests,
// once the test's namespace is set up, so they hold the test's client alone.
func TestEachWaitOfARealClientIsRecorded(t *testing.T) {
	ns := apiservertest.Namespace("metrics")
	cfg := apiservertest.WorkerConfig(t, ns, nil, nil, nil)
	cfg.QPS, cfg.Burst = 1, 1
	clientset, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	reg := hookedRegistry()
	allBefore, quickBefore := recorded(t, reg)

	for range 3 {
		_, err := clientset.BatchV1().Jobs(ns).List(context.Background(), metav1.ListOptions{})
		require.NoError(t, err)
	}

	all, quick := recorded(t, reg)
	assert.Equal(t, 3, all-allBefore, "each of the three GETs is recorded")
	assert.Less(t, quick-quickBefore, 3, "at least one GET waited over 0.5 s for the limit of 1 a second")
}
