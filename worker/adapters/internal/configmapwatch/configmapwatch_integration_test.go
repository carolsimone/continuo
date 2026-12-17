//go:build integration

package configmapwatch_test

import (
	"context"
	"os"
	"sync"
	"testing"

	"github.com/carolsimone/continuo/worker/adapters/internal/apiservertest"
	"github.com/carolsimone/continuo/worker/adapters/internal/configmapwatch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// TestMain stops the API server once the package's tests end.
func TestMain(m *testing.M) { os.Exit(runTests(m)) }

func runTests(m *testing.M) int {
	defer apiservertest.Stop()
	return m.Run()
}

// Watch returns only once its reader has the ConfigMap of the first list, so
// a worker that starts beside a ConfigMap reads it before it takes any Run.
// It watches that one ConfigMap by name, as the worker's ServiceAccount under
// the chart's Role, which allows nothing else.
func TestWatchReturnsOnceTheReaderHasTheConfigMap(t *testing.T) {
	const name = "worker-settings"
	ns := apiservertest.Namespace("watch")
	cfg := apiservertest.WorkerConfig(t, ns, map[string]string{"continuo.worker.settingsConfigMapName": name}, nil, nil)
	client, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	_, err = apiservertest.Admin(t).CoreV1().ConfigMaps(ns).Create(context.Background(),
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name}, Data: map[string]string{"paused": "true"}}, metav1.CreateOptions{})
	require.NoError(t, err)

	var mu sync.Mutex
	var read []*corev1.ConfigMap
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	require.NoError(t, configmapwatch.Watch(ctx, client, ns, name, "settings ConfigMap", configmapwatch.ListWait, func(cm *corev1.ConfigMap) {
		mu.Lock()
		defer mu.Unlock()
		read = append(read, cm)
	}))
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, read, 1, "the reader had the ConfigMap when Watch returned")
	assert.Equal(t, "true", read[0].Data["paused"])
}
