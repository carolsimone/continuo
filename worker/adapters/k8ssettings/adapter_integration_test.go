//go:build integration

package k8ssettings_test

import (
	"context"
	"log/slog"
	"os"
	"testing"

	"github.com/carolsimone/continuo/worker/adapters/internal/apiservertest"
	"github.com/carolsimone/continuo/worker/adapters/k8ssettings"
	"github.com/carolsimone/continuo/worker/service/ports/pausetest"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// TestMain stops the API server once the package's tests end.
func TestMain(m *testing.M) { os.Exit(runTests(m)) }

func runTests(m *testing.M) int {
	defer apiservertest.Stop()
	return m.Run()
}

// configMap is the name of the settings ConfigMap in the tests; the chart's
// Role names it by its helper, which the tests read as this name.
const configMap = "worker-settings"

// source is the adapter, watching as the worker's ServiceAccount under the
// chart's Role, with the admin client that changes its ConfigMap.
type source struct {
	*k8ssettings.Watcher
	admin kubernetes.Interface
	ns    string
}

func (s source) Pause(t testing.TB)   { s.put(t, map[string]string{k8ssettings.PausedKey: "true"}) }
func (s source) Unpause(t testing.TB) { s.put(t, map[string]string{k8ssettings.PausedKey: "false"}) }
func (s source) DropKey(t testing.TB) { s.put(t, map[string]string{"other": "kept"}) }
func (s source) WriteUnreadable(t testing.TB) {
	s.put(t, map[string]string{k8ssettings.PausedKey: "maybe"})
}

func (s source) put(t testing.TB, data map[string]string) {
	t.Helper()
	ctx := context.Background()
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: configMap}, Data: data}
	_, err := s.admin.CoreV1().ConfigMaps(s.ns).Update(ctx, cm, metav1.UpdateOptions{})
	if k8serrors.IsNotFound(err) {
		_, err = s.admin.CoreV1().ConfigMaps(s.ns).Create(ctx, cm, metav1.CreateOptions{})
	}
	require.NoError(t, err)
}

func (s source) Delete(t testing.TB) {
	t.Helper()
	require.NoError(t, s.admin.CoreV1().ConfigMaps(s.ns).Delete(context.Background(), configMap, metav1.DeleteOptions{}))
}

// newSource starts the adapter in a namespace of the test's own, with no
// ConfigMap, as the worker's ServiceAccount bound to the chart's Role: a
// request the Role does not allow fails the test.
func newSource(t *testing.T) pausetest.Source {
	ns := apiservertest.Namespace("settings")
	cfg := apiservertest.WorkerConfig(t, ns, map[string]string{"continuo.worker.settingsConfigMapName": configMap}, nil, nil)
	client, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	w := k8ssettings.New(client, ns, configMap, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	require.NoError(t, w.Watch(ctx))
	return source{Watcher: w, admin: apiservertest.Admin(t), ns: ns}
}

// The adapter keeps the contract of ports.Pause against a real API server,
// as the worker's ServiceAccount under the chart's Role, which lets it read
// and watch its settings ConfigMap by name.
func TestTheAdapterKeepsThePauseContract(t *testing.T) {
	pausetest.RunContract(t, newSource)
}
