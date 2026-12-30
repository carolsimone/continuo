//go:build integration

package k8ssettings_test

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/adapters/internal/apiservertest"
	"github.com/carolsimone/continuo/worker/adapters/k8ssettings"
	"github.com/carolsimone/continuo/worker/service/ports/pausetest"
	"github.com/stretchr/testify/assert"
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
	client kubernetes.Interface
	admin  kubernetes.Interface
	ns     string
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

// get is the ConfigMap as the API server holds it.
func (s source) get(t testing.TB) *corev1.ConfigMap {
	t.Helper()
	cm, err := s.admin.CoreV1().ConfigMaps(s.ns).Get(context.Background(), configMap, metav1.GetOptions{})
	require.NoError(t, err)
	return cm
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
	return source{Watcher: w, client: client, admin: apiservertest.Admin(t), ns: ns}
}

// The adapter keeps the contract of ports.Pause against a real API server,
// as the worker's ServiceAccount under the chart's Role, which lets it read
// and watch its settings ConfigMap by name.
func TestTheAdapterKeepsThePauseContract(t *testing.T) {
	pausetest.RunContract(t, newSource)
}

// logLines is a log the test reads: every line the adapter wrote, as text.
type logLines struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logLines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logLines) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// A worker that starts while its settings ConfigMap is missing logs that it
// takes no new Run and why, and logs that it takes Runs again once the
// ConfigMap appears with the pause off.
func TestAMissingConfigMapAtStartIsLoggedAndItsArrivalToo(t *testing.T) {
	ns := apiservertest.Namespace("settings")
	cfg := apiservertest.WorkerConfig(t, ns, map[string]string{"continuo.worker.settingsConfigMapName": configMap}, nil, nil)
	client, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	logs := &logLines{}
	w := k8ssettings.New(client, ns, configMap, slog.New(slog.NewTextHandler(logs, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	require.NoError(t, w.Watch(ctx))
	assert.Contains(t, logs.String(), "The worker takes no new Run")
	assert.Contains(t, logs.String(), "the ConfigMap is missing")

	s := source{Watcher: w, admin: apiservertest.Admin(t), ns: ns}
	s.Unpause(t)
	require.Eventually(t, func() bool { return strings.Contains(logs.String(), "The worker is not paused; it takes Runs again") },
		10*time.Second, 20*time.Millisecond, "the ConfigMap that arrived with the pause off was never logged")
}

// A worker that starts while its customer has paused it reads the pause
// before Watch returns, so it takes no Run before it read the switch, and
// logs that it takes no new Run.
func TestAWorkerThatStartsPausedReadsThePauseBeforeWatchReturns(t *testing.T) {
	ns := apiservertest.Namespace("settings")
	cfg := apiservertest.WorkerConfig(t, ns, map[string]string{"continuo.worker.settingsConfigMapName": configMap}, nil, nil)
	client, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	_, err = apiservertest.Admin(t).CoreV1().ConfigMaps(ns).Create(context.Background(),
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: configMap}, Data: map[string]string{k8ssettings.PausedKey: "true"}},
		metav1.CreateOptions{})
	require.NoError(t, err)
	logs := &logLines{}
	w := k8ssettings.New(client, ns, configMap, slog.New(slog.NewTextHandler(logs, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	require.NoError(t, w.Watch(ctx))

	require.Error(t, w.Paused(), "the pause is read before Watch returns")
	assert.Equal(t, "paused by the customer (the key paused of ConfigMap worker-settings is true)", w.Paused().Error())
	assert.Equal(t, 1, strings.Count(logs.String(), "The worker takes no new Run"), "the pause is logged once")
}

// A pause written under the ConfigMap's binaryData pauses the worker too, as
// the API server delivers it to the watch.
func TestAPauseUnderBinaryDataPausesTheWorker(t *testing.T) {
	s := newSource(t).(source)
	_, err := s.admin.CoreV1().ConfigMaps(s.ns).Create(context.Background(), &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: configMap},
		BinaryData: map[string][]byte{k8ssettings.PausedKey: []byte("true")}}, metav1.CreateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		err := s.Paused()
		return err != nil && err.Error() == "paused by the customer (the key paused of ConfigMap worker-settings is true)"
	}, 10*time.Second, 20*time.Millisecond, "the pause under binaryData never paused the worker")
}
