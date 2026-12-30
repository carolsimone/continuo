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

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/adapters/internal/apiservertest"
	"github.com/carolsimone/continuo/worker/adapters/k8ssettings"
	"github.com/carolsimone/continuo/worker/service/ports/settingstest"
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

func (s source) Write(t testing.TB, k settingstest.Keys) {
	data := map[string]string{"other": "kept"}
	for key, value := range map[string]string{k8ssettings.PausedKey: k.Paused, k8ssettings.MaxJobSizeKey: k.MaxJobSize} {
		if value != "" {
			data[key] = value
		}
	}
	s.put(t, data)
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
func newSource(t *testing.T) source {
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

// The adapter keeps the contract of ports.Settings against a real API server,
// as the worker's ServiceAccount under the chart's Role, which lets it read
// and watch its settings ConfigMap by name.
func TestTheAdapterKeepsTheSettingsContract(t *testing.T) {
	settingstest.RunContract(t, func(t *testing.T) settingstest.Source { return newSource(t) })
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
	s.Write(t, settingstest.Keys{Paused: "false"})
	require.Eventually(t, func() bool { return strings.Contains(logs.String(), "The worker is not paused; it takes Runs again") },
		10*time.Second, 20*time.Millisecond, "the ConfigMap that arrived with the pause off was never logged")
}

// A worker that starts reads its settings before Watch returns, so it judges no
// Run before it knows them; one that is paused logs that it takes no new Run.
func TestAWorkerThatStartsReadsItsSettingsBeforeWatchReturns(t *testing.T) {
	ns := apiservertest.Namespace("settings")
	cfg := apiservertest.WorkerConfig(t, ns, map[string]string{"continuo.worker.settingsConfigMapName": configMap}, nil, nil)
	client, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	_, err = apiservertest.Admin(t).CoreV1().ConfigMaps(ns).Create(context.Background(),
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: configMap}, Data: map[string]string{k8ssettings.PausedKey: "true",
			k8ssettings.MaxJobSizeKey: `{"default":{"cpu":"2","memory":"2Gi"},"projects":{"ml":{"memory":"64Gi"}}}`}},
		metav1.CreateOptions{})
	require.NoError(t, err)
	logs := &logLines{}
	w := k8ssettings.New(client, ns, configMap, slog.New(slog.NewTextHandler(logs, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	require.NoError(t, w.Watch(ctx))

	got := w.Current()
	require.EqualError(t, got.PauseProblem, "paused by the customer (the key paused of ConfigMap worker-settings is true)")
	require.NoError(t, got.MaxJobSizeProblem)
	assert.Equal(t, pkgmodel.MaxJobSizes{Default: pkgmodel.JobAmounts{CPUMillicores: 2000, MemoryBytes: 2 << 30},
		Projects: map[string]pkgmodel.JobAmounts{"ml": {MemoryBytes: 64 << 30}}}, got.MaxJobSizes)
	assert.Equal(t, 1, strings.Count(logs.String(), "The worker takes no new Run"), "the pause is logged once")
}

// A pause written under the ConfigMap's binaryData pauses the worker too, as
// the API server delivers it to the watch.
func TestAPauseUnderBinaryDataPausesTheWorker(t *testing.T) {
	s := newSource(t)
	_, err := s.admin.CoreV1().ConfigMaps(s.ns).Create(context.Background(), &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: configMap},
		BinaryData: map[string][]byte{k8ssettings.PausedKey: []byte("true")}}, metav1.CreateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		err := s.Current().PauseProblem
		return err != nil && err.Error() == "paused by the customer (the key paused of ConfigMap worker-settings is true)"
	}, 10*time.Second, 20*time.Millisecond, "the pause under binaryData never paused the worker")
}

// A maximum that cannot be read leaves the pause switch as it is: the worker is
// not paused, and says which key is wrong.
func TestAnUnreadableMaximumIsNoPause(t *testing.T) {
	s := newSource(t)
	s.Write(t, settingstest.Keys{Paused: "false", MaxJobSize: `{"default":{"cpu":"4","memory":"lots"},"projects":{}}`})
	require.Eventually(t, func() bool { return s.Current().PauseProblem == nil }, 10*time.Second, 20*time.Millisecond, "the ConfigMap never arrived")
	require.EqualError(t, s.Current().MaxJobSizeProblem, `the worker cannot tell the maximum Job size (the key maxJobSize of ConfigMap worker-settings): `+
		`default.memory "lots" is no whole number of Ki, Mi, Gi, Ti, k, M, G or T up to 64Ti, such as 512Mi`)
}
