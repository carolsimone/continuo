//go:build integration

package k8spolicy_test

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/adapters/internal/apiservertest"
	"github.com/carolsimone/continuo/worker/adapters/k8spolicy"
	"github.com/carolsimone/continuo/worker/domain/policy"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/policytest"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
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

// configMap is the name of the policy ConfigMap in the tests; the chart's
// Role names it by its helper, which the tests read as this name.
const configMap = "worker-policy"

// source is the adapter, watching as the worker's ServiceAccount under the
// chart's Role, with the admin client that changes its ConfigMap.
type source struct {
	*k8spolicy.Watcher
	admin kubernetes.Interface
	ns    string
}

func (s source) Write(t testing.TB, roles map[string][]policy.Entry) {
	t.Helper()
	type entry struct {
		Image    string     `yaml:"image"`
		Commands [][]string `yaml:"commands"`
	}
	file := map[string]map[string][]entry{"roles": {}}
	for role, entries := range roles {
		for _, e := range entries {
			file["roles"][role] = append(file["roles"][role], entry{Image: e.Image, Commands: e.Commands})
		}
	}
	raw, err := yaml.Marshal(file)
	require.NoError(t, err)
	s.put(t, string(raw))
}

func (s source) WriteUnreadable(t testing.TB) { s.put(t, "roles: [") }

func (s source) put(t testing.TB, file string) {
	t.Helper()
	ctx := context.Background()
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: configMap}, Data: map[string]string{k8spolicy.Key: file}}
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
func newSource(t *testing.T) policytest.Source {
	ns := apiservertest.Namespace("policy")
	cfg := apiservertest.WorkerConfig(t, ns, map[string]string{"continuo.worker.policyConfigMapName": configMap}, nil, nil)
	client, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	w := k8spolicy.New(client, ns, configMap, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	require.NoError(t, w.Watch(ctx))
	return source{Watcher: w, admin: apiservertest.Admin(t), ns: ns}
}

// The adapter keeps the contract of ports.Policy against a real API server,
// as the worker's ServiceAccount under the chart's Role, which lets it read
// and watch its policy ConfigMap by name.
func TestTheAdapterKeepsThePolicyContract(t *testing.T) {
	policytest.RunContract(t, newSource)
}

// A ConfigMap that holds no key policy.yaml holds no file that reads: the
// worker is not ready, and the error names the key.
func TestAConfigMapWithoutThePolicyKeyCannotBeRead(t *testing.T) {
	s := newSource(t).(source)
	_, err := s.admin.CoreV1().ConfigMaps(s.ns).Create(context.Background(), &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: configMap}, Data: map[string]string{"policy.yml": "roles: {}"}}, metav1.CreateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, err := s.Current()
		var e *ports.PolicyError
		return errors.As(err, &e) && e.Err != nil && strings.Contains(e.Err.Error(), "has no key policy.yaml")
	}, 10*time.Second, 20*time.Millisecond, "the ConfigMap without the key was never read as unreadable")
}
