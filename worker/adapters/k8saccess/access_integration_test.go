//go:build integration

package k8saccess_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/adapters/internal/apiservertest"
	"github.com/carolsimone/continuo/worker/adapters/k8saccess"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/service/ports/accesstest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// The adapter's tests run against a real Kubernetes API server
// (apiservertest), as the worker's ServiceAccount bound to the Role the chart
// gives the worker. No quota controller runs there, so a test writes a
// ResourceQuota's count as admin, as that controller would.

func TestMain(m *testing.M) { os.Exit(runTests(m)) }

func runTests(m *testing.M) int {
	defer apiservertest.Stop()
	return m.Run()
}

// objects are the worker's objects, by the names the test renders the
// chart's Role with.
var objects = checks.Objects{IdentitySecret: "worker-identity", RegistrationSecret: "worker-registration", PolicyConfigMap: "continuo-worker-policy",
	SettingsConfigMap: "continuo-worker-settings"}

type namespace struct {
	*k8saccess.Access
	ns    string
	admin kubernetes.Interface
}

var _ accesstest.Namespace = (*namespace)(nil)

func newNamespace(t *testing.T) accesstest.Namespace {
	t.Helper()
	ns := apiservertest.Namespace("access")
	cfg := apiservertest.WorkerConfig(t, ns, map[string]string{
		"continuo.worker.identitySecretName":     objects.IdentitySecret,
		"continuo.worker.registrationSecretName": objects.RegistrationSecret,
		"continuo.worker.policyConfigMapName":    objects.PolicyConfigMap,
		"continuo.worker.settingsConfigMapName":  objects.SettingsConfigMap,
	}, []string{"continuo-job"}, nil)
	worker, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	return &namespace{Access: k8saccess.New(worker, ns, "worker"), ns: ns, admin: apiservertest.Admin(t)}
}

func (n *namespace) Objects() checks.Objects { return objects }

func (n *namespace) Quota(t testing.TB, name string, hard, used map[string]int64) {
	t.Helper()
	n.scopedQuota(t, name, corev1.ResourceQuotaSpec{}, hard, used)
}

// scopedQuota creates the ResourceQuota name with the scopes of scoped and
// the limits hard, of which Kubernetes counts used.
func (n *namespace) scopedQuota(t testing.TB, name string, scoped corev1.ResourceQuotaSpec, hard, used map[string]int64) {
	t.Helper()
	ctx := context.Background()
	spec := corev1.ResourceList{}
	for r, v := range hard {
		spec[corev1.ResourceName(r)] = *resource.NewQuantity(v, resource.DecimalSI)
	}
	scoped.Hard = spec
	q, err := n.admin.CoreV1().ResourceQuotas(n.ns).Create(ctx, &corev1.ResourceQuota{ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: scoped}, metav1.CreateOptions{})
	require.NoError(t, err)
	q.Status.Hard, q.Status.Used = spec, corev1.ResourceList{}
	for r, v := range used {
		q.Status.Used[corev1.ResourceName(r)] = *resource.NewQuantity(v, resource.DecimalSI)
	}
	_, err = n.admin.CoreV1().ResourceQuotas(n.ns).UpdateStatus(ctx, q, metav1.UpdateOptions{})
	require.NoError(t, err)
}

func (n *namespace) OwnJob(t testing.TB) {
	t.Helper()
	n.ownJob(t, "own", map[string]string{recipe.WorkerLabel: "worker"}, corev1.PodRunning)
}

func (n *namespace) OwnCheckJob(t testing.TB) {
	t.Helper()
	n.ownJob(t, "own-check", map[string]string{checks.JobLabel: "worker"}, corev1.PodRunning)
}

func (n *namespace) OwnFinishedJob(t testing.TB) {
	t.Helper()
	n.ownJob(t, "own-ended", map[string]string{recipe.WorkerLabel: "worker"}, corev1.PodSucceeded)
}

// ownJob creates the Job name with labels, and its pod in phase.
func (n *namespace) ownJob(t testing.TB, name string, labels map[string]string, phase corev1.PodPhase) {
	t.Helper()
	ctx := context.Background()
	noToken := false
	spec := corev1.PodSpec{RestartPolicy: corev1.RestartPolicyNever, ServiceAccountName: "continuo-job", AutomountServiceAccountToken: &noToken,
		Containers: []corev1.Container{{Name: "main", Image: "busybox"}}}
	_, err := n.admin.BatchV1().Jobs(n.ns).Create(ctx, &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: spec}}}, metav1.CreateOptions{})
	require.NoError(t, err)
	pod, err := n.admin.CoreV1().Pods(n.ns).Create(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name + "-x", Labels: labels}, Spec: spec},
		metav1.CreateOptions{})
	require.NoError(t, err)
	started := metav1.NewTime(time.Now())
	pod.Status = corev1.PodStatus{Phase: phase, StartTime: &started}
	_, err = n.admin.CoreV1().Pods(n.ns).UpdateStatus(ctx, pod, metav1.UpdateOptions{})
	require.NoError(t, err)
}

func TestTheAdapterKeepsTheContract(t *testing.T) {
	accesstest.RunContract(t, newNamespace)
}

// A quota counts only the pods its scopes match, as Kubernetes judges them:
// the worker's pods carry a deadline of their own beside their Job's, so they
// are Terminating, a memory limit, so they are NotBestEffort, and no priority
// class and no cross-namespace affinity, so only the quotas whose scopes match
// such a pod limit them.
func TestAQuotaWhoseScopesTheWorkersPodsDoNotMatchLeavesThemOut(t *testing.T) {
	n := newNamespace(t).(*namespace)
	pods := map[string]int64{"pods": 1}
	scopes := func(s ...corev1.ResourceQuotaScope) corev1.ResourceQuotaSpec {
		return corev1.ResourceQuotaSpec{Scopes: s}
	}
	priority := func(op corev1.ScopeSelectorOperator, values ...string) corev1.ResourceQuotaSpec {
		return corev1.ResourceQuotaSpec{ScopeSelector: &corev1.ScopeSelector{MatchExpressions: []corev1.ScopedResourceSelectorRequirement{
			{ScopeName: corev1.ResourceQuotaScopePriorityClass, Operator: op, Values: values}}}}
	}
	for name, spec := range map[string]corev1.ResourceQuotaSpec{
		"not-terminating":   scopes(corev1.ResourceQuotaScopeNotTerminating),
		"not-best-effort":   scopes(corev1.ResourceQuotaScopeNotBestEffort),
		"terminating-nbe":   scopes(corev1.ResourceQuotaScopeTerminating, corev1.ResourceQuotaScopeNotBestEffort),
		"high-priority":     priority(corev1.ScopeSelectorOpIn, "high"),
		"any-priority":      priority(corev1.ScopeSelectorOpExists),
		"terminating":       scopes(corev1.ResourceQuotaScopeTerminating),
		"best-effort":       scopes(corev1.ResourceQuotaScopeBestEffort),
		"not-high-priority": priority(corev1.ScopeSelectorOpNotIn, "high"),
		"unscoped":          {},
	} {
		n.scopedQuota(t, name, spec, pods, pods)
	}
	quotas, err := n.Quotas(context.Background())
	require.NoError(t, err)
	var names []string
	for _, q := range quotas {
		names = append(names, q.Name)
	}
	assert.Equal(t, []string{"not-best-effort", "not-high-priority", "terminating", "terminating-nbe", "unscoped"}, names)
}
