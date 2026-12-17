// Package accesstest holds the contract of ports.KubernetesAccess, which the
// worker's adapter keeps against a real API server under the chart's Role
// (adapters/k8saccess), and Fake, which keeps it too.
package accesstest

import (
	"context"
	"maps"
	"slices"
	"sync"
	"testing"

	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Namespace is a ports.KubernetesAccess of a namespace in which the worker
// runs under the chart's Role, with the ways a test changes the namespace.
type Namespace interface {
	ports.KubernetesAccess
	// Objects are the worker's objects the Role names.
	Objects() checks.Objects
	// Quota creates the ResourceQuota name with the limits hard, of which
	// Kubernetes counts used, by resource ("pods", "count/jobs.batch").
	Quota(t testing.TB, name string, hard, used map[string]int64)
	// OwnJob creates a Job of one of the worker's attempts, with its running
	// pod.
	OwnJob(t testing.TB)
	// OwnCheckJob creates one of the worker's check Jobs, with its running pod.
	OwnCheckJob(t testing.TB)
	// OwnFinishedJob creates a Job of one of the worker's attempts whose pod
	// has ended and is not deleted yet.
	OwnFinishedJob(t testing.TB)
}

// RunContract holds the namespace newNamespace builds, with no ResourceQuota
// and no Job, to the behaviour every ports.KubernetesAccess shares: every
// access the worker needs is allowed under the chart's Role and one it does
// not give is not; every limit on pods and Jobs of every ResourceQuota is
// read with its use, and the worker's own Jobs and pods, its check Jobs'
// included, are counted as its own: under count/pods every pod of the worker,
// under pods only those that have not ended.
func RunContract(t *testing.T, newNamespace func(t *testing.T) Namespace) {
	ctx := context.Background()
	t.Run("what the chart's Role gives is allowed, and nothing more", func(t *testing.T) {
		n := newNamespace(t)
		needed := checks.Needed(n.Objects())
		allowed, err := n.Allowed(ctx, needed)
		require.NoError(t, err)
		require.Len(t, allowed, len(needed))
		for i, a := range needed {
			assert.True(t, allowed[i], "%s", a)
		}
		refused, err := n.Allowed(ctx, []checks.Access{
			{Verb: "create", Resource: "pods"},
			{Verb: "get", Resource: "secrets", Name: "someone-elses"},
			{Verb: "delete", Resource: "secrets", Name: n.Objects().IdentitySecret},
		})
		require.NoError(t, err)
		assert.Equal(t, []bool{false, false, false}, refused)
	})
	t.Run("a namespace with no ResourceQuota has no limit", func(t *testing.T) {
		n := newNamespace(t)
		quotas, err := n.Quotas(ctx)
		require.NoError(t, err)
		assert.Empty(t, quotas)
	})
	t.Run("every limit on pods and Jobs is read with its use and the worker's own share", func(t *testing.T) {
		n := newNamespace(t)
		n.OwnJob(t)
		n.OwnCheckJob(t)
		n.OwnFinishedJob(t)
		n.Quota(t, "team", map[string]int64{"pods": 10, "count/pods": 30, "count/jobs.batch": 20, "requests.cpu": 4},
			map[string]int64{"pods": 3, "count/pods": 5, "count/jobs.batch": 4})
		quotas, err := n.Quotas(ctx)
		require.NoError(t, err)
		assert.ElementsMatch(t, []checks.Quota{
			{Name: "team", Resource: "pods", Hard: 10, Used: 3, Own: 2},
			{Name: "team", Resource: "count/pods", Hard: 30, Used: 5, Own: 3},
			{Name: "team", Resource: "count/jobs.batch", Hard: 20, Used: 4, Own: 3},
		}, quotas, "a limit on CPU is no count of pods or Jobs; a pod that ended counts against count/pods alone")
	})
}

// Fake allows the accesses it was built with and holds its ResourceQuotas
// in memory. It keeps RunContract (TestTheFakeKeepsTheContract).
type Fake struct {
	mu      sync.Mutex
	objects checks.Objects
	allowed map[checks.Access]bool
	quotas  []checks.Quota
	ownJobs int64
	// ownEnded counts the worker's Jobs whose pod ended.
	ownEnded int64
	fail     error
}

var (
	_ ports.KubernetesAccess = (*Fake)(nil)
	_ Namespace              = (*Fake)(nil)
)

// NewFake returns a Fake that allows exactly what the chart's Role gives the
// worker over objects (checks.Needed).
func NewFake(objects checks.Objects) *Fake {
	f := &Fake{objects: objects, allowed: map[checks.Access]bool{}}
	for _, a := range checks.Needed(objects) {
		f.allowed[a] = true
	}
	return f
}

// Deny takes a away from what the fake allows.
func (f *Fake) Deny(a checks.Access) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.allowed, a)
}

// Fail makes every call fail with err; nil mends it.
func (f *Fake) Fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail = err
}

// Objects implements Namespace.
func (f *Fake) Objects() checks.Objects { return f.objects }

// Allowed implements ports.KubernetesAccess.
func (f *Fake) Allowed(_ context.Context, accesses []checks.Access) ([]bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return nil, f.fail
	}
	out := make([]bool, len(accesses))
	for i, a := range accesses {
		out[i] = f.allowed[a]
	}
	return out, nil
}

// Quotas implements ports.KubernetesAccess.
func (f *Fake) Quotas(context.Context) ([]checks.Quota, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return nil, f.fail
	}
	out := slices.Clone(f.quotas)
	for i := range out {
		out[i].Own = f.ownJobs
		if out[i].Resource == "pods" {
			out[i].Own = f.ownJobs - f.ownEnded
		}
	}
	return out, nil
}

// Quota implements Namespace: the limits on pods and Jobs of hard become the
// fake's.
func (f *Fake) Quota(_ testing.TB, name string, hard, used map[string]int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, r := range slices.Sorted(maps.Keys(hard)) {
		if r == "pods" || r == "count/pods" || r == "count/jobs.batch" {
			f.quotas = append(f.quotas, checks.Quota{Name: name, Resource: r, Hard: hard[r], Used: used[r]})
		}
	}
}

// OwnJob implements Namespace.
func (f *Fake) OwnJob(testing.TB) { f.own() }

// OwnCheckJob implements Namespace.
func (f *Fake) OwnCheckJob(testing.TB) { f.own() }

// OwnFinishedJob implements Namespace.
func (f *Fake) OwnFinishedJob(testing.TB) {
	f.own()
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ownEnded++
}

// own counts one more Job of the worker's own, with its pod.
func (f *Fake) own() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ownJobs++
}
