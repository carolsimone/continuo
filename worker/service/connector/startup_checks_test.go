package connector_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/domain/policy"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/connector"
	"github.com/carolsimone/continuo/worker/service/ports/accesstest"
	"github.com/carolsimone/continuo/worker/service/ports/checkjobstest"
	"github.com/carolsimone/continuo/worker/service/ports/identitytest"
	"github.com/carolsimone/continuo/worker/service/ports/logbuckettest"
	"github.com/carolsimone/continuo/worker/service/ports/policytest"
	"github.com/carolsimone/continuo/worker/service/startupchecks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var checkObjects = checks.Objects{IdentitySecret: "worker-identity", RegistrationSecret: "worker-registration", PolicyConfigMap: "continuo-worker-policy",
	SettingsConfigMap: "continuo-worker-settings"}

// newStartUpChecks returns the worker's start-up checks over fakes, which ask
// a Kubernetes that answers through access, running until the test ends.
func newStartUpChecks(t *testing.T, access *accesstest.Fake) *startupchecks.Service {
	t.Helper()
	s := startupchecks.New(startupchecks.Config{Namespace: "analytics", Objects: checkObjects, JobCapacity: 8,
		Warehouse: checks.Warehouse{Engine: "duckdb", WorkerID: "worker"}, RecheckEvery: time.Hour, RetryEvery: time.Hour},
		checkjobstest.NewFake(), access, identitytest.NewRegistered(t, "default"), slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	select {
	case <-s.FirstRun():
	case <-time.After(5 * time.Second):
		t.Fatal("the first run of the checks never ended")
	}
	return s
}

func holdingPolicy(t *testing.T) *policytest.Fake {
	t.Helper()
	file := policytest.NewFake("ConfigMap continuo-worker-policy, key policy.yaml")
	read, err := policy.New(nil)
	require.NoError(t, err)
	file.Hold(read)
	return file
}

// The worker's Hello carries the last result of every check, in vocabulary
// order; a start-up check that fails before the worker was ready makes it not
// ready, naming the check, and the result names the problem.
func TestHelloCarriesEveryChecksResult(t *testing.T) {
	access := accesstest.NewFake(checkObjects)
	access.Deny(checks.Access{Verb: "create", Group: "batch", Resource: "jobs"})
	startUp := newStartUpChecks(t, access)
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.DiscardHandler),
		connector.WithPolicy(holdingPolicy(t)), connector.WithStartUpChecks(startUp))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)

	hello := recvHello(t, s)
	assert.False(t, hello.Ready)
	assert.Equal(t, "kubernetes_permissions", hello.FailedCheck)
	var names []pkgmodel.WorkerCheck
	for _, r := range hello.Results {
		names = append(names, r.Check)
	}
	assert.Equal(t, pkgmodel.WorkerChecks(), names)
	assert.Equal(t, "cannot create jobs in namespace analytics", resultOf(hello.Results, pkgmodel.WorkerCheckKubernetesPermissions).Problem)
	assert.True(t, resultOf(hello.Results, pkgmodel.WorkerCheckImages).Passed, "the images passed")
	assert.False(t, resultOf(hello.Results, pkgmodel.WorkerCheckImages).CheckedAt.IsZero())
}

// RunChecks from execution-controller runs every start-up check and the bucket
// check again: the worker reports the checks running, then their new results.
func TestRunChecksRunsEveryCheckAgainAndReportsIt(t *testing.T) {
	access := accesstest.NewFake(checkObjects)
	startUp := newStartUpChecks(t, access)
	bucket := newBucket(t, logbuckettest.NewFake())
	require.Eventually(t, func() bool { return bucket.Result().Passed }, 5*time.Second, time.Millisecond)
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.DiscardHandler),
		connector.WithPolicy(holdingPolicy(t)), connector.WithStartUpChecks(startUp), connector.WithBucketCheck(bucket))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	hello := recvHello(t, s)
	require.True(t, hello.Ready)
	before := resultOf(hello.Results, pkgmodel.WorkerCheckKubernetesPermissions).CheckedAt
	bucketBefore := bucket.Result().CheckedAt

	access.Deny(checks.Access{Verb: "list", Resource: "resourcequotas"})
	s.incoming <- protocol.Incoming{RunChecks: true}
	var last *protocol.CheckResults
	require.Eventually(t, func() bool {
		if c := nextChecks(t, s, 50*time.Millisecond); c != nil {
			last = c
		}
		return last != nil && resultOf(last.Results, pkgmodel.WorkerCheckKubernetesPermissions).CheckedAt.After(before) && !resultOf(last.Results, pkgmodel.WorkerCheckKubernetesPermissions).Running
	}, 5*time.Second, time.Millisecond, "the checks' new results never arrived")
	assert.True(t, last.Ready, "a failed re-check does not stop work once the worker was ready")
	assert.Equal(t, "cannot list resourcequotas in namespace analytics", resultOf(last.Results, pkgmodel.WorkerCheckKubernetesPermissions).Problem)
	assert.Eventually(t, func() bool { return bucket.Result().CheckedAt.After(bucketBefore) }, 5*time.Second, time.Millisecond,
		"the bucket check ran again too")
}

// A check the worker's settings switch off reaches execution-controller as
// off, with its reason, and keeps the worker from no work.
func TestHelloCarriesACheckThatIsOff(t *testing.T) {
	startUp := newStartUpChecks(t, accesstest.NewFake(checkObjects))
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.DiscardHandler),
		connector.WithPolicy(holdingPolicy(t)), connector.WithStartUpChecks(startUp))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)

	hello := recvHello(t, s)
	assert.True(t, hello.Ready, "a check that is off keeps the worker from no work")
	var off []checks.Result
	for _, r := range hello.Results {
		if r.Off {
			off = append(off, r)
		}
	}
	assert.Equal(t, []checks.Result{checks.NetworkPolicyOff()}, off)
}

// resultOf returns the result of check c among results, the zero Result when
// it is not there.
func resultOf(results []checks.Result, c pkgmodel.WorkerCheck) checks.Result {
	for _, r := range results {
		if r.Check == c {
			return r
		}
	}
	return checks.Result{}
}
