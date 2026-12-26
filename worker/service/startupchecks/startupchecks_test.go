package startupchecks_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/domain/secretroles"
	"github.com/carolsimone/continuo/worker/service/ports/accesstest"
	"github.com/carolsimone/continuo/worker/service/ports/checkjobstest"
	"github.com/carolsimone/continuo/worker/service/ports/identitytest"
	"github.com/carolsimone/continuo/worker/service/startupchecks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const wait = 5 * time.Second

var objects = checks.Objects{IdentitySecret: "worker-identity", RegistrationSecret: "worker-registration", PolicyConfigMap: "continuo-worker-policy",
	SettingsConfigMap: "continuo-worker-settings"}

func roles(projects ...string) secretroles.Map {
	m := secretroles.Map{}
	for _, p := range projects {
		m[p] = secretroles.Project{Roles: map[model.SecretRole]secretroles.Mapping{
			model.SecretRoleWarehouse:       {Secret: "warehouse-" + p},
			model.SecretRoleWarehouseVerify: {Secret: "warehouse-verify-" + p},
		}}
	}
	return m
}

type rig struct {
	jobs   *checkjobstest.Fake
	access *accesstest.Fake
	ids    *identitytest.Memory
	// port keeps what the network policy check told of the telemetry port.
	port *told
	s    *startupchecks.Service
}

type told struct {
	mu       sync.Mutex
	problems []string
}

func (p *told) add(problem string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.problems = append(p.problems, problem)
}

func (p *told) all() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.problems)
}

// network is what the network policy check of the rig's worker tries.
var network = checks.Network{Image: "worker@sha256:1", FileAddress: "worker.analytics.svc:8099", TelemetryAddress: "worker.analytics.svc:8101",
	StatusAddress: "10.244.0.5:8097"}

// newRig returns the checks of a worker whose install puts the Job network
// policy in its namespace, over fakes whose check Jobs all succeed.
func newRig(t *testing.T, engine string, projects ...string) rig {
	t.Helper()
	return newRigOf(t, rigConfig(engine, projects...))
}

// rigConfig is the Config of newRig's service: a warehouse of engine, a login
// of each project, and the network policy check on.
func rigConfig(engine string, projects ...string) startupchecks.Config {
	return startupchecks.Config{Namespace: "analytics", Objects: objects, JobCapacity: 50,
		Warehouse: checks.Warehouse{Engine: engine, WorkerID: "w", Images: checks.Images{Worker: "worker@sha256:1",
			ContinuoDbt: "dbt@sha256:2", Validation: "runtime@sha256:3"}},
		Roles: roles(projects...), NetworkPolicy: true, Network: network, RetryEvery: 30 * time.Millisecond, RecheckEvery: 200 * time.Millisecond}
}

func newRigOf(t *testing.T, cfg startupchecks.Config) rig {
	t.Helper()
	r := rig{jobs: checkjobstest.NewFake(), access: accesstest.NewFake(objects), ids: identitytest.NewRegistered(t, "acme"), port: &told{}}
	r.s = startupchecks.New(cfg, r.jobs, r.access, r.ids, slog.New(slog.DiscardHandler), startupchecks.WithTelemetryPort(r.port.add))
	return r
}

func (r rig) run(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.s.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
}

func (r rig) firstRun(t *testing.T) {
	t.Helper()
	select {
	case <-r.s.FirstRun():
	case <-time.After(wait):
		t.Fatal("the first run of the checks never ended")
	}
}

func (r rig) result(c model.WorkerCheck) checks.Result {
	res, _ := r.s.Board().Result(c)
	return res
}

func TestEveryCheckRunsAtStartAndTheWorkerTakesWorkOnceEachPassed(t *testing.T) {
	r := newRig(t, "postgres", "crm", "sales")
	r.jobs.Leave(t, "worker-check-left")
	r.run(t)
	r.firstRun(t)
	board := r.s.Board()
	assert.True(t, board.Proven())
	for _, res := range board.Results() {
		assert.True(t, res.Passed, "%s: %s", res.Check, res.Problem)
		assert.False(t, res.CheckedAt.IsZero())
		assert.False(t, res.Running)
	}
	assert.Empty(t, r.jobs.Left(t), "the check Jobs an earlier worker left are deleted first")
	var kinds []string
	for _, ran := range r.jobs.Ran() {
		kinds = append(kinds, ran.Job.Kind)
	}
	assert.ElementsMatch(t, []string{"images", "warehouse-create", "warehouse-0", "warehouse-1", "warehouse-2", "warehouse-drop", "network-policy"}, kinds,
		"one images Job; the first login builds, each of three other logins reads, the first drops; one network policy Job")
}

func TestAFailedCheckRunsAgainEveryRetryUntilItPasses(t *testing.T) {
	r := newRig(t, "duckdb", "sales")
	var pulls atomic.Int32
	r.jobs.Answer(func(rec recipe.Recipe) checkjobstest.Behaviour {
		if rec.Job.Kind == "images" && pulls.Add(1) <= 2 {
			return checkjobstest.Behaviour{Containers: map[string]checkjobstest.Ending{"validation": {Waiting: "ErrImagePull: unauthorized"}}}
		}
		return checkjobstest.Behaviour{}
	})
	r.run(t)
	r.firstRun(t)
	images := r.result(model.WorkerCheckImages)
	assert.False(t, images.Passed)
	assert.Contains(t, images.Problem, "cannot pull or start runtime@sha256:3: ErrImagePull: unauthorized")
	assert.False(t, r.s.Board().Proven())
	assert.Equal(t, model.WorkerCheckImages, checks.Judge(r.s.Board()).Blocker.Check)

	require.Eventually(t, func() bool { return r.s.Board().Proven() }, wait, 5*time.Millisecond, "the check never passed again")
	assert.Equal(t, int32(3), pulls.Load(), "the images ran three times: two failed")
	assert.True(t, r.result(model.WorkerCheckImages).Passed)
	warehouseRuns := 0
	for _, ran := range r.jobs.Ran() {
		if strings.HasPrefix(ran.Job.Kind, "warehouse") {
			warehouseRuns++
		}
	}
	assert.Equal(t, 2, warehouseRuns, "a check that passed is not run again while another one fails (DuckDB: one Job per login)")
}

func TestOnceReadyAFailedReCheckIsReportedAndTheWorkerKeepsTakingWork(t *testing.T) {
	r := newRig(t, "duckdb", "sales")
	r.run(t)
	r.firstRun(t)
	require.True(t, r.s.Board().Proven())
	r.access.Deny(checks.Access{Verb: "delete", Group: "batch", Resource: "jobs"})
	require.Eventually(t, func() bool { return !r.result(model.WorkerCheckKubernetesPermissions).Passed }, wait, 5*time.Millisecond,
		"every check runs again every RecheckEvery")
	assert.Equal(t, "cannot delete jobs in namespace analytics", r.result(model.WorkerCheckKubernetesPermissions).Problem)
	assert.True(t, checks.Judge(r.s.Board()).Ready)
}

func TestRunAgainRunsEveryCheckNowAndSignalsEachStep(t *testing.T) {
	r := newRig(t, "duckdb", "sales")
	r.s = startupchecks.New(startupchecks.Config{Namespace: "analytics", Objects: objects, JobCapacity: 50,
		Warehouse: checks.Warehouse{Engine: "duckdb", WorkerID: "w"}, Roles: roles("sales"), RecheckEvery: time.Hour},
		r.jobs, r.access, r.ids, slog.New(slog.DiscardHandler))
	r.run(t)
	r.firstRun(t)
	before := r.result(model.WorkerCheckQuota).CheckedAt
	ran := len(r.jobs.Ran())
	for drained := false; !drained; {
		select {
		case <-r.s.Changed():
		default:
			drained = true
		}
	}
	r.access.Quota(t, "team", map[string]int64{"pods": 10}, map[string]int64{"pods": 3})
	r.s.RunAgain()
	select {
	case <-r.s.Changed():
	case <-time.After(wait):
		t.Fatal("a run that started was not signalled")
	}
	require.Eventually(t, func() bool { return r.result(model.WorkerCheckQuota).CheckedAt.After(before) }, wait, 5*time.Millisecond)
	assert.Equal(t, "the ResourceQuota team allows 10 pods, and 3 are used by other workloads; the worker offers a Job capacity of 50",
		r.result(model.WorkerCheckQuota).Problem)
	require.Eventually(t, func() bool { return len(r.jobs.Ran()) == ran+3 }, wait, 5*time.Millisecond,
		"the images Job and one reach per login of sales run again")
}

func TestACreatorThatCannotBuildLeavesTheOtherLoginsToTheReach(t *testing.T) {
	r := newRig(t, "postgres", "crm", "sales")
	r.jobs.Answer(func(rec recipe.Recipe) checkjobstest.Behaviour {
		if rec.Job.Kind == "warehouse-create" {
			return checkjobstest.Behaviour{Containers: map[string]checkjobstest.Ending{"create": {Exit: 2, Message: "permission denied for database warehouse"}}}
		}
		return checkjobstest.Behaviour{}
	})
	r.run(t)
	r.firstRun(t)
	warehouse := r.result(model.WorkerCheckWarehouse)
	assert.Equal(t, "the login of crm (warehouse) cannot build a table in the worker's candidate schema "+
		checks.Warehouse{Tenant: "acme", WorkerID: "w"}.Schema()+": permission denied for database warehouse; "+
		"whether the logins share the candidate schemas is not checked until the login of crm (warehouse) builds the first table", warehouse.Problem)
	// The other checks run beside the warehouse check, so their Jobs may end
	// after its last one: only the warehouse Jobs keep an order.
	var lastWarehouseJob string
	for _, ran := range r.jobs.Ran() {
		if !strings.HasPrefix(ran.Job.Kind, "warehouse-") {
			continue
		}
		lastWarehouseJob = ran.Job.Kind
		if ran.Job.Kind != "warehouse-create" && ran.Job.Kind != "warehouse-drop" {
			assert.NotEqual(t, "read", ran.Main().Name, "with no table built, %s only reaches", ran.Job.Kind)
		}
	}
	assert.Equal(t, "warehouse-drop", lastWarehouseJob, "the schema is dropped after a failed build too")
}

func TestAKubernetesThatDoesNotAnswerFailsTheChecksThatAskIt(t *testing.T) {
	r := newRig(t, "duckdb")
	r.access.Fail(errors.New("connection refused"))
	r.run(t)
	r.firstRun(t)
	assert.Equal(t, "cannot ask Kubernetes what the worker may do: connection refused", r.result(model.WorkerCheckKubernetesPermissions).Problem)
	assert.Equal(t, "cannot read the ResourceQuotas of namespace analytics: connection refused", r.result(model.WorkerCheckQuota).Problem)
	assert.True(t, r.result(model.WorkerCheckWarehouse).Passed, "no project maps a warehouse login: nothing to check")
}

// Every check asked for again before the worker was ready runs to its end
// before the board is proven: the checks that passed before prove nothing
// while they run again.
func TestARunAskedForBeforeTheWorkerIsReadyProvesNothingUntilItEnds(t *testing.T) {
	r := newRig(t, "duckdb", "sales")
	r.s = startupchecks.New(startupchecks.Config{Namespace: "analytics", Objects: objects, JobCapacity: 50,
		Warehouse: checks.Warehouse{Engine: "duckdb", WorkerID: "w"}, Roles: roles("sales"), RetryEvery: time.Hour, RecheckEvery: time.Hour},
		r.jobs, r.access, r.ids, slog.New(slog.DiscardHandler))
	r.access.Fail(errors.New("the API server does not answer"))
	r.run(t)
	r.firstRun(t)
	require.False(t, r.s.Board().Proven())
	require.True(t, r.result(model.WorkerCheckImages).Passed)

	r.access.Fail(nil)
	release := r.jobs.Hold()
	t.Cleanup(release)
	r.jobs.Answer(func(rec recipe.Recipe) checkjobstest.Behaviour {
		if rec.Job.Kind == "images" {
			return checkjobstest.Behaviour{Containers: map[string]checkjobstest.Ending{"validation": {Waiting: "ErrImagePull: unauthorized"}}}
		}
		return checkjobstest.Behaviour{}
	})
	r.s.RunAgain()
	require.Eventually(t, func() bool {
		return r.result(model.WorkerCheckKubernetesPermissions).Passed && r.result(model.WorkerCheckQuota).Passed
	}, wait, 5*time.Millisecond, "the checks that ask Kubernetes never passed again")
	assert.True(t, r.result(model.WorkerCheckImages).Running)
	assert.False(t, r.s.Board().Proven(), "the images run again: their earlier pass proves nothing")

	release()
	require.Eventually(t, func() bool { return !r.result(model.WorkerCheckImages).Running }, wait, 5*time.Millisecond)
	assert.False(t, r.result(model.WorkerCheckImages).Passed)
	assert.False(t, r.s.Board().Proven(), "the images failed in the run asked for")
}

// The warehouse check builds in the candidate schema of the worker's tenant,
// which the worker's certificate names, so the workers of two tenants that
// share a warehouse never drop each other's.
func TestTheWarehouseCheckBuildsInTheSchemaOfTheWorkersTenant(t *testing.T) {
	r := newRig(t, "postgres", "crm", "sales")
	r.run(t)
	r.firstRun(t)
	require.True(t, r.result(model.WorkerCheckWarehouse).Passed, r.result(model.WorkerCheckWarehouse).Problem)
	var schemas []string
	for _, ran := range r.jobs.Ran() {
		if ran.Job.Kind != "warehouse-create" {
			continue
		}
		for _, e := range ran.Main().Env {
			if e.Name == "DBT_TARGET_SCHEMA" {
				schemas = append(schemas, e.Value)
			}
		}
	}
	assert.Equal(t, []string{checks.Warehouse{Tenant: "acme", WorkerID: "w"}.Schema()}, schemas)
}

// A worker that has not registered yet knows no tenant: its warehouse check
// waits for the certificate, and runs once the worker registered.
func TestTheWarehouseCheckWaitsForTheWorkersCertificate(t *testing.T) {
	r := newRig(t, "duckdb", "sales")
	r.ids = &identitytest.Memory{}
	r.s = startupchecks.New(startupchecks.Config{Namespace: "analytics", Objects: objects, JobCapacity: 50,
		Warehouse: checks.Warehouse{Engine: "duckdb", WorkerID: "w"}, Roles: roles("sales"), RetryEvery: time.Hour, RecheckEvery: time.Hour,
		IdentityPoll: 5 * time.Millisecond, IdentityWait: time.Minute},
		r.jobs, r.access, r.ids, slog.New(slog.DiscardHandler))
	registered := identitytest.Registered(t, "acme")
	r.run(t)
	time.Sleep(50 * time.Millisecond)
	assert.True(t, r.result(model.WorkerCheckWarehouse).Running, "the check waits for the certificate")
	require.NoError(t, r.ids.Save(context.Background(), registered))
	r.firstRun(t)
	assert.True(t, r.result(model.WorkerCheckWarehouse).Passed, r.result(model.WorkerCheckWarehouse).Problem)
}

// A worker that has registered by no end of the wait fails its warehouse
// check, naming why, and runs it again at the next retry.
func TestAWorkerThatHasNotRegisteredFailsTheWarehouseCheck(t *testing.T) {
	r := newRig(t, "duckdb", "sales")
	r.ids = &identitytest.Memory{}
	r.s = startupchecks.New(startupchecks.Config{Namespace: "analytics", Objects: objects, JobCapacity: 50,
		Warehouse: checks.Warehouse{Engine: "duckdb", WorkerID: "w"}, Roles: roles("sales"), RetryEvery: time.Hour, RecheckEvery: time.Hour,
		IdentityPoll: 5 * time.Millisecond, IdentityWait: 30 * time.Millisecond},
		r.jobs, r.access, r.ids, slog.New(slog.DiscardHandler))
	r.run(t)
	r.firstRun(t)
	warehouse := r.result(model.WorkerCheckWarehouse)
	assert.False(t, warehouse.Passed)
	assert.Equal(t, "the worker has no certificate yet: it checks the warehouse once it registered with execution-controller", warehouse.Problem)
	assert.True(t, r.result(model.WorkerCheckImages).Passed, "the other checks run as before")
}

// The network policy check runs its check Job with the worker's file and
// status addresses, and passes when the Job's container exits 0.
func TestTheNetworkPolicyCheckRunsItsJobWithTheWorkersAddresses(t *testing.T) {
	r := newRig(t, "duckdb")
	r.run(t)
	r.firstRun(t)

	require.True(t, r.result(model.WorkerCheckNetworkPolicy).Passed, r.result(model.WorkerCheckNetworkPolicy).Problem)
	var commands [][]string
	for _, ran := range r.jobs.Ran() {
		if ran.Job.Kind == "network-policy" {
			commands = append(commands, ran.Main().Command)
		}
	}
	assert.Equal(t, [][]string{{"worker", "check-network", "worker.analytics.svc:8099", "worker.analytics.svc:8101", "10.244.0.5:8097"}}, commands)
}

// A Job pod that reaches the API server keeps the worker from work, naming
// what it reached, until a run of the check finds the pod limited.
func TestAJobPodThatReachesTheAPIServerKeepsTheWorkerFromWork(t *testing.T) {
	r := newRig(t, "duckdb")
	verdict := "a Job pod reached the Kubernetes API server at 10.96.0.1:443: this cluster does not enforce network policies, " +
		"the worker's namespace has no Job network policy, or a destination of the Job network policy holds that address"
	var tries atomic.Int32
	r.jobs.Answer(func(rec recipe.Recipe) checkjobstest.Behaviour {
		if rec.Job.Kind == "network-policy" && tries.Add(1) == 1 {
			return checkjobstest.Behaviour{Containers: map[string]checkjobstest.Ending{"network": {Exit: 1, Message: verdict + "\n"}}}
		}
		return checkjobstest.Behaviour{}
	})
	r.run(t)
	r.firstRun(t)

	assert.Equal(t, verdict, r.result(model.WorkerCheckNetworkPolicy).Problem)
	blocker, blocked := checks.Blocker(r.s.Board())
	assert.True(t, blocked)
	assert.Equal(t, model.WorkerCheckNetworkPolicy, blocker.Check)
	require.Eventually(t, func() bool { return r.s.Board().Proven() }, wait, 5*time.Millisecond, "the check never ran again")
	assert.True(t, r.result(model.WorkerCheckNetworkPolicy).Passed)
}

// A Job runs without the worker's telemetry port, so a pod that cannot reach it
// fails no start-up check. The node telemetry check hears of it.
func TestAJobPodThatCannotReachTheTelemetryPortKeepsNoWorkBack(t *testing.T) {
	r := newRig(t, "duckdb")
	const unreached = "a Job pod cannot reach the worker's telemetry port at worker.analytics.svc:8101 (i/o timeout)"
	var runs atomic.Int32
	r.jobs.Answer(func(rec recipe.Recipe) checkjobstest.Behaviour {
		if rec.Job.Kind == "network-policy" && runs.Add(1) == 1 {
			return checkjobstest.Behaviour{Containers: map[string]checkjobstest.Ending{"network": {Exit: 3, Message: unreached + "\n"}}}
		}
		return checkjobstest.Behaviour{}
	})
	r.run(t)
	r.firstRun(t)

	assert.True(t, r.s.Board().Proven())
	assert.True(t, r.result(model.WorkerCheckNetworkPolicy).Passed, r.result(model.WorkerCheckNetworkPolicy).Problem)
	assert.Equal(t, unreached, r.port.all()[0])
	require.Eventually(t, func() bool { return len(r.port.all()) > 1 }, wait, 5*time.Millisecond, "the check never ran again")
	assert.Empty(t, r.port.all()[1], "the port was reached this time")
}

// A check Job that did not run tried nothing, so it says nothing of the port.
func TestACheckJobThatDidNotRunSaysNothingOfTheTelemetryPort(t *testing.T) {
	r := newRig(t, "duckdb")
	r.jobs.Answer(func(rec recipe.Recipe) checkjobstest.Behaviour {
		if rec.Job.Kind == "network-policy" {
			return checkjobstest.Behaviour{Containers: map[string]checkjobstest.Ending{"network": {Exit: 2, Message: "wrong arguments"}}}
		}
		return checkjobstest.Behaviour{}
	})
	r.run(t)
	r.firstRun(t)

	assert.False(t, r.result(model.WorkerCheckNetworkPolicy).Passed)
	assert.Empty(t, r.port.all())
}

// With the Job network policy off, the network policy check never runs,
// never keeps the worker from work, and is held as off with its reason.
func TestTheNetworkPolicyCheckOffNeverRunsAndNeverKeepsTheWorkerFromWork(t *testing.T) {
	cfg := rigConfig("duckdb")
	cfg.NetworkPolicy, cfg.RecheckEvery = false, 20*time.Millisecond
	r := newRigOf(t, cfg)
	r.run(t)
	r.firstRun(t)
	r.s.RunAgain()
	// The images check starts a Job in every round, and the rounds run one
	// after another: once it started four times, two rounds after the first,
	// a person's among them, have ended.
	require.Eventually(t, func() bool {
		rounds := 0
		for _, ran := range r.jobs.Ran() {
			if ran.Job.Kind == "images" {
				rounds++
			}
		}
		return rounds >= 4
	}, wait, 5*time.Millisecond, "the checks never ran again")

	assert.True(t, r.s.Board().Proven())
	assert.Equal(t, checks.NetworkPolicyOff(), r.result(model.WorkerCheckNetworkPolicy))
	for _, ran := range r.jobs.Ran() {
		assert.NotEqual(t, "network-policy", ran.Job.Kind, "a check that is off runs no Job")
	}
	assert.True(t, checks.Judge(r.s.Board()).Ready)
}
