package workerconn_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidWorkerID(t *testing.T) {
	for _, id := range []string{"w", "worker", "acme-worker-1", "0", "a1-b2"} {
		assert.True(t, workerconn.ValidWorkerID(id), id)
	}
	long := ""
	for range 64 {
		long += "a"
	}
	for _, id := range []string{"", "-worker", "worker-", "Worker", "work_er", "work.er", "wörker", long} {
		assert.False(t, workerconn.ValidWorkerID(id), id)
	}
}

func hello(version string, protocols ...uint32) workerconn.Hello {
	return workerconn.Hello{WorkerID: "worker", Version: version, ProtocolVersions: protocols, JobCapacity: 10}
}

var acme = workerconn.Identity{TenantID: "acme", WorkerID: "worker"}

// execution-controller accepts a worker of its own minor version and of the
// one before it, whatever the patch.
func TestJudgeHello_AcceptsItsOwnMinorAndTheOneBefore(t *testing.T) {
	judge := workerconn.NewJudge("0.27.3", 1)
	for _, v := range []string{"0.27.0", "0.27.3", "0.27.9", "0.26.0", "v0.26.4", "0.27.1-rc.1", "0.27.1+abc"} {
		assert.Nil(t, judge.Hello(acme, hello(v, 1)), v)
	}
}

func TestJudgeHello_RefusesAnOlderOrNewerReleaseNamingTheVersion(t *testing.T) {
	judge := workerconn.NewJudge("0.27.3", 1)
	for _, v := range []string{"0.25.9", "0.28.0", "1.27.3", "", "dev", "0.27"} {
		r := judge.Hello(acme, hello(v, 1))
		require.NotNil(t, r, v)
		assert.Equal(t, model.WorkerConnectionRefusalVersionUnsupported, r.Reason, v)
		assert.Equal(t, "0.27.3", r.UpgradeTo, v)
		assert.Contains(t, r.Message, "0.27.3", v)
	}
}

// A build that is no release (a dev image) accepts any worker release: only
// the protocol is checked.
// A worker newer than execution-controller (during an upgrade, a new worker
// that reaches an execution-controller pod of the previous release) is not
// told to "upgrade" to the older version: the message says
// execution-controller is the older side.
func TestJudgeHello_ANewerWorkerIsToldExecutionControllerIsOlder(t *testing.T) {
	judge := workerconn.NewJudge("0.27.3", 1)
	for _, h := range []workerconn.Hello{hello("0.28.0", 1), hello("1.0.0", 1), hello("0.27.3", 2, 3)} {
		r := judge.Hello(acme, h)
		require.NotNil(t, r, h.Version)
		assert.NotContains(t, r.Message, "upgrade the worker to", h.Version)
		assert.Contains(t, r.Message, "upgrade execution-controller", h.Version)
	}
	for _, h := range []workerconn.Hello{hello("0.25.9", 1), hello("", 1), hello("0.27.3", 0)} {
		r := judge.Hello(acme, h)
		require.NotNil(t, r, h.Version)
		assert.Contains(t, r.Message, "upgrade the worker to 0.27.3", h.Version)
	}
}

func TestJudgeHello_ADevBuildChecksOnlyTheProtocol(t *testing.T) {
	judge := workerconn.NewJudge("", 1)
	assert.Nil(t, judge.Hello(acme, hello("", 1)))
	assert.Nil(t, judge.Hello(acme, hello("0.1.0", 2, 1)))
}

func TestJudgeHello_RefusesAProtocolItDoesNotSpeak(t *testing.T) {
	judge := workerconn.NewJudge("0.27.3", 1)
	r := judge.Hello(acme, hello("0.27.3", 2, 3))
	require.NotNil(t, r)
	assert.Equal(t, model.WorkerConnectionRefusalProtocolUnsupported, r.Reason)
	assert.Equal(t, "0.27.3", r.UpgradeTo)
	assert.Contains(t, r.Message, "protocol 1")

	devJudge := workerconn.NewJudge("", 1)
	r = devJudge.Hello(acme, hello("", 2))
	require.NotNil(t, r)
	assert.Equal(t, model.WorkerConnectionRefusalProtocolUnsupported, r.Reason)
	assert.Empty(t, r.UpgradeTo, "a dev build names no release to upgrade to")
}

func TestJudgeHello_RefusesAHelloForAnotherWorker(t *testing.T) {
	judge := workerconn.NewJudge("0.27.3", 1)
	h := hello("0.27.3", 1)
	h.WorkerID = "other"
	r := judge.Hello(acme, h)
	require.NotNil(t, r)
	assert.Equal(t, model.WorkerConnectionRefusalWorkerMismatch, r.Reason)
}

// A connection lives at most about 2 hours: between 100 and 120 minutes,
// spread at random, so connections taken together do not all end together.
func TestConnectionMaxAgeIsAboutTwoHoursWithASpread(t *testing.T) {
	assert.Equal(t, 100*time.Minute, workerconn.ConnectionMaxAge(0))
	assert.Equal(t, 110*time.Minute, workerconn.ConnectionMaxAge(0.5))
	assert.Less(t, workerconn.ConnectionMaxAge(0.999999), 120*time.Minute)
}

// A shutting-down instance spreads its Leaves evenly over the window: the
// first goes at once, and the last one window/n before its end.
func TestLeaveOffsetsSpreadOverTheWindow(t *testing.T) {
	assert.Equal(t, []time.Duration{0, 2 * time.Second, 4 * time.Second, 6 * time.Second, 8 * time.Second},
		workerconn.LeaveOffsets(5, 10*time.Second))
	assert.Empty(t, workerconn.LeaveOffsets(0, 10*time.Second))
	assert.Equal(t, []time.Duration{0, 0}, workerconn.LeaveOffsets(2, 0))
}

// Protocol 9 is the one whose workers stamp every output and check the stamp
// of every input a container with a Secret reads, after protocol 8 made them
// deliver the log of the init container that failed when the recipe's main
// container never started: a worker of protocol 1 acts on
// no intent, one of protocol 2 never
// ends a snapshot, so an intent would never reach it, one of protocol 3
// ignores a StopRun, so a cancelled run's Jobs would keep running, one of
// protocol 4 drops the result block of a seed's dependents check, so a load
// the check stopped would fail as a plain exit code and a late-binding load
// would skip the drop of its acknowledged objects, one of protocol 5 drops a recipe's secret keys,
// so a python-csv node would run without the keys to read its CSV, and one of
// protocol 6 drops a recipe's files, so a dbt task would run without its
// parse cache and an output would never be stored, and one of protocol 7
// delivers no log of an attempt whose init container failed, so a release
// check's compile that failed in dbt would come without dbt's error, and one
// of protocol 8 stamps no output and checks no input's stamp, so a file
// changed in storage would reach a container that holds the warehouse login,
// and one of protocol 9 adopts no Job an execution-controller of an earlier
// version created, so such an attempt would end attempt_lost while its pod
// still runs, and one of protocol 10 reads Secrets by name in a recipe, so a
// recipe that names secret roles would run its containers with no login, and
// one of protocol 11 sends no live output, so a running attempt's page would
// show none, and one of protocol 12 knows no mask-setup step and mounts no
// Secret where mask reads it, so it would refuse every recipe that runs under
// mask, and one of protocol 13 hands over every attempt's log and none of the
// customer's bucket, so continuo would keep succeeded logs and could show
// none from the bucket, and one of protocol 14 reports only its first failed
// check and runs none when asked, so the worker page would show no check and
// its button would do nothing, and one of protocol 15 marks no check as off
// and runs no network policy check, so it would take work with nothing
// proving that its cluster limits Job pods, and one of protocol 16 sends no
// moment of an attempt and no name of its pod or machine, so no attempt report
// would carry them, and reads no heartbeat in Welcome, so it would judge a
// Run's start-by time before it knows how far its clock is off, and one of
// protocol 17 starts no telemetry process and tells nothing from inside the
// pod, so no attempt would have a breakdown, CPU time or memory peak, and one of
// protocol 18 sends no live numbers, so a running attempt's page would show
// none, and one of protocol 19 reads no attempt of a task from a Run, so the
// attempt's node telemetry could name neither its release nor its first two
// moments. All nineteen are refused, naming the version to upgrade to. A worker
// of protocol 20 refuses only a recipe with the empty SQL step, so it is taken,
// like one of the current protocol, 21.
func TestAWorkerOfAnOlderProtocolIsRefused(t *testing.T) {
	require.Equal(t, uint32(21), workerprotocol.ProtocolVersion)
	j := workerconn.NewJudge("0.27.3", workerprotocol.AcceptedVersions()...)
	id := workerconn.Identity{TenantID: "default", WorkerID: "worker"}
	// The release before is one execution-controller takes a worker of, so only the
	// protocol refuses it.
	worker := workerconn.Hello{WorkerID: "worker", Version: "0.26.0"}
	for _, older := range []uint32{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19} {
		worker.ProtocolVersions = []uint32{older}
		refusal := j.Hello(id, worker)
		require.NotNil(t, refusal, "protocol %d", older)
		assert.Equal(t, model.WorkerConnectionRefusalProtocolUnsupported, refusal.Reason)
		assert.Equal(t, "0.27.3", refusal.UpgradeTo, "protocol %d", older)
	}
	for _, taken := range []uint32{20, workerprotocol.ProtocolVersion} {
		worker.ProtocolVersions = []uint32{taken}
		assert.Nil(t, j.Hello(id, worker), "protocol %d", taken)
	}
}

// The two sides speak the newest protocol both know, whatever the order the
// worker names them in.
func TestJudgeProtocol_IsTheNewestBothSidesKnow(t *testing.T) {
	judge := workerconn.NewJudge("0.27.3", 2, 3)
	for _, c := range []struct {
		worker []uint32
		want   uint32
	}{{[]uint32{2}, 2}, {[]uint32{3}, 3}, {[]uint32{3, 2}, 3}, {[]uint32{2, 3, 4}, 3}, {[]uint32{4}, 0}, {nil, 0}} {
		assert.Equal(t, c.want, judge.Protocol(hello("0.27.3", c.worker...)), "a worker that speaks %v", c.worker)
	}
}

// A refusal names every protocol execution-controller speaks.
func TestJudgeHello_ARefusalNamesEveryProtocolItTakes(t *testing.T) {
	r := workerconn.NewJudge("0.27.3", 2, 3).Hello(acme, hello("0.27.3", 1))
	require.NotNil(t, r)
	assert.Contains(t, r.Message, "execution-controller speaks protocol 2, 3; upgrade the worker to 0.27.3")
}
