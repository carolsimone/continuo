package workerconn_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/pkg/domain/model"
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
