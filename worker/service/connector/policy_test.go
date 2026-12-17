package connector_test

import (
	"io"
	"log/slog"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/policy"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/connector"
	"github.com/carolsimone/continuo/worker/service/ports/policytest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// While the worker has no policy file, it reports itself not ready, naming
// the check policy_file, in its Hello and as soon as the file goes missing;
// once the file reads again it reports itself ready, with no heartbeat
// needed, and it reports each change of the check's result once.
func TestAMissingPolicyFileMakesTheWorkerNotReady(t *testing.T) {
	file := policytest.NewFake("ConfigMap continuo-worker-policy, key policy.yaml")
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)), connector.WithPolicy(file))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	hello := recvHello(t, s)
	assert.False(t, hello.Ready, "a worker with no policy file says it is not ready in its Hello")
	assert.Equal(t, "policy_file", hello.FailedCheck)

	read, err := policy.New(nil)
	require.NoError(t, err)
	file.Hold(read)
	c := nextChecks(t, s, 5*time.Second)
	require.NotNil(t, c, "the file that reads again is reported")
	assert.True(t, c.Ready)
	assert.Empty(t, c.FailedCheck)

	file.Unreadable(assert.AnError)
	c = nextChecks(t, s, 5*time.Second)
	require.NotNil(t, c, "the file that cannot be read is reported")
	assert.False(t, c.Ready)
	assert.Equal(t, "policy_file", c.FailedCheck)

	file.Missing()
	c = nextChecks(t, s, 5*time.Second)
	require.NotNil(t, c, "a file that goes from unreadable to missing changes the check's problem, which the worker page shows")
	assert.Equal(t, "policy_file", c.FailedCheck)
	assert.Contains(t, resultOf(c.Results, pkgmodel.WorkerCheckPolicyFile).Problem, "is missing")

	file.Missing()
	assert.Nil(t, nextChecks(t, s, 200*time.Millisecond), "a change that leaves the checks as they were is not reported again")
}

// A missing policy file is named before a clock that is off: the worker
// reports one failed check, and the policy file is the one it cannot work
// without whatever the clock says.
func TestAMissingPolicyFileIsNamedBeforeAClockOff(t *testing.T) {
	file := policytest.NewFake("ConfigMap continuo-worker-policy, key policy.yaml")
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)), connector.WithPolicy(file))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)
	s.incoming <- protocol.Incoming{Heartbeat: &protocol.Heartbeat{SentAt: time.Now().Add(-15 * time.Second)}}
	c := nextChecks(t, s, 5*time.Second)
	require.NotNil(t, c)
	assert.False(t, c.Ready)
	assert.Equal(t, "policy_file", c.FailedCheck)
	assert.InDelta(t, 15.0, c.ClockOffset.Seconds(), 0.2, "the clock offset is reported beside it")
}

// A connector given no policy port holds no policy file: the worker says it
// is not ready in its Hello, as the attempt owner given none refuses every
// Run, so a worker wired without one never looks ready.
func TestAConnectorGivenNoPolicyIsNotReady(t *testing.T) {
	h := newHarness(t, &memoryStore{}, validUnlessEmpty)
	h.conn = connector.New(connector.Config{WorkerID: "worker", Version: "0.27.0", JobCapacity: 8,
		Heartbeat: 20 * time.Millisecond, Silence: 200 * time.Millisecond},
		h.carrier, h.store, staticRegistration{}, slog.New(slog.NewTextHandler(io.Discard, nil)),
		connector.WithRegistrationCheck(validUnlessEmpty), connector.WithRandom(func() float64 { return 0 }))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	hello := recvHello(t, s)
	assert.False(t, hello.Ready)
	assert.Equal(t, "policy_file", hello.FailedCheck)
}
