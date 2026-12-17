package connector_test

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/connector"
	"github.com/carolsimone/continuo/worker/service/ports/pausetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// While the customer has paused the worker, it reports itself not ready,
// naming the check pause, in its Hello; once the pause ends it reports
// itself ready, and a new pause is reported at once, with no heartbeat
// needed. The pause is listed first, with its problem.
func TestAPausedWorkerReportsItselfNotReadyNamingThePause(t *testing.T) {
	pause := pausetest.NewFake("the key paused of ConfigMap continuo-worker-settings")
	pause.Pause()
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)),
		connector.WithPolicy(holdingPolicy(t)), connector.WithPause(pause))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	hello := recvHello(t, s)
	assert.False(t, hello.Ready, "a paused worker says it is not ready in its Hello")
	assert.Equal(t, "pause", hello.FailedCheck)
	require.NotEmpty(t, hello.Results)
	first := hello.Results[0]
	assert.Equal(t, "pause", string(first.Check))
	assert.False(t, first.Passed)
	assert.Equal(t, "paused by the customer (the key paused of ConfigMap continuo-worker-settings is true)", first.Problem)
	assert.True(t, first.CheckedAt.IsZero(), "the worker watches the switch rather than runs it")

	pause.Unpause()
	c := nextChecks(t, s, 5*time.Second)
	require.NotNil(t, c, "the end of the pause is reported")
	assert.True(t, c.Ready)
	assert.Empty(t, c.FailedCheck)
	assert.True(t, c.Results[0].Passed)

	pause.Pause()
	c = nextChecks(t, s, 5*time.Second)
	require.NotNil(t, c, "a new pause is reported at once")
	assert.False(t, c.Ready)
	assert.Equal(t, "pause", c.FailedCheck)
}
