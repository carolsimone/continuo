package connector_test

import (
	"io"
	"log/slog"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/connector"
	"github.com/carolsimone/continuo/worker/service/ports/maxjobsizetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// maxOf is a maximum Job size of memory gibibytes and 4 cores.
func maxOf(gibibytes int64) pkgmodel.MaxJobSizes {
	return pkgmodel.MaxJobSizes{Default: pkgmodel.JobAmounts{MemoryBytes: gibibytes << 30, CPUMillicores: 4000}}
}

// nextMax is the next maximum Job size the worker tells on s, nil when it tells
// none within wait.
func nextMax(t *testing.T, s *fakeStream, wait time.Duration) *pkgmodel.MaxJobSizes {
	t.Helper()
	timeout := time.After(wait)
	for {
		select {
		case m := <-s.sent:
			if m.MaxJobSizes != nil {
				return m.MaxJobSizes
			}
		case <-timeout:
			return nil
		}
	}
}

// The worker tells execution-controller its maximum Job size in Hello and each
// time it changes, once. While it cannot tell the maximum it tells none and is
// not ready, naming the check max_job_size; the last maximum it told stands.
func TestTheWorkerTellsItsMaximumJobSizeWhenItConnectsAndWhenItChanges(t *testing.T) {
	most := maxjobsizetest.NewFake("the key maxJobSize of ConfigMap continuo-worker-settings")
	most.Hold(maxOf(8))
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)), connector.WithMaxJobSize(most))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	hello := recvHello(t, s)
	assert.True(t, hello.Ready)
	require.NotNil(t, hello.MaxJobSizes)
	assert.Equal(t, maxOf(8), *hello.MaxJobSizes)

	most.Hold(maxOf(64))
	told := nextMax(t, s, 5*time.Second)
	require.NotNil(t, told, "the raised maximum is told, with no heartbeat needed")
	assert.Equal(t, maxOf(64), *told)
	assert.Nil(t, nextMax(t, s, 200*time.Millisecond), "it is told once, whatever heartbeats follow")

	most.Unreadable(assert.AnError)
	c := nextChecks(t, s, 5*time.Second)
	require.NotNil(t, c, "a maximum that cannot be read is reported")
	assert.False(t, c.Ready)
	assert.Equal(t, "max_job_size", c.FailedCheck)
	assert.Contains(t, resultOf(c.Results, pkgmodel.WorkerCheckMaxJobSize).Problem, "the worker cannot tell the maximum Job size")
	assert.Nil(t, nextMax(t, s, 200*time.Millisecond), "no maximum is told while the worker cannot tell it")

	most.Hold(maxOf(16))
	told = nextMax(t, s, 5*time.Second)
	require.NotNil(t, told)
	assert.Equal(t, maxOf(16), *told)
}

// A worker that cannot tell its maximum as it connects says none in Hello, and
// tells it once it reads.
func TestAWorkerThatCannotTellItsMaximumSaysNoneInHello(t *testing.T) {
	most := maxjobsizetest.NewFake("the key maxJobSize of ConfigMap continuo-worker-settings")
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)), connector.WithMaxJobSize(most))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	hello := recvHello(t, s)
	assert.False(t, hello.Ready)
	assert.Equal(t, "max_job_size", hello.FailedCheck)
	assert.Nil(t, hello.MaxJobSizes)

	most.Hold(maxOf(8))
	told := nextMax(t, s, 5*time.Second)
	require.NotNil(t, told)
	assert.Equal(t, maxOf(8), *told)
}
