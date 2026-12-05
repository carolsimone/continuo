package workergrpc

import (
	"errors"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The worker port accepts new connections no faster than its limit, so a
// burst of reconnects waits in the listen queue before its TLS handshakes.
func TestTheListenerAcceptsNoFasterThanItsLimit(t *testing.T) {
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	l := newLimitedListener(inner, 5, 1)
	defer l.Close()
	for range 3 {
		c, err := net.Dial("tcp", inner.Addr().String())
		require.NoError(t, err)
		defer c.Close()
	}

	start := time.Now()
	for range 3 {
		c, err := l.Accept()
		require.NoError(t, err)
		_ = c.Close()
	}

	assert.GreaterOrEqual(t, time.Since(start), 350*time.Millisecond, "three connections at five a second, in bursts of one, take 400 ms")
}

// Closing the listener ends a wait for the limit.
func TestClosingTheListenerEndsAWaitForTheLimit(t *testing.T) {
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	l := newLimitedListener(inner, 0.001, 1)
	l.limiter.Allow() // spend the one token

	done := make(chan error, 1)
	go func() { _, err := l.Accept(); done <- err }()
	time.Sleep(50 * time.Millisecond)
	require.NoError(t, l.Close())

	select {
	case err := <-done:
		assert.True(t, errors.Is(err, net.ErrClosed))
	case <-time.After(5 * time.Second):
		t.Fatal("Accept kept waiting after Close")
	}
}
