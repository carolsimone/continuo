package http

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/liveness"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// takenPort holds a port for the test's length and returns it.
func takenPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", ":0") //nolint:gosec // G102: the server under test binds every interface, so a taken port must too
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	return ln.Addr().(*net.TCPAddr).Port
}

// freePort returns a port nothing holds.
func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", ":0") //nolint:gosec // G102: the server under test binds every interface, so a free port must be free there too
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	require.NoError(t, ln.Close())
	return port
}

// A taken port is reported by Listen, before the component serves anything.
func TestListen_ATakenPortFailsNamingIt(t *testing.T) {
	port := takenPort(t)
	s := NewServer(strconv.Itoa(port), liveness.NewRegistry(), quietLogger())
	err := s.Listen()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "port")
	assert.Contains(t, err.Error(), strconv.Itoa(port))
}

// Once Listen has bound the port, Start serves the health route on it, and
// Shutdown ends Start with no error.
func TestStart_ServesOnThePortListenBound(t *testing.T) {
	port := freePort(t)
	s := NewServer(strconv.Itoa(port), liveness.NewRegistry(), quietLogger())
	require.NoError(t, s.Listen())
	done := make(chan error, 1)
	go func() { done <- s.Start() }()

	resp, err := http.Get("http://127.0.0.1:" + strconv.Itoa(port) + "/health") //nolint:noctx // test against a local listener
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, s.Shutdown(ctx))
	assert.NoError(t, <-done)
}

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }
