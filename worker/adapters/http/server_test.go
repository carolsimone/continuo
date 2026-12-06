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

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", ":0") //nolint:gosec // G102: the server under test binds every interface, so a taken port must too
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()
	return strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
}

// A taken health port is reported by Listen, before the component serves.
func TestListen_FailsWhenPortIsTaken(t *testing.T) {
	taken, err := net.Listen("tcp", ":0") //nolint:gosec // G102: the server under test binds every interface, so a taken port must too
	require.NoError(t, err)
	defer func() { _ = taken.Close() }()

	s := NewServer(strconv.Itoa(taken.Addr().(*net.TCPAddr).Port), liveness.NewRegistry(), slog.Default())
	require.Error(t, s.Listen())
}

func TestServer_ServesHealthOnTheBoundPort(t *testing.T) {
	port := freePort(t)
	s := NewServer(port, liveness.NewRegistry(), slog.Default())
	require.NoError(t, s.Listen())
	done := make(chan error, 1)
	go func() { done <- s.Start() }()

	resp, err := http.Get("http://127.0.0.1:" + port + "/health") //nolint:noctx // test against a local listener
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, s.Shutdown(ctx))
	assert.NoError(t, <-done)
}

// /status shows whether the worker holds a connection execution-controller
// welcomed, and the problem that keeps it from connecting while there is one.
func TestServer_StatusShowsTheConnectionAndItsProblem(t *testing.T) {
	port := freePort(t)
	status := NewStatus("proxy.acme.internal:3128")
	s := NewServer(port, liveness.NewRegistry(), slog.Default(), WithStatus(status))
	require.NoError(t, s.Listen())
	done := make(chan error, 1)
	go func() { done <- s.Start() }()
	get := func() (int, string) {
		resp, err := http.Get("http://127.0.0.1:" + port + "/status") //nolint:noctx // test against a local listener
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		assert.Equal(t, "application/json", resp.Header.Get("Content-Type"))
		return resp.StatusCode, string(body)
	}

	code, body := get()
	assert.Equal(t, http.StatusOK, code)
	assert.JSONEq(t, `{"component":"worker","connection":"closed","proxy":"proxy.acme.internal:3128"}`, body)

	problem := `a proxy inspects traffic to execution-controller:50057; add it to the inspection exclusion list (the certificate received is issued by "CN=Acme")`
	status.Connection("inspected")
	status.Problem(problem)
	_, body = get()
	assert.JSONEq(t, `{"component":"worker","connection":"closed","proxy":"proxy.acme.internal:3128","problem":`+strconv.Quote(problem)+`}`, body)

	status.Problem("")
	status.ConnectionOpen(true)
	_, body = get()
	assert.JSONEq(t, `{"component":"worker","connection":"open","proxy":"proxy.acme.internal:3128"}`, body)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, s.Shutdown(ctx))
	assert.NoError(t, <-done)
}
