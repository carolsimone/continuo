package telemetryport_test

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/worker/adapters/telemetryport"
	"github.com/carolsimone/continuo/worker/service/telemetrysends"
)

// A taken telemetry port is reported by Listen, before the worker serves
// anything.
func TestListen_ATakenTelemetryPortFailsNamingIt(t *testing.T) {
	taken, err := net.Listen("tcp", ":0") //nolint:gosec // G102: the server under test binds every interface, so a taken port must too
	require.NoError(t, err)
	t.Cleanup(func() { _ = taken.Close() })
	port := strconv.Itoa(taken.Addr().(*net.TCPAddr).Port)

	err = telemetryport.NewServer(port, slog.New(slog.DiscardHandler)).Listen()

	require.Error(t, err)
	assert.Contains(t, err.Error(), "telemetry port "+port)
}

// Once Listen has bound the port, Start serves it, and Shutdown ends Start with
// no error.
func TestStart_ServesTheTelemetryPortListenBound(t *testing.T) {
	r := newRig(t, telemetrysends.Config{})
	free, err := net.Listen("tcp", ":0") //nolint:gosec // G102: the server under test binds every interface, so a free port must be free there too
	require.NoError(t, err)
	port := strconv.Itoa(free.Addr().(*net.TCPAddr).Port)
	require.NoError(t, free.Close())
	s := telemetryport.NewServer(port, slog.New(slog.DiscardHandler))
	require.NoError(t, s.Listen())
	done := make(chan error, 1)
	go func() { done <- s.Start(r.port) }()
	r.url = "http://127.0.0.1:" + port

	r.takes(t, "job-1-x")
	assert.Equal(t, http.StatusUnauthorized, r.send(t, nodetelemetry.PortMetricsPath, "", usage(t)).status)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, s.Shutdown(ctx))
	assert.NoError(t, within(t, done, "Start never returned"))
}
