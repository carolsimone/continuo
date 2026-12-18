package fileserver_test

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/adapters/fileserver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A taken file port is reported by Listen, before the worker serves anything.
func TestListen_ATakenFilePortFailsNamingIt(t *testing.T) {
	taken, err := net.Listen("tcp", ":0") //nolint:gosec // G102: the server under test binds every interface, so a taken port must too
	require.NoError(t, err)
	t.Cleanup(func() { _ = taken.Close() })
	port := strconv.Itoa(taken.Addr().(*net.TCPAddr).Port)

	err = fileserver.NewServer(port, slog.New(slog.DiscardHandler)).Listen()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "file port :"+port)
}

// Once Listen has bound the port, Start serves the file service it is given
// on it, and Shutdown ends Start with no error.
func TestStart_ServesTheFileServiceOnThePortListenBound(t *testing.T) {
	free, err := net.Listen("tcp", ":0") //nolint:gosec // G102: the server under test binds every interface, so a free port must be free there too
	require.NoError(t, err)
	port := strconv.Itoa(free.Addr().(*net.TCPAddr).Port)
	require.NoError(t, free.Close())

	s := fileserver.NewServer(port, slog.New(slog.DiscardHandler))
	require.NoError(t, s.Listen())
	done := make(chan error, 1)
	go func() { done <- s.Start(&svc{}) }()

	resp, err := http.Get("http://127.0.0.1:" + port + "/files/absent") //nolint:noctx // test against a local listener
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusNotFound, resp.StatusCode, "the file service answers an input no file is stored for")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, s.Shutdown(ctx))
	assert.NoError(t, <-done)
}
