package portbind_test

import (
	"net"
	"strconv"
	"testing"

	"github.com/carolsimone/continuo/pkg/portbind"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A bound port accepts connections at once, before anything serves on it.
func TestListen_BindsThePort(t *testing.T) {
	ln, err := portbind.Listen(0, "gRPC")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	conn, err := net.Dial("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)))
	require.NoError(t, err)
	_ = conn.Close()
}

// A port something else holds fails, and the error names what the port is
// for and its number.
func TestListen_ATakenPortFailsNamingIt(t *testing.T) {
	taken, err := net.Listen("tcp", ":0") //nolint:gosec // G102: portbind binds every interface, so the taken port must too
	require.NoError(t, err)
	t.Cleanup(func() { _ = taken.Close() })
	port := taken.Addr().(*net.TCPAddr).Port

	_, err = portbind.Listen(port, "gRPC")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "listen on gRPC port "+strconv.Itoa(port))
	assert.Contains(t, err.Error(), "address already in use")
}
