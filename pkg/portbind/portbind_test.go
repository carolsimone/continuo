package portbind_test

import (
	"net"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/portbind"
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
	assert.Contains(t, err.Error(), "listen on gRPC port :"+strconv.Itoa(port))
	assert.Contains(t, err.Error(), "address already in use")
}

// ListenAddr binds an address given as text and names it when it is taken.
func TestListenAddr_ATakenAddressFailsNamingIt(t *testing.T) {
	taken, err := portbind.ListenAddr(":0", "health")
	require.NoError(t, err)
	t.Cleanup(func() { _ = taken.Close() })
	addr := ":" + strconv.Itoa(taken.Addr().(*net.TCPAddr).Port)

	_, err = portbind.ListenAddr(addr, "health")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "listen on health port "+addr)
}
