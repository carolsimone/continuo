package main

import (
	"fmt"
	"net"
	"os"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// closedPort is a TCP port of this machine that takes no connection: Linux
// refuses each one, and macOS answers nothing. The test holds it, so no other
// process gets it meanwhile.
type closedPort struct {
	t      testing.TB
	socket *os.File
	url    string
}

func newClosedPort(t testing.TB) *closedPort {
	t.Helper()
	// A socket with an address that does not listen: the lock keeps it out of
	// the programs other tests start.
	syscall.ForkLock.RLock()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err == nil {
		syscall.CloseOnExec(fd)
	}
	syscall.ForkLock.RUnlock()
	require.NoError(t, err)
	socket := os.NewFile(uintptr(fd), "a closed port")
	t.Cleanup(func() { _ = socket.Close() })
	require.NoError(t, syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}))
	address, err := syscall.Getsockname(fd)
	require.NoError(t, err)
	return &closedPort{t: t, socket: socket, url: fmt.Sprintf("http://127.0.0.1:%d", address.(*syscall.SockaddrInet4).Port)}
}

// listen opens the port. The kernel lets about waiting connections wait until
// the listener accepts them.
func (p *closedPort) listen(waiting int) (net.Listener, error) {
	if err := syscall.Listen(int(p.socket.Fd()), waiting); err != nil {
		return nil, err
	}
	return net.FileListener(p.socket)
}
