package db

import (
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

func init() { limitUnacknowledged = setUserTimeout }

// setUserTimeout sets TCP_USER_TIMEOUT on a TCP socket before it connects, so
// the limit holds for the opening of the connection too.
func setUserTimeout(network, _ string, socket syscall.RawConn) error {
	if !strings.HasPrefix(network, "tcp") {
		return nil
	}
	var failed error
	err := socket.Control(func(fd uintptr) {
		failed = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT, int(DeadConnectionLimit.Milliseconds()))
	})
	if err != nil {
		return err
	}
	return failed
}
