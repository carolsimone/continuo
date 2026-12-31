package db

import (
	"context"
	"net"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/lib/pq"
)

// DeadConnectionLimit is how long the other side of a Postgres connection may
// stay silent when it owes an answer, before the connection counts as dead. It
// is below the 15 seconds between two renewals of the workers' leases
// (workerprotocol.HeartbeatInterval), so a renewal that fails on a dead
// connection ends before the next one starts. A lower limit would also fail
// statements during a short pause of the network.
const DeadConnectionLimit = 10 * time.Second

// probeAfter is how long a connection may be quiet before each side asks the other
// for a sign of life, and how long it waits between two such probes. Without them
// nothing notices that a connection died while a statement ran or while the
// connection was idle: no sent data is unacknowledged then.
const probeAfter = 5 * time.Second

// tcpUserTimeout is Linux's TCP_USER_TIMEOUT: how many milliseconds sent data
// may stay unacknowledged before Linux ends the connection. The syscall package
// names it on Linux alone, and this file is built on a Mac too.
const tcpUserTimeout = 0x12

// Dialer opens the network connections to Postgres, those of the pool and those
// that LISTEN. The driver does not give up on a connection whose other side is
// gone, whatever limit a statement's context has, so the operating system must.
type Dialer struct{ net.Dialer }

var (
	_ pq.Dialer        = (*Dialer)(nil)
	_ pq.DialerContext = (*Dialer)(nil)
)

// NewDialer returns the Dialer every Postgres connection is opened with.
func NewDialer() *Dialer {
	return &Dialer{net.Dialer{
		Control:         limitUnacknowledged,
		KeepAliveConfig: net.KeepAliveConfig{Enable: true, Idle: probeAfter, Interval: probeAfter},
	}}
}

// DialTimeout opens a connection within timeout.
func (d *Dialer) DialTimeout(network, address string, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return d.DialContext(ctx, network, address)
}

// limitUnacknowledged sets TCP_USER_TIMEOUT on a TCP socket before it connects,
// so the limit holds for the opening of the connection too.
func limitUnacknowledged(network, _ string, socket syscall.RawConn) error {
	if runtime.GOOS != "linux" || !strings.HasPrefix(network, "tcp") {
		return nil
	}
	var failed error
	err := socket.Control(func(fd uintptr) {
		failed = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, tcpUserTimeout, int(DeadConnectionLimit.Milliseconds()))
	})
	if err != nil {
		return err
	}
	return failed
}
