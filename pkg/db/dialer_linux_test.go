package db_test

import (
	"context"
	"net"
	"syscall"
	"testing"
	"time"

	pkgdb "github.com/carolsimone/continuo/pkg/db"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// Each way the driver opens a connection gives a socket with the same limits, as
// Linux reads them back.
func TestDialer_LimitsEveryConnectionItOpens(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = lis.Close() }()
	d := pkgdb.NewDialer()
	for name, dial := range map[string]func(network, address string) (net.Conn, error){
		"Dial": d.Dial,
		"DialTimeout": func(network, address string) (net.Conn, error) {
			return d.DialTimeout(network, address, time.Second)
		},
		"DialContext": func(network, address string) (net.Conn, error) {
			return d.DialContext(context.Background(), network, address)
		},
	} {
		t.Run(name, func(t *testing.T) {
			c, err := dial("tcp", lis.Addr().String())
			require.NoError(t, err)
			defer func() { _ = c.Close() }()
			raw, err := c.(syscall.Conn).SyscallConn()
			require.NoError(t, err)
			got := map[string]int{}
			require.NoError(t, raw.Control(func(fd uintptr) {
				for option, at := range map[string][2]int{
					"TCP_USER_TIMEOUT": {unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT},
					"SO_KEEPALIVE":     {unix.SOL_SOCKET, unix.SO_KEEPALIVE},
					"TCP_KEEPIDLE":     {unix.IPPROTO_TCP, unix.TCP_KEEPIDLE},
					"TCP_KEEPINTVL":    {unix.IPPROTO_TCP, unix.TCP_KEEPINTVL},
				} {
					value, err := unix.GetsockoptInt(int(fd), at[0], at[1])
					assert.NoError(t, err, option)
					got[option] = value
				}
			}))
			assert.Equal(t, map[string]int{"TCP_USER_TIMEOUT": 10_000, "SO_KEEPALIVE": 1, "TCP_KEEPIDLE": 5, "TCP_KEEPINTVL": 5}, got)
		})
	}
}

// A Postgres reached through a Unix socket has no network to lose.
func TestDialer_OpensAUnixSocket(t *testing.T) {
	path := t.TempDir() + "/s"
	lis, err := net.Listen("unix", path)
	require.NoError(t, err)
	defer func() { _ = lis.Close() }()

	c, err := pkgdb.NewDialer().Dial("unix", path)

	require.NoError(t, err)
	_ = c.Close()
}
