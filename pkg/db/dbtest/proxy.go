//go:build linux

// Package dbtest lets a test end the network under a connection to Postgres
// without a word, as when a machine is lost or a firewall forgets the
// connection: a Proxy stands between the code under test and the real Postgres.
//
// It is built on Linux only, because it uses socket options of Linux, and so are
// the tests that use it. On a Mac, build a package's tests for Linux and run
// them in a container on the network of the test Postgres:
//
//	CGO_ENABLED=0 GOOS=linux go test -c -tags integration -o db.test ./db
package dbtest

import (
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// Proxy passes each connection made to it through to a real Postgres, until its
// test cuts it.
type Proxy struct {
	t        testing.TB
	postgres string
	listener *net.TCPListener

	mu sync.Mutex
	// passing holds the connections that pass through, and cut those whose
	// network has ended.
	passing map[*link]struct{}
	cut     []*link
}

// link is one connection through the proxy: the proxy's socket towards the
// client and its socket towards Postgres.
type link struct{ client, postgres *net.TCPConn }

func (l *link) sockets() []*net.TCPConn { return []*net.TCPConn{l.client, l.postgres} }

func (l *link) close() {
	for _, s := range l.sockets() {
		_ = s.Close()
	}
}

// NewProxy starts a Proxy in front of the Postgres cfg names and returns it with
// cfg, changed to connect through it. It stops when the test ends.
func NewProxy(t testing.TB, cfg pkgconfig.PostgresConfig) (*Proxy, pkgconfig.PostgresConfig) {
	t.Helper()
	// The proxy's own sockets send no keep-alive probes: the probes of a cut
	// connection would still reach the other side and break the silence. Go
	// listens with multipath TCP unless told not to, and Linux refuses the
	// option that silences a socket on such a one.
	listen := net.ListenConfig{KeepAlive: -1}
	listen.SetMultipathTCP(false)
	l, err := listen.Listen(context.Background(), "tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	p := &Proxy{t: t, postgres: directAddress(cfg), listener: l.(*net.TCPListener), passing: map[*link]struct{}{}}
	t.Cleanup(p.stop)
	go p.serve()
	addr := p.listener.Addr().(*net.TCPAddr)
	cfg.Host, cfg.Port = addr.IP.String(), addr.Port
	return p, cfg
}

// directAddress is an address of the Postgres cfg names that leads to it with
// nothing in between. A port Docker publishes is served, on the loopback address,
// by a proxy of Docker's own, which would answer Postgres in place of the side
// that a cut silences. On any other address of the machine Linux passes the
// packets on to the container.
func directAddress(cfg pkgconfig.PostgresConfig) string {
	port := strconv.Itoa(cfg.Port)
	given := net.JoinHostPort(cfg.Host, port)
	if ip := net.ParseIP(cfg.Host); cfg.Host != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return given
	}
	own, err := net.InterfaceAddrs()
	if err != nil {
		return given
	}
	for _, a := range own {
		ip, ok := a.(*net.IPNet)
		if !ok || ip.IP.To4() == nil || !ip.IP.IsGlobalUnicast() {
			continue
		}
		address := net.JoinHostPort(ip.IP.String(), port)
		if c, err := net.DialTimeout("tcp", address, time.Second); err == nil {
			_ = c.Close()
			return address
		}
	}
	return given
}

// CutConnections ends the network under every connection that passes through
// now: whatever a side sends is dropped and never acknowledged, and neither side
// is told. A connection opened later passes through.
func (p *Proxy) CutConnections() {
	p.t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	for l := range p.passing {
		// Linux would send again what a side has not acknowledged yet, and
		// break the silence.
		for _, s := range l.sockets() {
			for began := time.Now(); unacknowledged(p.t, s) > 0; time.Sleep(time.Millisecond) {
				require.Less(p.t, time.Since(began), 5*time.Second, "everything the proxy sent is acknowledged before the cut")
			}
		}
		for _, s := range l.sockets() {
			dropIncoming(p.t, s)
		}
		delete(p.passing, l)
		p.cut = append(p.cut, l)
	}
}

// DropNewConnections makes the proxy drop every attempt to open a connection
// without an answer, until TakeNewConnections. Open connections go on.
func (p *Proxy) DropNewConnections() {
	p.t.Helper()
	dropIncoming(p.t, p.listener)
}

// TakeNewConnections ends DropNewConnections.
func (p *Proxy) TakeNewConnections() {
	p.t.Helper()
	dropBelow(p.t, p.listener, 0)
}

// serve takes connections until the proxy stops.
func (p *Proxy) serve() {
	dialer := net.Dialer{KeepAlive: -1}
	for {
		client, err := p.listener.AcceptTCP()
		if err != nil {
			return
		}
		postgres, err := dialer.Dial("tcp", p.postgres)
		if err != nil {
			_ = client.Close()
			continue
		}
		l := &link{client: client, postgres: postgres.(*net.TCPConn)}
		p.mu.Lock()
		p.passing[l] = struct{}{}
		p.mu.Unlock()
		go p.pass(l, l.client, l.postgres)
		go p.pass(l, l.postgres, l.client)
	}
}

// pass copies what from receives to to until one of them closes, which ends the
// connection on both sides. A cut connection receives nothing, not even that its
// other side closed, so it stays open until the proxy stops.
func (p *Proxy) pass(l *link, from, to *net.TCPConn) {
	_, _ = io.Copy(to, from)
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.passing, l)
	l.close()
}

func (p *Proxy) stop() {
	_ = p.listener.Close()
	p.mu.Lock()
	defer p.mu.Unlock()
	for l := range p.passing {
		l.close()
	}
	for _, l := range p.cut {
		l.close()
	}
}

// unacknowledged is how many bytes the other side of s has not acknowledged.
func unacknowledged(t testing.TB, s *net.TCPConn) int {
	t.Helper()
	var bytes int
	onSocket(t, s, func(fd int) (err error) {
		bytes, err = unix.IoctlGetInt(fd, unix.SIOCOUTQ)
		return err
	})
	return bytes
}

// dropIncoming makes Linux drop every packet that reaches s, before it
// acknowledges it and without a word to the sender.
func dropIncoming(t testing.TB, s syscall.Conn) {
	t.Helper()
	// Linux sends a packet with a time to live of 64 unless told otherwise, so
	// none reaches s with the highest one there is.
	dropBelow(t, s, 255)
}

// dropBelow makes Linux drop every packet that reaches s with a time to live
// below ttl. Unlike a filter on the socket, it needs no rights on any Linux.
func dropBelow(t testing.TB, s syscall.Conn, ttl int) {
	t.Helper()
	onSocket(t, s, func(fd int) error {
		return unix.SetsockoptInt(fd, unix.IPPROTO_IP, unix.IP_MINTTL, ttl)
	})
}

func onSocket(t testing.TB, s syscall.Conn, do func(fd int) error) {
	t.Helper()
	raw, err := s.SyscallConn()
	require.NoError(t, err)
	var failed error
	err = raw.Control(func(fd uintptr) { failed = do(int(fd)) })
	require.NoError(t, errors.Join(err, failed))
}
