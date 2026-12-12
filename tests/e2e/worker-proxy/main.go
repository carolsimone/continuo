// worker-proxy is the forward proxy the e2e suite puts between the worker in
// kind and execution-controller. It runs as the docker-compose service
// worker-proxy: the worker reaches the ports it publishes on the host, and it
// dials the target a CONNECT names through compose's DNS. It answers HTTP
// CONNECT on two ports:
//
//   - TUNNEL_ADDR (default :3128) tunnels the connection to the host and port
//     the CONNECT names, unopened, as a proxy excluded from inspection does,
//     when TUNNEL_TARGETS (required, comma-separated host:port) names it; a
//     CONNECT to any other target is answered 403 and dials nothing.
//   - INSPECT_ADDR (default :3129) opens the traffic, as a proxy that inspects
//     it does: it answers the TLS handshake itself, with a certificate for the
//     name the client asked for, signed by its own authority, whose name is
//     AuthorityName.
//
// CONTROL_ADDR (default :3130) lets a test break the tunnels on purpose:
//
//   - POST /hold: from now on no byte a client sends through a tunnel reaches
//     its target; it waits in the tunnel. Bytes from the target still reach
//     the client.
//   - POST /release: every tunnel that was open while held is closed, so the
//     bytes it held are lost, and new tunnels pass bytes both ways again.
//
// It logs one line per CONNECT, hold and release to stderr.
package main

import (
	"bufio"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

// AuthorityName is the common name of the authority that signs the
// certificates the inspecting port shows.
const AuthorityName = "continuo e2e inspecting proxy"

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	authority, err := newAuthority()
	if err != nil {
		logger.Error("make the inspecting authority", "error", err)
		os.Exit(1)
	}
	targets := map[string]bool{}
	for _, t := range strings.Split(os.Getenv("TUNNEL_TARGETS"), ",") {
		if t = strings.TrimSpace(t); t != "" {
			targets[t] = true
		}
	}
	if len(targets) == 0 {
		logger.Error("TUNNEL_TARGETS names no host:port the tunnel port may reach")
		os.Exit(1)
	}
	tunnel, err := net.Listen("tcp", envOr("TUNNEL_ADDR", ":3128"))
	if err != nil {
		logger.Error("listen on the tunnel port", "error", err)
		os.Exit(1)
	}
	inspect, err := net.Listen("tcp", envOr("INSPECT_ADDR", ":3129"))
	if err != nil {
		logger.Error("listen on the inspecting port", "error", err)
		os.Exit(1)
	}
	g := newGate()
	control := &http.Server{Addr: envOr("CONTROL_ADDR", ":3130"), Handler: controlHandler(g, logger), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		if err := control.ListenAndServe(); err != nil {
			logger.Error("serve the control port", "error", err)
			os.Exit(1)
		}
	}()
	logger.Info("worker-proxy listening", "tunnel", tunnel.Addr().String(), "inspect", inspect.Addr().String(), "control", control.Addr)
	go serve(tunnel, tunnelOnlyTo(targets, logger, g), logger)
	serve(inspect, func(c net.Conn, _ string) { authority.answer(c) }, logger)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// serve accepts connections on ln, reads each one's CONNECT, answers 200 and
// hands the connection and the target it names to handle.
func serve(ln net.Listener, handle func(net.Conn, string), logger *slog.Logger) {
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		go func() {
			defer func() { _ = c.Close() }()
			req, err := http.ReadRequest(bufio.NewReader(c))
			if err != nil || req.Method != http.MethodConnect {
				_, _ = io.WriteString(c, "HTTP/1.1 405 Method Not Allowed\r\n\r\n")
				return
			}
			logger.Info("CONNECT", "port", ln.Addr().String(), "target", req.Host, "from", c.RemoteAddr().String())
			handle(c, req.Host)
		}()
	}
}

// tunnelOnlyTo returns the tunnel port's handler: a CONNECT to a target in
// allowed is tunnelled (tunnelTo); any other is answered 403 and dials
// nothing, so the published port reaches no other service of the compose
// network.
func tunnelOnlyTo(allowed map[string]bool, logger *slog.Logger, g *gate) func(net.Conn, string) {
	return func(c net.Conn, target string) {
		if !allowed[target] {
			logger.Warn("CONNECT refused: the target is not allowed", "target", target)
			_, _ = io.WriteString(c, "HTTP/1.1 403 Forbidden\r\n\r\n")
			return
		}
		tunnelTo(c, target, logger, g)
	}
}

// tunnelTo connects to target and copies bytes both ways, unopened; g decides
// whether the client's bytes go on (see gate).
func tunnelTo(c net.Conn, target string, logger *slog.Logger, g *gate) {
	up, err := net.DialTimeout("tcp", target, 10*time.Second)
	if err != nil {
		logger.Warn("dial the CONNECT target", "target", target, "error", err)
		_, _ = io.WriteString(c, "HTTP/1.1 502 Bad Gateway\r\n\r\n")
		return
	}
	defer func() { _ = up.Close() }()
	if _, err := io.WriteString(c, "HTTP/1.1 200 Connection established\r\n\r\n"); err != nil {
		return
	}
	t := g.open(c, up)
	defer g.closed(t)
	done := make(chan struct{}, 2)
	go func() { g.copyUp(t, up, c); done <- struct{}{} }()
	go func() { _, _ = io.Copy(c, up); done <- struct{}{} }()
	<-done
}

// gate is what the control port asks of every tunnel. While it is held, a
// byte a client sends waits in its tunnel and never reaches the target, and
// every tunnel open meanwhile is marked; release closes each marked tunnel,
// so the bytes it held are lost, and lets new tunnels pass bytes again.
type gate struct {
	mu      sync.Mutex
	cond    *sync.Cond
	held    bool
	tunnels map[*tunnel]bool
}

// tunnel is one open tunnel: the client's connection and the target's, and
// whether it was open while the gate was held.
type tunnel struct {
	client, target net.Conn
	marked, cut    bool
}

func newGate() *gate {
	g := &gate{tunnels: map[*tunnel]bool{}}
	g.cond = sync.NewCond(&g.mu)
	return g
}

func (g *gate) open(client, target net.Conn) *tunnel {
	g.mu.Lock()
	defer g.mu.Unlock()
	t := &tunnel{client: client, target: target, marked: g.held}
	g.tunnels[t] = true
	return t
}

func (g *gate) closed(t *tunnel) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.tunnels, t)
}

// hold keeps every client's bytes from their targets until release.
func (g *gate) hold() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.held = true
	for t := range g.tunnels {
		t.marked = true
	}
}

// release closes every tunnel that was open while held and lets bytes pass.
func (g *gate) release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.held = false
	for t := range g.tunnels {
		if t.marked {
			t.cut = true
			_ = t.client.Close()
			_ = t.target.Close()
		}
	}
	g.cond.Broadcast()
}

func (g *gate) isHeld() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.held
}

// pass waits while the gate is held and reports whether the bytes t read
// may go on: not once release cut t.
func (g *gate) pass(t *tunnel) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	for g.held && !t.cut {
		g.cond.Wait()
	}
	return !t.cut
}

// copyUp copies the client's bytes to the target, each read only once the
// gate lets it pass.
func (g *gate) copyUp(t *tunnel, dst io.Writer, src io.Reader) {
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if !g.pass(t) {
				return
			}
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// controlHandler serves the control port: POST /hold and POST /release.
func controlHandler(g *gate, logger *slog.Logger) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /hold", func(w http.ResponseWriter, _ *http.Request) {
		g.hold()
		logger.Info("holding every client's bytes")
		_, _ = io.WriteString(w, "held\n")
	})
	mux.HandleFunc("POST /release", func(w http.ResponseWriter, _ *http.Request) {
		g.release()
		logger.Info("released: the tunnels open while held are closed")
		_, _ = io.WriteString(w, "released\n")
	})
	return mux
}

// authority signs the certificates the inspecting port shows.
type authority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newAuthority() (*authority, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: AuthorityName}, IsCA: true,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(10 * 365 * 24 * time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	return &authority{cert: cert, key: key}, nil
}

// answer answers the CONNECT with 200 and then the client's TLS handshake
// itself, as a proxy that inspects the traffic does.
func (a *authority) answer(c net.Conn) {
	if _, err := io.WriteString(c, "HTTP/1.1 200 Connection established\r\n\r\n"); err != nil {
		return
	}
	_ = c.SetDeadline(time.Now().Add(30 * time.Second))
	_ = tls.Server(c, &tls.Config{MinVersion: tls.VersionTLS12, GetCertificate: a.mint}).Handshake()
}

// mint signs a certificate for the name the client asked for.
func (a *authority) mint(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject: pkix.Name{CommonName: hello.ServerName}, DNSNames: []string{hello.ServerName},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}, a.cert, &key.PublicKey, a.key)
	if err != nil {
		return nil, err
	}
	return &tls.Certificate{Certificate: [][]byte{der, a.cert.Raw}, PrivateKey: key}, nil
}
