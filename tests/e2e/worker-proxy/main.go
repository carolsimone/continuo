// worker-proxy is the forward proxy the e2e suite puts between the worker
// and execution-controller in kind. It answers HTTP CONNECT on two ports:
//
//   - TUNNEL_ADDR (default :3128) tunnels the connection to the host and port
//     the CONNECT names, unopened, as a proxy excluded from inspection does.
//   - INSPECT_ADDR (default :3129) opens the traffic, as a proxy that inspects
//     it does: it answers the TLS handshake itself, with a certificate for the
//     name the client asked for, signed by its own authority, whose name is
//     AuthorityName.
//
// It logs one line per CONNECT to stderr.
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
	logger.Info("worker-proxy listening", "tunnel", tunnel.Addr().String(), "inspect", inspect.Addr().String())
	go serve(tunnel, func(c net.Conn, target string) { tunnelTo(c, target, logger) }, logger)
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

// tunnelTo connects to target and copies bytes both ways, unopened.
func tunnelTo(c net.Conn, target string, logger *slog.Logger) {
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
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(up, c); done <- struct{}{} }()
	go func() { _, _ = io.Copy(c, up); done <- struct{}{} }()
	<-done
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
