package main

import (
	"bufio"
	"crypto/tls"
	"crypto/x509"
	"io"
	"log/slog"
	"net"
	"net/http"
	"testing"
)

// connect opens a connection to the proxy at proxyAddr and asks it to
// CONNECT target, failing the test unless the proxy answers 200.
func connect(t *testing.T, proxyAddr, target string) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", proxyAddr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if _, err := io.WriteString(c, "CONNECT "+target+" HTTP/1.1\r\nHost: "+target+"\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	r := bufio.NewReader(c)
	resp, err := http.ReadResponse(r, nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("CONNECT %s: %s", target, resp.Status)
	}
	return c
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return ln
}

// The tunnel port passes bytes both ways to the target the CONNECT names.
func TestTheTunnelPortPassesBytesUnopened(t *testing.T) {
	echo := listen(t)
	go func() {
		c, err := echo.Accept()
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		_, _ = io.Copy(c, c)
	}()
	proxy := listen(t)
	logger := slog.New(slog.DiscardHandler)
	go serve(proxy, func(c net.Conn, target string) { tunnelTo(c, target, logger) }, logger)

	c := connect(t, proxy.Addr().String(), echo.Addr().String())
	if _, err := io.WriteString(c, "ping"); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 4)
	if _, err := io.ReadFull(c, got); err != nil {
		t.Fatal(err)
	}
	if string(got) != "ping" {
		t.Fatalf("got %q through the tunnel, want ping", got)
	}
}

// The inspecting port answers the TLS handshake itself, with a certificate
// for the asked name that its own authority signs.
func TestTheInspectingPortShowsItsOwnCertificate(t *testing.T) {
	a, err := newAuthority()
	if err != nil {
		t.Fatal(err)
	}
	proxy := listen(t)
	logger := slog.New(slog.DiscardHandler)
	go serve(proxy, func(c net.Conn, _ string) { a.answer(c) }, logger)

	c := connect(t, proxy.Addr().String(), "execution-controller:50057")
	tc := tls.Client(c, &tls.Config{ServerName: "execution-controller", InsecureSkipVerify: true}) //nolint:gosec // the test reads the certificate the proxy shows
	if err := tc.Handshake(); err != nil {
		t.Fatal(err)
	}
	leaf := tc.ConnectionState().PeerCertificates[0]
	if leaf.Issuer.CommonName != AuthorityName {
		t.Fatalf("issuer %q, want %q", leaf.Issuer.CommonName, AuthorityName)
	}
	roots := x509.NewCertPool()
	roots.AddCert(a.cert)
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, DNSName: "execution-controller"}); err != nil {
		t.Fatalf("the certificate is not the proxy authority's for the asked name: %v", err)
	}
}
