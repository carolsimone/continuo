package main

import (
	"bufio"
	"crypto/tls"
	"crypto/x509"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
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
	go serve(proxy, tunnelOnlyTo(map[string]bool{echo.Addr().String(): true}, logger, newGate()), logger)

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

// The tunnel port refuses, 403, a CONNECT to any target it is not allowed to
// reach, and dials nothing: its published port reaches only the targets
// TUNNEL_TARGETS names.
func TestTheTunnelPortRefusesATargetItIsNotAllowed(t *testing.T) {
	other := listen(t)
	dialled := make(chan struct{}, 1)
	go func() {
		c, err := other.Accept()
		if err != nil {
			return
		}
		_ = c.Close()
		dialled <- struct{}{}
	}()
	proxy := listen(t)
	logger := slog.New(slog.DiscardHandler)
	go serve(proxy, tunnelOnlyTo(map[string]bool{"execution-controller:50057": true}, logger, newGate()), logger)

	c, err := net.Dial("tcp", proxy.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	target := other.Addr().String()
	if _, err := io.WriteString(c, "CONNECT "+target+" HTTP/1.1\r\nHost: "+target+"\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	if err := c.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(c), nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("CONNECT %s: %s, want 403 Forbidden", target, resp.Status)
	}
	select {
	case <-dialled:
		t.Fatalf("the proxy dialled %s, which it is not allowed to reach", target)
	case <-time.After(200 * time.Millisecond):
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

// recorder accepts one connection, records every byte it receives, and
// sends the client what is written to send.
type recorder struct {
	got  chan []byte
	send chan string
}

func newRecorder(t *testing.T) (*recorder, net.Listener) {
	t.Helper()
	ln := listen(t)
	r := &recorder{got: make(chan []byte, 16), send: make(chan string, 1)}
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		go func() {
			for s := range r.send {
				_, _ = io.WriteString(c, s)
			}
		}()
		buf := make([]byte, 64)
		for {
			n, err := c.Read(buf)
			if n > 0 {
				r.got <- append([]byte(nil), buf[:n]...)
			}
			if err != nil {
				return
			}
		}
	}()
	return r, ln
}

// While held, the bytes a client sends wait in the tunnel and the target
// gets none, while the target's bytes still reach the client; release closes
// the held tunnel, so what it held never arrives, and a new tunnel passes
// bytes again.
func TestHoldKeepsTheClientsBytesAndReleaseDropsThem(t *testing.T) {
	g := newGate()
	proxy := listen(t)
	logger := slog.New(slog.DiscardHandler)
	go serve(proxy, func(c net.Conn, target string) { tunnelTo(c, target, logger, g) }, logger)
	rec, target := newRecorder(t)
	c := connect(t, proxy.Addr().String(), target.Addr().String())

	g.hold()
	if _, err := io.WriteString(c, "accepted"); err != nil {
		t.Fatal(err)
	}
	select {
	case b := <-rec.got:
		t.Fatalf("the target got %q while the tunnel was held", b)
	case <-time.After(200 * time.Millisecond):
	}
	rec.send <- "intent"
	got := make([]byte, len("intent"))
	if _, err := io.ReadFull(c, got); err != nil || string(got) != "intent" {
		t.Fatalf("the client got %q, %v while held; want the target's bytes", got, err)
	}

	g.release()
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("the held tunnel stays open after release")
	}
	select {
	case b := <-rec.got:
		t.Fatalf("the target got %q, which the released tunnel held", b)
	case <-time.After(200 * time.Millisecond):
	}

	echo := listen(t)
	go func() {
		e, err := echo.Accept()
		if err != nil {
			return
		}
		defer func() { _ = e.Close() }()
		_, _ = io.Copy(e, e)
	}()
	fresh := connect(t, proxy.Addr().String(), echo.Addr().String())
	if _, err := io.WriteString(fresh, "ping"); err != nil {
		t.Fatal(err)
	}
	back := make([]byte, 4)
	if _, err := io.ReadFull(fresh, back); err != nil || string(back) != "ping" {
		t.Fatalf("a tunnel after release got %q, %v; want ping", back, err)
	}
}

// The control port holds and releases on POST, and refuses other methods.
func TestTheControlPortHoldsAndReleases(t *testing.T) {
	g := newGate()
	srv := httptest.NewServer(controlHandler(g, slog.New(slog.DiscardHandler)))
	t.Cleanup(srv.Close)

	for _, c := range []struct {
		method, path string
		status       int
		held         bool
	}{
		{http.MethodGet, "/hold", http.StatusMethodNotAllowed, false},
		{http.MethodPost, "/hold", http.StatusOK, true},
		{http.MethodPost, "/release", http.StatusOK, false},
		{http.MethodPost, "/other", http.StatusNotFound, false},
	} {
		req, err := http.NewRequest(c.method, srv.URL+c.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != c.status {
			t.Errorf("%s %s: %d, want %d", c.method, c.path, resp.StatusCode, c.status)
		}
		if g.isHeld() != c.held {
			t.Errorf("after %s %s held is %v, want %v", c.method, c.path, g.isHeld(), c.held)
		}
	}
}
