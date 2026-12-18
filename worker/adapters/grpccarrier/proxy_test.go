package grpccarrier_test

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/adapters/grpccarrier"
	"github.com/carolsimone/continuo/worker/domain/identity"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The test proxy's modes, chosen by the host a CONNECT names: a host
// under tunnelHost is tunnelled to 127.0.0.1 at the same port, unopened; a
// host under inspectHost gets a TLS handshake from the proxy itself, with a
// certificate its own authority signs for the name the client asked for, as
// a proxy that inspects traffic answers; a host under inspectTLS12Host gets
// the same from a proxy that speaks TLS 1.2 at most.
const (
	tunnelHost          = "tunnel.proxy.test"
	inspectHost         = "inspect.proxy.test"
	inspectTLS12Host    = "inspect-tls12.proxy.test"
	inspectingAuthority = "test inspecting proxy"
)

// testProxy is the forward proxy every test of this package dials through:
// TestMain names it in HTTPS_PROXY before any test runs, because gRPC reads
// the proxy setting once per process. Addresses on 127.0.0.1 never go through
// a proxy, so the tests that dial the fake execution-controller directly are
// unaffected.
var testProxy *connectProxy

func TestMain(m *testing.M) {
	p, err := startConnectProxy()
	if err != nil {
		log.Fatalf("start the test proxy: %v", err)
	}
	testProxy = p
	if err := os.Setenv("HTTPS_PROXY", "http://"+p.addr); err != nil {
		log.Fatalf("set HTTPS_PROXY: %v", err)
	}
	code := m.Run()
	_ = p.ln.Close()
	os.Exit(code)
}

// connectProxy is a forward proxy that answers CONNECT and records every host
// it was asked for.
type connectProxy struct {
	ln   net.Listener
	addr string
	ca   *x509.Certificate
	key  *ecdsa.PrivateKey

	mu       sync.Mutex
	connects []string
}

func startConnectProxy() (*connectProxy, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: inspectingAuthority}, IsCA: true,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(48 * time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	ca, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &connectProxy{ln: ln, addr: ln.Addr().String(), ca: ca, key: key}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go p.serve(c)
		}
	}()
	return p, nil
}

func (p *connectProxy) serve(c net.Conn) {
	defer func() { _ = c.Close() }()
	req, err := http.ReadRequest(bufio.NewReader(c))
	if err != nil || req.Method != http.MethodConnect {
		return
	}
	p.mu.Lock()
	p.connects = append(p.connects, req.Host)
	p.mu.Unlock()
	host, port, err := net.SplitHostPort(req.Host)
	if err != nil {
		return
	}
	switch host {
	case tunnelHost:
		up, err := net.Dial("tcp", net.JoinHostPort("127.0.0.1", port))
		if err != nil {
			_, _ = io.WriteString(c, "HTTP/1.1 502 Bad Gateway\r\n\r\n")
			return
		}
		defer func() { _ = up.Close() }()
		_, _ = io.WriteString(c, "HTTP/1.1 200 Connection established\r\n\r\n")
		done := make(chan struct{}, 2)
		go func() { _, _ = io.Copy(up, c); done <- struct{}{} }()
		go func() { _, _ = io.Copy(c, up); done <- struct{}{} }()
		<-done
	case inspectHost, inspectTLS12Host:
		_, _ = io.WriteString(c, "HTTP/1.1 200 Connection established\r\n\r\n")
		cfg := &tls.Config{MinVersion: tls.VersionTLS12, GetCertificate: p.mint}
		if host == inspectTLS12Host {
			cfg.MaxVersion = tls.VersionTLS12 //nolint:gosec // G402: this proxy speaks TLS 1.2 at most, so the test can check the worker names it
		}
		_ = tls.Server(c, cfg).Handshake()
	}
}

// mint signs, with the proxy's own authority, a certificate for the name the
// client asked for.
func (p *connectProxy) mint(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject: pkix.Name{CommonName: hello.ServerName}, DNSNames: []string{hello.ServerName},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}, p.ca, &key.PublicKey, p.key)
	if err != nil {
		return nil, err
	}
	return &tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, nil
}

// connectsTo counts the CONNECTs the proxy got for hostport.
func (p *connectProxy) connectsTo(hostport string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, h := range p.connects {
		if h == hostport {
			n++
		}
	}
	return n
}

func portOf(t *testing.T, addr string) string {
	t.Helper()
	_, port, err := net.SplitHostPort(addr)
	require.NoError(t, err)
	return port
}

// Through a proxy that tunnels, the worker registers and connects: gRPC
// follows HTTPS_PROXY, and the proxy only passes the encrypted bytes on.
func TestTheWorkerConnectsThroughATunnellingProxy(t *testing.T) {
	f := startFakeEC(t)
	target := net.JoinHostPort(tunnelHost, portOf(t, f.addr))
	store := &memoryStore{}
	runWorkerThrough(t, f, grpccarrier.New(target, "execution-controller", testProxy.addr), store)

	require.Eventually(t, func() bool { _, _, hb := f.counts(); return hb >= 3 }, 10*time.Second, 10*time.Millisecond)

	regs, hellos, _ := f.counts()
	assert.Equal(t, 1, regs)
	assert.Equal(t, 1, hellos)
	assert.Equal(t, 2, testProxy.connectsTo(target), "Register and the control stream each go through the proxy")
}

// Through a proxy that opens the traffic, the connection never opens: neither
// Register nor the control stream reaches execution-controller, and the error
// says that a proxy inspects the traffic, naming the address, the proxy and
// the authority that signed the certificate the worker received. It is no
// refused certificate, so the worker does not register again over it.
func TestAnInspectingProxyIsNamedAndTheConnectionNeverOpens(t *testing.T) {
	f := startFakeEC(t)
	target := net.JoinHostPort(inspectHost, portOf(t, f.addr))
	c := grpccarrier.New(target, "execution-controller", "proxy.acme.internal:3128")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	want := fmt.Sprintf("a proxy inspects traffic to %s; add it to the inspection exclusion list "+
		"(proxy proxy.acme.internal:3128; the certificate received is issued by \"CN=%s\")", target, inspectingAuthority)

	_, _, err := c.Register(ctx, f.caPEM, "worker", "tok", []byte("csr"))
	var inspected *ports.InspectedError
	require.ErrorAs(t, err, &inspected)
	assert.Equal(t, ports.InspectedError{Address: target, Proxy: "proxy.acme.internal:3128", Issuer: "CN=" + inspectingAuthority}, *inspected)
	assert.Equal(t, want, err.Error())

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	_, err = c.Open(ctx, f.caPEM, identity.Identity{
		Key:         pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
		Certificate: workerCertificate(t, f, key),
	})
	require.ErrorAs(t, err, &inspected)
	assert.False(t, errors.Is(err, ports.ErrCertificateRefused), "an inspecting proxy is no refused certificate")

	regs, hellos, _ := f.counts()
	assert.Zero(t, regs, "no registration reached execution-controller")
	assert.Zero(t, hellos, "no control stream reached execution-controller")
}

// A certificate the worker certificate authority signed, for another name
// than the one the worker expects, is a setting to fix, not a proxy: the
// error does not say that a proxy inspects the traffic.
func TestAWrongServerNameIsNoInspectingProxy(t *testing.T) {
	f := startFakeEC(t)
	c := grpccarrier.New(f.addr, "another-name", "")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, _, err := c.Register(ctx, f.caPEM, "worker", "tok", []byte("csr"))

	require.Error(t, err)
	var inspected *ports.InspectedError
	assert.False(t, errors.As(err, &inspected), "got %v", err)
	assert.True(t, strings.Contains(err.Error(), "another-name"), "the error names the expected server name: %v", err)
}

// A proxy that inspects traffic but speaks TLS 1.2 at most is named too: the
// worker reads the certificate it shows before it refuses the connection,
// although every connection that opens speaks TLS 1.3.
func TestAnInspectingProxyThatSpeaksTLS12IsNamed(t *testing.T) {
	f := startFakeEC(t)
	target := net.JoinHostPort(inspectTLS12Host, portOf(t, f.addr))
	c := grpccarrier.New(target, "execution-controller", testProxy.addr)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, _, err := c.Register(ctx, f.caPEM, "worker", "tok", []byte("csr"))

	var inspected *ports.InspectedError
	require.ErrorAs(t, err, &inspected)
	assert.Equal(t, "CN="+inspectingAuthority, inspected.Issuer)
	regs, _, _ := f.counts()
	assert.Zero(t, regs)
}

// A server that shows a certificate the worker certificate authority signed
// but speaks TLS 1.2 is no inspecting proxy, and the connection still never
// opens: the worker opens TLS 1.3 only.
func TestATLS12ConnectionNeverOpens(t *testing.T) {
	f := startFakeEC(t, func(c *tls.Config) { c.MinVersion, c.MaxVersion = tls.VersionTLS12, tls.VersionTLS12 })
	c := grpccarrier.New(f.addr, "execution-controller", "")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, _, err := c.Register(ctx, f.caPEM, "worker", "tok", []byte("csr"))

	require.Error(t, err)
	var inspected *ports.InspectedError
	assert.False(t, errors.As(err, &inspected), "got %v", err)
	assert.Contains(t, err.Error(), "TLS 1.3 only")
	regs, _, _ := f.counts()
	assert.Zero(t, regs)
}

// A certificate whose issuer is named like the worker certificate authority
// the worker trusts, but that another key signed, comes from a worker
// certificate authority that changed: it is no proxy, and the error says to
// update the authority in the registration Secret.
func TestAChangedWorkerAuthorityIsNoInspectingProxy(t *testing.T) {
	trusted := startFakeEC(t)
	rotated := startFakeEC(t) // a new authority under the same name
	c := grpccarrier.New(rotated.addr, "execution-controller", "")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, _, err := c.Register(ctx, trusted.caPEM, "worker", "tok", []byte("csr"))

	var inspected *ports.InspectedError
	assert.False(t, errors.As(err, &inspected), "a changed authority is reported as a proxy: %v", err)
	var changed *ports.AuthorityChangedError
	require.ErrorAs(t, err, &changed)
	assert.Equal(t, ports.AuthorityChangedError{Address: rotated.addr, Issuer: "CN=worker CA"}, *changed)
	assert.Equal(t, `the certificate of `+rotated.addr+` names the worker certificate authority "CN=worker CA" but another key signed it: `+
		`the worker certificate authority changed, so put its current ca.crt in the worker's registration Secret`, err.Error())
	regs, _, _ := rotated.counts()
	assert.Zero(t, regs)
}
