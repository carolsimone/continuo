package main

import (
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func TestNameMatchesDirectory(t *testing.T) {
	wd, err := os.Getwd()
	require.NoError(t, err)
	assert.Equal(t, filepath.Base(wd), config.Name)
}

// The worker's own cluster's API server is reached directly even while
// HTTPS_PROXY names a proxy whose NO_PROXY misses the API server's address:
// the proxy never sees a CONNECT for it.
func TestTheInClusterAPIServerIsReachedWithoutTheProxy(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	var connects atomic.Int32
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			connects.Add(1)
			_ = c.Close()
		}
	}()
	t.Setenv("HTTPS_PROXY", "http://"+ln.Addr().String())
	t.Setenv("NO_PROXY", "")
	// 192.0.2.1 is a documentation address nothing answers on.
	cfg := &rest.Config{Host: "https://192.0.2.1:443", Timeout: 500 * time.Millisecond,
		TLSClientConfig: rest.TLSClientConfig{Insecure: true}}
	withoutProxy(cfg)
	clientset, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)

	_, err = clientset.Discovery().ServerVersion()

	require.Error(t, err)
	assert.Zero(t, connects.Load(), "the proxy got a connection for the API server")
}

// The worker's Kubernetes client sends at most the configured requests a
// second, and the configured burst at once, not client-go's 5 and 10, and
// the three API groups the worker calls share that one limit: pods, their
// logs, Secrets, ConfigMaps and quotas (core), Jobs (batch) and access
// reviews (authorization).
func TestTheKubernetesClientHasTheConfiguredRateLimit(t *testing.T) {
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	// 192.0.2.1 is a documentation address nothing answers on; the test sends
	// no request.
	require.NoError(t, os.WriteFile(kubeconfig, []byte(`apiVersion: v1
kind: Config
clusters: [{name: c, cluster: {server: "https://192.0.2.1:6443", insecure-skip-tls-verify: true}}]
users: [{name: u, user: {token: t}}]
contexts: [{name: x, context: {cluster: c, user: u}}]
current-context: x
`), 0o600))
	t.Setenv("KUBECONFIG", kubeconfig)

	clientset, err := kubernetesClient(3, 160)

	require.NoError(t, err)
	limiter := clientset.CoreV1().RESTClient().GetRateLimiter()
	require.NotNil(t, limiter)
	// At 3 a second a token comes back every 333 ms, far longer than the
	// burst takes, so the request after it still finds the bucket empty.
	assert.InDelta(t, 3, limiter.QPS(), 0.001)
	for i := range 160 {
		require.True(t, limiter.TryAccept(), "request %d of the burst goes at once", i+1)
	}
	assert.False(t, limiter.TryAccept(), "the request after the burst waits")
	assert.Same(t, limiter, clientset.BatchV1().RESTClient().GetRateLimiter(), "Jobs share the limit")
	assert.Same(t, limiter, clientset.AuthorizationV1().RESTClient().GetRateLimiter(), "access reviews share the limit")
}
