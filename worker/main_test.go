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
