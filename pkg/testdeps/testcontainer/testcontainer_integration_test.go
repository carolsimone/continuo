//go:build integration

package testcontainer_test

import (
	"context"
	"io"
	"net/netip"
	"regexp"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/testdeps/testcontainer"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const image = "redis:7.2-alpine"

// takenPort returns a port a program listens on in the network of the Docker
// host, until the test ends.
func takenPort(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	c, err := testcontainer.Start(ctx, testcontainers.ContainerRequest{
		Image:      image,
		Entrypoint: []string{"sh", "-c", "nc -lk -p 0 -e cat & until netstat -tlnp 2>/dev/null | grep /nc; do sleep 0.1; done; wait"},
		HostConfigModifier: func(hc *container.HostConfig) {
			hc.NetworkMode = "host"
		},
		WaitingFor: wait.ForLog("LISTEN").WithStartupTimeout(time.Minute),
	})
	testcontainers.CleanupContainer(t, c, testcontainers.StopTimeout(0))
	require.NoError(t, err)
	logs, err := c.Logs(ctx)
	require.NoError(t, err)
	defer func() { _ = logs.Close() }()
	printed, err := io.ReadAll(logs)
	require.NoError(t, err)
	port := regexp.MustCompile(`:([1-9]\d*)\s.*LISTEN`).FindSubmatch(printed)
	require.NotNil(t, port, "netstat printed no port: %q", printed)
	return string(port[1])
}

// Docker refuses to start a container on a port another program listens on.
// Start removes that container and starts one that gets a free port.
func TestStart_StartsAgainWhenAProgramOfTheHostTookThePort(t *testing.T) {
	ctx := context.Background()
	taken := takenPort(t)
	starts := 0

	c, err := testcontainer.Start(ctx, testcontainers.ContainerRequest{
		Image:        image,
		ExposedPorts: []string{"6379/tcp"},
		// The first container asks for the taken port, each later one for any
		// free port.
		HostConfigModifier: func(hc *container.HostConfig) {
			port := taken
			if starts > 0 {
				port = "0"
			}
			hc.PortBindings = network.PortMap{network.MustParsePort("6379/tcp"): {
				{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: port},
			}}
		},
		LifecycleHooks: []testcontainers.ContainerLifecycleHooks{{
			PreStarts: []testcontainers.ContainerHook{func(context.Context, testcontainers.Container) error {
				starts++
				return nil
			}},
		}},
		WaitingFor: wait.ForLog("Ready to accept connections").WithStartupTimeout(time.Minute),
	})
	testcontainers.CleanupContainer(t, c, testcontainers.StopTimeout(0))

	require.NoError(t, err)
	assert.Equal(t, 2, starts)
	port, err := c.MappedPort(ctx, "6379/tcp")
	require.NoError(t, err)
	assert.NotEqual(t, taken, port.Port())
}
