//go:build integration

package testcontainer_test

import (
	"context"
	"io"
	"net/netip"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/testdeps"
	"github.com/carolsimone/continuo/pkg/testdeps/testcontainer"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const image = "redis:7.2-alpine"

// takenPort returns a port a program listens on at 127.0.0.1 of the Docker host,
// until the test ends.
func takenPort(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	c, err := testcontainer.Start(ctx, testcontainers.ContainerRequest{
		Image:      image,
		Entrypoint: []string{"sh", "-c", "nc -lk -s 127.0.0.1 -p 0 -e cat & until netstat -tlnp 2>/dev/null | grep /nc; do sleep 0.1; done; wait"},
		HostConfigModifier: func(hc *container.HostConfig) {
			hc.NetworkMode = "host"
		},
		WaitingFor: wait.ForLog("LISTEN").WithStartupTimeout(time.Minute),
	})
	testcontainers.CleanupContainer(t, c, testcontainers.StopTimeout(0))
	if err != nil {
		testdeps.Unavailable(t, "Docker starts no container: %v", err)
	}
	logs, err := c.Logs(ctx)
	require.NoError(t, err)
	defer func() { _ = logs.Close() }()
	printed, err := io.ReadAll(logs)
	require.NoError(t, err)
	port := regexp.MustCompile(`127\.0\.0\.1:([1-9]\d*)\s.*LISTEN`).FindSubmatch(printed)
	require.NotNil(t, port, "netstat printed no port of the loopback address: %q", printed)
	return string(port[1])
}

// Docker refuses to start a container on a port another program listens on.
// Start removes that container and starts one that gets a free port and the same
// files.
func TestStart_StartsAgainWhenAProgramOfTheHostTookThePort(t *testing.T) {
	ctx := context.Background()
	taken := takenPort(t)
	var started []string

	c, err := testcontainer.Start(ctx, testcontainers.ContainerRequest{
		Image:        image,
		ExposedPorts: []string{"6379/tcp"},
		// The first container asks for the taken port, each later one for any
		// free port.
		HostConfigModifier: func(hc *container.HostConfig) {
			port := taken
			if len(started) > 0 {
				port = "0"
			}
			hc.PortBindings = network.PortMap{network.MustParsePort("6379/tcp"): {
				{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: port},
			}}
		},
		LifecycleHooks: []testcontainers.ContainerLifecycleHooks{{
			PreStarts: []testcontainers.ContainerHook{func(_ context.Context, c testcontainers.Container) error {
				started = append(started, c.GetContainerID())
				return nil
			}},
		}},
		Files:      []testcontainers.ContainerFile{{Reader: strings.NewReader("the key"), ContainerFilePath: "/key", FileMode: 0o644}},
		WaitingFor: wait.ForLog("Ready to accept connections").WithStartupTimeout(time.Minute),
	})
	testcontainers.CleanupContainer(t, c, testcontainers.StopTimeout(0))

	require.NoError(t, err)
	require.GreaterOrEqual(t, len(started), 2, "Docker started a container on a taken port")
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	require.NoError(t, err)
	defer func() { _ = docker.Close() }()
	_, err = docker.ContainerInspect(ctx, started[0], client.ContainerInspectOptions{})
	require.True(t, errdefs.IsNotFound(err), "the container on the taken port is still there: %v", err)
	key, err := c.CopyFileFromContainer(ctx, "/key")
	require.NoError(t, err)
	defer func() { _ = key.Close() }()
	content, err := io.ReadAll(key)
	require.NoError(t, err)
	assert.Equal(t, "the key", string(content))
	port, err := c.MappedPort(ctx, "6379/tcp")
	require.NoError(t, err)
	assert.NotEqual(t, taken, port.Port())
}
