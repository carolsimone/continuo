//go:build integration

package apiservertest

import (
	"context"
	"os"
	"testing"

	dockernetwork "github.com/moby/moby/api/types/network"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	code := m.Run()
	Stop()
	os.Exit(code)
}

// The API server's containers publish the API server's port alone, on the
// loopback interface: each port they publish is one another program can take
// before Docker listens on it.
func TestTheAPIServersContainersPublishOnePort(t *testing.T) {
	Admin(t)
	published := map[string]string{}
	for _, c := range apiServer.containers {
		inspected, err := c.Inspect(context.Background())
		require.NoError(t, err)
		for port, bindings := range inspected.NetworkSettings.Ports {
			for _, b := range bindings {
				published[port.String()+" on "+b.HostIP.String()] = b.HostPort
			}
		}
	}
	require.Len(t, published, 1)
	assert.Contains(t, published, dockernetwork.MustParsePort(serverPort).String()+" on 127.0.0.1")
}
