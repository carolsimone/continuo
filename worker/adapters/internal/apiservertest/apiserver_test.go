//go:build integration

package apiservertest

import (
	"context"
	"os"
	"testing"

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
	var published []string
	for _, c := range apiServer.containers {
		inspected, err := c.Inspect(context.Background())
		require.NoError(t, err)
		for port, bindings := range inspected.NetworkSettings.Ports {
			for _, b := range bindings {
				published = append(published, port.String()+" on "+b.HostIP.String())
			}
		}
	}
	assert.Equal(t, []string{"6443/tcp on 127.0.0.1"}, published)
}
