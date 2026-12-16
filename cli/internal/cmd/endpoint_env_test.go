package cmd

import (
	"bytes"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// CONTINUO_RUN_CONTROLLER_ADDR is the address every run command dials: with no
// --endpoint, a command pointed at an address nothing listens on fails with
// the dial error naming that address.
func TestRunControllerAddrEnv_IsTheAddressRunCommandsDial(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())

	t.Setenv("CONTINUO_RUN_CONTROLLER_ADDR", addr)
	t.Setenv("CONTINUO_TIMEOUT", "1s")

	var out, errBuf bytes.Buffer
	exit := executeWith([]string{"run", "show", "00000000-0000-0000-0000-000000000000"}, &out, &errBuf)

	assert.Equal(t, 5, exit, "stdout: %s", out.String())
	assert.Contains(t, out.String(), addr)
}

// CONTINUO_RELEASE_CONTROLLER_ADDR is the address release commands dial: with
// no --release-endpoint, a command pointed at an address nothing listens on
// fails with the dial error naming that address.
func TestReleaseControllerAddrEnv_IsTheAddressReleaseCommandsDial(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())

	t.Setenv("CONTINUO_RELEASE_CONTROLLER_ADDR", addr)
	t.Setenv("CONTINUO_TIMEOUT", "1s")

	var out, errBuf bytes.Buffer
	exit := executeWith([]string{"release", "notices", "rel-a1b2c3d-201"}, &out, &errBuf)

	assert.Equal(t, 5, exit, "stdout: %s", out.String())
	assert.Contains(t, out.String(), addr)
}

// CONTINUO_EXECUTION_CONTROLLER_ADDR is the address a failed-log erasure calls first:
// with no --execution-endpoint, a failed-log erasure pointed at an address nothing
// listens on fails with the dial error naming that address.
func TestExecutionControllerAddrEnv_IsTheAddressEraseCommandsDialFirst(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())

	t.Setenv("CONTINUO_EXECUTION_CONTROLLER_ADDR", addr)
	t.Setenv("CONTINUO_TIMEOUT", "1s")

	var out, errBuf bytes.Buffer
	exit := executeWith([]string{"erase", "tenant", "default", "--reason", "ticket 4711", "--dry-run"}, &out, &errBuf)

	assert.Equal(t, 5, exit, "stdout: %s", out.String())
	assert.Contains(t, out.String(), "execution-controller")
	assert.Contains(t, out.String(), addr)
}
