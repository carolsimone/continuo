package e2e

import (
	"context"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The docker-compose containers the tests read, stop and start:
// execution-controller's two instances and the worker's forward proxy. The
// tests run in the catalog container, which holds the docker CLI and the host's
// docker socket.
const (
	// executionControllerContainer is execution-controller's container. Its
	// host name, the same, names its instance in the worker's lease.
	executionControllerContainer = "execution-controller"
	// secondExecutionControllerContainer is execution-controller's second
	// instance (the second-instance profile of docker-compose.yml), which
	// tests/e2e/start-components.sh creates stopped.
	secondExecutionControllerContainer = "execution-controller-2"
	// workerProxyContainer is the forward proxy between the worker in kind and
	// execution-controller (tests/e2e/worker-proxy).
	workerProxyContainer = "worker-proxy"
)

// dockerOut runs the docker CLI and returns its output, trimmed.
func dockerOut(ctx context.Context, args ...string) (string, error) {
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput() //nolint:gosec // the tests pass fixed container names and arguments
	return strings.TrimSpace(string(out)), err
}

// containerRunning reports whether the container runs; one that does not
// exist does not run.
func containerRunning(ctx context.Context, container string) (bool, error) {
	out, err := dockerOut(ctx, "inspect", "--format", "{{.State.Running}}", container)
	if err != nil {
		if strings.Contains(strings.ToLower(out), "no such") {
			return false, nil
		}
		return false, fmt.Errorf("docker inspect %s: %w: %s", container, err, out)
	}
	return out == "true", nil
}

// stopContainer stops the container. Its main process gets SIGTERM, and
// every process of the container is killed ten seconds later at the latest.
func stopContainer(t *testing.T, ctx context.Context, container string) {
	t.Helper()
	out, err := dockerOut(ctx, "stop", container)
	require.NoError(t, err, "docker stop %s: %s", container, out)
}

// startContainer starts the container; one that runs already is left as it
// is.
func startContainer(t *testing.T, ctx context.Context, container string) {
	t.Helper()
	out, err := dockerOut(ctx, "start", container)
	require.NoError(t, err, "docker start %s: %s", container, out)
}

// containerEnvSeconds returns the value the container's environment gives
// envName, read as a whole number of seconds; a container that sets none
// fails the test.
func containerEnvSeconds(t *testing.T, ctx context.Context, container, envName string) time.Duration {
	t.Helper()
	out, err := dockerOut(ctx, "inspect", "--format", "{{range .Config.Env}}{{println .}}{{end}}", container)
	require.NoError(t, err, "read the environment of the %s container: %s", container, out)
	for _, line := range strings.Split(out, "\n") {
		value, ok := strings.CutPrefix(strings.TrimSpace(line), envName+"=")
		if !ok {
			continue
		}
		seconds, err := strconv.Atoi(value)
		require.NoError(t, err, "%s=%q is not a whole number of seconds", envName, value)
		return time.Duration(seconds) * time.Second
	}
	require.FailNow(t, fmt.Sprintf("the %s container sets no %s", container, envName))
	return 0
}

// containerAddresses lists the container's addresses, one on each network it
// joined.
func containerAddresses(t *testing.T, ctx context.Context, container string) []string {
	t.Helper()
	out, err := dockerOut(ctx, "inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}", container)
	require.NoError(t, err, "read the addresses of the %s container: %s", container, out)
	addresses := strings.Fields(out)
	require.NotEmpty(t, addresses, "the %s container has no address", container)
	return addresses
}

// dockerBridgeGateway returns the gateway of Docker's default bridge network:
// the host's address at which a pod in kind reaches the ports compose
// publishes, read as tests/e2e/deploy-worker.sh reads it.
func dockerBridgeGateway(t *testing.T, ctx context.Context) string {
	t.Helper()
	out, err := dockerOut(ctx, "network", "inspect", "bridge", "--format", "{{(index .IPAM.Config 0).Gateway}}")
	require.NoError(t, err, "read the docker bridge's gateway: %s", out)
	require.NotEmpty(t, out, "the docker bridge names no gateway")
	return out
}

// executionControllerInstances names the execution-controller instances that
// run: the running containers of its two compose services, each named by its
// host name, the name a worker's lease records for the instance that holds it.
func executionControllerInstances(t *testing.T, ctx context.Context) []string {
	t.Helper()
	var running []string
	for _, container := range []string{executionControllerContainer, secondExecutionControllerContainer} {
		ok, err := containerRunning(ctx, container)
		require.NoError(t, err)
		if ok {
			running = append(running, container)
		}
	}
	return running
}

// startExecutionControllerInstance starts the container of an
// execution-controller instance and its process, as
// tests/e2e/start-components.sh starts it, and waits until it is ready. A
// container that runs already keeps the process it runs. The process writes
// its output to /tmp/execution-controller.log in the container.
func startExecutionControllerInstance(t *testing.T, ctx context.Context, container string) {
	t.Helper()
	running, err := containerRunning(ctx, container)
	require.NoError(t, err)
	if !running {
		startContainer(t, ctx, container)
		out, err := dockerOut(ctx, "exec", "-d", container, "bash", "-c",
			"cd /app/execution-controller && go run . > /tmp/execution-controller.log 2>&1")
		require.NoError(t, err, "start execution-controller's process in %s: %s", container, out)
	}
	waitForExecutionControllerReady(t, ctx, container)
}

// waitForExecutionControllerReady waits until the execution-controller
// instance of the container answers /ready, which it does once its consumers
// run, and logs the end of its output when it never does. It asks from inside
// the container, since the name execution-controller reaches either instance.
func waitForExecutionControllerReady(t *testing.T, ctx context.Context, container string) {
	t.Helper()
	ready := false
	defer func() {
		if !ready {
			tail, _ := dockerOut(context.Background(), "exec", container, "tail", "-n", "50", "/tmp/execution-controller.log")
			t.Logf("last lines of %s:/tmp/execution-controller.log:\n%s", container, tail)
		}
	}()
	// go run builds the process first, from the build cache the container
	// keeps.
	pollUntil(t, ctx, 3*time.Minute, 2*time.Second, func() (bool, error) {
		_, err := dockerOut(ctx, "exec", container, "curl", "-sf", "http://localhost:8084/ready")
		return err == nil, nil
	}, fmt.Sprintf("the execution-controller instance of %s never answered /ready", container))
	ready = true
}

// restoreOneExecutionControllerInstance leaves execution-controller as the
// stack runs it: the second instance stopped, the first instance's container
// and process running and ready, and the worker's lease held by the first
// instance, so the next test finds the worker connected to an instance that
// runs.
func restoreOneExecutionControllerInstance(t *testing.T, clients *testClients) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	running, err := containerRunning(ctx, secondExecutionControllerContainer)
	require.NoError(t, err)
	if running {
		stopContainer(t, ctx, secondExecutionControllerContainer)
	}
	startExecutionControllerInstance(t, ctx, executionControllerContainer)
	var last workerLease
	pollUntilDescribed(t, ctx, 3*time.Minute, time.Second, func() (bool, error) {
		l, err := readWorkerLease(ctx, clients)
		last = l
		return err == nil && l.HeldBy.String == executionControllerContainer && l.ValidUntilFuture, err
	}, func() string {
		return "the worker never connected to " + executionControllerContainer + " again: " + last.String()
	})
	require.Equal(t, []string{executionControllerContainer}, executionControllerInstances(t, ctx))
}
