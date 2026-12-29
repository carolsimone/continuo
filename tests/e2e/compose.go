package e2e

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The docker-compose containers the tests read, stop and start:
// execution-controller's two instances and the worker's forward proxy. The
// tests run in the e2e-runner container, which holds the docker CLI and the
// host's docker socket.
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

// existingContainerRunning reports whether the container runs; one that does
// not exist is an error.
func existingContainerRunning(ctx context.Context, container string) (bool, error) {
	out, err := dockerOut(ctx, "inspect", "--format", "{{.State.Running}}", container)
	if err != nil {
		return false, fmt.Errorf("docker inspect %s: %w: %s", container, err, out)
	}
	return out == "true", nil
}

// containerRunning reports whether the container runs; one that does not
// exist does not run.
func containerRunning(ctx context.Context, container string) (bool, error) {
	running, err := existingContainerRunning(ctx, container)
	if err != nil && strings.Contains(strings.ToLower(err.Error()), "no such") {
		return false, nil
	}
	return running, err
}

// containerLogTail returns the last 50 lines the container's processes wrote,
// or why they could not be read. It takes no test's context, since it is read
// once a wait has failed.
func containerLogTail(container string) string {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	out, err := dockerOut(ctx, "logs", "--tail", "50", container)
	if err != nil {
		return fmt.Sprintf("docker logs %s: %v: %s", container, err, out)
	}
	return out
}

// logContainerTails logs the last lines of each container's output, the part
// that names why a component did not come up.
func logContainerTails(t *testing.T, containers ...string) {
	t.Helper()
	for _, c := range containers {
		t.Logf("last lines of %s:\n%s", c, containerLogTail(c))
	}
}

// containerStopGrace is how long a component has to exit after SIGTERM before
// Docker kills it, in the restarts restartWithSetting makes.
const containerStopGrace = 20 * time.Second

// overrideFile is the file, in a component's container, whose settings the
// component starts with on top of its compose environment (x-overridable in
// docker-compose.yml).
const overrideFile = "/tmp/override.env"

// stopProcess stops the container, and with it the component that is its main
// process: SIGTERM, then SIGKILL after containerStopGrace. When mustRun is true
// it fails if the container does not run, so a component that crashed earlier is
// reported at once; when it is false a container that does not run is in the
// stopped state the caller wants, and it returns nil.
func stopProcess(ctx context.Context, container string, mustRun bool) error {
	running, err := existingContainerRunning(ctx, container)
	if err != nil {
		return err
	}
	if !running {
		if mustRun {
			return fmt.Errorf("the container %s does not run", container)
		}
		return nil
	}
	grace := strconv.Itoa(int(containerStopGrace.Seconds()))
	if out, err := dockerOut(ctx, "stop", "-t", grace, container); err != nil {
		return fmt.Errorf("docker stop %s: %w: %s", container, err, out)
	}
	return nil
}

// restartWithSetting restarts a component. With on, the environment variable
// name is set to value on top of its compose environment, whatever an earlier
// call set, and the component must run. With on false the component gets its
// compose environment alone, whether or not it runs. It works on a component
// whose compose service has the x-overridable entrypoint. The settings are
// copied into the stopped container, so a component that no longer starts gets
// the next ones too.
func restartWithSetting(ctx context.Context, container, name, value string, on bool) error {
	if err := stopProcess(ctx, container, on); err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "override-")
	if err != nil {
		return fmt.Errorf("write the setting of %s: %w", container, err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	file := filepath.Join(dir, "override.env")
	settings := ""
	if on {
		settings = "export " + name + "='" + value + "'\n"
	}
	// docker cp keeps the file's mode, and the component runs as another user.
	if err := os.WriteFile(file, []byte(settings), 0o644); err != nil { //nolint:gosec // no secret: a switch or a URL of the tests
		return fmt.Errorf("write the setting of %s: %w", container, err)
	}
	if out, err := dockerOut(ctx, "cp", file, container+":"+overrideFile); err != nil {
		return fmt.Errorf("docker cp the setting into %s: %w: %s", container, err, out)
	}
	if out, err := dockerOut(ctx, "start", container); err != nil {
		return fmt.Errorf("docker start %s: %w: %s", container, err, out)
	}
	return nil
}

// stopContainer stops the container. Its main process, the component, gets
// SIGTERM, and is killed ten seconds later at the latest.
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
// execution-controller instance and waits until it is ready. A container that
// runs already is left as it is.
func startExecutionControllerInstance(t *testing.T, ctx context.Context, container string) {
	t.Helper()
	startContainer(t, ctx, container)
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
			logContainerTails(t, container)
		}
	}()
	pollUntil(t, ctx, time.Minute, 2*time.Second, func() (bool, error) {
		_, err := dockerOut(ctx, "exec", container, "wget", "-q", "-O", "/dev/null", "http://localhost:8084/ready")
		return err == nil, nil
	}, fmt.Sprintf("the execution-controller instance of %s never answered /ready", container))
	ready = true
}

// restoreOneExecutionControllerInstance leaves execution-controller as the
// stack runs it: the second instance stopped, the first instance running and
// ready, and the worker's lease held by the first instance, so the next test
// finds the worker connected to an instance that runs.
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
