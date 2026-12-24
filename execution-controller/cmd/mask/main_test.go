package main

import (
	"bytes"
	"encoding/base64"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The program is built once, with its secrets folder pointed at a temporary
// one and the pod token's file at one in the folder it runs in (pod), and every
// test runs it as the container runs it, around a real command.
var (
	binDir     string
	maskBinary string
	secretsDir string
)

const secret = "pg-password-123"

func TestMain(m *testing.M) {
	os.Exit(func() int {
		dir, err := os.MkdirTemp("", "mask-test")
		if err != nil {
			panic(err)
		}
		defer os.RemoveAll(dir)
		binDir = filepath.Join(dir, "bin")
		secretsDir = filepath.Join(dir, "secrets")
		maskBinary = filepath.Join(binDir, "mask")
		if err := os.MkdirAll(filepath.Join(secretsDir, "warehouse"), 0o750); err != nil {
			panic(err)
		}
		if err := os.WriteFile(filepath.Join(secretsDir, "warehouse", "POSTGRES_PASSWORD"), []byte(secret), 0o600); err != nil {
			panic(err)
		}
		build := exec.Command("go", "build", "-o", maskBinary, "-ldflags", "-X main.secretsRoot="+secretsDir+" -X main.podTokenFile="+podTokenForTest+" -X main.cgroupRoot="+cgroupForTest, ".") //nolint:gosec // G204: the test builds the program into its own temporary folder
		build.Stderr = os.Stderr
		if err := build.Run(); err != nil {
			panic(err)
		}
		// mask install copies the continuo-dbt that lies beside it.
		if err := os.WriteFile(filepath.Join(binDir, "continuo-dbt"), []byte("continuo-dbt program"), 0o700); err != nil { //nolint:gosec // G306: a program mask install copies, runnable as the real one is
			panic(err)
		}
		return m.Run()
	}())
}

// runMask runs mask with args and env, and returns its stdout, its stderr and
// its exit status.
func runMask(t *testing.T, stdin string, env []string, args ...string) (string, string, int) {
	t.Helper()
	cmd := exec.Command(maskBinary, args...) //nolint:gosec // G204: the program the test built, with the test's own arguments
	cmd.Env = append(os.Environ(), env...)
	cmd.Stdin = strings.NewReader(stdin)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	status := 0
	if exit, ok := err.(*exec.ExitError); ok {
		status = exit.ExitCode()
	} else {
		require.NoError(t, err)
	}
	return stdout.String(), stderr.String(), status
}

func TestASecretTheCommandPrintsIsMaskedOnStdoutAndOnStderr(t *testing.T) {
	b64 := base64.StdEncoding.EncodeToString([]byte(secret))
	stdout, stderr, status := runMask(t, "", nil, "--", "sh", "-c",
		`echo "out $1"; echo "err $1 $2" >&2; printf 'no newline %s' "$1"`, "sh", secret, b64)
	assert.Equal(t, 0, status)
	assert.Equal(t, "out [MASKED]\nno newline [MASKED]", stdout)
	assert.Equal(t, "err [MASKED] [MASKED]\n", stderr)
}

func TestAnExtraPatternFromTheSettingIsMasked(t *testing.T) {
	stdout, _, status := runMask(t, "", []string{`CONTINUO_MASK_PATTERNS=["marker-[0-9]+"]`}, "--", "echo", "the marker-4711 stays hidden")
	assert.Equal(t, 0, status)
	assert.Equal(t, "the [MASKED] stays hidden\n", stdout)
}

func TestTheCommandsExitCodePassesThrough(t *testing.T) {
	for _, code := range []int{0, 1, 3, 137} {
		_, _, status := runMask(t, "", nil, "--", "sh", "-c", "exit "+strconv.Itoa(code))
		assert.Equal(t, code, status)
	}
}

func TestACommandASignalKillsEndsMaskWithTheContainerRuntimesCode(t *testing.T) {
	_, _, status := runMask(t, "", nil, "--", "sh", "-c", "kill -9 $$")
	assert.Equal(t, 128+int(syscall.SIGKILL), status)
}

func TestASIGTERMSentToMaskReachesTheCommand(t *testing.T) {
	cmd := exec.Command(maskBinary, "--", "sh", "-c", `trap 'echo stopping; exit 7' TERM; echo ready; while :; do sleep 0.1; done`)
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	buf := make([]byte, len("ready\n"))
	_, err = stdout.Read(buf)
	require.NoError(t, err)
	require.Equal(t, "ready\n", string(buf))
	require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
	rest := new(bytes.Buffer)
	_, _ = rest.ReadFrom(stdout)
	err = cmd.Wait()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	assert.Equal(t, 7, exit.ExitCode())
	assert.Equal(t, "stopping\n", rest.String())
}

func TestStandardInputReachesTheCommand(t *testing.T) {
	stdout, _, status := runMask(t, "line from stdin "+secret+"\n", nil, "--", "cat")
	assert.Equal(t, 0, status)
	assert.Equal(t, "line from stdin [MASKED]\n", stdout)
}

func TestAGrandchildThatKeepsTheOutputOpenDoesNotHoldMask(t *testing.T) {
	start := time.Now()
	stdout, _, status := runMask(t, "", nil, "--", "sh", "-c", "sleep 30 & echo done")
	assert.Equal(t, 0, status)
	assert.Equal(t, "done\n", stdout)
	assert.Less(t, time.Since(start), 10*time.Second)
}

func TestABadPatternStartsNoCommand(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "ran")
	_, stderr, status := runMask(t, "", []string{`CONTINUO_MASK_PATTERNS=["("]`}, "--", "touch", marker)
	assert.NotEqual(t, 0, status)
	assert.Contains(t, stderr, "CONTINUO_MASK_PATTERNS")
	assert.NoFileExists(t, marker)
}

func TestACommandThatCannotStartExits127(t *testing.T) {
	_, stderr, status := runMask(t, "", nil, "--", "/no/such/program")
	assert.Equal(t, 127, status)
	assert.Contains(t, stderr, "/no/such/program")
}

func TestMaskWithoutACommandIsAUsageError(t *testing.T) {
	for _, args := range [][]string{nil, {"--"}, {"echo", "hi"}, {"install"}, {"install", "a", "b"}} {
		_, _, status := runMask(t, "", nil, args...)
		assert.Equal(t, 2, status, "args %q", args)
	}
}

func TestInstallCopiesMaskAndContinuoDbtReadOnlyAndRunnable(t *testing.T) {
	dest := t.TempDir()
	_, stderr, status := runMask(t, "", nil, "install", dest)
	require.Equal(t, 0, status, stderr)
	for _, name := range []string{"mask", "continuo-dbt"} {
		info, err := os.Stat(filepath.Join(dest, name))
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o555), info.Mode().Perm(), name)
	}
	copied, err := os.ReadFile(filepath.Join(dest, "continuo-dbt")) //nolint:gosec // G304: the copy mask install wrote into the test's folder
	require.NoError(t, err)
	assert.Equal(t, "continuo-dbt program", string(copied))
	out, err := exec.Command(filepath.Join(dest, "mask"), "--", "echo", secret).Output() //nolint:gosec // G204: the copy mask install wrote into the test's folder
	require.NoError(t, err)
	assert.Equal(t, "[MASKED]\n", string(out), "the copy masks as the program does")
}
