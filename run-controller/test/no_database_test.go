package test

import (
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// runWithoutDatabase runs this test binary again with none of the caller's
// database settings, with extra added to its environment, and returns what it
// printed. It leaves out the tests of this file, which would run the binary
// again themselves. The run takes well under a second and ends itself after ten,
// because nothing else ends it once this binary is killed.
func runWithoutDatabase(t *testing.T, extra ...string) (string, error) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], //nolint:gosec // G204: the binary of this test.
		"-test.v", "-test.count=1", "-test.timeout=10s", "-test.skip=^TestWithoutADatabase_")
	for _, setting := range os.Environ() {
		if !strings.HasPrefix(setting, "POSTGRES_") && !strings.HasPrefix(setting, "REQUIRE_TEST_DEPS=") {
			cmd.Env = append(cmd.Env, setting)
		}
	}
	cmd.Env = append(cmd.Env, extra...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// On a machine with no database, go test ./... passes and reports the tests
// that need one as skipped: those on an emptied database (TestRunRepository_Create)
// and those on the server under test (TestStartRun_ARetryReturnsTheSameRun,
// TestCronLoop_TwoPassesOnOneSlotMakeOneRun). A test that reaches for the
// database without saying that it needs one stops this run.
func TestWithoutADatabase_TheTestsThatNeedOneAreSkipped(t *testing.T) {
	out, err := runWithoutDatabase(t)

	require.NoError(t, err, "%s", out)
	for _, name := range []string{
		"TestRunRepository_Create", "TestStartRun_ARetryReturnsTheSameRun", "TestCronLoop_TwoPassesOnOneSlotMakeOneRun",
	} {
		assert.Contains(t, out, "--- SKIP: "+name+" ")
	}
}

// Under REQUIRE_TEST_DEPS, which make test-go sets, the same tests fail and
// name the setting that is missing, so a broken setup never passes as a run in
// which nothing was tested.
func TestWithoutADatabase_TheTestsThatNeedOneFailWhenItIsRequired(t *testing.T) {
	out, err := runWithoutDatabase(t, "REQUIRE_TEST_DEPS=1")

	var exit *exec.ExitError
	require.True(t, errors.As(err, &exit), "the run passed or never started: %v\n%s", err, out)
	for _, name := range []string{
		"TestRunRepository_Create", "TestStartRun_ARetryReturnsTheSameRun", "TestCronLoop_TwoPassesOnOneSlotMakeOneRun",
	} {
		assert.Contains(t, out, "--- FAIL: "+name+" ")
	}
	assert.Contains(t, out, "required test dependency unavailable")
	assert.Contains(t, out, "POSTGRES_HOST is not set")
}
