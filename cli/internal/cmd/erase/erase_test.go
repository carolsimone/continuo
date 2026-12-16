package erase

import (
	"encoding/json"
	"io"
	"net"
	"testing"

	"github.com/carolsimone/continuo/cli/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var tenantDryRuns = []string{
	"execution-controller EraseTenant dry",
	"catalog EraseTenant dry",
	"release-controller EraseTenant dry",
	"agent-remediation EraseTenant dry",
	"run-controller EraseTenant dry",
}

var tenantFailedLogErasures = []string{
	"execution-controller EraseTenant erase",
	"catalog EraseTenant erase",
	"release-controller EraseTenant erase",
	"agent-remediation EraseTenant erase",
	"run-controller EraseTenant erase",
}

type errorEnvelope struct {
	Error struct {
		Code      string `json:"code"`
		Message   string `json:"message"`
		Retryable bool   `json:"retryable"`
	} `json:"error"`
}

func decodeError(t *testing.T, stdout string) errorEnvelope {
	t.Helper()
	var env errorEnvelope
	require.NoError(t, json.Unmarshal([]byte(stdout), &env), "stdout: %q", stdout)
	return env
}

func decodeResult(t *testing.T, stdout string) resultJSON {
	t.Helper()
	var r resultJSON
	require.NoError(t, json.Unmarshal([]byte(stdout), &r), "stdout: %q", stdout)
	return r
}

// A failed-log erasure of a tenant asks every component for a dry run before it erases
// anything, then erases in the same order; every component then holds no
// failure text, and stdout says what each erased.
func TestEraseTenant_DryRunsEveryComponentThenErasesInOrder(t *testing.T) {
	s := newStack(t)

	out, errOut, exit := s.exec(t, "tenant", "default", "--reason", "ticket 4711")

	require.Equal(t, 0, exit, "stdout: %s", out)
	assert.Empty(t, errOut)
	assert.Equal(t, append(append([]string{}, tenantDryRuns...), tenantFailedLogErasures...), s.j.list())
	assert.Equal(t, erased("execution-controller", "catalog", "release-controller", "agent-remediation", "run-controller"), s.holdings())

	r := decodeResult(t, out)
	assert.False(t, r.DryRun)
	require.Len(t, r.Components, 5)
	for i, name := range []string{"execution-controller", "catalog", "release-controller", "agent-remediation", "run-controller"} {
		assert.Equal(t, name, r.Components[i].Component)
		assert.Equal(t, heldAtStart[name], r.Components[i].countsJSON, name)
	}
	assert.Equal(t, countsJSON{FailedLogCopies: 2, FailureMessages: 5, FailureLines: 5}, r.Total)

	for name, c := range s.comps {
		got := c.lastRequest()
		assert.Equal(t, "default", got.tenantID, name)
		assert.Equal(t, "ticket 4711", got.reason, name)
		assert.Equal(t, "alice", got.actor, "%s logs the caller's x-continuo-user-id", name)
	}
}

// execution-controller refuses a tenant whose worker is still connected: the
// command stops at its dry run, no other component is asked anything, and
// nothing is erased anywhere.
func TestEraseTenant_ARefusalOfExecutionControllerErasesNothing(t *testing.T) {
	s := newStack(t)
	s.comps["execution-controller"].set(func(f *fakeComponent) {
		f.refuse = status.Error(codes.FailedPrecondition, "worker w-1 of tenant default is connected")
	})

	out, _, exit := s.exec(t, "tenant", "default", "--reason", "ticket 4711")

	assert.Equal(t, 4, exit)
	env := decodeError(t, out)
	assert.Equal(t, "conflict", env.Error.Code)
	assert.Contains(t, env.Error.Message, "execution-controller")
	assert.Contains(t, env.Error.Message, "worker w-1 of tenant default is connected")
	assert.Contains(t, env.Error.Message, "nothing was erased")
	assert.Equal(t, []string{"execution-controller EraseTenant dry"}, s.j.list())
	assert.Equal(t, erased(), s.holdings())
}

// run-controller, called last, refuses while a run of the tenant has not
// ended. Its dry run comes before any real call, so the running run is found
// before execution-controller or any other component erases anything.
func TestEraseTenant_ARunningRunIsFoundBeforeAnythingIsErased(t *testing.T) {
	s := newStack(t)
	s.comps["run-controller"].set(func(f *fakeComponent) {
		f.refuse = status.Error(codes.FailedPrecondition, "run r-9 of tenant default has not ended")
	})

	out, _, exit := s.exec(t, "tenant", "default", "--reason", "ticket 4711")

	assert.Equal(t, 4, exit)
	env := decodeError(t, out)
	assert.Contains(t, env.Error.Message, "run-controller")
	assert.Contains(t, env.Error.Message, "run r-9 of tenant default has not ended")
	assert.Equal(t, tenantDryRuns, s.j.list())
	assert.Equal(t, erased(), s.holdings())
}

// --dry-run prints what each component would erase and erases nothing.
func TestEraseTenant_DryRunFlagErasesNothing(t *testing.T) {
	s := newStack(t)

	out, _, exit := s.exec(t, "tenant", "default", "--reason", "ticket 4711", "--dry-run")

	require.Equal(t, 0, exit, "stdout: %s", out)
	assert.Equal(t, tenantDryRuns, s.j.list())
	assert.Equal(t, erased(), s.holdings())
	r := decodeResult(t, out)
	assert.True(t, r.DryRun)
	require.Len(t, r.Components, 5)
	assert.Equal(t, heldAtStart["catalog"], r.Components[1].countsJSON)
	assert.Equal(t, countsJSON{FailedLogCopies: 2, FailureMessages: 5, FailureLines: 5}, r.Total)
}

// A component that fails after the dry run stops the command: the components
// before it have erased their part, which stderr lists, the error names the
// component, and the same command run again finishes the failed-log erasure.
func TestEraseTenant_AFailureMidwayStopsAndTheSameCommandFinishesIt(t *testing.T) {
	s := newStack(t)
	s.comps["release-controller"].set(func(f *fakeComponent) {
		f.refuseReal = status.Error(codes.Internal, "database is gone")
	})

	out, errOut, exit := s.exec(t, "tenant", "default", "--reason", "ticket 4711")

	assert.Equal(t, 6, exit)
	env := decodeError(t, out)
	assert.Equal(t, "internal", env.Error.Code)
	assert.Contains(t, env.Error.Message, "release-controller")
	assert.Contains(t, env.Error.Message, "database is gone")
	assert.Contains(t, env.Error.Message, "run again")
	assert.Equal(t, erased("execution-controller", "catalog"), s.holdings())
	assert.Contains(t, errOut, "execution-controller: 2 failed-log copies, 2 failure messages, 0 failure lines")
	assert.Contains(t, errOut, "catalog: 0 failed-log copies, 0 failure messages, 3 failure lines")
	assert.NotContains(t, errOut, "agent-remediation")

	s.comps["release-controller"].set(func(f *fakeComponent) { f.refuseReal = nil })
	out, _, exit = s.exec(t, "tenant", "default", "--reason", "ticket 4711")

	require.Equal(t, 0, exit, "stdout: %s", out)
	assert.Equal(t, erased("execution-controller", "catalog", "release-controller", "agent-remediation", "run-controller"), s.holdings())
	r := decodeResult(t, out)
	assert.Equal(t, countsJSON{}, r.Components[0].countsJSON, "execution-controller erased its part the first time")
	assert.Equal(t, heldAtStart["release-controller"], r.Components[2].countsJSON)
}

// A component that cannot be reached in the dry run stops the command with
// nothing erased, and the error names the component.
func TestEraseTenant_AnUnreachableComponentErasesNothing(t *testing.T) {
	s := newStack(t)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s.cfg.CatalogEndpoint = l.Addr().String()
	require.NoError(t, l.Close())

	out, _, exit := s.exec(t, "tenant", "default", "--reason", "ticket 4711")

	assert.Equal(t, 5, exit)
	env := decodeError(t, out)
	assert.Equal(t, "unavailable", env.Error.Code)
	assert.Contains(t, env.Error.Message, "catalog")
	assert.Equal(t, []string{"execution-controller EraseTenant dry"}, s.j.list())
	assert.Equal(t, erased(), s.holdings())
}

// Attempts go to execution-controller and run-controller only, each argument
// split at its first slash; attempt 0 is a task's first try.
func TestEraseAttempts_ErasesInExecutionControllerThenRunController(t *testing.T) {
	s := newStack(t)

	out, _, exit := s.exec(t, "attempts", "t-42/3", "t-7/0", "--reason", "ticket 4711")

	require.Equal(t, 0, exit, "stdout: %s", out)
	assert.Equal(t, []string{
		"execution-controller EraseAttempts dry",
		"run-controller EraseAttempts dry",
		"execution-controller EraseAttempts erase",
		"run-controller EraseAttempts erase",
	}, s.j.list())
	assert.Equal(t, erased("execution-controller", "run-controller"), s.holdings())
	for _, name := range []string{"execution-controller", "run-controller"} {
		assert.Equal(t, []string{"t-42#3", "t-7#0"}, s.comps[name].lastRequest().attempts, name)
	}
	r := decodeResult(t, out)
	require.Len(t, r.Components, 2)
	assert.Equal(t, "execution-controller", r.Components[0].Component)
	assert.Equal(t, "run-controller", r.Components[1].Component)
}

// An attempt that has not ended is refused by execution-controller, and
// run-controller is never asked.
func TestEraseAttempts_AnAttemptThatRunsErasesNothing(t *testing.T) {
	s := newStack(t)
	s.comps["execution-controller"].set(func(f *fakeComponent) {
		f.refuse = status.Error(codes.FailedPrecondition, "attempt t-42/3 has not ended")
	})

	out, _, exit := s.exec(t, "attempts", "t-42/3", "--reason", "ticket 4711")

	assert.Equal(t, 4, exit)
	assert.Contains(t, decodeError(t, out).Error.Message, "execution-controller")
	assert.Equal(t, []string{"execution-controller EraseAttempts dry"}, s.j.list())
	assert.Equal(t, erased(), s.holdings())
}

// Precedents go to execution-controller, catalog, release-controller and
// agent-remediation, each argument split at its first slash.
func TestErasePrecedents_ErasesInTheFourComponentsThatHoldThem(t *testing.T) {
	s := newStack(t)

	out, _, exit := s.exec(t, "precedents", "rel-7/fct_orders", "rel-8/a/b", "--reason", "ticket 4711")

	require.Equal(t, 0, exit, "stdout: %s", out)
	assert.Equal(t, []string{
		"execution-controller ErasePrecedents dry",
		"catalog ErasePrecedents dry",
		"release-controller ErasePrecedents dry",
		"agent-remediation ErasePrecedents dry",
		"execution-controller ErasePrecedents erase",
		"catalog ErasePrecedents erase",
		"release-controller ErasePrecedents erase",
		"agent-remediation ErasePrecedents erase",
	}, s.j.list())
	assert.Equal(t, erased("execution-controller", "catalog", "release-controller", "agent-remediation"), s.holdings())
	for _, name := range []string{"execution-controller", "catalog", "release-controller", "agent-remediation"} {
		assert.Equal(t, []string{"rel-7#fct_orders", "rel-8#a/b"}, s.comps[name].lastRequest().precedents, name)
	}
}

// Every malformed argument and a missing --reason are usage errors, found
// before any component is called.
func TestErase_MalformedArgumentsAreUsageErrors(t *testing.T) {
	cases := map[string][]string{
		"tenant without id":         {"tenant", "--reason", "r"},
		"tenant with two ids":       {"tenant", "a", "b", "--reason", "r"},
		"blank tenant":              {"tenant", " ", "--reason", "r"},
		"tenant without reason":     {"tenant", "default"},
		"tenant with blank reason":  {"tenant", "default", "--reason", "  "},
		"attempts without any":      {"attempts", "--reason", "r"},
		"attempt without slash":     {"attempts", "t-42", "--reason", "r"},
		"attempt without number":    {"attempts", "t-42/", "--reason", "r"},
		"attempt without task":      {"attempts", "/3", "--reason", "r"},
		"negative attempt":          {"attempts", "t-42/-1", "--reason", "r"},
		"attempt not a number":      {"attempts", "t-42/x", "--reason", "r"},
		"attempt past int32":        {"attempts", "t-42/2147483648", "--reason", "r"},
		"one bad attempt of two":    {"attempts", "t-42/3", "t-43", "--reason", "r"},
		"attempts without reason":   {"attempts", "t-42/3"},
		"precedents without any":    {"precedents", "--reason", "r"},
		"precedent without slash":   {"precedents", "rel-7", "--reason", "r"},
		"precedent without node":    {"precedents", "rel-7/", "--reason", "r"},
		"precedent without release": {"precedents", "/fct_orders", "--reason", "r"},
		"precedents without reason": {"precedents", "rel-7/fct_orders"},
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			s := newStack(t)
			out, _, exit := s.exec(t, args...)
			assert.Equal(t, 2, exit, "stdout: %s", out)
			assert.Equal(t, "usage", decodeError(t, out).Error.Code)
			assert.Empty(t, s.j.list(), "no component may be called")
		})
	}
}

// The largest attempt number an int32 holds is accepted.
func TestEraseAttempts_TheLargestAttemptNumberIsAccepted(t *testing.T) {
	s := newStack(t)
	out, _, exit := s.exec(t, "attempts", "t-42/2147483647", "--reason", "r", "--dry-run")
	require.Equal(t, 0, exit, "stdout: %s", out)
	assert.Equal(t, []string{"t-42#2147483647"}, s.comps["run-controller"].lastRequest().attempts)
}

// Each erase command's output_schema names the keys it emits, at the top, in
// each component and in the total.
func TestErase_OutputSchemaMatchesEmittedJSON(t *testing.T) {
	s := newStack(t)
	out, _, exit := s.exec(t, "tenant", "default", "--reason", "r", "--dry-run")
	require.Equal(t, 0, exit)

	var emitted struct {
		Top        map[string]json.RawMessage
		Components []map[string]json.RawMessage `json:"components"`
		Total      map[string]json.RawMessage   `json:"total"`
	}
	require.NoError(t, json.Unmarshal([]byte(out), &emitted.Top))
	require.NoError(t, json.Unmarshal([]byte(out), &emitted))

	for _, cmd := range NewCommand(&config.Config{}, io.Discard, io.Discard).Commands() {
		var schema struct {
			Top        map[string]json.RawMessage
			Components []map[string]json.RawMessage `json:"components"`
			Total      map[string]json.RawMessage   `json:"total"`
		}
		raw := []byte(cmd.Annotations["output_schema"])
		require.NoError(t, json.Unmarshal(raw, &schema.Top), cmd.Name())
		require.NoError(t, json.Unmarshal(raw, &schema), cmd.Name())
		assert.ElementsMatch(t, keys(emitted.Top), keys(schema.Top), cmd.Name())
		require.Len(t, schema.Components, 1, cmd.Name())
		assert.ElementsMatch(t, keys(emitted.Components[0]), keys(schema.Components[0]), cmd.Name())
		assert.ElementsMatch(t, keys(emitted.Total), keys(schema.Total), cmd.Name())
		assert.Equal(t, "true", cmd.Annotations["mutating"], "%s erases, so it is mutating", cmd.Name())
		assert.NotContains(t, cmd.Annotations, "chat_flags", "the chat sets no flag of %s", cmd.Name())
	}
}

func keys(m map[string]json.RawMessage) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
