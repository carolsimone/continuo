package run

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/carolsimone/continuo/cli/internal/config"
	"github.com/carolsimone/continuo/cli/internal/output"
	runv1 "github.com/carolsimone/continuo/cli/proto/run/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const testTaskID = "22222222-2222-4222-8222-222222222222"

func attemptsFake() *fakeRunClient {
	return &fakeRunClient{attemptPgs: []*runv1.ListRunAttemptsResponse{{
		TotalCount: 3,
		Attempts: []*runv1.TaskAttempt{{
			TaskId: testTaskID, Attempt: 0, JobName: "job-0", Status: "failed", FailureClass: "task",
			FailureReason: "dbt_error", ExitCode: 2, DispatchedAt: ts(2026, 10, 27, 9, 0), QueuedAt: ts(2026, 10, 27, 9, 1),
			StartedAt: ts(2026, 10, 27, 9, 2), FinishedAt: ts(2026, 10, 27, 9, 3), ExecutionSeconds: 61.5,
			ErrorMessage: "boom", LogS3Key: "logs/x", RunResultsUri: "results/x",
			Telemetry: &runv1.AttemptTelemetry{
				Stages: []*runv1.AttemptStage{
					{Stage: "continuo_lease_wait", State: "ended"},
					{Stage: "continuo_wait", State: "ended", Milliseconds: 120},
					{Stage: "kubernetes_wait", State: "ended", Milliseconds: 400},
					{Stage: "kubernetes_start", State: "ended", Milliseconds: 119480},
					{Stage: "runtime", State: "ended", Milliseconds: 60000},
					{Stage: "continuo_end", State: "ended", Milliseconds: 350},
				},
				WholeMilliseconds: 180350,
				TaskReadyAt:       ts(2026, 10, 27, 9, 0), JobCreatedAt: msAfter(ts(2026, 10, 27, 9, 0), 120),
				PodHasMachineAt: msAfter(ts(2026, 10, 27, 9, 0), 520), EndRecordedAt: msAfter(ts(2026, 10, 27, 9, 3), 350),
				PodName: "job-0-x7k2m", MachineName: "machine-1",
			},
		}, {
			TaskId: testTaskID, Attempt: 1, JobName: "job-1", Status: "running",
			DispatchedAt: msAfter(ts(2026, 10, 27, 9, 3), 350), QueuedAt: msAfter(ts(2026, 10, 27, 9, 3), 360),
			Telemetry: &runv1.AttemptTelemetry{
				Stages: []*runv1.AttemptStage{
					{Stage: "continuo_wait", State: "unknown"},
					{Stage: "kubernetes_wait", State: "unknown"},
					{Stage: "kubernetes_start", State: "current", Milliseconds: 7000},
				},
				WholeMilliseconds: 9000, PodHasMachineAt: ts(2026, 10, 27, 9, 4), PodName: "job-1-b9q4z", MachineName: "machine-2",
			},
		}, {
			TaskId: "33333333-3333-4333-8333-333333333333", JobName: "job-2", Status: "failed", FailureClass: "invalid",
			FailureReason: "seed_full_refresh_disabled", DispatchedAt: ts(2026, 10, 27, 9, 0),
		}},
	}}}
}

// msAfter is ms milliseconds after at.
func msAfter(at *timestamppb.Timestamp, ms int) *timestamppb.Timestamp {
	return timestamppb.New(at.AsTime().Add(time.Duration(ms) * time.Millisecond))
}

func TestRunAttempts_PrintsOnePageAndTheTotalCount(t *testing.T) {
	fake := attemptsFake()

	stdout, stderr, exit := execute(t, NewAttemptsCommand, fake, testRunID)

	require.Equal(t, 0, exit, stdout)
	assert.Empty(t, stderr)
	var p struct {
		Attempts []map[string]any `json:"attempts"`
		Total    int              `json:"total_count"`
	}
	require.NoError(t, json.Unmarshal([]byte(stdout), &p))
	require.Len(t, p.Attempts, 3)
	assert.Equal(t, 3, p.Total)
	assert.Equal(t, "dbt_error", p.Attempts[0]["failure_reason"])
	assert.Equal(t, "2026-10-27T09:03:00Z", p.Attempts[0]["finished_at"])
	assert.Equal(t, 61.5, p.Attempts[0]["execution_seconds"])
	assert.NotContains(t, p.Attempts[1], "finished_at", "an unset timestamp is omitted")
	assert.Equal(t, []attemptCall{{runID: testRunID, pageSize: 200}}, fake.attemptCalls)
}

// Each attempt prints its stages in the order they happened, the moments they
// come from, its dispatch included, and where its pod ran. A stage of no length
// prints 0, one whose length is unknown prints no number, and a refused attempt
// has no telemetry.
func TestRunAttempts_PrintsWhereTheTimeOfEachAttemptWent(t *testing.T) {
	stdout, _, exit := execute(t, NewAttemptsCommand, attemptsFake(), testRunID)

	require.Equal(t, 0, exit, stdout)
	var p struct {
		Attempts []map[string]json.RawMessage `json:"attempts"`
	}
	require.NoError(t, json.Unmarshal([]byte(stdout), &p))
	require.Len(t, p.Attempts, 3)
	assert.JSONEq(t, `{
		"stages":[
			{"stage":"continuo_lease_wait","state":"ended","milliseconds":0},
			{"stage":"continuo_wait","state":"ended","milliseconds":120},
			{"stage":"kubernetes_wait","state":"ended","milliseconds":400},
			{"stage":"kubernetes_start","state":"ended","milliseconds":119480},
			{"stage":"runtime","state":"ended","milliseconds":60000},
			{"stage":"continuo_end","state":"ended","milliseconds":350}],
		"whole_milliseconds":180350,
		"task_ready_at":"2026-10-27T09:00:00.000Z","job_created_at":"2026-10-27T09:00:00.120Z",
		"pod_has_machine_at":"2026-10-27T09:00:00.520Z","end_recorded_at":"2026-10-27T09:03:00.350Z",
		"pod_name":"job-0-x7k2m","machine_name":"machine-1"}`, string(p.Attempts[0]["telemetry"]))
	assert.JSONEq(t, `{
		"stages":[
			{"stage":"continuo_wait","state":"unknown"},
			{"stage":"kubernetes_wait","state":"unknown"},
			{"stage":"kubernetes_start","state":"current","milliseconds":7000}],
		"whole_milliseconds":9000,
		"pod_has_machine_at":"2026-10-27T09:04:00.000Z",
		"pod_name":"job-1-b9q4z","machine_name":"machine-2"}`, string(p.Attempts[1]["telemetry"]))
	assert.JSONEq(t, `"2026-10-27T09:03:00.350Z"`, string(p.Attempts[1]["dispatched_at"]), "the dispatch ends one stage and starts the next")
	assert.JSONEq(t, `"2026-10-27T09:03:00.360Z"`, string(p.Attempts[1]["queued_at"]), "in whole seconds it would print as earlier than the dispatch")
	assert.NotContains(t, p.Attempts[2], "telemetry", "an attempt that was refused was never dispatched")
}

func TestRunAttempts_HumanModeWritesAStageLinePerAttempt(t *testing.T) {
	stdout, stderr, exit := executeHuman(t, NewAttemptsCommand, attemptsFake(), testRunID)

	require.Equal(t, 0, exit)
	assert.Empty(t, stdout)
	assert.Equal(t, `3 of 3 attempts
  22222222-2222-4222-8222-222222222222  attempt 0  failed  task dbt_error
    whole 3m0.35s: continuo lease wait 0s, continuo wait 120ms, kubernetes wait 400ms, kubernetes start 1m59.48s, runtime 1m0s (no breakdown), continuo end 350ms
    pod job-0-x7k2m on machine machine-1
  22222222-2222-4222-8222-222222222222  attempt 1  running
    whole 9s so far: continuo wait unknown, kubernetes wait unknown, kubernetes start 7s so far
    pod job-1-b9q4z on machine machine-2
  33333333-3333-4333-8333-333333333333  attempt 0  failed  invalid seed_full_refresh_disabled
`, stderr)
}

func TestRunAttempts_TheOptionalTaskIDNarrowsTheCall(t *testing.T) {
	fake := attemptsFake()

	_, _, exit := execute(t, NewAttemptsCommand, fake, testRunID, testTaskID)

	require.Equal(t, 0, exit)
	assert.Equal(t, []attemptCall{{runID: testRunID, taskID: testTaskID, pageSize: 200}}, fake.attemptCalls)
}

func TestRunAttempts_AnEmptyRunPrintsAnEmptyListNotNull(t *testing.T) {
	stdout, _, exit := execute(t, NewAttemptsCommand, &fakeRunClient{}, testRunID)

	require.Equal(t, 0, exit)
	assert.JSONEq(t, `{"attempts":[],"total_count":0}`, stdout)
}

func TestRunAttempts_OutputMatchesItsSchema(t *testing.T) {
	stdout, _, exit := execute(t, NewAttemptsCommand, attemptsFake(), testRunID)
	require.Equal(t, 0, exit)

	cmd := NewAttemptsCommand(nil, &config.Config{}, nil, nil)
	requireShapeMatches(t, json.RawMessage(cmd.Annotations["output_schema"]), json.RawMessage(stdout))
}

func TestRunAttempts_ABlankTaskIDIsRefusedExit2(t *testing.T) {
	fake := attemptsFake()

	stdout, _, exit := execute(t, NewAttemptsCommand, fake, testRunID, "")

	assert.Equal(t, 2, exit)
	var env map[string]output.CLIError
	require.NoError(t, json.Unmarshal([]byte(stdout), &env))
	assert.Equal(t, output.CodeUsage, env["error"].Code)
	assert.Empty(t, fake.attemptCalls, "a refused call reaches no server")
}

func TestRunAttempts_WrongArgumentCountIsRefusedExit2(t *testing.T) {
	for _, args := range [][]string{{}, {testRunID, testTaskID, "extra"}} {
		_, _, exit := execute(t, NewAttemptsCommand, &fakeRunClient{}, args...)
		assert.Equal(t, 2, exit)
	}
}
