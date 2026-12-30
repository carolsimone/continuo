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
		TotalCount: 4,
		Attempts: []*runv1.TaskAttempt{{
			TaskId: testTaskID, ProjectName: "sales", Attempt: 0, JobName: "job-0", Status: "failed", FailureClass: "task",
			FailureReason: "dbt_error", ExitCode: 2, DispatchedAt: ts(2026, 10, 27, 9, 0), QueuedAt: ts(2026, 10, 27, 9, 1),
			StartedAt: ts(2026, 10, 27, 9, 2), FinishedAt: ts(2026, 10, 27, 9, 3), ExecutionSeconds: 61.5,
			ErrorMessage: "boom", LogS3Key: "logs/x", RunResultsUri: "results/x",
			Telemetry: &runv1.AttemptTelemetry{
				Stages: []*runv1.AttemptStage{
					{Stage: "continuo_lease_wait", State: "ended"},
					{Stage: "continuo_wait", State: "ended", Milliseconds: 120},
					{Stage: "kubernetes_wait", State: "ended", Milliseconds: 400},
					{Stage: "kubernetes_start", State: "ended", Milliseconds: 119480},
					{Stage: "runtime_start", State: "ended", Milliseconds: 8086},
					{Stage: "warehouse_time", State: "ended", Milliseconds: 48300},
					{Stage: "runtime_work", State: "ended", Milliseconds: 3614},
					{Stage: "continuo_end", State: "ended", Milliseconds: 350},
				},
				WholeMilliseconds: 180350,
				TaskReadyAt:       ts(2026, 10, 27, 9, 0), JobCreatedAt: msAfter(ts(2026, 10, 27, 9, 0), 120),
				PodHasMachineAt: msAfter(ts(2026, 10, 27, 9, 0), 520), EndRecordedAt: msAfter(ts(2026, 10, 27, 9, 3), 350),
				MainContainerStartedAt: ts(2026, 10, 27, 9, 2), CodeStartedAt: msAfter(ts(2026, 10, 27, 9, 2), 8655),
				RuntimeExitedAt: ts(2026, 10, 27, 9, 3),
				PodName:         "job-0-x7k2m", MachineName: "machine-1",
				CpuTimeMilliseconds: new(int64(6412)), MemoryPeakBytes: new(int64(412876800)), MemoryLimitBytes: new(int64(1 << 30)),
				QueryTotals: []*runv1.QueryTotals{
					{Kind: "SELECT", Count: 311, Milliseconds: 32300.512, Rows: new(int64(14))},
					{Kind: "CREATE", Count: 1, Milliseconds: 16000},
				},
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
		}, {
			TaskId: "44444444-4444-4444-8444-444444444444", JobName: "job-3", Status: "succeeded", DispatchedAt: ts(2026, 10, 27, 9, 0),
			Telemetry: &runv1.AttemptTelemetry{
				Stages: []*runv1.AttemptStage{
					{Stage: "continuo_wait", State: "unknown"},
					{Stage: "runtime", State: "ended", Milliseconds: 60000},
					{Stage: "continuo_end", State: "ended", Milliseconds: 350},
				},
				WholeMilliseconds: 61000, EndRecordedAt: ts(2026, 10, 27, 9, 1),
			},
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
	require.Len(t, p.Attempts, 4)
	assert.Equal(t, 4, p.Total)
	assert.Equal(t, "dbt_error", p.Attempts[0]["failure_reason"])
	assert.Equal(t, "2026-10-27T09:03:00Z", p.Attempts[0]["finished_at"])
	assert.Equal(t, 61.5, p.Attempts[0]["execution_seconds"])
	assert.NotContains(t, p.Attempts[1], "finished_at", "an unset timestamp is omitted")
	assert.Equal(t, []attemptCall{{runID: testRunID, pageSize: 200}}, fake.attemptCalls)
}

// Each attempt prints its stages in the order they happened, the moments they
// come from, its dispatch included, where its pod ran, what its main container used
// and its queries added up. A stage of no length prints 0, one whose length is
// unknown prints no number, and neither does a CPU time or a memory peak that was
// not measured. A refused attempt has no telemetry.
func TestRunAttempts_PrintsWhereTheTimeOfEachAttemptWent(t *testing.T) {
	stdout, _, exit := execute(t, NewAttemptsCommand, attemptsFake(), testRunID)

	require.Equal(t, 0, exit, stdout)
	var p struct {
		Attempts []map[string]json.RawMessage `json:"attempts"`
	}
	require.NoError(t, json.Unmarshal([]byte(stdout), &p))
	require.Len(t, p.Attempts, 4)
	assert.JSONEq(t, `{
		"stages":[
			{"stage":"continuo_lease_wait","state":"ended","milliseconds":0},
			{"stage":"continuo_wait","state":"ended","milliseconds":120},
			{"stage":"kubernetes_wait","state":"ended","milliseconds":400},
			{"stage":"kubernetes_start","state":"ended","milliseconds":119480},
			{"stage":"runtime_start","state":"ended","milliseconds":8086},
			{"stage":"warehouse_time","state":"ended","milliseconds":48300},
			{"stage":"runtime_work","state":"ended","milliseconds":3614},
			{"stage":"continuo_end","state":"ended","milliseconds":350}],
		"whole_milliseconds":180350,
		"task_ready_at":"2026-10-27T09:00:00.000Z","job_created_at":"2026-10-27T09:00:00.120Z",
		"pod_has_machine_at":"2026-10-27T09:00:00.520Z","main_container_started_at":"2026-10-27T09:02:00.000Z",
		"code_started_at":"2026-10-27T09:02:08.655Z","runtime_exited_at":"2026-10-27T09:03:00.000Z",
		"end_recorded_at":"2026-10-27T09:03:00.350Z",
		"pod_name":"job-0-x7k2m","machine_name":"machine-1",
		"cpu_time_milliseconds":6412,"memory_peak_bytes":412876800,"memory_limit_bytes":1073741824,
		"query_totals":[
			{"kind":"SELECT","count":311,"milliseconds":32300.512,"rows":14},
			{"kind":"CREATE","count":1,"milliseconds":16000}]}`, string(p.Attempts[0]["telemetry"]))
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
	assert.JSONEq(t, `{
		"stages":[
			{"stage":"continuo_wait","state":"unknown"},
			{"stage":"runtime","state":"ended","milliseconds":60000},
			{"stage":"continuo_end","state":"ended","milliseconds":350}],
		"whole_milliseconds":61000,"end_recorded_at":"2026-10-27T09:01:00.000Z"}`, string(p.Attempts[3]["telemetry"]))
}

// What is known of an attempt takes a line each: its stages, what its main container
// used, its queries and its pod.
func TestRunAttempts_HumanModeWritesWhatIsKnownOfEachAttempt(t *testing.T) {
	stdout, stderr, exit := executeHuman(t, NewAttemptsCommand, attemptsFake(), testRunID)

	require.Equal(t, 0, exit)
	assert.Empty(t, stdout)
	assert.Equal(t, `4 of 4 attempts
  22222222-2222-4222-8222-222222222222  attempt 0  failed  task dbt_error
    whole 3m0.35s: continuo lease wait 0s, continuo wait 120ms, kubernetes wait 400ms, kubernetes start 1m59.48s, runtime start 8.086s, warehouse time 48.3s, runtime work 3.614s, continuo end 350ms
    CPU time 6.412s, memory peak 393.8 MiB of 1 GiB
    312 queries: 311 SELECT in 32.301s, 1 CREATE in 16s
    pod job-0-x7k2m on machine machine-1
  22222222-2222-4222-8222-222222222222  attempt 1  running
    whole 9s so far: continuo wait unknown, kubernetes wait unknown, kubernetes start 7s so far
    pod job-1-b9q4z on machine machine-2
  33333333-3333-4333-8333-333333333333  attempt 0  failed  invalid seed_full_refresh_disabled
  44444444-4444-4444-8444-444444444444  attempt 0  succeeded
    whole 1m1s: continuo wait unknown, runtime (no breakdown) 1m0s, continuo end 350ms
    CPU time not measured, memory peak not measured
`, stderr)
}

// The split of the runtime, the CPU time and the memory peak come with the end of the
// attempt. So one that goes on says nothing of them, also when its runtime has exited,
// and one that ended without them says that they are missing, which is not 0.
func TestRunAttempts_HumanModeSaysWhatIsMissingOnceTheAttemptHasEnded(t *testing.T) {
	stage := func(name, state string, ms int64) *runv1.AttemptStage {
		return &runv1.AttemptStage{Stage: name, State: state, Milliseconds: ms}
	}
	for name, tc := range map[string]struct {
		status string
		stages []*runv1.AttemptStage
		want   string
	}{
		"its runtime goes on": {
			"running", []*runv1.AttemptStage{stage("continuo_wait", "ended", 1000), stage("runtime", "current", 4000)},
			"    whole 5s so far: continuo wait 1s, runtime 4s so far\n",
		},
		"its runtime has exited and it goes on": {
			"running", []*runv1.AttemptStage{stage("runtime", "ended", 3000), stage("continuo_end", "current", 2000)},
			"    whole 5s so far: runtime 3s, continuo end 2s so far\n",
		},
		"it goes on in a stage nobody told": {
			"queued", []*runv1.AttemptStage{stage("continuo_wait", "unknown", 0), stage("kubernetes_wait", "unknown", 0)},
			"    whole 5s so far: continuo wait unknown, kubernetes wait unknown\n",
		},
		"it ended": {
			"failed", []*runv1.AttemptStage{stage("runtime", "ended", 3000), stage("continuo_end", "ended", 2000)},
			"    whole 5s: runtime (no breakdown) 3s, continuo end 2s\n    CPU time not measured, memory peak not measured\n",
		},
		"it ended and nobody saw when its runtime exited": {
			"stopped", []*runv1.AttemptStage{stage("runtime", "unknown", 0), stage("continuo_end", "unknown", 0)},
			"    whole 5s: runtime (no breakdown) unknown, continuo end unknown\n    CPU time not measured, memory peak not measured\n",
		},
		"it ended before its runtime started": {
			"failed", []*runv1.AttemptStage{stage("continuo_wait", "ended", 1000), stage("kubernetes_start", "ended", 4000)},
			"    whole 5s: continuo wait 1s, kubernetes start 4s\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			fake := &fakeRunClient{attemptPgs: []*runv1.ListRunAttemptsResponse{{TotalCount: 1, Attempts: []*runv1.TaskAttempt{{
				TaskId: testTaskID, Status: tc.status, DispatchedAt: ts(2026, 10, 27, 9, 0),
				Telemetry: &runv1.AttemptTelemetry{Stages: tc.stages, WholeMilliseconds: 5000},
			}}}}}

			_, stderr, exit := executeHuman(t, NewAttemptsCommand, fake, testRunID)

			require.Equal(t, 0, exit)
			assert.Equal(t, "1 of 1 attempts\n  "+testTaskID+"  attempt 0  "+tc.status+"\n"+tc.want, stderr)
		})
	}
}

// The memory peak names the memory limit of the Job it was measured in: each attempt has its
// own. An attempt with no known limit shows the peak alone, and one whose peak was not measured
// names no limit, as there is nothing to compare with it.
func TestRunAttempts_TheMemoryPeakIsShownWithTheLimitOfItsAttempt(t *testing.T) {
	const mib = 1 << 20
	for name, tc := range map[string]struct {
		peak, limit         *int64
		wantHuman, wantJSON string
	}{
		"a limit of whole GiB":     {new(int64(217 * mib)), new(int64(1024 * mib)), "217.0 MiB of 1 GiB", `{"memory_peak_bytes":227540992,"memory_limit_bytes":1073741824}`},
		"a limit of whole MiB":     {new(int64(217 * mib)), new(int64(1536 * mib)), "217.0 MiB of 1536 MiB", `{"memory_peak_bytes":227540992,"memory_limit_bytes":1610612736}`},
		"a limit of 1 GB":          {new(int64(217 * mib)), new(int64(1_000_000_000)), "217.0 MiB of 953.7 MiB", `{"memory_peak_bytes":227540992,"memory_limit_bytes":1000000000}`},
		"no known limit":           {new(int64(217 * mib)), nil, "217.0 MiB", `{"memory_peak_bytes":227540992}`},
		"a peak that has no value": {nil, new(int64(1024 * mib)), "not measured", `{"memory_limit_bytes":1073741824}`},
	} {
		t.Run(name, func(t *testing.T) {
			fake := &fakeRunClient{attemptPgs: []*runv1.ListRunAttemptsResponse{{TotalCount: 1, Attempts: []*runv1.TaskAttempt{{
				TaskId: testTaskID, Status: "succeeded", DispatchedAt: ts(2026, 10, 27, 9, 0),
				Telemetry: &runv1.AttemptTelemetry{
					Stages:            []*runv1.AttemptStage{{Stage: "runtime", State: "ended", Milliseconds: 5000}},
					WholeMilliseconds: 5000, MemoryPeakBytes: tc.peak, MemoryLimitBytes: tc.limit,
				},
			}}}}}

			stdout, _, exit := execute(t, NewAttemptsCommand, fake, testRunID)
			require.Equal(t, 0, exit)
			var p struct {
				Attempts []struct {
					Telemetry map[string]json.RawMessage `json:"telemetry"`
				} `json:"attempts"`
			}
			require.NoError(t, json.Unmarshal([]byte(stdout), &p))
			require.Len(t, p.Attempts, 1)
			memory := map[string]json.RawMessage{}
			for _, field := range []string{"memory_peak_bytes", "memory_limit_bytes"} {
				if v, ok := p.Attempts[0].Telemetry[field]; ok {
					memory[field] = v
				}
			}
			got, err := json.Marshal(memory)
			require.NoError(t, err)
			assert.JSONEq(t, tc.wantJSON, string(got))

			_, stderr, exit := executeHuman(t, NewAttemptsCommand, fake, testRunID)
			require.Equal(t, 0, exit)
			assert.Contains(t, stderr, "CPU time not measured, memory peak "+tc.wantHuman+"\n")
		})
	}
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
	fake := attemptsFake()
	killed := noteNamed(t, "the only try was killed at the maximum").attemptsOf("55555555-5555-4555-8555-555555555555")
	fake.attemptPgs[0].Attempts = append(fake.attemptPgs[0].Attempts, killed...)
	stdout, _, exit := execute(t, NewAttemptsCommand, fake, testRunID)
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
