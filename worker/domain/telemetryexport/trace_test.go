package telemetryexport_test

import (
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/domain/clock"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/telemetryexport"
)

// nine is 09:00 on the worker's clock, when the task of the attempts below is
// ready.
var nine = time.Date(2026, 12, 24, 9, 0, 0, 0, time.UTC)

// at is the moment ms milliseconds after nine, on the worker's clock.
func at(ms int) time.Time { return nine.Add(time.Duration(ms) * time.Millisecond) }

// ahead is how far the worker's clock is ahead of continuo's.
const ahead = 40 * time.Second

// orders names the first attempt of the task that builds analytics.fct_orders. Its
// two moments are on continuo's clock.
func orders() protocol.TaskAttempt {
	return protocol.TaskAttempt{Tenant: "acme", Project: "sales", Schema: "analytics", Table: "fct_orders", Schedule: "daily",
		Run: "run-1", Task: "task-1", Number: 0, Release: "rel-7", TaskReadyAt: at(0).Add(-ahead), DispatchedAt: at(1500).Add(-ahead)}
}

// succeeded is the exit record of that attempt: dbt sent three queries, one of them
// before the node's code started, and the last one failed.
func succeeded() attempt.Record {
	return attempt.Record{
		Attempt: "a-1", Ending: model.WorkerEndingNone, ClockOffset: clock.Reading{Offset: ahead, Known: true}, Runtime: model.NodeRuntimeDbt,
		Telemetry: attempt.Telemetry{JobCreatedAt: at(1620), PodHasMachineAt: at(2020), PodName: "orders-x7k2m", MachineName: "machine-1",
			MainContainerStartedAt: at(4318), CodeStartedAt: at(5318), RuntimeExitedAt: at(9102)},
		NodeTelemetry: model.NodeTelemetry{CPUTime: ms(2500), MemoryPeakBytes: new(int64(734003200)),
			RuntimeStart: ms(800), WarehouseTime: ms(3000), RuntimeWork: ms(984),
			QueryTotals: []model.QueryTotals{{Kind: "SELECT", Count: 40}, {Kind: "INSERT", Count: 1}},
			Queries: []model.ListedQuery{
				{Position: 1, Kind: "SELECT", SentAfter: 500 * time.Millisecond, Time: 200 * time.Millisecond, Rows: new(int64(12)), BeforeCodeStart: true},
				{Position: 2, Kind: "INSERT", Table: "analytics.fct_orders", SentAfter: 1200 * time.Millisecond, Time: 2500 * time.Millisecond, Rows: new(int64(0))},
				{Position: 41, Kind: "SELECT", SentAfter: 4000 * time.Millisecond, Time: 300 * time.Millisecond, Failed: true},
			}},
	}
}

func ms(n int) *time.Duration { return new(time.Duration(n) * time.Millisecond) }

// told is a span as a tenant's tool shows it.
type told struct {
	Name, Under string
	From, To    string
	Client      bool
	Failed      bool
	Attributes  map[string]any
}

// show is the spans of trace as a tenant's tool shows them, each under the name of
// its parent, and its times after nine.
func show(t *testing.T, trace telemetryexport.Trace) []told {
	t.Helper()
	names := map[telemetryexport.SpanID]string{{}: ""}
	for _, s := range trace.Spans {
		require.NotContains(t, names, s.ID, "no two spans share an ID, and none is all zeros")
		names[s.ID] = s.Name
	}
	var out []told
	for _, s := range trace.Spans {
		require.Contains(t, names, s.Parent, "the parent of %s is in the trace", s.Name)
		attributes := map[string]any{}
		for _, a := range s.Attributes {
			require.NotContains(t, attributes, a.Name)
			attributes[a.Name] = a.Value
		}
		out = append(out, told{Name: s.Name, Under: names[s.Parent], From: s.Start.Sub(nine).String(), To: s.End.Sub(nine).String(),
			Client: s.Client, Failed: s.Failed, Attributes: attributes})
	}
	return out
}

func TestOf_AnAttemptIsOneTraceWithItsStagesAndItsQueries(t *testing.T) {
	trace := telemetryexport.Of(orders(), succeeded(), at(9350), "postgres")

	assert.Equal(t, []telemetryexport.Attribute{
		{Name: "continuo.tenant.id", Value: "acme"},
		{Name: "continuo.project.name", Value: "sales"},
		{Name: "continuo.node.schema", Value: "analytics"},
		{Name: "continuo.node.table", Value: "fct_orders"},
		{Name: "continuo.schedule.name", Value: "daily"},
		{Name: "continuo.run.id", Value: "run-1"},
		{Name: "continuo.task.id", Value: "task-1"},
		{Name: "continuo.attempt.number", Value: int64(0)},
		{Name: "continuo.release.id", Value: "rel-7"},
	}, trace.Attributes, "every span names its attempt")
	stage := func(seconds float64) map[string]any { return map[string]any{"continuo.stage.time": seconds} }
	assert.Equal(t, []told{
		{Name: "attempt", From: "0s", To: "9.35s", Attributes: map[string]any{
			"k8s.pod.name": "orders-x7k2m", "k8s.node.name": "machine-1", "continuo.cpu.time": 2.5, "continuo.memory.peak": int64(734003200),
			"continuo.warehouse.time": 3.0, "continuo.query.count": int64(41)}},
		{Name: "continuo lease wait", Under: "attempt", From: "0s", To: "1.5s", Attributes: stage(1.5)},
		{Name: "continuo wait", Under: "attempt", From: "1.5s", To: "1.62s", Attributes: stage(0.12)},
		{Name: "Kubernetes wait", Under: "attempt", From: "1.62s", To: "2.02s", Attributes: stage(0.4)},
		{Name: "Kubernetes start", Under: "attempt", From: "2.02s", To: "4.318s", Attributes: stage(2.298)},
		{Name: "dbt start", Under: "attempt", From: "4.318s", To: "5.318s", Attributes: stage(0.8)},
		{Name: "dbt work", Under: "attempt", From: "5.318s", To: "9.102s", Attributes: stage(0.984)},
		{Name: "continuo end", Under: "attempt", From: "9.102s", To: "9.35s", Attributes: stage(0.248)},
		{Name: "SELECT", Under: "dbt start", From: "4.818s", To: "5.018s", Client: true, Attributes: map[string]any{
			"db.system.name": "postgresql", "db.operation.name": "SELECT", "db.response.returned_rows": int64(12),
			"continuo.query.position": int64(1), "continuo.query.before_code_start": true}},
		{Name: "INSERT analytics.fct_orders", Under: "dbt work", From: "5.518s", To: "8.018s", Client: true, Attributes: map[string]any{
			"db.system.name": "postgresql", "db.operation.name": "INSERT", "db.collection.name": "analytics.fct_orders",
			"db.response.returned_rows": int64(0), "continuo.query.position": int64(2), "continuo.query.before_code_start": false}},
		{Name: "SELECT", Under: "dbt work", From: "8.318s", To: "8.618s", Client: true, Failed: true, Attributes: map[string]any{
			"db.system.name": "postgresql", "db.operation.name": "SELECT", "error.type": "_OTHER",
			"continuo.query.position": int64(41), "continuo.query.before_code_start": false}},
	}, show(t, trace))
}

// stageOf is the glossary's name of each stage a span stands for.
var stageOf = map[string]model.AttemptStage{
	"continuo lease wait": model.AttemptStageContinuoLeaseWait, "continuo wait": model.AttemptStageContinuoWait,
	"Kubernetes wait": model.AttemptStageKubernetesWait, "Kubernetes start": model.AttemptStageKubernetesStart,
	"Python start": model.AttemptStageRuntimeStart, "Python work": model.AttemptStageRuntimeWork,
	"runtime": model.AttemptStageRuntime, "continuo end": model.AttemptStageContinuoEnd,
}

// run-controller's own test (run-controller/domain/stages) reads the same attempts,
// so a tenant's tools and continuo's own pages tell the same stages.
func TestOf_TellsTheStagesRunControllerTells(t *testing.T) {
	raw, err := os.ReadFile("../../../pkg/nodetelemetry/testdata/attempt_stages.json")
	require.NoError(t, err)
	var cases []struct {
		Name          string `json:"name"`
		TaskReady     *int   `json:"task_ready_ms"`
		Dispatched    *int   `json:"dispatched_ms"`
		JobCreated    *int   `json:"job_created_ms"`
		HasMachine    *int   `json:"pod_has_machine_ms"`
		MainStarted   *int   `json:"main_container_started_ms"`
		CodeStarted   *int   `json:"code_started_ms"`
		Exited        *int   `json:"runtime_exited_ms"`
		PodStarted    *int   `json:"container_started_ms"`
		PodFinished   *int   `json:"container_finished_ms"`
		RuntimeStart  *int   `json:"runtime_start_ms"`
		WarehouseTime *int   `json:"warehouse_time_ms"`
		RuntimeWork   *int   `json:"runtime_work_ms"`
		Ended         int    `json:"ended_ms"`

		Stages map[model.AttemptStage]int64 `json:"stages"`
	}
	require.NoError(t, json.Unmarshal(raw, &cases))
	require.NotEmpty(t, cases)
	moment := func(ms *int) time.Time {
		if ms == nil {
			return time.Time{}
		}
		return at(*ms)
	}
	kubernetes := func(ms *int) *time.Time {
		if ms == nil {
			return nil
		}
		return new(at(*ms))
	}
	split := func(n *int) *time.Duration {
		if n == nil {
			return nil
		}
		return ms(*n)
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			rec := attempt.Record{Attempt: "a-1", ClockOffset: clock.Reading{Known: true}, Runtime: model.NodeRuntimePython,
				Containers: []attempt.ContainerEnd{{Name: "main", Terminated: c.PodFinished != nil, StartedAt: kubernetes(c.PodStarted), FinishedAt: kubernetes(c.PodFinished)}},
				Telemetry: attempt.Telemetry{JobCreatedAt: moment(c.JobCreated), PodHasMachineAt: moment(c.HasMachine),
					MainContainerStartedAt: moment(c.MainStarted), CodeStartedAt: moment(c.CodeStarted), RuntimeExitedAt: moment(c.Exited)},
				NodeTelemetry: model.NodeTelemetry{RuntimeStart: split(c.RuntimeStart), WarehouseTime: split(c.WarehouseTime), RuntimeWork: split(c.RuntimeWork)}}
			task := protocol.TaskAttempt{TaskReadyAt: moment(c.TaskReady), DispatchedAt: moment(c.Dispatched)}

			spans := show(t, telemetryexport.Of(task, rec, at(c.Ended), "postgres"))

			got := map[model.AttemptStage]int64{}
			var sum float64
			for _, s := range spans[1:] {
				require.Contains(t, stageOf, s.Name)
				seconds := s.Attributes["continuo.stage.time"].(float64)
				got[stageOf[s.Name]] = int64(seconds*1000 + 0.5)
				sum += seconds
			}
			if waited, ok := spans[0].Attributes["continuo.warehouse.time"]; ok {
				got[model.AttemptStageWarehouseTime] = int64(waited.(float64)*1000 + 0.5)
				sum += waited.(float64)
			}
			assert.Equal(t, c.Stages, got)
			from, err := time.ParseDuration(spans[0].From)
			require.NoError(t, err)
			to, err := time.ParseDuration(spans[0].To)
			require.NoError(t, err)
			assert.InDelta(t, (to - from).Seconds(), sum, 1e-6, "the stage times and the warehouse time add up to the attempt span")
		})
	}
}

func TestSystemName_NamesEveryEngineAsTheSpanListDoes(t *testing.T) {
	assert.ElementsMatch(t, []string{"postgres", "trino", "duckdb"}, checks.Engines())
	for engine, name := range map[string]string{"postgres": "postgresql", "trino": "trino", "duckdb": "duckdb"} {
		assert.Equal(t, name, telemetryexport.SystemName(engine))
	}
}

// spanNames are the names of the spans of trace, each query with its parent's.
func spanNames(t *testing.T, trace telemetryexport.Trace) []string {
	t.Helper()
	var out []string
	for _, s := range show(t, trace) {
		if s.Client {
			s.Name += " under " + s.Under
		}
		out = append(out, s.Name)
	}
	return out
}

func TestOf_WithoutTheCodeStartTheQueriesAreUnderOneRuntimeSpan(t *testing.T) {
	rec := succeeded()
	rec.Telemetry.CodeStartedAt, rec.NodeTelemetry.RuntimeWork = time.Time{}, nil
	rec.NodeTelemetry.RuntimeStart = ms(1784)
	for i := range rec.NodeTelemetry.Queries {
		rec.NodeTelemetry.Queries[i].BeforeCodeStart = true
	}

	trace := telemetryexport.Of(orders(), rec, at(9350), "trino")

	assert.Equal(t, []string{"attempt", "continuo lease wait", "continuo wait", "Kubernetes wait", "Kubernetes start", "runtime", "continuo end",
		"SELECT under runtime", "INSERT analytics.fct_orders under runtime", "SELECT under runtime"}, spanNames(t, trace))
	assert.Equal(t, map[string]any{"continuo.stage.time": 1.784}, show(t, trace)[5].Attributes, "the span's 4.784 s less 3 s of queries")
}

func TestOf_ALaterAttemptHasNoLeaseWaitAndAnAttemptThatEndedEarlyNoLaterStage(t *testing.T) {
	task := orders()
	task.Number, task.TaskReadyAt = 1, time.Time{}
	refused := attempt.Record{Attempt: "a-2", Ending: model.WorkerEndingRefused, ClockOffset: clock.Reading{Offset: ahead, Known: true}}

	trace := telemetryexport.Of(task, refused, at(1800), "postgres")

	assert.Contains(t, trace.Attributes, telemetryexport.Attribute{Name: "continuo.attempt.number", Value: int64(1)})
	assert.Equal(t, []told{
		{Name: "attempt", From: "1.5s", To: "1.8s", Attributes: map[string]any{}},
		{Name: "continuo wait", Under: "attempt", From: "1.5s", To: "1.8s", Attributes: map[string]any{"continuo.stage.time": 0.3}},
	}, show(t, trace), "what the worker does not know is left out")
}

func TestOf_AMomentNobodyToldCountsAsTheNextOneTold(t *testing.T) {
	rec := succeeded()
	rec.Telemetry.PodHasMachineAt = time.Time{}

	spans := show(t, telemetryexport.Of(orders(), rec, at(9350), "postgres"))

	assert.Equal(t, []string{"Kubernetes wait", "1.62s", "4.318s"}, []string{spans[3].Name, spans[3].From, spans[3].To})
	assert.Equal(t, []string{"Kubernetes start", "4.318s", "4.318s"}, []string{spans[4].Name, spans[4].From, spans[4].To})
}

// The worker tells the numbers that count the queries after a restart that lost some
// of them, but not the list.
func TestOf_QueriesTheWorkerLostAreCountedAndHaveNoSpan(t *testing.T) {
	rec := succeeded()
	rec.NodeTelemetry.Queries = nil

	trace := telemetryexport.Of(orders(), rec, at(9350), "postgres")

	assert.Equal(t, []string{"attempt", "continuo lease wait", "continuo wait", "Kubernetes wait", "Kubernetes start", "dbt start", "dbt work", "continuo end"},
		spanNames(t, trace))
	assert.Equal(t, int64(41), show(t, trace)[0].Attributes["continuo.query.count"])
}

// An exit record that a worker of an earlier version sealed on the Job does not say
// which runtime ran the node.
func TestOf_ARuntimeNobodyNamedIsOneSpan(t *testing.T) {
	rec := succeeded()
	rec.Runtime = ""

	names := spanNames(t, telemetryexport.Of(orders(), rec, at(9350), "postgres"))

	assert.Contains(t, names, "SELECT under runtime")
	assert.NotContains(t, names, "dbt work")
}

func TestOf_WhileTheClocksWereNotComparedTheyCountAsOne(t *testing.T) {
	rec := succeeded()
	rec.ClockOffset = clock.Reading{}
	task := orders()
	task.TaskReadyAt, task.DispatchedAt = at(0), at(1500)

	spans := show(t, telemetryexport.Of(task, rec, at(9350), "postgres"))

	assert.Equal(t, []string{"continuo wait", "1.5s", "1.62s"}, []string{spans[2].Name, spans[2].From, spans[2].To})
}

func TestOf_AnAttemptHasTheSameIDsEachTimeAndNoOtherAttemptHasThem(t *testing.T) {
	first := telemetryexport.Of(orders(), succeeded(), at(9350), "postgres")
	again := telemetryexport.Of(orders(), succeeded(), at(9400), "postgres")
	retry := succeeded()
	retry.Attempt = "a-2"
	other := telemetryexport.Of(orders(), retry, at(9350), "postgres")

	assert.Equal(t, first.ID, again.ID)
	assert.NotEqual(t, first.ID, other.ID)
	assert.NotZero(t, first.ID)
	for i := range first.Spans {
		assert.Equal(t, first.Spans[i].ID, again.Spans[i].ID)
		assert.NotEqual(t, first.Spans[i].ID, other.Spans[i].ID)
	}
}
