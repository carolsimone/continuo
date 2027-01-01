package serialization

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
)

// goldenAttemptFacts is the exact JSON every fact of an attempt is stored as
// in deployments.facts. failure_class is derived from failure_reason.
const goldenAttemptFacts = `{"job_created_at":"2026-10-20T23:01:20.987Z","pod_has_machine_at":"2026-10-20T23:01:21.356Z","pod_name":"svc-s-t-7f3e1a2b-x7k2m","machine_name":"machine-1","memory_limit_bytes":1073741824,"main_container_started_at":"2026-10-20T23:01:24.318Z","code_started_at":"2026-10-20T23:01:32.655Z","runtime_exited_at":"2026-10-20T23:01:51.902Z","started_at":"2026-10-20T23:01:24.105Z","finished_at":"2026-10-20T23:01:51.93Z","exit_code":137,"failed_container":"dbt-job","termination_reason":"OOMKilled","job_succeeded":true,"message":"OOMKilled: out of memory","nothing_to_do":true,"log_s3_key":"logs/task-executions/svc/s/t/e.log","run_results_uri":"run-results/task-executions/svc/s/t/e.json","log_message":"Killed","parse_cache":"hydrated","parse_cache_reason":"cache miss","stop_requested_at":"2026-10-20T23:01:40Z","failure_class":"resource","failure_reason":"oom_killed","ending_reason":"oom_killed","worker_stop":"own_end"}`

func TestAttemptFactsDTORoundTrip(t *testing.T) {
	created := time.Date(2026, 10, 20, 23, 1, 20, 987_000_000, time.UTC)
	placed := time.Date(2026, 10, 20, 23, 1, 21, 356_000_000, time.UTC)
	started := time.Date(2026, 10, 20, 23, 1, 24, 105_000_000, time.UTC)
	finished := time.Date(2026, 10, 20, 23, 1, 51, 930_000_000, time.UTC)
	stopAsked := time.Date(2026, 10, 20, 23, 1, 40, 0, time.UTC)
	code := int32(137)
	want := model.AttemptFacts{
		Telemetry: workerconn.Telemetry{JobCreatedAt: &created, PodHasMachineAt: &placed,
			PodName: "svc-s-t-7f3e1a2b-x7k2m", MachineName: "machine-1", MemoryLimitBytes: 1 << 30,
			MainContainerStartedAt: new(time.Date(2026, 10, 20, 23, 1, 24, 318_000_000, time.UTC)),
			CodeStartedAt:          new(time.Date(2026, 10, 20, 23, 1, 32, 655_000_000, time.UTC)),
			RuntimeExitedAt:        new(time.Date(2026, 10, 20, 23, 1, 51, 902_000_000, time.UTC))},
		StartedAt: &started, FinishedAt: &finished, ExitCode: &code, FailedContainer: "dbt-job",
		TerminationReason: "OOMKilled", JobSucceeded: true,
		Message: "OOMKilled: out of memory", NothingToDo: true,
		LogKey: "logs/task-executions/svc/s/t/e.log", RunResultsKey: "run-results/task-executions/svc/s/t/e.json",
		LogMessage: "Killed", ParseCache: "hydrated", ParseCacheReason: "cache miss",
		StopRequestedAt: &stopAsked, Reason: pkgmodel.FailureReasonOOMKilled,
		EndingReason: pkgmodel.FailureReasonOOMKilled, WorkerStop: model.WorkerStopOwnEnd,
	}

	out, err := json.Marshal(AttemptFactsFromDomain(want))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if string(out) != goldenAttemptFacts {
		t.Fatalf("bytes changed:\n got %s\nwant %s", out, goldenAttemptFacts)
	}
	var dto AttemptFactsDTO
	if err := json.Unmarshal([]byte(goldenAttemptFacts), &dto); err != nil {
		t.Fatalf("unmarshal golden: %v", err)
	}
	if got := dto.ToDomain(); !reflect.DeepEqual(got, want) {
		t.Fatalf("toDomain:\n got %+v\nwant %+v", got, want)
	}
}

// Facts an earlier execution-controller stored for an attempt whose Job it
// watched itself carry pod_reason, job_failure_reason and
// awaiting_stop_since, which no attempt records any more: they are read with
// those keys left out.
func TestAttemptFactsDTO_ReadsFactsAnEarlierVersionStored(t *testing.T) {
	earlier := `{"exit_code":137,"pod_reason":"Evicted","job_failure_reason":"DeadlineExceeded","awaiting_stop_since":"2026-10-20T23:01:52Z","failure_reason":"evicted"}`
	var dto AttemptFactsDTO
	if err := json.Unmarshal([]byte(earlier), &dto); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	code := int32(137)
	want := model.AttemptFacts{ExitCode: &code, Reason: pkgmodel.FailureReasonEvicted}
	if got := dto.ToDomain(); !reflect.DeepEqual(got, want) {
		t.Fatalf("toDomain:\n got %+v\nwant %+v", got, want)
	}
}

func TestAttemptFactsDTO_NoFactsEncodesEmpty(t *testing.T) {
	out, err := json.Marshal(AttemptFactsFromDomain(model.AttemptFacts{}))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if string(out) != `{}` {
		t.Fatalf("empty facts = %s, want {}", out)
	}
}

// The dependents check's findings are stored in the facts as dependents_check,
// and the dependents of a dependents check that listed none stay absent.
func TestAttemptFactsDTO_StoresTheDependentsCheckFindings(t *testing.T) {
	want := model.AttemptFacts{DependentsCheck: &seedreload.Findings{DropSemantics: "cascade", Completeness: "exact", Checked: true,
		Dependents: []seedreload.Dependent{{Schema: "bi", Name: "fx_rates_report", Kind: "view", Owner: "bi", Depth: 1}}}}

	out, err := json.Marshal(AttemptFactsFromDomain(want))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	const golden = `{"dependents_check":{"drop_semantics":"cascade","completeness":"exact","checked":true,"dependents":[{"schema":"bi","name":"fx_rates_report","kind":"view","owner":"bi","depth":1,"allowed":false}]}}`
	if string(out) != golden {
		t.Fatalf("bytes changed:\n got %s\nwant %s", out, golden)
	}
	var dto AttemptFactsDTO
	if err := json.Unmarshal(out, &dto); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got := dto.ToDomain(); !reflect.DeepEqual(got, want) {
		t.Fatalf("toDomain:\n got %+v\nwant %+v", got, want)
	}
}

// The node telemetry of an attempt that ended is stored with its facts, query
// list included: the report of a seed's load that waits for its dependents drop
// is written from them later.
func TestAttemptFactsDTO_StoresTheNodeTelemetry(t *testing.T) {
	want := model.AttemptFacts{NodeTelemetry: &pkgmodel.NodeTelemetry{WarehouseTime: new(250512 * time.Microsecond),
		Queries: []pkgmodel.ListedQuery{{Position: 1, Kind: "INSERT", Table: "analytics.fx_rates", Time: 250512 * time.Microsecond, Rows: new(int64(14))}}}}

	out, err := json.Marshal(AttemptFactsFromDomain(want))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	const golden = `{"node_telemetry":{"warehouse_time_seconds":0.250512,"queries":[{"position":1,"kind":"INSERT","table":"analytics.fx_rates","sent_after_seconds":0,"time_seconds":0.250512,"rows":14}]}}`
	if string(out) != golden {
		t.Fatalf("bytes changed:\n got %s\nwant %s", out, golden)
	}
	var dto AttemptFactsDTO
	if err := json.Unmarshal(out, &dto); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got := dto.ToDomain(); !reflect.DeepEqual(got, want) {
		t.Fatalf("toDomain:\n got %+v\nwant %+v", got, want)
	}
}

// A table check Job's answer is stored table by table, and read back as it was.
func TestAttemptFactsDTO_StoresTheTableAnswers(t *testing.T) {
	want := model.AttemptFacts{Tables: []model.TableAnswer{{Schema: "finance", Name: "table_a", Present: true}, {Schema: "finance", Name: "table_b"}}}

	out, err := json.Marshal(AttemptFactsFromDomain(want))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	const golden = `{"tables":[{"schema":"finance","name":"table_a","present":true},{"schema":"finance","name":"table_b","present":false}]}`
	if string(out) != golden {
		t.Fatalf("bytes changed:\n got %s\nwant %s", out, golden)
	}
	var dto AttemptFactsDTO
	if err := json.Unmarshal(out, &dto); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got := dto.ToDomain(); !reflect.DeepEqual(got, want) {
		t.Fatalf("toDomain:\n got %+v\nwant %+v", got, want)
	}
}

// What a node's Job warned about is stored sentence by sentence, and read back
// as it was.
func TestAttemptFactsDTO_StoresTheWarnings(t *testing.T) {
	want := model.AttemptFacts{Warnings: []string{"fct_orders.total: one", "fct_orders.code: two"}}

	out, err := json.Marshal(AttemptFactsFromDomain(want))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	const golden = `{"warnings":["fct_orders.total: one","fct_orders.code: two"]}`
	if string(out) != golden {
		t.Fatalf("bytes changed:\n got %s\nwant %s", out, golden)
	}
	var dto AttemptFactsDTO
	if err := json.Unmarshal(out, &dto); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got := dto.ToDomain(); !reflect.DeepEqual(got, want) {
		t.Fatalf("toDomain:\n got %+v\nwant %+v", got, want)
	}
}
