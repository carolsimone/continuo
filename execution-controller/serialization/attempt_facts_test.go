package serialization

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
)

// goldenAttemptFacts is the exact JSON every fact of an attempt is stored as
// in deployments.facts. failure_class is derived from failure_reason.
const goldenAttemptFacts = `{"started_at":"2026-10-20T23:01:24.105Z","finished_at":"2026-10-20T23:01:51.93Z","exit_code":137,"failed_container":"dbt-job","termination_reason":"OOMKilled","pod_reason":"Evicted","job_succeeded":true,"job_failure_reason":"DeadlineExceeded","message":"OOMKilled: out of memory","nothing_to_do":true,"log_s3_key":"logs/task-executions/svc/s/t/e.log","run_results_uri":"run-results/task-executions/svc/s/t/e.json","log_message":"Killed","parse_cache":"hydrated","parse_cache_reason":"cache miss","awaiting_stop_since":"2026-10-20T23:01:52Z","stop_requested_at":"2026-10-20T23:01:40Z","failure_class":"resource","failure_reason":"oom_killed","ending_reason":"oom_killed","worker_stop":"own_end"}`

func TestAttemptFactsDTORoundTrip(t *testing.T) {
	started := time.Date(2026, 10, 20, 23, 1, 24, 105_000_000, time.UTC)
	finished := time.Date(2026, 10, 20, 23, 1, 51, 930_000_000, time.UTC)
	stuck := time.Date(2026, 10, 20, 23, 1, 52, 0, time.UTC)
	stopAsked := time.Date(2026, 10, 20, 23, 1, 40, 0, time.UTC)
	code := int32(137)
	want := model.AttemptFacts{
		StartedAt: &started, FinishedAt: &finished, ExitCode: &code, FailedContainer: "dbt-job",
		TerminationReason: "OOMKilled", PodReason: "Evicted", JobSucceeded: true, JobFailureReason: "DeadlineExceeded",
		Message: "OOMKilled: out of memory", NothingToDo: true,
		LogKey: "logs/task-executions/svc/s/t/e.log", RunResultsKey: "run-results/task-executions/svc/s/t/e.json",
		LogMessage: "Killed", ParseCache: "hydrated", ParseCacheReason: "cache miss",
		AwaitingStopSince: &stuck, StopRequestedAt: &stopAsked, Reason: pkgmodel.FailureReasonOOMKilled,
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
