package redis

import (
	"testing"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	goredis "github.com/redis/go-redis/v9"
)

// TestDecodeCompileCompletedPerNode verifies that the compile.completed:v1
// "payload" field is decoded into compileResultDTO — including the per_node
// array and the failed-container attribution execution-controller emits — and
// that toInput carries every value onto the tag-free handler input.
func TestDecodeCompileCompletedPerNode(t *testing.T) {
	msg := goredis.XMessage{
		ID: "0-1",
		Values: map[string]any{
			"payload": `{
				"release_id":   "rel-1",
				"status":       "failed",
				"error_detail": "Compilation Error",
				"per_node": [
					{
						"node_id":          "core",
						"status":           "failed",
						"dbt_log_uri":      "s3://c.log",
						"run_results_uri":  "s3://c.json",
						"attempt_id":       "8b0e6f7c-2f3a-4d6e-9b1a-0c5d7e3f4a21",
						"duration_ms":      120,
						"failed_container": "parse-prod",
						"failure_reason":   "compiled_code_unwritten"
					}
				]
			}`,
		},
	}

	var dto compileResultDTO
	if err := decodePayload(msg, &dto); err != nil {
		t.Fatalf("decodePayload: %v", err)
	}
	in := dto.toInput()

	if in.ReleaseID != "rel-1" {
		t.Errorf("ReleaseID: want %q got %q", "rel-1", in.ReleaseID)
	}
	if in.Status != "failed" {
		t.Errorf("Status: want %q got %q", "failed", in.Status)
	}
	if in.ErrorDetail != "Compilation Error" {
		t.Errorf("ErrorDetail: want %q got %q", "Compilation Error", in.ErrorDetail)
	}
	if len(in.PerNode) != 1 {
		t.Fatalf("PerNode length: want 1 got %d", len(in.PerNode))
	}
	node := in.PerNode[0]
	if node.NodeID != "core" {
		t.Errorf("PerNode[0].NodeID: want %q got %q", "core", node.NodeID)
	}
	if node.Status != "failed" {
		t.Errorf("PerNode[0].Status: want %q got %q", "failed", node.Status)
	}
	if node.DBTLogURI != "s3://c.log" {
		t.Errorf("PerNode[0].DBTLogURI: want %q got %q", "s3://c.log", node.DBTLogURI)
	}
	if node.AttemptID != "8b0e6f7c-2f3a-4d6e-9b1a-0c5d7e3f4a21" {
		t.Errorf("PerNode[0].AttemptID: want %q got %q", "8b0e6f7c-2f3a-4d6e-9b1a-0c5d7e3f4a21", node.AttemptID)
	}
	if node.RunResultsURI != "s3://c.json" {
		t.Errorf("PerNode[0].RunResultsURI: want %q got %q", "s3://c.json", node.RunResultsURI)
	}
	if node.DurationMS != 120 {
		t.Errorf("PerNode[0].DurationMS: want 120 got %d", node.DurationMS)
	}
	if node.FailedContainer != "parse-prod" {
		t.Errorf("PerNode[0].FailedContainer: want %q got %q", "parse-prod", node.FailedContainer)
	}
	if node.FailureReason != pkgmodel.FailureReasonCompiledCodeUnwritten {
		t.Errorf("PerNode[0].FailureReason: want %q got %q", pkgmodel.FailureReasonCompiledCodeUnwritten, node.FailureReason)
	}
}

// TestDecodeSeedBuildCompletedPerNode verifies the seed.build.completed:v1
// payload decodes through its own DTO onto the tag-free handler input.
func TestDecodeSeedBuildCompletedPerNode(t *testing.T) {
	msg := goredis.XMessage{
		ID: "0-1",
		Values: map[string]any{
			"payload": `{
				"release_id":   "rel-2",
				"status":       "failed",
				"error_detail": "Database Error in seed s",
				"per_node": [
					{"node_id": "svc.sch.s", "status": "failed", "dbt_log_uri": "s3://s.log"}
				]
			}`,
		},
	}

	var dto seedBuildResultDTO
	if err := decodePayload(msg, &dto); err != nil {
		t.Fatalf("decodePayload: %v", err)
	}
	in := dto.toInput()

	if in.ReleaseID != "rel-2" {
		t.Errorf("ReleaseID: want %q got %q", "rel-2", in.ReleaseID)
	}
	if in.Status != "failed" {
		t.Errorf("Status: want %q got %q", "failed", in.Status)
	}
	if in.ErrorDetail != "Database Error in seed s" {
		t.Errorf("ErrorDetail: want %q got %q", "Database Error in seed s", in.ErrorDetail)
	}
	if len(in.PerNode) != 1 {
		t.Fatalf("PerNode length: want 1 got %d", len(in.PerNode))
	}
	if in.PerNode[0].NodeID != "svc.sch.s" || in.PerNode[0].DBTLogURI != "s3://s.log" {
		t.Errorf("PerNode[0]: got %+v", in.PerNode[0])
	}
}

// A seed-build result whose candidate schema could not be created says so,
// and the handler's input carries it with the schema Job's message.
func TestSeedBuildResultDTO_CarriesACandidateSchemaNotCreated(t *testing.T) {
	var dto seedBuildResultDTO
	if err := decodePayload(goredis.XMessage{Values: map[string]any{"payload": `{"release_id":"rel-4","status":"failed",` +
		`"per_node":[{"node_id":"svc.sch.s","status":"skipped"}],"candidate_schema_not_created":true,` +
		`"error_detail":"permission denied for database warehouse"}`}}, &dto); err != nil {
		t.Fatalf("decodePayload: %v", err)
	}
	in := dto.toInput()
	if !in.CandidateSchemaNotCreated || in.ErrorDetail != "permission denied for database warehouse" {
		t.Errorf("want the schema failure and its message, got %+v", in)
	}
}

// Each leg result says that a Job of the leg was killed at its memory limit, and
// the handler's input carries it with the worker's sentence.
func TestLegResultDTOs_CarryAJobKilledForMemory(t *testing.T) {
	msg := goredis.XMessage{Values: map[string]any{"payload": `{"release_id":"rel-6","status":"failed","aggregate_status":"failed",` +
		`"job_out_of_memory":true,"error_detail":"the compile Job of project core was killed at its memory limit of 2Gi"}`}}
	var compile compileResultDTO
	var seed seedBuildResultDTO
	var tables tableCheckResultDTO
	var validation handlers.HandleValidationResultInput
	for _, dto := range []any{&compile, &seed, &tables, &validation} {
		if err := decodePayload(msg, dto); err != nil {
			t.Fatalf("decodePayload %T: %v", dto, err)
		}
	}
	const sentence = "the compile Job of project core was killed at its memory limit of 2Gi"
	for leg, got := range map[string]struct {
		killed bool
		detail string
	}{
		"compile":     {compile.toInput().JobOutOfMemory, compile.toInput().ErrorDetail},
		"seed build":  {seed.toInput().JobOutOfMemory, seed.toInput().ErrorDetail},
		"table check": {tables.toInput().JobOutOfMemory, tables.toInput().ErrorDetail},
		"validation":  {validation.JobOutOfMemory, validation.ErrorDetail},
	} {
		if !got.killed || got.detail != sentence {
			t.Errorf("%s: want the memory kill and its sentence, got %+v", leg, got)
		}
	}
}

// A compile or seed-build result whose recipe the worker refused says so, and
// the handler's input carries it with the worker's sentence.
func TestLegResultDTOs_CarryARecipeTheWorkerRefused(t *testing.T) {
	payload := `{"release_id":"rel-5","status":"failed","per_node":[{"node_id":"core","status":"failed"}],` +
		`"recipe_refused":true,"error_detail":"refused (unknown_secret_role): container compile names the role warehouse_verify"}`
	var compile compileResultDTO
	if err := decodePayload(goredis.XMessage{Values: map[string]any{"payload": payload}}, &compile); err != nil {
		t.Fatalf("decodePayload: %v", err)
	}
	if in := compile.toInput(); !in.RecipeRefused || in.ErrorDetail == "" {
		t.Errorf("compile: want the refusal and its sentence, got %+v", in)
	}
	var seed seedBuildResultDTO
	if err := decodePayload(goredis.XMessage{Values: map[string]any{"payload": payload}}, &seed); err != nil {
		t.Fatalf("decodePayload: %v", err)
	}
	if in := seed.toInput(); !in.RecipeRefused || in.ErrorDetail == "" {
		t.Errorf("seed build: want the refusal and its sentence, got %+v", in)
	}
}

// A payload with no per_node key leaves the input's slice nil, and one with an
// empty array leaves it non-nil: the rejection body the leg emits repeats that
// difference as null vs [].
func TestStageNodeResultsPreserveNilVersusEmpty(t *testing.T) {
	var absent compileResultDTO
	if err := decodePayload(goredis.XMessage{Values: map[string]any{
		"payload": `{"release_id":"rel-3","status":"failed"}`,
	}}, &absent); err != nil {
		t.Fatalf("decodePayload: %v", err)
	}
	if absent.toInput().PerNode != nil {
		t.Errorf("an absent per_node must map to a nil slice, got %#v", absent.toInput().PerNode)
	}

	var empty compileResultDTO
	if err := decodePayload(goredis.XMessage{Values: map[string]any{
		"payload": `{"release_id":"rel-3","status":"failed","per_node":[]}`,
	}}, &empty); err != nil {
		t.Fatalf("decodePayload: %v", err)
	}
	got := empty.toInput().PerNode
	if got == nil || len(got) != 0 {
		t.Errorf("an empty per_node must map to a non-nil empty slice, got %#v", got)
	}
}

// TestDecodeSeedBuildCompletedDependentsCheck verifies that a per-node
// dependents_check entry decodes onto the handler's NodeResult as domain findings
// and that an entry without one carries none.
func TestDecodeSeedBuildCompletedDependentsCheck(t *testing.T) {
	msg := goredis.XMessage{
		ID: "0-1",
		Values: map[string]any{
			"payload": `{
				"release_id": "rel-3",
				"status":     "ok",
				"per_node": [
					{"node_id": "analytics.seed_fx_rates_eur", "status": "ok",
					 "dependents_check": {
						"drop_semantics": "drop_fails",
						"completeness":   "exact",
						"checked":        true,
						"dependents": [
							{"schema": "analytics", "name": "fx_rates_current", "kind": "view", "owner": "dbt", "depth": 1, "allowed": true},
							{"schema": "bi", "name": "fx_rates_report", "kind": "view", "owner": "bi", "depth": 1, "allowed": false}
						]
					 }},
					{"node_id": "analytics.seed_zones", "status": "ok"}
				]
			}`,
		},
	}

	var dto seedBuildResultDTO
	if err := decodePayload(msg, &dto); err != nil {
		t.Fatalf("decodePayload: %v", err)
	}
	in := dto.toInput()

	if len(in.PerNode) != 2 {
		t.Fatalf("PerNode length: want 2 got %d", len(in.PerNode))
	}
	f := in.PerNode[0].DependentsCheck
	if f == nil {
		t.Fatal("PerNode[0].DependentsCheck: want findings, got nil")
	}
	if f.DropSemantics != "drop_fails" || f.Completeness != "exact" || !f.Checked {
		t.Errorf("findings header: got %+v", *f)
	}
	if len(f.Dependents) != 2 || f.Dependents[1].Schema != "bi" || f.Dependents[1].Name != "fx_rates_report" || f.Dependents[1].Allowed {
		t.Errorf("dependents: got %+v", f.Dependents)
	}
	if in.PerNode[1].DependentsCheck != nil {
		t.Errorf("PerNode[1].DependentsCheck: want nil, got %+v", *in.PerNode[1].DependentsCheck)
	}
}
