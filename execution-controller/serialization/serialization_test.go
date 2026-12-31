package serialization

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// goldenDeployTask is the exact JSON a fully-populated command.DeployTask is
// stored as in deployments.job_params. Every tagged field is present.
const goldenDeployTask = `{"task_id":"t","run_id":"s","schedule_name":"sn","project_name":"svc","schema_name":"sch","table_name":"tbl","job_name":"j","node_type":"dbt-model","image_tag":"v1","attempt":1,"operation":"test","timeout_seconds":86400}`

func TestDeployTaskDTORoundTrip(t *testing.T) {
	var dto DeployTaskDTO
	if err := json.Unmarshal([]byte(goldenDeployTask), &dto); err != nil {
		t.Fatalf("unmarshal golden: %v", err)
	}
	got := dto.ToDomain()
	want := command.DeployTask{
		TaskID: "t", RunID: "s", ScheduleName: "sn", ProjectName: "svc",
		SchemaName: "sch", TableName: "tbl", JobName: "j", NodeType: "dbt-model",
		ImageTag: "v1", Attempt: 1, Operation: "test", TimeoutSeconds: 86400,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("toDomain:\n got %+v\nwant %+v", got, want)
	}
	out, err := json.Marshal(DeployTaskFromDomain(got))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if string(out) != goldenDeployTask {
		t.Fatalf("bytes changed:\n got %s\nwant %s", out, goldenDeployTask)
	}
}

// The release and the two moments of the dispatch are stored with the command,
// so the attempt's Run names them however long the attempt waited for Job
// capacity.
func TestDeployTaskDTO_KeepsTheReleaseAndTheTwoMoments(t *testing.T) {
	const golden = `{"task_id":"t","run_id":"s","schedule_name":"sn","project_name":"svc","schema_name":"sch","table_name":"tbl","job_name":"j","node_type":"dbt-model","image_tag":"v1","attempt":0,"operation":"run","release_id":"rel-9f2c4e71","task_ready_at":"2026-12-26T08:00:00.123456Z","dispatched_at":"2026-12-26T08:00:03.5Z"}`
	var dto DeployTaskDTO
	require.NoError(t, json.Unmarshal([]byte(golden), &dto))

	cmd := dto.ToDomain()

	ready, dispatched := time.Date(2026, 12, 26, 8, 0, 0, 123456000, time.UTC), time.Date(2026, 12, 26, 8, 0, 3, 500000000, time.UTC)
	assert.Equal(t, "rel-9f2c4e71", cmd.ReleaseID)
	assert.Equal(t, &ready, cmd.TaskReadyAt)
	assert.Equal(t, &dispatched, cmd.DispatchedAt)
	out, err := json.Marshal(DeployTaskFromDomain(cmd))
	require.NoError(t, err)
	assert.Equal(t, golden, string(out))
}

// A stored job_params that holds a "mode" key still decodes, and the mode is
// dropped: the DTO has no mode field, so it does not survive a re-encode.
func TestDeployTaskDTO_StoredModeIsIgnored(t *testing.T) {
	var dto DeployTaskDTO
	if err := json.Unmarshal([]byte(`{"task_id":"t","job_name":"j","mode":"promote_seed"}`), &dto); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	out, err := json.Marshal(dto)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(out), "mode") {
		t.Fatalf("the mode survived: %s", out)
	}
}

// goldenValidationDeployTask is the exact JSON a fully-populated
// command.ValidationDeployTask is stored as.
const goldenValidationDeployTask = `{"release_id":"r","node_id":"n","project_name":"svc","release_project":"shop","fix":true,"schema_name":"sch","table_name":"tbl","node_type":"dbt-model","image_tag":"v1","job_name":"j","candidate_schema":"cand","candidate_artifact_uri":"s3://c","candidate_tables":[["sch","up"]],"validation_op":"build_from_sql","prod_schema":"prod","upstream_node_ids":["u1"],"manifest_s3_uri":"s3://m","parse_prod_s3_uri":"s3://pp","parse_candidate_s3_uri":"s3://pc","source_overlay_uri":"s3://so"}`

func TestValidationDeployTaskDTORoundTrip(t *testing.T) {
	var dto ValidationDeployTaskDTO
	if err := json.Unmarshal([]byte(goldenValidationDeployTask), &dto); err != nil {
		t.Fatalf("unmarshal golden: %v", err)
	}
	got := dto.ToDomain()
	want := command.ValidationDeployTask{
		ReleaseID: "r", NodeID: "n", ProjectName: "svc", ReleaseProject: "shop", Fix: true, SchemaName: "sch", TableName: "tbl",
		NodeType: "dbt-model", ImageTag: "v1", JobName: "j", CandidateSchema: "cand",
		CandidateArtifactURI: "s3://c", CandidateTables: [][2]string{{"sch", "up"}},
		ValidationOp: string(pkg_model.ValidationOpBuildFromSQL), ProdSchema: "prod",
		UpstreamNodeIDs: []string{"u1"}, ManifestS3URI: "s3://m",
		ParseProdS3URI: "s3://pp", ParseCandidateS3URI: "s3://pc", SourceOverlayURI: "s3://so",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("toDomain:\n got %+v\nwant %+v", got, want)
	}
	out, err := json.Marshal(ValidationDeployTaskFromDomain(got))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if string(out) != goldenValidationDeployTask {
		t.Fatalf("bytes changed:\n got %s\nwant %s", out, goldenValidationDeployTask)
	}
}

func TestValidationDeployTaskOmitemptyShape(t *testing.T) {
	out, err := json.Marshal(ValidationDeployTaskFromDomain(command.ValidationDeployTask{ReleaseID: "r"}))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	// fix / parse_prod_s3_uri / parse_candidate_s3_uri / source_overlay_uri are
	// omitempty and absent; upstream_node_ids has no omitempty so a nil slice is null.
	const want = `{"release_id":"r","node_id":"","project_name":"","release_project":"","schema_name":"","table_name":"","node_type":"","image_tag":"","job_name":"","candidate_schema":"","candidate_artifact_uri":"","validation_op":"","prod_schema":"","upstream_node_ids":null,"manifest_s3_uri":""}`
	if string(out) != want {
		t.Fatalf("omitempty shape changed:\n got %s\nwant %s", out, want)
	}
}

func TestDeployTaskDTO_SecretRefRoundTripsAndIsOmittedWhenEmpty(t *testing.T) {
	cmd := command.DeployTask{TaskID: "t", SecretRef: "continuo-api-fx"}
	raw, err := json.Marshal(DeployTaskFromDomain(cmd))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(raw), `"secret_ref":"continuo-api-fx"`) {
		t.Fatalf("secret_ref missing from %s", raw)
	}
	var back DeployTaskDTO
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got := back.ToDomain().SecretRef; got != "continuo-api-fx" {
		t.Fatalf("SecretRef = %q after round trip", got)
	}

	raw, err = json.Marshal(DeployTaskFromDomain(command.DeployTask{TaskID: "t"}))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(raw), "secret_ref") {
		t.Fatalf("empty secret_ref must be omitted, got %s", raw)
	}
}

// TestDeployTaskDTO_StoredJobParamsWithoutSecretRefDecodeEmpty covers rows
// persisted before a node carried a secret_ref: they decode to an empty ref.
func TestDeployTaskDTO_StoredJobParamsWithoutSecretRefDecodeEmpty(t *testing.T) {
	var back DeployTaskDTO
	if err := json.Unmarshal([]byte(goldenDeployTask), &back); err != nil {
		t.Fatalf("unmarshal golden: %v", err)
	}
	if got := back.ToDomain().SecretRef; got != "" {
		t.Fatalf("SecretRef = %q, want empty", got)
	}
}

func TestDeployTaskDTO_RoundTripsContentHash(t *testing.T) {
	raw, err := json.Marshal(DeployTaskFromDomain(command.DeployTask{TaskID: "t", ContentHash: "sha256:91d4c0"}))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(raw), `"content_hash":"sha256:91d4c0"`) {
		t.Fatalf("content_hash missing from %s", raw)
	}
	var back DeployTaskDTO
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got := back.ToDomain().ContentHash; got != "sha256:91d4c0" {
		t.Fatalf("ContentHash = %q after round trip", got)
	}
	raw, err = json.Marshal(DeployTaskFromDomain(command.DeployTask{TaskID: "t"}))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(raw), "content_hash") {
		t.Fatalf("an empty content_hash must be omitted, got %s", raw)
	}
}

// The image digest is stored in job_params, so a Job created after a restart
// still runs the image by digest; a task without one stores none, and a row
// stored without one reads back without one.
func TestDeployTaskDTO_RoundTripsTheImageDigest(t *testing.T) {
	const digest = "sha256:6553655365536553655365536553655365536553655365536553655365536553"
	raw, err := json.Marshal(DeployTaskFromDomain(command.DeployTask{TaskID: "t", ImageDigest: digest}))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var back DeployTaskDTO
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got := back.ToDomain().ImageDigest; got != digest {
		t.Fatalf("ImageDigest = %q after round trip of %s", got, raw)
	}
	raw, err = json.Marshal(DeployTaskFromDomain(command.DeployTask{TaskID: "t"}))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(raw), "image_digest") {
		t.Fatalf("an empty image_digest must be omitted, got %s", raw)
	}
}

// A compile or seed-build leg stores the team image's digest in job_params, so
// a Job created after a restart still runs the image by digest.
func TestValidationDeployTaskDTO_RoundTripsTheImageDigest(t *testing.T) {
	const digest = "sha256:6553655365536553655365536553655365536553655365536553655365536553"
	raw, err := json.Marshal(ValidationDeployTaskFromDomain(command.ValidationDeployTask{JobName: "j", ImageDigest: digest}))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var back ValidationDeployTaskDTO
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got := back.ToDomain().ImageDigest; got != digest {
		t.Fatalf("ImageDigest = %q after round trip of %s", got, raw)
	}
	if got := back.ToDomain().ToValidationJobSpec().ImageDigest; got != digest {
		t.Fatalf("the Job spec's ImageDigest = %q", got)
	}
	raw, err = json.Marshal(ValidationDeployTaskFromDomain(command.ValidationDeployTask{JobName: "j"}))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(raw), "image_digest") {
		t.Fatalf("an empty image_digest must be omitted, got %s", raw)
	}
}

// A seed's dependents check is stored in job_params as the dispatch carried it, so a
// Job created or adopted after a restart still runs it. Its lists are stored
// as arrays, `[]` when empty, and a task without a dependents check stores none.
func TestDeployTaskDTO_RoundTripsTheDependentsCheck(t *testing.T) {
	cmd := command.DeployTask{TaskID: "t", NodeType: "dbt-seed", DependentsCheck: &seedreload.DependentsCheck{
		Mode: seedreload.CheckMode, Family: warehouse.SchemaBound, Relation: "analytics.seed_fx_rates_eur",
		Allowed: []string{"analytics.fx_rates_current", "analytics.fx_rates_latest_eur"}}}
	raw, err := json.Marshal(DeployTaskFromDomain(cmd))
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"dependents_check":{"mode":"check","engine_family":"schema_bound","relation":"analytics.seed_fx_rates_eur",`+
		`"allowed":["analytics.fx_rates_current","analytics.fx_rates_latest_eur"],"acknowledged":[]}`)

	var back DeployTaskDTO
	require.NoError(t, json.Unmarshal(raw, &back))
	want := *cmd.DependentsCheck
	want.Acknowledged = []string{}
	require.NotNil(t, back.ToDomain().DependentsCheck)
	assert.Equal(t, want, *back.ToDomain().DependentsCheck)

	raw, err = json.Marshal(DeployTaskFromDomain(command.DeployTask{TaskID: "t"}))
	require.NoError(t, err)
	assert.NotContains(t, string(raw), "dependents_check")
	var plain DeployTaskDTO
	require.NoError(t, json.Unmarshal(raw, &plain))
	assert.Nil(t, plain.ToDomain().DependentsCheck)
}

// A seed-build leg's dependents check is stored in job_params as the request carried
// it, so a Job created after a restart still runs it; a leg without one stores
// none.
func TestValidationDeployTaskDTO_RoundTripsTheDependentsCheck(t *testing.T) {
	cmd := command.ValidationDeployTask{ReleaseID: "r", NodeID: "analytics.seed_fx_rates_eur", DependentsCheck: &seedreload.DependentsCheck{
		Mode: seedreload.ReportMode, Family: warehouse.LateBinding, Relation: "analytics.seed_fx_rates_eur",
		Allowed: []string{"analytics.fx_rates_current"}}}
	raw, err := json.Marshal(ValidationDeployTaskFromDomain(cmd))
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"dependents_check":{"mode":"report","engine_family":"late_binding","relation":"analytics.seed_fx_rates_eur",`+
		`"allowed":["analytics.fx_rates_current"],"acknowledged":[]}`)

	var back ValidationDeployTaskDTO
	require.NoError(t, json.Unmarshal(raw, &back))
	want := *cmd.DependentsCheck
	want.Acknowledged = []string{}
	require.NotNil(t, back.ToDomain().DependentsCheck)
	assert.Equal(t, want, *back.ToDomain().DependentsCheck)
}

// The override of a seed's full refresh setting is stored in job_params, so a
// Job created or adopted after a restart still makes dbt drop the table; a task
// that overrides nothing stores no key.
func TestDeployTaskDTO_RoundTripsTheOverrideOfTheFullRefreshSetting(t *testing.T) {
	raw, err := json.Marshal(DeployTaskFromDomain(command.DeployTask{TaskID: "t", NodeType: "dbt-seed", OverridesFullRefreshSetting: true}))
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"overrides_full_refresh_setting":true`)
	var back DeployTaskDTO
	require.NoError(t, json.Unmarshal(raw, &back))
	assert.True(t, back.ToDomain().OverridesFullRefreshSetting)

	raw, err = json.Marshal(DeployTaskFromDomain(command.DeployTask{TaskID: "t"}))
	require.NoError(t, err)
	assert.NotContains(t, string(raw), "overrides_full_refresh_setting")
}

// The seed load macro is stored in job_params, so a Job created or adopted
// after a restart, or after the install's engine setting changed, still loads
// the seed as the dispatch was accepted; a task without it stores no key.
func TestDeployTaskDTO_RoundTripsTheSeedLoadMacro(t *testing.T) {
	raw, err := json.Marshal(DeployTaskFromDomain(command.DeployTask{TaskID: "t", NodeType: "dbt-seed", SeedLoadMacro: true}))
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"seed_load_macro":true`)
	var back DeployTaskDTO
	require.NoError(t, json.Unmarshal(raw, &back))
	assert.True(t, back.ToDomain().SeedLoadMacro)

	raw, err = json.Marshal(DeployTaskFromDomain(command.DeployTask{TaskID: "t"}))
	require.NoError(t, err)
	assert.NotContains(t, string(raw), "seed_load_macro")
}

// A table check's tables are stored with its row and read back; every other
// leg stores none, so its job_params keep their bytes.
func TestValidationDeployTaskDTO_StoresATableChecksTables(t *testing.T) {
	cmd := command.ValidationDeployTask{ReleaseID: "rel-1", NodeID: "finance", JobName: "j", Tables: []string{"finance.table_a"}}
	out, err := json.Marshal(ValidationDeployTaskFromDomain(cmd))
	if err != nil {
		t.Fatal(err)
	}
	var dto ValidationDeployTaskDTO
	if err := json.Unmarshal(out, &dto); err != nil {
		t.Fatal(err)
	}
	if got := dto.ToDomain(); !reflect.DeepEqual(got.Tables, cmd.Tables) {
		t.Fatalf("tables = %v", got.Tables)
	}
	plain, err := json.Marshal(ValidationDeployTaskFromDomain(command.ValidationDeployTask{ReleaseID: "rel-1"}))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(plain), `"tables"`) {
		t.Fatalf("a leg with no tables stores the key: %s", plain)
	}
}

// dbt's own names of a node are stored in job_params, so the Job of an attempt
// that waited for its upstreams or for Job capacity, or that is created after a
// restart, still has the team's dbt build the node; a leg with none stores none.
func TestValidationDeployTaskDTO_RoundTripsDbtsNamesOfTheNode(t *testing.T) {
	raw, err := json.Marshal(ValidationDeployTaskFromDomain(command.ValidationDeployTask{
		JobName: "j", ManifestUniqueID: "model.shop.dim.v2", OriginalFilePath: "models/dim_v2.sql", DbtName: "dim.v2",
	}))
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"manifest_unique_id":"model.shop.dim.v2","original_file_path":"models/dim_v2.sql","dbt_name":"dim.v2"`)
	var dto ValidationDeployTaskDTO
	require.NoError(t, json.Unmarshal(raw, &dto))
	got := dto.ToDomain()
	assert.Equal(t, "model.shop.dim.v2", got.ManifestUniqueID)
	assert.Equal(t, "models/dim_v2.sql", got.OriginalFilePath)
	assert.Equal(t, "dim.v2", got.DbtName)

	raw, err = json.Marshal(ValidationDeployTaskFromDomain(command.ValidationDeployTask{JobName: "j"}))
	require.NoError(t, err)
	for _, key := range []string{"manifest_unique_id", "original_file_path", "dbt_name"} {
		assert.NotContains(t, string(raw), key)
	}
}

// The memory and the CPU a node asks for are stored in job_params, so an
// attempt that waited for Job capacity, or a restart, still gets them; a
// command that asks for none stores neither.
func TestDeployTaskDTOs_RoundTripTheSizeTheNodeAsksFor(t *testing.T) {
	asked := pkg_model.JobAmounts{MemoryBytes: 8 << 30, CPUMillicores: 2500}

	raw, err := json.Marshal(DeployTaskFromDomain(command.DeployTask{JobName: "j", Asked: asked}))
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"memory_bytes":8589934592,"cpu_millicores":2500`)
	var task DeployTaskDTO
	require.NoError(t, json.Unmarshal(raw, &task))
	assert.Equal(t, asked, task.ToDomain().Asked)

	raw, err = json.Marshal(ValidationDeployTaskFromDomain(command.ValidationDeployTask{JobName: "j", Asked: asked}))
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"memory_bytes":8589934592,"cpu_millicores":2500`)
	var leg ValidationDeployTaskDTO
	require.NoError(t, json.Unmarshal(raw, &leg))
	assert.Equal(t, asked, leg.ToDomain().Asked)

	for _, none := range []any{DeployTaskFromDomain(command.DeployTask{}), ValidationDeployTaskFromDomain(command.ValidationDeployTask{})} {
		raw, err = json.Marshal(none)
		require.NoError(t, err)
		assert.NotContains(t, string(raw), "memory_bytes")
		assert.NotContains(t, string(raw), "cpu_millicores")
	}
}

// The memory kills before the attempt are stored in job_params, so an attempt
// that waited for Job capacity, or a restart, still gets twice the memory; a
// command with none stores nothing.
func TestDeployTaskDTO_RoundTripsTheMemoryKillsBeforeTheAttempt(t *testing.T) {
	raw, err := json.Marshal(DeployTaskFromDomain(command.DeployTask{JobName: "j", MemoryKills: 2}))
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"memory_kills":2`)
	var task DeployTaskDTO
	require.NoError(t, json.Unmarshal(raw, &task))
	assert.Equal(t, int32(2), task.ToDomain().MemoryKills)

	raw, err = json.Marshal(DeployTaskFromDomain(command.DeployTask{JobName: "j"}))
	require.NoError(t, err)
	assert.NotContains(t, string(raw), "memory_kills")
}
