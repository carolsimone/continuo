package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/cli/internal/client"
	"github.com/carolsimone/continuo/cli/internal/config"
	"github.com/carolsimone/continuo/cli/internal/output"
	runv1 "github.com/carolsimone/continuo/cli/proto/run/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func runFullRefreshPreview(t *testing.T, fake client.RunClient, cfg *config.Config, args []string) (stdout, stderr string, exit int) {
	t.Helper()
	var outBuf, errBuf bytes.Buffer
	cmd := NewFullRefreshPreviewCommand(func(context.Context, string) (client.RunClient, error) { return fake, nil }, cfg, &outBuf, &errBuf)
	cmd.SetArgs(args)
	err := cmd.Execute()
	if err != nil {
		var cliErr output.CLIError
		if errors.As(err, &cliErr) {
			return outBuf.String(), errBuf.String(), cliErr.ExitCode()
		}
		return outBuf.String(), errBuf.String(), 1
	}
	return outBuf.String(), errBuf.String(), 0
}

// seedPlan is the preview of an operator's full refresh of the seed
// analytics.seed_table_1, which sets +full_refresh: false, on Postgres.
func seedPlan() *runv1.PreviewSingleNodeRunResponse {
	return &runv1.PreviewSingleNodeRunResponse{
		ReleaseId: "rel-9", PromotionSeq: 9, Operation: "full_refresh", DropSemantics: "schema_bound", DropsSeedTableFirst: true,
		Tasks: []*runv1.PlannedTask{
			{ProjectName: "project-1", SchemaName: "analytics", TableName: "seed_table_1", NodeType: "dbt-seed", Operation: "run",
				PlanReason:                  "full refresh requested by an operator; +full_refresh: false is overridden for this run, so the table is dropped and created again",
				OverridesFullRefreshSetting: true, DependentsCheckMode: "check"},
			{ProjectName: "project-1", SchemaName: "analytics", TableName: "v_seed_summary", NodeType: "dbt-model", Operation: "run",
				PlanReason: "rebuild: dropped by the load of analytics.seed_table_1", RebuildSeedKey: "analytics.seed_table_1"},
		},
		RefreshOnSchedule: []*runv1.ScheduledNode{{NodeKey: "analytics.orders_daily", ScheduleName: "daily", Materialized: "table"}},
	}
}

// The preview prints the plan as JSON, keys exactly as output_schema names
// them, and forwards the node, the source run and the acknowledged objects.
func TestFullRefreshPreview_PrintsThePlan(t *testing.T) {
	fake := &fakeNodeRunController{previewResp: seedPlan()}

	stdout, stderr, exit := runFullRefreshPreview(t, fake, &config.Config{Timeout: 2 * time.Second},
		[]string{"project-1", "analytics", "seed_table_1", "3f9e1c2a-7b4d-4e8f-9a1b-2c3d4e5f6a7b", "--acknowledge", "ext.finance_report"})

	require.Equal(t, 0, exit, stdout)
	assert.Empty(t, stderr)
	assert.Equal(t, []string{"project-1", "analytics", "seed_table_1", "3f9e1c2a-7b4d-4e8f-9a1b-2c3d4e5f6a7b"}, fake.gotPreview)
	assert.Equal(t, []string{"ext.finance_report"}, fake.gotPreviewAcknowledged)
	assert.JSONEq(t, `{
		"release_id":"rel-9","promotion_seq":9,"operation":"full_refresh","drop_semantics":"schema_bound","replaces_seed_table":false,
		"tasks":[
			{"project_name":"project-1","schema_name":"analytics","table_name":"seed_table_1","node_type":"dbt-seed","operation":"run",
			 "plan_reason":"full refresh requested by an operator; +full_refresh: false is overridden for this run, so the table is dropped and created again",
			 "rebuild_seed_key":"","overrides_full_refresh_setting":true,"dependents_check_mode":"check"},
			{"project_name":"project-1","schema_name":"analytics","table_name":"v_seed_summary","node_type":"dbt-model","operation":"run",
			 "plan_reason":"rebuild: dropped by the load of analytics.seed_table_1",
			 "rebuild_seed_key":"analytics.seed_table_1","overrides_full_refresh_setting":false,"dependents_check_mode":""}],
		"refresh_on_schedule":[{"node_key":"analytics.orders_daily","schedule_name":"daily","materialized":"table"}],
		"refused":false,"refusal_code":"","refusal_message":""}`, stdout)

	var payload map[string]any
	require.NoError(t, json.Unmarshal([]byte(stdout), &payload))
	var schema map[string]any
	require.NoError(t, json.Unmarshal([]byte(NewFullRefreshPreviewCommand(nil, &config.Config{}, &bytes.Buffer{}, &bytes.Buffer{}).Annotations["output_schema"]), &schema))
	assert.ElementsMatch(t, keysOf(schema), keysOf(payload))
	assert.ElementsMatch(t, keysOf(schema["tasks"].([]any)[0].(map[string]any)), keysOf(payload["tasks"].([]any)[0].(map[string]any)))
	assert.ElementsMatch(t, keysOf(schema["refresh_on_schedule"].([]any)[0].(map[string]any)),
		keysOf(payload["refresh_on_schedule"].([]any)[0].(map[string]any)))
}

// A run the start would refuse is a preview that succeeds and says so: the
// refusal's CLI error code, the code node full-refresh would exit with, and
// its message. An empty plan prints empty lists, never null.
func TestFullRefreshPreview_ARefusalIsPrinted(t *testing.T) {
	fake := &fakeNodeRunController{previewResp: &runv1.PreviewSingleNodeRunResponse{
		ReleaseId: "rel-9", PromotionSeq: 9, Operation: "full_refresh",
		Refusal: &runv1.SingleNodeRunRefusal{Code: "NOT_FOUND", Message: "runplan: the node is not in the release"},
	}}

	stdout, _, exit := runFullRefreshPreview(t, fake, &config.Config{Timeout: 2 * time.Second}, []string{"project-1", "analytics", "ghost"})

	require.Equal(t, 0, exit)
	var payload map[string]any
	require.NoError(t, json.Unmarshal([]byte(stdout), &payload))
	assert.Equal(t, true, payload["refused"])
	assert.Equal(t, "not_found", payload["refusal_code"])
	assert.Equal(t, "runplan: the node is not in the release", payload["refusal_message"])
	assert.Equal(t, []any{}, payload["tasks"])
	assert.Equal(t, []any{}, payload["refresh_on_schedule"])
	assert.Equal(t, "", fake.gotPreview[3], "no source run: the latest release")
}

// A refusal whose code name this client does not know is still refused, with
// the internal code, never with an empty one.
func TestFullRefreshPreview_ARefusalOfAnUnknownCodeIsInternal(t *testing.T) {
	fake := &fakeNodeRunController{previewResp: &runv1.PreviewSingleNodeRunResponse{
		ReleaseId: "rel-9", Operation: "full_refresh",
		Refusal: &runv1.SingleNodeRunRefusal{Code: "NOT_A_CODE", Message: "refused for a new reason"},
	}}

	stdout, _, exit := runFullRefreshPreview(t, fake, &config.Config{Timeout: 2 * time.Second}, []string{"project-1", "analytics", "ghost"})

	require.Equal(t, 0, exit)
	var payload map[string]any
	require.NoError(t, json.Unmarshal([]byte(stdout), &payload))
	assert.Equal(t, true, payload["refused"])
	assert.Equal(t, "internal", payload["refusal_code"])
	assert.Equal(t, "refused for a new reason", payload["refusal_message"])
}

// Human mode writes the plan as numbered steps to stderr.
func TestFullRefreshPreview_HumanModeWritesTheSteps(t *testing.T) {
	fake := &fakeNodeRunController{previewResp: seedPlan()}

	stdout, stderr, exit := runFullRefreshPreview(t, fake, &config.Config{Timeout: 2 * time.Second, Human: true},
		[]string{"project-1", "analytics", "seed_table_1"})

	require.Equal(t, 0, exit)
	assert.Empty(t, stdout)
	for _, want := range []string{
		"1. Check what reads analytics.seed_table_1.",
		"2. Drop the table and load the CSV into a new one.",
		"This seed sets +full_refresh: false. Your full refresh overrides it for this run only.",
		"3. Rebuild 1 continuo view: analytics.v_seed_summary.\n   It is missing until its rebuild ends.",
		"4. analytics.orders_daily refreshes on its own schedule (daily).",
	} {
		assert.Contains(t, stderr, want)
	}
}

// On Trino the seed load macro replaces the seed's table in one commit
// (late_binding, drops_seed_table_first false), so the step says so instead of a
// drop, and a rebuilt view may be stale rather than missing, as views bind late
// there. A run-controller older than drops_seed_table_first sends the same.
func TestFullRefreshPreview_HumanModeSaysTheSeedLoadMacroReplacesTheTable(t *testing.T) {
	plan := seedPlan()
	plan.DropSemantics = "late_binding"
	plan.DropsSeedTableFirst = false
	fake := &fakeNodeRunController{previewResp: plan}

	_, stderr, exit := runFullRefreshPreview(t, fake, &config.Config{Timeout: 2 * time.Second, Human: true},
		[]string{"project-1", "analytics", "seed_table_1"})

	require.Equal(t, 0, exit)
	assert.Contains(t, stderr, "2. Replace the table with the CSV's rows in one commit, never dropping it.")
	assert.Contains(t, stderr, "This seed sets +full_refresh: false. Your full refresh overrides it for this run only.")
	assert.NotContains(t, stderr, "Drop the table")
	assert.Contains(t, stderr, "It may be stale until its rebuild ends.")
}

// On DuckDB views bind late, as on Trino, but dbt drops the seed's table and
// creates it again: the step says the table is dropped, and a rebuilt view may
// be stale rather than missing.
func TestFullRefreshPreview_HumanModeSaysADuckDBLoadDropsTheTable(t *testing.T) {
	plan := seedPlan()
	plan.DropSemantics = "late_binding"
	plan.DropsSeedTableFirst = true
	fake := &fakeNodeRunController{previewResp: plan}

	_, stderr, exit := runFullRefreshPreview(t, fake, &config.Config{Timeout: 2 * time.Second, Human: true},
		[]string{"project-1", "analytics", "seed_table_1"})

	require.Equal(t, 0, exit)
	assert.Contains(t, stderr, "2. Drop the table and load the CSV into a new one.")
	assert.NotContains(t, stderr, "Replace the table")
	assert.Contains(t, stderr, "It may be stale until its rebuild ends.")
}

// Human mode reads a model's full refresh as one step, and a refusal as the
// reason the full refresh would be refused.
func TestFullRefreshPreview_HumanModeReadsAModelAndARefusal(t *testing.T) {
	fake := &fakeNodeRunController{previewResp: &runv1.PreviewSingleNodeRunResponse{
		ReleaseId: "rel-9", Operation: "full_refresh",
		Tasks: []*runv1.PlannedTask{{ProjectName: "finance", SchemaName: "analytics", TableName: "orders", NodeType: "dbt-model", Operation: "full_refresh"}},
	}}
	_, stderr, exit := runFullRefreshPreview(t, fake, &config.Config{Timeout: 2 * time.Second, Human: true}, []string{"finance", "analytics", "orders"})
	require.Equal(t, 0, exit)
	assert.Contains(t, stderr, "1. Drop analytics.orders and build it again from scratch. Only this node runs.\n"+
		"   Views that select from it may be missing or stale until their own models run again.")
	assert.NotContains(t, stderr, "2.")

	fake = &fakeNodeRunController{previewResp: &runv1.PreviewSingleNodeRunResponse{
		Refusal: &runv1.SingleNodeRunRefusal{Code: "INVALID_ARGUMENT", Message: "runplan: a full refresh of this node type is not supported"},
	}}
	_, stderr, exit = runFullRefreshPreview(t, fake, &config.Config{Timeout: 2 * time.Second, Human: true}, []string{"finance", "raw", "snap"})
	require.Equal(t, 0, exit)
	assert.Contains(t, stderr, "1. This full refresh would be refused: runplan: a full refresh of this node type is not supported")
}

func TestFullRefreshPreview_ErrorsAndArguments(t *testing.T) {
	_, _, exit := runFullRefreshPreview(t, &fakeNodeRunController{}, &config.Config{Timeout: time.Second}, []string{"project-1", "analytics"})
	assert.Equal(t, 2, exit, "too few arguments")

	fake := &fakeNodeRunController{previewErr: status.Error(codes.InvalidArgument, "metadata_source must be 'latest' or 'release_of_run'")}
	_, _, exit = runFullRefreshPreview(t, fake, &config.Config{Timeout: time.Second}, []string{"project-1", "analytics", "orders"})
	assert.Equal(t, 2, exit)

	fake = &fakeNodeRunController{previewErr: status.Error(codes.Unavailable, "down")}
	_, _, exit = runFullRefreshPreview(t, fake, &config.Config{Timeout: time.Second}, []string{"project-1", "analytics", "orders"})
	assert.Equal(t, 5, exit)
}

// The preview is read-only, documents itself, and lets the chat name the
// objects to acknowledge, as node full-refresh does.
func TestFullRefreshPreview_IsReadOnlyAndSelfDescribing(t *testing.T) {
	cmd := NewFullRefreshPreviewCommand(nil, &config.Config{}, &bytes.Buffer{}, &bytes.Buffer{})
	assert.Empty(t, cmd.Annotations["mutating"])
	assert.Equal(t, "acknowledge", cmd.Annotations["chat_flags"])
	assert.Equal(t, `[0,2,5,6]`, cmd.Annotations["exit_codes"])
	assert.NotEmpty(t, cmd.Short)
	assert.NotEmpty(t, cmd.Example)
	long := strings.Join(strings.Fields(cmd.Long), " ")
	for _, want := range []string{"node full-refresh", "creates no run", "refused", "--acknowledge"} {
		assert.Contains(t, long, want)
	}
}

func keysOf(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
