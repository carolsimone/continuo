package events_test

import (
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
)

var taskStatusReportFixtures = []string{
	"testdata/task_status_updated_v1_queued.json",
	"testdata/task_status_updated_v1_running.json",
	"testdata/task_status_updated_v1_succeeded.json",
	"testdata/task_status_updated_v1_failed.json",
	"testdata/task_status_updated_v1_dependents_check.json",
	"testdata/task_status_updated_v1_dependents_drop.json",
	"testdata/task_status_updated_v1_node_telemetry.json",
}

type taskStatusReportFixture struct {
	Input struct {
		EventID    string                  `json:"event_id"`
		TenantID   string                  `json:"tenant_id"`
		Producer   string                  `json:"producer"`
		OccurredAt time.Time               `json:"occurred_at"`
		Payload    events.TaskStatusReport `json:"payload"`
	} `json:"input"`
	Fields map[string]json.RawMessage `json:"fields"`
}

func loadTaskStatusReportFixture(t *testing.T, path string) taskStatusReportFixture {
	t.Helper()
	raw, err := os.ReadFile(path) //nolint:gosec // G304: path is one of the fixed fixture paths above
	require.NoError(t, err)
	var fx taskStatusReportFixture
	require.NoError(t, json.Unmarshal(raw, &fx))
	return fx
}

func TestTaskStatusReportFields_MatchGoldenFixtures(t *testing.T) {
	for _, path := range taskStatusReportFixtures {
		t.Run(path, func(t *testing.T) {
			fx := loadTaskStatusReportFixture(t, path)
			got, err := events.TaskStatusReportFields(fx.Input.EventID, fx.Input.TenantID, fx.Input.Producer, fx.Input.OccurredAt, fx.Input.Payload)
			require.NoError(t, err)
			assertFieldsMatchFixture(t, fx.Fields, got)
		})
	}
}

func TestDecodeTaskStatusReport_ReadsGoldenFixtures(t *testing.T) {
	for _, path := range taskStatusReportFixtures {
		t.Run(path, func(t *testing.T) {
			fx := loadTaskStatusReportFixture(t, path)
			env, p, err := events.DecodeTaskStatusReport(fixtureFields(t, fx.Fields))
			require.NoError(t, err)
			assert.Equal(t, fx.Input.Payload, p)
			assert.Equal(t, fx.Input.EventID, env.EventID)
			assert.Equal(t, fx.Input.Producer, env.Producer)
		})
	}
}

func TestTaskStatusReportFields_WritesTimesInUTC(t *testing.T) {
	cest := time.FixedZone("CEST", 2*60*60)
	at := time.Date(2026, 10, 21, 1, 1, 20, 0, cest)
	got, err := events.TaskStatusReportFields("e", "default", "execution-controller", at, events.TaskStatusReport{
		RunID: "7f3e1a2b-4c5d-4e6f-8a9b-0c1d2e3f4a5b", TaskID: "3e8d7c6b-5a49-4382-9170-6f5e4d3c2b1a",
		Status: model.AttemptStatusFailed, QueuedAt: &at, JobCreatedAt: &at, PodHasMachineAt: &at,
		MainContainerStartedAt: &at, CodeStartedAt: &at, RuntimeExitedAt: &at, StartedAt: &at, FinishedAt: &at,
	})
	require.NoError(t, err)
	for _, field := range []string{"queued_at", "job_created_at", "pod_has_machine_at", "main_container_started_at", "code_started_at",
		"runtime_exited_at", "started_at", "finished_at"} {
		assert.Contains(t, got["payload"], `"`+field+`":"2026-10-20T23:01:20Z"`)
	}
}

// A report that cannot say which attempt it describes, or how a failed one
// failed, can never be applied.
func TestDecodeTaskStatusReport_RejectsUnreadableReports(t *testing.T) {
	const ids = `"run_id":"7f3e1a2b-4c5d-4e6f-8a9b-0c1d2e3f4a5b","task_id":"3e8d7c6b-5a49-4382-9170-6f5e4d3c2b1a"`
	cases := map[string]map[string]string{
		"no envelope":              {"payload": `{` + ids + `,"attempt":0,"status":"running"}`},
		"other schema version":     withField(reportFields(`"attempt":0,"status":"running"`), "schema_version", "2"),
		"payload not json":         withPayload(reportFields(`"attempt":0,"status":"running"`), `{`),
		"run_id not a uuid":        withPayload(reportFields(``), `{"run_id":"r1","task_id":"3e8d7c6b-5a49-4382-9170-6f5e4d3c2b1a","attempt":0,"status":"running"}`),
		"task_id not a uuid":       withPayload(reportFields(``), `{"run_id":"7f3e1a2b-4c5d-4e6f-8a9b-0c1d2e3f4a5b","task_id":"t1","attempt":0,"status":"running"}`),
		"no attempt":               reportFields(`"status":"running"`),
		"attempt not integer":      reportFields(`"attempt":"0","status":"running"`),
		"negative attempt":         reportFields(`"attempt":-1,"status":"running"`),
		"unknown status":           reportFields(`"attempt":0,"status":"dispatched"`),
		"failed without reason":    reportFields(`"attempt":0,"status":"failed"`),
		"failed without class":     reportFields(`"attempt":0,"status":"failed","failure_reason":"oom_killed"`),
		"undeclared reason":        reportFields(`"attempt":0,"status":"failed","failure_class":"task","failure_reason":"gremlins"`),
		"class of another reason":  reportFields(`"attempt":0,"status":"failed","failure_class":"task","failure_reason":"oom_killed"`),
		"queued naming a failure":  reportFields(`"attempt":0,"status":"queued","failure_class":"task","failure_reason":"exit_code"`),
		"running naming a failure": reportFields(`"attempt":0,"status":"running","failure_reason":"exit_code"`),
		"success with a failure":   reportFields(`"attempt":0,"status":"succeeded","failure_class":"task","failure_reason":"exit_code"`),
	}
	for name, fields := range cases {
		t.Run(name, func(t *testing.T) {
			_, _, err := events.DecodeTaskStatusReport(fields)
			require.ErrorIs(t, err, events.ErrMalformedEnvelope)
		})
	}
}

// A failed report whose class is its reason's class is readable.
func TestDecodeTaskStatusReport_ReadsAFailureWhoseClassIsTheReasons(t *testing.T) {
	_, p, err := events.DecodeTaskStatusReport(reportFields(`"attempt":3,"status":"failed","failure_class":"resource","failure_reason":"oom_killed"`))
	require.NoError(t, err)
	assert.Equal(t, int32(3), p.Attempt)
	assert.Equal(t, "oom_killed", p.FailureReason)
}

// A stopped report says the attempt was stopped on request; it keeps the
// attempt's facts and names no failure.
func TestDecodeTaskStatusReport_ReadsAStoppedReport(t *testing.T) {
	_, p, err := events.DecodeTaskStatusReport(reportFields(`"attempt":2,"job_name":"j-r2","status":"stopped","queued_at":"2026-10-23T09:00:00Z","started_at":"2026-10-23T09:01:00Z","finished_at":"2026-10-23T09:14:09Z"`))
	require.NoError(t, err)
	assert.Equal(t, model.AttemptStatusStopped, p.Status)
	assert.Equal(t, int32(2), p.Attempt)
	assert.Equal(t, "j-r2", p.JobName)
	require.NotNil(t, p.StartedAt)
	require.NotNil(t, p.FinishedAt)
	assert.Empty(t, p.FailureClass)
	assert.Empty(t, p.FailureReason)
}

func TestDecodeTaskStatusReport_RejectsAStoppedReportNamingAFailure(t *testing.T) {
	for name, extra := range map[string]string{
		"class":  `"failure_class":"task"`,
		"reason": `"failure_reason":"exit_code"`,
		"both":   `"failure_class":"task","failure_reason":"exit_code"`,
	} {
		t.Run(name, func(t *testing.T) {
			_, _, err := events.DecodeTaskStatusReport(reportFields(`"attempt":0,"status":"stopped",` + extra))
			require.ErrorIs(t, err, events.ErrMalformedEnvelope)
		})
	}
}

// reportFields is a task.status.updated:v1 entry of execution-controller for
// the run and task of validDispatchFields, with extra payload members.
func reportFields(extra string) map[string]string {
	fields := validDispatchFields(extra)
	fields["producer"] = "execution-controller"
	return fields
}

func TestTaskStatusReport_DecodesTheDependentsCheckFindings(t *testing.T) {
	fx := loadTaskStatusReportFixture(t, "testdata/task_status_updated_v1_dependents_check.json")
	_, p, err := events.DecodeTaskStatusReport(fixtureFields(t, fx.Fields))
	require.NoError(t, err)
	assert.Equal(t, model.AttemptStatusFailed, p.Status)
	assert.Equal(t, "invalid", p.FailureClass)
	assert.Equal(t, "unowned_dependents", p.FailureReason)
	assert.Equal(t, &events.DependentsCheckFindings{
		DropSemantics: "cascade", Completeness: "exact", Checked: true,
		Dependents: []events.DependentObject{
			{Schema: "analytics", Name: "fx_rates_current", Kind: "view", Owner: "dbt", Depth: 1, Allowed: true},
			{Schema: "bi", Name: "fx_rates_report", Kind: "view", Owner: "bi", Depth: 1},
		},
	}, p.DependentsCheck)

	_, plain, err := events.DecodeTaskStatusReport(fixtureFields(t, loadTaskStatusReportFixture(t, "testdata/task_status_updated_v1_failed.json").Fields))
	require.NoError(t, err)
	assert.Nil(t, plain.DependentsCheck)
}

// A late-binding seed load that succeeded reports, next to its findings, what
// the drop of the objects an operator acknowledged did to each of them.
func TestTaskStatusReport_DecodesTheDropOfTheAcknowledgedObjects(t *testing.T) {
	fx := loadTaskStatusReportFixture(t, "testdata/task_status_updated_v1_dependents_drop.json")
	_, p, err := events.DecodeTaskStatusReport(fixtureFields(t, fx.Fields))
	require.NoError(t, err)
	assert.Equal(t, model.AttemptStatusSucceeded, p.Status)
	require.NotNil(t, p.DependentsCheck)
	assert.Equal(t, []events.DependentDrop{
		{Schema: "bi", Name: "fx_rates_report", Kind: "view", Outcome: "dropped"},
		{Schema: "bi", Name: "fx_rates_monthly", Kind: "view", Outcome: "failed", Error: "Access Denied: Cannot drop view bi.fx_rates_monthly"},
	}, p.DependentsCheck.Drops)
}
