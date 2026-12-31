package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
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

func runList(t *testing.T, fake client.RunClient, args []string, human bool) (stdout, stderr string, exit int) {
	t.Helper()
	var outBuf, errBuf bytes.Buffer
	cfg := &config.Config{Timeout: 2 * time.Second, Human: human}
	cmd := NewListCommand(func(context.Context, string) (client.RunClient, error) { return fake, nil }, cfg, &outBuf, &errBuf)
	cmd.SetArgs(args)
	cmd.SilenceErrors = true
	cmd.SilenceUsage = true
	err := cmd.Execute()
	exit = 0
	if err != nil {
		var cliErr output.CLIError
		if errors.As(err, &cliErr) {
			exit = cliErr.ExitCode()
		} else {
			exit = 1
		}
	}
	return outBuf.String(), errBuf.String(), exit
}

func TestList_SuccessMapsAllFieldsAndTotalCount(t *testing.T) {
	fake := &fakeNodeRunController{listResp: &runv1.ListNodesResponse{
		TotalCount: 7,
		Nodes: []*runv1.NodeSummary{{
			ProjectName: "finance", SchemaName: "analytics", TableName: "orders",
			TaskCount: 12, SuccessRatePct: 92, MedianDurationSec: 34, P95DurationSec: 80,
			FlakyRatePct: 8, LastStatus: "succeeded", LastRunAt: "2026-09-18T10:00:00Z",
			Operation: "run", TimeoutSeconds: 7200, TimeoutDeclared: true,
		}, {
			ProjectName: "finance", SchemaName: "analytics", TableName: "customers",
			TaskCount: 3, SuccessRatePct: 100, MedianDurationSec: 5, P95DurationSec: 6,
			LastStatus: "succeeded", LastRunAt: "2026-09-18T09:00:00Z", Operation: "run",
			TimeoutSeconds: 86400,
		}},
	}}

	stdout, stderr, exit := runList(t, fake, []string{"--search", "orders", "--project", "finance", "--operation", "run", "--limit", "10", "--offset", "20"}, false)

	require.Equal(t, 0, exit, "stderr: %s", stderr)
	assert.Empty(t, stderr)

	var payload struct {
		TotalCount int `json:"total_count"`
		Nodes      []struct {
			ProjectName       string `json:"project_name"`
			SchemaName        string `json:"schema_name"`
			TableName         string `json:"table_name"`
			TaskCount         int    `json:"task_count"`
			SuccessRatePct    int    `json:"success_rate_pct"`
			MedianDurationSec int    `json:"median_duration_sec"`
			P95DurationSec    int    `json:"p95_duration_sec"`
			FlakyRatePct      int    `json:"flaky_rate_pct"`
			LastStatus        string `json:"last_status"`
			LastRunAt         string `json:"last_run_at"`
			Operation         string `json:"operation"`
			TimeoutSeconds    int    `json:"timeout_seconds"`
			TimeoutDeclared   *bool  `json:"timeout_declared"`
		} `json:"nodes"`
	}
	require.NoError(t, json.Unmarshal([]byte(stdout), &payload))
	assert.Equal(t, 7, payload.TotalCount)
	require.Len(t, payload.Nodes, 2)
	n := payload.Nodes[0]
	assert.Equal(t, "finance", n.ProjectName)
	assert.Equal(t, "analytics", n.SchemaName)
	assert.Equal(t, "orders", n.TableName)
	assert.Equal(t, 12, n.TaskCount)
	assert.Equal(t, 92, n.SuccessRatePct)
	assert.Equal(t, 34, n.MedianDurationSec)
	assert.Equal(t, 80, n.P95DurationSec)
	assert.Equal(t, 8, n.FlakyRatePct)
	assert.Equal(t, "succeeded", n.LastStatus)
	assert.Equal(t, "2026-09-18T10:00:00Z", n.LastRunAt)
	assert.Equal(t, "run", n.Operation)
	assert.Equal(t, 7200, n.TimeoutSeconds)
	require.NotNil(t, n.TimeoutDeclared, "timeout_declared is always present")
	assert.True(t, *n.TimeoutDeclared)
	// A node declaring no timeout gets the install default, and says so.
	assert.Equal(t, 86400, payload.Nodes[1].TimeoutSeconds)
	require.NotNil(t, payload.Nodes[1].TimeoutDeclared, "timeout_declared is always present")
	assert.False(t, *payload.Nodes[1].TimeoutDeclared)

	// Every flag is forwarded to the RPC verbatim.
	assert.Equal(t, "orders", fake.gotListSearch)
	assert.Equal(t, "finance", fake.gotListProject)
	assert.Equal(t, "run", fake.gotListOperation)
	assert.Equal(t, int32(10), fake.gotListLimit)
	assert.Equal(t, int32(20), fake.gotListOffset)
}

// --dormant sends dormant_only to the RPC, and the list says for every node its
// type and whether it is dormant. A node that never ran is listed like any
// other: task_count 0, no last_run_at, none of the statistics the server cannot
// measure. The help names the flag, both new fields and the never-run case, so
// a caller learns from it alone how to list the nodes of no schedule.
func TestList_DormantFlagAndNeverRunNode(t *testing.T) {
	fake := &fakeNodeRunController{listResp: &runv1.ListNodesResponse{
		TotalCount: 2,
		Nodes: []*runv1.NodeSummary{{
			ProjectName: "finance", SchemaName: "analytics", TableName: "orders",
			TaskCount: 12, SuccessRatePct: 92, MedianDurationSec: 34, P95DurationSec: 80,
			FlakyRatePct: 8, LastStatus: "succeeded", LastRunAt: "2026-09-18T10:00:00Z",
			Operation: "run", TimeoutSeconds: 7200, TimeoutDeclared: true,
			NodeType: "dbt-model", Dormant: false,
		}, {
			ProjectName: "finance", SchemaName: "analytics", TableName: "scratch_rates",
			TaskCount: 0, SuccessRatePct: -1, MedianDurationSec: -1, P95DurationSec: -1,
			Operation: "run", TimeoutSeconds: 86400,
			NodeType: "dbt-model", Dormant: true,
		}},
	}}

	stdout, stderr, exit := runList(t, fake, []string{"--dormant"}, false)

	require.Equal(t, 0, exit, "stderr: %s", stderr)
	assert.True(t, fake.gotListDormantOnly, "--dormant sends dormant_only")
	var payload struct {
		Nodes []map[string]json.RawMessage `json:"nodes"`
	}
	require.NoError(t, json.Unmarshal([]byte(stdout), &payload))
	require.Len(t, payload.Nodes, 2)

	ran, never := payload.Nodes[0], payload.Nodes[1]
	assert.JSONEq(t, `"dbt-model"`, string(ran["node_type"]))
	assert.JSONEq(t, `false`, string(ran["dormant"]), "a node of a schedule says dormant false, the key is never left out")
	assert.JSONEq(t, `"dbt-model"`, string(never["node_type"]))
	assert.JSONEq(t, `true`, string(never["dormant"]))
	assert.JSONEq(t, `0`, string(never["task_count"]))
	assert.NotContains(t, never, "last_run_at", "a node that never ran has no last_run_at")
	for _, k := range []string{"success_rate_pct", "median_duration_sec", "p95_duration_sec"} {
		assert.NotContains(t, never, k, "a node that never ran has no %s", k)
	}
	assert.JSONEq(t, `86400`, string(never["timeout_seconds"]), "a node that never ran still has its task timeout")

	long := strings.Join(strings.Fields(NewListCommand(nil, nil, nil, nil).Long), " ")
	assert.Contains(t, long, `--dormant`, "the help names the flag")
	assert.Contains(t, long, `"node_type":string,"dormant":bool`, "the help shows both fields in the output shape")
	assert.Contains(t, long, "any run whose task creates the table of a seed or of a Python node again includes it only to rebuild it, as a view or materialized view below that node",
		"the help says what a dormant node is, and which run includes one only to rebuild it")
	assert.Contains(t, long, "dormant is true for a node continuo builds that belongs to no schedule", "the help says what dormant means")
	assert.NotContains(t, long, "schedule tag", "an untagged seed takes the seed schedule and is not dormant, so the help never defines dormant by a missing tag")
	assert.Contains(t, long, `"continuo node run <project> <schema> <table>"`, "the help names the command that runs a dormant node")
	assert.Contains(t, long, "node that never ran has task_count 0 and no last_run_at", "the help says how a never-run node reads")
}

// --dormant is a switch that is off by default, and its usage text says what
// it keeps, so `continuo describe` carries it as a documented flag.
func TestList_DormantFlagIsADocumentedSwitchOffByDefault(t *testing.T) {
	flag := NewListCommand(nil, nil, nil, nil).Flags().Lookup("dormant")
	require.NotNil(t, flag, "node list has a --dormant flag")
	assert.Equal(t, "bool", flag.Value.Type())
	assert.Equal(t, "false", flag.DefValue)
	assert.Contains(t, flag.Usage, "dormant")
	assert.Contains(t, flag.Usage, "belong to no schedule")
	assert.NotContains(t, flag.Usage, "schedule tag", "an untagged seed takes the seed schedule and is not dormant")
}

// The output_schema annotation declares every field a node of the list can
// carry: a node with every field set emits exactly the keys its nodes item
// declares, with the type the schema names.
func TestList_OutputSchemaDeclaresEveryNodeField(t *testing.T) {
	fake := &fakeNodeRunController{listResp: &runv1.ListNodesResponse{
		TotalCount: 1,
		Nodes: []*runv1.NodeSummary{{
			ProjectName: "finance", SchemaName: "analytics", TableName: "orders",
			TaskCount: 12, SuccessRatePct: 92, MedianDurationSec: 34, P95DurationSec: 80,
			FlakyRatePct: 8, LastStatus: "succeeded", LastRunAt: "2026-09-18T10:00:00Z",
			Operation: "run", TimeoutSeconds: 7200, TimeoutDeclared: true,
			NodeType: "dbt-model", Dormant: true,
		}},
	}}
	stdout, _, exit := runList(t, fake, nil, false)
	require.Equal(t, 0, exit)

	var emitted struct {
		TotalCount json.RawMessage              `json:"total_count"`
		Nodes      []map[string]json.RawMessage `json:"nodes"`
	}
	require.NoError(t, json.Unmarshal([]byte(stdout), &emitted))
	require.Len(t, emitted.Nodes, 1)

	var schema struct {
		TotalCount string              `json:"total_count"`
		Nodes      []map[string]string `json:"nodes"`
	}
	cmd := NewListCommand(nil, &config.Config{}, io.Discard, io.Discard)
	require.NoError(t, json.Unmarshal([]byte(cmd.Annotations["output_schema"]), &schema))
	require.Len(t, schema.Nodes, 1, "output_schema declares the fields of one nodes item")

	assert.Equal(t, "number", schema.TotalCount)
	assert.ElementsMatch(t, mapKeys(emitted.Nodes[0]), mapKeys(schema.Nodes[0]))
	assert.Equal(t, "string", schema.Nodes[0]["node_type"])
	assert.Equal(t, "boolean", schema.Nodes[0]["dormant"])
	for key, typ := range schema.Nodes[0] {
		raw := string(emitted.Nodes[0][key])
		switch typ {
		case "string":
			assert.True(t, strings.HasPrefix(raw, `"`), "%s is declared a string, emitted %s", key, raw)
		case "number":
			assert.Regexp(t, `^-?[0-9]+$`, raw, "%s is declared a number", key)
		case "boolean":
			assert.Contains(t, []string{"true", "false"}, raw, "%s is declared a boolean", key)
		default:
			t.Errorf("%s: schema type %q is none of string, number, boolean", key, typ)
		}
	}
}

func TestList_DefaultsForwardEmptyFiltersRunAndFirstPage(t *testing.T) {
	fake := &fakeNodeRunController{listResp: &runv1.ListNodesResponse{}}

	stdout, _, exit := runList(t, fake, nil, false)

	require.Equal(t, 0, exit)
	assert.Equal(t, "", fake.gotListSearch)
	assert.Equal(t, "", fake.gotListProject)
	assert.Equal(t, "run", fake.gotListOperation)
	assert.False(t, fake.gotListDormantOnly, "every node is listed unless --dormant is given")
	assert.Equal(t, defaultListLimit, fake.gotListLimit)
	assert.Equal(t, int32(0), fake.gotListOffset)
	// An empty node list is a success with an empty array, never null.
	assert.JSONEq(t, `{"total_count":0,"nodes":[]}`, stdout)
}

func TestList_NegativeSentinelsAreOmitted(t *testing.T) {
	fake := &fakeNodeRunController{listResp: &runv1.ListNodesResponse{
		TotalCount: 1,
		Nodes: []*runv1.NodeSummary{{
			ProjectName: "finance", SchemaName: "analytics", TableName: "never_ran",
			TaskCount: 0, SuccessRatePct: -1, MedianDurationSec: -1, P95DurationSec: -1,
			LastStatus: "pending", Operation: "run",
		}},
	}}

	stdout, _, exit := runList(t, fake, nil, false)

	require.Equal(t, 0, exit)
	var payload struct {
		Nodes []map[string]any `json:"nodes"`
	}
	require.NoError(t, json.Unmarshal([]byte(stdout), &payload))
	require.Len(t, payload.Nodes, 1)
	n := payload.Nodes[0]
	_, hasSuccess := n["success_rate_pct"]
	_, hasMedian := n["median_duration_sec"]
	_, hasP95 := n["p95_duration_sec"]
	assert.False(t, hasSuccess, "success_rate_pct must be omitted when the server sends -1")
	assert.False(t, hasMedian, "median_duration_sec must be omitted when the server sends -1")
	assert.False(t, hasP95, "p95_duration_sec must be omitted when the server sends -1")
	// A real zero is still a value, not a sentinel.
	assert.Equal(t, float64(0), n["task_count"])
	assert.Equal(t, float64(0), n["flaky_rate_pct"])
}

func TestList_PositionalArgIsUsageError(t *testing.T) {
	fake := &fakeNodeRunController{listResp: &runv1.ListNodesResponse{}}

	stdout, _, exit := runList(t, fake, []string{"orders"}, false)

	assert.Equal(t, 2, exit)
	assert.Contains(t, stdout, `"code":"usage"`)
	assert.Contains(t, stdout, "--search")
	assert.Empty(t, fake.gotListOperation, "the RPC must not be called on a usage error")
}

func TestList_InvalidOperationIsUsageError(t *testing.T) {
	fake := &fakeNodeRunController{listResp: &runv1.ListNodesResponse{}}

	stdout, _, exit := runList(t, fake, []string{"--operation", "deploy"}, false)

	assert.Equal(t, 2, exit)
	assert.Contains(t, stdout, `"code":"usage"`)
	assert.Contains(t, stdout, "deploy")
}

func TestList_LimitOutOfRangeIsUsageError(t *testing.T) {
	for _, limit := range []string{"0", "-5", "201"} {
		t.Run("limit="+limit, func(t *testing.T) {
			fake := &fakeNodeRunController{listResp: &runv1.ListNodesResponse{}}
			stdout, _, exit := runList(t, fake, []string{"--limit", limit}, false)
			assert.Equal(t, 2, exit)
			assert.Contains(t, stdout, `"code":"usage"`)
			assert.Contains(t, stdout, "--limit")
		})
	}
}

func TestList_NegativeOffsetIsUsageError(t *testing.T) {
	fake := &fakeNodeRunController{listResp: &runv1.ListNodesResponse{}}

	stdout, _, exit := runList(t, fake, []string{"--offset", "-1"}, false)

	assert.Equal(t, 2, exit)
	assert.Contains(t, stdout, `"code":"usage"`)
	assert.Contains(t, stdout, "--offset")
}

func TestList_UnavailableMapsToExit5(t *testing.T) {
	fake := &fakeNodeRunController{listErr: status.Error(codes.Unavailable, "connection refused")}

	stdout, stderr, exit := runList(t, fake, nil, false)

	assert.Equal(t, 5, exit)
	assert.Empty(t, stderr)
	assert.Contains(t, stdout, `"code":"unavailable"`)
	assert.Contains(t, stdout, `"retryable":true`)
}

func TestList_HumanModeRendersRowsAndPageSummary(t *testing.T) {
	fake := &fakeNodeRunController{listResp: &runv1.ListNodesResponse{
		TotalCount: 42,
		Nodes: []*runv1.NodeSummary{
			{ProjectName: "finance", SchemaName: "analytics", TableName: "orders", TaskCount: 12, SuccessRatePct: 92, MedianDurationSec: 34, P95DurationSec: 80, LastStatus: "succeeded", LastRunAt: "2026-09-18T10:00:00Z", Operation: "run", NodeType: "dbt-model"},
			{ProjectName: "finance", SchemaName: "analytics", TableName: "never_ran", TaskCount: 0, SuccessRatePct: -1, MedianDurationSec: -1, P95DurationSec: -1, Operation: "run", NodeType: "dbt-model", Dormant: true},
		},
	}}

	stdout, stderr, exit := runList(t, fake, []string{"--limit", "2", "--offset", "10"}, true)

	require.Equal(t, 0, exit)
	assert.Empty(t, stdout, "human mode writes nothing to stdout")
	lines := strings.Split(strings.TrimRight(stderr, "\n"), "\n")
	require.Len(t, lines, 4, "header + 2 rows + page summary, got: %q", stderr)
	assert.Equal(t, "NODE  OPERATION  TASKS  SUCCESS_PCT  MEDIAN_SEC  P95_SEC  LAST_STATUS  LAST_RUN_AT  DORMANT", lines[0])
	assert.Equal(t, "finance.analytics.orders  run  12  92  34  80  succeeded  2026-09-18T10:00:00Z  -", lines[1])
	assert.Equal(t, "finance.analytics.never_ran  run  0  -  -  -  -  -  yes", lines[2])
	assert.Equal(t, "showing 11-12 of 42", lines[3])
}

func TestList_HumanModeEmptyPageSummary(t *testing.T) {
	fake := &fakeNodeRunController{listResp: &runv1.ListNodesResponse{TotalCount: 0}}

	_, stderr, exit := runList(t, fake, nil, true)

	require.Equal(t, 0, exit)
	assert.True(t, strings.HasSuffix(stderr, "showing 0 of 0\n"), "got: %q", stderr)
}

// The help's list of the statuses last_status can carry is exactly the
// task_status values RunService documents on Task.status.
func TestList_LongNamesEveryTaskStatus(t *testing.T) {
	long := strings.Join(strings.Fields(NewListCommand(nil, nil, nil, nil).Long), " ")
	const prefix = "last_status is one of "
	i := strings.Index(long, prefix)
	require.GreaterOrEqual(t, i, 0, "the help has no %q sentence", prefix)
	sentence, _, _ := strings.Cut(long[i+len(prefix):], ".")
	listed := strings.Split(sentence, ", ")
	served := []string{"pending", "dispatched", "queued", "running", "stopping", "succeeded", "failed", "cancelled", "skipped"}
	assert.ElementsMatch(t, served, listed)
}

// "catalog" names catalog (the code-version and failure-precedent
// reads). The node list is run-controller's, so its help must not send the
// reader to a catalog.
func TestNodeListHelpNeverSaysCatalog(t *testing.T) {
	cmd := NewListCommand(nil, &config.Config{}, io.Discard, io.Discard)
	for name, text := range map[string]string{"Short": cmd.Short, "Long": cmd.Long, "Example": cmd.Example} {
		assert.NotContains(t, strings.ToLower(text), "catalog", "node list %s", name)
	}
}
