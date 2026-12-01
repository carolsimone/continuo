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

func runFullRefresh(t *testing.T, fake client.RunClient, cfg *config.Config, args []string) (stdout, stderr string, exit int) {
	t.Helper()
	var outBuf, errBuf bytes.Buffer
	cmd := NewFullRefreshCommand(func(context.Context, string) (client.RunClient, error) { return fake, nil }, cfg, &outBuf, &errBuf)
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

func TestFullRefreshNode_SuccessEmitsJSON(t *testing.T) {
	fake := &fakeNodeRunController{fullRefreshResp: &runv1.StartSingleNodeRunResponse{RunId: "run_fr", ScheduleName: "single-node-run-00ff00ff"}}
	stdout, stderr, exit := runFullRefresh(t, fake, &config.Config{Timeout: 2 * time.Second, Actor: "agent-chat-llm"},
		[]string{"finance", "analytics", "orders", "3f9e1c2a-7b4d-4e8f-9a1b-2c3d4e5f6a7b"})

	assert.Equal(t, 0, exit)
	assert.Empty(t, stderr)
	var payload map[string]string
	require.NoError(t, json.Unmarshal([]byte(stdout), &payload))
	assert.Equal(t, map[string]string{"run_id": "run_fr", "schedule_name": "single-node-run-00ff00ff"}, payload)
	assert.Equal(t, []string{"finance", "analytics", "orders", "3f9e1c2a-7b4d-4e8f-9a1b-2c3d4e5f6a7b", "agent-chat-llm"},
		[]string{fake.gotFullRefreshProject, fake.gotFullRefreshSchema, fake.gotFullRefreshTable, fake.gotFullRefreshSourceRun, fake.gotFullRefreshActor})
}

func TestFullRefresh_SendsTheAcknowledgedObjects(t *testing.T) {
	fake := &fakeNodeRunController{fullRefreshResp: &runv1.StartSingleNodeRunResponse{RunId: "run_fr"}}

	_, _, code := runFullRefresh(t, fake, &config.Config{Timeout: 2 * time.Second},
		[]string{"service-1", "e2e_schema", "seed_table_1", "--acknowledge", "e2e_bi.seed_reader", "--acknowledge", "bi.other"})

	require.Equal(t, 0, code)
	assert.Equal(t, []string{"e2e_bi.seed_reader", "bi.other"}, fake.gotAcknowledged)
}

func TestFullRefresh_WithoutAcknowledgeSendsNone(t *testing.T) {
	fake := &fakeNodeRunController{fullRefreshResp: &runv1.StartSingleNodeRunResponse{RunId: "run_fr"}}

	_, _, code := runFullRefresh(t, fake, &config.Config{Timeout: 2 * time.Second}, []string{"service-1", "e2e_schema", "seed_table_1"})

	require.Equal(t, 0, code)
	assert.Empty(t, fake.gotAcknowledged)
}

func TestFullRefresh_LongExplainsTheSeedRulesAndTheAcknowledgeFlag(t *testing.T) {
	cmd := NewFullRefreshCommand(nil, &config.Config{}, &bytes.Buffer{}, &bytes.Buffer{})
	long := strings.Join(strings.Fields(cmd.Long), " ")

	for _, want := range []string{
		"rebuilds the continuo views that read it, in the same run",
		`Run "node full-refresh-preview" with the same arguments first`,
		"--acknowledge",
		"A seed set to +full_refresh: false is fully refreshed too: the request overrides the setting for this run",
		"seed_full_refresh_macro_conflict",
		"seed_full_refresh_kept_table",
		"seed_full_refresh_undefined",
		"full_refresh_undefined",
	} {
		assert.Contains(t, long, want)
	}
	assert.NotContains(t, long, "seed_full_refresh_disabled", "an operator's full refresh of a seed is never refused for its setting")
	flag := cmd.Flags().Lookup("acknowledge")
	require.NotNil(t, flag)
	assert.Equal(t, "an object outside continuo that the seed's full refresh may drop, as <schema>.<name>; repeat for each object the stopped load listed", flag.Usage)
}

func TestFullRefreshNode_WrongArgCountIsUsage(t *testing.T) {
	_, _, exit := runFullRefresh(t, &fakeNodeRunController{}, &config.Config{Timeout: time.Second}, []string{"finance", "analytics"})
	assert.Equal(t, 2, exit)
}

func TestFullRefreshNode_ServerInvalidArgumentIsUsage(t *testing.T) {
	fake := &fakeNodeRunController{fullRefreshErr: status.Error(codes.InvalidArgument, "bad triple")}
	_, _, exit := runFullRefresh(t, fake, &config.Config{Timeout: time.Second}, []string{"finance", "analytics", "orders"})
	assert.Equal(t, 2, exit)
}

func TestFullRefreshNode_IsMutatingAndSelfDescribing(t *testing.T) {
	cmd := NewFullRefreshCommand(nil, &config.Config{}, &bytes.Buffer{}, &bytes.Buffer{})
	assert.Equal(t, "true", cmd.Annotations["mutating"])
	assert.NotEmpty(t, cmd.Long)
	assert.NotEmpty(t, cmd.Example)
	assert.JSONEq(t, `{"run_id":"string","schedule_name":"string"}`, cmd.Annotations["output_schema"])
}
