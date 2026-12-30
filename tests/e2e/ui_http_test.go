package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// verifyUIHTTPAPI asserts the ui HTTP API returns correct data for the
// run created by the e2e test.  Status fields are polled because the
// run-controller propagates job-completion events asynchronously after the k8s
// jobs finish (execution-controller → gRPC → run-controller → DB), so the scheduler
// and task records may still show "pending"/"running" immediately after
// verifyFullTopologyExecution returns.
//
// The function is a no-op when UI_HTTP_BASE is unset so developer runs without
// the UI container are not broken.
func verifyUIHTTPAPI(t *testing.T, ctx context.Context, runID string) {
	t.Helper()

	base := os.Getenv("UI_HTTP_BASE")
	if base == "" {
		t.Log("UI_HTTP_BASE not set — skipping ui HTTP assertions")
		return
	}

	t.Logf("Verifying ui at %s (run_id=%s)...", base, runID)

	// ── GET /api/runs/:id — verify specific run is present and succeeded ─
	// verifySchedulerSucceeded already confirmed the run-controller DB shows "succeeded"
	// before this function is called; the UI check confirms the HTTP API also
	// surfaces the correct status.
	runBody := mustGetJSON(t, fmt.Sprintf("%s/api/runs/%s", base, runID))

	completedAt, _ := runBody["completed_at"].(string)
	assert.True(t, isISOTimestamp(completedAt),
		"run completed_at %q should be an ISO-8601 timestamp", completedAt)
	assert.Equal(t, "succeeded", runBody["status"],
		"run status should be 'succeeded'")
	assert.Equal(t, runID, runBody["run_id"], "the run is the one asked for")

	t.Logf("✅ ui /api/runs/%s: present (status=%v)", runID, runBody["status"])

	// ── GET /api/schedules — verify the run's schedule names it as its last run ─
	schedulesBody := mustGetJSON(t, base+"/api/schedules")
	schedulesList, ok := schedulesBody["schedules"].([]interface{})
	require.True(t, ok, "GET /api/schedules: 'schedules' field missing or wrong type")

	var foundSummary map[string]interface{}
	for _, item := range schedulesList {
		s, _ := item.(map[string]interface{})
		if s["last_run_id"] == runID {
			foundSummary = s
			break
		}
	}
	require.NotNil(t, foundSummary, "GET /api/schedules: schedule with last_run_id=%q not found", runID)
	assert.Equal(t, "succeeded", foundSummary["last_run_status"],
		"schedule last_run_status should be 'succeeded'")

	t.Logf("✅ ui /api/schedules: schedule %q present (last_run_status=%v)", foundSummary["schedule_name"], foundSummary["last_run_status"])

	// ── Poll GET /api/runs/:id/tasks until all tasks show "succeeded" ──
	var tasksList []interface{}

	pollUntil(t, ctx, 60*time.Second, 2*time.Second, func() (bool, error) {
		body, err := getJSON(fmt.Sprintf("%s/api/runs/%s/tasks", base, runID))
		if err != nil {
			return false, err
		}
		list, ok := body["tasks"].([]interface{})
		if !ok || len(list) == 0 {
			return false, nil
		}
		for _, item := range list {
			task, _ := item.(map[string]interface{})
			if task["status"] != "succeeded" {
				return false, nil
			}
		}
		tasksList = list
		return true, nil
	}, fmt.Sprintf("Timeout waiting for all tasks of run %s to reach status=succeeded via ui", runID))

	require.NotEmpty(t, tasksList)

	for _, item := range tasksList {
		task, _ := item.(map[string]interface{})
		taskCreatedAt, _ := task["created_at"].(string)
		assert.True(t, isISOTimestamp(taskCreatedAt),
			"task created_at %q should be an ISO-8601 timestamp", taskCreatedAt)
	}

	t.Logf("✅ ui /api/runs/%s/tasks: %d tasks present, all succeeded", runID, len(tasksList))

	// ── GET /api/releases — verify the commit-author enrichment resolves ──
	// ui resolves each release's author from its (repo, commit_sha) via GitHub;
	// in e2e that points at stub-github, which returns a deterministic login.
	// This is the end-to-end check that release-controller's provenance fields,
	// the ui resolver, and the stub's REST commits endpoint all line up — a
	// stub missing that endpoint would leave every author empty. Must match
	// stubAuthorLogin in tests/e2e/stub-github/main.go.
	const stubAuthorLogin = "continuo-e2e"
	releasesBody := mustGetJSON(t, base+"/api/releases")
	releasesList, ok := releasesBody["releases"].([]interface{})
	require.True(t, ok, "GET /api/releases: 'releases' field missing or wrong type")
	require.NotEmpty(t, releasesList, "GET /api/releases: expected at least one release")

	var authoredLogin string
	for _, item := range releasesList {
		rel, _ := item.(map[string]interface{})
		author, _ := rel["author"].(map[string]interface{})
		if login, _ := author["login"].(string); login != "" {
			authoredLogin = login
			break
		}
	}
	assert.Equal(t, stubAuthorLogin, authoredLogin,
		"GET /api/releases: at least one release should carry the enriched commit-author login")

	t.Logf("✅ ui /api/releases: commit-author enrichment resolved login=%q", authoredLogin)
}

// uiAttempt is what the tests read of an attempt in the ui's HTTP API: where its time
// went, where its pod ran, what its main container used, how much memory that container
// could use and how many queries it sent.
type uiAttempt struct {
	Telemetry struct {
		Stages []struct {
			Stage        model.AttemptStage      `json:"stage"`
			State        model.AttemptStageState `json:"state"`
			Milliseconds *int64                  `json:"milliseconds"`
		} `json:"stages"`
		WholeMilliseconds   int64  `json:"whole_milliseconds"`
		PodName             string `json:"pod_name"`
		MachineName         string `json:"machine_name"`
		CPUTimeMilliseconds *int64 `json:"cpu_time_milliseconds"`
		MemoryPeakBytes     *int64 `json:"memory_peak_bytes"`
		MemoryLimitBytes    *int64 `json:"memory_limit_bytes"`
		QueryCount          *int64 `json:"query_count"`
	} `json:"telemetry"`
}

// uiAttemptOf reads the one attempt of a succeeded single-node run from the run's
// attempts in the ui's HTTP API.
func uiAttemptOf(t *testing.T, clients *testClients, runID uuid.UUID) uiAttempt {
	t.Helper()
	var run struct {
		Attempts []uiAttempt `json:"attempts"`
	}
	require.NoError(t, getJSONInto(fmt.Sprintf("%s/api/runs/%s/attempts", clients.uiBase, runID), &run))
	require.Len(t, run.Attempts, 1, "the run's one task succeeded on its first attempt")
	return run.Attempts[0]
}

// verifyAttemptStages asserts that the ui's HTTP API tells where the time of a
// succeeded single-node run's one attempt went, in both of its reads: the run's
// attempts, which the run page shows, and the node's history, which the node page
// shows. The eight stages of a task's first attempt have all ended, each with a known
// time, and add up to the attempt's whole time. The attempt names its pod and the
// machine the pod ran on, as Kubernetes does. nodePath is the run's node as
// "<project>/<schema>/<table>", and nodeType its type, which the history names: from it
// the page has the name of the node's runtime.
func verifyAttemptStages(t *testing.T, ctx context.Context, clients *testClients, runID uuid.UUID, nodePath string, nodeType model.NodeType) {
	t.Helper()

	attempt := uiAttemptOf(t, clients, runID)
	telemetry := attempt.Telemetry

	var stages []model.AttemptStage
	var sum int64
	for _, s := range telemetry.Stages {
		stages = append(stages, s.Stage)
		assert.Equal(t, model.AttemptStageStateEnded, s.State, "the state of %s", s.Stage)
		require.NotNil(t, s.Milliseconds, "%s has a known time", s.Stage)
		sum += *s.Milliseconds
	}
	assert.Equal(t, []model.AttemptStage{
		model.AttemptStageContinuoLeaseWait, model.AttemptStageContinuoWait,
		model.AttemptStageKubernetesWait, model.AttemptStageKubernetesStart,
		model.AttemptStageRuntimeStart, model.AttemptStageWarehouseTime, model.AttemptStageRuntimeWork,
		model.AttemptStageContinuoEnd,
	}, stages, "the stages of a first attempt, in the order they happen")
	assert.Positive(t, telemetry.WholeMilliseconds, "the attempt took time")
	assert.Equal(t, telemetry.WholeMilliseconds, sum, "the stages add up to the attempt's whole time")

	pods, err := getK8sPods(ctx, "run-id="+runID.String())
	require.NoError(t, err, "list the pods of run %s", runID)
	require.Len(t, pods.Items, 1, "the run's one attempt ran in one pod")
	assert.Equal(t, pods.Items[0].Metadata.Name, telemetry.PodName, "the pod the attempt names")
	assert.Equal(t, pods.Items[0].Spec.NodeName, telemetry.MachineName, "the machine the attempt names")

	var history struct {
		Tasks []struct {
			RunID    uuid.UUID      `json:"run_id"`
			NodeType model.NodeType `json:"node_type"`
			Attempts []uiAttempt    `json:"attempts"`
		} `json:"tasks"`
	}
	require.NoError(t, getJSONInto(fmt.Sprintf("%s/api/nodes/%s/runs", clients.uiBase, nodePath), &history))
	require.NotEmpty(t, history.Tasks, "the history of %s holds the run", nodePath)
	require.Equal(t, runID, history.Tasks[0].RunID, "the newest run comes first")
	assert.Equal(t, nodeType, history.Tasks[0].NodeType, "the node's history names its type")
	assert.Equal(t, []uiAttempt{attempt}, history.Tasks[0].Attempts, "the node's history tells the same of the attempt as its run")

	t.Logf("✅ ui: the %d stages of run %s's attempt add up to its %d ms", len(stages), runID, sum)
}

// getJSON performs a GET request and returns the parsed JSON body.
// Returns an error on any network, HTTP, or parse failure (safe to use inside pollUntil).
func getJSON(url string) (map[string]interface{}, error) {
	var result map[string]interface{}
	if err := getJSONInto(url, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// getJSONInto is getJSON for a caller that reads the body as a type of its own: it
// decodes the body into out.
func getJSONInto(url string, out any) error {
	raw, err := getBody(url)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("unmarshalling JSON from GET %s: %w", url, err)
	}
	return nil
}

// getBody performs a GET request and returns the body of a 200 answer.
func getBody(url string) ([]byte, error) {
	resp, err := http.Get(url) //nolint:noctx,gosec // only ever called with internally-built ui base-URL requests from this harness, not external input
	if err != nil {
		return nil, fmt.Errorf("GET %s: %w", url, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s: status %d", url, resp.StatusCode)
	}

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("reading body from GET %s: %w", url, err)
	}
	return raw, nil
}

// mustGetJSON wraps getJSON and fails the test immediately on any error.
func mustGetJSON(t *testing.T, url string) map[string]interface{} {
	t.Helper()
	result, err := getJSON(url)
	require.NoError(t, err)
	return result
}

// isISOTimestamp returns true if s looks like an ISO-8601 / RFC-3339 timestamp
// (e.g. "2024-01-02T15:04:05.999Z").
func isISOTimestamp(s string) bool {
	if len(s) < 20 {
		return false
	}
	// Must contain 'T' separator and end with 'Z' or '+HH:MM'
	return strings.Contains(s, "T") && (strings.HasSuffix(s, "Z") || strings.Contains(s[len(s)-6:], ":"))
}
