package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	remediationv1 "github.com/carolsimone/continuo/agent-remediation/api/remediation/v1"
	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/streams"
)

// checkApprovalRestartBudget bounds one restart of agent-remediation: a cold
// `go run` compiles the component before it answers its health check.
const checkApprovalRestartBudget = 3 * time.Minute

// checkApprovalFixRow is the fix row of a try that waited for check approval,
// as the test reads it back.
type checkApprovalFixRow struct {
	ID            string  `db:"id"`
	Status        string  `db:"status"`
	ReleaseChecks string  `db:"release_checks"`
	NodeOutcomes  string  `db:"node_outcomes"`
	CheckApproval *string `db:"check_approval"`
}

// setCheckApproval restarts agent-remediation with
// AGENT_REMEDIATION_APPROVE_BEFORE_CHECK set to on and waits until it answers
// its health check. The relaunch inherits the container's compose environment
// except for the setting, and writes its output to /tmp/agent-remediation.log.
func setCheckApproval(t *testing.T, ctx context.Context, on bool) {
	t.Helper()
	start := time.Now()
	defer func() {
		if t.Failed() {
			tctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			out, _ := exec.CommandContext(tctx, "docker", "exec", "agent-remediation", "tail", "-n", "50", "/tmp/agent-remediation.log").CombinedOutput()
			t.Logf("agent-remediation log tail:\n%s", out)
		}
	}()
	out, err := exec.CommandContext(ctx, "docker", "restart", "-t", "20", "agent-remediation").CombinedOutput()
	require.NoError(t, err, "docker restart agent-remediation: %s", out)
	out, err = exec.CommandContext(ctx, "docker", "exec", "-d", "-e", fmt.Sprintf("AGENT_REMEDIATION_APPROVE_BEFORE_CHECK=%t", on), //nolint:gosec // fixed arguments
		"agent-remediation", "bash", "-c", "cd /app/agent-remediation && go run . > /tmp/agent-remediation.log 2>&1").CombinedOutput()
	require.NoError(t, err, "relaunch agent-remediation: %s", out)
	pollUntil(t, ctx, checkApprovalRestartBudget, time.Second, func() (bool, error) {
		return answersHealth(ctx, "http://agent-remediation:8092/healthz"), nil
	}, "agent-remediation did not become healthy after the check approval restart")
	t.Logf("check approval=%t restart took %s", on, time.Since(start).Round(time.Second))
}

// answerCheckApprovalViaUI posts a person's answer to the fix's check approval
// through the ui route the release page's buttons call, and returns the status.
func answerCheckApprovalViaUI(t *testing.T, ctx context.Context, uiBase, fixID, answer string) (int, string) {
	t.Helper()
	url := fmt.Sprintf("%s/api/remediation/fixes/%s/check-approval", uiBase, fixID)
	body, err := json.Marshal(map[string]string{"answer": answer})
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	require.NoError(t, err, "POST %s", url)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(raw)
}

// TestE2E_AgentRemediation_CheckApprovalWaitsAndRejectHandsOver turns
// agentRemediation.approveBeforeCheck on and drives the ftable_e validation
// rejection to its first try:
//
//	the try's drafts pass every check, but no release check starts: the fix
//	row waits as awaiting_approval with the draft's edits and rationale
//	→ agent-remediation restarts, and the fix row still waits, unanswered
//	→ a person rejects the check through the ui route
//	→ the fix row is failed, ftable_e is handed over with check_rejected, one
//	remediation.handed_over:v1 names it, the remediation is done, and no
//	release check ever ran for the release.
//
// Run the check is the gate's ordinary submit, which every other remediation
// test drives; the runner's tests cover it with the setting on.
func TestE2E_AgentRemediation_CheckApprovalWaitsAndRejectHandsOver(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	// 25 minutes: the rejected release runs full compile and validation legs in
	// kind (10), the trigger (3), the model's draft (5), two restarts of
	// agent-remediation (3 each) and the hand-over (1).
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)

	// The release check builds from their production shape the ftable_* tables its
	// rebuilt nodes read (ftableBuiltFromProdRelations), so they must exist in the
	// warehouse before the release is posted.
	dropBuiltFromProd := ensureBuiltFromProdRelations(t, ctx, clients, ftableBuiltFromProdRelations)
	defer dropBuiltFromProd()

	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	requireReleaseControllerHealthy(t, clients)

	setCheckApproval(t, ctx, true)
	t.Cleanup(func() { setCheckApproval(t, context.Background(), false) })

	releaseID := "e2e-chk-appr-" + uuid.NewString()[:8]
	changedProject := "service-2"
	t.Logf("release_id=%s changed_project=%s changed_node=%s", releaseID, changedProject, ftableEUniqueID)

	allProjects := baselineProjects(t, ctx, clients)
	require.NotEmpty(t, allProjects,
		"no baseline manifests under s3://%s/tenants/default/projects/<project>/e2e-baseline/ — setup.sh must run first", e2eS3Bucket)
	changedImageTag := allProjects[changedProject].imageTag
	require.NotEmpty(t, changedImageTag, "image_tag missing for %s — setup.sh must seed the production pointers", changedProject)
	var prodNodes []map[string]string
	for svc, si := range allProjects {
		for _, n := range si.nodes {
			if n.uniqueID == ftableEUniqueID {
				continue
			}
			prodNodes = append(prodNodes, map[string]string{"unique_id": n.uniqueID, "project": svc, "content_hash": n.contentHash})
		}
	}

	requestedTap := startStreamTap(t, ctx, clients.redisClient, streams.HealTriggeredV1)
	handedOverTap := startStreamTap(t, ctx, clients.redisClient, streams.RemediationHandedOverV1)

	resetReleaseControllerQueue(t, ctx, clients)
	seedLiveRelease(t, ctx, clients, prodNodes)
	seedProductionPointers(t, ctx, clients, allProjects)
	seedFTableETopologyNode(t, ctx, clients)

	postRelease(t, clients, changedProject, releaseID, changedImageTag, false)
	waitForReleaseRejected(t, ctx, clients, releaseID, 10*time.Minute)
	waitForBatchedTrigger(t, ctx, requestedTap, releaseID, []string{ftableEUniqueID}, 3*time.Minute)

	readRow := func() (checkApprovalFixRow, error) {
		var row checkApprovalFixRow
		err := clients.agentRemediationDB.GetContext(ctx, &row,
			`SELECT id, status, release_checks::text AS release_checks, node_outcomes::text AS node_outcomes, check_approval
			   FROM fix WHERE release_id = $1 AND round = 1 AND try = 1`, releaseID)
		return row, err
	}

	// 1. The try's drafts wait for a person: no release check is submitted.
	var row checkApprovalFixRow
	pollUntil(t, ctx, 5*time.Minute, 2*time.Second, func() (bool, error) {
		var err error
		row, err = readRow()
		return err == nil && row.Status == "awaiting_approval", nil
	}, fmt.Sprintf("timeout waiting for the try of release %s to wait for its check approval", releaseID))
	require.JSONEq(t, `[]`, row.ReleaseChecks, "no release check runs before a person answers")
	require.Nil(t, row.CheckApproval)
	fix, err := clients.agentRemediationClient.GetFix(ctx, &remediationv1.GetFixRequest{Id: row.ID})
	require.NoError(t, err)
	require.NotEmpty(t, fix.GetEdits(), "the waiting fix shows the drafts a person approves")
	require.Contains(t, fix.GetRationale(), "Failed: `"+ftableEUniqueID+"`")
	t.Logf("✅ the try waits for its check approval with %d edit(s)", len(fix.GetEdits()))

	// 2. The wait survives a restart of agent-remediation: the restarted worker
	//    leaves the unanswered try alone.
	setCheckApproval(t, ctx, true)
	require.Never(t, func() bool {
		r, err := readRow()
		return err != nil || r.Status != "awaiting_approval" || r.CheckApproval != nil
	}, 10*time.Second, time.Second, "the try still waits, unanswered, after a restart")

	// 3. A person rejects the check on the release page.
	status, body := answerCheckApprovalViaUI(t, ctx, clients.uiBase, row.ID, "reject")
	require.Equal(t, http.StatusOK, status, "POST check-approval: %s", body)

	// 4. The node is handed over with check_rejected, and no release check ran.
	pollUntil(t, ctx, 2*time.Minute, 2*time.Second, func() (bool, error) {
		var err error
		row, err = readRow()
		return err == nil && row.Status == "failed", nil
	}, fmt.Sprintf("timeout waiting for the rejected try of release %s to fail", releaseID))
	var outcomes map[string]struct {
		Status string `json:"status"`
		Reason string `json:"reason"`
		Code   string `json:"code"`
	}
	require.NoError(t, json.Unmarshal([]byte(row.NodeOutcomes), &outcomes))
	require.Equal(t, string(model.HandoverReasonCheckRejected), outcomes[ftableEUniqueID].Code)
	require.True(t, strings.HasSuffix(outcomes[ftableEUniqueID].Reason, "rejected the release check of the fix"), outcomes[ftableEUniqueID].Reason)
	require.NotNil(t, row.CheckApproval)
	require.Equal(t, "reject", *row.CheckApproval)
	require.JSONEq(t, `[]`, row.ReleaseChecks, "a rejected check never runs")

	h := waitForHandOver(t, ctx, handedOverTap, releaseID, 1)
	require.Len(t, h.Nodes, 1)
	require.Equal(t, ftableEUniqueID, h.Nodes[0].NodeID)
	require.Equal(t, string(model.HandoverReasonCheckRejected), h.Nodes[0].Reason)

	var remStatus string
	require.NoError(t, clients.agentRemediationDB.GetContext(ctx, &remStatus,
		`SELECT status FROM remediation WHERE release_id = $1 AND round = 1`, releaseID))
	require.Equal(t, "done", remStatus)
	var checks int
	require.NoError(t, clients.releaseDB.GetContext(ctx, &checks,
		`SELECT count(*) FROM release_checks WHERE verifies_release_id = $1`, releaseID))
	require.Zero(t, checks, "no fix's release check was ever submitted for the release")
	t.Logf("✅ rejected check: %s handed over with %s", ftableEUniqueID, h.Nodes[0].Reason)
}
