package e2e

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// externalProbeSchedule is the schedule of service-1's external_probe_reader
	// model, and of nothing else.
	externalProbeSchedule = "external-probe"
	// externalProbeReaderTable is the model that reads the outside table, and
	// externalProbeReaderKey its node key (<schema>.<table>, lower-case).
	externalProbeReaderTable = "external_probe_reader"
	externalProbeReaderKey   = seedSchemaName + "." + externalProbeReaderTable
	// externalProbeReaderProject owns the reader. The schedule graph names a node
	// <project>.<schema>.<table>, so the reader's id carries it.
	externalProbeReaderProject = "service-1"
	externalProbeReaderGraphID = externalProbeReaderProject + "." + externalProbeReaderKey
	// The outside table the reader selects from: scripts/setup.sh creates it in
	// the warehouse, and no model builds it.
	unknownExternalSchema      = "e2e_raw"
	unknownExternalTable       = "external_probe"
	unknownExternalKey         = unknownExternalSchema + "." + unknownExternalTable
	unknownExternalGraphNodeID = "." + unknownExternalKey // an unknown-external node has no project, so its id starts with a dot
)

// TestE2E_UnknownExternalNode_ShowsInTheGraphAndNeverRuns proves that a table a model
// reads and no model builds is part of the topology as an unknown-external node and is
// never run:
//
//  1. A bootstrap release of service-1 promotes. service-1's
//     external_probe_reader model reads e2e_raw.external_probe, a table
//     scripts/setup.sh creates in the warehouse and no model builds.
//  2. run-controller's copy of the release holds a node for the table, of type
//     unknown-external, with no project and no schedule, and an edge into the reader.
//  3. catalog's live graph holds an active :Node of type unknown-external for it, and
//     the reader's :DEPENDS_ON reaches it.
//  4. The ui's schedule graph of external-probe lists the node, typed unknown-external
//     and named without a project, and the edge from it to the reader.
//  5. StartRun(external-probe) plans exactly the reader, which runs and
//     succeeds: the Job selects from the outside table. No Job is created for
//     the table.
//  6. A single-node run of the table is refused with InvalidArgument, with
//     no project and with the reader's project.
//  7. No run of the tenant, this one or any other, holds a task for the table.
//
// The release leaves the live topology as service-1's alone and starts the
// promote-seed runs of its seeds, so a deferred restore announces the default
// e2e topology again and waits for those runs to end, the way
// TestDroppedNodeKeepsItsHistory does.
func TestE2E_UnknownExternalNode_ShowsInTheGraphAndNeverRuns(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	// additive polls: the promotion (5m) + run-controller's copy (2m) + the seed
	// loads of the release (5m) + the run (5m) = 17m. The restore has a context
	// of its own.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)

	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	requireReleaseControllerHealthy(t, clients)

	releaseID := "e2e-external-" + uuid.NewString()[:8]
	t.Logf("release_id=%s changed_project=%s", releaseID, externalProbeReaderProject)

	allProjects := baselineProjects(t, ctx, clients)
	require.NotEmpty(t, allProjects,
		"no baseline manifests under s3://%s/tenants/default/projects/<project>/e2e-baseline/ — setup.sh must run first", e2eS3Bucket)
	changedImageTag := allProjects[externalProbeReaderProject].imageTag
	require.NotEmpty(t, changedImageTag, "image_tag missing for %s", externalProbeReaderProject)
	readerInBaseline := false
	for _, n := range allProjects[externalProbeReaderProject].nodes {
		readerInBaseline = readerInBaseline || n.uniqueID == externalProbeReaderKey
	}
	require.True(t, readerInBaseline,
		"%s not found in %s's baseline manifest — is the model in service-1 and the image rebuilt + manifests re-uploaded?",
		externalProbeReaderKey, externalProbeReaderProject)

	// ── 1. A bootstrap release of service-1 promotes ─────────────────────────
	// From here the test moves the live topology, the live release and the production pointers.
	defer restoreDefaultTopologyAfter(t, clients, releaseID)

	// Empty the live release and the production pointers, as the bootstrap test does: the
	// release promotes with no validation against no baseline.
	resetReleaseControllerQueue(t, ctx, clients)
	_, err := clients.releaseDB.ExecContext(ctx, "DELETE FROM live_release")
	require.NoError(t, err, "clear live_release")
	_, err = clients.releaseDB.ExecContext(ctx, "DELETE FROM production_pointers")
	require.NoError(t, err, "clear production_pointers")

	postRelease(t, clients, externalProbeReaderProject, releaseID, changedImageTag, true)

	pollUntil(t, ctx, 5*time.Minute, 2*time.Second, func() (bool, error) {
		return neo4jScalarString(ctx, clients,
			`MATCH (m:Meta {tenant_id: 'default', key: 'current_release'}) RETURN m.release_id AS v`, nil) == releaseID, nil
	}, "timeout waiting for release "+releaseID+" to promote + swap catalog's topology")

	// catalog and run-controller apply a promotion through groups of their own,
	// so run-controller's copy is awaited too: its live release is this one, with
	// a model of the schedule.
	waitForRunControllerToApply(t, ctx, clients, releaseID, externalProbeSchedule, 2*time.Minute)

	// ── 2. run-controller stores the unknown-external node ───────────────────
	var stored struct {
		UniqueID     string `db:"unique_id"`
		ProjectName  string `db:"project_name"`
		SchemaName   string `db:"schema_name"`
		TableName    string `db:"table_name"`
		NodeType     string `db:"node_type"`
		ScheduleName string `db:"schedule_name"`
	}
	require.NoError(t, clients.runControllerDB.GetContext(ctx, &stored, `
		SELECT unique_id, project_name, schema_name, table_name, node_type, schedule_name
		  FROM topology_nodes
		 WHERE tenant_id = $1 AND release_id = $2 AND node_key = $3`,
		events.DefaultTenantID, releaseID, unknownExternalKey),
		"run-controller's copy of release %s holds no node %s", releaseID, unknownExternalKey)
	assert.Equal(t, string(model.NodeTypeUnknownExternal), stored.NodeType, "the table's node is unknown-external")
	assert.Empty(t, stored.ProjectName, "no project builds an unknown-external node")
	assert.Empty(t, stored.ScheduleName, "an unknown-external node belongs to no schedule")
	assert.Equal(t, unknownExternalKey, stored.UniqueID)
	assert.Equal(t, unknownExternalSchema, stored.SchemaName)
	assert.Equal(t, unknownExternalTable, stored.TableName)
	var readers int
	require.NoError(t, clients.runControllerDB.GetContext(ctx, &readers, `
		SELECT count(*) FROM topology_edges
		 WHERE tenant_id = $1 AND release_id = $2 AND upstream_key = $3 AND downstream_key = $4`,
		events.DefaultTenantID, releaseID, unknownExternalKey, externalProbeReaderKey))
	assert.Equal(t, 1, readers, "run-controller stores the edge from %s into %s", unknownExternalKey, externalProbeReaderKey)
	t.Logf("✅ run-controller stores %s as a %s node with no project and no schedule", unknownExternalKey, stored.NodeType)

	// ── 3. catalog's graph holds it, and the reader depends on it ────────────
	require.Equal(t, unknownExternalKey, neo4jScalarString(ctx, clients,
		`MATCH (n:Node {tenant_id: 'default', unique_id: $uid, node_type: $type, active: true}) RETURN n.unique_id AS v`,
		map[string]any{"uid": unknownExternalKey, "type": string(model.NodeTypeUnknownExternal)}),
		"catalog holds an active :Node %s of type %s", unknownExternalKey, model.NodeTypeUnknownExternal)
	require.Equal(t, unknownExternalKey, neo4jScalarString(ctx, clients,
		`MATCH (:Node {tenant_id: 'default', unique_id: $reader, active: true})-[:DEPENDS_ON]->
		       (n:Node {tenant_id: 'default', unique_id: $uid, node_type: $type, active: true})
		 RETURN n.unique_id AS v`,
		map[string]any{"reader": externalProbeReaderKey, "uid": unknownExternalKey, "type": string(model.NodeTypeUnknownExternal)}),
		"%s depends on the unknown-external node %s in catalog's graph", externalProbeReaderKey, unknownExternalKey)
	t.Logf("✅ catalog holds the unknown-external :Node %s, and %s depends on it", unknownExternalKey, externalProbeReaderKey)

	// ── 4. the ui's schedule graph draws it ──────────────────────────────────
	graph := mustGetJSON(t, fmt.Sprintf("%s/api/schedules/%s/graph", clients.uiBase, externalProbeSchedule))
	nodeTypes := uiGraphNodeTypes(t, graph)
	require.Contains(t, nodeTypes, unknownExternalGraphNodeID,
		"the graph of %s holds the unknown-external node, whose id has no project: %v", externalProbeSchedule, nodeTypes)
	assert.Equal(t, string(model.NodeTypeUnknownExternal), nodeTypes[unknownExternalGraphNodeID])
	require.Contains(t, nodeTypes, externalProbeReaderGraphID, "the graph of %s holds the reader: %v", externalProbeSchedule, nodeTypes)
	// The ui sends an edge in execution order: from the node that runs first to
	// the node that reads it.
	assert.True(t, uiGraphHasEdge(t, graph, unknownExternalGraphNodeID, externalProbeReaderGraphID),
		"the graph of %s has the edge from %s to %s: %v", externalProbeSchedule, unknownExternalGraphNodeID, externalProbeReaderGraphID, graph["edges"])
	t.Logf("✅ ui /api/schedules/%s/graph draws %s (%s) with an edge into %s",
		externalProbeSchedule, unknownExternalGraphNodeID, nodeTypes[unknownExternalGraphNodeID], externalProbeReaderGraphID)

	// The release planned the promote-seed runs of its seeds in the transaction
	// that made it live. Wait for them, so the run below meets no Job of theirs
	// and the cleanup that deletes the run's Jobs removes none of theirs.
	waitForPromoteSeedRunsToEnd(t, ctx, clients, releaseID, 5*time.Minute)

	// ── 5. a run of the schedule plans the reader and never the table ────────
	started, err := clients.runClient.StartRun(ctx, &runv1.StartRunRequest{
		RequestId: uuid.NewString(), ScheduleName: externalProbeSchedule,
	})
	require.NoError(t, err, "StartRun(%s)", externalProbeSchedule)
	runID, err := uuid.Parse(started.GetRunId())
	require.NoError(t, err, "StartRun must return the run's id")
	defer cleanupSingleNodeRun(t, ctx, clients, runID, externalProbeSchedule)
	t.Logf("StartRun(%s) created run %s", externalProbeSchedule, runID)

	// run-controller writes every task of a run in the transaction that creates
	// it, so the rows are all there are.
	var plannedKeys []string
	require.NoError(t, clients.runControllerDB.SelectContext(ctx, &plannedKeys, `
		SELECT coalesce(node_key, '') FROM tasks WHERE tenant_id = $1 AND run_id = $2 ORDER BY node_key`,
		events.DefaultTenantID, runID))
	require.Equal(t, []string{externalProbeReaderKey}, plannedKeys,
		"the run of %s holds one task, the reader's, and none for the unknown-external table", externalProbeSchedule)

	var runStatus, failureReason string
	pollUntilDescribed(t, ctx, 5*time.Minute, 3*time.Second, func() (bool, error) {
		var reason sql.NullString
		if err := clients.runControllerDB.QueryRowContext(ctx,
			`SELECT status, failure_reason FROM runs WHERE tenant_id = $1 AND run_id = $2`,
			events.DefaultTenantID, runID).Scan(&runStatus, &reason); err != nil {
			return false, err
		}
		failureReason = reason.String
		switch runStatus {
		case "succeeded", "failed", "cancelled", "skipped":
			return true, nil
		}
		return false, nil
	}, func() string {
		return fmt.Sprintf("timeout waiting for run %s of schedule %s to end: its last status is %q",
			runID, externalProbeSchedule, runStatus)
	})
	attempts, attemptsErr := attemptRows(ctx, clients, taskOfRun(t, ctx, clients, runID, externalProbeReaderTable))
	require.Equal(t, "succeeded", runStatus,
		"the run of %s succeeds: its Job selects from the outside table %s (failure_reason %q, attempts %v, attempts read error %v)",
		externalProbeSchedule, unknownExternalKey, failureReason, attempts, attemptsErr)
	verifyNoJobsDeployed(t, ctx, []string{unknownExternalTable})
	t.Logf("✅ the run of %s planned only %s and succeeded; no Job was created for %s",
		externalProbeSchedule, externalProbeReaderKey, unknownExternalKey)

	// ── 6. a single-node run of the table is refused ─────────────────────────
	// With no project the request is incomplete: a single-node run names its project.
	noProjectID := uuid.NewString()
	_, err = clients.runClient.StartSingleNodeRun(ctx, &runv1.StartSingleNodeRunRequest{
		RequestId: noProjectID, ProjectName: "", SchemaName: unknownExternalSchema, TableName: unknownExternalTable, MetadataSource: "latest",
	})
	require.Error(t, err, "a single-node run of %s with no project must be refused", unknownExternalKey)
	assert.Equal(t, codes.InvalidArgument, status.Code(err), "a single-node run with no project is INVALID_ARGUMENT: %v", err)
	assert.Zero(t, commandRecordsOf(t, ctx, clients, noProjectID), "a refused command stores no record")

	// With the reader's project the request is complete, so the refusal is the
	// planner's: a single-node run never names an unknown-external node.
	namedProjectID := uuid.NewString()
	_, err = clients.runClient.StartSingleNodeRun(ctx, &runv1.StartSingleNodeRunRequest{
		RequestId: namedProjectID, ProjectName: externalProbeReaderProject, SchemaName: unknownExternalSchema, TableName: unknownExternalTable, MetadataSource: "latest",
	})
	require.Error(t, err, "a single-node run of the unknown-external node %s must be refused", unknownExternalKey)
	assert.Equal(t, codes.InvalidArgument, status.Code(err), "a single-node run of an unknown-external node is INVALID_ARGUMENT: %v", err)
	assert.Contains(t, status.Convert(err).Message(), "unknown-external", "the refusal names why: %v", err)
	assert.Zero(t, commandRecordsOf(t, ctx, clients, namedProjectID), "a refused command stores no record")
	t.Logf("✅ a single-node run of %s was refused with INVALID_ARGUMENT, with and without a project", unknownExternalKey)

	// ── 7. no run ever holds a task for the table ────────────────────────────
	// In this test's own flow nothing that could select the node ever runs: the
	// schedule's run and the promote-seed runs leave it out whatever the planner
	// does, and the refused single-node run creates no run at all (step 6 pins
	// that refusal). So this count cannot show that the planner ignores the node,
	// any more than step 5's exact-task-set assertion can. It catches a task for
	// the node from any run of the tenant.
	var unknownExternalTasks int
	require.NoError(t, clients.runControllerDB.GetContext(ctx, &unknownExternalTasks,
		`SELECT count(*) FROM tasks WHERE tenant_id = $1 AND node_key = $2`,
		events.DefaultTenantID, unknownExternalKey))
	assert.Zero(t, unknownExternalTasks, "no run of tenant %s holds a task for the unknown-external node %s", events.DefaultTenantID, unknownExternalKey)
	t.Logf("✅ no task row of any run names %s", unknownExternalKey)
}

// uiGraphNodeTypes returns the node type of each node of a ui schedule graph,
// by node id.
func uiGraphNodeTypes(t *testing.T, graph map[string]interface{}) map[string]string {
	t.Helper()
	raw, ok := graph["nodes"].([]interface{})
	require.True(t, ok, "the schedule graph has a 'nodes' list: %v", graph)
	types := make(map[string]string, len(raw))
	for _, item := range raw {
		node, ok := item.(map[string]interface{})
		require.True(t, ok, "a graph node is a JSON object: %v", item)
		id, _ := node["node_id"].(string)
		nodeType, _ := node["node_type"].(string)
		types[id] = nodeType
	}
	return types
}

// uiGraphHasEdge reports whether a ui schedule graph holds the edge from one
// node id to another.
func uiGraphHasEdge(t *testing.T, graph map[string]interface{}, from, to string) bool {
	t.Helper()
	raw, ok := graph["edges"].([]interface{})
	require.True(t, ok, "the schedule graph has an 'edges' list: %v", graph)
	for _, item := range raw {
		edge, ok := item.(map[string]interface{})
		require.True(t, ok, "a graph edge is a JSON object: %v", item)
		if edge["from_node_id"] == from && edge["to_node_id"] == to {
			return true
		}
	}
	return false
}
