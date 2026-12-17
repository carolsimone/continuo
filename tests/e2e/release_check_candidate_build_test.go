package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/streams"
)

// TestE2E_ReleaseCheck_BuildsOnlyTheTablesARebuiltNodeReads proves that a
// release check builds only the tables its rebuilt nodes read, when the
// changed node's chain runs two steps into other projects:
//
//	ftable_a, ftable_b [service-1] → ftable_c [service-3] → ftable_d [service-2] → ftable_f [service-3]
//	                                                    └→ ftable_e [service-2] ─┘
//
// The release of service-2 changes ftable_d (the live release is seeded
// without it). The check rebuilds ftable_d and ftable_f below it, builds
// ftable_c (read by ftable_d) and ftable_e (read by ftable_f) from their
// production shape, and builds nothing of ftable_a or ftable_b: ftable_c's
// build reads only production, so nothing reads the tables above it. A node
// built from its production shape waits for no other node.
// The release promotes, and its per_node_results name exactly those four
// nodes.
func TestE2E_ReleaseCheck_BuildsOnlyTheTablesARebuiltNodeReads(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	// additive polls: assertValidationRequestedNodes(8m) + waitForReleasePromoted(12m).
	ctx, cancel := context.WithTimeout(context.Background(), 21*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)

	// The check builds ftable_c and ftable_e from their production shape, so they must
	// exist in the warehouse before the release is posted.
	dropBuiltFromProd := ensureBuiltFromProdRelations(t, ctx, clients, []ownedRelation{
		{"e2e_schema.ftable_c", "service-3"}, {"e2e_schema.ftable_e", "service-2"},
	})
	defer dropBuiltFromProd()

	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	requireReleaseControllerHealthy(t, clients)

	const (
		ftableA = "e2e_schema.ftable_a"
		ftableB = "e2e_schema.ftable_b"
		ftableC = "e2e_schema.ftable_c"
		ftableD = "e2e_schema.ftable_d"
		ftableE = "e2e_schema.ftable_e"
		ftableF = "e2e_schema.ftable_f"
	)
	releaseID := "e2e-rel-" + uuid.NewString()[:8]
	changedProject := "service-2"
	t.Logf("release_id=%s changed_project=%s changed_node=%s", releaseID, changedProject, ftableD)

	allProjects := baselineProjects(t, ctx, clients)
	require.NotEmpty(t, allProjects,
		"no baseline manifests under s3://%s/tenants/default/projects/<project>/e2e-baseline/ — setup.sh must run first", e2eS3Bucket)
	changedImageTag := allProjects[changedProject].imageTag
	require.NotEmpty(t, changedImageTag,
		"image_tag missing for %s — setup.sh must seed the production pointers", changedProject)

	var prodNodes []map[string]string
	found := map[string]bool{}
	for svc, si := range allProjects {
		for _, n := range si.nodes {
			found[n.uniqueID] = true
			if n.uniqueID == ftableD {
				continue // left out of the live release, so ftable_d is the one changed node
			}
			prodNodes = append(prodNodes, map[string]string{
				"unique_id":    n.uniqueID,
				"project":      svc,
				"content_hash": n.contentHash,
			})
		}
	}
	for _, id := range []string{ftableA, ftableB, ftableC, ftableD, ftableE, ftableF} {
		require.True(t, found[id], "%s not found in any baseline manifest", id)
	}

	// Tap the stream before the release is posted: the trim loop removes
	// consumed entries, so the checks below read what the tap recorded.
	validationTap := startStreamTap(t, ctx, clients.redisClient, streams.ValidationRequestedV1)

	resetReleaseControllerQueue(t, ctx, clients)
	seedLiveRelease(t, ctx, clients, prodNodes)
	seedProductionPointers(t, ctx, clients, allProjects)

	postRelease(t, clients, changedProject, releaseID, changedImageTag, false)

	planned := []string{ftableC, ftableD, ftableE, ftableF}
	assertValidationRequestedNodes(t, ctx, validationTap, releaseID, planned)
	assertPlannedNodes(t, validationTap, releaseID, map[string]plannedNode{
		ftableC: {Op: "build_from_prod"},
		ftableE: {Op: "build_from_prod"},
		ftableD: {Op: "build_from_sql", Upstreams: []string{ftableC}},
		ftableF: {Op: "build_from_sql", Upstreams: []string{ftableD, ftableE}},
	})

	waitForReleasePromoted(t, ctx, clients, releaseID, 12*time.Minute)

	require.ElementsMatch(t, planned, validatedNodeIDs(t, clients, releaseID),
		"per_node_results name the rebuilt nodes and the tables they read, nothing of ftable_a or ftable_b")
	t.Log("✅ the check built ftable_d and ftable_f, built ftable_c and ftable_e from their production shape, and built nothing above ftable_c")
}

// plannedNode is how a validation.requested:v1 node is built and what it
// waits for.
type plannedNode struct {
	Op        string
	Upstreams []string
}

// assertPlannedNodes reads the release's validation.requested:v1 from the tap
// and checks each node's validation_op and upstream_node_ids.
func assertPlannedNodes(t *testing.T, validationTap *streamTap, releaseID string, want map[string]plannedNode) {
	t.Helper()
	for _, msg := range validationTap.Entries() {
		payload, _ := msg.Values["payload"].(string)
		var p struct {
			ReleaseID string `json:"release_id"`
			Nodes     []struct {
				UniqueID        string   `json:"unique_id"`
				ValidationOp    string   `json:"validation_op"`
				UpstreamNodeIDs []string `json:"upstream_node_ids"`
			} `json:"nodes"`
		}
		if json.Unmarshal([]byte(payload), &p) != nil || p.ReleaseID != releaseID {
			continue
		}
		got := map[string]plannedNode{}
		for _, n := range p.Nodes {
			got[n.UniqueID] = plannedNode{Op: n.ValidationOp, Upstreams: n.UpstreamNodeIDs}
		}
		require.Equal(t, want, got, "each node's validation_op and upstream_node_ids")
		return
	}
	t.Fatalf("no validation.requested:v1 for release %s in the tap", releaseID)
}

// validatedNodeIDs returns the node ids of the release's validation-stage
// per_node_results, read from release-controller's GET /releases/{id}.
func validatedNodeIDs(t *testing.T, clients *testClients, releaseID string) []string {
	t.Helper()
	resp, err := http.Get(fmt.Sprintf("%s/releases/%s", clients.releaseBase, releaseID))
	require.NoError(t, err, "GET /releases/%s", releaseID)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var detail struct {
		PerNodeResults []struct {
			Stage  string `json:"stage"`
			NodeID string `json:"node_id"`
			Status string `json:"status"`
		} `json:"per_node_results"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&detail))
	var ids []string
	for _, n := range detail.PerNodeResults {
		if n.Stage != "validation" {
			continue
		}
		require.Equal(t, "ok", n.Status, "per-node result of %s", n.NodeID)
		ids = append(ids, n.NodeID)
	}
	return ids
}

// TestE2E_ReleaseCheck_BuildsFromItsCodeAnUpstreamProductionLacks proves that a
// release whose upstream is in the live release but was never built in
// production passes:
//
//	ftable_a, ftable_b [service-1] → ftable_c [service-3] → ftable_d [service-2] → ftable_f [service-3]
//	                                                    └→ ftable_e [service-2] ─┘
//
// Production holds no ftable_c. The release of service-2 changes ftable_d.
// Before it plans, the check asks each owning project's login which of the
// tables above its rebuilt nodes production holds (table.check.requested:v1),
// learns that ftable_c is missing, and builds ftable_c from its own code,
// with ftable_a and ftable_b, which ftable_c reads, built from their
// production shape. The release promotes.
func TestE2E_ReleaseCheck_BuildsFromItsCodeAnUpstreamProductionLacks(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	// additive polls: the table check request (8m), assertValidationRequestedNodes(8m) + waitForReleasePromoted(12m).
	ctx, cancel := context.WithTimeout(context.Background(), 29*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)

	const (
		ftableA = "e2e_schema.ftable_a"
		ftableB = "e2e_schema.ftable_b"
		ftableC = "e2e_schema.ftable_c"
		ftableD = "e2e_schema.ftable_d"
		ftableE = "e2e_schema.ftable_e"
		ftableF = "e2e_schema.ftable_f"
	)
	// ftable_a, ftable_b and ftable_e are built from their production shape, so
	// they must exist; ftable_c must not.
	dropBuiltFromProd := ensureBuiltFromProdRelations(t, ctx, clients, []ownedRelation{
		{ftableA, "service-1"}, {ftableB, "service-1"}, {ftableE, "service-2"},
	})
	defer dropBuiltFromProd()
	restoreC := holdRelationAside(t, ctx, clients, ftableC)
	defer restoreC()

	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	requireReleaseControllerHealthy(t, clients)

	releaseID := "e2e-rel-" + uuid.NewString()[:8]
	changedProject := "service-2"
	t.Logf("release_id=%s changed_project=%s changed_node=%s missing=%s", releaseID, changedProject, ftableD, ftableC)

	allProjects := baselineProjects(t, ctx, clients)
	require.NotEmpty(t, allProjects,
		"no baseline manifests under s3://%s/tenants/default/projects/<project>/e2e-baseline/ — setup.sh must run first", e2eS3Bucket)
	changedImageTag := allProjects[changedProject].imageTag
	require.NotEmpty(t, changedImageTag,
		"image_tag missing for %s — setup.sh must seed the production pointers", changedProject)

	var prodNodes []map[string]string
	for svc, si := range allProjects {
		for _, n := range si.nodes {
			if n.uniqueID == ftableD {
				continue // left out of the live release, so ftable_d is the one changed node
			}
			prodNodes = append(prodNodes, map[string]string{
				"unique_id": n.uniqueID, "project": svc, "content_hash": n.contentHash,
			})
		}
	}

	tableCheckTap := startStreamTap(t, ctx, clients.redisClient, streams.TableCheckRequestedV1)
	validationTap := startStreamTap(t, ctx, clients.redisClient, streams.ValidationRequestedV1)

	resetReleaseControllerQueue(t, ctx, clients)
	seedLiveRelease(t, ctx, clients, prodNodes)
	seedProductionPointers(t, ctx, clients, allProjects)

	postRelease(t, clients, changedProject, releaseID, changedImageTag, false)

	asked := tableCheckRequestOf(t, ctx, tableCheckTap, releaseID)
	assert.Equal(t, []string{ftableA, ftableB}, asked["service-1"], "service-1's login is asked about its own tables")
	assert.Equal(t, []string{ftableC}, asked["service-3"], "service-3's login is asked about ftable_c")
	assert.Equal(t, []string{ftableE}, asked["service-2"])

	planned := []string{ftableA, ftableB, ftableC, ftableD, ftableE, ftableF}
	assertValidationRequestedNodes(t, ctx, validationTap, releaseID, planned)
	assertPlannedNodes(t, validationTap, releaseID, map[string]plannedNode{
		ftableA: {Op: "build_from_prod"},
		ftableB: {Op: "build_from_prod"},
		ftableC: {Op: "build_from_sql", Upstreams: []string{ftableA, ftableB}},
		ftableD: {Op: "build_from_sql", Upstreams: []string{ftableC}},
		ftableE: {Op: "build_from_prod"},
		ftableF: {Op: "build_from_sql", Upstreams: []string{ftableD, ftableE}},
	})

	waitForReleasePromoted(t, ctx, clients, releaseID, 12*time.Minute)

	require.ElementsMatch(t, planned, validatedNodeIDs(t, clients, releaseID),
		"per_node_results name ftable_c, built from its code, and the tables the rebuilt nodes read")
	t.Log("✅ production had no ftable_c: the check built it from its code, copied what it reads, and the release promoted")
}

// tableCheckRequestOf waits for the release's table.check.requested:v1 in the
// tap and returns, per project, the tables its login is asked about, each as
// "<schema>.<table>".
func tableCheckRequestOf(t *testing.T, ctx context.Context, tap *streamTap, releaseID string) map[string][]string {
	t.Helper()
	var asked map[string][]string
	pollUntil(t, ctx, 8*time.Minute, time.Second, func() (bool, error) {
		for _, msg := range tap.Entries() {
			payload, _ := msg.Values["payload"].(string)
			var p struct {
				ReleaseID string `json:"release_id"`
				Projects  []struct {
					ProjectName string `json:"project_name"`
					Tables      []struct {
						SchemaName string `json:"schema_name"`
						TableName  string `json:"table_name"`
					} `json:"tables"`
				} `json:"projects"`
			}
			if json.Unmarshal([]byte(payload), &p) != nil || p.ReleaseID != releaseID {
				continue
			}
			asked = map[string][]string{}
			for _, project := range p.Projects {
				for _, table := range project.Tables {
					asked[project.ProjectName] = append(asked[project.ProjectName], table.SchemaName+"."+table.TableName)
				}
			}
			return true, nil
		}
		return false, nil
	}, "no table.check.requested:v1 for release "+releaseID+" in the tap")
	return asked
}

// holdRelationAside renames relation, when the warehouse holds it, so that
// production has no table by its name while the test runs, and returns the
// function that gives it its name back.
func holdRelationAside(t *testing.T, ctx context.Context, clients *testClients, relation string) func() {
	t.Helper()
	var exists bool
	require.NoError(t, clients.dbtDB.GetContext(ctx, &exists, `SELECT to_regclass($1) IS NOT NULL`, relation), "check existence of %s", relation)
	if !exists {
		return func() {}
	}
	schema, table, ok := strings.Cut(relation, ".")
	require.True(t, ok, "relation %s names its schema", relation)
	aside := table + "_held_" + strings.ReplaceAll(uuid.NewString()[:8], "-", "")
	_, err := clients.dbtDB.ExecContext(ctx, fmt.Sprintf(`ALTER TABLE %s.%s RENAME TO %s`, schema, table, aside))
	require.NoError(t, err, "hold %s aside", relation)
	return func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := clients.dbtDB.ExecContext(cleanupCtx, fmt.Sprintf(`ALTER TABLE %s.%s RENAME TO %s`, schema, aside, table)); err != nil {
			t.Errorf("cleanup: give %s its name back: %v", relation, err)
		}
	}
}
