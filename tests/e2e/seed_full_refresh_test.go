package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/events"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	"github.com/google/uuid"
	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// overriddenSeed is seed_table_2, whose service-1 dbt_project.yml sets
	// +full_refresh: false, so every automatic load keeps its table.
	overriddenSeed    = "seed_table_2"
	overriddenSeedKey = seedSchemaName + "." + overriddenSeed
	// overriddenSeedView is seed_table_2_view, a dbt view over seed_table_2 on
	// the seed-view-2 schedule.
	overriddenSeedView    = "seed_table_2_view"
	overriddenSeedViewKey = seedSchemaName + "." + overriddenSeedView
	overriddenViewSched   = "seed-view-2"
)

// TestSeedFullRefresh_AnOperatorsFullRefreshOverridesAFalseSetting drives an
// operator's full refresh of a seed whose +full_refresh: false keeps its
// table, on Postgres:
//
//  1. The topology holds seed_table_2 with full_refresh false and
//     seed_table_2_view, a view below it. A run of the view builds it.
//  2. A single-node full refresh of the seed plans the seed's task with
//     operation run, the override and its plan reason, and a rebuild of the
//     view. The seed's Job copies continuo-dbt from continuo's own image in a
//     setup init container and runs it from there as one plain command
//     around the team's own seed command; the team's image holds no
//     continuo-dbt, and the pod spec carries no macro.
//  3. dbt drops the seed's table and creates it again (its oid changes), the
//     cascade drops the view and the run rebuilds it (its oid changes too), and
//     the view's outage closes.
//
// The cleanup drops the view and restores the default topology whatever the
// outcome: on the default topology the view is no node, so a later full
// refresh of seed_table_2 would find it and stop.
func TestSeedFullRefresh_AnOperatorsFullRefreshOverridesAFalseSetting(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	// additive polls: the topology (1m) + the view's run (5m) + the full
	// refresh (5m) + the outage (1m) = 12m.
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	t.Cleanup(func() { cleanupSeedFullRefresh(t, clients) })

	// ── 1. the topology and the view ─────────────────────────────────────────
	nodes, schedules := e2eTopology(t, ctx, clients)
	keep := false
	for i := range nodes {
		if nodes[i].UniqueID == overriddenSeedKey {
			nodes[i].FullRefresh = &keep
			nodes[i].Materialized = "seed"
		}
	}
	view := nodes[0]
	view.UniqueID, view.TableName, view.ResolvedRelationID = overriddenSeedViewKey, overriddenSeedView, overriddenSeedViewKey
	view.NodeType, view.Materialized, view.Schedule = "dbt-model", "view", overriddenViewSched
	view.FullRefresh, view.TestCount, view.TimeoutSeconds = nil, 0, 0
	view.UpstreamUniqueIDs = []string{overriddenSeedKey}
	viewTag := readProjectImageTag(t, ctx, clients, "service-1")
	view.ProjectName, view.ImageTag, view.ImageDigest = "service-1", viewTag, recordedJobImage(t, "service-1:"+viewTag).Digest()
	nodes = append(nodes, view)
	res := announceTopology(t, ctx, "e2e-seed-full-refresh-"+uuid.NewString()[:8], nodes)
	waitForAnnouncedTopology(t, ctx, clients, res, append(schedules, overriddenViewSched))

	built := startSingleNode(t, ctx, clients, overriddenSeedView, "run")
	waitForTasksToSucceed(t, ctx, clients, built, []string{overriddenSeedView}, 5*time.Minute)
	seedBefore, viewBefore := relationOID(t, ctx, clients, overriddenSeedKey), relationOID(t, ctx, clients, overriddenSeedViewKey)
	require.NotZero(t, seedBefore, "setup.sh's dbt seed created %s", overriddenSeedKey)
	require.NotZero(t, viewBefore, "run %s built %s", built, overriddenSeedViewKey)

	// ── 2. the full refresh ──────────────────────────────────────────────────
	refresh := startSingleNode(t, ctx, clients, overriddenSeed, "full_refresh")
	waitForTasksToSucceed(t, ctx, clients, refresh, []string{overriddenSeed, overriddenSeedView}, 5*time.Minute)

	var seedTask struct {
		Operation  string `db:"operation"`
		PlanReason string `db:"plan_reason"`
		Overrides  bool   `db:"overrides_full_refresh_setting"`
	}
	require.NoError(t, clients.runControllerDB.GetContext(ctx, &seedTask,
		`SELECT operation, plan_reason, overrides_full_refresh_setting FROM tasks WHERE run_id = $1 AND table_name = $2`,
		refresh, overriddenSeed))
	assert.Equal(t, "run", seedTask.Operation, "the team's plain seed command")
	assert.True(t, seedTask.Overrides)
	assert.Equal(t, "full refresh requested by an operator; +full_refresh: false is overridden for this run, so the table is dropped and created again",
		seedTask.PlanReason)

	jobs, err := getK8sJobs(ctx, "table_name="+overriddenSeed+",run-id="+refresh.String())
	require.NoError(t, err)
	require.NotEmpty(t, jobs.Items, "the seed's Job of run %s", refresh)
	spec := jobs.Items[0].Spec.Template.Spec
	require.GreaterOrEqual(t, len(spec.InitContainers), 2)
	assert.Equal(t, "stage-in", spec.InitContainers[0].Name, "the worker's stage-in step runs first, staging the parse cache")
	setup := spec.InitContainers[1]
	assert.Equal(t, "continuo-dbt-setup", setup.Name)
	assert.Equal(t, []string{"/continuo-dbt", "install", "/continuo-bin/continuo-dbt"}, setup.Command,
		"the setup step copies continuo-dbt from continuo's own image into the pod")
	team := spec.Containers[0]
	assert.Equal(t, []string{"/continuo-bin/continuo-dbt", "--workdir=/work", "--full-refresh=" + overriddenSeedKey,
		"--", "customname-dbt", "seed", "--select", overriddenSeed}, team.Command,
		"one plain command: continuo-dbt from continuo's image around the team's own seed command, not seed_full_refresh")
	for _, e := range team.Env {
		assert.NotContains(t, e.Value, "should_full_refresh", "the pod spec carries no macro: %s", e.Name)
	}

	// ── 3. the warehouse ─────────────────────────────────────────────────────
	assert.NotEqual(t, seedBefore, relationOID(t, ctx, clients, overriddenSeedKey), "dbt dropped %s and created it again", overriddenSeedKey)
	viewAfter := relationOID(t, ctx, clients, overriddenSeedViewKey)
	assert.NotZero(t, viewAfter, "run %s rebuilt %s", refresh, overriddenSeedViewKey)
	assert.NotEqual(t, viewBefore, viewAfter, "the cascade dropped %s and the run rebuilt it", overriddenSeedViewKey)
	pollUntil(t, ctx, time.Minute, 2*time.Second, func() (bool, error) {
		var open int
		err := clients.runControllerDB.GetContext(ctx, &open,
			`SELECT count(*) FROM view_outages WHERE tenant_id = $1 AND node_key = $2`, events.DefaultTenantID, overriddenSeedViewKey)
		return err == nil && open == 0, err
	}, "timeout waiting for the outage of "+overriddenSeedViewKey+" to close")
	t.Logf("✅ full refresh %s dropped and created %s and rebuilt %s", refresh, overriddenSeedKey, overriddenSeedViewKey)
}

// startSingleNode starts a single-node run of service-1's table with
// operation op and returns its id.
func startSingleNode(t *testing.T, ctx context.Context, clients *testClients, table, op string) uuid.UUID {
	t.Helper()
	resp, err := clients.runClient.StartSingleNodeRun(ctx, &runv1.StartSingleNodeRunRequest{RequestId: uuid.NewString(),
		ProjectName: "service-1", SchemaName: seedSchemaName, TableName: table, MetadataSource: "latest", Operation: op})
	require.NoError(t, err, "start a %s of %s", op, table)
	id, err := uuid.Parse(resp.RunId)
	require.NoError(t, err)
	return id
}

// relationOID reads the oid of name, "<schema>.<name>", in the warehouse; 0
// when no relation has the name.
func relationOID(t *testing.T, ctx context.Context, clients *testClients, name string) int64 {
	t.Helper()
	var oid int64
	require.NoError(t, clients.dbtDB.GetContext(ctx, &oid, `SELECT coalesce(to_regclass($1)::oid::bigint, 0)`, name))
	return oid
}

// cleanupSeedFullRefresh waits for the test's runs to end, drops the view and
// restores the default topology, on a context of its own.
func cleanupSeedFullRefresh(t *testing.T, clients *testClients) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	pollUntil(t, ctx, 5*time.Minute, 3*time.Second, func() (bool, error) {
		var active int
		err := clients.runControllerDB.GetContext(ctx, &active, `
			SELECT count(*) FROM runs r JOIN tasks t ON t.tenant_id = r.tenant_id AND t.run_id = r.run_id
			 WHERE r.tenant_id = $1 AND t.table_name = ANY($2) AND r.status = ANY($3)`,
			events.DefaultTenantID, pq.StringArray{overriddenSeed, overriddenSeedView}, activeRunStatuses)
		return err == nil && active == 0, err
	}, "cleanup: timeout waiting for the runs of "+overriddenSeedKey+" to end")
	if _, err := clients.dbtDB.ExecContext(ctx, `DROP VIEW IF EXISTS `+overriddenSeedViewKey); err != nil {
		t.Errorf("cleanup: drop %s: %v", overriddenSeedViewKey, err)
	}
	restoreDefaultTopology(t, ctx, clients)
}
