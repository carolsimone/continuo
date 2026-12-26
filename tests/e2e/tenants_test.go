package e2e

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	pkgredis "github.com/carolsimone/continuo/pkg/redis"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/pkg/topologyartifact"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
)

const (
	// secondTenant is the e2e suite's second tenant, whose worker
	// deploy-worker.sh deploys into the namespace of the same name
	// (tenants.sh names it for the scripts).
	secondTenant = "globex"
	// secondTenantSchedule is the schedule of the second tenant's release:
	// rowsOKTable alone.
	secondTenantSchedule = "e2e-tenants"
	// defaultTenantTable is the node the tenant default runs at the same time,
	// a table of its own, so the two runs build different tables.
	defaultTenantTable = "table_a"
)

// TestE2E_Tenants_EachTenantsWorkRunsOnItsOwnWorker proves that two tenants
// stay apart on one control plane:
//
//	globex's worker, registered with globex's standing token in a namespace
//	of its own, holds a lease beside the tenant default's worker, both named
//	worker
//	→ a release of globex, its topology published as release-controller
//	  publishes one (release-controller publishes for the tenant default
//	  only), and a globex schedule that fires in run-controller; at the same
//	  time a single-node run of the tenant default
//	→ each run succeeds, and each attempt's row, every intent written for it
//	  and its Job are its own tenant's: the Job lies in its tenant's
//	  namespace and none in the other's.
//	→ globex's worker, which the chart continuo-worker installed, sent the
//	  spans of its attempt to the address of node telemetry export.
//
// That a worker cannot report, stop or claim another tenant's attempt is
// proven at execution-controller's worker port (adapters/workergrpc
// tenants_test.go), where a test plays a worker that tries.
func TestE2E_Tenants_EachTenantsWorkRunsOnItsOwnWorker(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	// Topology (2m) + two runs of one model each on a cold stack, with
	// headroom.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	waitForRunControllerLiveRelease(t, ctx, clients, seedTopology(t, ctx, clients))
	waitForTenantWorkerConnected(t, ctx, clients, secondTenant)

	releaseID := publishSecondTenantRelease(t, ctx, clients)
	reports := startStreamTap(t, ctx, clients.redisClient, streams.TaskStatusUpdatedV1)
	started := time.Now()
	fireSecondTenantSchedule(t, ctx, clients)
	resp, err := clients.runClient.StartSingleNodeRun(ctx, &runv1.StartSingleNodeRunRequest{RequestId: uuid.NewString(),
		ProjectName: "service-1", SchemaName: seedSchemaName, TableName: defaultTenantTable, MetadataSource: "latest"})
	require.NoError(t, err, "StartSingleNodeRun(%s)", defaultTenantTable)
	defaultRun, err := uuid.Parse(resp.RunId)
	require.NoError(t, err)
	globexRun := waitForTenantRun(t, ctx, clients, secondTenant, secondTenantSchedule, started)
	t.Logf("globex's release %s, its run %s; the tenant default's run %s", releaseID, globexRun, defaultRun)

	for _, c := range []struct {
		tenant, other string
		task          uuid.UUID
		table         string
	}{
		{secondTenant, "default", taskOfRun(t, ctx, clients, globexRun, rowsOKTable), rowsOKTable},
		{"default", secondTenant, taskOfRun(t, ctx, clients, defaultRun, defaultTenantTable), defaultTenantTable},
	} {
		ended := waitForTaskEnded(t, ctx, clients, c.task, c.tenant+"'s "+c.table, 10*time.Minute)
		require.Equal(t, "succeeded", ended.status, "%s's run of %s succeeds: %v", c.tenant, c.table, ended.attempts)

		var attempt struct {
			ID     uuid.UUID `db:"id"`
			Tenant string    `db:"tenant_id"`
			Worker string    `db:"worker_id"`
		}
		require.NoError(t, clients.executionDB.GetContext(ctx, &attempt,
			`SELECT id, tenant_id, coalesce(worker_id, '') AS worker_id FROM deployments WHERE task_id = $1 AND attempt = 0`, c.task))
		assert.Equal(t, c.tenant, attempt.Tenant, "%s's attempt is stored under its tenant", c.tenant)
		assert.Equal(t, "worker", attempt.Worker, "%s's attempt was handed to %s's worker", c.tenant, c.tenant)
		var intentTenants []string
		require.NoError(t, clients.executionDB.SelectContext(ctx, &intentTenants,
			`SELECT DISTINCT tenant_id FROM worker_intents WHERE deployment_id = $1 OR $1 = ANY(attempts)`, attempt.ID))
		assert.Equal(t, []string{c.tenant}, intentTenants, "every intent of %s's attempt went to %s's worker", c.tenant, c.tenant)

		label := "task-id=" + c.task.String()
		assert.NotEmpty(t, jobsIn(t, ctx, namespaceOf(c.tenant), label), "%s's Job ran in %s's namespace", c.tenant, c.tenant)
		assert.Empty(t, jobsIn(t, ctx, namespaceOf(c.other), label), "no Job of %s's attempt lies in %s's namespace", c.tenant, c.other)
	}
	verifySpanExport(t, ctx, clients, waitForReport(t, ctx, reports, globexRun, model.AttemptStatusSucceeded), model.NodeRuntimeDbt)
}

// namespaceOf is the namespace the e2e worker of tenant runs in: default for
// the tenant default, and the second tenant's own (deploy-worker.sh).
func namespaceOf(tenant string) string {
	return tenant
}

// jobsIn lists the names of the Jobs in namespace that carry label.
func jobsIn(t *testing.T, ctx context.Context, namespace, label string) []string {
	t.Helper()
	out, err := exec.CommandContext(ctx, "kubectl", "get", "jobs", "-n", namespace, "-l", label, //nolint:gosec // the tests pass fixed arguments
		"-o", "jsonpath={.items[*].metadata.name}").CombinedOutput()
	require.NoError(t, err, "list the Jobs of %s in %s: %s", label, namespace, out)
	return strings.Fields(string(out))
}

// waitForTenantWorkerConnected waits until the worker of tenant, named
// worker, holds a lease that has not run out.
func waitForTenantWorkerConnected(t *testing.T, ctx context.Context, clients *testClients, tenant string) {
	t.Helper()
	pollUntil(t, ctx, 3*time.Minute, 2*time.Second, func() (bool, error) {
		var connected bool
		err := clients.executionDB.GetContext(ctx, &connected,
			`SELECT coalesce(valid_until > now(), false) FROM worker_connections WHERE tenant_id = $1 AND worker_id = 'worker'`, tenant)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return connected, err
	}, fmt.Sprintf("the worker of tenant %s never connected; tests/e2e/deploy-worker.sh deploys it", tenant))
}

// publishSecondTenantRelease writes a topology of the second tenant, with
// rowsOKTable as the one node of secondTenantSchedule, and publishes it on
// release.promoted:v1 under the second tenant, as release-controller
// publishes a promoted release. It returns once run-controller holds it as
// the second tenant's live release.
func publishSecondTenantRelease(t *testing.T, ctx context.Context, clients *testClients) string {
	t.Helper()
	nodes, _ := e2eTopology(t, ctx, clients)
	var node topologyartifact.Node
	for _, n := range nodes {
		if n.TableName == rowsOKTable {
			node = n
		}
	}
	require.NotEmpty(t, node.UniqueID, "the e2e topology holds %s", rowsOKTable)
	node.Schedule = secondTenantSchedule

	releaseID := "e2e-" + secondTenant + "-" + uuid.NewString()[:8]
	body, sha, err := topologyartifact.Encode(topologyartifact.Document{
		SchemaVersion: topologyartifact.SchemaVersion, TenantID: secondTenant, ReleaseID: releaseID, Nodes: []topologyartifact.Node{node},
	})
	require.NoError(t, err)
	key := topologyartifact.Key(secondTenant, releaseID)
	putS3Object(t, ctx, clients, key, body)
	now := time.Now().UTC()
	// A promotion seq above every earlier run of this test's, so run-controller
	// moves the second tenant's live release to this one.
	seq := now.UnixMilli()
	fields, err := events.ReleasePromotedFields(secondTenant, "e2e", now, events.ReleasePromoted{
		ReleaseID: releaseID, PromotedAt: now, PromotionSeq: seq,
		TopologyURI: "s3://" + e2eS3Bucket + "/" + key, TopologySHA256: sha, ChangedNodeIDs: []string{},
	})
	require.NoError(t, err)
	_, err = clients.redisClient.XAdd(ctx, &goredis.XAddArgs{Stream: pkgredis.Key(streams.ReleasePromotedV1), Values: fields}).Result()
	require.NoError(t, err)

	pollUntil(t, ctx, 2*time.Minute, time.Second, func() (bool, error) {
		var live string
		err := clients.runControllerDB.GetContext(ctx, &live, `SELECT release_id FROM live_release WHERE tenant_id = $1`, secondTenant)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return live == releaseID, err
	}, fmt.Sprintf("run-controller never took %s as the live release of tenant %s", releaseID, secondTenant))
	return releaseID
}

// fireSecondTenantSchedule stores secondTenantSchedule for the second tenant,
// due now and then once a year, so run-controller's cron loop fires it at
// once. The schedule is deleted when the test ends.
func fireSecondTenantSchedule(t *testing.T, ctx context.Context, clients *testClients) {
	t.Helper()
	_, err := clients.runControllerDB.ExecContext(ctx, `
		INSERT INTO schedules (tenant_id, name, cron, timezone, next_fire_at, updated_by)
		VALUES ($1, $2, '0 0 1 1 *', 'UTC', now(), 'e2e')
		ON CONFLICT (tenant_id, name) DO UPDATE SET next_fire_at = now(), paused = false`, secondTenant, secondTenantSchedule)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = clients.runControllerDB.ExecContext(context.Background(),
			`DELETE FROM schedules WHERE tenant_id = $1 AND name = $2`, secondTenant, secondTenantSchedule)
	})
}

// waitForTenantRun waits for the run of tenant's schedule that run-controller
// created after since, and returns it.
func waitForTenantRun(t *testing.T, ctx context.Context, clients *testClients, tenant, schedule string, since time.Time) uuid.UUID {
	t.Helper()
	var runID uuid.UUID
	pollUntil(t, ctx, 2*time.Minute, time.Second, func() (bool, error) {
		err := clients.runControllerDB.GetContext(ctx, &runID, `SELECT run_id FROM runs
			WHERE tenant_id = $1 AND schedule_name = $2 AND created_at >= $3 ORDER BY created_at DESC LIMIT 1`,
			tenant, schedule, since.Add(-time.Second))
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return err == nil, err
	}, fmt.Sprintf("run-controller never fired schedule %s of tenant %s", schedule, tenant))
	return runID
}
