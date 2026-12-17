package e2e

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/compileleg"
	"github.com/carolsimone/continuo/pkg/domain/model"
)

// The seed check fixture (tests/e2e/fixtures/seed-check): service-1's project
// with seeds a release check's seed check judges, released as service-1 under
// the tags docker-bake.hcl gives its two images.
const (
	seedCheckProject    = "service-1"
	seedDefectsImageTag = "seed-defects"
	seedOwnLoadImageTag = "seed-own-load"
	seedCheckFits       = seedSchemaName + ".seed_check_fits"
	seedCheckLong       = seedSchemaName + ".seed_check_long"
	seedCheckHooked     = seedSchemaName + ".seed_check_hooked"
)

// seedCheckBaseline makes production hold every baseline node, so a release of
// a fixture image changes only the fixture's seeds.
func seedCheckBaseline(t *testing.T, ctx context.Context, clients *testClients) {
	t.Helper()
	allProjects := baselineProjects(t, ctx, clients)
	require.NotEmpty(t, allProjects, "no baseline manifests in S3 — setup.sh must run before the e2e suite")
	var prodNodes []map[string]string
	for svc, si := range allProjects {
		for _, n := range si.nodes {
			prodNodes = append(prodNodes, map[string]string{"unique_id": n.uniqueID, "project": svc, "content_hash": n.contentHash})
		}
	}
	resetReleaseControllerQueue(t, ctx, clients)
	seedLiveRelease(t, ctx, clients, prodNodes)
	seedProductionPointers(t, ctx, clients, allProjects)
}

// stageResults returns the release's per-node results of stage, by node id.
func stageResults(detail map[string]any, stage string) map[string]map[string]any {
	out := map[string]map[string]any{}
	results, _ := detail["per_node_results"].([]any)
	for _, raw := range results {
		r, _ := raw.(map[string]any)
		if r["stage"] == stage {
			out[r["node_id"].(string)] = r
		}
	}
	return out
}

// requireNoSeedCheckFiles waits until the release check's teardown has deleted
// every seed check file of releaseID.
func requireNoSeedCheckFiles(t *testing.T, ctx context.Context, clients *testClients, releaseID string) {
	t.Helper()
	prefix := compileleg.SeedChecksPrefix(e2eTenant, releaseID)
	require.Eventually(t, func() bool {
		out, err := clients.s3Client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket: aws.String(e2eS3Bucket), Prefix: aws.String(prefix),
		})
		return err == nil && len(out.Contents) == 0
	}, 2*time.Minute, 2*time.Second, "the teardown deletes every seed check file under s3://%s/%s", e2eS3Bucket, prefix)
}

// TestE2E_SeedCheck_RefusesAValueTooLongAndATableThatHoldsRows releases
// service-1 with three new seeds. The seed-build leg creates each seed's
// candidate table with no rows, and the validation leg checks each seed: the
// one whose values fit passes, the one with EURO in a varchar(3) column is
// refused naming the column, the CSV line and the value, and the one whose
// post-hook inserted a row is refused because its table holds rows. The
// release is rejected validation_failed, and the teardown deletes the seed
// check files the compile copied.
func TestE2E_SeedCheck_RefusesAValueTooLongAndATableThatHoldsRows(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	// The compile, seed-build and validation legs of one release (10m), the
	// baseline seeding before them and the teardown after.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	requireReleaseControllerHealthy(t, clients)

	releaseID := "e2e-seedchk-" + uuid.NewString()[:8]
	t.Logf("release_id=%s project=%s image_tag=%s", releaseID, seedCheckProject, seedDefectsImageTag)
	seedCheckBaseline(t, ctx, clients)

	postRelease(t, clients, seedCheckProject, releaseID, seedDefectsImageTag, false)
	waitForReleaseRejected(t, ctx, clients, releaseID, 10*time.Minute)

	detail := getReleaseJSON(t, clients, releaseID)
	assert.Equal(t, string(model.RejectReasonValidationFailed), detail["reject_reason"])
	assert.ElementsMatch(t, []any{seedCheckLong, seedCheckHooked}, detail["failing_nodes"])

	checks := stageResults(detail, "validation")
	for id, r := range checks {
		t.Logf("  validation %s: %v %v", id, r["status"], r["detail"])
	}
	require.Contains(t, checks, seedCheckFits, "every built seed is checked in the validation leg")
	assert.Equal(t, "ok", checks[seedCheckFits]["status"], "a seed whose values fit passes, its table empty")
	require.Contains(t, checks, seedCheckLong)
	assert.Equal(t, "failed", checks[seedCheckLong]["status"])
	// The refusal names the column's type as the warehouse names it.
	assert.Contains(t, checks[seedCheckLong]["detail"],
		"column code, line 3: 'EURO' is 4 characters long, longer than character varying(3) allows")
	require.Contains(t, checks, seedCheckHooked)
	assert.Equal(t, "failed", checks[seedCheckHooked]["status"])
	assert.True(t, strings.Contains(checks[seedCheckHooked]["detail"].(string), "holds rows"),
		"the seed whose post-hook inserted a row is refused: %v", checks[seedCheckHooked]["detail"])

	requireNoSeedCheckFiles(t, ctx, clients, releaseID)
	t.Logf("✅ release %s rejected by its seed checks; its seed check files are gone", releaseID)
}

// TestE2E_SeedCheck_AProjectWithItsOwnLoadCsvRowsIsRefusedAtTheSeedBuild
// releases service-1 with a new seed and the project's own
// postgres__load_csv_rows, which a release check's empty seed load cannot
// replace: continuo-dbt refuses each seed build before dbt runs, so no row ever
// reaches the candidate schema, and the release is rejected seed_build_failed,
// naming the new seed among the project's seeds.
func TestE2E_SeedCheck_AProjectWithItsOwnLoadCsvRowsIsRefusedAtTheSeedBuild(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	// The compile and seed-build legs of one release (8m) and the baseline
	// seeding before them.
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	requireReleaseControllerHealthy(t, clients)

	releaseID := "e2e-seedown-" + uuid.NewString()[:8]
	t.Logf("release_id=%s project=%s image_tag=%s", releaseID, seedCheckProject, seedOwnLoadImageTag)
	seedCheckBaseline(t, ctx, clients)

	postRelease(t, clients, seedCheckProject, releaseID, seedOwnLoadImageTag, false)
	waitForReleaseRejected(t, ctx, clients, releaseID, 8*time.Minute)

	detail := getReleaseJSON(t, clients, releaseID)
	assert.Equal(t, string(model.RejectReasonSeedBuildFailed), detail["reject_reason"])
	// The project's own load_csv_rows changes how every seed of the project
	// loads, so the release rebuilds every one of them, and each seed build is
	// refused the same way.
	failing, _ := detail["failing_nodes"].([]any)
	assert.Contains(t, failing, seedCheckFits)
	for _, node := range failing {
		assert.True(t, strings.HasPrefix(node.(string), seedSchemaName+".seed_"), "only seeds fail: %v", failing)
	}
	assert.Contains(t, detail["reject_detail"], "seed", "the rejection names the seed build")
	t.Logf("✅ release %s rejected at its seed build", releaseID)
}
