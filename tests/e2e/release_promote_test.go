package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	catalogv1 "github.com/carolsimone/continuo/catalog/api/catalog/v1"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/pkg/topologyartifact"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	"github.com/google/uuid"
	neo4jdriver "github.com/neo4j/neo4j-go-driver/v5/neo4j"
	"github.com/stretchr/testify/require"
)

// e2eS3Bucket is the MinIO bucket dbt manifests are uploaded to in the e2e
// environment (created by the minio-init compose service, written by setup.sh's
// `dbt_upload load --target minio --release-id e2e-baseline`).
const e2eS3Bucket = "continuo"

// e2eBaselineReleaseID is the fixed release-id under which setup.sh uploads
// all projects' manifests. The canonical S3 key for each project is:
//
//	<project>/e2e-baseline/manifest.json
//
// Tests seed production pointers pointing at these keys for every baseline project
// so that release-controller assembly can reconstruct the full topology.
const e2eBaselineReleaseID = "e2e-baseline"

// probeUniqueID is the unique_id topology-controller derives for the rel_probe
// model (schema_name.table_name). rel_probe is a self-contained leaf
// (`SELECT 1`) on its own "rel-probe" schedule, so it validates cleanly in an
// isolated candidate schema without depending on any production table.
const probeUniqueID = "e2e_schema.rel_probe"

// TestE2E_ReleasePromote_ValidatesAndSwapsTopology drives the
// release check end-to-end through the production cutover path:
//
//	POST /releases → release.requested:v1 → topology-controller candidate parse
//	→ topology artifact in S3 + release.parsed:v1 → release-controller derives the changed-node
//	set → validation.requested:v1 → execution-controller has the project's dbt build each node with no row →
//	validation.result:v1 terminal (kind=complete) → release-controller promotes
//	→ release.promoted:v1 → catalog loads the artifact and swaps the Neo4j topology.
//
// The changed project is service-1 (which contains rel_probe). The live release is
// seeded with every node EXCEPT rel_probe, so the derived changed set is exactly
// {rel_probe}: one known-good node that validates without touching any
// production table. Every baseline project gets a production pointer so that
// assembly can reconstruct the full manifest list at advance-time.
//
// After promotion, the test also drives two real production runs of rel_probe
// via StartSingleNodeRun, which go through the worker: the first pulls the
// promoted image by its digest and runs with the parse cache the compile leg
// just stored for that image, which the worker's stage-in step staged
// (parse_cache='hydrated'), the worker having checked the stamp it made of
// that file when the compile leg staged it out (as it checked the stamp of
// rel_probe's compiled SQL before the validation read it). Changing the file
// in storage, its stamp kept, and running again must still succeed, without
// the parse cache (parse_cache='degraded', the reason naming the stamp); and
// so must a run once the file is deleted.
func TestE2E_ReleasePromote_ValidatesAndSwapsTopology(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	// additive polls: assertValidationRequestedNodes(8m) + waitForReleasePromoted(10m)
	// + waitForTopologySwap(2m) + waitForNodeVersion(2m) + waitForLiveIndexOf(2m)
	// + 3x(verifySchedulerSucceeded 2m + waitForParseCache 3m) = 39m, and 2m
	// for building the CLI.
	ctx, cancel := context.WithTimeout(context.Background(), 41*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)

	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	requireReleaseControllerHealthy(t, clients)

	releaseID := "e2e-rel-" + uuid.NewString()[:8]
	changedProject := "service-1"
	t.Logf("release_id=%s changed_project=%s", releaseID, changedProject)

	// 1. Read the baseline manifests from S3 (uploaded by setup.sh with
	//    --release-id e2e-baseline). Build the live release from every node except
	//    rel_probe so the derived changed set is exactly {rel_probe}.
	allProjects := baselineProjects(t, ctx, clients)
	require.NotEmpty(t, allProjects,
		"no baseline manifests under s3://%s/tenants/default/projects/<project>/e2e-baseline/ — setup.sh must run first", e2eS3Bucket)

	changedImageTag := allProjects[changedProject].imageTag
	require.NotEmpty(t, changedImageTag,
		"image_tag missing for %s — setup.sh must seed the production pointers", changedProject)

	var prodNodes []map[string]string
	probeFound := false
	for svc, si := range allProjects {
		for _, n := range si.nodes {
			if n.uniqueID == probeUniqueID {
				probeFound = true
				continue // exclude → rel_probe becomes the sole changed node
			}
			prodNodes = append(prodNodes, map[string]string{
				"unique_id":    n.uniqueID,
				"project":      svc,
				"content_hash": n.contentHash,
			})
		}
	}
	require.True(t, probeFound,
		"rel_probe not found in any manifest — is the model in service-1 and the image rebuilt?")
	t.Logf("seeded the live release with %d nodes (rel_probe excluded)", len(prodNodes))

	// 2. Reset the queue and seed the live release and every production pointer
	//    so candidate and fix assembly reconstruct the full topology.
	// Tap the streams before the release is posted: the trim loop removes
	// consumed entries, so the checks below read what the taps recorded.
	validationTap := startStreamTap(t, ctx, clients.redisClient, streams.ValidationRequestedV1)

	resetReleaseControllerQueue(t, ctx, clients)
	seedLiveRelease(t, ctx, clients, prodNodes)
	seedProductionPointers(t, ctx, clients, allProjects)

	// 4. POST /releases with the single-project per-project body.
	postRelease(t, clients, changedProject, releaseID, changedImageTag, false)

	// 5. The derived validation set must be exactly the one changed node.
	assertValidationRequestedNodes(t, ctx, validationTap, releaseID, []string{probeUniqueID})

	// 6. A real dbt validation job runs for rel_probe; on success the release
	//    promotes. A rejection fails the test immediately with the reason.
	waitForReleasePromoted(t, ctx, clients, releaseID, 10*time.Minute)

	// 6b. topology-controller wrote the release's topology once, as an artifact;
	//     the run references it by URI and checksum, and the artifact carries the
	//     image tag the release was submitted with.
	changedImage := recordedJobImage(t, changedProject+":"+changedImageTag)
	probeNode := assertCandidateTopologyArtifact(t, ctx, clients, releaseID, probeUniqueID, changedImageTag, changedImage.Digest())

	// 6c. The release named its image's digest, so its compile Job ran the
	//     team image by that digest, not by its tag.
	assertJobRunsImage(t, ctx, "mode=compile,release-id="+releaseID, "compile", changedImage.ByDigest)

	// 6d. Every leg of the release check ran through the worker: its compile
	//     and validation Jobs carry the worker's label, so no pod of them held
	//     continuo's storage keys.
	assertJobRanOnTheWorker(t, ctx, "mode=compile,release-id="+releaseID)
	assertJobRanOnTheWorker(t, ctx, "mode=validation,release-id="+releaseID)

	// 7. Catalog must have swapped the Neo4j topology to this release.
	//    The swap is asynchronous relative to promotion, so poll.
	waitForTopologySwap(t, ctx, clients, releaseID, probeUniqueID, 2*time.Minute)

	// 7a. Promotion moved the live release by reference: it points at the release's
	//     own artifact under the seq the promotion took, and catalog's
	//     live pointer carries that same seq.
	assertLiveReleaseByReference(t, ctx, clients, releaseID)

	// 7b. The version-ingestion consumer must have recorded the promoted code
	//     behind the node, fingerprinted identically to what the swap stamped
	//     on :Node — that equality is the gap-detection invariant.
	versionHash := waitForNodeVersion(t, ctx, clients, probeUniqueID, 2*time.Minute)
	tableHash := neo4jScalarString(ctx, clients,
		`MATCH (t:Node {tenant_id: 'default', unique_id: $uid}) RETURN t.content_hash AS v`,
		map[string]any{"uid": probeUniqueID})
	require.Equal(t, tableHash, versionHash,
		"the current :NodeVersion must carry the content_hash the topology swap stored")
	require.NotEmpty(t, neo4jScalarString(ctx, clients,
		`MATCH (:Node {tenant_id: 'default', unique_id: $uid})-[:CURRENT]->(v:NodeVersion {tenant_id: 'default'}) RETURN v.raw_code AS v`,
		map[string]any{"uid": probeUniqueID}),
		"the recorded version must carry the node's source")

	// Which release authored the current version is not fixed across suite
	// orderings: this test makes rel_probe "changed" by seeding the live release
	// without it, but rel_probe's source is identical every run, so its
	// content_hash never moves. If an earlier release in the same suite already
	// recorded that exact code, the anti-bloat rule correctly writes nothing here
	// and :CURRENT still points at the earlier version. So assert the healed
	// provenance only for the case it is defined in — a version this release
	// actually authored. (planVersionWrite's unit tests pin the full rule.)
	versionRelease := neo4jScalarString(ctx, clients,
		`MATCH (:Node {tenant_id: 'default', unique_id: $uid})-[:CURRENT]->(v:NodeVersion {tenant_id: 'default'}) RETURN v.release_id AS v`,
		map[string]any{"uid": probeUniqueID})
	require.NotEmpty(t, versionRelease, "the recorded version must carry its authoring release")
	if versionRelease == releaseID {
		require.Equal(t, "false", neo4jScalarString(ctx, clients,
			`MATCH (:Node {tenant_id: 'default', unique_id: $uid})-[:CURRENT]->(v:NodeVersion {tenant_id: 'default'})
			 RETURN toString(v.healed) AS v`,
			map[string]any{"uid": probeUniqueID}),
			"this release authored the version, so it is not a healed carry-over")
	}
	t.Logf("✅ code version recorded for %s (content_hash=%s, authored by %s)",
		probeUniqueID, versionHash, versionRelease)

	// 7c. The read-side RPC must surface the same history the write path just
	//     recorded: GetNodeVersions(probeUniqueID) includes a version whose
	//     content_hash matches what the topology swap stamped on :Node.
	versionsResp, err := clients.catalogClient.GetNodeVersions(ctx, &catalogv1.GetNodeVersionsRequest{
		UniqueId: probeUniqueID,
	})
	require.NoError(t, err, "GetNodeVersions(%s) failed", probeUniqueID)
	require.NotEmpty(t, versionsResp.GetVersions(),
		"GetNodeVersions(%s) must return at least one recorded version", probeUniqueID)
	foundMatchingVersion := false
	for _, v := range versionsResp.GetVersions() {
		if v.GetContentHash() == tableHash {
			foundMatchingVersion = true
			break
		}
	}
	require.True(t, foundMatchingVersion,
		"GetNodeVersions(%s) must include a version whose content_hash (%s) matches :Node.content_hash",
		probeUniqueID, tableHash)
	t.Logf("✅ GetNodeVersions surfaces the promoted version (content_hash=%s)", tableHash)

	// 7d. rel_probe is a dbt node the release keeps, so the release's contract
	//     bundle holds its dbt contract, whose schedule is its topology node's.
	//     Catalog publishes it, and `continuo node data-contract` prints it.
	assertDbtNodeContract(t, ctx, clients, releaseID, probeNode)

	// 8. The promoted release must surface in the history list and carry per-node
	//    validation results, the node's log opening through the ui from the
	//    customer's bucket.
	assertReleaseHistoryAndPerNodeLog(t, ctx, clients, releaseID, probeUniqueID)
	t.Log("✅ release validated, promoted, and Neo4j topology swapped to the new release")

	// 9. The compile leg that just validated rel_probe stored the prod-context
	//    partial-parse file for service-1's image, under its digest. The
	//    topology swap (step 7) stamped rel_probe's :Node with that image, so
	//    the first production run of rel_probe after promotion goes through
	//    the worker, pulls the promoted image by its digest, and runs with that
	//    parse cache: its recipe names it as an optional input, and the
	//    worker's stage-in step reads it through the worker's file port.
	firstRunID, firstScheduleName := startRelProbeRun(t, ctx, clients)
	defer cleanupSingleNodeRun(t, ctx, clients, firstRunID, firstScheduleName)
	verifySchedulerSucceeded(t, ctx, clients, firstRunID)
	// The promoted release's node carries the digest, so the run's Job pulled
	// the image by digest.
	assertJobRunsImage(t, ctx, "run-id="+firstRunID.String(), "dbt-job", changedImage.ByDigest)
	waitForParseCache(t, ctx, clients.runControllerDB, firstRunID, "hydrated", 3*time.Minute)
	t.Log("✅ post-promote run succeeded through the worker on the promoted image, with the staged parse cache")

	// 10. Someone on continuo's side changes the stored file and keeps the
	//     stamp beside it: the worker refuses the changed copy before the pod
	//     reads a byte of it (stamp_mismatch), the stage-in step leaves the
	//     optional input out, and the run succeeds with dbt parsing the
	//     project in full, recording why.
	changeParseCacheProdArtifact(t, ctx, clients, changedProject, changedImage.Digest())
	changedRunID, changedScheduleName := startRelProbeRun(t, ctx, clients)
	defer cleanupSingleNodeRun(t, ctx, clients, changedRunID, changedScheduleName)
	verifySchedulerSucceeded(t, ctx, clients, changedRunID)
	reason := waitForParseCache(t, ctx, clients.runControllerDB, changedRunID, "degraded", 3*time.Minute)
	require.Contains(t, reason, "does not match the stamp kept beside it", "the attempt says why it ran without its parse cache")
	t.Log("✅ the run succeeded without the parse cache once the file no longer matched its stamp")

	// 11. With the stored file deleted, the run still succeeds and records
	//     parse_cache='degraded': execution-controller answers the worker
	//     that no file is stored, so the worker drops the copy it kept and the
	//     stage-in step leaves the optional input out, and dbt parses the
	//     project in full.
	deleteParseCacheProdArtifact(t, ctx, clients, changedProject, changedImage.Digest())
	secondRunID, secondScheduleName := startRelProbeRun(t, ctx, clients)
	defer cleanupSingleNodeRun(t, ctx, clients, secondRunID, secondScheduleName)
	verifySchedulerSucceeded(t, ctx, clients, secondRunID)
	waitForParseCache(t, ctx, clients.runControllerDB, secondRunID, "degraded", 3*time.Minute)
	t.Log("✅ the run succeeded without the parse cache once its file was deleted")
}

// changeParseCacheProdArtifact writes other bytes over the prod-context
// partial-parse file of the project's image named by imageDigest, keeping the
// metadata beside it, the stamp the worker made of the compile's file among
// it, as code planted on continuo's side would.
func changeParseCacheProdArtifact(t *testing.T, ctx context.Context, clients *testClients, project, imageDigest string) {
	t.Helper()
	key := parseCacheProdKey(t, project, imageDigest)
	head, err := clients.s3Client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(e2eS3Bucket), Key: aws.String(key)})
	require.NoError(t, err, "read parse cache prod artifact s3://%s/%s", e2eS3Bucket, key)
	require.NotEmpty(t, head.Metadata[stampMetadataKey], "the worker stamped the file when the compile leg staged it out")
	_, err = clients.s3Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(e2eS3Bucket), Key: aws.String(key), Metadata: head.Metadata,
		Body: bytes.NewReader(sealTenantFile(t, key, []byte("a parse cache whose code was changed after the worker stamped it"))),
	})
	require.NoError(t, err, "change parse cache prod artifact s3://%s/%s", e2eS3Bucket, key)
	t.Logf("changed parse cache prod artifact s3://%s/%s, its stamp kept", e2eS3Bucket, key)
}

// parseCacheProdKey is the object key of the prod-context partial-parse file
// of the project's image named by imageDigest, which the compile leg writes
// and execution-controller reads for a release that names its image's digest:
// tenants/default/projects/<project>/parse-cache/sha256-<hex>/partial_parse.msgpack
// (see execution-controller/service/artifacts.ParseCacheProdURI).
func parseCacheProdKey(t *testing.T, project, imageDigest string) string {
	t.Helper()
	require.NotEmpty(t, imageDigest, "the release names its image's digest, so the cache sits under it")
	return projectFileKey(fmt.Sprintf("%s/parse-cache/%s/partial_parse.msgpack", project, strings.ReplaceAll(imageDigest, ":", "-")))
}

// deleteParseCacheProdArtifact removes the prod-context partial-parse file of
// the project's image named by imageDigest from MinIO (parseCacheProdKey).
func deleteParseCacheProdArtifact(t *testing.T, ctx context.Context, clients *testClients, project, imageDigest string) {
	t.Helper()
	key := parseCacheProdKey(t, project, imageDigest)
	_, err := clients.s3Client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(e2eS3Bucket),
		Key:    aws.String(key),
	})
	require.NoError(t, err, "delete parse cache prod artifact s3://%s/%s", e2eS3Bucket, key)
	t.Logf("deleted parse cache prod artifact s3://%s/%s", e2eS3Bucket, key)
}

// startRelProbeRun starts a "latest"-mode single-node run of rel_probe
// (service-1/e2e_schema/rel_probe) via StartSingleNodeRun and returns the
// synthesised run_id and schedule_name. It does not wait for completion or
// register cleanup — callers do both, mirroring TestSingleNodeRunLatest.
func startRelProbeRun(t *testing.T, ctx context.Context, clients *testClients) (uuid.UUID, string) {
	t.Helper()
	resp, err := clients.runClient.StartSingleNodeRun(ctx, &runv1.StartSingleNodeRunRequest{RequestId: uuid.NewString(),
		ProjectName:    "service-1",
		SchemaName:     "e2e_schema",
		TableName:      "rel_probe",
		MetadataSource: "latest",
	})
	require.NoError(t, err, "StartSingleNodeRun(rel_probe) failed")
	require.NotEmpty(t, resp.RunId, "StartSingleNodeRun must return a non-empty run_id")
	require.NotEmpty(t, resp.ScheduleName, "StartSingleNodeRun must return a non-empty schedule_name")

	runID, err := uuid.Parse(resp.RunId)
	require.NoError(t, err, "run_id must be a valid UUID")
	t.Logf("started rel_probe run: run_id=%s schedule_name=%s", runID, resp.ScheduleName)
	return runID, resp.ScheduleName
}

// probeUpUniqueID and probeDownUniqueID are the unique_ids topology-controller
// derives for the rel_probe_up / rel_probe_down models. rel_probe_up is a
// self-contained leaf (`SELECT 1`); rel_probe_down is `SELECT id FROM
// {{ ref('rel_probe_up') }}` — an intra-project ref, so topology-controller
// derives rel_probe_down's upstream = rel_probe_up (same service-1). The pair
// exercises the gated intra-project path: rel_probe_up builds into the candidate
// schema first, then rel_probe_down validates against it.
const (
	probeUpUniqueID   = "e2e_schema.rel_probe_up"
	probeDownUniqueID = "e2e_schema.rel_probe_down"
)

// xprobeUp / xprobeDown are a CLEAN cross-project chain used by the self-contained
// validation test: xprobe_down (service-2) reads `FROM {{ env_var('DBT_UPSTREAM_SCHEMA', target.schema) }}.xprobe_up`,
// and xprobe_up lives in service-3 — so topology-controller resolves xprobe_down's
// upstream to a different-project node. Neither has any broken or downstream model,
// so the full closure is exactly the pair.
const (
	xprobeUpUniqueID   = "e2e_schema.xprobe_up"
	xprobeDownUniqueID = "e2e_schema.xprobe_down"
)

// TestE2E_ReleasePromote_GatedIntraProjectUpstream proves that when a changed
// node depends on a CHANGED intra-project upstream, the upstream builds into the
// candidate schema first (topologically gated) and the dependent validates
// against it; the release then promotes and the candidate schema is torn down.
//
// Both rel_probe_up and rel_probe_down live in service-1. The test posts a
// per-project release for service-1. The live release is seeded with every candidate
// node EXCEPT rel_probe_up and rel_probe_down. The derived changed set is
// therefore exactly {rel_probe_up, rel_probe_down} with the intra-project
// gating edge rel_probe_down → rel_probe_up.
func TestE2E_ReleasePromote_GatedIntraProjectUpstream(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)

	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	requireReleaseControllerHealthy(t, clients)

	releaseID := "e2e-rel-" + uuid.NewString()[:8]
	changedProject := "service-1"
	t.Logf("release_id=%s changed_project=%s", releaseID, changedProject)

	excluded := map[string]bool{
		probeUpUniqueID:   true,
		probeDownUniqueID: true,
	}
	allProjects := baselineProjects(t, ctx, clients)
	require.NotEmpty(t, allProjects,
		"no baseline manifests under s3://%s/tenants/default/projects/<project>/e2e-baseline/ — setup.sh must run first", e2eS3Bucket)

	changedImageTag := allProjects[changedProject].imageTag
	require.NotEmpty(t, changedImageTag,
		"image_tag missing for %s — setup.sh must seed the production pointers", changedProject)

	var prodNodes []map[string]string
	var upFound, downFound bool
	for svc, si := range allProjects {
		for _, n := range si.nodes {
			switch n.uniqueID {
			case probeUpUniqueID:
				upFound = true
			case probeDownUniqueID:
				downFound = true
			}
			if excluded[n.uniqueID] {
				continue
			}
			prodNodes = append(prodNodes, map[string]string{
				"unique_id":    n.uniqueID,
				"project":      svc,
				"content_hash": n.contentHash,
			})
		}
	}
	require.True(t, upFound,
		"rel_probe_up not found in any manifest — is the model in service-1 and the image rebuilt + manifests re-uploaded?")
	require.True(t, downFound,
		"rel_probe_down not found in any manifest — is the model in service-1 and the image rebuilt + manifests re-uploaded?")
	t.Logf("seeded the live release with %d nodes (rel_probe* chain excluded)", len(prodNodes))

	// Tap the streams before the release is posted: the trim loop removes
	// consumed entries, so the checks below read what the taps recorded.
	validationTap := startStreamTap(t, ctx, clients.redisClient, streams.ValidationRequestedV1)

	resetReleaseControllerQueue(t, ctx, clients)
	seedLiveRelease(t, ctx, clients, prodNodes)
	seedProductionPointers(t, ctx, clients, allProjects)

	postRelease(t, clients, changedProject, releaseID, changedImageTag, false)

	// The derived validation set must be exactly the intra-project chain, in
	// topological order (upstream first).
	assertValidationRequestedNodes(t, ctx, validationTap, releaseID,
		[]string{probeUpUniqueID, probeDownUniqueID})

	waitForReleasePromoted(t, ctx, clients, releaseID, 12*time.Minute)
	waitForTopologySwap(t, ctx, clients, releaseID, probeDownUniqueID, 2*time.Minute)
	assertCandidateSchemaDropped(t, ctx, clients, releaseID, 3*time.Minute)
	t.Log("✅ gated intra-project upstream validated, release promoted, topology swapped, candidate schema dropped")
}

// TestE2E_ReleasePromote_GatedCrossProjectUpstream proves self-contained
// validation: a changed node whose upstream lives in ANOTHER project and is NOT
// materialized in prod still validates, because the upstream is built into the
// candidate schema first (cross-project topological gating) and the dependent's
// {{ env_var('DBT_UPSTREAM_SCHEMA', target.schema) }} ref is redirected there
// via DBT_UPSTREAM_SCHEMA. The release then promotes and the candidate schema is
// torn down.
//
// xprobe_down lives in service-2, xprobe_up lives in service-3. The test posts
// a per-project release for service-2. Assembly attaches service-3's current
// baseline manifest (via the production pointers), so topology-controller sees xprobe_up
// as part of the candidate topology. The live release is seeded with every node
// EXCEPT the xprobe pair, so the derived changed set is exactly
// {xprobe_up, xprobe_down} with the cross-project gating edge
// xprobe_down -> xprobe_up.
func TestE2E_ReleasePromote_GatedCrossProjectUpstream(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)

	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	requireReleaseControllerHealthy(t, clients)

	releaseID := "e2e-rel-" + uuid.NewString()[:8]
	// xprobe_down is in service-2; posting a release for service-2 causes
	// assembly to attach service-3's manifest (which contains xprobe_up) from
	// the production pointers, exposing the cross-project gating edge.
	changedProject := "service-2"
	t.Logf("release_id=%s changed_project=%s", releaseID, changedProject)

	excluded := map[string]bool{
		xprobeUpUniqueID:   true,
		xprobeDownUniqueID: true,
	}
	allProjects := baselineProjects(t, ctx, clients)
	require.NotEmpty(t, allProjects,
		"no baseline manifests under s3://%s/tenants/default/projects/<project>/e2e-baseline/ — setup.sh must run first", e2eS3Bucket)

	changedImageTag := allProjects[changedProject].imageTag
	require.NotEmpty(t, changedImageTag,
		"image_tag missing for %s — setup.sh must seed the production pointers", changedProject)

	var prodNodes []map[string]string
	var upFound, downFound bool
	for svc, si := range allProjects {
		for _, n := range si.nodes {
			switch n.uniqueID {
			case xprobeUpUniqueID:
				upFound = true
			case xprobeDownUniqueID:
				downFound = true
			}
			if excluded[n.uniqueID] {
				continue
			}
			prodNodes = append(prodNodes, map[string]string{
				"unique_id":    n.uniqueID,
				"project":      svc,
				"content_hash": n.contentHash,
			})
		}
	}
	require.True(t, upFound,
		"xprobe_up not found in any manifest — is the model in service-3 and the image rebuilt + manifests re-uploaded?")
	require.True(t, downFound,
		"xprobe_down not found in any manifest — is the model in service-2 and the image rebuilt + manifests re-uploaded?")
	t.Logf("seeded the live release with %d nodes (xprobe pair excluded)", len(prodNodes))

	// Tap the streams before the release is posted: the trim loop removes
	// consumed entries, so the checks below read what the taps recorded.
	validationTap := startStreamTap(t, ctx, clients.redisClient, streams.ValidationRequestedV1)

	resetReleaseControllerQueue(t, ctx, clients)
	seedLiveRelease(t, ctx, clients, prodNodes)
	seedProductionPointers(t, ctx, clients, allProjects)

	postRelease(t, clients, changedProject, releaseID, changedImageTag, false)

	assertValidationRequestedNodes(t, ctx, validationTap, releaseID,
		[]string{xprobeUpUniqueID, xprobeDownUniqueID})

	waitForReleasePromoted(t, ctx, clients, releaseID, 12*time.Minute)
	waitForTopologySwap(t, ctx, clients, releaseID, xprobeDownUniqueID, 2*time.Minute)
	assertCandidateSchemaDropped(t, ctx, clients, releaseID, 3*time.Minute)
	t.Log("✅ gated CROSS-project upstream validated self-contained, promoted, candidate schema dropped")
}

// TestE2E_ReleasePromote_BootstrapSkipsValidation proves that a release posted
// with bootstrap=true promotes directly against an empty live release without
// dispatching any validation jobs. This covers the first-ever deploy scenario
// where there is no production baseline to diff against.
//
// Both the live release and the production pointers are cleared to simulate a fresh environment.
// A per-project bootstrap release is posted for service-1; it promotes immediately
// and swaps the Neo4j topology.
func TestE2E_ReleasePromote_BootstrapSkipsValidation(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)

	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	requireReleaseControllerHealthy(t, clients)

	releaseID := "e2e-boot-" + uuid.NewString()[:8]
	changedProject := "service-1"
	t.Logf("release_id=%s changed_project=%s", releaseID, changedProject)

	allProjects := baselineProjects(t, ctx, clients)
	require.NotEmpty(t, allProjects,
		"no baseline manifests under s3://%s/tenants/default/projects/<project>/e2e-baseline/ — setup.sh must run first", e2eS3Bucket)

	changedImageTag := allProjects[changedProject].imageTag
	require.NotEmpty(t, changedImageTag, "image_tag missing for %s", changedProject)

	// Empty the live release and the production pointers: a non-bootstrap release against an
	// empty baseline would treat every node as changed and could not promote.
	// A bootstrap release skips validation entirely.
	resetReleaseControllerQueue(t, ctx, clients)
	_, err := clients.releaseDB.ExecContext(ctx, "DELETE FROM live_release")
	require.NoError(t, err, "clear live_release")
	_, err = clients.releaseDB.ExecContext(ctx, "DELETE FROM production_pointers")
	require.NoError(t, err, "clear production_pointers")

	postRelease(t, clients, changedProject, releaseID, changedImageTag, true)

	// The bootstrap release must promote (no validation) and swap Neo4j topology.
	pollUntil(t, ctx, 5*time.Minute, 2*time.Second, func() (bool, error) {
		return neo4jScalarString(ctx, clients,
			`MATCH (m:Meta {tenant_id: 'default', key: 'current_release'}) RETURN m.release_id AS v`, nil) == releaseID, nil
	}, "timeout waiting for bootstrap release "+releaseID+" to promote + swap topology")

	// No validation Job is ever dispatched (bootstrap skips validation).
	assertNoValidationJobsDispatched(t, ctx, clients, releaseID)
	t.Log("✅ bootstrap release promoted without validation; topology swapped")
}

// TestE2E_ReleasePromote_PerProjectLeavesOthersIntact verifies the anti-amputation
// guarantee: promoting a release for ONE project must not retire the other projects'
// nodes from the Neo4j topology. A node a release does not carry stays in the graph as
// an inactive :Node, so presence alone proves nothing: after promotion the topology
// must contain active nodes from both the changed project and the unchanged projects.
//
// Each of the three projects gets its baseline production pointer; then a release is
// posted for service-1 only (using rel_probe as the changed node). After promotion
// the topology must still contain nodes that belong to service-2 and service-3.
func TestE2E_ReleasePromote_PerProjectLeavesOthersIntact(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)

	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	requireReleaseControllerHealthy(t, clients)

	releaseID := "e2e-rel-" + uuid.NewString()[:8]
	changedProject := "service-1"
	t.Logf("release_id=%s changed_project=%s", releaseID, changedProject)

	allProjects := baselineProjects(t, ctx, clients)
	require.NotEmpty(t, allProjects,
		"no baseline manifests under s3://%s/tenants/default/projects/<project>/e2e-baseline/ — setup.sh must run first", e2eS3Bucket)

	changedImageTag := allProjects[changedProject].imageTag
	require.NotEmpty(t, changedImageTag, "image_tag missing for %s", changedProject)

	// Collect the service-2 and service-3 node IDs we expect to stay active in the
	// Neo4j graph. dbt-test nodes are excluded: they are validation-only and
	// catalog keeps them out of the graph, so the graph-level anti-amputation
	// check cannot look for them. The live release keeping an unchanged test is covered by the
	// bind-check e2e. A dbt-test's manifest id is "test.<project>.<name>[.<hash>]";
	// a relation node's id is "<schema>.<table>".
	survivingProjects := []string{"service-2", "service-3"}
	var expectedSurvivingNodes []string
	for _, svc := range survivingProjects {
		for _, n := range allProjects[svc].nodes {
			if strings.HasPrefix(n.uniqueID, "test.") {
				continue
			}
			expectedSurvivingNodes = append(expectedSurvivingNodes, n.uniqueID)
		}
	}
	require.NotEmpty(t, expectedSurvivingNodes,
		"expected at least one service-2/3 node in baseline — setup.sh must have uploaded their manifests")

	// Seed the live release with ALL nodes except rel_probe (changed node for service-1).
	var prodNodes []map[string]string
	probeFound := false
	for svc, si := range allProjects {
		for _, n := range si.nodes {
			if n.uniqueID == probeUniqueID {
				probeFound = true
				continue
			}
			prodNodes = append(prodNodes, map[string]string{
				"unique_id":    n.uniqueID,
				"project":      svc,
				"content_hash": n.contentHash,
			})
		}
	}
	require.True(t, probeFound,
		"rel_probe not found in baseline — service-1 manifests must include it")

	// Tap the streams before the release is posted: the trim loop removes
	// consumed entries, so the checks below read what the taps recorded.
	validationTap := startStreamTap(t, ctx, clients.redisClient, streams.ValidationRequestedV1)

	resetReleaseControllerQueue(t, ctx, clients)
	seedLiveRelease(t, ctx, clients, prodNodes)
	seedProductionPointers(t, ctx, clients, allProjects)

	postRelease(t, clients, changedProject, releaseID, changedImageTag, false)

	// rel_probe is the only changed node — validate + promote.
	assertValidationRequestedNodes(t, ctx, validationTap, releaseID, []string{probeUniqueID})
	waitForReleasePromoted(t, ctx, clients, releaseID, 10*time.Minute)
	waitForTopologySwap(t, ctx, clients, releaseID, probeUniqueID, 2*time.Minute)
	// The promotion may plan promote-seed runs of service-1's seeds; the next
	// test must not find them active.
	waitForPromoteSeedRunsToEnd(t, ctx, clients, releaseID, promoteSeedRunWait)

	// Anti-amputation assertion: service-2 and service-3 nodes must still be
	// active in the Neo4j topology. A node the swap retired would still match by
	// its unique id, so the query requires active: true.
	session := clients.neo4jDriver.NewSession(ctx, neo4jdriver.SessionConfig{AccessMode: neo4jdriver.AccessModeRead})
	defer session.Close(ctx)
	for _, uid := range expectedSurvivingNodes {
		res, err := session.Run(ctx,
			`MATCH (t:Node {tenant_id: 'default', unique_id: $uid, active: true}) RETURN t.unique_id AS uid`,
			map[string]any{"uid": uid})
		require.NoError(t, err, "Neo4j query for node %s", uid)
		require.True(t, res.Next(ctx),
			"node %s from non-changed project must stay active after a service-1-only release (anti-amputation)", uid)
	}
	t.Logf("✅ per-project release for %s left %d service-2/3 nodes active in Neo4j",
		changedProject, len(expectedSurvivingNodes))
}

// requireReleaseControllerHealthy verifies the release-controller HTTP API is
// reachable before the test drives it.
func requireReleaseControllerHealthy(t *testing.T, clients *testClients) {
	t.Helper()
	resp, err := http.Get(clients.releaseBase + "/healthz")
	require.NoError(t, err, "release-controller /healthz unreachable at %s", clients.releaseBase)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode, "release-controller unhealthy")
}

// manifestNode is the minimal projection of a dbt manifest node needed to seed
// the live release: the change-detector identity (unique_id) and fingerprint.
type manifestNode struct {
	uniqueID    string
	contentHash string
}

// projectInfo bundles the parsed nodes and image tag for a single dbt project's
// baseline manifest, as uploaded by setup.sh.
type projectInfo struct {
	imageTag string
	nodes    []manifestNode
}

// canonicalManifestS3URI returns the full s3:// URI for a per-release manifest,
// mirroring the CanonicalManifestKey convention in release-controller: in the
// folder of the e2e tenant's projects.
func canonicalManifestS3URI(project, releaseID string) string {
	return fmt.Sprintf("s3://%s/%s", e2eS3Bucket, projectFileKey(project+"/"+releaseID+"/manifest.json"))
}

// baselineProjects loads every project's baseline manifest from S3 (written by
// setup.sh with --release-id e2e-baseline), with the compile-extras.json beside
// it when the baseline has one, and its current image tag from the
// project's production pointer, returning a map keyed by project name.
// The map is used to seed the live release's topology and the production pointers.
func baselineProjects(t *testing.T, ctx context.Context, clients *testClients) map[string]projectInfo {
	t.Helper()
	// Re-establish the per-project image pointers a prior release test may
	// have mutated, so readProjectImageTag below sees the full baseline.
	seedBaselineProductionPointers(t, ctx, clients)
	// Discover all projects by listing the folder of the e2e tenant's
	// projects, which accumulates every release's files across e2e runs, so a
	// single unpaginated call can silently miss the baseline manifests once
	// the folder crosses the 1000-key page size. Paginate fully.
	projects := map[string]projectInfo{}
	projectsFolder := projectFileKey("")
	paginator := s3.NewListObjectsV2Paginator(clients.s3Client, &s3.ListObjectsV2Input{
		Bucket: aws.String(e2eS3Bucket), Prefix: aws.String(projectsFolder),
	})
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		require.NoError(t, err, "list S3 objects for baseline discovery")
		for _, obj := range page.Contents {
			key := aws.ToString(obj.Key)
			// Match tenants/default/projects/<project>/e2e-baseline/manifest.json
			suffix := "/" + e2eBaselineReleaseID + "/manifest.json"
			if !strings.HasSuffix(key, suffix) {
				continue
			}
			project := strings.TrimSuffix(strings.TrimPrefix(key, projectsFolder), suffix)
			if strings.Contains(project, "/") {
				continue // skip keys with extra path segments
			}
			extras := getS3ObjectIfPresent(t, ctx, clients, baselineExtrasKey(project))
			nodes := parseManifestNodes(t, ctx, project, getS3Object(t, ctx, clients, key), extras)
			imageTag := readProjectImageTag(t, ctx, clients, project)
			projects[project] = projectInfo{imageTag: imageTag, nodes: nodes}
		}
	}
	stamper := workerStamper(t, ctx)
	for project := range projects {
		stampBaselineCompiledSQL(t, ctx, clients, stamper, project)
	}
	return projects
}

// readProjectImageTag resolves a dbt project's image tag from the
// project's production pointer in release-controller (DB continuo_release) — the
// production source of truth for each project's current image. setup.sh /
// provision-k8s-test-env.sh seed one production pointer per project with the real
// content-addressed tag the kind dbt images are loaded under. execution-controller
// composes the dbt job image as service-<n>@<image_digest>, by the digest
// .image-digests records for this tag (readProjectImage), so this tag must
// match the pushed image exactly.
func readProjectImageTag(t *testing.T, ctx context.Context, clients *testClients, project string) string {
	t.Helper()
	var tag string
	err := clients.releaseDB.QueryRowContext(ctx,
		`SELECT image_tag FROM production_pointers WHERE project_name = $1`, project).Scan(&tag)
	require.NoError(t, err,
		"read production_pointers.image_tag for %s — setup.sh must seed the production pointers before e2e", project)
	require.NotEmpty(t, tag,
		"production_pointers.image_tag is empty for %s — setup.sh seeded an empty tag", project)
	return tag
}

// getS3Object downloads an object body from the e2e bucket, opened when it
// sits in a tenant's sealed folder (openTenantFile).
func getS3Object(t *testing.T, ctx context.Context, clients *testClients, key string) []byte {
	t.Helper()
	resp, err := clients.s3Client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(e2eS3Bucket),
		Key:    aws.String(key),
	})
	require.NoError(t, err, "get S3 object %s", key)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err, "read S3 object %s", key)
	return openTenantFile(t, key, body)
}

// getS3ObjectIfPresent downloads an object body from the e2e bucket, opened
// when it sits in a tenant's sealed folder, or returns nil when the bucket
// holds no object at key.
func getS3ObjectIfPresent(t *testing.T, ctx context.Context, clients *testClients, key string) []byte {
	t.Helper()
	resp, err := clients.s3Client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(e2eS3Bucket),
		Key:    aws.String(key),
	})
	var noSuchKey *s3types.NoSuchKey
	if errors.As(err, &noSuchKey) {
		return nil
	}
	require.NoError(t, err, "get S3 object %s", key)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err, "read S3 object %s", key)
	return openTenantFile(t, key, body)
}

// baselineExtrasKey is the key of a project's baseline compile-extras.json.
func baselineExtrasKey(project string) string {
	return projectFileKey(project + "/" + e2eBaselineReleaseID + "/compile-extras.json")
}

// copyBaselineExtras copies a project's baseline compile-extras.json beside
// the manifest a test writes under releaseID, when the baseline has one, so
// topology-controller reads that manifest with the same seed hashes it reads
// the baseline with. The copy is deleted when the test ends.
func copyBaselineExtras(t *testing.T, ctx context.Context, clients *testClients, project, releaseID string) {
	t.Helper()
	extras := getS3ObjectIfPresent(t, ctx, clients, baselineExtrasKey(project))
	if extras == nil {
		return
	}
	key := projectFileKey(project + "/" + releaseID + "/compile-extras.json")
	putS3Object(t, ctx, clients, key, extras)
	t.Cleanup(func() {
		_, err := clients.s3Client.DeleteObject(context.Background(), &s3.DeleteObjectInput{
			Bucket: aws.String(e2eS3Bucket),
			Key:    aws.String(key),
		})
		if err != nil {
			t.Logf("delete copied compile extras s3://%s/%s: %v", e2eS3Bucket, key, err)
		}
	})
}

// parseManifestNodes returns one manifestNode per node topology-controller's
// parser yields from project's dbt manifest and its compile extras (nil when
// the compile wrote none), with the unique_id and content_hash the live parser
// gives it (see contentHashesOf), sorted by unique_id. Seeding the live release
// with these makes a node the release leaves unchanged read as unchanged.
func parseManifestNodes(t *testing.T, ctx context.Context, project string, manifest, extras []byte) []manifestNode {
	t.Helper()
	hashes := contentHashesOf(t, ctx, project, manifest, extras)
	nodes := make([]manifestNode, 0, len(hashes))
	for uniqueID, contentHash := range hashes {
		nodes = append(nodes, manifestNode{uniqueID: uniqueID, contentHash: contentHash})
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].uniqueID < nodes[j].uniqueID })
	return nodes
}

// resetReleaseControllerQueue clears any release left mid-flight by a prior run
// (which would block AdvanceQueue) and any unpublished outbox rows that would
// otherwise re-fire events for now-deleted releases.
func resetReleaseControllerQueue(t *testing.T, ctx context.Context, clients *testClients) {
	t.Helper()
	_, err := clients.releaseDB.ExecContext(ctx,
		`DELETE FROM release_checks WHERE status IN ('received','compiling','parsing','checking_tables','seed_building','validating')`)
	require.NoError(t, err, "reset releases queue")
	_, err = clients.releaseDB.ExecContext(ctx,
		`DELETE FROM release_controller_outbox WHERE status = 'pending'`)
	require.NoError(t, err, "reset release outbox")
}

// seedLiveRelease points the live release at a fresh topology artifact holding
// nodes. The change detector reads unique_id and content_hash, and the
// activation guard reads project_name (every project of the live release
// must carry a production pointer or be the release's changed project), so
// each node map must carry unique_id, content_hash, and project. The seed
// reload rules read a seed's declared columns, so a node map may also carry
// seed_columns (a JSON array of {"name","type"}), seed_columns_hash,
// materialized and full_refresh ("true" or "false"), which are copied when
// present; other node fields stay empty.
// Each call writes under its own release id, so a prior promoted release never
// lingers across reused-stack runs. The live release's promotion seq is left
// alone: seeding announces nothing.
func seedLiveRelease(t *testing.T, ctx context.Context, clients *testClients, nodes []map[string]string) {
	t.Helper()
	releaseID := "e2e-prod-" + uuid.NewString()[:8]
	artifactNodes := make([]topologyartifact.Node, 0, len(nodes))
	for _, n := range nodes {
		require.NotEmpty(t, n["project"], "live release node %s must identify its project", n["unique_id"])
		node := topologyartifact.Node{
			UniqueID:          n["unique_id"],
			ProjectName:       n["project"],
			ContentHash:       n["content_hash"],
			UpstreamUniqueIDs: []string{},
			SeedColumnsHash:   n["seed_columns_hash"],
			Materialized:      n["materialized"],
		}
		if raw, ok := n["seed_columns"]; ok {
			require.NoError(t, json.Unmarshal([]byte(raw), &node.SeedColumns),
				"live release node %s: seed_columns must be a JSON array of columns", n["unique_id"])
		}
		if raw, ok := n["full_refresh"]; ok {
			fullRefresh, err := strconv.ParseBool(raw)
			require.NoError(t, err, "live release node %s: full_refresh must be true or false", n["unique_id"])
			node.FullRefresh = &fullRefresh
		}
		artifactNodes = append(artifactNodes, node)
	}
	gz, sha, err := topologyartifact.Encode(topologyartifact.Document{
		SchemaVersion: topologyartifact.SchemaVersion,
		TenantID:      events.DefaultTenantID,
		ReleaseID:     releaseID,
		Nodes:         artifactNodes,
	})
	require.NoError(t, err, "encode the live release's artifact")
	key := topologyartifact.Key(events.DefaultTenantID, releaseID)
	putS3Object(t, ctx, clients, key, gz)
	_, err = clients.releaseDB.ExecContext(ctx,
		`INSERT INTO live_release (id, release_id, topology_uri, topology_sha256, node_count, updated_at)
		 VALUES (1, $1, $2, $3, $4, now())
		 ON CONFLICT (id) DO UPDATE SET
		   release_id = EXCLUDED.release_id,
		   topology_uri = EXCLUDED.topology_uri,
		   topology_sha256 = EXCLUDED.topology_sha256,
		   node_count = EXCLUDED.node_count,
		   updated_at = EXCLUDED.updated_at`,
		releaseID, "s3://"+e2eS3Bucket+"/"+key, sha, len(artifactNodes))
	require.NoError(t, err, "seed the live release")
}

// seedProductionPointers seeds the baseline manifest key and image tag for every
// project. Assembly replaces the changed project's pointer with its candidate;
// a fix's release check editing another project still needs that baseline pointer to
// cover every project live in the live release at activation.
func seedProductionPointers(t *testing.T, ctx context.Context, clients *testClients, allProjects map[string]projectInfo) {
	t.Helper()
	for svc, si := range allProjects {
		s3URI := canonicalManifestS3URI(svc, e2eBaselineReleaseID)
		_, err := clients.releaseDB.ExecContext(ctx,
			`INSERT INTO production_pointers (project_name, release_id, manifest_s3_key, image_tag, image_digest, manifest_kind, updated_at)
			 VALUES ($1, $2, $3, $4, $5, 'dbt', now())
			 ON CONFLICT (project_name) DO UPDATE SET
			   release_id = EXCLUDED.release_id,
			   manifest_s3_key = EXCLUDED.manifest_s3_key,
			   image_tag = EXCLUDED.image_tag,
			   image_digest = EXCLUDED.image_digest,
			   manifest_kind = EXCLUDED.manifest_kind,
			   updated_at = EXCLUDED.updated_at`,
			svc, e2eBaselineReleaseID, s3URI, si.imageTag, recordedJobImage(t, svc+":"+si.imageTag).Digest())
		require.NoError(t, err, "seed the production pointer of %s", svc)
	}
}

// postRelease submits a dbt release through the public API as the CI pipeline
// of the dbt fixture repository, with the digest the local registry recorded
// for the project's image beside its tag, so every Job of the release runs the
// image by digest. A release without a digest is refused, so the image must be
// one scripts/lib/registry.sh pushed and recorded. When bootstrap is true the
// release promotes without validation, covering the first-ever deploy
// scenario.
func postRelease(t *testing.T, clients *testClients, project, releaseID, imageTag string, bootstrap bool) {
	t.Helper()
	token := mintCIToken(t, e2eDbtRepositoryID, "carolsimone/continuo-demo", imageTag)
	release := map[string]any{
		"project":      project,
		"release_id":   releaseID,
		"image_tag":    imageTag,
		"image_digest": recordedJobImage(t, project+":"+imageTag).Digest(),
		"bootstrap":    bootstrap,
	}
	status, body := submitPublicRelease(t, clients, token, release)
	require.Equal(t, http.StatusAccepted, status, "POST /api/v1/releases: expected 202, got %d: %v", status, body)
	t.Logf("POST /api/v1/releases accepted: %v", body)
}

// assertValidationRequestedNodes waits for the validation.requested:v1 message
// for releaseID and asserts its node_ids_in_order matches the expected set.
// This proves the changed-node derivation produced exactly the intended scope.
func assertValidationRequestedNodes(t *testing.T, ctx context.Context, validationTap *streamTap, releaseID string, want []string) {
	t.Helper()
	assertValidationRequestedNodesWithin(t, ctx, validationTap, releaseID, want, 8*time.Minute)
}

// assertValidationRequestedNodesWithin is assertValidationRequestedNodes with
// the ceiling of its wait given.
func assertValidationRequestedNodesWithin(t *testing.T, ctx context.Context, validationTap *streamTap, releaseID string, want []string, timeout time.Duration) {
	t.Helper()
	var got []string
	var tenantID string
	pollUntil(t, ctx, timeout, 1*time.Second, func() (bool, error) {
		msgs := validationTap.Entries()
		for _, msg := range msgs {
			payload, _ := msg.Values["payload"].(string)
			if payload == "" {
				continue
			}
			var p struct {
				ReleaseID      string   `json:"release_id"`
				NodeIDsInOrder []string `json:"node_ids_in_order"`
			}
			if json.Unmarshal([]byte(payload), &p) != nil || p.ReleaseID != releaseID {
				continue
			}
			got = p.NodeIDsInOrder
			tenantID, _ = msg.Values["tenant_id"].(string)
			return true, nil
		}
		return false, nil
	}, fmt.Sprintf("timeout waiting for validation.requested:v1 for release %s", releaseID))
	require.ElementsMatch(t, want, got,
		"validation set must be exactly the derived changed node(s)")
	require.Equal(t, events.DefaultTenantID, tenantID,
		"the validation request names in its envelope the tenant the leg runs for")
}

// waitForReleasePromoted polls GET /releases/{id} until the release reaches
// "promoted". A "rejected" status fails immediately with the recorded reason.
func waitForReleasePromoted(t *testing.T, ctx context.Context, clients *testClients, releaseID string, timeout time.Duration) {
	t.Helper()
	pollUntil(t, ctx, timeout, 2*time.Second, func() (bool, error) {
		resp, err := http.Get(fmt.Sprintf("%s/releases/%s", clients.releaseBase, releaseID))
		if err != nil {
			return false, nil
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return false, nil
		}
		body, _ := io.ReadAll(resp.Body)
		var r struct {
			Status         string   `json:"status"`
			RejectReason   string   `json:"reject_reason"`
			RejectDetail   string   `json:"reject_detail"`
			FailingNodes   []string `json:"failing_nodes"`
			PerNodeResults []struct {
				Stage  string `json:"stage"`
				NodeID string `json:"node_id"`
				Status string `json:"status"`
				Detail string `json:"detail"`
			} `json:"per_node_results"`
		}
		if json.Unmarshal(body, &r) != nil {
			return false, nil
		}
		switch r.Status {
		case "promoted":
			return true, nil
		case "rejected":
			// Each node that did not pass, with what its Job said, so a
			// rejection names its cause in the test's log.
			for _, n := range r.PerNodeResults {
				if n.Status != "ok" {
					t.Logf("  %s %s: %s %s", n.Stage, n.NodeID, n.Status, n.Detail)
				}
			}
			t.Fatalf("release %s rejected: reason=%q detail=%q failing_nodes=%v", releaseID, r.RejectReason, r.RejectDetail, r.FailingNodes)
		}
		return false, nil
	}, fmt.Sprintf("timeout waiting for release %s to reach promoted", releaseID))
}

// waitForTopologySwap polls Neo4j until catalog has applied the
// release.promoted:v1 swap: the default tenant's :Meta points at releaseID and the
// promoted node is active and stamped with the new release_id. The swap is
// asynchronous relative to the release reaching "promoted", so this must poll.
func waitForTopologySwap(t *testing.T, ctx context.Context, clients *testClients, releaseID, uniqueID string, timeout time.Duration) {
	t.Helper()
	var lastMeta, lastNodeRel string
	var lastActive bool
	pollUntil(t, ctx, timeout, 1*time.Second, func() (bool, error) {
		lastMeta = neo4jScalarString(ctx, clients,
			`MATCH (m:Meta {tenant_id: 'default', key: 'current_release'}) RETURN m.release_id AS v`, nil)
		if lastMeta != releaseID {
			return false, nil
		}
		session := clients.neo4jDriver.NewSession(ctx, neo4jdriver.SessionConfig{AccessMode: neo4jdriver.AccessModeRead})
		defer session.Close(ctx)
		res, err := session.Run(ctx,
			`MATCH (t:Node {tenant_id: 'default', unique_id: $uid})
			 RETURN COALESCE(t.active, false) AS active, COALESCE(t.release_id, "") AS release_id`,
			map[string]any{"uid": uniqueID})
		if err != nil || !res.Next(ctx) {
			return false, nil
		}
		rec := res.Record()
		a, _ := rec.Get("active")
		r, _ := rec.Get("release_id")
		lastActive, _ = a.(bool)
		lastNodeRel, _ = r.(string)
		return lastActive && lastNodeRel == releaseID, nil
	}, fmt.Sprintf("timeout waiting for Neo4j topology swap to release %s "+
		"(:Meta=%q, node %s active=%v release_id=%q)", releaseID, lastMeta, uniqueID, lastActive, lastNodeRel))
}

// assertCandidateSchemaDropped polls the dbt warehouse until the release's
// _candidate_<sanitized releaseID> schema is absent from
// information_schema.schemata. On the validation.result:v1 terminal
// (kind=complete) execution-controller schedules a one-shot engine-image drop_schema
// Job (it does not connect to the warehouse itself), so the drop is
// asynchronous and this must poll. The schema name is computed with the same
// sanitization release-controller applies (non-[A-Za-z0-9_] → _).
func assertCandidateSchemaDropped(t *testing.T, ctx context.Context, clients *testClients, releaseID string, timeout time.Duration) {
	t.Helper()
	schema := "_candidate_" + sanitizeReleaseSchemaSuffix(releaseID)
	pollUntil(t, ctx, timeout, 2*time.Second, func() (bool, error) {
		var n int
		err := clients.dbtDB.GetContext(ctx, &n,
			`SELECT count(*) FROM information_schema.schemata WHERE schema_name = $1`, schema)
		if err != nil {
			return false, nil
		}
		return n == 0, nil
	}, fmt.Sprintf("timeout waiting for candidate schema %q to be dropped from the dbt warehouse", schema))
	t.Logf("✅ candidate schema %q dropped", schema)
}

// assertNoValidationJobsDispatched confirms no mode=validation K8s Job was ever
// created for releaseID. A release that skips validation never emits
// validation.requested:v1, so execution-controller never dispatches a job. A short
// grace window absorbs any in-flight dispatch race before the final assertion.
func assertNoValidationJobsDispatched(t *testing.T, ctx context.Context, clients *testClients, releaseID string) {
	t.Helper()
	selector := fmt.Sprintf("mode=validation,release-id=%s", releaseID)
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		jobs, err := getK8sJobs(ctx, selector)
		require.NoError(t, err, "list validation jobs for release %s", releaseID)
		require.Empty(t, jobs.Items,
			"expected no validation jobs for release %s, found %d", releaseID, len(jobs.Items))
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
	t.Logf("✅ no validation jobs dispatched for release %s", releaseID)
}

// sanitizeReleaseSchemaSuffix mirrors release-controller's sanitizeSchemaSuffix:
// every character that is not [A-Za-z0-9_] becomes _. Kept local to the e2e
// package so the test computes the candidate schema name independently of the
// service-internal helper.
func sanitizeReleaseSchemaSuffix(s string) string {
	return releaseSchemaSuffixRe.ReplaceAllString(s, "_")
}

var releaseSchemaSuffixRe = regexp.MustCompile(`[^a-zA-Z0-9_]`)

// assertReleaseHistoryAndPerNodeLog verifies the read surfaces the Releases tab
// depends on: the promoted release appears in the paginated history list, and
// its detail carries the per-node validation result of the node, which
// succeeded, with no dbt log URI: continuo keeps the log of a failed attempt
// only, and a succeeded attempt's log lies in the customer's bucket alone.
// The result names the node's attempt, by which the node's log opens through
// the ui: the worker reads it from the bucket.
func assertReleaseHistoryAndPerNodeLog(t *testing.T, ctx context.Context, clients *testClients, releaseID, nodeID string) {
	t.Helper()

	// 1. History list includes this release with status=promoted.
	listResp, err := http.Get(clients.releaseBase + "/releases?status=promoted&limit=50")
	require.NoError(t, err, "GET /releases history list")
	defer listResp.Body.Close()
	require.Equal(t, http.StatusOK, listResp.StatusCode)
	var list struct {
		Releases []struct {
			ReleaseID string `json:"release_id"`
			Status    string `json:"status"`
			NodeCount int    `json:"node_count"`
		} `json:"releases"`
		NextCursor string `json:"next_cursor"`
	}
	require.NoError(t, json.NewDecoder(listResp.Body).Decode(&list))
	var listed bool
	for _, r := range list.Releases {
		if r.ReleaseID == releaseID {
			listed = true
			require.Equal(t, "promoted", r.Status, "history row status for %s", releaseID)
		}
	}
	require.True(t, listed, "release %s must appear in GET /releases history", releaseID)

	// 2. Detail carries the per-node result of the validated node.
	detailResp, err := http.Get(fmt.Sprintf("%s/releases/%s", clients.releaseBase, releaseID))
	require.NoError(t, err, "GET /releases/{id}")
	defer detailResp.Body.Close()
	require.Equal(t, http.StatusOK, detailResp.StatusCode)
	var detail struct {
		PerNodeResults []struct {
			NodeID    string `json:"node_id"`
			Status    string `json:"status"`
			DBTLogURI string `json:"dbt_log_uri"`
			AttemptID string `json:"attempt_id"`
		} `json:"per_node_results"`
	}
	require.NoError(t, json.NewDecoder(detailResp.Body).Decode(&detail))
	require.NotEmpty(t, detail.PerNodeResults, "release %s detail must carry per-node results", releaseID)

	attemptID := ""
	for _, n := range detail.PerNodeResults {
		if n.NodeID == nodeID {
			attemptID = n.AttemptID
			require.Equal(t, "ok", n.Status, "validated node %s status", nodeID)
			require.Empty(t, n.DBTLogURI, "continuo keeps no log of the succeeded node %s", nodeID)
		}
	}
	require.NotEmpty(t, attemptID, "release %s detail must name the attempt of %s, whose log the customer's bucket holds", releaseID, nodeID)

	// 3. The node's log opens through the ui, as the release page's log cell
	//    opens it: the worker reads it from the customer's bucket.
	var location string
	require.NoError(t, clients.executionDB.QueryRowContext(ctx,
		`SELECT coalesce(facts ->> 'customer_log', '') FROM deployments WHERE id = $1`, attemptID).Scan(&location))
	require.NotEmpty(t, location, "the attempt of %s names its log in the customer's bucket", nodeID)
	status, body := getUILog(t, ctx, clients, "/api/attempts/"+attemptID+"/log")
	require.Equal(t, http.StatusOK, status, body)
	require.Equal(t, bucketText(t, ctx, clients, location), strings.TrimSpace(body), "the log read through the worker is the bucket's copy")
	t.Logf("✅ release history + per-node result surfaced, and the log of %s opened through the worker", nodeID)
}

// neo4jScalarString runs a query expected to return a single string column `v`
// and returns it (empty string if no row).
func neo4jScalarString(ctx context.Context, clients *testClients, cypher string, params map[string]any) string {
	session := clients.neo4jDriver.NewSession(ctx, neo4jdriver.SessionConfig{AccessMode: neo4jdriver.AccessModeRead})
	defer session.Close(ctx)
	res, err := session.Run(ctx, cypher, params)
	if err != nil || !res.Next(ctx) {
		return ""
	}
	v, _ := res.Record().Get("v")
	s, _ := v.(string)
	return s
}

// neo4jScalarInt runs a query expected to return a single integer column `v`
// and returns it (0 if no row) — the int twin of neo4jScalarString.
func neo4jScalarInt(ctx context.Context, clients *testClients, cypher string, params map[string]any) int64 {
	session := clients.neo4jDriver.NewSession(ctx, neo4jdriver.SessionConfig{AccessMode: neo4jdriver.AccessModeRead})
	defer session.Close(ctx)
	res, err := session.Run(ctx, cypher, params)
	if err != nil || !res.Next(ctx) {
		return 0
	}
	v, _ := res.Record().Get("v")
	n, _ := v.(int64)
	return n
}

// waitForNodeVersion polls Neo4j until the version-ingestion consumer has
// recorded the promoted code for uniqueID, then returns the current version's
// content_hash. That consumer group trails the topology swap by design — it
// fetches the release's code bundle from S3 first — so this must poll rather
// than read once.
func waitForNodeVersion(t *testing.T, ctx context.Context, clients *testClients, uniqueID string, timeout time.Duration) string {
	t.Helper()
	var hash string
	pollUntil(t, ctx, timeout, 1*time.Second, func() (bool, error) {
		hash = neo4jScalarString(ctx, clients,
			`MATCH (:Node {tenant_id: 'default', unique_id: $uid})-[:CURRENT]->(v:NodeVersion {tenant_id: 'default'})
			 RETURN v.content_hash AS v`,
			map[string]any{"uid": uniqueID})
		return hash != "", nil
	}, fmt.Sprintf("timeout waiting for a :CURRENT :NodeVersion on %s "+
		"(last content_hash=%q)", uniqueID, hash))
	return hash
}
