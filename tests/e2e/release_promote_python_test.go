package e2e

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"os/exec"
	"path"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/streams"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

const (
	pyE2EProject       = "svc-py-e2e"
	pyProbeUniqueID    = "e2e_schema.py_probe"
	pyBadShapeUniqueID = "e2e_schema.py_bad_shape"
	pyCsvUniqueID      = "e2e_schema.py_csv"
	pyAPIUniqueID      = "e2e_schema.py_api"

	// pyAPISecret is the continuo-api-* Secret the py_api node's contract
	// names in secretRef. The run subtests create and delete it themselves in
	// the namespace the e2e Jobs run in, so its presence is under test control.
	pyAPISecret = "continuo-api-probe"

	// pyAPIMemoryLimit is the memory limit WORKER_PROJECT_JOB_SIZES of
	// k8s/worker-deployment.yaml gives the python-api Jobs of pyE2EProject, and
	// pyAPIHoldMiB how many MiB the py_api script takes: more than that limit, and
	// less than twice the limit with the harness beside it.
	pyAPIMemoryLimit = "512Mi"
	pyAPIHoldMiB     = "640"

	// pyCsvSourceKey is the S3 key the py_csv node's contract points at
	// (s3://<e2eS3Bucket>/pyCsvSourceKey). Seeded from pyCsvFixtureData before
	// the release posts, so both the validation runner's header-only fetch and
	// the run harness's full fetch resolve against real content.
	pyCsvSourceKey = "fixtures/orders.csv"
)

// pyFixtureRoot is the py-probe fixture's directory inside pyFixtureRepo: the
// repository root its contracts name their scripts from.
const pyFixtureRoot = "fixtures/py-probe"

// pyFixtureRepo holds the fixture's ODCS contracts and scripts, embedded from
// the same files the fixture image's Dockerfile COPYs, so the bundle this test
// uploads and the contracts the container runs cannot drift. Embedding rather
// than reading from disk also frees the test from assuming where the
// repository is mounted.
//
//go:embed fixtures/py-probe/contracts fixtures/py-probe/scripts
var pyFixtureRepo embed.FS

// pyCsvFixtureData is the csv object the py_csv node's contract names — it is
// never baked into the fixture image (only contracts/ and scripts/ are), so
// the test itself seeds it into S3 before posting the release.
//
//go:embed fixtures/py-probe/data/orders.csv
var pyCsvFixtureData []byte

const (
	// odcsBundleName is the object a Python project's CI uploads for a
	// release, at <project>/<release_id>/odcs-bundle.json.
	odcsBundleName = "odcs-bundle.json"
	// pyBundleRuntime and pyBundleContracts are the producer versions a
	// hand-built bundle names: continuo-python-runtime 0.26.0, the runtime the
	// fixture image is built on, and the continuo-contracts 0.6.0 it carries.
	pyBundleRuntime   = "0.26.0"
	pyBundleContracts = "0.6.0"
)

// odcsBundle is the document a Python project's CI uploads, as
// `continuo-runtime pack` writes it.
type odcsBundle struct {
	BundleVersion int               `json:"bundle_version"`
	Project       string            `json:"project"`
	Producer      map[string]string `json:"producer"`
	ImagePackages map[string]string `json:"image_packages"`
	Nodes         []odcsBundleNode  `json:"nodes"`
}

// odcsBundleNode is one contract of a bundle: its path in the repository, its
// text as written, and the two hash parts the producer computes from the
// repository's files.
type odcsBundleNode struct {
	Path           string `json:"path"`
	Text           string `json:"text"`
	SourceHash     string `json:"source_hash"`
	SharedCodeHash string `json:"shared_code_hash"`
}

// odcsContracts returns the text of every contract file in the contracts/
// folder under root in repo, keyed by its path relative to root, the path a
// bundle names it by.
func odcsContracts(t *testing.T, repo fs.FS, root string) map[string]string {
	t.Helper()
	paths, err := fs.Glob(repo, path.Join(root, "contracts", "*.odcs.yaml"))
	require.NoError(t, err)
	require.NotEmpty(t, paths, "%s/contracts holds no .odcs.yaml file", root)
	contracts := make(map[string]string, len(paths))
	for _, p := range paths {
		text, err := fs.ReadFile(repo, p)
		require.NoError(t, err, "read %s", p)
		contracts[strings.TrimPrefix(p, root+"/")] = string(text)
	}
	return contracts
}

// buildODCSBundle builds the odcs-bundle.json of project from contracts (path
// relative to root → text as written), the bundle `continuo-runtime pack`
// writes for the same files, without running the runtime's checks: a test
// that releases a contract the runtime refuses builds its bundle here.
//
// A node's source_hash is the sha256 of the script its contract names, read
// from root in repo, or of its csvSource uri for a python-csv node, as the
// runtime computes it, so the hash a release stores is the one the fixture
// image's harness recomputes at run time. shared_code_hash is empty: no
// fixture script imports code of its repository or declares an asset.
// topology-controller computes the third part, the config hash, from the
// contract itself.
func buildODCSBundle(t *testing.T, repo fs.FS, root, project string, imagePackages map[string]string, contracts map[string]string) []byte {
	t.Helper()
	nodes := make([]odcsBundleNode, 0, len(contracts))
	for p, text := range contracts {
		props := continuoProperties(t, p, text)
		script, _ := props["script"].(string)
		csvSource, _ := props["csvSource"].(string)
		var sourceHash string
		switch {
		case script != "":
			body, err := fs.ReadFile(repo, path.Join(root, script))
			require.NoError(t, err, "read the script %s that %s names", script, p)
			sourceHash = sha256Hex(string(body))
		case csvSource != "":
			sourceHash = sha256Hex(csvSource)
		default:
			require.Failf(t, "contract names no source", "%s names neither a script nor a csvSource", p)
		}
		nodes = append(nodes, odcsBundleNode{Path: p, Text: text, SourceHash: sourceHash})
	}
	return encodeODCSBundle(t, project, imagePackages, nodes)
}

// continuoProperties returns the continuo custom properties the ODCS contract
// text at contractPath declares, by property name.
func continuoProperties(t *testing.T, contractPath, text string) map[string]any {
	t.Helper()
	var doc struct {
		CustomProperties []struct {
			Vendor   string `yaml:"vendor"`
			Property string `yaml:"property"`
			Value    any    `yaml:"value"`
		} `yaml:"customProperties"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(text), &doc), "parse the contract %s", contractPath)
	props := map[string]any{}
	for _, prop := range doc.CustomProperties {
		if prop.Vendor == "continuo" {
			props[prop.Property] = prop.Value
		}
	}
	return props
}

// encodeODCSBundle writes the bundle of project holding nodes, in path order,
// with the producer versions of a bundle runtime 0.19.0 packs.
func encodeODCSBundle(t *testing.T, project string, imagePackages map[string]string, nodes []odcsBundleNode) []byte {
	t.Helper()
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].Path < nodes[j].Path })
	raw, err := json.Marshal(odcsBundle{
		BundleVersion: 1,
		Project:       project,
		Producer:      map[string]string{"continuo_python_runtime": pyBundleRuntime, "continuo_contracts": pyBundleContracts},
		ImagePackages: imagePackages,
		Nodes:         nodes,
	})
	require.NoError(t, err, "encode the bundle of %s", project)
	return raw
}

// imagePackages returns the package list image carries, as the image's own
// `continuo-runtime packages` prints it: the list `continuo-runtime pack
// --image <image>` records in a bundle.
func imagePackages(t *testing.T, ctx context.Context, image string) map[string]string {
	t.Helper()
	cmd := exec.CommandContext(ctx, "docker", "run", "--rm", "--entrypoint", "continuo-runtime", image, "packages") //nolint:gosec // fixed arguments; the image is one setup recorded in .image-digests
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	require.NoError(t, cmd.Run(), "continuo-runtime packages in %s (rebuild it with scripts/setup.sh): %s", image, stderr.String())
	var packages map[string]string
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &packages), "continuo-runtime packages in %s printed %s", image, stdout.String())
	require.NotEmpty(t, packages, "continuo-runtime packages in %s printed no package", image)
	return packages
}

// pyFixtureBundle is the odcs-bundle.json of the python e2e project, built
// from the fixture image's own contract files with contracts' text replaced
// where the caller names a path, and the package list of the fixture image.
func pyFixtureBundle(t *testing.T, ctx context.Context, replace map[string]string) []byte {
	t.Helper()
	contracts := odcsContracts(t, pyFixtureRepo, pyFixtureRoot)
	for p, text := range replace {
		require.Contains(t, contracts, p, "the fixture has no contract %s to replace", p)
		contracts[p] = text
	}
	return buildODCSBundle(t, pyFixtureRepo, pyFixtureRoot, pyE2EProject, imagePackages(t, ctx, pyFixtureImage(t)), contracts)
}

// TestE2E_ReleasePromote_PythonContractSkipsCompileAndPromotes proves the
// python release path end to end: a Python release skips the compile
// leg, reads every ODCS contract of its bundle, validates every node —
// including a python-csv node in the same mixed topology — via a real
// build_from_columns Job against the published runner image, promotes, swaps
// the Neo4j topology, and records the python kind and the bundle pointer
// in the project's production pointer.
func TestE2E_ReleasePromote_PythonContractSkipsCompileAndPromotes(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)

	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	requireReleaseControllerHealthy(t, clients)

	// Tap the streams before the release is posted: the trim loop removes
	// consumed entries, so the checks below read what the taps recorded.
	validationTap := startStreamTap(t, ctx, clients.redisClient, streams.ValidationRequestedV1)
	compileTap := startStreamTap(t, ctx, clients.redisClient, streams.CompileRequestedV1)

	releaseID, cleanup := promotePythonFixtureRelease(t, ctx, clients, validationTap, defaultPythonReleaseBudget)
	defer cleanup()

	// Skip-compile threading: the validation request names exactly the python
	// nodes, routed to build_from_columns with a .json spec URI, and no
	// compile.requested was ever emitted for this release. The csv node takes
	// the identical validation_op — its spec carries csv_source instead of a
	// script, and the runner's header check against the real minio
	// object (seeded above) must have passed for the release to promote at
	// all, which waitForReleasePromoted inside promotePythonFixtureRelease
	// already proved.
	assertValidationNodeOp(t, ctx, validationTap, releaseID, pyProbeUniqueID, model.ValidationOpBuildFromColumns, ".json")
	assertValidationNodeOp(t, ctx, validationTap, releaseID, pyCsvUniqueID, model.ValidationOpBuildFromColumns, ".json")
	assertValidationNodeOp(t, ctx, validationTap, releaseID, pyAPIUniqueID, model.ValidationOpBuildFromColumns, ".json")
	assertNoCompileRequested(t, compileTap, releaseID)

	// The promoted pointer records the python kind and the bundle.
	var kind, s3Key string
	require.NoError(t, clients.releaseDB.QueryRowContext(ctx,
		`SELECT manifest_kind, manifest_s3_key FROM production_pointers WHERE project_name = $1`,
		pyE2EProject).Scan(&kind, &s3Key))
	assert.Equal(t, "python", kind)
	assert.True(t, strings.HasSuffix(s3Key, "/"+odcsBundleName),
		"pointer must be the project's bundle, got %s", s3Key)
	t.Log("✅ python release skipped compile, validated via build_from_columns, promoted, and swapped topology")
}

// pythonReleaseBudget holds the ceilings of the three waits a python release
// makes after it is posted: for the validation request, for the promotion, and
// for the topology swap.
type pythonReleaseBudget struct {
	validationRequested, promoted, swapped time.Duration
}

// defaultPythonReleaseBudget is the budget of the tests that run real
// validation Jobs against a cold stack.
var defaultPythonReleaseBudget = pythonReleaseBudget{
	validationRequested: 8 * time.Minute,
	promoted:            10 * time.Minute,
	swapped:             2 * time.Minute,
}

// promotePythonFixtureRelease promotes the python fixture project's bundle
// (see pyFixtureBundle): it seeds the csv object the py_csv node reads, then
// drives the release through promotePythonContractRelease within budget. The
// caller MUST defer the returned cleanup.
func promotePythonFixtureRelease(t *testing.T, ctx context.Context, clients *testClients, validationTap *streamTap, budget pythonReleaseBudget) (string, func()) {
	t.Helper()

	// The py_csv node's contract names this exact key; seeded before the
	// release posts so both the validation runner's header-only fetch and (on
	// a later run) the harness's full fetch resolve against real content.
	putS3Object(t, ctx, clients, pyCsvSourceKey, pyCsvFixtureData)

	return promotePythonContractRelease(t, ctx, clients, validationTap, budget, pyFixtureBundle(t, ctx, nil),
		[]string{pyProbeUniqueID, pyBadShapeUniqueID, pyCsvUniqueID, pyAPIUniqueID}, pyProbeUniqueID)
}

// promotePythonContractRelease drives pyE2EProject through a full release of
// the given odcs-bundle.json: it seeds the baseline pointers, uploads the
// bundle to S3 before the POST (the ordering a domain repository's CI must
// honour), posts a Python release naming the fixture image from the local registry, checks the
// validation request names exactly validationNodes, waits for promotion, and
// waits for swapNode to appear in the swapped topology, each wait within its
// ceiling in budget. It returns the release id and a cleanup the caller MUST
// defer.
//
// The cleanup is returned for the caller to defer, so it runs when the test
// function returns, while releaseDB is still open: the cleanup setupClients
// registered closes the pools only after every deferred call. A leftover
// production pointer would drag this project's contract into every later
// test's assembled manifest set.
func promotePythonContractRelease(t *testing.T, ctx context.Context, clients *testClients, validationTap *streamTap,
	budget pythonReleaseBudget, bundle []byte, validationNodes []string, swapNode string) (string, func()) {
	t.Helper()

	releaseID := "e2e-py-" + uuid.NewString()[:8]

	// Baseline: every dbt project keeps its live pointer; the python project is
	// brand new, so every one of its nodes is a changed node.
	allProjects := baselineProjects(t, ctx, clients)
	require.NotEmpty(t, allProjects)
	var prodNodes []map[string]string
	for svc, si := range allProjects {
		for _, n := range si.nodes {
			prodNodes = append(prodNodes, map[string]string{
				"unique_id": n.uniqueID, "project": svc, "content_hash": n.contentHash,
			})
		}
	}

	resetReleaseControllerQueue(t, ctx, clients)
	seedLiveRelease(t, ctx, clients, prodNodes)
	seedProductionPointers(t, ctx, clients, allProjects)
	cleanup := func() {
		if _, err := clients.releaseDB.ExecContext(context.Background(),
			`DELETE FROM production_pointers WHERE project_name = $1`, pyE2EProject); err != nil {
			t.Errorf("cleanup: delete %s production pointer: %v", pyE2EProject, err)
		}
	}

	putODCSBundle(t, ctx, clients, pyE2EProject, releaseID, bundle)
	postPythonRelease(t, clients, pyE2EProject, releaseID, pyFixtureImage(t), false)

	assertValidationRequestedNodesWithin(t, ctx, validationTap, releaseID, validationNodes, budget.validationRequested)

	// Real build_from_columns Jobs run in kind against the published runner
	// image; on success the release promotes and the topology swaps.
	waitForReleasePromoted(t, ctx, clients, releaseID, budget.promoted)
	waitForTopologySwap(t, ctx, clients, releaseID, swapNode, budget.swapped)
	// The promotion may plan promote-seed runs of the seeds whose hashes it
	// carries; the next test must not find them active.
	waitForPromoteSeedRunsToEnd(t, ctx, clients, releaseID, promoteSeedRunWait)

	return releaseID, cleanup
}

// TestE2E_PythonNodeRun_MaterializesAndReportsFailures proves a Python node's
// run through the worker end to end. It promotes the python fixture project,
// then runs each of its nodes, each in a Job the worker creates: the
// conforming script node gets the memory and the CPU its contract asks for and
// materializes real rows in the warehouse through the harness, and the ui's API
// tells where the time of its attempt went; the non-conforming one fails with
// the harness's deterministic error class reaching the control plane as
// structured JSON rather than scraped text; and the python-csv node — a
// scriptless node in the same mixed topology — fetches its declared S3 source
// itself and materializes the csv's rows with the declared column types.
// Finally the python-api node runs twice: with its continuo-api-* Secret
// present the script sees the Secret's key as an env var, and the pod token it
// logs is masked in its log; with the Secret deleted the pod cannot start and
// the run fails rather than hanging. With a Secret that makes the script take
// more memory than its project's python-api Jobs may use, its container is
// killed, its second attempt has twice the memory and succeeds, and so does the
// node running beside it on the same machine; killed at the maximum of its
// project, it fails after one attempt.
func TestE2E_PythonNodeRun_MaterializesAndReportsFailures(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)

	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	requireReleaseControllerHealthy(t, clients)

	// Tap the streams before the release is posted: the trim loop removes
	// consumed entries, so the checks below read what the taps recorded.
	validationTap := startStreamTap(t, ctx, clients.redisClient, streams.ValidationRequestedV1)

	_, cleanup := promotePythonFixtureRelease(t, ctx, clients, validationTap, defaultPythonReleaseBudget)
	defer cleanup()

	t.Run("conforming node materializes its declared rows", func(t *testing.T) {
		reports := startStreamTap(t, ctx, clients.redisClient, streams.TaskStatusUpdatedV1)
		runID, scheduleName := startPythonNodeRun(t, ctx, clients, "py_probe")
		defer cleanupSingleNodeRun(t, ctx, clients, runID, scheduleName)

		verifySchedulerSucceeded(t, ctx, clients, runID)
		// The release named the fixture image's digest, so the node's Job
		// pulled its repository by that digest.
		assertJobRunsImage(t, ctx, "run-id="+runID.String(), "python-job", recordedJobImage(t, pyFixtureSource).ByDigest)
		assertJobRanOnTheWorker(t, ctx, "run-id="+runID.String())
		// The Job has the memory and the CPU the node's contract asks for.
		job := waitForAttemptJob(t, ctx, taskOfRun(t, ctx, clients, runID, "py_probe"), 0, time.Minute)
		require.Len(t, job.Spec.Template.Spec.Containers, 1)
		size := job.Spec.Template.Spec.Containers[0].Resources
		assert.Equal(t, map[string]string{"memory": "768Mi", "cpu": "100m"}, size.Requests)
		assert.Equal(t, map[string]string{"memory": "768Mi"}, size.Limits)
		verifyAttemptStages(t, ctx, clients, runID, pyE2EProject+"/e2e_schema/py_probe", model.NodeTypePythonNode)
		verifyNodeTelemetry(t, ctx, clients, reports, runID, "e2e_schema.py_probe", 3)

		var count int
		require.NoError(t, clients.dbtDB.QueryRowContext(ctx,
			`SELECT count(*) FROM e2e_schema.py_probe`).Scan(&count))
		assert.Equal(t, 3, count, "the harness must have written the script's rows")

		var labelType string
		require.NoError(t, clients.dbtDB.QueryRowContext(ctx, `
			SELECT data_type FROM information_schema.columns
			WHERE table_schema = 'e2e_schema' AND table_name = 'py_probe' AND column_name = 'label'
		`).Scan(&labelType))
		assert.Equal(t, "character varying", labelType,
			"the declared VARCHAR column type must be what the table carries")

		t.Log("✅ python node ran its own image and materialized rows in the warehouse")
	})

	t.Run("non-conforming node fails with its error class on the wire", func(t *testing.T) {
		runID, scheduleName := startPythonNodeRun(t, ctx, clients, "py_bad_shape")
		defer cleanupSingleNodeRun(t, ctx, clients, runID, scheduleName)

		verifySchedulerFailed(t, ctx, clients, runID)

		var runResultsURI string
		pollUntil(t, ctx, 3*time.Minute, 2*time.Second, func() (bool, error) {
			err := clients.runControllerDB.QueryRowContext(ctx, `
				SELECT COALESCE(a.run_results_uri, '')
				FROM task_attempts a
				JOIN tasks t ON t.task_id = a.task_id
				WHERE t.run_id = $1
				ORDER BY a.last_report_at DESC NULLS LAST
				LIMIT 1
			`, runID).Scan(&runResultsURI)
			if err != nil {
				return false, nil
			}
			return runResultsURI != "", nil
		}, "task_attempts never recorded a run_results_uri for the failed python node")

		body := getS3Object(t, ctx, clients, runResultsURI)
		assert.Contains(t, string(body), `"status":"error"`)
		assert.Contains(t, string(body), "ConformError:",
			"the structured result must carry the harness's deterministic error class")

		t.Log("✅ a failing python node surfaced its A6 error class as structured JSON")
	})

	t.Run("csv node materializes the seeded csv's rows", func(t *testing.T) {
		runID, scheduleName := startPythonNodeRun(t, ctx, clients, "py_csv")
		defer cleanupSingleNodeRun(t, ctx, clients, runID, scheduleName)

		verifySchedulerSucceeded(t, ctx, clients, runID)
		// The worker's Job reads the storage keys the csv_source role maps,
		// by key, so the harness fetched its CSV itself.
		assertJobRanOnTheWorker(t, ctx, "run-id="+runID.String())

		type orderRow struct {
			OrderID int     `db:"order_id"`
			Amount  float64 `db:"amount"`
		}
		var rows []orderRow
		require.NoError(t, clients.dbtDB.SelectContext(ctx, &rows,
			`SELECT order_id, amount FROM e2e_schema.py_csv ORDER BY order_id`))
		require.Len(t, rows, 3, "the harness must have loaded every data row from the seeded csv")
		assert.Equal(t, []orderRow{
			{OrderID: 1, Amount: 19.99},
			{OrderID: 2, Amount: 5.5},
			{OrderID: 3, Amount: 100},
		}, rows, "row values must match the seeded csv exactly")

		columnTypes := map[string]string{}
		typeRows, err := clients.dbtDB.QueryContext(ctx, `
			SELECT column_name, data_type FROM information_schema.columns
			WHERE table_schema = 'e2e_schema' AND table_name = 'py_csv'
		`)
		require.NoError(t, err)
		defer typeRows.Close()
		for typeRows.Next() {
			var name, dataType string
			require.NoError(t, typeRows.Scan(&name, &dataType))
			columnTypes[name] = dataType
		}
		require.NoError(t, typeRows.Err())
		assert.Equal(t, "integer", columnTypes["order_id"],
			"the declared INTEGER column type must be what the table carries")
		assert.Equal(t, "double precision", columnTypes["amount"],
			"the declared DOUBLE PRECISION column type must be what the table carries")

		// Its container got only the two keys csv_source maps, by
		// reference, and the store's address and region with the role: the
		// recipe carries no storage address, and the Job storage Secret never
		// reaches it whole.
		job := jobContainersOf(t, ctx, "run-id="+runID.String())["python-job"]
		assert.Equal(t, []string{"continuo-warehouse-" + pyE2EProject}, job.EnvFrom, "the project's own login, whole")
		assert.Equal(t, map[string]string{ //nolint:gosec // G101: the names of a Secret and its keys, as the Job references them, never a value
			"AWS_ACCESS_KEY_ID":     "continuo-job-s3/AWS_ACCESS_KEY_ID",
			"AWS_SECRET_ACCESS_KEY": "continuo-job-s3/AWS_SECRET_ACCESS_KEY",
		}, job.Keys, "only csv_source's two keys, by reference")
		assert.NotEmpty(t, job.Values["S3_ENDPOINT_URL"], "the store's address comes with the role")
		assert.Equal(t, "us-east-1", job.Values["AWS_DEFAULT_REGION"])

		t.Log("✅ python-csv node fetched its S3 source and materialized the csv's rows in the warehouse")
	})

	t.Run("python-api node receives its Secret as env vars", func(t *testing.T) {
		createAPISecret(t, ctx, nil)
		defer deleteAPISecret(t, ctx)
		runID, scheduleName := startPythonNodeRun(t, ctx, clients, "py_api")
		defer cleanupSingleNodeRun(t, ctx, clients, runID, scheduleName)

		verifySchedulerSucceeded(t, ctx, clients, runID)
		assertJobRanOnTheWorker(t, ctx, "run-id="+runID.String())

		var present int
		require.NoError(t, clients.dbtDB.QueryRowContext(ctx,
			`SELECT key_present FROM e2e_schema.py_api WHERE id = 1`).Scan(&present))
		assert.Equal(t, 1, present, "PROBE_API_KEY from continuo-api-probe must reach the script")
		assert.Regexp(t, `(?m)pod token: \[MASKED\]$`, customerLogText(t, ctx, clients, taskOfRun(t, ctx, clients, runID, "py_api")),
			"the script logs the pod token, and its log holds none of it")
		t.Log("✅ python-api node ran with its continuo-api-* Secret attached, and its log holds no pod token")
	})

	t.Run("python-api node fails when its Secret is missing", func(t *testing.T) {
		deleteAPISecret(t, ctx)
		runID, scheduleName := startPythonNodeRun(t, ctx, clients, "py_api")
		defer cleanupSingleNodeRun(t, ctx, clients, runID, scheduleName)

		verifySchedulerFailed(t, ctx, clients, runID)
		t.Log("✅ a missing continuo-api-* Secret fails the run instead of hanging it")
	})

	t.Run("a node over its memory limit runs again with twice the memory", func(t *testing.T) {
		createAPISecret(t, ctx, map[string]string{"PROBE_HOLD_MIB": pyAPIHoldMiB})
		defer deleteAPISecret(t, ctx)
		reports := startStreamTap(t, ctx, clients.redisClient, streams.TaskStatusUpdatedV1)
		runID, scheduleName := startPythonNodeRun(t, ctx, clients, "py_api")
		defer cleanupSingleNodeRun(t, ctx, clients, runID, scheduleName)
		besideID, besideSchedule := startPythonNodeRun(t, ctx, clients, "py_probe")
		defer cleanupSingleNodeRun(t, ctx, clients, besideID, besideSchedule)

		taskID := taskOfRun(t, ctx, clients, runID, "py_api")
		ended := waitForTaskEnded(t, ctx, clients, taskID, "py_api", 5*time.Minute)
		assert.Equal(t, "succeeded", ended.status)
		assert.Equal(t, []string{
			fmt.Sprintf("0:failed:%s:%s", model.FailureClassResource, model.FailureReasonOOMKilled), "1:succeeded",
		}, ended.attempts, "the attempt after the memory kill has enough")
		failed := waitForReport(t, ctx, reports, runID, model.AttemptStatusFailed)
		assert.True(t, strings.HasPrefix(failed.ErrorMessage, fmt.Sprintf(
			"the python-api Job of project %s was killed at its memory limit of %s; an admin can raise it (worker.projectJobSizes)", pyE2EProject, pyAPIMemoryLimit)),
			"the message says first which Job was killed, at which limit, and which setting raises it: %q", failed.ErrorMessage)

		limits, note := memoryOfAttempts(t, ctx, runID, taskID)
		assert.Equal(t, []int64{512 << 20, 1 << 30}, limits, "the second attempt has twice the memory of the first")
		assert.Regexp(t, "^Try 1 was killed at 512 MiB\\. Try 2 ran with 1 GiB and used [0-9.]+ [MG]iB\\. Set `memory: 1Gi` on this node\\.$", note)

		verifySchedulerSucceeded(t, ctx, clients, besideID)
		t.Log("✅ a node over its memory limit was killed and succeeded with twice the memory, and the node beside it succeeded")
	})

	t.Run("a node killed at the maximum of its project is not run again", func(t *testing.T) {
		createAPISecret(t, ctx, map[string]string{"PROBE_HOLD_MIB": pyAPIHoldMiB})
		defer deleteAPISecret(t, ctx)
		// Whatever happens, the suite goes on with the chart's maximum.
		defer setMaxMemory(t, context.Background(), clients, defaultMaxMemory, defaultMaxMemoryBytes)
		setMaxMemory(t, ctx, clients, pyAPIMemoryLimit, 512<<20)
		runID, scheduleName := startPythonNodeRun(t, ctx, clients, "py_api")
		defer cleanupSingleNodeRun(t, ctx, clients, runID, scheduleName)

		taskID := taskOfRun(t, ctx, clients, runID, "py_api")
		ended := waitForTaskEnded(t, ctx, clients, taskID, "py_api", 5*time.Minute)
		assert.Equal(t, "failed", ended.status)
		assert.Equal(t, []string{fmt.Sprintf("0:failed:%s:%s", model.FailureClassInvalid, model.FailureReasonOOMKilledAtMaximum)}, ended.attempts)
		message := attemptError(t, ctx, clients, taskID, 0)
		assert.True(t, strings.HasPrefix(message, fmt.Sprintf(
			"the python-api Job of project %s was killed at its memory limit of %s, the most it can get; an admin can raise the maximum for the project (worker.maxJobSize)", pyE2EProject, pyAPIMemoryLimit)),
			"the message says that no Job of the project gets more, and which setting raises it: %q", message)

		limits, note := memoryOfAttempts(t, ctx, runID, taskID)
		assert.Equal(t, []int64{512 << 20}, limits)
		assert.Equal(t, fmt.Sprintf("Killed at 512 MiB, the maximum for project %s. An admin can raise it (worker.maxJobSize).", pyE2EProject), note)
		t.Log("✅ a node killed at the maximum of its project failed after one attempt")
	})
}

// memoryOfAttempts is what `continuo run attempts` prints about the memory of the one task of
// the run: the memory limit of each attempt in bytes, and the memory note.
func memoryOfAttempts(t *testing.T, ctx context.Context, runID, taskID uuid.UUID) (limits []int64, note string) {
	t.Helper()
	var printed struct {
		Attempts []struct {
			ProjectName string `json:"project_name"`
			Telemetry   struct {
				MemoryLimitBytes int64 `json:"memory_limit_bytes"`
			} `json:"telemetry"`
		} `json:"attempts"`
		MemoryNotes []struct {
			TaskID string `json:"task_id"`
			Note   string `json:"note"`
		} `json:"memory_notes"`
	}
	env := []string{"CONTINUO_RUN_CONTROLLER_ADDR=" + getEnv("RUN_CONTROLLER_HOST", "run-controller") + ":50051"}
	runCLI(t, ctx, buildCLI(t, ctx), env, &printed, "run", "attempts", runID.String())
	for _, a := range printed.Attempts {
		assert.Equal(t, pyE2EProject, a.ProjectName)
		limits = append(limits, a.Telemetry.MemoryLimitBytes)
	}
	require.Len(t, printed.MemoryNotes, 1, "one task of the run was killed for its memory")
	assert.Equal(t, taskID.String(), printed.MemoryNotes[0].TaskID)
	return limits, printed.MemoryNotes[0].Note
}

// createAPISecret (re)creates the py_api node's continuo-api-* Secret in the
// namespace the e2e Jobs run in, holding a dummy PROBE_API_KEY and the keys of
// extra.
func createAPISecret(t *testing.T, ctx context.Context, extra map[string]string) {
	t.Helper()
	args := []string{"create", "secret", "generic", pyAPISecret, "-n", "default", "--from-literal=PROBE_API_KEY=e2e-dummy"}
	for key, value := range extra {
		args = append(args, "--from-literal="+key+"="+value)
	}
	_ = exec.CommandContext(ctx, "kubectl", "delete", "secret", pyAPISecret, "-n", "default", "--ignore-not-found").Run()
	out, err := exec.CommandContext(ctx, "kubectl", args...).CombinedOutput() //nolint:gosec // fixed arguments of this test
	require.NoError(t, err, "create %s: %s", pyAPISecret, out)
}

// deleteAPISecret removes the py_api node's continuo-api-* Secret; deleting an
// absent Secret is not an error.
func deleteAPISecret(t *testing.T, ctx context.Context) {
	t.Helper()
	out, err := exec.CommandContext(ctx, "kubectl", "delete", "secret", pyAPISecret,
		"-n", "default", "--ignore-not-found").CombinedOutput()
	require.NoError(t, err, "delete %s: %s", pyAPISecret, out)
}

// startPythonNodeRun starts a single-node run of the named python fixture
// node and returns its run id and schedule name.
func startPythonNodeRun(t *testing.T, ctx context.Context, clients *testClients, table string) (uuid.UUID, string) {
	t.Helper()
	resp, err := clients.runClient.StartSingleNodeRun(ctx, &runv1.StartSingleNodeRunRequest{RequestId: uuid.NewString(),
		ProjectName:    pyE2EProject,
		SchemaName:     "e2e_schema",
		TableName:      table,
		MetadataSource: "latest",
	})
	require.NoError(t, err, "StartSingleNodeRun(%s)", table)
	require.NotEmpty(t, resp.RunId, "StartSingleNodeRun must return a run_id")
	runID, err := uuid.Parse(resp.RunId)
	require.NoError(t, err, "run_id must be a valid UUID")
	t.Logf("python single-node run: node=%s run_id=%s", table, runID)
	return runID, resp.ScheduleName
}

// postPythonRelease submits a Python release through the public API as
// the CI pipeline of the python fixture repository, with the digest the local
// registry recorded for imageTag. A release without a digest is refused, so
// the image must be one scripts/lib/registry.sh pushed and recorded. When
// bootstrap is true the release promotes without validation.
func postPythonRelease(t *testing.T, clients *testClients, project, releaseID, imageTag string, bootstrap bool) {
	t.Helper()
	image, ok := recordedJobImageByTag(t, imageTag)
	require.True(t, ok, "%s records no image %s: run tests/e2e/provision-k8s-test-env.sh", jobImagesFile, imageTag)
	postPythonReleaseWithDigest(t, clients, project, releaseID, imageTag, image.Digest(), bootstrap)
}

// postPythonReleaseWithDigest submits a Python release as postPythonRelease
// does, naming imageDigest as its image's digest.
func postPythonReleaseWithDigest(t *testing.T, clients *testClients, project, releaseID, imageTag, imageDigest string, bootstrap bool) {
	t.Helper()
	token := mintCIToken(t, e2ePyRepositoryID, "carolsimone/continuo-py-demo", releaseID)
	body := map[string]any{
		"project":      project,
		"release_id":   releaseID,
		"image_tag":    imageTag,
		"image_digest": imageDigest,
		"kind":         "python",
		"bootstrap":    bootstrap,
	}
	status, resp := submitPublicRelease(t, clients, token, body)
	require.Equal(t, http.StatusAccepted, status, "POST /api/v1/releases: expected 202, got %d: %v", status, resp)
}

// putODCSBundle uploads bundle as project's odcs-bundle.json for releaseID,
// the object a Python release reads, and returns its key.
func putODCSBundle(t *testing.T, ctx context.Context, clients *testClients, project, releaseID string, bundle []byte) string {
	t.Helper()
	key := fmt.Sprintf("%s/%s/%s", project, releaseID, odcsBundleName)
	putS3Object(t, ctx, clients, key, bundle)
	return key
}

// putS3Object uploads an object into the e2e bucket, sealed when key is in a
// tenant's sealed folder (sealTenantFile).
func putS3Object(t *testing.T, ctx context.Context, clients *testClients, key string, body []byte) {
	t.Helper()
	_, err := clients.s3Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(e2eS3Bucket),
		Key:    aws.String(key),
		Body:   bytes.NewReader(sealTenantFile(t, key, body)),
	})
	require.NoError(t, err, "put S3 object %s", key)
}

// assertValidationNodeOp finds the release's validation.requested:v1 message
// and asserts the named node's validation_op and candidate_artifact_uri suffix.
func assertValidationNodeOp(t *testing.T, ctx context.Context, validationTap *streamTap, releaseID, nodeID string, wantOp model.ValidationOp, wantURISuffix string) {
	t.Helper()
	pollUntil(t, ctx, 2*time.Minute, 1*time.Second, func() (bool, error) {
		msgs := validationTap.Entries()
		for _, msg := range msgs {
			payload, _ := msg.Values["payload"].(string)
			if payload == "" {
				continue
			}
			var p struct {
				ReleaseID string `json:"release_id"`
				Nodes     []struct {
					UniqueID             string             `json:"unique_id"`
					ValidationOp         model.ValidationOp `json:"validation_op"`
					CandidateArtifactURI string             `json:"candidate_artifact_uri"`
				} `json:"nodes"`
			}
			if json.Unmarshal([]byte(payload), &p) != nil || p.ReleaseID != releaseID {
				continue
			}
			for _, n := range p.Nodes {
				if n.UniqueID != nodeID {
					continue
				}
				require.Equal(t, wantOp, n.ValidationOp, "validation_op for %s", nodeID)
				require.True(t, strings.HasSuffix(n.CandidateArtifactURI, wantURISuffix),
					"candidate_artifact_uri %q must end with %q", n.CandidateArtifactURI, wantURISuffix)
				return true, nil
			}
		}
		return false, nil
	}, fmt.Sprintf("timeout waiting for validation.requested node %s", nodeID))
}

// assertNoCompileRequested asserts no compile.requested:v1 message exists for
// the release — the skip-compile branch's negative proof. Called after the
// validation request has been observed, so ordering is settled.
func assertNoCompileRequested(t *testing.T, compileTap *streamTap, releaseID string) {
	t.Helper()
	msgs := compileTap.Entries()
	for _, msg := range msgs {
		payload, _ := msg.Values["payload"].(string)
		var p struct {
			ReleaseID string `json:"release_id"`
		}
		if json.Unmarshal([]byte(payload), &p) == nil && p.ReleaseID == releaseID {
			t.Fatalf("compile.requested emitted for python release %s — skip-compile branch did not take effect", releaseID)
		}
	}
}
