package e2e

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	catalogv1 "github.com/carolsimone/continuo/catalog/api/catalog/v1"
	"github.com/carolsimone/continuo/pkg/contractbundle"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

const (
	// ontologyE2EProject is the project that releases the install's ontology
	// (tests/e2e/ci-auth.json binds it to the py-probe repository), and
	// ontologyArtifact the object name of its artifact:
	// <project>/<release_id>/ontology.yaml.
	ontologyE2EProject = "ontology-e2e"
	ontologyArtifact   = "ontology.yaml"

	// ontologyBaseURL is the base URL catalog publishes ontology links under
	// while the test has the switch on (contracts.ontology.baseUrl).
	ontologyBaseURL = "https://ontology.example/things"

	// ontologyDisabledText is the answer to a release of kind ontology while
	// the install's ontology switch is off, and ontologyKindChangeText the
	// answer to a dbt project released as kind ontology.
	ontologyDisabledText   = `kind "ontology" is accepted only when the install's ontology switch is on (contracts.ontology.enabled)`
	ontologyKindChangeText = `project "service-1" is released as kind "dbt": a project cannot change between kind "ontology" and a node kind`

	// noOntologyWarning is the finding a release carries when the switch is on
	// and no ontology is released.
	noOntologyWarning = "the ontology switch is on and no ontology is released: bindings are kept as written and not checked"

	// The ceilings below are four to five times the durations measured in CI,
	// and none is above two minutes: a hang costs one wait, which fails with a
	// message naming what it waited for and the ceiling.
	//
	// ontologyOverallBudget is the deadline of the context the test passes to
	// its waits. A wait that is already running when it passes ends at its own
	// ceiling, two minutes or less, after it.
	ontologyOverallBudget = 10 * time.Minute

	// ontologyReleaseBudget bounds each wait of a release: the py-probe release
	// waits for its validation request and then for promoted, each within it,
	// and a release waits for promoted or for rejected within it. Measured in
	// CI: a python release takes 18 to 32 s from its post to promoted and
	// published, a release rejected for an invalid contract 5 s. The ontology
	// release has no validation and no measurement of its own, so it takes the
	// python release's.
	ontologyReleaseBudget = 2 * time.Minute

	// ontologySwitchBudget bounds the three components restarting and answering
	// their health checks together. A component with no message in progress ends
	// within seconds of its SIGTERM, and any other one within
	// containerStopGrace.
	ontologySwitchBudget = 2 * time.Minute

	// ontologyContractsBudget bounds catalog reading a promoted release: the
	// topology swap, a new contract version and the live folder. It has no
	// measurement of its own: it is part of the 32 s a python release takes to
	// be promoted and published.
	ontologyContractsBudget = time.Minute

	// ontologyAnswerBudget bounds an answer a component gives at once: a 400, a
	// 409, a health check, a query. Measured in CI: under 0.1 s.
	ontologyAnswerBudget = 5 * time.Second

	// ontologyQuietWindow is how long the test waits after a rejection before
	// it asserts that no remediation trigger names the release.
	ontologyQuietWindow = 15 * time.Second
)

// ontologyPythonRelease is the budget of the py-probe release: the validation
// request and the promotion are a release's, and the topology swap is catalog
// reading it.
var ontologyPythonRelease = pythonReleaseBudget{
	validationRequested: ontologyReleaseBudget,
	promoted:            ontologyReleaseBudget,
	swapped:             ontologyContractsBudget,
}

// ontologyHealthClient answers a health check within ontologyAnswerBudget.
var ontologyHealthClient = &http.Client{Timeout: ontologyAnswerBudget}

// ontologyFile is the ontology the test releases, and ontologyBreakingFile
// the same ontology with the thing ProbeRow renamed: a valid file that breaks
// the binding of e2e_schema.py_probe.
//
//go:embed fixtures/ontology/ontology.yaml
var ontologyFile string

//go:embed fixtures/ontology/ontology_breaking.yaml
var ontologyBreakingFile string

// pyFixtureNodes are the four nodes of the py-probe project, each bound to a
// thing of ontologyFile.
var pyFixtureNodes = []string{pyProbeUniqueID, pyCsvUniqueID, pyAPIUniqueID, pyBadShapeUniqueID}

// TestE2E_Ontology proves the install's ontology switch and the ontology
// project, with the py-probe project bound to a thing for each of its four
// contracts:
//
//  1. with the switch off, a release of kind ontology is refused with 400;
//  2. the switch goes on (topology-controller, release-controller and
//     catalog restart with it);
//  3. the py-probe project is released and promoted: its contract bundle
//     says the switch is on and no ontology is released, as a warning;
//  4. the ontology project releases ontology.yaml: nothing is validated, the
//     bundle names the ontology, every py-probe contract gets a new version
//     that names it, `continuo node data-contract` and the live folder show the
//     contract's domain and its absolute ontology links;
//  5. an ontology that breaks a binding of the py-probe project is rejected
//     invalid_contract on the node it breaks, sends no remediation trigger,
//     and leaves the published contracts and the released ontology as they were;
//  6. a dbt project released as kind ontology is refused with 409.
//
// Running time: about 3 minutes. At most: a restart of the three components
// 22 s, which is containerStopGrace and the 2 s they need to start on a Mac,
// once for the switch on and once for the switch off. Measured in CI: the
// py-probe release 32 s and a rejection 5 s. Estimated: the ontology release,
// 19 s, from the nearest measurement (a python release, 18.5 s). Fixed: the
// quiet window, 15 s. Together under 2 minutes, plus the setup.
func TestE2E_Ontology(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	// The waits below take this context, which ends after the overall budget; a
	// poll already running at that moment finishes at its own ceiling, two
	// minutes or less, and every wait has a ceiling of its own.
	ctx, cancel := context.WithTimeout(context.Background(), ontologyOverallBudget)
	defer cancel()

	// A plain HTTP call of this test, the helpers' included, answers within
	// ontologyAnswerBudget or fails. This cleanup is registered first, so it runs
	// last.
	httpTimeout := http.DefaultClient.Timeout
	http.DefaultClient.Timeout = ontologyAnswerBudget
	t.Cleanup(func() { http.DefaultClient.Timeout = httpTimeout })

	clients := setupClients(t, ctx)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	requireReleaseControllerHealthy(t, clients)

	bin, env := contractsCLI(t, ctx)
	validationTap := startStreamTap(t, ctx, clients.redisClient, streams.ValidationRequestedV1)
	requestedTap := startStreamTap(t, ctx, clients.redisClient, streams.HealTriggeredV1)

	// The switch is off again, and neither project this test releases keeps
	// a production pointer, whatever happens below: a later release would
	// otherwise assemble the ontology and the py-probe contracts into every
	// manifest set. Cleanups run last-in first-out and each still runs when
	// another fails, so the projects are forgotten first and the switch is
	// restored last, whichever of the two fails. Each has a context and a
	// ceiling of its own (the switch restart ontologySwitchBudget), because it
	// must run after the overall budget has run out too.
	t.Cleanup(func() { setOntology(t, context.Background(), false) })
	t.Cleanup(func() { forgetOntologyProjects(t, clients) })
	forgetOntologyProjects(t, clients)

	// ── 1. the switch is off: a release of kind ontology is refused ──────────
	status, body := submitOntologyRelease(t, clients, ontologyE2EProject, "e2e-ont-"+uuid.NewString()[:8])
	require.Equal(t, http.StatusBadRequest, status, "kind ontology with the switch off: %v", body)
	assert.Equal(t, ontologyDisabledText, body["error"])

	// ── 2. the switch goes on ────────────────────────────────────────────────
	setOntology(t, ctx, true)

	// ── 3. the py-probe project is released with the switch on and no ontology
	firstID, cleanup := promotePythonFixtureRelease(t, ctx, clients, validationTap, ontologyPythonRelease)
	defer cleanup()
	waitForLiveIndexOf(t, ctx, clients, firstID, ontologyContractsBudget)

	first := candidateContractBundle(t, ctx, clients, firstID)
	require.NotEqual(t, "null", strings.TrimSpace(string(first.Ontology)), "the bundle of a release with the switch on holds an ontology value")
	noOntology := bundleOntologyOf(t, first)
	assert.True(t, noOntology.Enabled)
	assert.Nil(t, noOntology.Project, "no ontology is released")
	assert.Nil(t, noOntology.ReleaseID)
	assert.Nil(t, noOntology.SHA256)
	assert.Empty(t, noOntology.DeclaredProjects)
	assert.Contains(t, noOntology.Findings,
		ontologyFinding{Severity: "warning", Rule: "contract", Subject: "ontology", Message: noOntologyWarning},
		"a release with the switch on and no ontology says so")
	assert.Empty(t, first.OntologyVersion(), "a release that used no ontology names none")
	beforeOntology := map[string]*catalogv1.ContractVersionView{}
	for _, node := range pyFixtureNodes {
		v := latestContractVersion(t, ctx, clients, node)
		beforeOntology[node] = v
		assert.Empty(t, v.GetOntologyVersion(), "%s: a version made with no ontology names none", node)
	}
	t.Logf("✅ release %s: the switch is on, no ontology is released, and the bundle says so as a warning", firstID)

	// ── 4. the ontology project releases ontology.yaml ───────────────────────
	ontologyID := "e2e-ont-" + uuid.NewString()[:8]
	resetReleaseControllerQueue(t, ctx, clients)
	putOntologyFile(t, ctx, clients, ontologyID, ontologyFile)
	status, body = submitOntologyRelease(t, clients, ontologyE2EProject, ontologyID)
	require.Equal(t, http.StatusAccepted, status, "POST /api/v1/releases of the ontology: %v", body)
	waitForReleasePromoted(t, ctx, clients, ontologyID, ontologyReleaseBudget)

	detail := getReleaseJSON(t, clients, ontologyID)
	assert.Empty(t, detail["validation_node_ids"], "an ontology release changes no node's content_hash, so it validates nothing")
	assertNoValidationRequested(t, validationTap, ontologyID)

	var kind, manifestKey, releasedAs string
	require.NoError(t, clients.releaseDB.QueryRowContext(ctx,
		`SELECT manifest_kind, manifest_s3_key, release_id FROM production_pointers WHERE project_name = $1`,
		ontologyE2EProject).Scan(&kind, &manifestKey, &releasedAs))
	assert.Equal(t, "ontology", kind, "production records the ontology project's kind")
	assert.True(t, strings.HasSuffix(manifestKey, "/"+ontologyE2EProject+"/"+ontologyID+"/"+ontologyArtifact),
		"production points at the ontology file, got %s", manifestKey)
	assert.Equal(t, ontologyID, releasedAs)

	wantVersion := ontologyID + "@sha256:" + sha256Hex(ontologyFile)
	released := candidateContractBundle(t, ctx, clients, ontologyID)
	ontology := bundleOntologyOf(t, released)
	assert.True(t, ontology.Enabled)
	require.NotNil(t, ontology.Project, "the bundle names the ontology project")
	assert.Equal(t, ontologyE2EProject, *ontology.Project)
	require.NotNil(t, ontology.ReleaseID)
	assert.Equal(t, ontologyID, *ontology.ReleaseID)
	require.NotNil(t, ontology.SHA256)
	assert.Equal(t, sha256Hex(ontologyFile), *ontology.SHA256)
	assert.Equal(t, []string{pyE2EProject}, ontology.DeclaredProjects)
	assert.Equal(t, wantVersion, released.OntologyVersion())
	for _, f := range ontology.Findings {
		assert.NotEqual(t, "error", f.Severity, "an ontology release that promoted has no error finding: %+v", f)
	}

	waitForLiveIndexOf(t, ctx, clients, ontologyID, ontologyContractsBudget)
	for _, node := range pyFixtureNodes {
		v := latestContractVersion(t, ctx, clients, node)
		assert.Greater(t, v.GetVersion(), beforeOntology[node].GetVersion(), "%s: the resolved contract is a new version", node)
		assert.Equal(t, ontologyID, v.GetReleaseId(), "%s: the new version records the ontology release", node)
		assert.Equal(t, wantVersion, v.GetOntologyVersion(), "%s: the new version names the ontology it used", node)
	}

	var history struct {
		Versions []struct {
			Version   int64  `json:"version"`
			ReleaseID string `json:"release_id"`
			IsCurrent bool   `json:"is_current"`
		} `json:"versions"`
	}
	runCLI(t, ctx, bin, env, &history, "node", "data-contract-history", pyProbeUniqueID)
	require.NotEmpty(t, history.Versions, "data-contract-history lists the versions of %s", pyProbeUniqueID)
	assert.Equal(t, ontologyID, history.Versions[0].ReleaseID, "the newest version is the ontology release's")
	assert.True(t, history.Versions[0].IsCurrent)
	assert.Greater(t, history.Versions[0].Version, beforeOntology[pyProbeUniqueID].GetVersion())

	probe := showNodeContract(t, ctx, bin, env, pyProbeUniqueID)
	resolved := publishedOntologyOf(t, probe.DocumentYAML)
	assert.Equal(t, "e2e", resolved.Domain, "node data-contract prints the domain the ontology gives the project")
	assert.Contains(t, resolved.objectLinks(), ontologyBaseURL+"/ProbeRow", "node data-contract prints the link to the thing as an absolute URL")
	requireLiveContract(t, ctx, clients, ontologyID, probe)
	live := getS3ObjectIfPresent(t, ctx, clients, liveFolderKey(pyProbeUniqueID+".odcs.yaml"))
	require.NotNil(t, live, "the live folder holds %s", pyProbeUniqueID)
	publishedLive := publishedOntologyOf(t, string(live))
	assert.Equal(t, "e2e", publishedLive.Domain, "the live file carries the domain")
	assert.Contains(t, publishedLive.objectLinks(), ontologyBaseURL+"/ProbeRow", "the live file carries the absolute link")
	t.Logf("✅ ontology release %s promoted with nothing validated: %s used by %d nodes, domain %q, link %s/ProbeRow",
		ontologyID, wantVersion, len(pyFixtureNodes), resolved.Domain, ontologyBaseURL)

	// ── 5. an ontology that breaks a binding is rejected ─────────────────────
	liveBefore := string(live)
	probeBefore := latestContractVersion(t, ctx, clients, pyProbeUniqueID)
	breakingID := "e2e-ont-" + uuid.NewString()[:8]
	resetReleaseControllerQueue(t, ctx, clients)
	putOntologyFile(t, ctx, clients, breakingID, ontologyBreakingFile)
	status, body = submitOntologyRelease(t, clients, ontologyE2EProject, breakingID)
	require.Equal(t, http.StatusAccepted, status, "POST /api/v1/releases of the breaking ontology: %v", body)
	waitForReleaseRejected(t, ctx, clients, breakingID, ontologyReleaseBudget)

	rejected := getReleaseJSON(t, clients, breakingID)
	assert.Equal(t, "invalid_contract", rejected["reject_reason"])
	assert.Equal(t, []any{pyProbeUniqueID}, rejected["failing_nodes"],
		"the ontology breaks one binding, of a node of the other project")
	results, _ := rejected["per_node_results"].([]any)
	var named bool
	for _, raw := range results {
		r, _ := raw.(map[string]any)
		if r["node_id"] != pyProbeUniqueID {
			continue
		}
		named = true
		assert.Contains(t, r["detail"], "ProbeRow", "the failed node's detail names the thing that no longer exists")
	}
	assert.True(t, named, "per_node_results names %s: %v", pyProbeUniqueID, results)

	time.Sleep(ontologyQuietWindow)
	assert.Empty(t, triggersForRelease(t, requestedTap, breakingID), "invalid_contract is not healable, so no remediation trigger is sent")

	assert.Equal(t, liveBefore, string(getS3ObjectIfPresent(t, ctx, clients, liveFolderKey(pyProbeUniqueID+".odcs.yaml"))),
		"a rejected ontology changes no published contract")
	var indexAfter liveIndex
	require.NoError(t, json.Unmarshal(getS3ObjectIfPresent(t, ctx, clients, liveFolderKey("_index.json")), &indexAfter))
	assert.Equal(t, ontologyID, indexAfter.ReleaseID, "the live folder still names the promoted ontology release")
	probeAfter := latestContractVersion(t, ctx, clients, pyProbeUniqueID)
	assert.Equal(t, probeBefore.GetVersion(), probeAfter.GetVersion(), "a rejected ontology adds no contract version")
	require.NoError(t, clients.releaseDB.QueryRowContext(ctx,
		`SELECT release_id FROM production_pointers WHERE project_name = $1`, ontologyE2EProject).Scan(&releasedAs))
	assert.Equal(t, ontologyID, releasedAs, "production keeps the ontology it had")
	t.Logf("✅ ontology release %s rejected invalid_contract on %s, with no trigger and no published change", breakingID, pyProbeUniqueID)

	// ── 6. a dbt project cannot be released as kind ontology ─────────────────
	var dbtKind string
	require.NoError(t, clients.releaseDB.QueryRowContext(ctx,
		`SELECT manifest_kind FROM production_pointers WHERE project_name = 'service-1'`).Scan(&dbtKind),
		"setup seeds service-1's production pointer")
	require.Equal(t, "dbt", dbtKind)
	kindChangeID := "e2e-ont-" + uuid.NewString()[:8]
	token := mintCIToken(t, e2eDbtRepositoryID, "carolsimone/continuo-demo", kindChangeID)
	status, body = submitPublicRelease(t, clients, token, map[string]any{
		"project": "service-1", "release_id": kindChangeID, "image_tag": "unused", "kind": "ontology",
	})
	require.Equal(t, http.StatusConflict, status, "a dbt project released as kind ontology: %v", body)
	assert.Equal(t, ontologyKindChangeText, body["error"])
	var checks int
	require.NoError(t, clients.releaseDB.QueryRowContext(ctx,
		`SELECT count(*) FROM release_checks WHERE check_id = $1`, kindChangeID).Scan(&checks))
	assert.Zero(t, checks, "a refused release creates no release check")
	t.Logf("✅ service-1 released as kind ontology answers 409: %v", body["error"])
}

// ontologyFinding is one finding of a bundle's ontology value.
type ontologyFinding struct {
	Severity   string  `json:"severity"`
	Rule       string  `json:"rule"`
	Subject    string  `json:"subject"`
	Message    string  `json:"message"`
	ContractID *string `json:"contract_id"`
}

// bundleOntology is the ontology value of a contract bundle with the switch on.
type bundleOntology struct {
	Enabled          bool              `json:"enabled"`
	Project          *string           `json:"project"`
	ReleaseID        *string           `json:"release_id"`
	SHA256           *string           `json:"sha256"`
	DeclaredProjects []string          `json:"declared_projects"`
	Findings         []ontologyFinding `json:"findings"`
}

// bundleOntologyOf decodes the ontology value of doc.
func bundleOntologyOf(t *testing.T, doc contractbundle.Document) bundleOntology {
	t.Helper()
	var out bundleOntology
	require.NoError(t, json.Unmarshal(doc.Ontology, &out), "decode the bundle's ontology value %s", doc.Ontology)
	return out
}

// publishedOntology is the part of a published contract the ontology fills in:
// its domain and the links of its schema objects.
type publishedOntology struct {
	Domain string `yaml:"domain"`
	Schema []struct {
		AuthoritativeDefinitions []struct {
			Type string `yaml:"type"`
			URL  string `yaml:"url"`
		} `yaml:"authoritativeDefinitions"`
	} `yaml:"schema"`
}

// publishedOntologyOf reads the ontology part of a published contract document.
func publishedOntologyOf(t *testing.T, document string) publishedOntology {
	t.Helper()
	var out publishedOntology
	require.NoError(t, yaml.Unmarshal([]byte(document), &out), "parse the contract document")
	return out
}

// objectLinks returns the url of every ontology link on the schema objects.
func (p publishedOntology) objectLinks() []string {
	var urls []string
	for _, object := range p.Schema {
		for _, d := range object.AuthoritativeDefinitions {
			if d.Type == "ontology" {
				urls = append(urls, d.URL)
			}
		}
	}
	return urls
}

// latestContractVersion returns the newest contract version catalog holds for
// uniqueID, as catalog's gRPC read returns it (the CLI's payload leaves out the
// ontology version). catalog restarts during the test, so the read is retried
// while its connection comes back, for at most ontologyContractsBudget.
func latestContractVersion(t *testing.T, ctx context.Context, clients *testClients, uniqueID string) *catalogv1.ContractVersionView {
	t.Helper()
	var latest *catalogv1.ContractVersionView
	pollUntil(t, ctx, ontologyContractsBudget, time.Second, func() (bool, error) {
		resp, err := clients.catalogClient.ListNodeDataContractVersions(ctx, &catalogv1.ListNodeDataContractVersionsRequest{UniqueId: uniqueID})
		if err != nil {
			return false, nil
		}
		if len(resp.GetVersions()) == 0 {
			return false, nil
		}
		latest = slices.MaxFunc(resp.GetVersions(), func(a, b *catalogv1.ContractVersionView) int {
			return int(a.GetVersion() - b.GetVersion())
		})
		return true, nil
	}, fmt.Sprintf("catalog returned no contract version of %s", uniqueID))
	return latest
}

// putOntologyFile uploads text as the ontology project's ontology.yaml for
// releaseID, the object a release of kind ontology reads, before the release is
// posted.
func putOntologyFile(t *testing.T, ctx context.Context, clients *testClients, releaseID, text string) {
	t.Helper()
	putS3Object(t, ctx, clients, fmt.Sprintf("%s/%s/%s", ontologyE2EProject, releaseID, ontologyArtifact), []byte(text))
}

// submitOntologyRelease posts a release of kind ontology through the public
// API as the CI pipeline of the py-probe repository, and returns the status and
// body of the answer.
func submitOntologyRelease(t *testing.T, clients *testClients, project, releaseID string) (int, map[string]any) {
	t.Helper()
	token := mintCIToken(t, e2ePyRepositoryID, "carolsimone/continuo-py-demo", releaseID)
	return submitPublicRelease(t, clients, token, map[string]any{
		"project": project, "release_id": releaseID, "image_tag": "unused", "kind": "ontology",
	})
}

// forgetOntologyProjects removes the production pointers of the two projects
// the test releases, and any release of them still in flight.
func forgetOntologyProjects(t *testing.T, clients *testClients) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), ontologyAnswerBudget)
	defer cancel()
	resetReleaseControllerQueue(t, ctx, clients)
	_, err := clients.releaseDB.ExecContext(ctx,
		`DELETE FROM production_pointers WHERE project_name IN ($1, $2)`, ontologyE2EProject, pyE2EProject)
	require.NoError(t, err, "delete the production pointers of %s and %s", ontologyE2EProject, pyE2EProject)
}

// ontologyProcess is one component the ontology switch restarts.
type ontologyProcess struct {
	container string
	// setting is the environment variable the component reads, and value what it
	// holds while the switch is on.
	setting, value string
	// health is the URL that answers 200 once the component runs.
	health string
}

// ontologyProcesses are restarted with the switch flipped: topology-controller
// and release-controller read ONTOLOGY_ENABLED, and catalog reads
// ONTOLOGY_BASE_URL. docker-compose.yml has the switch off in all three.
var ontologyProcesses = []ontologyProcess{
	{
		container: "topology-controller",
		setting:   "ONTOLOGY_ENABLED",
		value:     "true",
		health:    "http://topology-controller:8086/health",
	},
	{
		container: "release-controller",
		setting:   "ONTOLOGY_ENABLED",
		value:     "true",
		health:    "http://release-controller:8088/healthz",
	},
	{
		container: "catalog",
		setting:   "ONTOLOGY_BASE_URL",
		value:     ontologyBaseURL,
		health:    "http://catalog:8087/health",
	},
}

// setOntology restarts topology-controller, release-controller and catalog
// with the ontology switch set to on, all three at once, and waits until each
// answers its health check. With the switch off each has its compose settings
// alone (restartWithSetting), whether or not it runs, so one that is down comes
// back. The restarts and the health
// checks share one ceiling, ontologySwitchBudget, so a component that does not
// come back costs one wait, and the failure names it.
func setOntology(t *testing.T, ctx context.Context, on bool) {
	t.Helper()
	start := time.Now()
	// A component that dies at startup leaves its health URL unreachable until
	// the poll times out; the log tails name the cause.
	defer func() {
		if t.Failed() {
			for _, p := range ontologyProcesses {
				logContainerTails(t, p.container)
			}
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, ontologySwitchBudget)
	defer cancel()

	restarted := make([]error, len(ontologyProcesses))
	var wg sync.WaitGroup
	for i, p := range ontologyProcesses {
		wg.Add(1)
		go func() {
			defer wg.Done()
			restarted[i] = restartWithSetting(ctx, p.container, p.setting, p.value, on)
		}()
	}
	wg.Wait()
	outcome := "failed"
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		outcome = fmt.Sprintf("did not finish within %s", ontologySwitchBudget)
	}
	require.NoError(t, errors.Join(restarted...), "ontology=%t: restarting the components %s", on, outcome)

	down := make([]string, len(ontologyProcesses))
	for i, p := range ontologyProcesses {
		down[i] = p.container
	}
	deadline, _ := ctx.Deadline()
	pollUntilDescribed(t, ctx, time.Until(deadline), time.Second, func() (bool, error) {
		down = down[:0]
		for _, p := range ontologyProcesses {
			if !answersHealth(ctx, p.health) {
				down = append(down, p.container)
			}
		}
		return len(down) == 0, nil
	}, func() string {
		return fmt.Sprintf("ontology=%t: %s did not answer a health check within %s of the restart",
			on, strings.Join(down, ", "), ontologySwitchBudget)
	})
	t.Logf("ontology=%t restart took %s", on, time.Since(start).Round(time.Second))
}

// answersHealth reports whether url answers 200 within ontologyAnswerBudget.
func answersHealth(ctx context.Context, url string) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}
	resp, err := ontologyHealthClient.Do(req) //nolint:gosec // fixed health URL
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

// throwawayContainer creates a container of image that runs command, with the
// options of `docker create`, and returns its name; it does not start it.
// --init gives it a main process that ends at SIGTERM. The container is removed
// when the test ends.
func throwawayContainer(t *testing.T, ctx context.Context, image string, options []string, command ...string) string {
	t.Helper()
	name := "e2e-throwaway-" + uuid.NewString()[:8]
	args := append([]string{"create", "--init", "--name", name}, options...)
	out, err := dockerOut(ctx, append(append(args, image), command...)...)
	require.NoError(t, err, "create the container %s: %s", name, out)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if out, err := dockerOut(ctx, "rm", "-f", name); err != nil {
			t.Errorf("remove the container %s: %v: %s", name, err, out)
		}
	})
	return name
}

// sleepingContainer is a throwawayContainer that sleeps, from the image of
// release-controller's container; it runs only when run is true.
func sleepingContainer(t *testing.T, ctx context.Context, run bool) string {
	t.Helper()
	image, err := dockerOut(ctx, "inspect", "--format", "{{.Image}}", releaseControllerContainer)
	require.NoError(t, err, "read the image of %s: %s", releaseControllerContainer, image)
	name := throwawayContainer(t, ctx, image, []string{"--entrypoint", "sleep"}, "300")
	if run {
		startContainer(t, ctx, name)
	}
	return name
}

// With the switch going on, a component that does not run is an error that names
// it: a component that crashed before the test would otherwise come up
// unnoticed.
func TestStopProcess_NoProcessFailsWhenTheSwitchGoesOn(t *testing.T) {
	ctx := t.Context()
	container := sleepingContainer(t, ctx, false)

	err := stopProcess(ctx, container, true)

	require.EqualError(t, err, "the container "+container+" does not run")
}

// With the switch going off, a component that does not run is already stopped,
// so the restore goes on to start it: a catalog that crashed at startup must not
// stay down.
func TestStopProcess_NoProcessIsStoppedWhenTheSwitchGoesOff(t *testing.T) {
	ctx := t.Context()
	container := sleepingContainer(t, ctx, false)

	require.NoError(t, stopProcess(ctx, container, false))
}

// A running component ends with SIGTERM (exit status 143, not SIGKILL's 137),
// and the call returns once it has, whichever way the switch goes.
func TestStopProcess_AProcessThatRunsIsTerminated(t *testing.T) {
	ctx := t.Context()
	for _, mustRun := range []bool{true, false} {
		container := sleepingContainer(t, ctx, true)

		require.NoError(t, stopProcess(ctx, container, mustRun), "mustRun=%t", mustRun)

		state, err := dockerOut(ctx, "inspect", "--format", "{{.State.Status}} {{.State.ExitCode}}", container)
		require.NoError(t, err, state)
		require.Equal(t, "exited 143", state, "mustRun=%t", mustRun)
	}
}

// A docker command that fails, here on a container that does not exist, is an
// error that carries its output, whichever way the switch goes.
func TestStopProcess_AFailingProbeIsAnError(t *testing.T) {
	ctx := t.Context()
	container := "e2e-no-such-container-" + uuid.NewString()[:8]
	for _, mustRun := range []bool{true, false} {
		err := stopProcess(ctx, container, mustRun)

		require.ErrorContains(t, err, "docker inspect "+container+": exit status 1: ", "mustRun=%t", mustRun)
		require.Contains(t, strings.ToLower(err.Error()), "no such", "mustRun=%t", mustRun)
	}
}

// A setting lasts until it is switched off. Then the component runs with its
// compose environment alone, whatever value compose gives the setting, and so
// it does after any later restart. The container has the entrypoint and the
// image of run-controller, whose compose service is overridable, and prints the
// setting at each start.
func TestRestartWithSetting_SwitchedOffLeavesTheComposeValue(t *testing.T) {
	ctx := t.Context()
	image, err := dockerOut(ctx, "inspect", "--format", "{{.Image}}", "run-controller")
	require.NoError(t, err, image)
	raw, err := dockerOut(ctx, "inspect", "--format", "{{json .Config.Entrypoint}}", "run-controller")
	require.NoError(t, err, raw)
	var entrypoint []string
	require.NoError(t, json.Unmarshal([]byte(raw), &entrypoint), "the entrypoint of run-controller: %s", raw)
	require.NotEmpty(t, entrypoint)
	command := append(entrypoint[1:], "sh", "-c", `echo "$E2E_SETTING"; exec sleep 300`)
	container := throwawayContainer(t, ctx, image, []string{"--env", "E2E_SETTING=of compose", "--entrypoint", entrypoint[0]}, command...)
	// Each start is waited for, since the next restart could stop the container
	// before it prints its setting.
	requireStarts := func(settings ...string) {
		t.Helper()
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.Equal(c, strings.Join(settings, "\n"), containerLogTail(container))
		}, 10*time.Second, 100*time.Millisecond, "the setting at each start")
	}

	startContainer(t, ctx, container)
	requireStarts("of compose")

	require.NoError(t, restartWithSetting(ctx, container, "E2E_SETTING", "of the test", true))
	requireStarts("of compose", "of the test")

	require.NoError(t, restartWithSetting(ctx, container, "E2E_SETTING", "of the test", false))
	requireStarts("of compose", "of the test", "of compose")

	out, err := dockerOut(ctx, "restart", container)
	require.NoError(t, err, out)
	requireStarts("of compose", "of the test", "of compose", "of compose")
}
