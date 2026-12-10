package k8s

import (
	"encoding/json"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

func TestBuildSeedBuildPodSpec_TeamImageDbtSeedIntoCandidate(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	c := newValidationTestClient() // reuse the k8s fake-client constructor
	p := ValidationJobParams{
		JobName: "seedbuild-fx", ReleaseID: "r", NodeID: "seed.core.fx",
		ProjectName: "core", SchemaName: "analytics", TableName: "fx",
		NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "abc123",
		CandidateSchema: "_candidate_r", Namespace: "default",
	}
	job := legJobOf(t, c, seedBuildLeg, p)
	ctr := job.Spec.Template.Spec.Containers[0]
	assert.Equal(t, "carolsimone/core:abc123", ctr.Image) // team image, not dbt-base
	assert.Equal(t, []string{"dbt", "seed", "--select", "fx"}, ctr.Command)
	assert.Equal(t, "_candidate_r", envByName(job.Spec.Template.Spec, "DBT_TARGET_SCHEMA"))
}

func TestBuildSeedBuildPodSpec_EmptyImageTagErrors(t *testing.T) {
	c := newValidationTestClient()
	p := ValidationJobParams{JobName: "x", ProjectName: "core", TableName: "fx",
		NodeType: pkg_model.NodeTypeDbtSeed, CandidateSchema: "_candidate_r", Namespace: "default"}
	require.Error(t, legErr(c, seedBuildLeg, p))
}

// seedOverlayParams returns seed-build params for the release check
// of a fix to a team's seed CSV.
func seedOverlayParams() ValidationJobParams {
	return ValidationJobParams{
		JobName: "seedbuild-fx-verify", ReleaseID: "verify-rel-1-core-a1", NodeID: "seed.core.fx",
		ProjectName: "core", SchemaName: "analytics", TableName: "fx",
		NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "abc123",
		CandidateSchema:  "_candidate_verify_rel_1",
		SourceOverlayURI: "s3://continuo/core/verify-rel-1-core-a1/source-overlay.tar.gz",
		Namespace:        "default",
	}
}

// TestBuildSeedBuildPodSpec_SourceOverlayStagesProjectInWorkdir verifies the
// seed leg gets the same overlay treatment as the compile leg: the worker
// stages the fix's overlay into the shared folder, an "overlay" initContainer
// with no storage keys lays the proposed source out in /shared/overlay and the
// paths the fix removes in /shared/overlay-delete-paths, and the team image's seed
// command stages the project into the writable workdir emptyDir, lays the
// proposed files over the copy, removes the listed paths from it, and runs dbt
// from there. Without this,
// a proposed fix to a seed CSV is verified against the very file it replaces
// and can never pass.
func TestBuildSeedBuildPodSpec_SourceOverlayStagesProjectInWorkdir(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	t.Setenv("S3_BUCKET", "")
	c := newValidationTestClient()
	p := seedOverlayParams()
	plan, err := legPlanOf(c, seedBuildLeg, p)
	require.NoError(t, err)
	spec := plan.spec

	require.Equal(t, []string{"continuo-dbt-setup", "overlay"}, containerNames(spec.InitContainers),
		"the setup step copies continuo-dbt from continuo's image, then the overlay is laid out")
	assert.Equal(t, []recipe.File{{ID: "overlay", Scratch: "shared", Name: "overlay.tar.gz", CacheKey: "overlay/core/verify-rel-1-core-a1"}},
		plan.inputs, "the worker stages the overlay, required, into the shared folder, one copy for every Job of the release")
	assert.Equal(t, p.SourceOverlayURI, plan.files["overlay"].Location)
	overlay := spec.InitContainers[1]
	assert.Equal(t, "overlay", overlay.Name)
	assert.Equal(t, "carolsimone/s3-sidecar:latest", overlay.Image)
	assert.Equal(t, []string{"python", "/overlay_unpacker.py"}, overlay.Command)
	assert.Equal(t, "/shared/overlay.tar.gz", envOf(overlay, "OVERLAY_ARCHIVE"))
	assert.Equal(t, "/shared/overlay", envOf(overlay, "OVERLAY_DEST"))
	assert.Equal(t, "/shared/overlay-delete-paths", envOf(overlay, "OVERLAY_DELETE_LIST"),
		"the delete list lies outside /shared/overlay, so staging never copies it into the project")
	assert.Equal(t, []string{"shared /shared"}, mountsOf(overlay))
	assert.Len(t, overlay.Env, 3, "the overlay container holds no storage keys")

	require.Len(t, spec.Containers, 1)
	team := spec.Containers[0]
	assert.Equal(t, []string{"/continuo-bin/continuo-dbt", "--workdir=/work", "--overlay=/shared/overlay",
		"--delete-list=/shared/overlay-delete-paths", "--", "dbt", "seed", "--select", "fx"}, team.Command,
		"one plain command: continuo-dbt runs the seed command against a copy that holds the overlay, never against the image's own project dir")

	mounts := make([]string, len(team.VolumeMounts))
	for i, m := range team.VolumeMounts {
		mounts[i] = m.Name
	}
	assert.Contains(t, mounts, "shared", "the team container must see /shared to read the overlay")
	assert.Contains(t, mounts, "workdir-dbt-job", "the team container needs a writable workdir to stage into")
	for _, m := range team.VolumeMounts {
		if m.Name == "workdir-dbt-job" {
			assert.Equal(t, "/work", m.MountPath)
		}
	}

	names := make([]string, len(spec.Volumes))
	for i, v := range spec.Volumes {
		names[i] = v.Name
	}
	assert.Contains(t, names, "shared")
	assert.Contains(t, names, "workdir-dbt-job")
	for _, v := range spec.Volumes {
		if v.Name == "workdir-dbt-job" {
			assert.NotNil(t, v.EmptyDir, "the workdir must be an emptyDir")
		}
	}
}

// TestBuildSeedBuildPodSpec_OverlayAndParseCacheCoexist verifies that when both
// the overlay and the candidate parse cache apply, the worker stages both and
// both volumes/mounts survive — neither leg overwrites the other's wiring.
func TestBuildSeedBuildPodSpec_OverlayAndParseCacheCoexist(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	t.Setenv("S3_BUCKET", "continuo")
	plan, err := buildSeedBuildPodSpec(seedOverlayParams(),
		[]string{"dbt", "seed", "--select", "fx"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	spec := plan.spec

	assert.Equal(t, []string{"continuo-dbt-setup", "overlay"}, containerNames(spec.InitContainers))
	ids := []string{}
	for _, f := range plan.inputs {
		ids = append(ids, f.ID)
	}
	assert.Equal(t, []string{"overlay", "parse-cache"}, ids, "the worker stages both before every container")

	assert.ElementsMatch(t, []string{"shared", "workdir-dbt-job", "parse-cache", "dbt-logs", "continuo-bin"}, volumeNames(spec))

	mountNames := []string{}
	for _, m := range spec.Containers[0].VolumeMounts {
		if !isTmpVolume(m.Name) {
			mountNames = append(mountNames, m.Name)
		}
	}
	assert.ElementsMatch(t, []string{"shared", "workdir-dbt-job", "parse-cache", "dbt-logs", "continuo-bin"}, mountNames)
	assert.Equal(t, overlayCommand("/work", []string{"dbt", "seed", "--select", "fx"}), spec.Containers[0].Command)
	assert.Equal(t, "/work/project/target", envOf(spec.Containers[0], "DBT_TARGET_PATH"),
		"dbt writes its target into continuo-dbt's copy of the project, which holds the hydrated parse cache")
}

// seedPodSpecWithoutOverlayJSON is the seed-build PodSpec of a release without
// a fix's source overlay, verbatim: the Job ServiceAccount with no token, the
// Restricted settings, and the dbt container's scratch folders for its target,
// its log and its temporary files. A fix's overlay is additive, never a rewrite of this ordinary
// seed Job.
const seedPodSpecWithoutOverlayJSON = `{"volumes":[{"name":"parse-cache","emptyDir":{}},{"name":"dbt-logs","emptyDir":{}},{"name":"tmp-dbt-job","emptyDir":{}}],"containers":[{"name":"dbt-job","image":"carolsimone/core:abc123","command":["dbt","seed","--select","fx"],"envFrom":[{"secretRef":{"name":"wh-secret"}}],"env":[{"name":"RELEASE_ID","value":"rel-1"},{"name":"NODE_ID","value":"seed.core.fx"},{"name":"PROJECT_NAME","value":"core"},{"name":"SCHEMA","value":"analytics"},{"name":"TABLE_NAME","value":"fx"},{"name":"JOB_NAME","value":"seedbuild-fx"},{"name":"DBT_TARGET_SCHEMA","value":"_candidate_rel_1"},{"name":"DBT_TARGET_PATH","value":"/project/target"},{"name":"DBT_LOG_PATH","value":"/dbt-logs"}],"resources":{},"volumeMounts":[{"name":"parse-cache","mountPath":"/project/target"},{"name":"dbt-logs","mountPath":"/dbt-logs"},{"name":"tmp-dbt-job","mountPath":"/tmp"}],"imagePullPolicy":"IfNotPresent","securityContext":{"capabilities":{"drop":["ALL"]},"runAsNonRoot":true,"readOnlyRootFilesystem":true,"allowPrivilegeEscalation":false,"seccompProfile":{"type":"RuntimeDefault"}}}],"restartPolicy":"Never","serviceAccountName":"continuo-job","automountServiceAccountToken":false,"securityContext":{"runAsNonRoot":true,"seccompProfile":{"type":"RuntimeDefault"}}}`

func TestBuildSeedBuildPodSpec_NoOverlayIsByteIdentical(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	t.Setenv("JOB_SERVICE_ACCOUNT", "continuo-job")
	t.Setenv("S3_BUCKET", "")
	p := ValidationJobParams{
		JobName: "seedbuild-fx", ReleaseID: "rel-1", NodeID: "seed.core.fx",
		ProjectName: "core", SchemaName: "analytics", TableName: "fx",
		NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "abc123",
		CandidateSchema: "_candidate_rel_1", Namespace: "default",
	}
	spec, err := seedBuildPodOf(p, []string{"dbt", "seed", "--select", "fx"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)

	got, err := json.Marshal(spec)
	require.NoError(t, err)
	assert.JSONEq(t, seedPodSpecWithoutOverlayJSON, string(got))
	assert.Equal(t, seedPodSpecWithoutOverlayJSON, string(got),
		"a seed Job without an overlay must be byte-identical to the pre-overlay spec")
}

// seedBuildParams is a seed-build leg for the seed whose production table is
// analytics.seed_fx_rates_eur, loaded into the candidate schema.
func seedBuildParams() ValidationJobParams {
	return ValidationJobParams{
		JobName: "seedbuild-fx-rates", ReleaseID: "rel-1", NodeID: "analytics.seed_fx_rates_eur",
		ProjectName: "analytics", SchemaName: "analytics", TableName: "seed_fx_rates_eur",
		NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "abc123",
		CandidateSchema: "_candidate_rel_1", Namespace: "default",
	}
}

func TestBuildSeedBuildPodSpec_RunsAReportDependentsCheckAgainstProduction(t *testing.T) {
	setDependentsCheckEnv(t)
	p := seedBuildParams()
	p.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.ReportMode, Family: warehouse.SchemaBound, Relation: "analytics.seed_fx_rates_eur", Allowed: []string{"analytics.fx_rates_current"}}
	spec, err := seedBuildPodOf(p, []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	pre := spec.InitContainers[len(spec.InitContainers)-1]
	assert.Equal(t, model.DependentsCheckContainer, pre.Name)
	assert.Len(t, spec.InitContainers, 1, "the worker, not an init container, stages the parse cache")
	assert.Subset(t, pre.Env, []corev1.EnvVar{
		{Name: "VALIDATION_OP", Value: "dependents_check"},
		{Name: "DEPENDENTS_CHECK_MODE", Value: "report"}, {Name: "DEPENDENTS_CHECK_ENGINE_FAMILY", Value: "schema_bound"},
		{Name: "PROD_SCHEMA", Value: "analytics"}, {Name: "TABLE_NAME", Value: "seed_fx_rates_eur"},
		{Name: "DEPENDENTS_CHECK_ALLOWED", Value: `["analytics.fx_rates_current"]`}, {Name: "DEPENDENTS_CHECK_ACKNOWLEDGED", Value: `[]`},
		{Name: "NODE_ID", Value: "analytics.seed_fx_rates_eur"}})
	for _, e := range pre.Env {
		assert.NotEqual(t, "DBT_TARGET_SCHEMA", e.Name)
	}
	assert.Contains(t, spec.Containers[0].Env, corev1.EnvVar{Name: "DBT_TARGET_SCHEMA", Value: "_candidate_rel_1"})
}

// The seed-build leg runs its dependents check in report mode, whatever the
// request says, and the runner exits 0 there by itself, so the container runs
// it as its one plain command.
func TestBuildSeedBuildPodSpec_RunsTheDependentsCheckInReportModeAsAPlainCommand(t *testing.T) {
	setDependentsCheckEnv(t)
	p := seedBuildParams()
	p.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.SchemaBound, Relation: "analytics.seed_fx_rates_eur"}
	spec, err := seedBuildPodOf(p, []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	pre := spec.InitContainers[len(spec.InitContainers)-1]
	assert.Equal(t, []string{"continuo-runtime", "validation-op"}, pre.Command)
	assert.Empty(t, pre.Args)
	assert.Contains(t, pre.Env, corev1.EnvVar{Name: "DEPENDENTS_CHECK_MODE", Value: "report"})
	assert.Equal(t, seedreload.CheckMode, p.DependentsCheck.Mode, "the request's own dependents check is left as it was")
}

// A seed-build pod runs the dependents check after the overlay, and a leg
// whose request carries none gets no dependents check container.
func TestBuildSeedBuildPodSpec_TheDependentsCheckRunsAfterEveryOtherInitContainer(t *testing.T) {
	setDependentsCheckEnv(t)
	p := seedOverlayParams()
	p.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.ReportMode, Family: warehouse.LateBinding, Relation: "analytics.fx"}
	spec, err := seedBuildPodOf(p, []string{"dbt", "seed", "--select", "fx"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	names := make([]string, len(spec.InitContainers))
	for i, ic := range spec.InitContainers {
		names[i] = ic.Name
	}
	assert.Equal(t, []string{"continuo-dbt-setup", "overlay", model.DependentsCheckContainer}, names)

	spec, err = seedBuildPodOf(seedOverlayParams(), []string{"dbt", "seed", "--select", "fx"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	for _, ic := range spec.InitContainers {
		assert.NotEqual(t, model.DependentsCheckContainer, ic.Name)
	}
}

// A dependents check that cannot run is permanent, as it is on a production attempt.
func TestBuildSeedBuildPodSpec_ADependentsCheckOfNoSchemaAndTableIsPermanent(t *testing.T) {
	setDependentsCheckEnv(t)
	p := seedBuildParams()
	p.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.ReportMode, Family: warehouse.SchemaBound, Relation: "seed_fx_rates_eur"}
	_, err := seedBuildPodOf(p, []string{"dbt", "seed"}, "/project/target/partial_parse.msgpack")
	require.ErrorIs(t, err, pkgevents.ErrPermanent)
}
