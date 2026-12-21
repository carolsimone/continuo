package recipes

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSeedBuildPod_TeamImageDbtSeedIntoCandidate(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	c := testBuilder()
	p := legParams{
		JobName: "seedbuild-fx", ReleaseID: "r", NodeID: "seed.core.fx",
		ProjectName: "core", SchemaName: "analytics", TableName: "fx",
		NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "abc123",
		CandidateSchema: "_candidate_r",
	}
	ctr := legRecipeOf(t, c, seedBuildLeg, p).Main()
	assert.Equal(t, "carolsimone/core:abc123", ctr.Image) // team image, not dbt-base
	assert.Equal(t, maskedCommand("/continuo-bin/continuo-dbt", "--workdir=/work", "--empty-seed=postgres", "--",
		"dbt", "seed", "--select", "fx"), ctr.Command)
	assert.Equal(t, "_candidate_r", envOf(ctr, "DBT_TARGET_SCHEMA"))
}

func TestSeedBuildPod_EmptyImageTagErrors(t *testing.T) {
	c := testBuilder()
	p := legParams{JobName: "x", ProjectName: "core", TableName: "fx",
		NodeType: pkg_model.NodeTypeDbtSeed, CandidateSchema: "_candidate_r"}
	require.Error(t, legErr(c, seedBuildLeg, p))
}

// seedOverlayParams returns seed-build params for the release check
// of a fix to a team's seed CSV.
func seedOverlayParams() legParams {
	return legParams{
		TenantID: "default",
		JobName:  "seedbuild-fx-verify", ReleaseID: "verify-rel-1-core-a1", NodeID: "seed.core.fx",
		ProjectName: "core", SchemaName: "analytics", TableName: "fx",
		NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "abc123",
		CandidateSchema:  "_candidate_verify_rel_1",
		SourceOverlayURI: "s3://continuo/core/verify-rel-1-core-a1/source-overlay.tar.gz",
	}
}

// TestSeedBuildPod_SourceOverlayStagesProjectInWorkdir verifies the
// seed leg gets the same overlay treatment as the compile leg: the worker
// stages the fix's overlay into the shared folder, an "overlay" initContainer
// with no storage keys lays the proposed source out in /shared/overlay and the
// paths the fix removes in /shared/overlay-delete-paths, and the team image's seed
// command stages the project into the writable workdir scratch folder, lays the
// proposed files over the copy, removes the listed paths from it, and runs dbt
// from there. Without this,
// a proposed fix to a seed CSV is verified against the very file it replaces
// and can never pass.
func TestSeedBuildPod_SourceOverlayStagesProjectInWorkdir(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	t.Setenv("S3_BUCKET", "")
	c := testBuilder()
	p := seedOverlayParams()
	plan, err := legPlanOf(c, seedBuildLeg, p)
	require.NoError(t, err)
	spec := plan.pod.recipe()

	require.Equal(t, []string{recipe.MaskSetupContainer, "overlay"}, containerNames(initsOf(spec)),
		"the setup step copies mask and continuo-dbt from continuo's image, then the overlay is laid out")
	assert.Equal(t, []recipe.File{{ID: "overlay", Scratch: "shared", Name: "overlay.tar.gz", CacheKey: "overlay/core/verify-rel-1-core-a1"}},
		plan.inputs, "the worker stages the overlay, required, into the shared folder, one copy for every Job of the release")
	assert.Equal(t, p.SourceOverlayURI, plan.files["overlay"].Location)
	overlay := initsOf(spec)[1]
	assert.Equal(t, "overlay", overlay.Name)
	assert.Equal(t, "carolsimone/s3-sidecar:latest", overlay.Image)
	assert.Equal(t, []string{"python", "/overlay_unpacker.py"}, overlay.Command)
	assert.Equal(t, "/shared/overlay.tar.gz", envOf(overlay, "OVERLAY_ARCHIVE"))
	assert.Equal(t, "/shared/overlay", envOf(overlay, "OVERLAY_DEST"))
	assert.Equal(t, "/shared/overlay-delete-paths", envOf(overlay, "OVERLAY_DELETE_LIST"),
		"the delete list lies outside /shared/overlay, so staging never copies it into the project")
	assert.Equal(t, []string{"shared /shared"}, mountsOf(overlay))
	assert.Len(t, overlay.Env, 3, "the overlay container holds no storage keys")

	team := spec.Main()
	assert.Equal(t, maskedCommand("/continuo-bin/continuo-dbt", "--workdir=/work", "--overlay=/shared/overlay",
		"--delete-list=/shared/overlay-delete-paths", "--empty-seed=postgres", "--", "dbt", "seed", "--select", "fx"), team.Command,
		"one plain command: continuo-dbt, under mask, runs the seed command against a copy that holds the overlay, never against the image's own project dir")

	assert.Contains(t, mountsOf(team), "shared /shared", "the team container must see /shared to read the overlay")
	assert.Contains(t, mountsOf(team), "workdir-dbt-job /work", "the team container needs a writable workdir to stage into")
	assert.Contains(t, spec.Scratch, "shared")
	assert.Contains(t, spec.Scratch, "workdir-dbt-job", "the workdir is a scratch folder")
}

// TestSeedBuildPod_OverlayAndParseCacheCoexist verifies that when both
// the overlay and the candidate parse cache apply, the worker stages both and
// both volumes/mounts survive — neither leg overwrites the other's wiring.
func TestSeedBuildPod_OverlayAndParseCacheCoexist(t *testing.T) {
	t.Setenv("S3_BUCKET", "continuo")
	plan, err := seedBuildPod(seedOverlayParams(),
		[]string{"dbt", "seed", "--select", "fx"}, "/project/target/partial_parse.msgpack", "postgres")
	require.NoError(t, err)
	spec := plan.pod.recipe()

	assert.Equal(t, []string{recipe.MaskSetupContainer, "overlay"}, containerNames(initsOf(spec)))
	ids := []string{}
	for _, f := range plan.inputs {
		ids = append(ids, f.ID)
	}
	assert.Equal(t, []string{"overlay", "parse-cache"}, ids, "the worker stages both before the containers that read them")

	assert.ElementsMatch(t, []string{"shared", "workdir-dbt-job", "parse-cache", "dbt-logs", "continuo-bin"}, scratchNames(spec))

	mountNames := []string{}
	for _, m := range spec.Main().Mounts {
		if !isTmpScratch(m.Scratch) {
			mountNames = append(mountNames, m.Scratch)
		}
	}
	assert.ElementsMatch(t, []string{"shared", "workdir-dbt-job", "parse-cache", "dbt-logs", "continuo-bin"}, mountNames)
	assert.Equal(t, maskedCommand("/continuo-bin/continuo-dbt", "--workdir=/work", "--overlay=/shared/overlay",
		"--delete-list=/shared/overlay-delete-paths", "--empty-seed=postgres", "--", "dbt", "seed", "--select", "fx"), spec.Main().Command)
	assert.Equal(t, "/work/project/target", envOf(spec.Main(), "DBT_TARGET_PATH"),
		"dbt writes its target into continuo-dbt's copy of the project, which holds the staged parse cache")
}

// A seed build of a release without a fix's source overlay: the setup step
// copies mask and continuo-dbt, and the dbt container runs the seed command
// through continuo-dbt, under mask, with the empty seed load, with the project's login and its scratch folders
// for its target, its log, the workdir, the program and its temporary files.
// A fix's overlay is additive, never a rewrite of it.
func TestSeedBuildPod_NoOverlayIsTheOrdinarySeedBuild(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	t.Setenv("S3_BUCKET", "")
	t.Setenv("CONTINUO_DBT_IMAGE", "ghcr.io/carolsimone/continuo-dbt:v1")
	p := legParams{
		JobName: "seedbuild-fx", ReleaseID: "rel-1", NodeID: "seed.core.fx",
		ProjectName: "core", SchemaName: "analytics", TableName: "fx",
		NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "abc123",
		CandidateSchema: "_candidate_rel_1",
	}
	got, err := seedBuildRecipe(p, []string{"dbt", "seed", "--select", "fx"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)

	assert.Equal(t, recipe.Recipe{
		Version: recipe.Version,
		Scratch: []string{"parse-cache", "dbt-logs", "workdir-dbt-job", "continuo-bin", "tmp-mask-setup", "tmp-dbt-job"},
		Containers: []recipe.Container{{
			Name: recipe.MaskSetupContainer, Init: true, Image: "ghcr.io/carolsimone/continuo-dbt:v1",
			Command: []string{"/mask", "install", "/continuo-bin"},
			Mounts:  []recipe.Mount{{Scratch: "continuo-bin", Path: "/continuo-bin"}, {Scratch: "tmp-mask-setup", Path: "/tmp"}},
			Profile: recipe.ProfileNonroot,
		}, {
			Name: "dbt-job", Image: "carolsimone/core:abc123",
			Command: maskedCommand("/continuo-bin/continuo-dbt", "--workdir=/work", "--empty-seed=postgres", "--", "dbt", "seed", "--select", "fx"),
			Env: []recipe.EnvVar{
				{Name: "RELEASE_ID", Value: "rel-1"}, {Name: "NODE_ID", Value: "seed.core.fx"},
				{Name: "PROJECT_NAME", Value: "core"}, {Name: "SCHEMA", Value: "analytics"},
				{Name: "TABLE_NAME", Value: "fx"}, {Name: "JOB_NAME", Value: "seedbuild-fx"},
				{Name: "DBT_TARGET_SCHEMA", Value: "_candidate_rel_1"},
				{Name: "DBT_TARGET_PATH", Value: "/work/project/target"}, {Name: "DBT_LOG_PATH", Value: "/dbt-logs"},
				{Name: "DO_NOT_TRACK", Value: "1"}, {Name: "DBT_SEND_ANONYMOUS_USAGE_STATS", Value: "false"},
			},
			Roles: []recipe.Role{ownLogin},
			Mounts: []recipe.Mount{{Scratch: "parse-cache", Path: "/project/target"}, {Scratch: "dbt-logs", Path: "/dbt-logs"},
				{Scratch: "workdir-dbt-job", Path: "/work"}, {Scratch: "continuo-bin", Path: "/continuo-bin", ReadOnly: true},
				{Scratch: "tmp-dbt-job", Path: "/tmp"}},
			Profile: recipe.ProfileBase,
		}},
	}, got)
}

// seedBuildParams is a seed-build leg for the seed whose production table is
// analytics.seed_fx_rates_eur, loaded into the candidate schema.
func seedBuildParams() legParams {
	return legParams{
		TenantID: "default",
		JobName:  "seedbuild-fx-rates", ReleaseID: "rel-1", NodeID: "analytics.seed_fx_rates_eur",
		ProjectName: "analytics", SchemaName: "analytics", TableName: "seed_fx_rates_eur",
		NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "abc123",
		CandidateSchema: "_candidate_rel_1",
	}
}

func TestSeedBuildPod_RunsAReportDependentsCheckAgainstProduction(t *testing.T) {
	setDependentsCheckEnv(t)
	p := seedBuildParams()
	p.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.ReportMode, Family: warehouse.SchemaBound, Relation: "analytics.seed_fx_rates_eur", Allowed: []string{"analytics.fx_rates_current"}}
	spec, err := seedBuildRecipe(p, []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	inits := initsOf(spec)
	pre := inits[len(inits)-1]
	assert.Equal(t, model.DependentsCheckContainer, pre.Name)
	assert.Equal(t, []string{recipe.MaskSetupContainer, model.DependentsCheckContainer}, containerNames(inits),
		"the worker, not an init container, stages the parse cache")
	assert.Subset(t, pre.Env, []recipe.EnvVar{
		{Name: "VALIDATION_OP", Value: "dependents_check"},
		{Name: "DEPENDENTS_CHECK_MODE", Value: "report"}, {Name: "DEPENDENTS_CHECK_ENGINE_FAMILY", Value: "schema_bound"},
		{Name: "PROD_SCHEMA", Value: "analytics"}, {Name: "TABLE_NAME", Value: "seed_fx_rates_eur"},
		{Name: "DEPENDENTS_CHECK_ALLOWED", Value: `["analytics.fx_rates_current"]`}, {Name: "DEPENDENTS_CHECK_ACKNOWLEDGED", Value: `[]`},
		{Name: "NODE_ID", Value: "analytics.seed_fx_rates_eur"}})
	for _, e := range pre.Env {
		assert.NotEqual(t, "DBT_TARGET_SCHEMA", e.Name)
	}
	assert.Contains(t, spec.Main().Env, recipe.EnvVar{Name: "DBT_TARGET_SCHEMA", Value: "_candidate_rel_1"})
}

// The seed-build leg runs its dependents check in report mode, whatever the
// request says, and the runner exits 0 there by itself, so the container runs
// it as its one plain command, under mask.
func TestSeedBuildPod_RunsTheDependentsCheckInReportModeAsAPlainCommand(t *testing.T) {
	setDependentsCheckEnv(t)
	p := seedBuildParams()
	p.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.SchemaBound, Relation: "analytics.seed_fx_rates_eur"}
	spec, err := seedBuildRecipe(p, []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	inits := initsOf(spec)
	pre := inits[len(inits)-1]
	assert.Equal(t, maskedCommand("continuo-runtime", "validation-op"), pre.Command)
	assert.Contains(t, pre.Env, recipe.EnvVar{Name: "DEPENDENTS_CHECK_MODE", Value: "report"})
	assert.Equal(t, seedreload.CheckMode, p.DependentsCheck.Mode, "the request's own dependents check is left as it was")
}

// A seed-build pod runs the dependents check after the overlay, and a leg
// whose request carries none gets no dependents check container.
func TestSeedBuildPod_TheDependentsCheckRunsAfterEveryOtherInitContainer(t *testing.T) {
	setDependentsCheckEnv(t)
	p := seedOverlayParams()
	p.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.ReportMode, Family: warehouse.LateBinding, Relation: "analytics.fx"}
	spec, err := seedBuildRecipe(p, []string{"dbt", "seed", "--select", "fx"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	assert.Equal(t, []string{recipe.MaskSetupContainer, "overlay", model.DependentsCheckContainer}, containerNames(initsOf(spec)))

	spec, err = seedBuildRecipe(seedOverlayParams(), []string{"dbt", "seed", "--select", "fx"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	for _, c := range spec.Containers {
		assert.NotEqual(t, model.DependentsCheckContainer, c.Name)
	}
}

// A dependents check that cannot run is permanent, as it is on a production attempt.
func TestSeedBuildPod_ADependentsCheckOfNoSchemaAndTableIsPermanent(t *testing.T) {
	setDependentsCheckEnv(t)
	p := seedBuildParams()
	p.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.ReportMode, Family: warehouse.SchemaBound, Relation: "seed_fx_rates_eur"}
	_, err := seedBuildRecipe(p, []string{"dbt", "seed"}, "/project/target/partial_parse.msgpack")
	require.ErrorIs(t, err, pkgevents.ErrPermanent)
}
