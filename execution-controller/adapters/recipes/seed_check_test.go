package recipes

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/commandcfg"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A release check's seed build runs the team's seed command through
// continuo-dbt, under mask, with the empty seed load of the install's engine, so the seed's
// candidate table gets production's types and no row, on every engine.
func TestSeedBuildPod_LoadsTheSeedWithNoRowsOnEveryEngine(t *testing.T) {
	t.Setenv("S3_BUCKET", "")
	for _, engine := range warehouse.Engines() {
		b := New(commandcfg.Defaults(), Timeouts{Machine: time.Hour, Start: 15 * time.Minute, Leg: 30 * time.Minute}, engine)
		r := legRecipeOf(t, b, seedBuildLeg, seedBuildParams())

		team := r.Main()
		assert.Equal(t, maskedCommand("/continuo-bin/continuo-dbt", "--workdir=/work", "--empty-seed="+engine,
			"--", "dbt", "seed", "--select", "seed_fx_rates_eur"), team.Command, engine)
		assert.Equal(t, "/work/project/target", envOf(team, "DBT_TARGET_PATH"), engine)
		assert.Contains(t, mountsOf(team), "workdir-dbt-job /work", engine)
		assert.Equal(t, []string{recipe.MaskSetupContainer}, containerNames(initsOf(r)), engine)
	}
}

// A fix's seed build lays the fix's overlay over the copy and still loads no
// row.
func TestSeedBuildPod_AFixsSeedBuildLaysTheOverlayAndLoadsNoRows(t *testing.T) {
	t.Setenv("S3_BUCKET", "")
	r := legRecipeOf(t, testBuilder(), seedBuildLeg, seedOverlayParams())

	assert.Equal(t, maskedCommand("/continuo-bin/continuo-dbt", "--workdir=/work", "--overlay=/shared/overlay",
		"--delete-list=/shared/overlay-delete-paths", "--empty-seed=postgres", "--", "dbt", "seed", "--select", "fx"),
		r.Main().Command)
	assert.Equal(t, []string{recipe.MaskSetupContainer, "overlay"}, containerNames(initsOf(r)))
}

// continuo-dbt adds its macro to the project the seed command loads, so it
// gets the command's relative --project-dir; one it cannot copy is refused
// before any Job, for good.
func TestSeedBuildPod_TheEmptySeedLoadFollowsTheSeedCommandsProjectDir(t *testing.T) {
	t.Setenv("S3_BUCKET", "")
	plan, err := seedBuildPod(seedBuildParams(), []string{"dbt", "seed", "--project-dir", "dbt"},
		"/project/dbt/target/partial_parse.msgpack", "duckdb")
	require.NoError(t, err)
	assert.Equal(t, maskedCommand("/continuo-bin/continuo-dbt", "--workdir=/work", "--empty-seed=duckdb", "--project-dir=dbt",
		"--", "dbt", "seed", "--project-dir", "dbt"), plan.pod.main.Command)

	for _, engine := range warehouse.Engines() {
		for _, command := range [][]string{
			{"dbt", "seed", "--project-dir", "/elsewhere"},
			{"dbt", "seed", "--project-dir=../up"},
		} {
			_, err := seedBuildPod(seedBuildParams(), command, "/project/target/partial_parse.msgpack", engine)
			require.ErrorIs(t, err, events.ErrPermanent, "%s: %v", engine, command)
		}
	}
}

// On Trino the empty seed load is the seed load macro's no-rows mode, whose
// run results continuo-dbt reads, so a seed command that writes none
// (--no-write-json) is refused before any Job, for good. On Postgres and
// DuckDB continuo-dbt reads no run results after the empty seed load, so such
// a command runs. (A seed command that names --target-path stops
// execution-controller at start-up, so it reaches no recipe on any engine.)
func TestSeedBuildPod_OnlyTheSeedLoadMacroNeedsTheRunResults(t *testing.T) {
	t.Setenv("S3_BUCKET", "")
	command := []string{"dbt", "seed", "--no-write-json"}
	_, err := seedBuildPod(seedBuildParams(), command, "/project/target/partial_parse.msgpack", "trino")
	require.ErrorIs(t, err, events.ErrPermanent)
	for _, engine := range []string{"postgres", "duckdb"} {
		plan, err := seedBuildPod(seedBuildParams(), command, "/project/target/partial_parse.msgpack", engine)
		require.NoError(t, err, engine)
		assert.Equal(t, maskedCommand(append([]string{"/continuo-bin/continuo-dbt", "--workdir=/work", "--empty-seed=" + engine, "--"}, command...)...),
			plan.pod.main.Command)
	}
}

// Only the seed build loads a seed with no rows: a task's seed load, the
// compile and every validation keep their own commands.
func TestNoRecipeButTheSeedBuildLoadsASeedWithNoRows(t *testing.T) {
	t.Setenv("S3_BUCKET", "")
	seedLoad, err := dbtTaskRecipe(trinoSeedParams(), []string{"dbt", "seed", "--select", "seed_fx_rates_eur"},
		"/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	recipes := []recipe.Recipe{
		seedLoad,
		legRecipeOf(t, testBuilder(), compileLeg, withParseLeg(compileParams())),
		legRecipeOf(t, testBuilder(), validationLeg, validationParams()),
	}
	for _, r := range recipes {
		for _, c := range r.Containers {
			for _, word := range c.Command {
				assert.False(t, strings.HasPrefix(word, "--empty-seed"), "%s runs %v", c.Name, c.Command)
			}
		}
	}
}

// The compile's extras step writes every seed's check file into one archive,
// which the worker stages out member by member into the release's seed checks
// folder with no stamp: the compile-extras container, which writes it, carries
// no role, and the worker stamps only what it or a container with a role
// wrote.
func TestCompilePod_TheCompileExtrasWriteTheSeedCheckFiles(t *testing.T) {
	plan, err := compilePod(compileParams(), []string{"dbt", "compile"}, []string{"dbt", "parse"})
	require.NoError(t, err)

	extras := containerNamed(t, plan.pod.recipe(), "compile-extras")
	assert.Equal(t, []string{"--seed-checks-out", "/shared/seed-checks.tar"}, extras.Command[len(extras.Command)-2:])
	i := slices.IndexFunc(plan.outputs, func(f recipe.File) bool { return f.ID == model.SeedChecksOutput })
	require.GreaterOrEqual(t, i, 0, "the seed checks archive is an output")
	assert.Equal(t, recipe.File{ID: model.SeedChecksOutput, Scratch: "shared", Name: "seed-checks.tar", Archive: true}, plan.outputs[i])
	assert.Equal(t, workerconn.FilePlace{Location: "s3://continuo/tenants/default/seed-checks/rel-1/core/", Output: true, Folder: true},
		plan.files[model.SeedChecksOutput])
}

// checkSeedParams is the check of seed core.fx in release rel-1, whose check
// file the release's compile copied.
func checkSeedParams() legParams {
	return legParams{
		TenantID: "default",
		JobName:  "validate-fx-rel-1", ReleaseID: "rel-1", NodeID: "core.fx",
		ProjectName: "core", SchemaName: "analytics", TableName: "fx",
		NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "abc123",
		CandidateSchema:      "_candidate_rel_1",
		ValidationOp:         string(pkg_model.ValidationOpCheckSeed),
		CandidateArtifactURI: "s3://continuo/tenants/default/seed-checks/rel-1/core/seed.core.fx.json",
	}
}

// A seed's check stages the seed's check file, which names no stamp since a
// container with no role wrote it, and continuo's runtime reads it at
// SEED_CHECK_PATH only as data; it runs with the seed's project's own login,
// which owns its candidate table.
func TestValidationPod_ASeedsCheckStagesItsSeedCheckFile(t *testing.T) {
	plan, err := validationPod(checkSeedParams())
	require.NoError(t, err)
	main := plan.pod.recipe().Main()

	assert.Equal(t, "check_seed", envOf(main, "VALIDATION_OP"))
	assert.Equal(t, "/candidate/seed.json", envOf(main, "SEED_CHECK_PATH"))
	assert.Equal(t, wantLogin(), main.Roles)
	assert.Equal(t, []recipe.File{{ID: model.CandidateInput, Scratch: "candidate", Name: "seed.json"}}, plan.inputs)
	assert.Equal(t, "s3://continuo/tenants/default/seed-checks/rel-1/core/seed.core.fx.json", plan.files[model.CandidateInput].Location)
}

// A seed of a project the release check did not compile has no check file:
// its check stages nothing and only confirms its table is empty.
func TestValidationPod_ASeedsCheckWithoutACheckFileStagesNothing(t *testing.T) {
	p := checkSeedParams()
	p.CandidateArtifactURI = ""
	plan, err := validationPod(p)
	require.NoError(t, err)

	assert.Empty(t, plan.inputs)
	assert.Empty(t, envOf(plan.pod.recipe().Main(), "SEED_CHECK_PATH"))
}

func TestValidationPod_ASeedCheckFileOfAnotherShapeIsRefusedForGood(t *testing.T) {
	p := checkSeedParams()
	p.CandidateArtifactURI = "s3://continuo/tenants/default/projects/core/rel-1/compiled/seed.core.fx.json"
	_, err := validationPod(p)
	require.ErrorIs(t, err, events.ErrPermanent)
}
