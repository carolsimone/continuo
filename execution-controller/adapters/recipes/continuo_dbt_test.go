package recipes

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// assertContinuoDbtSetup holds r to the setup step continuo-dbt reaches a pod
// by: a first init container of continuo's continuo-dbt image that copies the
// program into the continuo-bin scratch folder, which each container of teams
// mounts read-only and runs the program from.
func assertContinuoDbtSetup(t *testing.T, r recipe.Recipe, teams ...string) {
	t.Helper()
	inits := initsOf(r)
	require.NotEmpty(t, inits)
	setup := inits[0]
	assert.Equal(t, "continuo-dbt-setup", setup.Name)
	assert.Equal(t, "ghcr.io/carolsimone/continuo-dbt:v1.2.3", setup.Image)
	assert.Equal(t, []string{"/continuo-dbt", "install", "/continuo-bin/continuo-dbt"}, setup.Command)
	assert.Equal(t, []string{"continuo-bin /continuo-bin"}, mountsOf(setup))
	assert.Empty(t, setup.Roles, "the setup step gets no warehouse login")
	assert.Equal(t, recipe.ProfileNonroot, setup.Profile)
	assert.Contains(t, scratchNames(r), "continuo-bin")
	for _, name := range teams {
		c := containerNamed(t, r, name)
		assert.Contains(t, mountsOf(c), "continuo-bin /continuo-bin ro", name)
		assert.Equal(t, "/continuo-bin/continuo-dbt", c.Command[0], name)
	}
}

func assertNoContinuoDbtSetup(t *testing.T, r recipe.Recipe) {
	t.Helper()
	assert.NotContains(t, containerNames(r.Containers), "continuo-dbt-setup")
	assert.NotContains(t, scratchNames(r), "continuo-bin")
}

func TestDbtTaskPod_ALoadThatOverridesTheFullRefreshSettingGetsContinuoDbtFromContinuosImage(t *testing.T) {
	setDependentsCheckEnv(t)
	t.Setenv("CONTINUO_DBT_IMAGE", "ghcr.io/carolsimone/continuo-dbt:v1.2.3")
	r, err := dbtTaskRecipe(overridingSeedParams(), []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	assertContinuoDbtSetup(t, r, "dbt-job")

	plain, err := dbtTaskRecipe(seedJobParams(), []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	assertNoContinuoDbtSetup(t, plain)
}

// Every seed build runs continuo-dbt, a fix's and any other, for its empty
// seed load.
func TestSeedBuildPod_EverySeedBuildGetsContinuoDbtFromContinuosImage(t *testing.T) {
	t.Setenv("CONTINUO_DBT_IMAGE", "ghcr.io/carolsimone/continuo-dbt:v1.2.3")
	r, err := seedBuildRecipe(seedOverlayParams(), []string{"dbt", "seed", "--select", "fx"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	assertContinuoDbtSetup(t, r, "dbt-job")

	p := seedOverlayParams()
	p.SourceOverlayURI = ""
	plain, err := seedBuildRecipe(p, []string{"dbt", "seed", "--select", "fx"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	assertContinuoDbtSetup(t, plain, "dbt-job")
}

// Every compile gets continuo-dbt from continuo's image: the compile
// container writes the compiled code archive through it, and in a fix's
// compile every team-image container works on a copy of the project through
// it. No other container mounts the program.
func TestCompilePod_EveryCompileGetsContinuoDbtFromContinuosImage(t *testing.T) {
	t.Setenv("CONTINUO_DBT_IMAGE", "ghcr.io/carolsimone/continuo-dbt:v1.2.3")
	r := compileRecipeOf(t, withOverlay(withParseLeg(compileParams())))
	assertContinuoDbtSetup(t, r, "compile", "compile-extras", "parse-prod", "parse-prod-rehearsal",
		"parse-candidate", "parse-candidate-rehearsal")
	for _, name := range []string{"overlay", "extras-script", "parse-prod-check", "parse-candidate-check"} {
		assert.NotContains(t, mountsOf(containerNamed(t, r, name)), "continuo-bin /continuo-bin ro", name)
	}

	r = compileRecipeOf(t, withParseLeg(compileParams()))
	assertContinuoDbtSetup(t, r, "compile")
	for _, name := range []string{"extras-script", "compile-extras", "parse-prod", "parse-prod-rehearsal", "parse-prod-check",
		"parse-candidate", "parse-candidate-rehearsal", "parse-candidate-check"} {
		assert.NotContains(t, mountsOf(containerNamed(t, r, name)), "continuo-bin /continuo-bin ro", name)
	}
}
