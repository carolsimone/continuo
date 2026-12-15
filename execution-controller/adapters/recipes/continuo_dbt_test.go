package recipes

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// maskedCommand is command as a container with a secret role runs it: under
// mask, from the continuo-bin folder.
func maskedCommand(command ...string) []string {
	return append([]string{"/continuo-bin/mask", "--"}, command...)
}

// assertMaskSetup holds r to the setup step mask and continuo-dbt reach a pod
// by: a first init container of continuo's continuo-dbt image, with no secret
// role, that copies both programs into the continuo-bin scratch folder.
func assertMaskSetup(t *testing.T, r recipe.Recipe) {
	t.Helper()
	inits := initsOf(r)
	require.NotEmpty(t, inits)
	setup := inits[0]
	assert.Equal(t, recipe.MaskSetupContainer, setup.Name)
	assert.Equal(t, "ghcr.io/carolsimone/continuo-dbt:v1.2.3", setup.Image)
	assert.Equal(t, []string{"/mask", "install", "/continuo-bin"}, setup.Command)
	assert.Equal(t, []string{"continuo-bin /continuo-bin"}, mountsOf(setup))
	assert.Empty(t, setup.Roles, "the setup step gets no warehouse login")
	assert.Equal(t, recipe.ProfileNonroot, setup.Profile)
	assert.Contains(t, scratchNames(r), "continuo-bin")
}

// assertRunsContinuoDbt holds each container of r that names to running
// continuo-dbt from the continuo-bin folder, which it mounts read-only, under
// mask.
func assertRunsContinuoDbt(t *testing.T, r recipe.Recipe, names ...string) {
	t.Helper()
	for _, name := range names {
		c := containerNamed(t, r, name)
		assert.Contains(t, mountsOf(c), "continuo-bin /continuo-bin ro", name)
		require.GreaterOrEqual(t, len(c.Command), 3, name)
		assert.Equal(t, maskedCommand("/continuo-bin/continuo-dbt"), c.Command[:3], name)
	}
}

func TestDbtTaskPod_ALoadThatOverridesTheFullRefreshSettingGetsContinuoDbtFromContinuosImage(t *testing.T) {
	setDependentsCheckEnv(t)
	t.Setenv("CONTINUO_DBT_IMAGE", "ghcr.io/carolsimone/continuo-dbt:v1.2.3")
	r, err := dbtTaskRecipe(overridingSeedParams(), []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	assertMaskSetup(t, r)
	assertRunsContinuoDbt(t, r, "dbt-job")

	// A load that overrides nothing runs the team's seed command itself,
	// under mask, without continuo-dbt.
	plain, err := dbtTaskRecipe(seedJobParams(), []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	assertMaskSetup(t, plain)
	assert.Equal(t, maskedCommand("dbt", "seed", "--select", "seed_fx_rates_eur"), plain.Main().Command)
}

// Every seed build runs continuo-dbt, a fix's and any other, for its empty
// seed load.
func TestSeedBuildPod_EverySeedBuildGetsContinuoDbtFromContinuosImage(t *testing.T) {
	t.Setenv("CONTINUO_DBT_IMAGE", "ghcr.io/carolsimone/continuo-dbt:v1.2.3")
	r, err := seedBuildRecipe(seedOverlayParams(), []string{"dbt", "seed", "--select", "fx"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	assertMaskSetup(t, r)
	assertRunsContinuoDbt(t, r, "dbt-job")

	p := seedOverlayParams()
	p.SourceOverlayURI = ""
	plain, err := seedBuildRecipe(p, []string{"dbt", "seed", "--select", "fx"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	assertMaskSetup(t, plain)
	assertRunsContinuoDbt(t, plain, "dbt-job")
}

// Every compile gets continuo-dbt from continuo's image: the compile
// container writes the compiled code archive through it, and in a fix's
// compile every team-image container works on a copy of the project through
// it. Every container with the login runs under mask and mounts continuo-bin;
// of the others only a fix's compile-extras mounts it, which runs
// continuo-dbt with no login, outside mask.
func TestCompilePod_EveryCompileGetsContinuoDbtFromContinuosImage(t *testing.T) {
	t.Setenv("CONTINUO_DBT_IMAGE", "ghcr.io/carolsimone/continuo-dbt:v1.2.3")
	r := compileRecipeOf(t, withOverlay(withParseLeg(compileParams())))
	assertMaskSetup(t, r)
	assertRunsContinuoDbt(t, r, "compile", "parse-prod", "parse-prod-rehearsal", "parse-candidate", "parse-candidate-rehearsal")
	extras := containerNamed(t, r, "compile-extras")
	assert.Contains(t, mountsOf(extras), "continuo-bin /continuo-bin ro")
	assert.Equal(t, "/continuo-bin/continuo-dbt", extras.Command[0], "compile-extras carries no login and runs outside mask")
	for _, name := range []string{"overlay", "extras-script", "parse-prod-check", "parse-candidate-check"} {
		assert.NotContains(t, mountsOf(containerNamed(t, r, name)), "continuo-bin /continuo-bin ro", name)
	}

	r = compileRecipeOf(t, withParseLeg(compileParams()))
	assertMaskSetup(t, r)
	assertRunsContinuoDbt(t, r, "compile")
	for _, name := range []string{"parse-prod", "parse-prod-rehearsal", "parse-candidate", "parse-candidate-rehearsal"} {
		c := containerNamed(t, r, name)
		assert.Contains(t, mountsOf(c), "continuo-bin /continuo-bin ro", name)
		assert.Equal(t, maskedCommand("dbt", "parse"), c.Command[:4], name)
	}
	for _, name := range []string{"extras-script", "compile-extras", "parse-prod-check", "parse-candidate-check"} {
		assert.NotContains(t, mountsOf(containerNamed(t, r, name)), "continuo-bin /continuo-bin ro", name)
	}
}
