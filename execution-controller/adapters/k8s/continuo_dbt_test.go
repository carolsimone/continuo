package k8s

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

// assertDbtProgramSetup holds spec to the setup step continuo-dbt reaches a
// pod by: a first init container of continuo's continuo-dbt image that copies
// the program into the continuo-bin emptyDir, which each container of teams
// mounts read-only and runs the program from.
func assertDbtProgramSetup(t *testing.T, spec corev1.PodSpec, teams ...string) {
	t.Helper()
	require.NotEmpty(t, spec.InitContainers)
	setup := spec.InitContainers[0]
	assert.Equal(t, "continuo-dbt-setup", setup.Name)
	assert.Equal(t, "ghcr.io/carolsimone/continuo-dbt:v1.2.3", setup.Image)
	assert.Equal(t, []string{"/continuo-dbt", "install", "/continuo-bin/continuo-dbt"}, setup.Command)
	assert.Equal(t, []string{"continuo-bin /continuo-bin"}, mountsOf(setup))
	assert.Empty(t, setup.EnvFrom, "the setup step gets no warehouse login")
	assert.Equal(t, continuoImageSecurityContext(), setup.SecurityContext)
	assert.Contains(t, volumeNames(spec), "continuo-bin")
	for _, v := range spec.Volumes {
		if v.Name == "continuo-bin" {
			assert.NotNil(t, v.EmptyDir)
		}
	}
	for _, name := range teams {
		c := containerNamed(t, spec, name)
		assert.Contains(t, mountsOf(c), "continuo-bin /continuo-bin ro", name)
		assert.Equal(t, "/continuo-bin/continuo-dbt", c.Command[0], name)
	}
}

func assertNoDbtProgramSetup(t *testing.T, spec corev1.PodSpec) {
	t.Helper()
	assert.NotContains(t, containerNames(slices.Concat(spec.InitContainers, spec.Containers)), "continuo-dbt-setup")
	assert.NotContains(t, volumeNames(spec), "continuo-bin")
}

func TestBuildPodSpec_ALoadThatOverridesTheFullRefreshSettingGetsContinuoDbtFromContinuosImage(t *testing.T) {
	setDependentsCheckEnv(t)
	t.Setenv("CONTINUO_DBT_IMAGE", "ghcr.io/carolsimone/continuo-dbt:v1.2.3")
	spec, err := buildPodSpec(overridingSeedParams(), []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	assertDbtProgramSetup(t, spec, "dbt-job")

	plain, err := buildPodSpec(seedJobParams(), []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	assertNoDbtProgramSetup(t, plain)
}

func TestBuildSeedBuildPodSpec_AFixsSeedBuildGetsContinuoDbtFromContinuosImage(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	t.Setenv("CONTINUO_DBT_IMAGE", "ghcr.io/carolsimone/continuo-dbt:v1.2.3")
	spec, err := buildSeedBuildPodSpec(seedOverlayParams(), []string{"dbt", "seed", "--select", "fx"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	assertDbtProgramSetup(t, spec, "dbt-job")

	p := seedOverlayParams()
	p.SourceOverlayURI = ""
	plain, err := buildSeedBuildPodSpec(p, []string{"dbt", "seed", "--select", "fx"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	assertNoDbtProgramSetup(t, plain)
}

func TestBuildCompilePodSpec_AFixsCompileGetsContinuoDbtFromContinuosImage(t *testing.T) {
	t.Setenv("CONTINUO_DBT_IMAGE", "ghcr.io/carolsimone/continuo-dbt:v1.2.3")
	spec := compilePod(t, withOverlay(withParseLeg(compileParams())))
	assertDbtProgramSetup(t, spec, "compile", "compile-extras", "parse-prod", "parse-prod-rehearsal",
		"parse-candidate", "parse-candidate-rehearsal")
	for _, name := range []string{"overlay", "extras-script", "parse-prod-check", "parse-candidate-check", "upload"} {
		assert.NotContains(t, mountsOf(containerNamed(t, spec, name)), "continuo-bin /continuo-bin ro", name)
	}

	assertNoDbtProgramSetup(t, compilePod(t, withParseLeg(compileParams())))
}

// Without CONTINUO_DBT_IMAGE the setup step runs the image a local cluster
// loads, continuo-dbt:latest, under DOCKERHUB_USERNAME when it is set.
func TestContinuoDbtImage_DefaultsToTheLocalImage(t *testing.T) {
	t.Setenv("CONTINUO_DBT_IMAGE", "")
	t.Setenv("DOCKERHUB_USERNAME", "")
	assert.Equal(t, "continuo-dbt:latest", continuoDbtImage())
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	assert.Equal(t, "carolsimone/continuo-dbt:latest", continuoDbtImage())
}
