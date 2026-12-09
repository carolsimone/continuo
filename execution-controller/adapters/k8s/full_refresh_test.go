package k8s

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

// overridingSeedParams is the Job of an operator's full refresh of the fx seed
// whose +full_refresh: false keeps its table: the plain seed command, its
// check-mode dependents check and the override.
func overridingSeedParams() JobParams {
	p := seedJobParams()
	p.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.SchemaBound,
		Relation: "analytics.seed_fx_rates_eur", Allowed: []string{"analytics.fx_rates_current"}, Acknowledged: []string{}}
	p.OverridesFullRefreshSetting = true
	return p
}

func teamEnv(c corev1.Container) map[string]string {
	out := map[string]string{}
	for _, e := range c.Env {
		out[e.Name] = e.Value
	}
	return out
}

// The team container of a load that overrides the seed's full refresh setting
// runs one plain command, continuo-dbt from continuo's own image, which copies the
// project into the workdir, adds its full refresh macro for the seed's relation,
// runs the team's own seed command there and checks that dbt created the table.
// The dependents check still runs last before it, and the pod spec carries no
// macro and no script.
func TestBuildPodSpec_ALoadThatOverridesTheFullRefreshSettingRunsContinuoDbt(t *testing.T) {
	setDependentsCheckEnv(t)
	seedCmd := []string{"customname-dbt", "seed", "--select", "seed_fx_rates_eur"}
	spec, err := buildPodSpec(overridingSeedParams(), seedCmd, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)

	assert.Equal(t, model.DependentsCheckContainer, spec.InitContainers[len(spec.InitContainers)-1].Name)
	team := spec.Containers[0]
	assert.Equal(t, []string{"/continuo-bin/continuo-dbt", "--workdir=/work", "--full-refresh=analytics.seed_fx_rates_eur", "--",
		"customname-dbt", "seed", "--select", "seed_fx_rates_eur"}, team.Command)

	env := teamEnv(team)
	assert.Equal(t, "/work/project/target", env["DBT_TARGET_PATH"], "dbt writes its run results where continuo-dbt reads them")
	for name, value := range env {
		assert.False(t, strings.HasPrefix(name, "CONTINUO_"), "the pod spec carries no macro, script or step setting: %s", name)
		assert.NotContains(t, value, "should_full_refresh", name)
	}
	assert.Equal(t, "a1c3e5f7-2b4d-4f60-8a1c-3e5f7b9d1a2c", env["TASK_ID"], "the ordinary dbt env stays")
	assert.Empty(t, team.TerminationMessagePath, "Kubernetes' default path, /dev/termination-log, where continuo-dbt writes its refusal")
	assert.Empty(t, team.TerminationMessagePolicy, "Kubernetes' default policy reads that file")
	assert.Contains(t, team.VolumeMounts, workdirVolumeMount(team.Name))
	assert.Contains(t, spec.Volumes, workdirVolume(team.Name))
	assert.Contains(t, team.VolumeMounts, corev1.VolumeMount{Name: "parse-cache", MountPath: "/project/target"},
		"the hydrated parse cache is copied into the workdir with the project")
}

// A seed command with a relative --project-dir loads that project, so
// continuo-dbt adds the macro there. Every option is written --option=value,
// so a value that starts with "-" stays a value.
func TestBuildPodSpec_TheOverrideNamesTheSeedCommandsProjectDir(t *testing.T) {
	setDependentsCheckEnv(t)
	seedCmd := []string{"dbt", "seed", "--project-dir=dbt", "--select", "seed_fx_rates_eur"}
	spec, err := buildPodSpec(overridingSeedParams(), seedCmd, "/project/dbt/target/partial_parse.msgpack")
	require.NoError(t, err)
	assert.Equal(t, []string{"/continuo-bin/continuo-dbt", "--workdir=/work", "--full-refresh=analytics.seed_fx_rates_eur",
		"--project-dir=dbt", "--", "dbt", "seed", "--project-dir=dbt", "--select", "seed_fx_rates_eur"}, spec.Containers[0].Command)
}

// A seed's load that overrides nothing runs the team's command as it is, with
// dbt's target in the project's own target folder, the scratch folder that
// holds the parse cache, rather than in a copy of the project.
func TestBuildPodSpec_ALoadThatOverridesNothingRunsTheCommandAsItIs(t *testing.T) {
	setDependentsCheckEnv(t)
	p := overridingSeedParams()
	p.OverridesFullRefreshSetting = false
	spec, err := buildPodSpec(p, []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	assert.Equal(t, []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, spec.Containers[0].Command)
	assert.Equal(t, "/project/target", teamEnv(spec.Containers[0])["DBT_TARGET_PATH"])
}

// The override a seed's dispatch carries reaches the Job the Deployer creates.
func TestDeploy_TheOverrideOfTheFullRefreshSettingReachesItsJob(t *testing.T) {
	setDependentsCheckEnv(t)
	client := newValidationTestClient()
	spec := attemptSpec(pkg_model.NodeTypeDbtSeed, "v42")
	spec.SchemaName, spec.TableName = "analytics", "seed_fx_rates_eur"
	spec.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.SchemaBound, Relation: "analytics.fx_rates_eur"}
	spec.OverridesFullRefreshSetting = true

	require.NoError(t, NewDeployer(client, "default", 0, 0).Deploy(t.Context(), spec))

	team := fetchJob(t, client, "default", spec.JobName).Spec.Template.Spec.Containers[0]
	assert.Equal(t, []string{"/continuo-bin/continuo-dbt", "--workdir=/work", "--full-refresh=analytics.fx_rates_eur"}, team.Command[:3],
		"the dependents check's relation, which an alias makes differ from the table name")
}

// The override without a dependents check cannot name the relation dbt
// writes, so the Job is never built.
func TestBuildPodSpec_TheOverrideWithoutADependentsCheckIsPermanent(t *testing.T) {
	setDependentsCheckEnv(t)
	p := overridingSeedParams()
	p.DependentsCheck = nil
	_, err := buildPodSpec(p, []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
	require.ErrorIs(t, err, pkgevents.ErrPermanent)
}

// programDir is the folder builtProgram builds into; TestMain makes it and
// removes it once the tests end.
var programDir string

// builtProgram builds continuo-dbt (cmd/continuo-dbt) once for the tests that
// run the command execution-controller builds against the real program.
var builtProgram = sync.OnceValues(func() (string, error) {
	out := filepath.Join(programDir, "continuo-dbt")
	build := exec.Command("go", "build", "-o", out, "github.com/carolsimone/continuo/execution-controller/cmd/continuo-dbt") //nolint:gosec // G204: builds the program into the tests' own temp folder
	if msg, err := build.CombinedOutput(); err != nil {
		return "", fmt.Errorf("go build continuo-dbt: %w: %s", err, msg)
	}
	return out, nil
})

// fullRefreshRun runs, as the pod would, the team container's command of a load
// that overrides the seed's full refresh setting, with the real continuo-dbt
// (at continuo-bin under the root, as the setup step copies it) and a fake dbt,
// in a project directory under a temporary root that stands in for the image,
// with work in place of /work. projectDir is the relative
// --project-dir seedCmd names (empty for none). It returns the exit status, the
// termination message and the project's copy.
func fullRefreshRun(t *testing.T, project map[string]string, dbt string, seedCmd []string, projectDir string) (int, string, string) {
	t.Helper()
	return seedMacrosRun(t, project, dbt, seedCmd, projectDir, seedMacros{fullRefreshRelation: "analytics.seed_fx_rates_eur"})
}

// seedMacrosRun runs, as the pod would, the team container's command of a load
// continuo-dbt adds macros to, as fullRefreshRun describes, with macros.
func seedMacrosRun(t *testing.T, project map[string]string, dbt string, seedCmd []string, projectDir string, macros seedMacros) (int, string, string) {
	t.Helper()
	// The program copies the physical working directory, so the root is
	// physical too (macOS links /tmp to /private/tmp).
	root, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	proj := filepath.Join(root, "image", "project")
	for name, body := range project {
		require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(proj, name)), 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(proj, name), []byte(body), 0o600))
	}
	bin := filepath.Join(root, "bin")
	require.NoError(t, os.MkdirAll(bin, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "dbt"), []byte("#!/bin/sh\n"+dbt), 0o755)) //nolint:gosec // G306: the fake dbt must be executable
	program, err := builtProgram()
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Join(root, "continuo-bin"), 0o750))
	require.NoError(t, os.Symlink(program, filepath.Join(root, "continuo-bin", "continuo-dbt")))
	work := filepath.Join(root, "work")
	termination := filepath.Join(root, "termination-log")

	// argv[0], /continuo-bin/continuo-dbt, is under the root that stands in for the pod.
	argv := seedMacrosCommand(work, seedCmd, projectDir, macros)
	cmd := exec.Command(filepath.Join(root, argv[0]), argv[1:]...) //nolint:gosec // G204: the command under test
	cmd.Dir = proj
	cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
		"CONTINUO_DBT_TERMINATION_LOG="+termination,
		"DBT_TARGET_PATH="+targetPath(work, filepath.Join(proj, projectDir, "target", "partial_parse.msgpack")))
	out, err := cmd.CombinedOutput()
	code := 0
	if err != nil {
		var exit *exec.ExitError
		require.ErrorAs(t, err, &exit, string(out))
		code = exit.ExitCode()
	}
	msg, _ := os.ReadFile(termination) //nolint:gosec // G304: a file of the test's temporary root
	return code, string(msg), filepath.Join(work, proj)
}

// fakeDbt writes run results for the seed with code, as dbt's seed
// materialization reports CREATE when should_full_refresh() answered yes, once
// the full refresh macro is in the project's macros.
func fakeDbt(code string) string {
	results, _ := json.Marshal(map[string]any{"results": []map[string]any{{
		"unique_id": "seed.finance.seed_fx_rates_eur", "status": "success",
		"relation_name":    `"warehouse"."analytics"."seed_fx_rates_eur"`,
		"adapter_response": map[string]any{"_message": code + " 2", "code": code, "rows_affected": 2},
	}}})
	return "mkdir -p \"$DBT_TARGET_PATH\" && grep -rlq CONTINUO_FULL_REFRESH_RELATION macros && echo '" + string(results) + "' > \"$DBT_TARGET_PATH/run_results.json\"\n"
}

var (
	plainProject = map[string]string{
		"dbt_project.yml":             "name: finance\nprofile: default\n",
		"seeds/seed_fx_rates_eur.csv": "id\n1\n2\n",
	}
	plainSeed = []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}
)

// The command execution-controller builds is the one continuo-dbt runs: the
// load runs in a copy of the project that holds the full refresh macro, the
// image's project is never changed, and a dbt that created the table passes.
func TestFullRefreshCommand_ContinuoDbtLoadsInACopyThatHoldsTheMacro(t *testing.T) {
	code, msg, copied := fullRefreshRun(t, plainProject, fakeDbt("CREATE"), plainSeed, "")
	assert.Equal(t, 0, code, msg)
	assert.Empty(t, msg)
	assert.FileExists(t, filepath.Join(copied, "macros", "continuo_full_refresh.sql"))
}

// A dbt that kept the table fails the check, which names
// seed_full_refresh_kept_table on the termination message.
func TestFullRefreshCommand_ALoadThatKeptTheTableNamesItsReason(t *testing.T) {
	code, msg, _ := fullRefreshRun(t, plainProject, fakeDbt("INSERT"), plainSeed, "")
	assert.Equal(t, 3, code)
	assert.True(t, strings.HasPrefix(msg, "seed_full_refresh_kept_table: dbt kept the table of analytics.seed_fx_rates_eur"), msg)
}

// A failed load fails the container with dbt's own exit status and no reason,
// so the task is retried like any failed load.
func TestFullRefreshCommand_AFailedLoadKeepsDbtsExitStatus(t *testing.T) {
	code, msg, _ := fullRefreshRun(t, plainProject, "exit 1\n", plainSeed, "")
	assert.Equal(t, 1, code)
	assert.Empty(t, msg)
}

// A seed command whose --project-dir names a subdirectory of the image's
// working directory loads that project: continuo-dbt writes the full refresh
// macro into it, not into the working directory.
func TestFullRefreshCommand_ARelativeProjectDirGetsTheMacro(t *testing.T) {
	project := map[string]string{
		"dbt/dbt_project.yml":             "name: finance\nprofile: default\n",
		"dbt/seeds/seed_fx_rates_eur.csv": "id\n1\n2\n",
	}
	seedCmd := []string{"dbt", "seed", "--project-dir", "dbt", "--select", "seed_fx_rates_eur"}
	code, msg, copied := fullRefreshRun(t, project, "cd dbt && "+fakeDbt("CREATE"), seedCmd, "dbt")
	assert.Equal(t, 0, code, msg)
	assert.FileExists(t, filepath.Join(copied, "dbt", "macros", "continuo_full_refresh.sql"))
	assert.NoFileExists(t, filepath.Join(copied, "macros", "continuo_full_refresh.sql"))
}

// A seed command whose --project-dir is absolute would load the image's own
// project, which never holds the full refresh macro, so the Job is never built.
func TestBuildPodSpec_TheOverrideWithAnAbsoluteProjectDirIsPermanent(t *testing.T) {
	setDependentsCheckEnv(t)
	for _, seedCmd := range [][]string{
		{"dbt", "seed", "--project-dir", "/project", "--select", "seed_fx_rates_eur"},
		{"dbt", "seed", "--project-dir=/project", "--select", "seed_fx_rates_eur"},
	} {
		_, err := buildPodSpec(overridingSeedParams(), seedCmd, "/project/target/partial_parse.msgpack")
		require.ErrorIs(t, err, pkgevents.ErrPermanent, seedCmd)
		assert.Contains(t, err.Error(), "--project-dir /project", seedCmd)
	}
}

// A seed command whose relative --project-dir leaves the image's working
// directory names a project the copy does not hold, so the Job is never built.
func TestBuildPodSpec_TheOverrideWithAProjectDirOutsideTheWorkdirIsPermanent(t *testing.T) {
	setDependentsCheckEnv(t)
	for _, seedCmd := range [][]string{
		{"dbt", "seed", "--project-dir", "..", "--select", "seed_fx_rates_eur"},
		{"dbt", "seed", "--project-dir", "../finance", "--select", "seed_fx_rates_eur"},
		{"dbt", "seed", "--project-dir=dbt/../../finance", "--select", "seed_fx_rates_eur"},
	} {
		_, err := buildPodSpec(overridingSeedParams(), seedCmd, "/project/target/partial_parse.msgpack")
		require.ErrorIs(t, err, pkgevents.ErrPermanent, seedCmd)
		assert.Contains(t, err.Error(), "outside the image's working directory", seedCmd)
	}
	_, err := buildPodSpec(overridingSeedParams(), []string{"dbt", "seed", "--project-dir", "..dbt", "--select", "seed_fx_rates_eur"},
		"/project/target/partial_parse.msgpack")
	require.NoError(t, err, "a directory whose name starts with .. is inside the working directory")
}

// A seed command that names its own --target-path would send dbt's run
// results where continuo-dbt does not read them, so the Job of an override is
// never built for it.
func TestBuildPodSpec_TheOverrideWithItsOwnTargetPathIsPermanent(t *testing.T) {
	setDependentsCheckEnv(t)
	for _, cmd := range [][]string{
		{"dbt", "seed", "--target-path", "/tmp/t", "--select", "seed_fx_rates_eur"},
		{"dbt", "seed", "--target-path=/tmp/t", "--select", "seed_fx_rates_eur"},
	} {
		_, err := buildPodSpec(overridingSeedParams(), cmd, "/project/target/partial_parse.msgpack")
		require.ErrorIs(t, err, pkgevents.ErrPermanent, cmd)
		assert.Contains(t, err.Error(), "--target-path", cmd)
	}
}

// A seed command that turns off dbt's run results would let a load drop the
// table with nothing to check it by, so the Job of an override is never built
// for it (continuo-dbt asks dbt to write them whatever the image sets).
func TestBuildPodSpec_TheOverrideWithoutRunResultsIsPermanent(t *testing.T) {
	setDependentsCheckEnv(t)
	_, err := buildPodSpec(overridingSeedParams(), []string{"dbt", "seed", "--no-write-json", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
	require.ErrorIs(t, err, pkgevents.ErrPermanent)
	assert.Contains(t, err.Error(), "--no-write-json")
}
