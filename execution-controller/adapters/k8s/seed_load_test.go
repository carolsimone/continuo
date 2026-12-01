package k8s

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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
// copies the project into its workdir, prepares the copy (the full refresh
// macro), runs the team's own seed command there with the seed's relation in
// CONTINUO_FULL_REFRESH_RELATION, then verifies dbt created the table. The
// dependents check still runs last before it, and the macro and the script
// travel in the pod spec, so the team's image needs no change.
func TestBuildPodSpec_ALoadThatOverridesTheFullRefreshSettingRunsPrepareLoadAndVerify(t *testing.T) {
	setDependentsCheckEnv(t)
	seedCmd := []string{"customname-dbt", "seed", "--select", "seed_fx_rates_eur"}
	spec, err := buildPodSpec(overridingSeedParams(), seedCmd, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)

	assert.Equal(t, model.DependentsCheckContainer, spec.InitContainers[len(spec.InitContainers)-1].Name)
	team := spec.Containers[0]
	require.Equal(t, []string{"sh", "-c"}, team.Command[:2])
	script := team.Command[2]
	prepare := strings.Index(script, `-c "$CONTINUO_SEED_LOAD_SCRIPT" prepare`)
	load := strings.Index(script, "customname-dbt seed --select seed_fx_rates_eur")
	verify := strings.Index(script, `-c "$CONTINUO_SEED_LOAD_SCRIPT" verify`)
	require.True(t, prepare > 0 && load > prepare && verify > load, "prepare, then load, then verify: %s", script)
	assert.Contains(t, script, `} && mkdir -p "/work${PWD%/*}" && cp -R "$PWD" "/work${PWD%/*}/" && cd "/work$PWD"`, script)
	assert.True(t, strings.HasPrefix(script, `{ [ "$PWD" != / ] ||`), "the copy refuses / first: %s", script)

	env := teamEnv(team)
	assert.Equal(t, "analytics.seed_fx_rates_eur", env["CONTINUO_FULL_REFRESH_RELATION"])
	assert.Equal(t, fullRefreshMacro, env["CONTINUO_FULL_REFRESH_MACRO"])
	assert.Equal(t, seedLoadScript, env["CONTINUO_SEED_LOAD_SCRIPT"])
	assert.Equal(t, "/work/project/target", env["DBT_TARGET_PATH"], "dbt writes its run results where verify reads them")
	assert.JSONEq(t, `["/work/project/target/run_results.json"]`, env["CONTINUO_SEED_LOAD_RUN_RESULTS"])
	assert.Equal(t, "a1c3e5f7-2b4d-4f60-8a1c-3e5f7b9d1a2c", env["TASK_ID"], "the ordinary dbt env stays")
	assert.Equal(t, corev1.TerminationMessageReadFile, team.TerminationMessagePolicy)
	assert.Equal(t, "/dev/termination-log", team.TerminationMessagePath)
	assert.Contains(t, team.VolumeMounts, workdirVolumeMount(team.Name))
	assert.Contains(t, spec.Volumes, workdirVolume(team.Name))
	assert.Contains(t, team.VolumeMounts, corev1.VolumeMount{Name: "parse-cache", MountPath: "/project/target"},
		"the hydrated parse cache is copied into the workdir with the project")
}

// A seed's load that overrides nothing runs the team's command as it is.
func TestBuildPodSpec_ALoadThatOverridesNothingRunsTheCommandAsItIs(t *testing.T) {
	setDependentsCheckEnv(t)
	p := overridingSeedParams()
	p.OverridesFullRefreshSetting = false
	spec, err := buildPodSpec(p, []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	assert.Equal(t, []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, spec.Containers[0].Command)
	_, ok := teamEnv(spec.Containers[0])["CONTINUO_FULL_REFRESH_RELATION"]
	assert.False(t, ok)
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
	assert.Equal(t, "analytics.fx_rates_eur", teamEnv(team)["CONTINUO_FULL_REFRESH_RELATION"],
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

// fullRefreshRun runs the team container's command of a load that overrides
// the seed's full refresh setting, as the pod would (seedLoadRun).
func fullRefreshRun(t *testing.T, project map[string]string, dbt string) (int, string, string) {
	t.Helper()
	return fullRefreshRunCommand(t, project, dbt, []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "")
}

// fullRefreshRunCommand is fullRefreshRun with the seed command and the
// relative --project-dir it names (empty for none).
func fullRefreshRunCommand(t *testing.T, project map[string]string, dbt string, seedCmd []string, projectDir string) (int, string, string) {
	t.Helper()
	return seedLoadRun(t, project, dbt, seedCmd, projectDir, seedLoadMacros{fullRefreshRelation: "analytics.seed_fx_rates_eur"})
}

// seedLoadRun runs the team container's command of a seed's load that
// continuo adds macros to, as the pod would, in a project directory under a
// temporary root: work stands in for /work, a fake dbt stands in for the
// team's seed command, and the termination message goes to a file. It returns
// the exit code, the termination message and the project's copy. Each of env
// is added to the shell's environment, {PROJECT} in it standing for the
// image's project directory.
func seedLoadRun(t *testing.T, project map[string]string, dbt string, seedCmd []string, projectDir string, macros seedLoadMacros, env ...string) (int, string, string) {
	t.Helper()
	// The shell's $PWD is the physical path, so the root is too (macOS links
	// /tmp to /private/tmp).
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
	work := filepath.Join(root, "work")
	termination := filepath.Join(root, "termination-log")

	target := filepath.Join(proj, projectDir, "target")
	cmd := exec.Command("sh", "-c", seedLoadCommand(work, seedCmd, projectDir)) //nolint:gosec // G204: the command under test
	cmd.Dir = proj
	cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
		"CONTINUO_SEED_LOAD_TERMINATION_LOG="+termination)
	for _, e := range seedLoadEnv(work, filepath.Join(target, "partial_parse.msgpack"), macros) {
		cmd.Env = append(cmd.Env, e.Name+"="+e.Value)
	}
	for _, e := range env {
		cmd.Env = append(cmd.Env, strings.ReplaceAll(e, "{PROJECT}", proj))
	}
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
// materialization reports CREATE when should_full_refresh() answered yes.
func fakeDbt(code string) string {
	return fakeDbtWithMessage(code, code+" 2")
}

// fakeDbtWithMessage is fakeDbt with the seed result's adapter message, which
// the seed load macro marks.
func fakeDbtWithMessage(code, message string) string {
	results, _ := json.Marshal(map[string]any{"results": []map[string]any{{
		"unique_id": "seed.finance.seed_fx_rates_eur", "status": "success",
		"relation_name":    `"warehouse"."analytics"."seed_fx_rates_eur"`,
		"adapter_response": map[string]any{"_message": message, "code": code, "rows_affected": 2},
	}}})
	return "mkdir -p \"$DBT_TARGET_PATH\" && grep -rlq CONTINUO_FULL_REFRESH_RELATION macros && echo '" + string(results) + "' > \"$DBT_TARGET_PATH/run_results.json\"\n"
}

// trinoDbt writes the run results of a seed the seed load macro loaded with
// code, as dbt does once the macro reached it.
func trinoDbt(code string) string {
	return strings.Replace(fakeDbtWithMessage(code, code+" 2 (continuo seed load)"),
		"grep -rlq CONTINUO_FULL_REFRESH_RELATION macros", `grep -rlq "materialization seed, adapter='trino'" macros`, 1)
}

var plainProject = map[string]string{
	"dbt_project.yml":             "name: finance\nprofile: default\n",
	"seeds/seed_fx_rates_eur.csv": "id\n1\n2\n",
	"target/run_results.json":     `{"results":[]}`,
}

// The load runs in a copy of the project that holds the full refresh macro;
// the image's project is never changed, and a dbt that created the table
// passes verify.
func TestSeedLoadCommand_FullRefreshLoadsInACopyThatHoldsTheMacro(t *testing.T) {
	code, msg, copied := fullRefreshRun(t, plainProject, fakeDbt("CREATE"))
	assert.Equal(t, 0, code, msg)
	assert.Empty(t, msg)
	written, err := os.ReadFile(filepath.Join(copied, "macros", "continuo_full_refresh.sql")) //nolint:gosec // G304: a file of the test's temporary root
	require.NoError(t, err)
	assert.Equal(t, fullRefreshMacro, string(written))
}

// A dbt that kept the table and inserted the rows fails verify, which names
// seed_full_refresh_kept_table on the termination message; so does a run
// that left no run results.
func TestSeedLoadCommand_FullRefreshALoadThatKeptTheTableFailsVerify(t *testing.T) {
	code, msg, _ := fullRefreshRun(t, plainProject, fakeDbt("INSERT"))
	assert.Equal(t, 3, code)
	assert.True(t, strings.HasPrefix(msg, "seed_full_refresh_kept_table: dbt kept the table of analytics.seed_fx_rates_eur"), msg)

	code, msg, _ = fullRefreshRun(t, plainProject, "exit 0\n")
	assert.Equal(t, 3, code)
	assert.True(t, strings.HasPrefix(msg, "seed_full_refresh_kept_table: dbt wrote no run_results.json"), msg,
		"the run results the image shipped were removed before the load")
}

// A project that already defines should_full_refresh stops before dbt runs,
// naming seed_full_refresh_macro_conflict and the file.
func TestSeedLoadCommand_FullRefreshAProjectWithItsOwnMacroStopsBeforeDbt(t *testing.T) {
	project := map[string]string{
		"dbt_project.yml":      "name: finance\nprofile: default\n",
		"macros/full/mine.sql": "{%- macro should_full_refresh() -%}{{ return(false) }}{%- endmacro %}\n",
	}
	code, msg, _ := fullRefreshRun(t, project, "echo dbt ran >&2; exit 9\n")
	assert.Equal(t, 3, code)
	assert.Equal(t, "seed_full_refresh_macro_conflict: the project already defines a macro named should_full_refresh (macros/full/mine.sql), "+
		"so continuo cannot add its full refresh macro; remove that macro, or set +full_refresh: true on the seed", msg)
}

// The python3 on an image's PATH need not be dbt's own interpreter, so prepare
// may run without PyYAML: it still reads the project's macro-paths, writes the
// macro into the first of them and finds the project's own should_full_refresh
// in any of them. python3 -S leaves out site-packages, PyYAML with them.
func TestSeedLoadScript_FullRefreshPrepareReadsMacroPathsWithoutPyYAML(t *testing.T) {
	py, err := exec.LookPath("python3")
	require.NoError(t, err, "the full refresh steps run under python3, which the tests need on PATH")
	for name, projectFile := range map[string]string{
		"flow list":                    "name: finance\nmacro-paths: [\"custom_macros\", 'shared']\n",
		"block list":                   "name: finance\nmacro-paths:\n  - custom_macros  # the team's\n  - \"shared\"\nseeds:\n  finance: {}\n",
		"flow list over several lines": "name: finance\nmacro-paths: [\n  \"custom_macros\",  # the team's\n  'shared'\n]\nseeds:\n  finance: {}\n",
		"double-quoted key":            "name: finance\n\"macro-paths\": [\"custom_macros\", 'shared']\n",
		"single-quoted key":            "name: finance\n'macro-paths':\n  - custom_macros\n  - shared\n",
	} {
		t.Run(name, func(t *testing.T) {
			prepare := func(t *testing.T, files map[string]string) (int, string, string) {
				t.Helper()
				dir := t.TempDir()
				files["dbt_project.yml"] = projectFile
				for p, body := range files {
					require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(dir, p)), 0o750))
					require.NoError(t, os.WriteFile(filepath.Join(dir, p), []byte(body), 0o600))
				}
				termination := filepath.Join(t.TempDir(), "termination-log")
				cmd := exec.Command(py, "-S", "-c", seedLoadScript, "prepare") //nolint:gosec // G204: the script under test
				cmd.Dir = dir
				cmd.Env = append(os.Environ(), "CONTINUO_FULL_REFRESH_MACRO="+fullRefreshMacro,
					"CONTINUO_SEED_LOAD_RUN_RESULTS=[]", "CONTINUO_SEED_LOAD_TERMINATION_LOG="+termination)
				out, err := cmd.CombinedOutput()
				code := 0
				if err != nil {
					var exit *exec.ExitError
					require.ErrorAs(t, err, &exit, string(out))
					code = exit.ExitCode()
				}
				msg, _ := os.ReadFile(termination) //nolint:gosec // G304: a file of the test's temporary directory
				return code, string(msg), dir
			}

			code, msg, dir := prepare(t, map[string]string{})
			require.Equal(t, 0, code, msg)
			assert.FileExists(t, filepath.Join(dir, "custom_macros", "continuo_full_refresh.sql"))

			code, msg, _ = prepare(t, map[string]string{"shared/mine.sql": "{% macro should_full_refresh() %}{{ return(false) }}{% endmacro %}\n"})
			assert.Equal(t, 3, code)
			assert.True(t, strings.HasPrefix(msg, "seed_full_refresh_macro_conflict: the project already defines a macro named should_full_refresh (shared/mine.sql)"), msg)
		})
	}
}

// Without PyYAML, a "#" inside a macro path is part of the path, as YAML reads
// it; only a "#" after a blank starts a comment. prepare finds the project's
// own should_full_refresh under such a path.
func TestSeedLoadScript_PrepareWithoutPyYAMLKeepsAHashInsideAMacroPath(t *testing.T) {
	py, err := exec.LookPath("python3")
	require.NoError(t, err, "the seed load steps run under python3, which the tests need on PATH")
	dir := t.TempDir()
	for p, body := range map[string]string{
		"dbt_project.yml":   "name: finance\nmacro-paths: [\"custom_macros\", 'shared#2']  # the team's\n",
		"shared#2/mine.sql": "{% macro should_full_refresh() %}{{ return(false) }}{% endmacro %}\n",
	} {
		require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(dir, p)), 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(dir, p), []byte(body), 0o600))
	}
	termination := filepath.Join(t.TempDir(), "termination-log")
	cmd := exec.Command(py, "-S", "-c", seedLoadScript, "prepare") //nolint:gosec // G204: the script under test
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "CONTINUO_FULL_REFRESH_MACRO="+fullRefreshMacro,
		"CONTINUO_SEED_LOAD_RUN_RESULTS=[]", "CONTINUO_SEED_LOAD_TERMINATION_LOG="+termination)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, string(out))
	assert.Equal(t, 3, exit.ExitCode())
	msg, _ := os.ReadFile(termination) //nolint:gosec // G304: a file of the test's temporary directory
	assert.True(t, strings.HasPrefix(string(msg), "seed_full_refresh_macro_conflict: the project already defines a macro named should_full_refresh (shared#2/mine.sql)"), string(msg))
}

// A failed load fails the container with dbt's own exit code and no reason, so
// the task is retried like any failed load; verify never runs.
func TestSeedLoadCommand_FullRefreshAFailedLoadKeepsDbtsExitCode(t *testing.T) {
	code, msg, _ := fullRefreshRun(t, plainProject, "exit 1\n")
	assert.Equal(t, 1, code)
	assert.Empty(t, msg)
}

// The script names on the termination message exactly the reasons the Job
// observation reads back, each a value of the failure_reason vocabulary.
func TestSeedLoadScript_FullRefreshNamesTheReasonsTheObservationReads(t *testing.T) {
	for _, r := range []pkg_model.FailureReason{pkg_model.FailureReasonSeedFullRefreshMacroConflict, pkg_model.FailureReasonSeedFullRefreshKeptTable,
		pkg_model.FailureReasonSeedLoadMacroConflict, pkg_model.FailureReasonSeedTableReplaceUnsupported,
		pkg_model.FailureReasonSeedLoadMacroUnused, pkg_model.FailureReasonSeedLoadRefused} {
		assert.True(t, r.IsValid())
		assert.Equal(t, pkg_model.FailureClassInvalid, r.Class(), r)
		assert.Contains(t, seedLoadScript, `"`+string(r)+`"`, r)
	}
	assert.Contains(t, seedLoadScript, `reason + ": " + message`)
}

// A seed command whose --project-dir names a subdirectory of the image's
// working directory loads that project: prepare writes the full refresh macro
// into it, not into the working directory.
func TestSeedLoadCommand_FullRefreshARelativeProjectDirGetsTheMacro(t *testing.T) {
	project := map[string]string{
		"dbt/dbt_project.yml":             "name: finance\nprofile: default\n",
		"dbt/seeds/seed_fx_rates_eur.csv": "id\n1\n2\n",
	}
	dbt := "cd dbt && " + fakeDbt("CREATE")
	seedCmd := []string{"dbt", "seed", "--project-dir", "dbt", "--select", "seed_fx_rates_eur"}
	code, msg, copied := fullRefreshRunCommand(t, project, dbt, seedCmd, "dbt")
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
// results where verify does not read them, so the Job of an override is never
// built for it.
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

// A project file that already has the macro file's name keeps its content:
// prepare writes the full refresh macro under a name the project does not use.
func TestSeedLoadCommand_FullRefreshAnExistingFileOfTheMacrosNameIsKept(t *testing.T) {
	project := map[string]string{
		"dbt_project.yml":                  "name: finance\nprofile: default\n",
		"macros/continuo_full_refresh.sql": "{% macro team_helper() %}1{% endmacro %}\n",
		"seeds/seed_fx_rates_eur.csv":      "id\n1\n",
	}
	code, msg, copied := fullRefreshRun(t, project, fakeDbt("CREATE"))
	assert.Equal(t, 0, code, msg)
	kept, err := os.ReadFile(filepath.Join(copied, "macros", "continuo_full_refresh.sql")) //nolint:gosec // G304: a file of the test's temporary root
	require.NoError(t, err)
	assert.Equal(t, "{% macro team_helper() %}1{% endmacro %}\n", string(kept))
	written, err := os.ReadFile(filepath.Join(copied, "macros", "continuo_full_refresh_1.sql")) //nolint:gosec // G304: a file of the test's temporary root
	require.NoError(t, err)
	assert.Equal(t, fullRefreshMacro, string(written))
}

// A should_full_refresh inside a Jinja comment is no macro dbt loads, so it is
// no conflict.
func TestSeedLoadCommand_FullRefreshACommentedOutMacroIsNoConflict(t *testing.T) {
	project := map[string]string{
		"dbt_project.yml": "name: finance\nprofile: default\n",
		"macros/old.sql":  "{#\n{% macro should_full_refresh() %}{{ return(false) }}{% endmacro %}\n#}\n",
		"seeds/fx.csv":    "id\n1\n",
	}
	code, msg, _ := fullRefreshRun(t, project, fakeDbt("CREATE"))
	assert.Equal(t, 0, code, msg)
}

// A seed command that turns off dbt's run results would let a load drop the
// table with nothing to verify it by, so the Job of an override is never built
// for it, and the container asks dbt to write them whatever the image sets.
func TestBuildPodSpec_TheOverrideWithoutRunResultsIsPermanent(t *testing.T) {
	setDependentsCheckEnv(t)
	_, err := buildPodSpec(overridingSeedParams(), []string{"dbt", "seed", "--no-write-json", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
	require.ErrorIs(t, err, pkgevents.ErrPermanent)
	assert.Contains(t, err.Error(), "--no-write-json")

	spec, err := buildPodSpec(overridingSeedParams(), []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	assert.Equal(t, "true", teamEnv(spec.Containers[0])["DBT_WRITE_JSON"])
}

// trinoSeedParams is the Job of a scheduled load of the fx seed on a Trino
// warehouse: the plain seed command, its report-mode dependents check and the
// seed load macro.
func trinoSeedParams() JobParams {
	p := seedJobParams()
	p.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.ReportMode, Family: warehouse.LateBinding,
		Relation: "analytics.seed_fx_rates_eur", Allowed: []string{"analytics.fx_rates_current"}, Acknowledged: []string{}}
	p.SeedLoadMacro = true
	return p
}

// The team container of a seed's load on Trino copies the project into its
// workdir, writes the seed load macro into the copy (prepare), runs the team's
// own seed command there, and names why a failed load failed (explain). The
// macro and the script travel in the pod spec, so the team's image needs no
// change, and nothing names a relation for a full refresh.
func TestBuildPodSpec_ASeedLoadWithTheSeedLoadMacroRunsPrepareLoadAndExplain(t *testing.T) {
	setDependentsCheckEnv(t)
	seedCmd := []string{"customname-dbt", "seed", "--select", "seed_fx_rates_eur"}
	spec, err := buildPodSpec(trinoSeedParams(), seedCmd, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)

	assert.Equal(t, model.DependentsCheckContainer, spec.InitContainers[len(spec.InitContainers)-1].Name)
	team := spec.Containers[0]
	require.Equal(t, []string{"sh", "-c"}, team.Command[:2])
	script := team.Command[2]
	prepare := strings.Index(script, `-c "$CONTINUO_SEED_LOAD_SCRIPT" prepare`)
	load := strings.Index(script, "customname-dbt seed --select seed_fx_rates_eur")
	explain := strings.Index(script, `-c "$CONTINUO_SEED_LOAD_SCRIPT" explain`)
	require.True(t, prepare > 0 && load > prepare && explain > load, "prepare, then load, then explain: %s", script)

	env := teamEnv(team)
	assert.Equal(t, seedLoadMacro, env["CONTINUO_SEED_LOAD_MACRO"])
	assert.Equal(t, seedLoadScript, env["CONTINUO_SEED_LOAD_SCRIPT"])
	assert.Equal(t, "/work/project/target", env["DBT_TARGET_PATH"], "dbt writes its run results where explain reads them")
	assert.JSONEq(t, `["/work/project/target/run_results.json"]`, env["CONTINUO_SEED_LOAD_RUN_RESULTS"])
	assert.NotContains(t, env, "CONTINUO_FULL_REFRESH_RELATION")
	assert.NotContains(t, env, "CONTINUO_FULL_REFRESH_MACRO")
	assert.Equal(t, corev1.TerminationMessageReadFile, team.TerminationMessagePolicy)
	assert.Equal(t, "/dev/termination-log", team.TerminationMessagePath)
	assert.Contains(t, team.VolumeMounts, workdirVolumeMount(team.Name))
	assert.Contains(t, spec.Volumes, workdirVolume(team.Name))
	assert.Contains(t, seedLoadMacro, "{% materialization seed, adapter='trino' %}")
}

// An operator's full refresh of a +full_refresh: false seed on Trino gets
// both macros in one copy of the project: the seed load macro loads the seed
// as a full refresh, which the full refresh macro asks for.
func TestBuildPodSpec_AnOverrideOnTrinoGetsBothMacros(t *testing.T) {
	setDependentsCheckEnv(t)
	p := trinoSeedParams()
	p.OverridesFullRefreshSetting = true
	spec, err := buildPodSpec(p, []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	env := teamEnv(spec.Containers[0])
	assert.Equal(t, seedLoadMacro, env["CONTINUO_SEED_LOAD_MACRO"])
	assert.Equal(t, fullRefreshMacro, env["CONTINUO_FULL_REFRESH_MACRO"])
	assert.Equal(t, "analytics.seed_fx_rates_eur", env["CONTINUO_FULL_REFRESH_RELATION"])
	assert.Equal(t, 1, strings.Count(spec.Containers[0].Command[2], "cp -R"), "one copy of the project holds both")
}

// The seed load macro needs the copy of the project and dbt's run results
// as much as the override does, so the same seed commands are refused for it.
func TestBuildPodSpec_TheSeedLoadMacroRefusesACommandItCannotHonour(t *testing.T) {
	setDependentsCheckEnv(t)
	for want, seedCmd := range map[string][]string{
		"--project-dir /project":                {"dbt", "seed", "--project-dir", "/project", "--select", "seed_fx_rates_eur"},
		"outside the image's working directory": {"dbt", "seed", "--project-dir", "../finance", "--select", "seed_fx_rates_eur"},
		"--no-write-json":                       {"dbt", "seed", "--no-write-json", "--select", "seed_fx_rates_eur"},
		"--target-path":                         {"dbt", "seed", "--target-path=/tmp/t", "--select", "seed_fx_rates_eur"},
	} {
		_, err := buildPodSpec(trinoSeedParams(), seedCmd, "/project/target/partial_parse.msgpack")
		require.ErrorIs(t, err, pkgevents.ErrPermanent, seedCmd)
		assert.Contains(t, err.Error(), want, seedCmd)
		assert.Contains(t, err.Error(), "loads its seed with the seed load macro", seedCmd)
	}
}

// The seed load macro a dispatch is marked for reaches the Job the Deployer
// creates.
func TestDeploy_TheSeedLoadMacroReachesItsJob(t *testing.T) {
	setDependentsCheckEnv(t)
	client := newValidationTestClient()
	spec := attemptSpec(pkg_model.NodeTypeDbtSeed, "v42")
	spec.SchemaName, spec.TableName = "analytics", "seed_fx_rates_eur"
	spec.SeedLoadMacro = true

	require.NoError(t, NewDeployer(client, "default", 0, 0).Deploy(t.Context(), spec))

	team := fetchJob(t, client, "default", spec.JobName).Spec.Template.Spec.Containers[0]
	assert.Equal(t, seedLoadMacro, teamEnv(team)["CONTINUO_SEED_LOAD_MACRO"])
}

// trinoSeedRun runs the team container's command of a Trino seed load with a
// fake dbt (seedLoadRun).
func trinoSeedRun(t *testing.T, project map[string]string, dbt string) (int, string, string) {
	t.Helper()
	return seedLoadRun(t, project, dbt, []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "", seedLoadMacros{seedLoad: true})
}

// failedSeedDbt writes run results in which the seed failed with message, and
// exits 1, as dbt does for a seed whose load the warehouse refused.
func failedSeedDbt(message string) string {
	results, _ := json.Marshal(map[string]any{"results": []map[string]any{{
		"unique_id": "seed.finance.seed_fx_rates_eur", "status": "error", "message": message,
		"adapter_response": map[string]any{},
	}}})
	manifest, _ := json.Marshal(map[string]any{"nodes": map[string]any{
		"seed.finance.seed_fx_rates_eur": map[string]any{"schema": "analytics", "alias": "seed_fx_rates_eur"},
	}})
	return "mkdir -p \"$DBT_TARGET_PATH\" && grep -rlq \"materialization seed, adapter='trino'\" macros" +
		" && printf '%s' '" + string(results) + "' > \"$DBT_TARGET_PATH/run_results.json\"" +
		" && printf '%s' '" + string(manifest) + "' > \"$DBT_TARGET_PATH/manifest.json\"; exit 1\n"
}

// The load runs in a copy of the project that holds the seed load macro; the
// image's project is never changed.
func TestSeedLoadCommand_TheSeedLoadMacroLoadsInACopyThatHoldsIt(t *testing.T) {
	code, msg, copied := trinoSeedRun(t, plainProject, trinoDbt("INSERT"))
	assert.Equal(t, 0, code, msg)
	assert.Empty(t, msg)
	written, err := os.ReadFile(filepath.Join(copied, "macros", "continuo_seed_load.sql")) //nolint:gosec // G304: a file of the test's temporary root
	require.NoError(t, err)
	assert.Equal(t, seedLoadMacro, string(written))
	assert.NoFileExists(t, filepath.Join(copied, "macros", "continuo_full_refresh.sql"))
}

// A load the catalog's connector refused because it cannot replace a table
// names seed_table_replace_unsupported on the termination message, which
// run-controller never retries; nothing falls back to dropping the table.
func TestSeedLoadCommand_ALoadWhoseConnectorCannotReplaceATableNamesItsReason(t *testing.T) {
	code, msg, _ := trinoSeedRun(t, plainProject, failedSeedDbt("Database Error in seed seed_fx_rates_eur (seeds/seed_fx_rates_eur.csv)\n"+
		`  TrinoUserError(type=USER_ERROR, name=NOT_SUPPORTED, message="This connector does not support replacing tables", query_id=q)`))
	assert.Equal(t, 3, code)
	assert.True(t, strings.HasPrefix(msg, "seed_table_replace_unsupported: the catalog of analytics.seed_fx_rates_eur cannot replace a table"), msg)
}

// Any other failed load fails the container with dbt's own exit code and no
// reason, so the task is retried like any failed load.
func TestSeedLoadCommand_AnyOtherFailedLoadKeepsDbtsExitCode(t *testing.T) {
	code, msg, _ := trinoSeedRun(t, plainProject, failedSeedDbt(`TrinoUserError(type=USER_ERROR, name=INVALID_CAST_ARGUMENT, message="Cannot cast 'abc' to INT")`))
	assert.Equal(t, 1, code)
	assert.Empty(t, msg)

	code, msg, _ = trinoSeedRun(t, plainProject, "exit 2\n")
	assert.Equal(t, 2, code, "a dbt that wrote no run results")
	assert.Empty(t, msg)

	code, msg, _ = trinoSeedRun(t, plainProject, "mkdir -p \"$DBT_TARGET_PATH\" && printf '[]' > \"$DBT_TARGET_PATH/run_results.json\"; exit 2\n")
	assert.Equal(t, 2, code, "run results explain cannot read keep dbt's exit code")
	assert.Empty(t, msg)
}

// Only a load with the seed load macro explains a failure: an override on an
// install without it keeps dbt's exit code whatever the run results say.
func TestSeedLoadCommand_WithoutTheSeedLoadMacroNothingIsExplained(t *testing.T) {
	dbt := strings.Replace(failedSeedDbt(`message="This connector does not support replacing tables"`),
		`grep -rlq "materialization seed, adapter='trino'" macros`, "grep -rlq CONTINUO_FULL_REFRESH_RELATION macros", 1)
	code, msg, _ := fullRefreshRun(t, plainProject, dbt)
	assert.Equal(t, 1, code)
	assert.Empty(t, msg)
}

// A project that already defines a seed materialization for the trino
// adapter stops before dbt runs, naming seed_load_macro_conflict and the
// file. One for the default adapter is no conflict: dbt prefers the
// adapter's own materialization, the seed load macro's.
func TestSeedLoadCommand_AProjectWithItsOwnTrinoSeedMaterializationStopsBeforeDbt(t *testing.T) {
	project := map[string]string{
		"dbt_project.yml":    "name: finance\nprofile: default\n",
		"macros/seeds/x.sql": "{% materialization seed, adapter=\"trino\" -%}{{ return({'relations': []}) }}{% endmaterialization %}\n",
	}
	code, msg, _ := trinoSeedRun(t, project, "echo dbt ran >&2; exit 9\n")
	assert.Equal(t, 3, code)
	assert.Equal(t, "seed_load_macro_conflict: the project already defines a seed materialization for the trino adapter (macros/seeds/x.sql), "+
		"so continuo cannot add its seed load macro, which loads the seed without dropping its table; "+
		"remove it from the project: continuo loads every seed on Trino with its own", msg)

	project["macros/seeds/x.sql"] = "{% materialization seed, adapter='trino', supported_languages=['sql'] %}" +
		"{{ return({'relations': []}) }}{% endmaterialization %}\n"
	code, msg, _ = trinoSeedRun(t, project, "echo dbt ran >&2; exit 9\n")
	assert.Equal(t, 3, code, "a materialization that also names its supported languages is the same conflict")
	assert.True(t, strings.HasPrefix(msg, "seed_load_macro_conflict: "), msg)

	project["macros/seeds/x.sql"] = "{%- materialization seed, supported_languages=['sql'], adapter='trino' -%}" +
		"{{ return({'relations': []}) }}{% endmaterialization %}\n"
	code, msg, _ = trinoSeedRun(t, project, "echo dbt ran >&2; exit 9\n")
	assert.Equal(t, 3, code, "dbt reads the adapter wherever it stands among the arguments")
	assert.True(t, strings.HasPrefix(msg, "seed_load_macro_conflict: "), msg)

	project["macros/seeds/x.sql"] = "{% materialization seed, default %}{{ return({'relations': []}) }}{% endmaterialization %}\n"
	code, msg, _ = trinoSeedRun(t, project, trinoDbt("INSERT"))
	assert.Equal(t, 0, code, msg)
}

// A load that overrides the full refresh setting on Trino writes both macros
// into one copy and still verifies that dbt created the table.
func TestSeedLoadCommand_AnOverrideOnTrinoWritesBothMacrosAndVerifies(t *testing.T) {
	both := seedLoadMacros{fullRefreshRelation: "analytics.seed_fx_rates_eur", seedLoad: true}
	seedCmd := []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}
	bothDbt := func(code string) string {
		return strings.Replace(trinoDbt(code), "grep -rlq", "grep -rlq CONTINUO_FULL_REFRESH_RELATION macros && grep -rlq", 1)
	}
	code, msg, copied := seedLoadRun(t, plainProject, bothDbt("CREATE"), seedCmd, "", both)
	assert.Equal(t, 0, code, msg)
	assert.FileExists(t, filepath.Join(copied, "macros", "continuo_full_refresh.sql"))
	assert.FileExists(t, filepath.Join(copied, "macros", "continuo_seed_load.sql"))

	code, msg, _ = seedLoadRun(t, plainProject, bothDbt("INSERT"), seedCmd, "", both)
	assert.Equal(t, 3, code)
	assert.True(t, strings.HasPrefix(msg, "seed_full_refresh_kept_table: "), msg)
}

// A seed load the seed load macro did not make (a seed command that runs dbt
// on another copy of the project, so dbt-trino's own load ran and dropped the
// table) is named seed_load_macro_unused, after the load or after a failure
// later in the same command; so is a load that left no run results to tell.
func TestSeedLoadCommand_ASeedLoadedWithoutTheSeedLoadMacroIsNamed(t *testing.T) {
	unmarked := strings.Replace(fakeDbt("INSERT"), "grep -rlq CONTINUO_FULL_REFRESH_RELATION macros && ", "", 1)
	code, msg, _ := trinoSeedRun(t, plainProject, unmarked)
	assert.Equal(t, 3, code)
	assert.True(t, strings.HasPrefix(msg, "seed_load_macro_unused: dbt loaded the seed seed.finance.seed_fx_rates_eur without continuo's seed load macro"), msg)

	code, msg, _ = trinoSeedRun(t, plainProject, strings.TrimSuffix(unmarked, "\n")+"; exit 1\n")
	assert.Equal(t, 3, code, "a later failure of the same command")
	assert.True(t, strings.HasPrefix(msg, "seed_load_macro_unused: "), msg)

	code, msg, _ = trinoSeedRun(t, plainProject, "exit 0\n")
	assert.Equal(t, 3, code)
	assert.True(t, strings.HasPrefix(msg, "seed_load_macro_unused: dbt wrote no run_results.json"), msg)

	for _, body := range []string{"[]", "not json"} {
		code, msg, _ = trinoSeedRun(t, plainProject, "mkdir -p \"$DBT_TARGET_PATH\" && printf '"+body+"' > \"$DBT_TARGET_PATH/run_results.json\"\n")
		assert.Equal(t, 3, code, "run results verify cannot read: %s", body)
		assert.True(t, strings.HasPrefix(msg, "seed_load_macro_unused: dbt's run results cannot be read"), msg)
	}
}

// The seed load macro marks the result of every load it makes with the text
// the steps look for.
func TestSeedLoadMacro_MarksItsResult(t *testing.T) {
	assert.Contains(t, seedLoadMacro, "(continuo seed load)")
	assert.Contains(t, seedLoadScript, `SEED_LOAD_MARK = "(continuo seed load)"`)
}

// An image whose working directory is / would have the whole filesystem
// copied into the workdir; the command refuses it before the copy, naming
// seed_load_refused.
func TestSeedLoadCommand_RefusesTheRootAsTheProjectDirectory(t *testing.T) {
	work := t.TempDir()
	termination := filepath.Join(t.TempDir(), "termination-log")
	cmd := exec.Command("sh", "-c", seedLoadCommand(work, []string{"dbt", "seed"}, "")) //nolint:gosec // G204: the command under test
	cmd.Dir = "/"
	cmd.Env = append(os.Environ(), "CONTINUO_SEED_LOAD_TERMINATION_LOG="+termination)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, string(out))
	assert.Equal(t, 3, exit.ExitCode())
	assert.Contains(t, string(out), "the image's working directory is /")
	msg, readErr := os.ReadFile(termination) //nolint:gosec // G304: a file of the test's temporary directory
	require.NoError(t, readErr)
	assert.True(t, strings.HasPrefix(string(msg), "seed_load_refused: the image's working directory is /"), string(msg))
	entries, readErr := os.ReadDir(work)
	require.NoError(t, readErr)
	assert.Empty(t, entries, "nothing was copied")
}

// An image that sets DBT_PROJECT_DIR makes dbt load that project whatever
// directory the command starts in. One inside the image's working directory,
// absolute or relative, is pointed at its counterpart in the copy, and
// prepare writes the macro there, so dbt loads the seed with it.
func TestSeedLoadCommand_ADbtProjectDirInsideTheWorkdirLoadsTheCopy(t *testing.T) {
	project := map[string]string{
		"dbt/dbt_project.yml":             "name: finance\nprofile: default\n",
		"dbt/seeds/seed_fx_rates_eur.csv": "id\n1\n",
	}
	dbt := `cd "$DBT_PROJECT_DIR" && ` + trinoDbt("INSERT")
	for _, dir := range []string{"{PROJECT}/dbt", "dbt"} {
		code, msg, copied := seedLoadRun(t, project, dbt, []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "",
			seedLoadMacros{seedLoad: true}, "DBT_PROJECT_DIR="+dir)
		assert.Equal(t, 0, code, "%s: %s", dir, msg)
		assert.FileExists(t, filepath.Join(copied, "dbt", "macros", "continuo_seed_load.sql"), dir)
		assert.NoFileExists(t, filepath.Join(copied, "macros", "continuo_seed_load.sql"), dir)
	}
}

// A DBT_PROJECT_DIR outside the image's working directory names a project
// the copy does not hold, so dbt would load the seed without the macro: the
// command stops before dbt runs, naming seed_load_refused.
func TestSeedLoadCommand_ADbtProjectDirOutsideTheWorkdirStopsBeforeDbt(t *testing.T) {
	code, msg, _ := seedLoadRun(t, plainProject, "echo dbt ran >&2; exit 9\n", []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "",
		seedLoadMacros{seedLoad: true}, "DBT_PROJECT_DIR=/usr")
	assert.Equal(t, 3, code)
	assert.True(t, strings.HasPrefix(msg, "seed_load_refused: DBT_PROJECT_DIR (/usr) names a project outside the image's working directory"), msg)
}

// A load that gets only the full refresh macro (an override on Postgres)
// names seed_load_refused too for a DBT_PROJECT_DIR outside the image's
// working directory, a reason its deployment keeps, so the attempt fails
// without a retry instead of as a plain exit code.
func TestSeedLoadCommand_AnOverridesDbtProjectDirOutsideTheWorkdirIsRefused(t *testing.T) {
	code, msg, _ := seedLoadRun(t, plainProject, "echo dbt ran >&2; exit 9\n", []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "",
		seedLoadMacros{fullRefreshRelation: "analytics.seed_fx_rates_eur"}, "DBT_PROJECT_DIR=/usr")
	assert.Equal(t, 3, code)
	assert.True(t, strings.HasPrefix(msg, "seed_load_refused: DBT_PROJECT_DIR (/usr) names a project outside"), msg)
}

// A DBT_PROJECT_DIR that leaves the image's working directory through ".."
// names a project the copy does not hold, so the command stops before dbt
// rather than pointing dbt at a directory missing from the copy.
func TestSeedLoadCommand_ADbtProjectDirThatLeavesTheWorkdirThroughDotDotStopsBeforeDbt(t *testing.T) {
	project := map[string]string{
		"dbt_project.yml":             "name: finance\nprofile: default\n",
		"../other/placeholder":        "",
		"seeds/seed_fx_rates_eur.csv": "id\n1\n",
	}
	for _, dir := range []string{"{PROJECT}/../other", "../other"} {
		code, msg, _ := seedLoadRun(t, project, "echo dbt ran >&2; exit 9\n", []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "",
			seedLoadMacros{seedLoad: true}, "DBT_PROJECT_DIR="+dir)
		assert.Equal(t, 3, code, dir)
		assert.True(t, strings.HasPrefix(msg, "seed_load_refused: DBT_PROJECT_DIR ("), "%s: %s", dir, msg)
	}
}

// A load the seed load macro stops on purpose before it changes the table
// (a staging table continuo did not create, a column
// change of a +full_refresh: false seed, a value too long for its column)
// fails with a "continuo seed load:" error, which explain names
// seed_load_refused, so the attempt is not retried. Any other failed load
// keeps dbt's exit code.
func TestSeedLoadCommand_ALoadTheSeedLoadMacroStopsIsNamedRefused(t *testing.T) {
	code, msg, _ := trinoSeedRun(t, plainProject, failedSeedDbt("Compilation Error in seed seed_fx_rates_eur (seeds/seed_fx_rates_eur.csv)\n"+
		"  continuo seed load: the CSV of analytics.seed_fx_rates_eur has the columns code and the table has id; the seed sets +full_refresh: false, which keeps the table, so a load cannot change its columns"))
	assert.Equal(t, 3, code)
	assert.True(t, strings.HasPrefix(msg, "seed_load_refused: the CSV of analytics.seed_fx_rates_eur has the columns code"), msg)

	// A refusal raised by a statement (fail()) reaches the run results inside
	// dbt-trino's error text, whose end is not part of the refusal.
	code, msg, _ = trinoSeedRun(t, plainProject, failedSeedDbt("Database Error in seed seed_fx_rates_eur (seeds/seed_fx_rates_eur.csv)\n"+
		`  TrinoUserError(type=USER_ERROR, name=GENERIC_USER_ERROR, message="continuo seed load: a value of "currency" is longer than 2 characters, `+
		`the length of its varchar(2) column", query_id=20261201_000000_00001_abcde)`))
	assert.Equal(t, 3, code)
	assert.Equal(t, `seed_load_refused: a value of "currency" is longer than 2 characters, the length of its varchar(2) column`, msg)

	code, msg, _ = fullRefreshRun(t, plainProject, strings.Replace(failedSeedDbt("continuo seed load: a value is longer"),
		`grep -rlq "materialization seed, adapter='trino'" macros`, "grep -rlq CONTINUO_FULL_REFRESH_RELATION macros", 1))
	assert.Equal(t, 1, code, "only a load with the seed load macro names it")
	assert.Empty(t, msg)
}

// A project whose macro-paths leave the image's working directory reads macros
// the copy does not hold, and prepare would write continuo's macro outside the
// copy, so prepare stops before dbt with seed_load_refused, with either macro.
func TestSeedLoadCommand_AMacroPathOutsideTheWorkdirIsRefused(t *testing.T) {
	project := map[string]string{
		"dbt_project.yml":             "name: finance\nprofile: default\nmacro-paths: [\"macros\", \"../shared\"]\n",
		"seeds/seed_fx_rates_eur.csv": "id\n1\n",
	}
	for _, macros := range []seedLoadMacros{{seedLoad: true}, {fullRefreshRelation: "analytics.seed_fx_rates_eur"}} {
		code, msg, copied := seedLoadRun(t, project, "echo dbt ran >&2; exit 9\n", []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "", macros)
		assert.Equal(t, 3, code, msg)
		assert.Equal(t, "seed_load_refused: macro-paths names ../shared, outside the image's working directory, the only directory continuo copies to add its macros; "+
			"keep the project's macros inside it", msg)
		assert.NoDirExists(t, filepath.Join(filepath.Dir(copied), "shared"), "nothing is written outside the project")
	}
}

// dbt renders macro-paths as Jinja, so a templated path names a directory
// prepare cannot know: continuo's macro written under the literal name would
// not reach dbt, and on Trino dbt-trino's own load would drop the table.
// prepare stops before dbt with seed_load_refused, with either macro.
func TestSeedLoadCommand_ATemplatedMacroPathIsRefused(t *testing.T) {
	project := map[string]string{
		"dbt_project.yml":             "name: finance\nprofile: default\nmacro-paths: [\"{{ env_var('MACROS') }}\"]\n",
		"seeds/seed_fx_rates_eur.csv": "id\n1\n",
	}
	for _, macros := range []seedLoadMacros{{seedLoad: true}, {fullRefreshRelation: "analytics.seed_fx_rates_eur"}} {
		code, msg, _ := seedLoadRun(t, project, "echo dbt ran >&2; exit 9\n", []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "", macros)
		assert.Equal(t, 3, code, msg)
		assert.Equal(t, "seed_load_refused: macro-paths names {{ env_var('MACROS') }}, which dbt renders as Jinja, so continuo "+
			"cannot tell which directory dbt reads its macros from; write the project's macro-paths as plain paths", msg)
	}
}

// A project directory without a dbt_project.yml gives prepare no macro paths
// to write to, a condition no retry clears, so prepare stops before dbt with
// seed_load_refused rather than failing with a traceback.
func TestSeedLoadCommand_AProjectDirectoryWithoutDbtProjectYmlIsRefused(t *testing.T) {
	project := map[string]string{"seeds/seed_fx_rates_eur.csv": "id\n1\n"}
	for _, macros := range []seedLoadMacros{{seedLoad: true}, {fullRefreshRelation: "analytics.seed_fx_rates_eur"}} {
		code, msg, _ := seedLoadRun(t, project, "echo dbt ran >&2; exit 9\n", []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "", macros)
		assert.Equal(t, 3, code, msg)
		assert.True(t, strings.HasPrefix(msg, "seed_load_refused: dbt_project.yml in "), msg)
		assert.Contains(t, msg, "so continuo cannot tell where the project keeps its macros")
	}
}

// A project in a subdirectory of the image's working directory (a relative
// --project-dir) may keep its macros beside it: a macro path that leaves the
// project directory but stays inside the working directory is in the copy, so
// prepare writes continuo's macro there and the load goes on.
func TestSeedLoadCommand_AMacroPathOutsideTheProjectButInsideTheWorkdirIsKept(t *testing.T) {
	project := map[string]string{
		"dbt/dbt_project.yml":             "name: finance\nprofile: default\nmacro-paths: [\"../shared\"]\n",
		"dbt/seeds/seed_fx_rates_eur.csv": "id\n1\n",
		"shared/placeholder.sql":          "",
	}
	code, msg, copied := seedLoadRun(t, project, "exit 0\n", []string{"dbt", "seed", "--project-dir", "dbt", "--select", "seed_fx_rates_eur"}, "dbt",
		seedLoadMacros{fullRefreshRelation: "analytics.seed_fx_rates_eur"})
	assert.False(t, strings.HasPrefix(msg, "seed_load_refused"), "%d: %s", code, msg)
	assert.FileExists(t, filepath.Join(copied, "shared", "continuo_full_refresh.sql"))
}

// A DBT_PROJECT_DIR that names no directory gives dbt no project to load, so
// the command stops before dbt with seed_load_refused instead of failing on
// the cd, which a retry would repeat.
func TestSeedLoadCommand_ADbtProjectDirThatNamesNoDirectoryIsRefused(t *testing.T) {
	code, msg, _ := seedLoadRun(t, plainProject, "echo dbt ran >&2; exit 9\n", []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "",
		seedLoadMacros{seedLoad: true}, "DBT_PROJECT_DIR=missing")
	assert.Equal(t, 3, code, msg)
	assert.True(t, strings.HasPrefix(msg, "seed_load_refused: DBT_PROJECT_DIR (missing) names no directory"), msg)
}
