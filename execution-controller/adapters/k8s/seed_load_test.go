package k8s

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// trinoSeedParams is the Job of a full refresh of the fx seed on Trino: the
// plain seed command, its check-mode dependents check and the seed load macro.
func trinoSeedParams() JobParams {
	p := seedJobParams()
	p.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.LateBinding,
		Relation: "analytics.seed_fx_rates_eur", Allowed: []string{"analytics.fx_rates_current"}, Acknowledged: []string{}}
	p.SeedLoadMacro = true
	return p
}

// The team container of a seed's load on Trino runs one plain command,
// continuo-dbt, which the setup step copies from continuo's image: it adds its
// seed load macro to a copy of the project, runs the team's own seed command
// there and checks that the macro loaded the seed. Nothing names a relation
// for a full refresh.
func TestBuildPodSpec_ASeedLoadMarkedForTheSeedLoadMacroRunsContinuoDbt(t *testing.T) {
	setDependentsCheckEnv(t)
	t.Setenv("CONTINUO_DBT_IMAGE", "ghcr.io/carolsimone/continuo-dbt:v1.2.3")
	seedCmd := []string{"customname-dbt", "seed", "--select", "seed_fx_rates_eur"}
	spec, err := buildPodSpec(trinoSeedParams(), seedCmd, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)

	assert.Equal(t, model.DependentsCheckContainer, spec.InitContainers[len(spec.InitContainers)-1].Name)
	assertContinuoDbtSetup(t, spec, "dbt-job")
	team := spec.Containers[0]
	assert.Equal(t, []string{continuoDbtPath, "--workdir=/work", "--seed-load=trino", "--",
		"customname-dbt", "seed", "--select", "seed_fx_rates_eur"}, team.Command)
	assert.Equal(t, "/work/project/target", teamEnv(team)["DBT_TARGET_PATH"], "dbt writes its run results where continuo-dbt reads them")
	assert.Empty(t, team.TerminationMessagePath, "Kubernetes' default path, /dev/termination-log, where continuo-dbt writes its refusal")
	assert.Empty(t, team.TerminationMessagePolicy, "Kubernetes' default policy reads that file")
	assert.Contains(t, team.VolumeMounts, workdirVolumeMount(team.Name))
	assert.Contains(t, spec.Volumes, workdirVolume(team.Name))

	p := trinoSeedParams()
	p.DependentsCheck = nil
	spec, err = buildPodSpec(p, seedCmd, "/project/target/partial_parse.msgpack")
	require.NoError(t, err, "a seed load needs no dependents check: it names no relation")
	assert.Equal(t, "--seed-load=trino", spec.Containers[0].Command[2])
}

// An operator's full refresh of a +full_refresh: false seed on Trino gets both
// macros in one copy of the project: the seed load macro loads the seed as the
// full refresh the full refresh macro asks for.
func TestBuildPodSpec_AnOverrideOnTrinoGetsBothMacros(t *testing.T) {
	setDependentsCheckEnv(t)
	p := trinoSeedParams()
	p.OverridesFullRefreshSetting = true
	spec, err := buildPodSpec(p, []string{"dbt", "seed", "--project-dir=dbt"}, "/project/dbt/target/partial_parse.msgpack")
	require.NoError(t, err)
	assert.Equal(t, []string{continuoDbtPath, "--workdir=/work", "--full-refresh=analytics.seed_fx_rates_eur", "--seed-load=trino",
		"--project-dir=dbt", "--", "dbt", "seed", "--project-dir=dbt"}, spec.Containers[0].Command)
}

// The seed load macro needs the copy of the project and dbt's run results as
// much as the override does, so the same seed commands are refused for it.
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
	assert.Equal(t, []string{continuoDbtPath, "--workdir=/work", "--seed-load=trino", "--"}, team.Command[:4])
}

// trinoDbt writes run results for the seed as the seed load macro marks them
// once its file is in the project's macros, as dbt-trino's own load writes
// them otherwise.
func trinoDbt() string {
	results := func(message string) string {
		b, _ := json.Marshal(map[string]any{"results": []map[string]any{{
			"unique_id": "seed.finance.seed_fx_rates_eur", "status": "success",
			"adapter_response": map[string]any{"_message": message, "code": "INSERT", "rows_affected": 2},
		}}})
		return string(b)
	}
	return "mkdir -p \"$DBT_TARGET_PATH\" && if grep -rlq \"materialization seed, adapter='trino'\" macros; then" +
		" echo '" + results("INSERT 2 (continuo seed load)") + "' > \"$DBT_TARGET_PATH/run_results.json\"; else" +
		" echo '" + results("INSERT 2") + "' > \"$DBT_TARGET_PATH/run_results.json\"; fi\n"
}

// The command execution-controller builds is the one continuo-dbt runs: the
// load runs in a copy of the project that holds the seed load macro, and a
// seed the macro loaded passes the check.
func TestSeedMacrosCommand_ContinuoDbtLoadsInACopyThatHoldsTheSeedLoadMacro(t *testing.T) {
	code, msg, copied := seedMacrosRun(t, plainProject, trinoDbt(), plainSeed, "", seedMacros{seedLoad: true})
	assert.Equal(t, 0, code, msg)
	assert.Empty(t, msg)
	assert.FileExists(t, copied+"/macros/continuo_seed_load.sql")
	assert.NoFileExists(t, copied+"/macros/continuo_full_refresh.sql")
}

// A load the catalog's connector refused because it cannot replace a table
// names seed_table_replace_unsupported on the termination message, which the
// observation reads back; nothing falls back to dropping the table.
func TestSeedMacrosCommand_ALoadWhoseCatalogCannotReplaceATableNamesItsReason(t *testing.T) {
	results, _ := json.Marshal(map[string]any{"results": []map[string]any{{
		"unique_id": "seed.finance.seed_fx_rates_eur", "status": "error", "adapter_response": map[string]any{},
		"message": `TrinoUserError(type=USER_ERROR, name=NOT_SUPPORTED, message="This connector does not support replacing tables", query_id=q)`,
	}}})
	dbt := "mkdir -p \"$DBT_TARGET_PATH\" && printf '%s' '" + string(results) + "' > \"$DBT_TARGET_PATH/run_results.json\"; exit 1\n"
	code, msg, _ := seedMacrosRun(t, plainProject, dbt, plainSeed, "", seedMacros{seedLoad: true})
	assert.Equal(t, 3, code)
	assert.True(t, strings.HasPrefix(msg, string(pkg_model.FailureReasonSeedTableReplaceUnsupported)+": "), msg)
}
