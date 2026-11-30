package k8s

import (
	_ "embed"
	"encoding/json"
	"path"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// fullRefreshMacro is the full refresh macro: a project macro named
// should_full_refresh, which dbt uses instead of its own, that answers yes for
// the seed CONTINUO_FULL_REFRESH_RELATION names and asks dbt's own macro for
// every other node.
//
//go:embed fullrefresh/should_full_refresh.sql
var fullRefreshMacro string

// fullRefreshScript is the Python script of the prepare and verify steps
// around the load (see its docstring).
//
//go:embed fullrefresh/full_refresh.py
var fullRefreshScript string

// terminationLog is where the team container writes its termination message,
// Kubernetes' default path, which the Job observation reads back.
const terminationLog = "/dev/termination-log"

// withFullRefreshMacro makes c, the team container of a seed's load that
// overrides the seed's +full_refresh: false, drop and create the seed's table.
// The container copies the project into its workdir emptyDir, writes the full
// refresh macro into the copy (prepare), runs command, the team's own seed
// command, there (load) and checks that dbt created the table (verify); see
// fullRefreshCommand. A refusal of prepare or verify is written to the
// container's termination message. projectDir is the relative --project-dir
// command names, empty when it names none; relation is the seed's
// <schema>.<table> and partialParsePath the project's resolved
// partial_parse.msgpack path, whose directory is the project's target
// directory, where dbt writes run_results.json.
func withFullRefreshMacro(spec *corev1.PodSpec, command []string, projectDir, relation, partialParsePath string) {
	c := &spec.Containers[0]
	c.Command = []string{"sh", "-c", fullRefreshCommand(overlayWorkDir, command, projectDir)}
	c.Env = append(c.Env, fullRefreshEnv(overlayWorkDir, relation, partialParsePath)...)
	c.TerminationMessagePath = terminationLog
	c.TerminationMessagePolicy = corev1.TerminationMessageReadFile
	spec.Volumes = append(spec.Volumes, workdirVolume(c.Name))
	c.VolumeMounts = append(c.VolumeMounts, workdirVolumeMount(c.Name))
}

// fullRefreshCommand returns the shell text of the team container of a load
// that overrides the seed's full refresh setting, with work as the workdir: it
// copies the project directory (the directory the shell starts in) to the same
// absolute path under work, moves there, picks the image's python3 (or
// python), runs the script's prepare step, then command, then the verify step.
// prepare runs in projectDir, the relative --project-dir command names, so it
// reads and changes the project dbt loads; in the copy itself when projectDir
// is empty. Each step runs only when the one before it succeeded, so a load dbt
// fails keeps dbt's exit code and verify never runs.
func fullRefreshCommand(work string, command []string, projectDir string) string {
	script := `"$py" -c "$CONTINUO_FULL_REFRESH_SCRIPT" `
	prepare := script + "prepare"
	if projectDir != "" {
		prepare = "( cd " + shellQuote(projectDir) + " && " + prepare + " )"
	}
	return copyProjectCommand(work) + ` && cd "` + work + `$PWD"` +
		` && { py="$(command -v python3 || command -v python)" ||` +
		` { echo "continuo full refresh: the image has no python3 or python on its PATH" >&2; exit 1; }; }` +
		" && " + prepare +
		" && " + shellJoin(command) +
		" && " + script + "verify"
}

// fullRefreshEnv is the environment the steps read: the seed's relation, the
// macro, the script and where verify reads dbt's run_results.json. dbt's
// target directory is set (DBT_TARGET_PATH) to the copy's counterpart of the
// project's target directory, the directory of partialParsePath, which the
// copy holds with the hydrated parse cache: dbt writes its run results there
// whatever the image sets (DBT_WRITE_JSON keeps them on), and a seed command
// that names its own --target-path or --no-write-json is refused before the Job
// is built (buildPodSpec).
func fullRefreshEnv(work, relation, partialParsePath string) []corev1.EnvVar {
	target := work + path.Dir(partialParsePath)
	results, _ := json.Marshal([]string{target + "/run_results.json"})
	return []corev1.EnvVar{
		{Name: "DBT_TARGET_PATH", Value: target},
		{Name: "DBT_WRITE_JSON", Value: "true"},
		{Name: "CONTINUO_FULL_REFRESH_RELATION", Value: strings.ToLower(relation)},
		{Name: "CONTINUO_FULL_REFRESH_MACRO", Value: fullRefreshMacro},
		{Name: "CONTINUO_FULL_REFRESH_SCRIPT", Value: fullRefreshScript},
		{Name: "CONTINUO_FULL_REFRESH_RUN_RESULTS", Value: string(results)},
	}
}
