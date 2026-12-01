package k8s

import (
	_ "embed"
	"encoding/json"
	"path"
	"strings"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	corev1 "k8s.io/api/core/v1"
)

// fullRefreshMacro is the full refresh macro: a project macro named
// should_full_refresh, which dbt uses instead of its own, that answers yes for
// the seed CONTINUO_FULL_REFRESH_RELATION names and asks dbt's own macro for
// every other node.
//
//go:embed seedload/should_full_refresh.sql
var fullRefreshMacro string

// seedLoadMacro is the seed load macro: a seed materialization for the trino
// adapter, which dbt uses instead of its own, that loads the seed through a
// staging table and replaces the seed's table in one commit, never dropping
// it, and keeps the table's column types on a load that is not a full refresh
// (see its comment).
//
//go:embed seedload/trino_seed_load.sql
var seedLoadMacro string

// seedLoadScript is the Python script of the prepare, verify and explain steps
// around the load (see its docstring).
//
//go:embed seedload/seed_load.py
var seedLoadScript string

// terminationLog is where the team container writes its termination message,
// Kubernetes' default path, which the Job observation reads back.
const terminationLog = "/dev/termination-log"

// seedLoadMacros are the macros continuo adds to a copy of a seed's project
// for one task: the full refresh macro, for a load that overrides the seed's
// +full_refresh: false, matching fullRefreshRelation (the seed's
// <schema>.<table>), and the seed load macro.
type seedLoadMacros struct {
	fullRefreshRelation string
	seedLoad            bool
}

// withSeedLoadSteps makes c, the team container of a seed's load, run command,
// the team's own command, over a copy of the project that holds macros. The
// container copies the project into its workdir emptyDir, writes the macros
// into the copy (prepare), runs command there (load), then verifies that dbt
// created the table of a full refresh (verify) or names why a load failed
// (explain); see seedLoadCommand. A refusal of a step is written to the
// container's termination message. projectDir is the relative --project-dir
// command names, empty when it names none; partialParsePath is the project's
// resolved partial_parse.msgpack path, whose directory is the project's target
// directory, where dbt writes run_results.json.
func withSeedLoadSteps(spec *corev1.PodSpec, command []string, projectDir, partialParsePath string, macros seedLoadMacros) {
	c := &spec.Containers[0]
	c.Command = []string{"sh", "-c", seedLoadCommand(overlayWorkDir, command, projectDir)}
	c.Env = append(c.Env, seedLoadEnv(overlayWorkDir, partialParsePath, macros)...)
	c.TerminationMessagePath = terminationLog
	c.TerminationMessagePolicy = corev1.TerminationMessageReadFile
	spec.Volumes = append(spec.Volumes, workdirVolume(c.Name))
	c.VolumeMounts = append(c.VolumeMounts, workdirVolumeMount(c.Name))
}

// seedLoadCommand returns the shell text of the team container of a seed's
// load that continuo adds macros to, with work as the workdir: it refuses a
// project directory (the directory the shell starts in) of /, which would copy
// the whole filesystem, copies the project directory to the same absolute
// path under work, moves there, picks the image's python3 (or python), runs
// the script's prepare step, then command, then the verify step. prepare runs
// in projectDir, the relative --project-dir command names, so it reads and
// changes the project dbt loads. When projectDir is empty dbt loads the
// project DBT_PROJECT_DIR names, which an image may set, else the directory
// it starts in: a DBT_PROJECT_DIR is first resolved to its absolute path (a
// relative one, or one with "..", included), one that names no directory
// stops the command before dbt with seed_load_refused,
// an absolute DBT_PROJECT_DIR inside the project directory is pointed at its
// counterpart in the copy, one outside it stops the command before dbt (dbt
// would load the seed without the macros) with seed_load_refused, as a project
// directory of / does, and prepare runs in DBT_PROJECT_DIR, or in the copy
// itself when it is unset. CONTINUO_SEED_LOAD_COPY names the copy's root, the
// copied image working directory, so prepare refuses only a macro path the
// copy does not hold.
// Each step runs only when the one before it succeeded. A load dbt fails runs
// the explain step instead of verify: the container exits 3 when explain names
// a reason, and with dbt's exit code otherwise.
func seedLoadCommand(work string, command []string, projectDir string) string {
	script := `"$py" -c "$CONTINUO_SEED_LOAD_SCRIPT" `
	prepare := "( cd " + shellQuote(projectDir) + " && " + script + "prepare )"
	resolve := ""
	if projectDir == "" {
		prepare = `( cd "${DBT_PROJECT_DIR:-.}" && ` + script + "prepare )"
		resolve = ` && { if [ -n "${DBT_PROJECT_DIR:-}" ]; then` +
			` if resolved="$(CDPATH= cd -- "$DBT_PROJECT_DIR" 2>/dev/null && pwd)"; then DBT_PROJECT_DIR="$resolved"; else ` +
			refuseSeedLoad(`DBT_PROJECT_DIR ($DBT_PROJECT_DIR) names no directory, so dbt would have no project to load; point it at the dbt project's directory or unset it`) +
			`; fi;` +
			` case "$DBT_PROJECT_DIR" in /*) case "$DBT_PROJECT_DIR/" in "$PWD"/*)` +
			` DBT_PROJECT_DIR="` + work + `$DBT_PROJECT_DIR"; export DBT_PROJECT_DIR;;` +
			` *) ` + refuseSeedLoad(`DBT_PROJECT_DIR ($DBT_PROJECT_DIR) names a project outside the image's working directory ($PWD), `+
			`the only directory copied with continuo's macros, so dbt would load the seed without them; point DBT_PROJECT_DIR inside that directory or unset it`) +
			`;; esac;; esac; fi; }`
	}
	return `{ [ "$PWD" != / ] || ` + refuseSeedLoad(`the image's working directory is /, so continuo cannot copy the project to add its macros; set the image's WORKDIR to the dbt project's directory`) + `; }` +
		resolve +
		" && " + copyProjectCommand(work) + ` && cd "` + work + `$PWD"` +
		` && CONTINUO_SEED_LOAD_COPY="$PWD" && export CONTINUO_SEED_LOAD_COPY` +
		` && { py="$(command -v python3 || command -v python)" ||` +
		` { echo "continuo seed load: the image has no python3 or python on its PATH" >&2; exit 1; }; }` +
		" && " + prepare +
		" && { " + shellJoin(command) + `; loaded=$?; if [ "$loaded" -ne 0 ]; then ` + script + `explain || exit $?; exit "$loaded"; fi; }` +
		" && " + script + "verify"
}

// refuseSeedLoad returns the shell text that stops the team container before
// dbt with seed_load_refused and message (shell text inside double quotes):
// it writes the reason and the message to the termination message, logs the
// message and exits 3.
func refuseSeedLoad(message string) string {
	return `{ printf '%s: %s' "` + string(pkg_model.FailureReasonSeedLoadRefused) + `" "` + message + `" > "${CONTINUO_SEED_LOAD_TERMINATION_LOG:-` +
		terminationLog + `}" 2>/dev/null; echo "continuo seed load: ` + message + `" >&2; exit 3; }`
}

// seedLoadEnv is the environment the steps read: the macros, the script and
// where verify and explain read dbt's run_results.json. dbt's target directory
// is set (DBT_TARGET_PATH) to the copy's counterpart of the project's target
// directory, the directory of partialParsePath, which the copy holds with the
// hydrated parse cache: dbt writes its run results there whatever the image
// sets (DBT_WRITE_JSON keeps them on), and a seed command that names its own
// --target-path or --no-write-json is refused before the Job is built
// (buildPodSpec).
func seedLoadEnv(work, partialParsePath string, macros seedLoadMacros) []corev1.EnvVar {
	target := work + path.Dir(partialParsePath)
	results, _ := json.Marshal([]string{target + "/run_results.json"})
	env := []corev1.EnvVar{
		{Name: "DBT_TARGET_PATH", Value: target},
		{Name: "DBT_WRITE_JSON", Value: "true"},
		{Name: "CONTINUO_SEED_LOAD_SCRIPT", Value: seedLoadScript},
		{Name: "CONTINUO_SEED_LOAD_RUN_RESULTS", Value: string(results)},
	}
	if macros.fullRefreshRelation != "" {
		env = append(env,
			corev1.EnvVar{Name: "CONTINUO_FULL_REFRESH_RELATION", Value: strings.ToLower(macros.fullRefreshRelation)},
			corev1.EnvVar{Name: "CONTINUO_FULL_REFRESH_MACRO", Value: fullRefreshMacro})
	}
	if macros.seedLoad {
		env = append(env, corev1.EnvVar{Name: "CONTINUO_SEED_LOAD_MACRO", Value: seedLoadMacro})
	}
	return env
}
